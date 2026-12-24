use super::*;

fn mirror_crash_seed(count: u32, clusters: usize) -> (Fixture, u64, Address) {
    let fx = Fixture::with_member_count(count);
    let pool = fx.init();
    let file = make(&pool, "crash-data");
    pool.write_at(file, 0, &vec![0x51; clusters * CLUSTER_SIZE])
        .unwrap();
    pool.flush_all().unwrap();
    let addr = address(&pool, file, 0);
    pool.shutdown(false).unwrap();
    (fx, file, addr)
}

fn mirror_crash_copy(fx: &Fixture, id: u32, addr: Address, byte: u8) {
    use crate::v6::{crc32c::nonzero_crc32c, SLAB_CRC_ROW_BYTES, STRIPE_SIZE};
    use std::io::Read;

    let mut bin = File::open(fx.bin(id, addr.slab)).unwrap();
    bin.seek(SeekFrom::Start(
        addr.row as u64 * STRIPE_SIZE as u64 + addr.slot as u64 * CLUSTER,
    ))
    .unwrap();
    let mut bytes = vec![0; CLUSTER_SIZE];
    bin.read_exact(&mut bytes).unwrap();
    assert_eq!(bytes, vec![byte; CLUSTER_SIZE]);
    let mut crc = File::open(fx.crc(id, addr.slab)).unwrap();
    crc.seek(SeekFrom::Start(
        addr.row as u64 * SLAB_CRC_ROW_BYTES as u64 + addr.slot as u64 * 4,
    ))
    .unwrap();
    let mut stored = [0; 4];
    crc.read_exact(&mut stored).unwrap();
    assert_eq!(u32::from_le_bytes(stored), nonzero_crc32c(&bytes));
}

fn mirror_crash_db(fx: &Fixture) -> rusqlite::Connection {
    rusqlite::Connection::open(fx.dir.path().join("local").join(META_DB_FILE)).unwrap()
}

fn mirror_crash_journal(fx: &Fixture) -> PathBuf {
    fx.dir.path().join("local").join(crate::v6::redo::REDO_FILE)
}

fn mirror_crash_run(fx: &Fixture, point: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "v6::pool::tests::mirror_crash_child",
            "--nocapture",
        ])
        .env("USBPOOL_TEST_MIRROR_CRASH_POINT", point)
        .env("USBPOOL_TEST_MIRROR_CRASH_ROOT", fx.dir.path())
        .env(
            "USBPOOL_TEST_MIRROR_CRASH_MEMBERS",
            fx.members.len().to_string(),
        )
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(86),
        "{point}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn mirror_crash_a17_journal_sync_and_first_copy() {
    for point in [
        "torn-before-sync",
        "before-sync",
        "after-sync",
        "first-copy",
    ] {
        let (fx, file, addr) = mirror_crash_seed(2, 1);
        mirror_crash_run(&fx, point);
        assert!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len() > 0);
        mirror_crash_copy(
            &fx,
            0,
            addr,
            if point == "first-copy" { 0x52 } else { 0x51 },
        );
        mirror_crash_copy(&fx, 1, addr, 0x51);
        // Process exit leaves complete unsynced bytes visible in the OS cache.
        let expected = if point == "torn-before-sync" {
            0x51
        } else {
            0x52
        };
        for _ in 0..2 {
            let pool = fx.open("local", None);
            assert_eq!(read(&pool, file), vec![expected; CLUSTER_SIZE]);
            assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
            for id in 0..2 {
                mirror_crash_copy(&fx, id, addr, expected);
            }
            pool.shutdown(false).unwrap();
        }
    }
}

#[test]
fn mirror_crash_a18_flush_and_full_commit_failures_keep_redo() {
    use mirror_crash_hooks::{Fault, FAULT};
    for fault in [Fault::Flush, Fault::FullCommit] {
        let (fx, file, addr) = mirror_crash_seed(2, 1);
        let pool = fx.open("local", None);
        pool.override_cache(Some(CacheMode::WriteThrough), None, None)
            .unwrap();
        let db = mirror_crash_db(&fx);
        let seq = || {
            db.query_row("SELECT last_tx_seq FROM pool_state", [], |r| {
                r.get::<_, u64>(0)
            })
            .unwrap()
        };
        let before = seq();
        FAULT.set(Some(fault));
        let err = mirror_crash_overwrite(&pool, addr).unwrap_err();
        FAULT.set(None);
        assert!(
            err.to_string().contains(if fault == Fault::Flush {
                "injected mirror member"
            } else {
                "injected FULL commit"
            }),
            "{err:?}"
        );
        assert_eq!(seq(), before);
        assert!(matches!(
            pool.shutdown(true),
            Err(PoolError::PoolFaulted(_))
        ));
        let journal = mirror_crash_journal(&fx);
        assert!(fs::metadata(&journal).unwrap().len() > 0);
        assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
        drop(pool);
        let pool = fx.open("local", None);
        assert_eq!(read(&pool, file), vec![0x52; CLUSTER_SIZE]);
        assert_eq!(fs::metadata(journal).unwrap().len(), 0);
        for id in 0..2 {
            mirror_crash_copy(&fx, id, addr, 0x52);
        }
    }
}

#[test]
fn mirror_crash_a19_replay_restarts_and_rejects_complete_crc_damage() {
    let (fx, file, first) = mirror_crash_seed(2, 2);
    let pool = fx.open("local", None);
    let second = address(&pool, file, 1);
    pool.with(|s| {
        let rows = vec![
            mirror_crash_row(s, first, 0x52)?,
            mirror_crash_row(s, second, 0x53)?,
        ];
        s.begin_drain_rows(rows, 0)?;
        Ok(())
    })
    .unwrap();
    drop(pool);
    let journal = mirror_crash_journal(&fx);
    let valid = fs::read(&journal).unwrap();
    let mut corrupt = valid.clone();
    let crc_index = corrupt.len() - 8;
    corrupt[crc_index] ^= 1;
    fs::write(&journal, &corrupt).unwrap();
    let db = mirror_crash_db(&fx);
    let seq = || {
        db.query_row("SELECT last_tx_seq FROM pool_state", [], |r| {
            r.get::<_, u64>(0)
        })
        .unwrap()
    };
    let before = seq();
    for _ in 0..2 {
        let err = mirror_crash_open(fx.dir.path(), fx.members.clone())
            .err()
            .unwrap();
        assert!(err.to_string().contains("redo record checksum"), "{err:?}");
        assert_eq!(fs::read(&journal).unwrap(), corrupt);
        assert_eq!(seq(), before);
        for id in 0..2 {
            mirror_crash_copy(&fx, id, first, 0x51);
            mirror_crash_copy(&fx, id, second, 0x51);
        }
    }
    fs::write(&journal, &valid).unwrap();
    mirror_crash_run(&fx, "replay-row");
    assert!(seq() > before);
    assert_eq!(fs::read(&journal).unwrap(), valid);
    for id in 0..2 {
        mirror_crash_copy(&fx, id, first, 0x52);
        mirror_crash_copy(&fx, id, second, 0x51);
    }
    for _ in 0..2 {
        let pool = fx.open("local", None);
        assert_eq!(
            read(&pool, file),
            [vec![0x52; CLUSTER_SIZE], vec![0x53; CLUSTER_SIZE]].concat()
        );
        assert_eq!(fs::metadata(&journal).unwrap().len(), 0);
        for id in 0..2 {
            mirror_crash_copy(&fx, id, first, 0x52);
            mirror_crash_copy(&fx, id, second, 0x53);
        }
    }
}

#[test]
fn mirror_crash_a21_compaction_move_and_member_reclaim_restart() {
    for point in ["move-before-publish", "move-published", "reclaim-member"] {
        let (fx, first, destination) = mirror_crash_seed(2, 1);
        let pool = fx.open("local", None);
        pool.with(|s| {
            s.commit(|tx| {
                tx.execute(
                    "UPDATE slabs SET state=1 WHERE slab_id=?1",
                    [destination.slab],
                )?;
                Ok(())
            })
        })
        .unwrap();
        let moved = make(&pool, "moving");
        pool.write_at(moved, 0, &vec![0x61; CLUSTER_SIZE]).unwrap();
        pool.flush_all().unwrap();
        let source = address(&pool, moved, 0).slab;
        assert_ne!(source, destination.slab);
        pool.with(|s| {
            s.commit(|tx| {
                tx.execute(
                    "UPDATE slabs SET state=0 WHERE slab_id=?1",
                    [destination.slab],
                )?;
                Ok(())
            })
        })
        .unwrap();
        pool.shutdown(false).unwrap();
        mirror_crash_run(&fx, point);
        assert_eq!(fx.bin(0, source).exists(), point != "reclaim-member");
        assert!(fx.bin(1, source).exists());
        assert_eq!(
            fs::metadata(mirror_crash_journal(&fx)).unwrap().len() > 0,
            point == "move-before-publish"
        );
        let pool = fx.open("local", None);
        assert_eq!(address(&pool, moved, 0).slab, destination.slab);
        assert_eq!(pool.compact_slabs(30).unwrap(), 1);
        fx.assert_removed(source);
        assert_eq!(read(&pool, first), vec![0x51; CLUSTER_SIZE]);
        assert_eq!(read(&pool, moved), vec![0x61; CLUSTER_SIZE]);
        for id in 0..2 {
            mirror_crash_copy(&fx, id, address(&pool, moved, 0), 0x61);
        }
    }
}

#[test]
fn mirror_crash_a21_no_destination_preserves_source() {
    let (fx, file, addr) = mirror_crash_seed(2, 1);
    let pool = fx.open("local", None);
    pool.with(|s| {
        s.config.member_quota_bytes = Some(SLAB_DISK_BYTES);
        s.invalidate_capacity();
        s.disk_free_cache = None;
        Ok(())
    })
    .unwrap();
    assert_eq!(pool.compact_slabs(30).unwrap(), 0);
    assert_eq!(address(&pool, file, 0).slab, addr.slab);
    let db = mirror_crash_db(&fx);
    assert_eq!(
        db.query_row(
            "SELECT state FROM slabs WHERE slab_id=?1",
            [addr.slab],
            |r| r.get::<_, u8>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
    pool.shutdown(false).unwrap();
    assert_eq!(
        read(&fx.open("local", None), file),
        vec![0x51; CLUSTER_SIZE]
    );
    for id in 0..2 {
        mirror_crash_copy(&fx, id, addr, 0x51);
    }
}

#[test]
fn mirror_crash_a30_disconnect_during_write_and_flush() {
    use mirror_crash_hooks::{Fault, FAULT};
    for fault in [Fault::WriteDisconnect, Fault::FlushDisconnect] {
        let (fx, file, addr) = mirror_crash_seed(2, 1);
        let pool = fx.open("local", None);
        assert!(pool.missing_members().is_empty());
        FAULT.set(Some(fault));
        let result = mirror_crash_overwrite(&pool, addr);
        FAULT.set(None);
        result.unwrap();
        assert_eq!(pool.missing_members(), [1]);
        let db = mirror_crash_db(&fx);
        assert_eq!(
            meta_db::write_intents(&db, 1).unwrap(),
            [(addr.slab, addr.row)]
        );
        assert_eq!(
            meta_db::degraded_evidence(&db)
                .unwrap()
                .1
                .unwrap()
                .missing_member_id,
            1
        );
        assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
        pool.shutdown(false).unwrap();
        let pool = fx.open("local", None);
        assert_eq!(read(&pool, file), vec![0x52; CLUSTER_SIZE]);
        assert!(
            pool.resync_member_report(fx.members[1].clone())
                .unwrap()
                .complete
        );
        mirror_crash_copy(&fx, 1, addr, 0x52);
    }
}

#[test]
fn mirror_crash_partial_usb_evidence_replays_with_returned_member() {
    for (point, has_redo) in [
        ("partial-evidence-before-redo", false),
        ("partial-evidence", true),
    ] {
        let (fx, file, addr) = mirror_crash_seed(3, 1);
        mirror_crash_run(&fx, point);
        let markers: Vec<_> = fx
            .members
            .iter()
            .map(|member| {
                let block = SuperblockV6::read_member_root(&member.location.root).unwrap();
                block_setting::<UsbEvidence>(&block, EVIDENCE_KEY)
                    .unwrap()
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(markers[0].active.unwrap().missing_member_id, 1);
        assert!(markers[1..].iter().all(|marker| marker.active.is_none()));
        let db = mirror_crash_db(&fx);
        assert!(meta_db::degraded_evidence(&db).unwrap().1.is_none());
        assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
        assert_eq!(
            fs::metadata(mirror_crash_journal(&fx)).unwrap().len() > 0,
            has_redo
        );
        let pool = fx.open("local", None);
        let expected = if has_redo { 0x52 } else { 0x51 };
        let dirty: Vec<_> = has_redo
            .then_some((addr.slab, addr.row))
            .into_iter()
            .collect();
        assert_eq!(meta_db::write_intents(&db, 1).unwrap(), dirty);
        assert_eq!(
            meta_db::degraded_evidence(&db).unwrap().1,
            markers[0].active
        );
        assert_eq!(read(&pool, file), vec![expected; CLUSTER_SIZE]);
        mirror_crash_copy(&fx, 1, addr, 0x51);
        assert!(
            pool.resync_member_report(fx.members[1].clone())
                .unwrap()
                .complete
        );
        mirror_crash_copy(&fx, 1, addr, expected);
        assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
    }
}

#[test]
fn mirror_crash_last_bitmap_precedes_member_generation() {
    let (fx, file, addr) = mirror_crash_seed(2, 1);
    let degraded = fx.open("local", Some(1));
    mirror_crash_overwrite(&degraded, addr).unwrap();
    degraded.shutdown(false).unwrap();
    let block = || SuperblockV6::read_member_root(&fx.members[1].location.root).unwrap();
    let before = block().member_gen;
    let db = mirror_crash_db(&fx);
    assert_eq!(
        meta_db::write_intents(&db, 1).unwrap(),
        [(addr.slab, addr.row)]
    );
    mirror_crash_run(&fx, "last-bitmap");
    assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
    assert!(meta_db::degraded_evidence(&db).unwrap().1.is_some());
    assert_eq!(block().member_gen, before);
    mirror_crash_copy(&fx, 1, addr, 0x52);
    let pool = fx.open("local", None);
    let report = pool.resync_member_report(fx.members[1].clone()).unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(report.completed_rows, 0);
    assert!(block().member_gen > before);
    assert_eq!(block().member_gen, block().pool_gen);
    assert!(meta_db::degraded_evidence(&db).unwrap().1.is_none());
    assert_eq!(read(&pool, file), vec![0x52; CLUSTER_SIZE]);
}

#[test]
fn mirror_crash_partial_replacement_requires_the_same_device() {
    let fx = Fixture::with_member_count(2);
    let pool = fx.init();
    let mut files = Vec::new();
    for index in 0..=crate::v6::STRIPE_CLUSTERS {
        let file = make(&pool, &format!("replacement-{index}"));
        pool.write_at(file, 0, &vec![0x75; CLUSTER_SIZE]).unwrap();
        files.push(file);
    }
    pool.flush_all().unwrap();
    let first = address(&pool, files[0], 0);
    let last = address(&pool, *files.last().unwrap(), 0);
    assert_ne!(first.row, last.row);
    pool.shutdown(false).unwrap();
    let replacement = mirror_crash_replacement(fx.dir.path(), "replacement");
    let wrong = mirror_crash_replacement(fx.dir.path(), "wrong");
    fs::create_dir(&replacement.location.root).unwrap();
    fs::create_dir(&wrong.location.root).unwrap();
    mirror_crash_run(&fx, "replacement-row");
    let db = mirror_crash_db(&fx);
    let pending = meta_db::pending_rebuilds(&db).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        meta_db::write_intents(&db, 1).unwrap(),
        [(last.slab, last.row)]
    );
    let block = SuperblockV6::read_member_root(&replacement.location.root).unwrap();
    assert_eq!(block.member_gen, 0);
    assert_eq!(
        block_setting::<[u8; 16]>(&block, REPLACEMENT_KEY).unwrap(),
        Some(pending[0].1)
    );
    assert!(mirror_crash_open(fx.dir.path(), fx.members.clone()).is_err());
    let members = vec![fx.members[0].clone(), replacement.clone()];
    let pool = mirror_crash_open(fx.dir.path(), members).unwrap();
    assert!(matches!(
        pool.rebuild_replaced_member_report(wrong.clone()),
        Err(PoolError::AlreadyExists)
    ));
    assert!(!wrong.location.root.join(SUPERBLOCK_FILE).exists());
    assert_eq!(meta_db::pending_rebuilds(&db).unwrap(), pending);
    let report = pool
        .rebuild_replaced_member_report(replacement.clone())
        .unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(report.completed_rows, 1);
    assert!(meta_db::pending_rebuilds(&db).unwrap().is_empty());
    assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
    for addr in [first, last] {
        pool.with(|s| {
            assert_eq!(
                s.checked_member_row(addr.slab, addr.row, 1, 1 << addr.slot)?,
                vec![0x75; CLUSTER_SIZE]
            );
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn mirror_crash_a32_dirty_cross_damage_keeps_unverifiable_row_pending() {
    let (fx, file, changed) = mirror_crash_seed(2, 2);
    let pool = fx.open("local", Some(1));
    let unchanged = address(&pool, file, 1);
    assert_eq!((changed.slab, changed.row), (unchanged.slab, unchanged.row));
    mirror_crash_overwrite(&pool, changed).unwrap();
    pool.shutdown(false).unwrap();
    corrupt(&fx, 1, changed);
    corrupt(&fx, 0, unchanged);
    let pool = fx.open("local", None);
    let db = mirror_crash_db(&fx);
    let before = meta_db::degraded_evidence(&db).unwrap();
    let dirty = [(changed.slab, changed.row)];
    assert_eq!(meta_db::write_intents(&db, 1).unwrap(), dirty);
    let report = pool.resync_member_report(fx.members[1].clone()).unwrap();
    assert!(!report.complete);
    assert_eq!(
        (
            report.failed_rows,
            report.completed_rows,
            report.remaining_dirty_rows
        ),
        (1, 0, 1)
    );
    assert_eq!(report.lost_ranges[0].file_id, file);
    assert_eq!(meta_db::write_intents(&db, 1).unwrap(), dirty);
    assert_eq!(meta_db::degraded_evidence(&db).unwrap(), before);
    pool.shutdown(false).unwrap();
    set_cluster_first_byte(&fx, 0, unchanged, 0x51);
    let pool = fx.open("local", None);
    let report = pool.resync_member_report(fx.members[1].clone()).unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(report.completed_rows, 1);
    for id in 0..2 {
        mirror_crash_copy(&fx, id, changed, 0x52);
        mirror_crash_copy(&fx, id, unchanged, 0x51);
    }
}

#[test]
fn mirror_snapshot_restores_same_generation_degraded_overwrite() {
    let fx = Fixture::with_member_count(2);
    let pool = fx.init();
    let file = make(&pool, "mirror");
    pool.write_at(file, 0, &vec![1; CLUSTER_SIZE]).unwrap();
    pool.shutdown_report(true, true).unwrap();
    let pool = fx.open("local", None);
    pool.with(|s| {
        s.roots.remove(&1);
        s.stale.insert(1);
        Ok(())
    })
    .unwrap();
    pool.write_at(file, 0, &vec![2; CLUSTER_SIZE]).unwrap();
    pool.drain_all().unwrap();
    pool.shutdown(false).unwrap();
    let restored = fx.open("restored", None);
    assert_eq!(restored.missing_members(), [1]);
    assert!(read(&restored, file).iter().all(|&byte| byte == 2));
    let report = restored.resync_members_report(fx.members.clone()).unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(report.completed_rows, 1);
    assert!(restored.missing_members().is_empty());
    restored.shutdown(false).unwrap();
    let restored_again = fx.open("restored-again", None);
    assert!(read(&restored_again, file).iter().all(|&byte| byte == 2));
}

#[test]
fn mirror_cross_damage_reads_in_read_only_mode_and_scrub_repairs_each_copy() {
    let fx = Fixture::with_member_count(2);
    let pool = fx.init();
    let file = make(&pool, "mirror");
    pool.write_at(file, 0, &vec![7; 2 * CLUSTER_SIZE]).unwrap();
    pool.drain_all().unwrap();
    let first = address(&pool, file, 0);
    let second = address(&pool, file, 1);
    pool.shutdown(false).unwrap();
    corrupt(&fx, 0, first);
    corrupt(&fx, 1, second);
    let readonly = V6Pool::open(
        fx.members.clone(),
        &fx.dir.path().join("local"),
        V6OpenOptions {
            read_only: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(read(&readonly, file).iter().all(|&byte| byte == 7));
    let check = readonly.scrub(true, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (
            check.mirror_checked,
            check.mirror_corrupt,
            check.mirror_repaired,
            check.mirror_unrecoverable
        ),
        (1, 1, 0, 0)
    );
    readonly.shutdown(false).unwrap();
    let writable = fx.open("local", None);
    let repair = writable.scrub(true, &AtomicBool::new(false)).unwrap();
    assert_eq!((repair.mirror_repaired, repair.parity_checked), (1, 0));
    assert_eq!(
        writable
            .scrub(false, &AtomicBool::new(false))
            .unwrap()
            .mirror_corrupt,
        0
    );
    corrupt(&fx, 0, first);
    corrupt(&fx, 1, first);
    writable.write_at(file, 0, &vec![9; CLUSTER_SIZE]).unwrap();
    writable.drain_all().unwrap();
    let data = read(&writable, file);
    assert!(data[..CLUSTER_SIZE].iter().all(|&byte| byte == 9));
    assert!(data[CLUSTER_SIZE..].iter().all(|&byte| byte == 7));
}

#[test]
fn mirror_batch_publishes_dirty_only_after_definite_survivor_flush() {
    let fx = Fixture::with_member_count(2);
    let pool = fx.init();
    let file = make(&pool, "mirror");
    pool.write_at(file, 0, &vec![1; CLUSTER_SIZE]).unwrap();
    pool.drain_all().unwrap();
    let addr = address(&pool, file, 0);
    let _drain = pool.inner.lock_drain("test");
    pool.with(|s| {
        let slab = s.slab(addr.slab)?;
        let writes = crate::v6::degraded::prepare_mirror_writes(
            &slab,
            &[(addr.slot, vec![2; CLUSTER_SIZE])],
        )?;
        let mut rows = s.begin_drain_rows(
            vec![(
                addr.slab,
                addr.row,
                RedoKind::Rmw,
                writes.into(),
                Publish::default(),
            )],
            0,
        )?;
        let record = rows[0].record.clone();
        let result = |flush_ok| BatchWriteResults {
            rows: [0, 1]
                .into_iter()
                .map(|member_id| RowWriteOutcome {
                    tx_seq: record.tx_seq,
                    slab_id: addr.slab,
                    stripe_idx: addr.row,
                    member_id,
                    write_ok: true,
                    flush_ok: member_id == 0 && flush_ok,
                })
                .collect(),
            errors: Vec::new(),
        };
        s.roots.remove(&1);
        s.stale.insert(1);
        assert!(s.finish_prepared_batch(&mut rows, result(false)).is_err());
        assert!(!s.row_member_dirty(&record, 1)?);
        s.io.enqueue_mirror_patch(
            addr.slab,
            addr.row,
            IoPriority::Meta,
            record
                .member_writes
                .iter()
                .find(|write| write.member_id == 0)
                .unwrap()
                .clone(),
            true,
        )?
        .wait()?;
        s.finish_prepared_batch(&mut rows, result(true))?;
        s.publish_rows(&rows)?;
        assert!(s.row_member_dirty(&record, 1)?);
        assert_eq!(
            meta_db::degraded_evidence(s.db.connection())?
                .1
                .unwrap()
                .missing_member_id,
            1
        );
        s.redo_in_flight = false;
        s.truncate_redo_if_idle()?;
        Ok(())
    })
    .unwrap();
    assert!(read(&pool, file).iter().all(|&byte| byte == 2));
}

#[test]
fn mirror_replacement_reports_partial_progress_and_resumes_after_reopen() {
    let fx = Fixture::with_member_count(2);
    let pool = fx.init();
    let mut files = Vec::new();
    for index in 0..=crate::v6::STRIPE_CLUSTERS {
        let file = make(&pool, &format!("mirror-{index}"));
        pool.write_at(file, 0, &vec![7; CLUSTER_SIZE]).unwrap();
        files.push(file);
    }
    pool.flush_all().unwrap();
    let bad = address(&pool, files[0], 0);
    let good = address(&pool, *files.last().unwrap(), 0);
    assert_ne!(bad.row, good.row);
    pool.shutdown(false).unwrap();
    corrupt(&fx, 0, bad);
    let replacement = SlabMember {
        location: MemberRoot {
            root: fx.dir.path().join("replacement"),
            ..fx.members[1].location.clone()
        },
        hub_id: None,
    };
    fs::create_dir(&replacement.location.root).unwrap();
    let pool = fx.open("local", Some(1));
    attach_test_identities(&pool, std::slice::from_ref(&replacement));
    let partial = pool
        .rebuild_replaced_member_report(replacement.clone())
        .unwrap();
    assert_eq!(
        (
            partial.complete,
            partial.completed_rows,
            partial.failed_rows,
            partial.remaining_dirty_rows
        ),
        (false, 1, 1, 1)
    );
    assert_eq!(partial.lost_ranges[0].file_id, files[0]);
    pool.shutdown(false).unwrap();
    let mut original = OpenOptions::new()
        .write(true)
        .open(fx.bin(0, bad.slab))
        .unwrap();
    original
        .seek(SeekFrom::Start(
            u64::from(bad.row) * crate::v6::STRIPE_SIZE as u64 + u64::from(bad.slot) * CLUSTER,
        ))
        .unwrap();
    original.write_all(&[7]).unwrap();
    original.sync_all().unwrap();
    drop(original);
    let members = vec![fx.members[0].clone(), replacement.clone()];
    let pool = V6Pool::open_with_device_identities(
        members.clone(),
        &fx.dir.path().join("local"),
        V6OpenOptions::default(),
        test_identities(&members),
    )
    .unwrap();
    let resumed = pool.rebuild_replaced_member_report(replacement).unwrap();
    assert!(resumed.complete, "{resumed:?}");
    assert_eq!(resumed.completed_rows, 1);
    assert!(pool.missing_members().is_empty());
    assert!(pool.resync_members_report(fx.members.clone()).is_err());
    assert!(pool.missing_members().is_empty());
}

#[test]
fn accepted_mirror_write_preserves_the_last_pair_against_large_slab_creation() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.with(|s| {
        s.config.member_quota_bytes = Some(SLAB_DISK_BYTES);
        s.invalidate_capacity();
        Ok(())
    })
    .unwrap();
    let small = make(&pool, "accepted");
    let large = make(&pool, "sequential");
    let bytes = vec![0x37; CLUSTER_SIZE];
    let row = vec![0x52; ROW];
    thread::scope(|scope| {
        let (accepted, ready) = std::sync::mpsc::sync_channel(1);
        let pool = &pool;
        let mirror = &bytes;
        let writer = scope.spawn(move || {
            let result = pool.write_at(small, 0, mirror);
            accepted.send(()).unwrap();
            result
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(writer.join().unwrap().unwrap(), CLUSTER_SIZE);
        assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, CLUSTER);
        assert_eq!(
            scope
                .spawn(|| pool.write_at(large, 0, &row))
                .join()
                .unwrap()
                .unwrap(),
            ROW
        );
    });
    pool.drain_all().unwrap();
    pool.with(|s| {
        assert_eq!(s.slab_cache.len(), 1);
        assert_eq!(s.slab_cache.values().next().unwrap().kind, SlabKind::Small);
        Ok(())
    })
    .unwrap();
    assert_eq!(read(&pool, small), bytes);
    assert_eq!(read(&pool, large), row);
}

#[test]
fn missing_local_crcs_allow_read_only_open_and_scrub_establishes_a_baseline() {
    // A move to another PC loses the local checksums. Inspection must still read
    // the data without persisting a CRC, then writable scrub must build a baseline.
    let (fx, file, addr) = mirror_crash_seed(2, 1);
    let meta = fx.dir.path().join("local");
    let crc_dir = meta.join(crate::v6::CRC_DIR_NAME);
    fs::remove_dir_all(&crc_dir).unwrap();
    let readonly = V6Pool::open(
        fx.members.clone(),
        &meta,
        V6OpenOptions { read_only: true, ..Default::default() },
    ).unwrap();
    assert_eq!(read(&readonly, file), vec![0x51; CLUSTER_SIZE]);
    assert_eq!(readonly.scrub(false, &AtomicBool::new(false)).unwrap().damaged_rows, 0);
    readonly.shutdown(false).unwrap();
    assert!(!crc_dir.exists());

    let writable = fx.open("local", None);
    assert_eq!(read(&writable, file), vec![0x51; CLUSTER_SIZE]);
    assert!(!crc_dir.exists());
    assert_eq!(writable.scrub(false, &AtomicBool::new(false)).unwrap().damaged_rows, 0);
    for member in 0..2 {
        assert_eq!(fs::metadata(fx.crc(member, addr.slab)).unwrap().len(), crate::v6::SLAB_CRC_BYTES);
    }
    writable.shutdown(false).unwrap();

    // Once scrub persists the baseline, a later byte flip must be detected.
    corrupt(&fx, 0, addr);
    let writable = fx.open("local", None);
    let report = writable.scrub(false, &AtomicBool::new(false)).unwrap();
    assert_eq!(report.mirror_corrupt, 1);
    writable.shutdown(false).unwrap();
}
