use super::*;

#[test]
fn pending_redo_preserves_the_first_member_fault_in_last_fault() {
    let mut fx = Fixture::new();
    let label = "Member 1 (Virtual Disk / WUP-VIRTUAL / test-volume)";
    fx.members[0].location.label = label.into();
    let pool = fx.init();
    pool.with(|s| {
        let _ = s.member_failure(0, MemberOp::Write, "member root disappeared".into());
        Ok(())
    })
    .unwrap();

    let first_fault = pool.last_fault().unwrap();
    assert_eq!(first_fault.member_id, Some(0));
    assert!(first_fault.reason.contains(label));
    assert!(first_fault.reason.contains("member root disappeared"));

    pool.with(|s| {
        s.pending = true;
        let error = s.writable().unwrap_err();
        assert!(matches!(
            &error,
            PoolError::PoolFaulted(reason) if reason == "pending Redo must be replayed on reopen"
        ));
        s.remember(&error);
        Ok(())
    })
    .unwrap();

    assert_eq!(pool.last_fault(), Some(first_fault));
}

#[test]
fn replay_watermark_stays_fixed_after_publishing_an_older_pending_row() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.override_cache(Some(CacheMode::WriteThrough), None, None)
        .unwrap();
    let file = make(&pool, "pending");
    pool.write_at(file, 0, &[0x11; CLUSTER_SIZE]).unwrap();
    pool.flush_file(file).unwrap();
    let stripe = make(&pool, "stripe");
    pool.write_at(stripe, 0, &vec![0x22; ROW]).unwrap();
    pool.flush_file(stripe).unwrap();
    let slab_id = address(&pool, stripe, 0).slab;
    let unused_row = (SLAB_STRIPES - 1) as u8;
    leave_redo(&pool, file, 0x33, false);
    pool.with(|s| {
        // Mirror an unrelated commit during the pending drain, without removing its marker.
        s.alloc_seq()?;
        s.commit(|_| Ok(()))?;
        let slab = s.slab(slab_id)?;
        let (kind, writes) = s.prepare_row(
            &slab,
            unused_row,
            &[(0, vec![0x44; CLUSTER_SIZE])],
            true,
            RedoKind::FullStripe,
        )?;
        let abandoned = s.prepare_records(vec![(
            slab_id,
            unused_row,
            kind,
            writes,
            Publish::default(),
        )])?;
        s.redo.append_and_sync(&abandoned[0].record)?;
        Ok(())
    })
    .unwrap();
    drop(pool);

    let reopened = fx.open("local", None);
    assert_eq!(read(&reopened, file), vec![0x33; CLUSTER_SIZE]);
    reopened
        .with(|s| {
            for member in s.slab(slab_id)?.members {
                assert_eq!(
                    s.io.read_clusters(member, slab_id, unused_row, 1)?,
                    vec![0; CLUSTER_SIZE]
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn reopen_skips_unpublished_full_stripe_batch() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.override_cache(Some(CacheMode::WriteThrough), None, None)
        .unwrap();
    let file = make(&pool, "published");
    let data = vec![0x5a; ROW];
    pool.write_at(file, 0, &data).unwrap();
    pool.flush_file(file).unwrap();
    let slab_id = address(&pool, file, 0).slab;
    pool.with(|s| {
        let slab = s.slab(slab_id)?;
        let mut rows = Vec::new();
        for row in [1, 2] {
            let changes = [(0, vec![row; CLUSTER_SIZE])];
            let (kind, writes) = s.prepare_row(&slab, row, &changes, true, RedoKind::FullStripe)?;
            rows.push((slab_id, row, kind, writes, Publish::default()));
        }
        for row in s.prepare_records(rows)? {
            s.redo.append_and_sync(&row.record)?;
        }
        Ok(())
    })
    .unwrap();
    drop(pool);

    let reopened = fx.open("local", None);
    assert_eq!(read(&reopened, file), data);
    reopened
        .with(|s| {
            assert!(s.redo.replay_pending(s.pool_id, s.generation)?.is_empty());
            for member in s.slab(slab_id)?.members {
                for row in [1, 2] {
                    assert_eq!(
                        s.io.read_clusters(member, slab_id, row, 1)?,
                        vec![0; CLUSTER_SIZE]
                    );
                }
            }
            Ok(())
        })
        .unwrap();
}

fn leave_redo(pool: &V6Pool, file: u64, value: u8, partial: bool) -> Address {
    let addr = address(pool, file, 0);
    pool.with(|s| {
        let slab = s.slab(addr.slab)?;
        let (kind, writes) = s.prepare_row(
            &slab,
            addr.row,
            &[(addr.slot, vec![value; CLUSTER_SIZE])],
            false,
            RedoKind::Rmw,
        )?;
        let record = RedoRecord {
            kind,
            flags: 0,
            tx_seq: s.next_tx()?,
            pool_id: s.pool_id,
            pool_gen: s.generation,
            slab_id: addr.slab,
            stripe_idx: addr.row,
            member_writes: writes,
        };
        let publish = Publish {
            clear_stage: vec![(file, 0, 1)],
            ..Publish::default()
        };
        s.db.connection().execute(
            "INSERT INTO v6_pending_row VALUES (?1,?2)",
            params![record.tx_seq, serde_json::to_string(&publish)?],
        )?;
        s.redo.append_and_sync(&record)?;
        if partial {
            let write = record.member_writes[0].clone();
            let id = write.member_id;
            s.io.apply_redo(addr.slab, addr.row, IoPriority::Meta, write)?;
            s.io.flush_member(id)?;
        }
        s.pending = true;
        Ok(())
    })
    .unwrap();
    addr
}

#[test]
fn faulted_shutdown_checkpoints_local_stage_and_leaves_redo_for_reopen() {
    use std::io::Read;

    for mode in [CacheMode::WriteBack, CacheMode::WriteThrough] {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(Some(mode), Some(0), None).unwrap();
        let file = make(&pool, "redo");
        pool.write_at(file, 0, &[0x11; CLUSTER_SIZE]).unwrap();
        pool.drain_all().unwrap();

        let staged = make(&pool, "staged");
        pool.write_at(staged, 0, b"local stage").unwrap();
        let addr = leave_redo(&pool, file, 0x33, false);
        let redo_path = fx.dir.path().join("local").join(REDO_FILE);
        let redo_before = fs::read(&redo_path).unwrap();
        assert!(!redo_before.is_empty());
        let slab_members = pool
            .with(|s| Ok(s.slab_cache[&addr.slab].members.clone()))
            .unwrap();
        let member_rows = || {
            slab_members
                .iter()
                .map(|&id| {
                    let mut bin = File::open(fx.bin(id, addr.slab)).unwrap();
                    bin.seek(SeekFrom::Start(
                        u64::from(addr.row) * crate::v6::STRIPE_SIZE as u64,
                    ))
                    .unwrap();
                    let mut row = vec![0; crate::v6::STRIPE_SIZE];
                    bin.read_exact(&mut row).unwrap();
                    row
                })
                .collect::<Vec<_>>()
        };
        let members_before = member_rows();

        assert!(matches!(
            pool.shutdown(true),
            Err(PoolError::PoolFaulted(reason)) if reason == "pending Redo must be replayed on reopen"
        ));
        assert!(pool.inner.state.lock().unwrap().is_some());
        assert!(!pool.threads.lock().unwrap().is_empty());

        let report = pool.shutdown_report(false, true).unwrap();
        assert!(report.local_synced);
        assert!(!report.snapshot_backed_up);
        assert_eq!(report.pending_stage_bytes, CLUSTER);
        assert!(pool.inner.state.lock().unwrap().is_none());
        assert!(*pool.stop.0.lock().unwrap());
        assert!(pool.threads.lock().unwrap().is_empty());
        assert_eq!(fs::read(&redo_path).unwrap(), redo_before);
        assert_eq!(member_rows(), members_before);

        let reopened = fx.open("local", None);
        assert_eq!(read(&reopened, file), vec![0x33; CLUSTER_SIZE]);
        assert_eq!(read(&reopened, staged), b"local stage");
        assert_eq!(fs::metadata(&redo_path).unwrap().len(), 0);
        assert_parity(&reopened, addr.slab, addr.row);
    }
}

#[test]
fn power_loss_replays_before_usb_after_partial_and_with_a_member_missing() {
    for (partial, missing) in [(false, None), (true, None), (true, Some(1))] {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "redo");
        pool.write_at(file, 0, &vec![11; CLUSTER_SIZE]).unwrap();
        pool.drain_all().unwrap();
        let addr = leave_redo(&pool, file, 88, partial);
        pool.with(super::space_cache::assert_oracles).unwrap();
        drop(pool);
        let reopened = fx.open("local", missing);
        reopened.with(super::space_cache::assert_oracles).unwrap();
        assert_eq!(read(&reopened, file), vec![88; CLUSTER_SIZE]);
        assert_eq!(
            fs::metadata(fx.dir.path().join("local").join(REDO_FILE))
                .unwrap()
                .len(),
            0
        );
        if missing.is_some() {
            assert_eq!(reopened.resync_members(fx.members.clone()).unwrap(), 1);
        }
        assert_parity(&reopened, addr.slab, addr.row);
        drop(reopened);
        let reopened = fx.open("local", None);
        assert_eq!(read(&reopened, file), vec![88; CLUSTER_SIZE]);
    }
}

#[test]
fn committed_replay_intent_preserves_following_uncommitted_publish() {
    let fx = Fixture::with_member_count(2);
    let pool = fx.init();
    pool.override_cache(Some(CacheMode::WriteThrough), None, None)
        .unwrap();
    let patched = make(&pool, "patched");
    pool.write_at(patched, 0, &vec![11; CLUSTER_SIZE]).unwrap();
    pool.drain_all().unwrap();

    let batched = make(&pool, "batched");
    pool.write_at(batched, 0, &vec![34; crate::v6::STRIPE_SIZE])
        .unwrap();
    let batched_addr = address(&pool, batched, 0);
    pool.with(|s| {
        let seq = s.next_tx()?;
        s.stage
            .stage_write(patched, seq, &[(0, vec![88; CLUSTER_SIZE])])
    })
    .unwrap();
    let patched_addr = leave_redo(&pool, patched, 88, false);
    pool.with(|s| {
        let records = s.redo.replay_pending(s.pool_id, s.generation)?;
        assert_eq!(records.len(), 2);
        assert!(records[0].tx_seq < s.tx_seq);
        assert_eq!(records[1].tx_seq, s.tx_seq + 1);
        Ok(())
    })
    .unwrap();
    drop(pool);

    let missing = 1;
    let reopened = fx.open("local", Some(missing));
    reopened
        .with(|s| {
            // USB replay alone does not publish the uncommitted row's stage cleanup.
            assert!(s.stage.read_staged_cluster(patched, 0)?.is_none());
            assert!(meta_db::write_intents(s.db.connection(), missing)?
                .contains(&(batched_addr.slab, batched_addr.row)));
            Ok(())
        })
        .unwrap();
    assert_eq!(read(&reopened, patched), vec![88; CLUSTER_SIZE]);
    assert_eq!(read(&reopened, batched), vec![34; crate::v6::STRIPE_SIZE]);
    assert_eq!(reopened.resync_members(fx.members.clone()).unwrap(), 2);
    assert_parity(&reopened, patched_addr.slab, patched_addr.row);
    assert_parity(&reopened, batched_addr.slab, batched_addr.row);
}

#[test]
fn committed_replay_preserves_redo_when_missing_members_exceed_tolerance() {
    for (mode, missing) in [(RaidMode::Raid0, &[0][..]), (RaidMode::Raid5, &[0, 1][..])] {
        let fx = Fixture::new();
        let pool = fx.init_with_mode(mode);
        pool.override_cache(Some(CacheMode::WriteThrough), None, None)
            .unwrap();
        let width = fx.members.len() - usize::from(mode == RaidMode::Raid5);
        let file = make(&pool, "unflushed");
        let data = vec![41; width * crate::v6::STRIPE_SIZE];
        pool.write_at(file, 0, &data).unwrap();
        drop(pool);

        let meta = fx.dir.path().join("local");
        let redo = meta.join(REDO_FILE);
        let before = fs::read(&redo).unwrap();
        assert!(!before.is_empty());
        let survivors = fx
            .members
            .iter()
            .filter(|member| !missing.contains(&member.location.member_id))
            .cloned()
            .collect();
        let result = V6Pool::open(survivors, &meta, V6OpenOptions::default());
        assert!(
            matches!(result, Err(PoolError::MissingMembers { member_ids })
            if member_ids == missing)
        );
        assert_eq!(fs::read(redo).unwrap(), before);
        assert_eq!(read(&fx.open("local", None), file), data);
    }
}

#[test]
fn degraded_overwrite_both_parity_positions_resync_and_lower_width() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "old");
    let mut expected = vec![21; 2 * ROW];
    pool.write_at(file, 0, &expected).unwrap();
    pool.flush_all().unwrap();
    let a = address(&pool, file, 0);
    assert_eq!(a.row, 0);
    drop(pool);
    let degraded = fx.open("local", Some(0));
    assert_eq!(read(&degraded, file), expected);
    for (offset, byte) in [(0, 54), (ROW, 55)] {
        expected[offset..offset + CLUSTER_SIZE].fill(byte);
        degraded
            .write_at(
                file,
                offset as u64,
                &expected[offset..offset + CLUSTER_SIZE],
            )
            .unwrap();
    }
    degraded.drain_all().unwrap();
    assert_eq!(
        degraded
            .with(|s| meta_db::write_intents(s.db.connection(), 0))
            .unwrap(),
        vec![(a.slab, 0), (a.slab, 1)]
    );
    assert_eq!(read(&degraded, file), expected);
    let new = make(&degraded, "new");
    degraded.write_at(new, 0, b"survivors").unwrap();
    degraded.drain_all().unwrap();
    let new_slab = address(&degraded, new, 0).slab;
    assert_eq!(
        degraded.with(|s| Ok(s.slab(new_slab)?.members)).unwrap(),
        vec![1, 2]
    );
    assert_eq!(degraded.resync_members(fx.members.clone()).unwrap(), 2);
    assert_eq!(read(&degraded, file), expected);
    assert_parity(&degraded, a.slab, 0);
    assert_parity(&degraded, a.slab, 1);
    assert_eq!(read(&degraded, new), b"survivors");
}

#[test]
fn newer_pc_fences_old_redo_and_stage() {
    let fx = Fixture::new();
    let a = fx.init();
    let file = make(&a, "travels");
    a.write_at(file, 0, &vec![1; CLUSTER_SIZE]).unwrap();
    a.backup_metadata_snapshot().unwrap();
    a.write_at(file, 0, b"stale stage").unwrap();
    leave_redo(&a, file, 2, false);
    drop(a);
    let b = fx.open("other", None);
    let expected = vec![3; CLUSTER_SIZE];
    b.write_at(file, 0, &expected).unwrap();
    b.shutdown_report(true, true).unwrap();
    let a = fx.open("local", None);
    assert_eq!(read(&a, file), expected);
    assert_eq!(a.with(|s| s.stage.used_bytes()).unwrap(), 0);
    assert_eq!(
        fs::metadata(fx.dir.path().join("local").join(REDO_FILE))
            .unwrap()
            .len(),
        0
    );
}
