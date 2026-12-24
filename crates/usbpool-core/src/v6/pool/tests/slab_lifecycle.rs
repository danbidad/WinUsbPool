use super::*;

#[test]
fn replacement_rebuilds_released_physical_slots_and_reuses_them() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "retained");
    let bytes = vec![9; 2 * CLUSTER_SIZE];
    pool.write_at(file, 0, &bytes).unwrap();
    pool.flush_all().unwrap();
    let slab = address(&pool, file, 0).slab;
    pool.zero_range(file, 0, 2 * CLUSTER).unwrap();
    drop(pool);

    let degraded = fx.open("local", Some(1));
    let root = fx.dir.path().join("replacement");
    fs::create_dir(&root).unwrap();
    let replacement = SlabMember {
        location: MemberRoot {
            member_id: 1,
            label: "WUP1-replacement".into(),
            root,
        },
        hub_id: None,
    };
    attach_test_identities(&degraded, std::slice::from_ref(&replacement));
    assert_eq!(degraded.rebuild_replaced_member(replacement).unwrap(), 1);
    assert_parity(&degraded, slab, 0);
    degraded.write_at(file, 0, &bytes).unwrap();
    degraded.drain_all().unwrap();
    assert_eq!(read(&degraded, file), bytes);
    assert_eq!(address(&degraded, file, 0).slab, slab);
    assert_parity(&degraded, slab, 1);
}

#[test]
fn compaction_yields_to_a_waiting_foreground_write_after_a_partial_batch() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.override_cache(Some(CacheMode::WriteBack), Some(0), None)
        .unwrap();
    let foreground = make(&pool, "foreground");
    pool.write_at(foreground, 0, &vec![0x35; CLUSTER_SIZE])
        .unwrap();
    pool.drain_all().unwrap();
    let destination = address(&pool, foreground, 0).slab;
    let slab_state = |state, value| {
        pool.with(|s| {
            s.commit(|tx| {
                tx.execute(
                    "UPDATE slabs SET state=?1 WHERE slab_id=?2",
                    params![value, destination],
                )?;
                Ok(())
            })?;
            s.slab_cache.get_mut(&destination).unwrap().state = state;
            Ok(())
        })
        .unwrap()
    };
    slab_state(SlabState::Draining, 1);

    let moved = make(&pool, "moving");
    let bytes = vec![0x73; 10 * crate::v6::STRIPE_SIZE];
    pool.write_at(moved, 0, &bytes).unwrap();
    pool.drain_all().unwrap();
    let source = address(&pool, moved, 0).slab;
    assert_ne!(source, destination);
    slab_state(SlabState::Active, 0);
    assert_eq!(
        pool.with(|s| s.compact_small_batch(source, 30)).unwrap(),
        (0, true)
    );
    assert_eq!(address(&pool, moved, 0).slab, destination);
    assert_eq!(
        address(&pool, moved, 9 * crate::v6::STRIPE_CLUSTERS as u64).slab,
        source
    );
    pool.with(super::space_cache::assert_oracles).unwrap();

    pool.with(|s| {
        s.draining_files.insert(foreground);
        Ok(())
    })
    .unwrap();
    let patch = vec![0x46; CLUSTER_SIZE];
    thread::scope(|scope| {
        let writer = scope.spawn(|| pool.write_at(foreground, 0, &patch));
        let queued = wait_for_state(&pool, |_| {
            pool.inner.foreground_writes.load(Ordering::Acquire) > 0
        });
        let (done, completion) = std::sync::mpsc::channel();
        let pool = &pool;
        let compaction = scope.spawn(move || {
            done.send(pool.compact_slabs(30)).unwrap();
        });
        let early = completion.recv_timeout(Duration::from_millis(200));
        pool.with(|s| {
            s.draining_files.remove(&foreground);
            Ok(())
        })
        .unwrap();
        pool.inner.drain_done.notify_all();
        assert_eq!(writer.join().unwrap().unwrap(), CLUSTER_SIZE);
        assert!(queued, "foreground write did not reach the file gate");
        assert!(
            matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "compaction completed while a foreground write was queued: {early:?}"
        );
        assert_eq!(
            completion
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap(),
            1
        );
        compaction.join().unwrap();
    });
    pool.drain_all().unwrap();
    fx.assert_removed(source);
    assert_eq!(read(&pool, moved), bytes);
    assert_eq!(read(&pool, foreground), patch);
}

#[test]
fn compact_sparse_small_slabs_moves_live_files_and_recovers_physical_space() {
    let fx = Fixture::new();
    let pool = fx.init();
    let mut files = Vec::new();
    for i in 0..8 {
        if i == 4 {
            pool.flush_all().unwrap();
            pool.with(|s| {
                s.commit(|tx| {
                    tx.execute("UPDATE slabs SET state=1", [])?;
                    Ok(())
                })
            })
            .unwrap();
            pool.with(|s| {
                for slab in s.slab_cache.values_mut() {
                    slab.state = SlabState::Draining;
                }
                Ok(())
            })
            .unwrap();
        }
        let file = make(&pool, &format!("f{i}"));
        pool.write_at(file, 0, &vec![i as u8 + 1; CLUSTER_SIZE])
            .unwrap();
        files.push(file);
    }
    pool.flush_all().unwrap();
    let old = address(&pool, files[0], 0).slab;
    let new = address(&pool, files[4], 0).slab;
    assert_ne!(old, new);
    pool.with(|s| {
        s.commit(|tx| {
            tx.execute("UPDATE slabs SET state=0", [])?;
            Ok(())
        })?;
        s.slab_cache.get_mut(&old).unwrap().state = SlabState::Active;
        Ok(())
    })
    .unwrap();
    for i in [1, 2, 3, 5, 6, 7] {
        pool.delete_path(&format!("f{i}")).unwrap();
    }
    let before = pool.volume_space().unwrap();
    assert_eq!(pool.compact_slabs(30).unwrap(), 1);
    fx.assert_removed(new);
    assert_eq!(address(&pool, files[4], 0).slab, old);
    assert_eq!(read(&pool, files[4]), vec![5; CLUSTER_SIZE]);
    assert_eq!(read(&pool, files[0]), vec![1; CLUSTER_SIZE]);
    let after = pool.volume_space().unwrap();
    assert!(after.physical_usable_free_bytes > before.physical_usable_free_bytes);
}

// 계약: s-{hex}.bin/.crc 파일명만 슬랩 ID로 파싱한다.
// 이유: 스냅샷 복원 후 디스크의 기존 슬랩 파일을 건너뛰기 위한 max_existing_slab_id 기준.
// 근거: 2026-12-20 WUP5 slab 3 재사용 및 CRC32C 불일치 장애 분석.
#[test]
fn parse_slab_file_id_accepts_only_valid_hex_names() {
    assert_eq!(crate::v6::parse_slab_file_id("s-0001.bin"), Some(1));
    assert_eq!(crate::v6::parse_slab_file_id("s-000a.crc"), Some(0x0a));
    assert_eq!(crate::v6::parse_slab_file_id("s-1a2b.bin"), Some(0x1a2b));
    assert_eq!(crate::v6::parse_slab_file_id("s-.bin"), None);
    assert_eq!(crate::v6::parse_slab_file_id("s-000g.bin"), None);
    assert_eq!(crate::v6::parse_slab_file_id("s-0001.tmp"), None);
    assert_eq!(crate::v6::parse_slab_file_id("other.bin"), None);
}

// 계약: 디스크 data/에 기존 슬랩 파일(s-0001/s-0003)이 남아 있고 DB의 next_slab_id가 1일 때,
//       재오픈 시 next_slab_id를 max_existing_slab_id + 1 이상으로 끌어올려 기존 파일을 보존한다.
// 이유: 과거 스냅샷 복원 직후 FreshZero가 기존 슬랩을 덮어써 CRC32C mismatch 및 데이터 손상을 일으키는 문제 방지.
// 근거: 2026-12-20 WUP5(m4) slab 3, row 4/40 조사 결과.
#[test]
fn reopen_advances_next_slab_id_past_existing_slab_files() {
    let fx = Fixture::new();
    let pool = fx.init();
    drop(pool);

    // Simulate leftover s-0001 and s-0003 files with non-zero bytes on member 0.
    let data0 = fx.members[0].location.root.join(crate::v6::DATA_DIR_NAME);
    fs::create_dir_all(&data0).unwrap();
    let sentinel_bin = vec![0xA5u8; 64];
    let sentinel_crc = vec![0x5Au8; 16];
    fs::write(data0.join(slab_bin_name(1)), &sentinel_bin).unwrap();
    fs::write(data0.join(slab_crc_name(1)), &sentinel_crc).unwrap();
    fs::write(data0.join(slab_bin_name(3)), &sentinel_bin).unwrap();
    fs::write(data0.join(slab_crc_name(3)), &sentinel_crc).unwrap();

    let reopened = fx.open("local", None);
    let next_id: u32 = reopened
        .with(|s| {
            Ok(s.db.connection().query_row(
                "SELECT next_slab_id FROM pool_state WHERE id=1",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert!(next_id >= 4, "expected next_slab_id >= 4, got {next_id}");

    let f = make(&reopened, "after_rollback");
    reopened.write_at(f, 0, &vec![3u8; CLUSTER_SIZE]).unwrap();
    reopened.flush_all().unwrap();
    let addr = address(&reopened, f, 0);
    assert!(addr.slab >= 4, "reused existing slab id {}", addr.slab);
    assert_eq!(
        fs::read(data0.join(slab_bin_name(1))).unwrap(),
        sentinel_bin
    );
    assert_eq!(
        fs::read(data0.join(slab_crc_name(1))).unwrap(),
        sentinel_crc
    );
    assert_eq!(
        fs::read(data0.join(slab_bin_name(3))).unwrap(),
        sentinel_bin
    );
    assert_eq!(
        fs::read(data0.join(slab_crc_name(3))).unwrap(),
        sentinel_crc
    );
}

// 계약: (1) ensure_slab_members(create_new=true)는 기존 파일을 AlreadyExists로 거부하고 내용을 보존한다.
//       (2) ensure_slab_members(create_new=false)는 크기가 맞는 기존 파일을 계속 열어 중단된 생성 복구를 허용한다.
//       (3) create_slab 사전 충돌 검사 실패 시 DB slabs 테이블에 state=2(Creating) 행을 남기지 않는다.
// 이유: 재오픈 시 state=2 행이 남아 기존 파일을 활성화하는 회귀 구멍을 완전히 차단.
// 근거: 2026-12-20 WUP5 CRC32C 수정 설계 검토(zjpw).
#[test]
fn ensure_slab_rejects_existing_on_create_new_and_leaves_no_creating_row() {
    let fx = Fixture::new();
    let pool = fx.init();

    // Create valid-sized existing files for slab 9 on member 0 with a non-zero marker.
    let data0 = fx.members[0].location.root.join(crate::v6::DATA_DIR_NAME);
    fs::create_dir_all(&data0).unwrap();
    let bin9 = data0.join(slab_bin_name(9));
    let crc9 = fx.crc(0, 9);
    fs::create_dir_all(crc9.parent().unwrap()).unwrap();
    {
        let mut f = fs::File::create(&bin9).unwrap();
        f.set_len(crate::v6::SLAB_BYTES).unwrap();
        use std::io::Write;
        f.write_all(&[0xCC; 16]).unwrap();
    }
    {
        let mut f = fs::File::create(&crc9).unwrap();
        f.set_len(crate::v6::SLAB_CRC_BYTES).unwrap();
        use std::io::Write;
        f.write_all(&[0xDD; 8]).unwrap();
    }

    // (1) create_new=true must fail with AlreadyExists.
    let err = pool
        .with(|s| {
            let res = s.io.ensure_slab_members([0u32], 9, true);
            Ok(res.into_iter().next().unwrap())
        })
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(err, PoolError::MemberIo { ref source, .. } if source.kind() == io::ErrorKind::AlreadyExists),
        "unexpected error: {err:?}"
    );
    // Verify sentinel bytes intact.
    {
        use std::io::Read;
        let mut buf = [0u8; 16];
        fs::File::open(&bin9).unwrap().read_exact(&mut buf).unwrap();
        assert_eq!(buf, [0xCC; 16]);
    }

    // (2) create_new=false continues to open existing valid-sized files.
    pool.with(|s| {
        let res = s.io.ensure_slab_members([0u32], 9, false);
        for item in res {
            item?;
        }
        Ok(())
    })
    .unwrap();

    // (3) ensure_slab_id_unused rejects slab 9 before any DB insert, leaving no state=2 row.
    let precheck_err = pool
        .with(|s| {
            let slab = Slab {
                slab_id: 9,
                kind: SlabKind::Large,
                members: vec![0, 1, 2],
                state: SlabState::Draining,
            };
            s.ensure_slab_id_unused(&slab)
        })
        .unwrap_err();
    assert!(
        matches!(precheck_err, PoolError::MemberIo { member_id: 0, .. })
            && precheck_err
                .to_string()
                .contains("slab file already exists"),
        "unexpected precheck error: {precheck_err:?}"
    );
    let creating_rows: u32 = pool
        .with(|s| {
            Ok(s.db.connection().query_row(
                "SELECT COUNT(*) FROM slabs WHERE slab_id=9 AND state=2",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(creating_rows, 0);
}
