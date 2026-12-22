use super::*;

#[test]
fn sequential_rows_bypass_stage_reuse_fifo_and_delete_full_slab() {
    let fx = Fixture::new();
    let pool = fx.init();
    let first = make(&pool, "file");
    let bytes = vec![0xa7; 3 * ROW];
    for (idx, chunk) in bytes.chunks(4096).enumerate() {
        pool.write_at(first, (idx * 4096) as u64, chunk).unwrap();
    }
    pool.flush_all().unwrap();
    pool.with(|s| {
        assert_eq!(s.stage.used_bytes()?, 0);
        assert_eq!(s.streams.ids(), Vec::<u64>::new());
        Ok(())
    })
    .unwrap();
    let trace = pool.io_flight_snapshot();
    assert!(!trace.events.iter().any(|e| e.op == "read"));
    assert_eq!(read(&pool, first), bytes);
    let addr = address(&pool, first, 0);
    assert_eq!(addr.row, 0);
    assert_eq!(
        address(&pool, first, (2 * ROW / CLUSTER_SIZE) as u64).row,
        2
    );
    for row in 3..SLAB_STRIPES {
        pool.write_at(first, (row * ROW) as u64, &bytes[..ROW])
            .unwrap();
    }
    assert_eq!(
        address(
            &pool,
            first,
            ((SLAB_STRIPES - 1) * ROW / CLUSTER_SIZE) as u64
        )
        .row,
        127
    );
    pool.flush_all().unwrap();
    pool.delete_path("file").unwrap();
    let second = make(&pool, "file2");
    pool.write_at(second, 0, &bytes[..ROW]).unwrap();
    let reused = address(&pool, second, 0);
    assert_eq!(reused.slab, addr.slab);
    assert_eq!(reused.row, 0);
    pool.write_at(second, ROW as u64, &bytes[..ROW]).unwrap();
    assert_eq!(address(&pool, second, (ROW / CLUSTER_SIZE) as u64).row, 1);
    pool.flush_all().unwrap();
    pool.delete_path("file2").unwrap();
    assert_eq!(pool.compact_slabs(30).unwrap(), 1);
    fx.assert_removed(addr.slab);
}

#[test]
fn staged_partial_writes_repair_crc_before_updating_parity() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "small");
    let mut expected = vec![0x12; CLUSTER_SIZE];
    pool.write_at(file, 0, &expected).unwrap();
    pool.drain_all().unwrap();
    let addr = address(&pool, file, 0);
    let member = pool
        .with(|s| {
            let slab = s.slab(addr.slab)?;
            Ok(crate::v6::degraded::data_member(
                s.config.raid_mode,
                &slab,
                addr.row,
                addr.slot as usize,
            ))
        })
        .unwrap();
    corrupt(&fx, member, addr);
    assert_eq!(read(&pool, file), expected);
    for i in [19, 77, 137] {
        expected[i..i + 3].copy_from_slice(&[3, 7, 9]);
        pool.write_at(file, i as u64, &[3, 7, 9]).unwrap();
    }
    assert_eq!(pool.with(|s| s.stage.used_bytes()).unwrap(), CLUSTER);
    assert_eq!(read(&pool, file), expected);
    pool.flush_all().unwrap();
    assert_parity(&pool, addr.slab, addr.row);
    assert_eq!(read(&pool, file), expected);
    let fault = pool.last_fault().unwrap();
    assert_eq!(fault.member_id, Some(member));
    assert!(fault.reason.contains("CRC32C mismatch"));
    assert!(fault.reason.contains(&format!("WUP{member}")));
    corrupt(&fx, member, addr);
    let report = pool.scrub(true, &AtomicBool::new(false)).unwrap();
    assert_eq!(report.repaired_rows, 1);
    assert_parity(&pool, addr.slab, addr.row);
}

#[test]
fn zero_range_releases_logical_slots_keeps_parity_and_deletes_only_empty_slab() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "sparse");
    pool.write_at(file, 0, &vec![0; CLUSTER_SIZE]).unwrap();
    pool.drain_all().unwrap();
    assert_eq!(read(&pool, file), vec![0; CLUSTER_SIZE]);
    assert!(pool
        .with(|s| Ok(s.locate(file, 0)?.is_none() && s.slabs()?.is_empty()))
        .unwrap());

    let original = vec![7; 3 * CLUSTER_SIZE];
    pool.write_at(file, 0, &original).unwrap();
    pool.drain_all().unwrap();
    let addr = address(&pool, file, 0);
    let before = pool.volume_space().unwrap();
    pool.zero_range(file, 19, 2 * CLUSTER + 11).unwrap();
    let mut expected = original;
    expected[19..2 * CLUSTER_SIZE + 11].fill(0);
    assert_eq!(read(&pool, file), expected);
    assert!(pool.with(|s| Ok(s.locate(file, 1)?.is_none())).unwrap());
    let mask = pool
        .with(|s| meta_db::stripe_mask(s.db.connection(), addr.slab, addr.row))
        .unwrap()
        .unwrap();
    assert_eq!(mask.count_ones(), 2);
    assert!(pool.volume_space().unwrap().effective_free_bytes > before.effective_free_bytes);
    pool.flush_all().unwrap();
    assert!(fx.bin(0, addr.slab).exists());
    drop(pool);

    let degraded = fx.open("local", Some(1));
    assert_eq!(read(&degraded, file), expected);
    degraded.resync_members(fx.members.clone()).unwrap();
    assert_parity(&degraded, addr.slab, addr.row);
    let reuse = make(&degraded, "reuse");
    degraded.write_at(reuse, 0, &vec![8; CLUSTER_SIZE]).unwrap();
    degraded.drain_all().unwrap();
    let occupied = address(&degraded, reuse, 0);
    assert_eq!(
        (occupied.slab, occupied.row, occupied.slot),
        (addr.slab, addr.row, addr.slot + 1)
    );
    assert_parity(&degraded, addr.slab, addr.row);
    degraded.delete_path("reuse").unwrap();
    degraded.zero_range(file, 0, 3 * CLUSTER).unwrap();
    assert_eq!(read(&degraded, file), vec![0; 3 * CLUSTER_SIZE]);
    assert_eq!(degraded.compact_slabs(30).unwrap(), 1);
    fx.assert_removed(addr.slab);
}
