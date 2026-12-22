use super::*;

fn check_lookup(pool: &V6Pool, other: u64) {
    assert_eq!(pool.stat_path("other").unwrap().id, other);
    assert_eq!(pool.stat_id(other).unwrap().name, "other");
    assert!(pool
        .list_dir_by_id(ROOT)
        .unwrap()
        .iter()
        .any(|entry| entry.id == other));
    assert!(pool.volume_space().unwrap().effective_total_bytes > 0);
}

#[test]
fn slow_member_does_not_block_lookups_or_followup_full_rows() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "copy");
    let other = make(&pool, "other");
    pool.set_hub_write_limits(BTreeMap::from([(0, 1)]), BTreeMap::from([(1, 1)]))
        .unwrap();
    pool.write_at(file, 0, &vec![0x31; ROW]).unwrap();
    pool.flush_all().unwrap();

    let limiter = pool.with(|s| Ok(Arc::clone(&s.limiter))).unwrap();
    let permit = limiter.acquire(Some(1));
    let data = vec![0x52; 40 * ROW];
    let (send, receive) = std::sync::mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(|| {
            send.send(pool.write_at(file, ROW as u64, &data)).unwrap();
        });
        let result = receive.recv_timeout(Duration::from_secs(10));
        if result.is_err() {
            drop(permit);
            panic!("fast member progress stalled");
        }
        assert_eq!(result.unwrap().unwrap(), data.len());
        check_lookup(&pool, other);
        assert!(pool.inner.scheduler.is_straggler(0));
        assert!(wait_for_state(&pool, |s| s
            .wb_rows
            .values()
            .all(|row| row.prepared.is_none())));
        assert_eq!(pool.inner.scheduler.stats().spill_bytes, 0);
        let mut expected = vec![0x31; ROW];
        expected.extend_from_slice(&data);
        assert_eq!(read(&pool, file), expected);
        drop(permit);
    });
    pool.flush_all().unwrap();
}

#[test]
fn large_slab_creation_wait_releases_state() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "copy");
    let other = make(&pool, "other");
    pool.set_hub_write_limits(BTreeMap::from([(0, 1)]), BTreeMap::from([(1, 1)]))
        .unwrap();
    let limiter = pool.with(|s| Ok(Arc::clone(&s.limiter))).unwrap();
    thread::scope(|scope| {
        let permit = limiter.acquire(Some(1));
        let writer = scope.spawn(|| pool.write_at(file, 0, &vec![0x42; ROW]));
        let creating = wait_for_state(&pool, |s| {
            s.slab_cache
                .values()
                .any(|slab| slab.kind == SlabKind::Large && slab.state == SlabState::Draining)
        });
        let (done, result) = std::sync::mpsc::channel();
        let pool = &pool;
        scope.spawn(move || {
            check_lookup(pool, other);
            done.send(()).unwrap();
        });
        let lookup = result.recv_timeout(Duration::from_secs(10));
        drop(permit);
        assert!(
            creating,
            "slab reservation was not visible during the USB wait"
        );
        lookup.expect("lookups blocked behind slab creation");
        assert_eq!(writer.join().unwrap().unwrap(), ROW);
    });
    pool.drain_all().unwrap();
    assert_eq!(read(&pool, file), vec![0x42; ROW]);
}
