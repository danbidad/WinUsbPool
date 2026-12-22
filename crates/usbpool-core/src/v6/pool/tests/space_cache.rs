use super::*;
use crate::v6::pool::space::DbStats;

pub(super) fn assert_oracles(state: &mut State) -> Result<()> {
    let db = state.db.connection();
    assert_eq!(DbStats::cached(db)?, DbStats::oracle(db)?);
    if state.conservative_small_writable.is_none() {
        state.small_writable_cached(u64::MAX)?;
    }
    let mut allocator = state.allocator_from_disk_cache()?;
    let mut oracle = state.allocator_from_disk_cache_oracle()?;
    assert_eq!(
        allocator.small_writable_bytes(),
        oracle.small_writable_bytes()
    );
    for (member, expected) in allocator.members_mut().iter().zip(oracle.members_mut()) {
        assert_eq!(member.committed_slabs, expected.committed_slabs);
    }
    assert!(state.conservative_small_writable.unwrap() <= oracle.small_writable_bytes());
    Ok(())
}

#[test]
fn space_cache_write_truncate_delete_compact_and_format() {
    for mode in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(Some(mode), None, None).unwrap();
        pool.with(assert_oracles).unwrap();
        let small = make(&pool, "small");
        let large = make(&pool, "large");
        pool.write_at(small, 0, &[0x21; 2 * CLUSTER_SIZE]).unwrap();
        pool.flush_all().unwrap();
        pool.with(assert_oracles).unwrap();
        let hold = pool
            .reserve_write_space(Some(small), None, CLUSTER)
            .unwrap();
        pool.with(assert_oracles).unwrap();
        drop(hold);
        pool.write_at(large, 0, &vec![0x22; ROW]).unwrap();
        pool.flush_all().unwrap();
        pool.with(assert_oracles).unwrap();
        pool.set_file_size(small, CLUSTER).unwrap();
        pool.with(assert_oracles).unwrap();
        pool.delete_path("large").unwrap();
        pool.with(assert_oracles).unwrap();
        pool.compact_slabs(30).unwrap();
        pool.with(assert_oracles).unwrap();
        pool.format_contents().unwrap();
        pool.with(assert_oracles).unwrap();
        let stats = pool.stats_nonblocking().unwrap();
        assert_eq!(stats.logical_usb_bytes, 0);
        assert_eq!(stats.large_used_bytes + stats.small_used_bytes, 0);
        assert_eq!(stats.dirty_write_intent_rows, 0);
    }
}

#[test]
fn space_cache_commit_failure_preserves_wb_reservations() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let file = make(&pool, "live");
    pool.write_at(file, 0, &[0x44; CLUSTER_SIZE]).unwrap();
    pool.with(|state| {
        state.admit_wb_file_for_flush(file)?;
        assert_oracles(state)?;
        assert!(!state.wb_rows.is_empty() && !state.wb_reserved.is_empty());
        let queued: Vec<_> = state.wb_rows.keys().copied().collect();
        let reserved = state.wb_reserved.clone();
        state.db.connection().execute_batch(
            "CREATE TEMP TABLE stats_test_parent(id INTEGER PRIMARY KEY);
             CREATE TEMP TABLE stats_test_child(id INTEGER REFERENCES stats_test_parent
                 DEFERRABLE INITIALLY DEFERRED);",
        )?;
        let key = queued[0];
        for mode in [SyncMode::Normal, SyncMode::Full] {
            let before = DbStats::cached(state.db.connection())?;
            let mut reached_commit = false;
            let result = state.commit_with_sync(mode, |tx| {
                meta_db::set_write_intent(tx, key.slab_id, key.stripe_idx, 0, true)?;
                meta_db::put_extent(
                    tx,
                    Address {
                        slab: key.slab_id,
                        row: key.stripe_idx,
                        slot: 0,
                    }
                    .run(file, 0, 1),
                )?;
                meta_db::set_stripe_mask(tx, key.slab_id, key.stripe_idx, 1)?;
                tx.execute("INSERT INTO stats_test_child VALUES (1)", [])?;
                reached_commit = true;
                Ok(())
            });
            assert!(reached_commit && result.is_err());
            assert_eq!(state.wb_rows.keys().copied().collect::<Vec<_>>(), queued);
            assert_eq!(state.wb_reserved, reserved);
            assert!(state.conservative_small_writable.is_none());
            assert_eq!(DbStats::cached(state.db.connection())?, before);
            assert_oracles(state)?;
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn space_cache_tracks_creating_and_reclaiming_slabs() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let id = pool
        .with(|state| {
            assert_oracles(state)?;
            let mut allocator = state.allocator()?;
            let (_, slab) = state.begin_create_slab(&mut allocator, SlabKind::Small)?;
            assert_oracles(state)?;
            state.finish_creating(&slab, true)?;
            assert_oracles(state)?;
            Ok(slab.slab_id)
        })
        .unwrap();
    assert_eq!(pool.stats_nonblocking().unwrap().slabs_small, 1);
    pool.with(|state| {
        state.commit(|tx| {
            tx.execute("UPDATE slabs SET state=3 WHERE slab_id=?1", [id])?;
            tx.execute("DELETE FROM free_rows WHERE slab_id=?1", [id])?;
            Ok(())
        })?;
        assert_oracles(state)
    })
    .unwrap();
    assert_eq!(pool.stats_nonblocking().unwrap().slabs_small, 1);
    assert_eq!(pool.compact_slabs(30).unwrap(), 1);
    pool.with(assert_oracles).unwrap();
    assert_eq!(pool.stats_nonblocking().unwrap().slabs_small, 0);
}

#[test]
fn space_cache_intents_distinguish_reserved_and_live_rows() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteThrough), None, None)
        .unwrap();
    let file = make(&pool, "intent");
    pool.write_at(file, 0, &[0x38; CLUSTER_SIZE]).unwrap();
    pool.flush_all().unwrap();
    let addr = address(&pool, file, 0);
    let members = pool.with(|s| Ok(s.slab(addr.slab)?.members)).unwrap();
    let empty = (addr.row + 1) % SLAB_STRIPES as u8;
    pool.with(|state| {
        assert_oracles(state)?;
        state.commit_with_sync(SyncMode::Normal, |tx| {
            for id in members {
                meta_db::set_write_intent_with_epoch(tx, addr.slab, addr.row, id, 1)?;
                meta_db::set_write_intent_with_epoch(tx, addr.slab, empty, id, 1)?;
            }
            Ok(())
        })?;
        assert_oracles(state)
    })
    .unwrap();
    assert_eq!(pool.stats_nonblocking().unwrap().dirty_write_intent_rows, 1);
    pool.set_file_size(file, 0).unwrap();
    pool.with(assert_oracles).unwrap();
    assert_eq!(pool.stats_nonblocking().unwrap().dirty_write_intent_rows, 0);
    pool.with(|state| {
        state.commit(|tx| meta_db::set_write_intent_with_epoch(tx, addr.slab, empty, 0, 0))?;
        assert_oracles(state)
    })
    .unwrap();
    assert_eq!(pool.stats_nonblocking().unwrap().dirty_write_intent_rows, 1);
}
