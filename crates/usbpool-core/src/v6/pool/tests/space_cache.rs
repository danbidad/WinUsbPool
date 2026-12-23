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
        pool.refresh_stats_summary_nonblocking();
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
    pool.refresh_stats_summary_nonblocking();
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
    pool.refresh_stats_summary_nonblocking();
    assert_eq!(pool.stats_nonblocking().unwrap().slabs_small, 1);
    assert_eq!(pool.compact_slabs(30).unwrap(), 1);
    pool.with(assert_oracles).unwrap();
    pool.refresh_stats_summary_nonblocking();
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
    pool.refresh_stats_summary_nonblocking();
    assert_eq!(pool.stats_nonblocking().unwrap().dirty_write_intent_rows, 1);
    pool.set_file_size(file, 0).unwrap();
    pool.with(assert_oracles).unwrap();
    pool.refresh_stats_summary_nonblocking();
    assert_eq!(pool.stats_nonblocking().unwrap().dirty_write_intent_rows, 0);
    pool.with(|state| {
        state.commit(|tx| meta_db::set_write_intent_with_epoch(tx, addr.slab, empty, 0, 0))?;
        assert_oracles(state)
    })
    .unwrap();
    pool.refresh_stats_summary_nonblocking();
    assert_eq!(pool.stats_nonblocking().unwrap().dirty_write_intent_rows, 1);
}

fn t2_seed_small(pool: &V6Pool, clusters: usize) -> (u64, Address) {
    let file = make(pool, "seed");
    pool.with(|state| {
        let seq = state.next_tx()?;
        let data = (0..clusters)
            .map(|i| (i as u64, vec![0x41; CLUSTER_SIZE]))
            .collect::<Vec<_>>();
        state.stage.stage_write_with_size_and_clear(
            file,
            seq,
            &data,
            clusters as u64 * CLUSTER,
            None,
            &[],
        )?;
        Ok(())
    })
    .unwrap();
    pool.drain_all().unwrap();
    pool.with(|state| {
        state.clear_wb_reservations()?;
        assert!(state.wb_rows.is_empty());
        Ok(())
    })
    .unwrap();
    (file, address(pool, file, 0))
}

// Saturate the other rows synthetically so the regression exercises a single
// partially occupied row without writing a full slab of fixture data.
fn t2_limit_small_slots(pool: &V6Pool, addr: Address, live: u128) {
    pool.with(|state| {
        let width = state.slab(addr.slab)?.row_clusters(state.config.raid_mode);
        let full = u128::MAX >> (128 - width);
        state.commit(|tx| {
            for row in 0..SLAB_STRIPES as u8 {
                meta_db::set_stripe_mask(
                    tx,
                    addr.slab,
                    row,
                    if row == addr.row { live } else { full },
                )?;
            }
            tx.execute("DELETE FROM free_rows WHERE slab_id=?1", [addr.slab])?;
            Ok(())
        })?;
        state.reload_allocation_cache()
    })
    .unwrap();
}

#[test]
fn t2_partial_slot_reuse_requires_full_barrier() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let (file, first) = t2_seed_small(&pool, 2);
    let freed = address(&pool, file, 1);
    assert_eq!((first.slab, first.row), (freed.slab, freed.row));
    let key = RowKey {
        slab_id: freed.slab,
        stripe_idx: freed.row,
    };
    pool.set_file_size(file, CLUSTER).unwrap();
    pool.with(|state| {
        let bit = 1 << freed.slot;
        assert_eq!(state.quarantine_slots[&key], bit);
        assert!(state.db.has_unsynced_normal());
        let mut before = state.allocator()?;
        while let Ok(slot) = before.allocate_clusters(SlabKind::Small, 1) {
            assert!(
                slot.slab_id != freed.slab
                    || slot.stripe_idx != freed.row
                    || slot.cluster_mask != bit
            );
        }
        assert!(state.sync_meta_wal_and_release_quarantine()?);
        assert!(state.quarantine_slots.is_empty());
        let after = state.allocator()?.allocate_clusters(SlabKind::Small, 1)?;
        assert_eq!(
            (after.slab_id, after.stripe_idx, after.cluster_mask),
            (freed.slab, freed.row, bit)
        );
        Ok(())
    })
    .unwrap();
}

#[test]
fn t2_drain_replans_partial_allocation_and_adds_small_slab_without_aliases() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let (seed, first) = t2_seed_small(&pool, 2);
    let freed = address(&pool, seed, 1);
    let full = pool
        .with(|s| Ok((1u128 << s.slab(first.slab)?.row_clusters(s.config.raid_mode)) - 1))
        .unwrap();
    let free = full.trailing_ones() - 1;
    assert_ne!(free, freed.slot as u32);
    t2_limit_small_slots(&pool, first, full & !(1 << free));
    pool.set_file_size(seed, CLUSTER).unwrap();
    let file = make(&pool, "batch");
    pool.with(|state| {
        let mut initial = state.allocator()?;
        assert_eq!(
            initial.allocate_clusters(SlabKind::Small, 1)?.cluster_mask,
            1 << free
        );
        assert!(matches!(
            initial.allocate_clusters(SlabKind::Small, 1),
            Err(PoolError::OutOfSpace(_))
        ));
        // Make the first new-slab attempt refresh disk capacity after two
        // slots have already been consumed in the pass-1 allocator.
        let (sampled, available) = state.disk_free_cache.as_mut().unwrap();
        *sampled = Instant::now();
        available.values_mut().for_each(|bytes| *bytes = 0);
        assert!(matches!(
            state.allocator()?.allocate_slab(u32::MAX, SlabKind::Small),
            Err(PoolError::OutOfSpace(_))
        ));
        assert!(state.has_quarantine());
        let seq = state.next_tx()?;
        state.stage.stage_write_with_size_and_clear(
            file,
            seq,
            &(0..3)
                .map(|i| (i, vec![0x60 + i as u8; CLUSTER_SIZE]))
                .collect::<Vec<_>>(),
            3 * CLUSTER,
            None,
            &[],
        )?;
        Ok(())
    })
    .unwrap();
    {
        // The public drain_all synchronizes before planning. Enter through
        // the locked drain used by the background worker to exercise pass 0.
        let _drain = pool.inner.lock_drain("t2_partial_replan");
        pool.inner.drain_locked(None, "t2_partial_replan").unwrap();
    }
    pool.with(|state| {
        assert!(state
            .disk_free_cache
            .as_ref()
            .unwrap()
            .1
            .values()
            .all(|&bytes| bytes > 0));
        Ok(())
    })
    .unwrap();
    let positions: BTreeSet<_> = (0..3)
        .map(|i| {
            let addr = address(&pool, file, i);
            (addr.slab, addr.row, addr.slot)
        })
        .collect();
    assert_eq!(positions.len(), 3);
    assert!(!positions.contains(&(first.slab, first.row, first.slot)));
    assert!(positions.contains(&(freed.slab, freed.row, freed.slot)));
    assert!(positions.contains(&(first.slab, first.row, free as u8)));
    assert_eq!(
        positions
            .iter()
            .map(|addr| addr.0)
            .collect::<BTreeSet<_>>()
            .len(),
        2
    );
    assert_eq!(
        read(&pool, file),
        (0..3)
            .flat_map(|i| vec![0x60 + i; CLUSTER_SIZE])
            .collect::<Vec<_>>()
    );
}

#[test]
fn t2_large_slab_retry_redebits_candidate_before_checking_small_promises() {
    for fits_after_retry in [true, false] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let (file, first) = t2_seed_small(&pool, 2);
        let freed = address(&pool, file, 1);
        let full = pool
            .with(|s| Ok((1u128 << s.slab(first.slab)?.row_clusters(s.config.raid_mode)) - 1))
            .unwrap();
        t2_limit_small_slots(&pool, first, full);
        pool.set_file_size(file, CLUSTER).unwrap();
        pool.with(|state| {
            let mut probe = state.allocator()?;
            let before = probe.small_writable_bytes();
            probe.allocate_slab(u32::MAX, SlabKind::Large)?;
            let after = probe.small_writable_bytes();
            assert!(before > after);
            let pending = after
                + if fits_after_retry {
                    CLUSTER
                } else {
                    2 * CLUSTER
                };
            assert!(pending <= before);
            Ok(pending)
        })
        .and_then(|pending| {
            let _hold = pool.reserve_write_space(None, None, pending)?;
            pool.with(|state| {
                assert_eq!(
                    state.quarantine_slots.values().copied().sum::<u128>(),
                    1 << freed.slot
                );
                let mut allocator = state.allocator()?;
                let result = state.begin_create_slab(&mut allocator, SlabKind::Large);
                assert!(state.quarantine_slots.is_empty());
                if fits_after_retry {
                    let (_, slab) = result?;
                    state.finish_creating(&slab, false)?;
                } else {
                    assert!(matches!(result, Err(PoolError::OutOfSpace(message))
                        if message.contains("space promised to small writes")));
                }
                Ok(())
            })
        })
        .unwrap();
    }
}

#[test]
fn t2_small_assembly_falls_back_with_only_partial_slots() {
    for quarantined in [true, false] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let (file, first) = t2_seed_small(&pool, 2);
        let freed = address(&pool, file, 1);
        let full = pool
            .with(|s| Ok((1u128 << s.slab(first.slab)?.row_clusters(s.config.raid_mode)) - 1))
            .unwrap();
        // Leave one already-reusable partial slot so the foreground write can
        // pass admission without consuming the quarantine barrier.
        let open_slot = full.trailing_ones() - 1;
        t2_limit_small_slots(&pool, first, full & !(1 << open_slot));
        pool.with(|state| {
            state.config.member_quota_bytes = Some(SLAB_DISK_BYTES);
            state.invalidate_capacity();
            Ok(())
        })
        .unwrap();
        pool.set_file_size(file, CLUSTER).unwrap();
        if !quarantined {
            pool.with(|state| state.sync_meta_wal_and_release_quarantine())
                .unwrap();
        }
        let tail = make(&pool, "tail");
        pool.note_file_opened(tail);
        pool.write_at(tail, 0, &[0x51; CLUSTER_SIZE]).unwrap();
        pool.note_file_closed(tail);
        pool.with(|state| {
            assert!(state.free_rows_fifo.is_empty());
            assert_eq!(
                state.quarantine_slots.values().copied().sum::<u128>(),
                if quarantined { 1 << freed.slot } else { 0 }
            );
            assert!(matches!(
                state.allocator()?.allocate_slab(u32::MAX, SlabKind::Small),
                Err(PoolError::OutOfSpace(_))
            ));
            assert!(state.streams.get(tail).is_some());
            state.assemble_wb_small_row()?;
            assert!(state.streams.get(tail).is_none());
            assert!(state.stage.contains_cluster(tail, 0));
            assert!(state.quarantine_slots.is_empty());
            Ok(())
        })
        .unwrap();
        pool.drain_all().unwrap();
        let reused = address(&pool, tail, 0);
        assert_eq!(
            (reused.slab, reused.row, reused.slot),
            (freed.slab, freed.row, freed.slot)
        );
        assert_eq!(read(&pool, tail), vec![0x51; CLUSTER_SIZE]);
    }
}
