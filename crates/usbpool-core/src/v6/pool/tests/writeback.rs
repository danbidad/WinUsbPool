use super::*;

#[test]
fn wb_shared_row_publication_waits_for_transitive_predecessors() {
    // T1: R2 links A and B, so durable R3(B) must wait for R1(A).
    // Drive durability in reverse order without depending on USB worker timing.
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let a = make(&pool, "a");
    let b = make(&pool, "b");
    let a_data = vec![0x41; 17 * CLUSTER_SIZE];
    let b_data = vec![0x42; 17 * CLUSTER_SIZE];
    for (file, bytes) in [(a, &a_data), (b, &b_data)] {
        pool.note_file_opened(file);
        pool.write_at(file, 0, bytes).unwrap();
        pool.note_file_closed(file);
    }
    pool.with(|state| {
        for _ in 0..3 {
            state.assemble_wb_small_row()?;
        }
        let mut rows: Vec<_> = state
            .wb_rows
            .iter()
            .map(|(&key, row)| (row.tx_seq, key, row.files.clone()))
            .collect();
        rows.sort_unstable();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].2, BTreeSet::from([a]));
        assert_eq!(rows[1].2, BTreeSet::from([a, b]));
        assert_eq!(rows[2].2, BTreeSet::from([b]));
        for (_, key, _) in rows.into_iter().skip(1).rev() {
            state.scheduler.spill_rows_durable(|row| row == key)?;
            state.publish_durable_wb_rows()?;
            assert!(meta_db::extents(state.db.connection(), a)?.is_empty());
            assert!(meta_db::extents(state.db.connection(), b)?.is_empty());
        }
        Ok(())
    })
    .unwrap();

    pool.flush_file(b).unwrap();
    assert_eq!(read(&pool, a), a_data);
    assert_eq!(read(&pool, b), b_data);
    drop(pool);
    let pool = fx.open("local", None);
    assert_eq!(read(&pool, a), a_data);
    assert_eq!(read(&pool, b), b_data);
}

#[test]
fn wb_spill_replay_uses_the_exact_epoch() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let file = make(&pool, "spill");
    let bytes = vec![0x46; ROW];
    pool.write_at(file, 0, &bytes).unwrap();
    assert_eq!(read(&pool, file), bytes);
    let (key, epoch, pool_id, generation) = pool
        .with(|state| {
            assert!(meta_db::extents(state.db.connection(), file)?.is_empty());
            let (&key, row) = state.wb_rows.first_key_value().unwrap();
            Ok((key, row.epoch, state.pool_id, state.generation))
        })
        .unwrap();
    pool.flush_file(file).unwrap();
    assert!(pool.inner.scheduler.stats().spill_bytes > 0);
    drop(pool);

    let mut store = SpillStore::new(&fx.dir.path().join("local"), pool_id, generation).unwrap();
    store
        .append(
            1,
            &PendingPiece {
                key,
                epoch: epoch + WB_EPOCH_BLOCK,
                cluster_mask: u16::MAX,
                row_crcs: [0; 16],
                storage: PieceStorage::Ram(Arc::new(vec![0; crate::v6::STRIPE_SIZE])),
                durable: false,
            },
        )
        .unwrap();
    store.sync_active().unwrap();
    drop(store);

    let reopened = fx.open("local", None);
    assert_eq!(read(&reopened, file), bytes);
    assert_parity(&reopened, key.slab_id, key.stripe_idx);
    assert_eq!(reopened.inner.scheduler.stats().spill_bytes, 0);
}

#[test]
fn wb_reconstructs_one_lost_ram_piece_after_usb_quorum() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let file = make(&pool, "published");
    let bytes = vec![0x71; ROW];
    pool.write_at(file, 0, &bytes).unwrap();
    let (key, epoch, io) = pool
        .with(|state| {
            let (&key, row) = state.wb_rows.first_key_value().unwrap();
            Ok((key, row.epoch, Arc::clone(&state.io)))
        })
        .unwrap();
    for id in [1, 2] {
        let scheduler = &pool.inner.scheduler;
        let piece = scheduler.pop_next_submittable(id).unwrap();
        let data = scheduler.piece_payload(id, &piece).unwrap();
        io.apply_redo(
            key.slab_id,
            key.stripe_idx,
            IoPriority::FastWrite,
            RedoMemberWrite {
                member_id: id,
                cluster_mask: piece.cluster_mask,
                row_crcs: piece.row_crcs,
                data_bytes: Arc::unwrap_or_clone(data),
            },
        )
        .unwrap();
        scheduler.complete_inflight(id, key, epoch, true).unwrap();
        let rows = scheduler
            .take_unflushed_if_due(id, 0, Duration::ZERO)
            .unwrap();
        io.flush_member(id).unwrap();
        pool.with(|state| state.finish_wb_member_flush(id, &rows))
            .unwrap();
        assert_eq!(
            pool.with(|state| Ok(state.wb_rows[&key].prepared.is_none()))
                .unwrap(),
            id == 2
        );
    }
    assert_eq!(pool.inner.scheduler.stats().spill_bytes, 0);
    drop(io);
    drop(pool);

    let reopened = fx.open("local", None);
    assert_eq!(read(&reopened, file), bytes);
    assert_parity(&reopened, key.slab_id, key.stripe_idx);
}

#[test]
fn wb_raid0_reports_a_stale_lane() {
    let fx = Fixture::new();
    let pool = fx.init_with_mode(RaidMode::Raid0);
    stop_cleanup_workers(&pool);
    let file = make(&pool, "stripe");
    let row_bytes = fx.members.len() * crate::v6::STRIPE_SIZE;
    pool.write_at(file, 0, &vec![0x45; row_bytes]).unwrap();
    pool.inner.scheduler.mark_stale(0).unwrap();
    assert!(matches!(
        pool.flush_file(file),
        Err(PoolError::MissingMembers { .. })
    ));
    assert!(matches!(
        pool.write_at(file, row_bytes as u64, &[0x46; CLUSTER_SIZE]),
        Err(PoolError::MissingMembers { member_ids }) if member_ids == [0]
    ));
}

#[test]
fn wb_deleted_row_stays_quarantined_until_full_sync_and_completion() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let file = make(&pool, "deleted");
    pool.write_at(file, 0, &vec![0x51; ROW]).unwrap();
    let flight = pool.inner.scheduler.pop_next_submittable(0).unwrap();
    let key = flight.key;
    pool.delete_path("deleted").unwrap();
    pool.with(|state| {
        let slot = (key.slab_id, key.stripe_idx);
        assert!(!state.free_rows_fifo.contains(&slot));
        assert!(!state.quarantine_rows[&key].db_synced);
        super::space_cache::assert_oracles(state)?;
        state.checkpoint_released_rows()?;
        assert!(!state.free_rows_fifo.contains(&slot));
        assert!(state.quarantine_rows[&key].db_synced);
        state
            .scheduler
            .complete_inflight(0, key, flight.epoch, true)?;
        state.release_quarantine(false);
        assert!(state.free_rows_fifo.contains(&slot));
        super::space_cache::assert_oracles(state)?;
        Ok(())
    })
    .unwrap();
}

fn wait_for_wb_test(mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready() {
        assert!(Instant::now() < deadline, "WB test condition timed out");
        thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn wb_idle_workers_wait_for_events_and_join() {
    let fx = Fixture::new();
    let pool = fx.init();
    let wake = &pool.inner.scheduler.wb_wake;
    let workers = fx.members.len();
    wait_for_wb_test(|| wake.waits() >= workers);
    for _ in 0..3 {
        let before = wake.waits();
        thread::sleep(Duration::from_millis(50));
        assert!(wake.waits() - before <= 1);
        wake.notify();
        wait_for_wb_test(|| wake.waits() >= before + workers);
    }
    pool.shutdown(false).unwrap();
    assert!(pool.threads.lock().unwrap().is_empty());
    assert!(wake.generation().is_none());
}

#[test]
fn wb_flush_deadline_follows_oldest_unflushed_row() {
    let dir = tempfile::tempdir().unwrap();
    let scheduler = MemberWriteScheduler::new(
        SpillStore::new(dir.path(), [0; 16], 1).unwrap(),
        (16 * CLUSTER_SIZE) as u64,
        0,
    );
    let complete = |stripe_idx, epoch| {
        let key = RowKey {
            slab_id: 1,
            stripe_idx,
        };
        scheduler
            .enqueue_piece(
                0,
                PendingPiece {
                    key,
                    epoch,
                    cluster_mask: 1,
                    row_crcs: [0; 16],
                    storage: PieceStorage::Ram(Arc::new(vec![0; CLUSTER_SIZE])),
                    durable: false,
                },
                1,
            )
            .unwrap();
        assert_eq!(scheduler.pop_next_submittable(0).unwrap().key, key);
        scheduler.complete_inflight(0, key, epoch, true).unwrap();
        key
    };
    let deadline = || scheduler.flush_deadline(0, WB_FLUSH_BYTES, WB_FLUSH_IDLE);
    assert_eq!(deadline(), None);
    let oldest_row = complete(0, 1);
    let oldest_deadline = deadline().unwrap();
    wait_for_wb_test(|| Instant::now() > oldest_deadline - WB_FLUSH_IDLE);
    complete(1, 2);
    assert_eq!(deadline(), Some(oldest_deadline));
    scheduler.cancel_row(oldest_row).unwrap();
    assert!(deadline().unwrap() > oldest_deadline);
}

#[test]
fn wb_io_completion_before_wait_advances_generation_even_after_receiver_drop() {
    use crate::v6::member_spill::WbWake;

    let mut fx = Fixture::new();
    fx.members[0].hub_id = Some(WB_TEST_HUB);
    let wake = Arc::new(WbWake::default());
    let limiter = Arc::new(HubWriteLimiter::new(NonZeroUsize::new(1).unwrap()));
    let io = SlabIoRuntime::with_options(
        fx.members.clone(),
        &fx.dir.path().join("local"),
        NonZeroUsize::new(DEFAULT_HANDLE_CACHE).unwrap(),
        Arc::clone(&limiter),
    )
    .unwrap()
    .with_wb_wake(Arc::clone(&wake));

    let seen_gen = wake.generation().unwrap();
    let mut flush = io.enqueue_flush_member(0, IoPriority::FastWrite).unwrap();
    wait_for_wb_test(|| wake.generation() != Some(seen_gen));
    assert!(matches!(flush.try_wait(), Some(Ok(()))));
    wake.wait(seen_gen, Some(Instant::now() + Duration::from_secs(1)));
    assert_eq!(wake.waits(), 0);

    let permit = limiter.acquire(Some(WB_TEST_HUB));
    let seen_gen = wake.generation().unwrap();
    drop(
        io.enqueue_member_piece(
            0,
            0,
            IoPriority::FastWrite,
            RedoMemberWrite {
                member_id: 0,
                cluster_mask: 1,
                row_crcs: [0; 16],
                data_bytes: vec![0; CLUSTER_SIZE],
            },
        )
        .unwrap(),
    );
    drop(permit);
    wait_for_wb_test(|| wake.generation() != Some(seen_gen));
}

const WB_TEST_HUB: u32 = 7;

fn prepare_blocked_wb_write(pool: &V6Pool) -> (u64, Arc<HubWriteLimiter>) {
    pool.set_hub_write_limits(
        BTreeMap::from([(0, WB_TEST_HUB)]),
        BTreeMap::from([(WB_TEST_HUB, 1)]),
    )
    .unwrap();
    let warmup = make(pool, "warmup");
    pool.write_at(warmup, 0, &vec![0x50; ROW]).unwrap();
    pool.drain_all().unwrap();
    let file = make(pool, "blocked");
    let limiter = pool.with(|state| Ok(Arc::clone(&state.limiter))).unwrap();
    (file, limiter)
}

fn wait_for_forced_flush(pool: &V6Pool) {
    wait_for_wb_test(|| pool.with(|state| Ok(state.wb_flush_requests == 1)).unwrap());
}

#[test]
fn wb_io_deadline_wakes_forced_flush_on_error() {
    let fx = Fixture::new();
    let pool = fx.init();
    let (file, limiter) = prepare_blocked_wb_write(&pool);
    let started = Instant::now();
    thread::scope(|scope| {
        let permit = limiter.acquire(Some(WB_TEST_HUB));
        pool.write_at(file, 0, &vec![0x51; ROW]).unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let inner = &pool.inner;
        scope.spawn(move || send.send(inner.wait_wb_usb()).unwrap());
        wait_for_forced_flush(&pool);
        let result = receive.recv_timeout(WB_IO_TIMEOUT + Duration::from_secs(10));
        if result.is_err() {
            pool.stop_workers();
        }
        assert!(
            matches!(result.unwrap(), Err(PoolError::MissingMembers { member_ids }) if member_ids == [0])
        );
        assert!(started.elapsed() >= WB_IO_TIMEOUT);
        assert!(pool.inner.scheduler.is_stale(0));
        assert_eq!(pool.with(|state| Ok(state.wb_flush_requests)).unwrap(), 0);
        drop(permit);
    });
}

#[test]
fn wb_cancel_and_late_completion_wake_forced_flush() {
    let fx = Fixture::new();
    let pool = fx.init();
    let (file, limiter) = prepare_blocked_wb_write(&pool);
    thread::scope(|scope| {
        let permit = limiter.acquire(Some(WB_TEST_HUB));
        pool.write_at(file, 0, &vec![0x51; ROW]).unwrap();
        let key = pool
            .with(|state| Ok(*state.wb_rows.first_key_value().unwrap().0))
            .unwrap();
        // This is the only blocked member. It must already own the row before cancellation.
        wait_for_wb_test(|| pool.inner.scheduler.stats().in_flight == 1);
        let (send, receive) = std::sync::mpsc::channel();
        let inner = &pool.inner;
        scope.spawn(move || send.send(inner.wait_wb_usb()).unwrap());
        wait_for_forced_flush(&pool);
        pool.delete_path("blocked").unwrap();
        pool.with(|state| {
            state.checkpoint_released_rows()?;
            assert!(state.quarantine_rows[&key].db_synced);
            Ok(())
        })
        .unwrap();
        for _ in 0..3 {
            inner.scheduler.wb_wake.notify();
            assert!(matches!(
                receive.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
        }
        drop(permit);
        let result = receive.recv_timeout(Duration::from_secs(10));
        if result.is_err() {
            pool.stop_workers();
        }
        result.unwrap().unwrap();
        wait_for_wb_test(|| {
            pool.with(|state| Ok(!state.quarantine_rows.contains_key(&key)))
                .unwrap()
        });
        assert_eq!(pool.with(|state| Ok(state.wb_flush_requests)).unwrap(), 0);
    });
}

#[test]
fn wb_stop_wakes_forced_flush_and_releases_request() {
    let fx = Fixture::new();
    let pool = fx.init();
    let (file, limiter) = prepare_blocked_wb_write(&pool);
    thread::scope(|scope| {
        let permit = limiter.acquire(Some(WB_TEST_HUB));
        pool.write_at(file, 0, &vec![0x51; ROW]).unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let inner = &pool.inner;
        scope.spawn(move || send.send(inner.wait_wb_usb()).unwrap());
        wait_for_forced_flush(&pool);
        stop_cleanup_workers(&pool);
        assert!(matches!(
            receive.recv_timeout(Duration::from_secs(10)).unwrap(),
            Err(PoolError::NotWritable)
        ));
        assert_eq!(pool.with(|state| Ok(state.wb_flush_requests)).unwrap(), 0);
        drop(permit);
    });
}

#[test]
fn t4_published_spill_is_protected_until_namespace_commit_is_durable() {
    for operation in [
        "partial-zero",
        "full-zero",
        "write-zero",
        "delete",
        "replace",
    ] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let file = make(&pool, "target");
        let source = make(&pool, "source");
        let data = vec![0x51; ROW];
        pool.write_at(file, 0, &data).unwrap();
        let flight = pool.inner.scheduler.pop_next_submittable(0).unwrap();
        let key = flight.key;
        let members = pool
            .with(|state| {
                state.sync_wb_locally(Some(file))?;
                let row = &state.wb_rows[&key];
                assert!(row.prepared.is_none());
                assert!(!state.db.has_unsynced_normal());
                assert!(row.members.iter().all(|&id| state.scheduler.spill_durable(
                    id,
                    key,
                    flight.epoch
                )));
                Ok(row.members.clone())
            })
            .unwrap();
        let mutate = || match operation {
            "partial-zero" => pool.zero_range(file, CLUSTER, 2 * CLUSTER),
            "full-zero" => pool.zero_range(file, 0, ROW as u64),
            "write-zero" => pool.write_at(file, 0, &vec![0; ROW]).map(|written| {
                assert_eq!(written, ROW);
            }),
            "delete" => pool.delete_path("target"),
            "replace" => pool.rename("source", "target", true),
            _ => unreachable!(),
        };
        if operation.ends_with("zero") {
            pool.with(|state| {
                state.db.connection().execute_batch(
                    "CREATE TEMP TABLE t4_parent(id INTEGER PRIMARY KEY);
                     CREATE TEMP TABLE t4_child(id INTEGER REFERENCES t4_parent
                         DEFERRABLE INITIALLY DEFERRED);
                     CREATE TEMP TRIGGER t4_fail AFTER UPDATE ON main.stripe_alloc
                     BEGIN INSERT INTO t4_child VALUES (1); END;",
                )?;
                Ok(())
            })
            .unwrap();
        } else {
            inject_node_commit_failure(&pool, "DELETE");
        }
        let error = mutate().unwrap_err();
        assert!(
            error.to_string().contains("FOREIGN KEY constraint failed"),
            "{operation}: {error}"
        );
        pool.with(|state| {
            assert!(state.wb_rows.contains_key(&key));
            assert!(members
                .iter()
                .all(|&id| state.scheduler.spill_durable(id, key, flight.epoch)));
            if operation.ends_with("zero") {
                state.db.connection().execute_batch(
                    "DROP TRIGGER t4_fail; DROP TABLE t4_child; DROP TABLE t4_parent;",
                )?;
            }
            Ok(())
        })
        .unwrap();
        if !operation.ends_with("zero") {
            remove_node_commit_failure(&pool);
        }

        let timings = measure_meta_commits(&pool);
        mutate().unwrap();
        assert!(
            meta_commits(&timings, "v6.meta.commit_full.sql") >= 1,
            "{operation}"
        );
        pool.with(|state| {
            assert!(!state.db.has_unsynced_normal());
            assert!(state.general_busy_row(key));
            assert!(state.scheduler.has_pending_row(key));
            assert!(!state.quarantine_slots.contains_key(&key));
            if operation == "partial-zero" {
                assert!(state.wb_rows.contains_key(&key));
                assert!(members.iter().all(|&id| state.scheduler.spill_durable(
                    id,
                    key,
                    flight.epoch
                )));
                // The live extent still needs its spill. Reopen below drives replay.
                assert!(state.locate(file, 1)?.is_none());
            } else {
                assert!(!state.wb_rows.contains_key(&key));
                assert!(state.quarantine_rows[&key].db_synced);
                assert!(members
                    .iter()
                    .filter(|&&id| id != 0)
                    .all(|&id| { !state.scheduler.spill_durable(id, key, flight.epoch) }));
                assert_ne!(state.allocate_wb_fresh_row(SlabKind::Large)?, key);
                state
                    .scheduler
                    .complete_inflight(0, key, flight.epoch, true)?;
                state.release_quarantine(false);
                assert!(!state.general_busy_row(key));
                assert!(state
                    .free_rows_fifo
                    .contains(&(key.slab_id, key.stripe_idx)));
            }
            Ok(())
        })
        .unwrap();
        drop(pool);
        let reopened = fx.open("local", None);
        stop_cleanup_workers(&reopened);
        assert!(reopened.missing_members().is_empty(), "{operation}");
        reopened
            .with(|state| {
                assert!(!state.wb_rows.contains_key(&key));
                assert!(!state.scheduler.has_pending_row(key));
                Ok(())
            })
            .unwrap();
        match operation {
            "partial-zero" => {
                let mut expected = data;
                expected[CLUSTER_SIZE..2 * CLUSTER_SIZE].fill(0);
                assert_eq!(read(&reopened, file), expected);
            }
            "full-zero" | "write-zero" => assert_eq!(read(&reopened, file), vec![0; ROW]),
            "delete" => assert!(matches!(
                reopened.stat_path("target"),
                Err(PoolError::NotFound)
            )),
            "replace" => assert_eq!(reopened.stat_path("target").unwrap().id, source),
            _ => unreachable!(),
        }
    }
}

#[test]
fn t4_on_usb_partial_release_promotes_to_unsynced_row() {
    let fx = Fixture::new();
    let pool = fx.init();

    let file = make(&pool, "target");
    pool.write_at(file, 0, &vec![0x51; ROW]).unwrap();
    pool.drain_all().unwrap();
    stop_cleanup_workers(&pool);
    let freed = address(&pool, file, 1);
    let key = RowKey {
        slab_id: freed.slab,
        stripe_idx: freed.row,
    };
    pool.with(|state| {
        assert!(!state.wb_rows.contains_key(&key));
        assert!(!state.scheduler.has_pending_row(key));
        Ok(())
    })
    .unwrap();
    let timings = measure_meta_commits(&pool);
    pool.zero_range(file, CLUSTER, 2 * CLUSTER).unwrap();
    pool.with(|state| {
        assert_eq!(state.quarantine_slots[&key], 1 << freed.slot);
        assert!(state.db.has_unsynced_normal());
        Ok(())
    })
    .unwrap();
    pool.delete_path("target").unwrap();
    assert_eq!(meta_commits(&timings, "v6.meta.commit_full.sql"), 0);
    pool.with(|state| {
        assert!(!state.quarantine_slots.contains_key(&key));
        assert!(!state.quarantine_rows[&key].db_synced);
        assert!(state.general_busy_row(key));
        assert!(state.sync_meta_wal_and_release_quarantine()?);
        assert!(!state.general_busy_row(key));
        assert!(state
            .free_rows_fifo
            .contains(&(key.slab_id, key.stripe_idx)));
        Ok(())
    })
    .unwrap();
}

#[test]
fn t4_inflight_quarantine_does_not_trigger_a_placement_barrier() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let file = make(&pool, "pending");
    pool.write_at(file, 0, &vec![0x51; ROW]).unwrap();
    let flight = pool.inner.scheduler.pop_next_submittable(0).unwrap();
    let key = flight.key;
    pool.with(|state| state.clear_wb_reservations()).unwrap();
    pool.delete_path("pending").unwrap();
    let timings = measure_meta_commits(&pool);
    pool.with(|state| {
        assert_eq!(state.quarantine_rows.len(), 1);
        assert!(state.quarantine_rows[&key].intent_cleared);
        assert!(!state.quarantine_rows[&key].db_synced);
        assert!(state.scheduler.has_pending_row(key));
        let eligible = state.placement_members();
        let slab = state.slab(key.slab_id)?;
        assert_eq!(slab.kind, SlabKind::Large);
        assert!(slab.members.iter().all(|id| eligible.contains(id)));
        assert!(!state.has_placeable_quarantined_row(SlabKind::Large, &eligible));

        // Restrict the fixture to the pending row so placement cannot bypass
        // the quarantine decision by finding a different reusable row.
        state.free_rows_fifo.clear();
        state.config.member_quota_bytes = Some(SLAB_DISK_BYTES);
        assert!(matches!(
            state.allocate_wb_fresh_row(SlabKind::Large),
            Err(PoolError::OutOfSpace(_))
        ));
        assert!(state.db.has_unsynced_normal());
        state
            .scheduler
            .complete_inflight(0, key, flight.epoch, true)?;
        assert!(state.has_placeable_quarantined_row(SlabKind::Large, &eligible));
        Ok(())
    })
    .unwrap();
    assert_eq!(meta_commits(&timings, "v6.meta.commit_full.sql"), 0);
}

#[test]
fn t2_wt_transition_blocks_wb_admission_and_syncs_stage() {
    let fx = Fixture::new();
    let pool = fx.init();
    let (blocked, limiter) = prepare_blocked_wb_write(&pool);
    let staged = make(&pool, "staged");
    let concurrent = make(&pool, "concurrent");
    let ram = pool.with(|state| Ok(state.ram_cache_bytes)).unwrap();
    pool.override_cache(None, Some(0), None).unwrap();
    pool.write_at(staged, 0, b"before transition").unwrap();
    pool.with(|state| {
        assert!(state.stage.has_unsynced_normal());
        Ok(())
    })
    .unwrap();
    pool.override_cache(None, Some(ram), None).unwrap();

    thread::scope(|scope| {
        let permit = limiter.acquire(Some(WB_TEST_HUB));
        pool.write_at(blocked, 0, &vec![0x53; ROW]).unwrap();
        let transition =
            scope.spawn(|| pool.override_cache(Some(CacheMode::WriteThrough), None, None));
        wait_for_wb_test(|| {
            pool.with(|state| Ok(state.wb_transitioning && state.wb_flush_requests > 0))
                .unwrap()
        });
        assert!(!transition.is_finished());
        pool.with(|state| {
            assert_eq!(state.cache_mode, CacheMode::WriteBack);
            assert!(!state.wb_enabled());
            Ok(())
        })
        .unwrap();

        let writer = scope.spawn(|| pool.write_at(concurrent, 0, &vec![0x62; ROW]));
        assert!(wait_for_state(&pool, |state| {
            state.cache_mode == CacheMode::WriteBack
                && state.wb_transitioning
                && (state.streams.get(concurrent).is_some()
                    || state.stage.has_file(concurrent)
                    || state.wb_extents.contains_key(&concurrent)
                    || state.locate(concurrent, 0).unwrap().is_some())
        }));
        pool.with(|state| {
            assert!(!state.wb_extents.contains_key(&concurrent));
            assert!(state
                .wb_rows
                .values()
                .all(|row| !row.files.contains(&concurrent)));
            Ok(())
        })
        .unwrap();
        drop(permit);
        transition.join().unwrap().unwrap();
        assert_eq!(writer.join().unwrap().unwrap(), ROW);
    });
    pool.with(|state| {
        assert_eq!(state.cache_mode, CacheMode::WriteThrough);
        assert!(!state.wb_transitioning);
        assert!(!state.stage.has_unsynced_normal());
        assert!(state.wb_rows.is_empty() && state.wb_extents.is_empty());
        Ok(())
    })
    .unwrap();
    pool.set_file_size(staged, 0).unwrap();
    drop(pool);
    let pool = fx.open("local", None);
    stop_cleanup_workers(&pool);
    assert!(read(&pool, staged).is_empty());
    assert_eq!(read(&pool, concurrent), vec![0x62; ROW]);
    pool.set_file_size(staged, CLUSTER).unwrap();
    assert_eq!(read(&pool, staged), vec![0; CLUSTER_SIZE]);
}

#[test]
fn t4_wt_transition_syncs_stage_debt_without_a_new_stage_write() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteBack), Some(0), None)
        .unwrap();
    let file = make(&pool, "stage-debt");
    pool.write_at(file, 0, b"unsynced stage data").unwrap();
    let timings = Arc::new(Timings::default());
    pool.with(|state| {
        assert!(state.stage.has_unsynced_normal());
        assert!(state.stage.has_file(file));
        assert!(state.wb_rows.is_empty());
        assert!(state.streams.ids().is_empty());
        state.stage.timings = Some(timings.clone());
        Ok(())
    })
    .unwrap();
    pool.override_cache(Some(CacheMode::WriteThrough), None, None)
        .unwrap();
    pool.with(|state| {
        assert_eq!(state.cache_mode, CacheMode::WriteThrough);
        assert!(!state.stage.has_unsynced_normal());
        assert!(state.streams.ids().is_empty());
        Ok(())
    })
    .unwrap();
    assert_eq!(meta_commits(&timings, "v6.stage.write.commit_sql"), 0);
    assert_eq!(meta_commits(&timings, "v6.stage.wal_barrier.commit_sql"), 1);
    assert_eq!(read(&pool, file), b"unsynced stage data");
}
