use super::*;

#[test]
fn wt_wakes_after_close_and_keeps_a_fixed_grace_deadline() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.override_cache(
        Some(CacheMode::WriteThrough),
        Some(0),
        Some(2 * WT_DRAIN_BACKPRESSURE_BYTES),
    )
    .unwrap();
    let closed = make(&pool, "closed");
    let open = make(&pool, "open");
    let serial = pool.inner.lock_drain("test");
    pool.note_file_opened(open);
    pool.write_at(
        closed,
        0,
        &vec![1; (DRAIN_CLUSTER_LIMIT - 1) * CLUSTER_SIZE],
    )
    .unwrap();
    pool.write_at(open, 0, &[2; CLUSTER_SIZE]).unwrap();

    let now = Instant::now();
    pool.with(|s| {
        let last_activity = s.last_activity;
        assert!(s.wt_drain_selection(now)?.is_none());
        assert!(s.wt_drain_selection(now + WT_DRAIN_POLL / 2)?.is_none());
        assert_eq!(
            s.wt_drain_grace.as_ref().unwrap().deadline,
            now + WT_DRAIN_POLL
        );
        assert_eq!(s.last_activity, last_activity);
        assert!(s.wt_drain_selection(now + WT_DRAIN_POLL)? == Some(DrainSelection::PreferClosed));
        assert!(s.wt_drain_selection(now + WT_DRAIN_POLL)?.is_none());
        Ok(())
    })
    .unwrap();
    pool.note_file_closed(open);
    pool.with(|s| {
        assert!(s.wt_drain_grace.as_ref().unwrap().file_closed);
        assert!(s.wt_drain_selection(now + WT_DRAIN_POLL)? == Some(DrainSelection::ClosedOnly));
        assert!(s.wt_drain_grace.is_none());
        Ok(())
    })
    .unwrap();
    drop(serial);
    pool.drain_all().unwrap();
}

#[test]
fn wt_wakes_at_four_mib_and_waits_at_eight_mib() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.override_cache(
        Some(CacheMode::WriteThrough),
        Some(0),
        Some(2 * WT_DRAIN_BACKPRESSURE_BYTES),
    )
    .unwrap();
    let first = make(&pool, "first");
    let second = make(&pool, "second");
    let data = vec![0x5a; WT_DRAIN_BATCH_BYTES as usize];
    let (done, result) = std::sync::mpsc::channel();
    let ready = thread::scope(|scope| {
        let serial = pool.inner.drain_lock.lock().unwrap();
        pool.write_at(first, 0, &data).unwrap();
        assert_eq!(
            pool.with(|s| s.stage.used_bytes()).unwrap(),
            WT_DRAIN_BATCH_BYTES
        );
        let pool = &pool;
        let data = &data;
        scope.spawn(move || done.send(pool.write_at(second, 0, data)).unwrap());
        let deadline = Instant::now() + Duration::from_secs(5);
        let blocked = loop {
            if pool.with(|s| s.stage.used_bytes()).unwrap() >= WT_DRAIN_BACKPRESSURE_BYTES {
                break matches!(result.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty));
            }
            if Instant::now() >= deadline {
                break false;
            }
            thread::sleep(Duration::from_millis(5));
        };
        drop(serial);
        blocked
    });
    assert!(ready);
    assert_eq!(result.recv().unwrap().unwrap(), data.len());
    assert_eq!(read(&pool, first), data);
    assert_eq!(read(&pool, second), data);
}

fn assert_sqlite_sync(pool: &V6Pool, expected: i64) {
    pool.with(|state| {
        // The PRAGMA is connection-local. Query the live writer connections.
        for conn in [state.db.connection(), state.stage.connection()] {
            let mode = conn.pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))?;
            assert_eq!(mode, expected);
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn wt_foreground_commits_keep_both_databases_full() {
    // WT acknowledges the stage write and metadata updates as durable.
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteThrough), Some(0), None)
        .unwrap();
    let file = make(&pool, "target");
    assert_sqlite_sync(&pool, 2);
    assert_eq!(pool.write_at(file, 0, b"wt").unwrap(), 2);
    assert_sqlite_sync(&pool, 2);
    set_cleanup_test_info(&pool, file);
    assert_sqlite_sync(&pool, 2);
}

#[test]
fn wb_foreground_normal_and_durable_boundaries_full() {
    // WB can defer foreground WAL sync. Publishing a drained row must
    // sync metadata before dropping Redo, and explicit boundaries must
    // sync both databases, including writes that never reached a slab.
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(None, Some(0), None).unwrap();
    let file = make(&pool, "target");
    assert_sqlite_sync(&pool, 1);
    assert_eq!(pool.write_at(file, 0, b"first").unwrap(), 5);
    assert_sqlite_sync(&pool, 1);
    set_cleanup_test_info(&pool, file);
    assert_sqlite_sync(&pool, 1);
    pool.flush_file(file).unwrap();
    assert_sqlite_sync(&pool, 2);
    pool.with(|state| {
        assert!(state
            .stage
            .read_staged_cluster(file, 0)?
            .unwrap()
            .starts_with(b"first"));
        assert!(!state.db.has_unsynced_normal());
        assert!(state
            .redo
            .replay_pending(state.pool_id, state.generation)?
            .is_empty());
        Ok(())
    })
    .unwrap();

    pool.drain_all().unwrap();
    let snapshot_file = make(&pool, "snapshot");
    pool.write_at(snapshot_file, 0, b"snapshot contents")
        .unwrap();
    assert_sqlite_sync(&pool, 1);
    {
        let _drain = pool.inner.lock_drain("wb_boundary_test");
        // Observe publication before an explicit flush can change either PRAGMA.
        pool.inner
            .drain_locked(Some(snapshot_file), "wb_boundary_test")
            .unwrap();
        assert_sqlite_sync(&pool, 2);
    }
    set_cleanup_test_info(&pool, snapshot_file);
    pool.backup_metadata_snapshot().unwrap();
    assert_sqlite_sync(&pool, 2);

    let staged = make(&pool, "shutdown");
    pool.write_at(staged, 0, b"local stage").unwrap();
    assert_sqlite_sync(&pool, 1);
    let report = pool.shutdown_report(false, false).unwrap();
    assert!(report.local_synced && report.pending_stage_bytes > 0);
    let reopened = fx.open("local", None);
    stop_cleanup_workers(&reopened);
    assert_eq!(read(&reopened, file), b"first");
    assert_eq!(reopened.stat_id(file).unwrap().modified_ns, CLEANUP_MTIME);
    assert_eq!(read(&reopened, snapshot_file), b"snapshot contents");
    assert_eq!(read(&reopened, staged), b"local stage");
    reopened.shutdown(false).unwrap();

    let restored = fx.open("restored", None);
    stop_cleanup_workers(&restored);
    assert_eq!(read(&restored, file), b"first");
    assert_eq!(read(&restored, snapshot_file), b"snapshot contents");
    assert_eq!(
        restored.stat_id(snapshot_file).unwrap().modified_ns,
        CLEANUP_MTIME
    );
    restored.shutdown(false).unwrap();
}

#[test]
fn wb_open_purges_orphans_before_reusing_a_file_id() {
    // Model an independently lost metadata WAL suffix. The stage retains
    // both data and size while the metadata allocator can issue that ID again.
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let id: u64 = pool
        .with(|state| {
            Ok(state.db.connection().query_row(
                "SELECT next_file_id FROM pool_state WHERE id=1",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    pool.shutdown(false).unwrap();
    let dir = fx.dir.path().join("local");
    let mut stage = StageStore::open(&dir).unwrap();
    stage
        .stage_write_with_size_and_clear(
            id,
            1,
            &[(0, vec![0x5a; CLUSTER_SIZE])],
            CLUSTER,
            Some(CLEANUP_MTIME),
            &[],
        )
        .unwrap();
    stage.flush_durable().unwrap();
    drop(stage);

    let reopened = fx.open("local", None);
    stop_cleanup_workers(&reopened);
    reopened
        .with(|state| {
            assert!(state.stage.staged_file_ids().is_empty());
            assert_eq!(state.stage.used_bytes()?, 0);
            let rows: u64 = state.stage.connection().query_row(
            "SELECT (SELECT count(*) FROM staged_clusters) + (SELECT count(*) FROM staged_sizes)",
            [], |row| row.get(0),
        )?;
            assert_eq!(rows, 0);
            Ok(())
        })
        .unwrap();
    let new_file = reopened.create_file("replacement", 0).unwrap();
    assert_eq!((new_file.id, new_file.size), (id, 0));
    reopened.set_file_size(id, CLUSTER).unwrap();
    assert_eq!(read(&reopened, id), vec![0; CLUSTER_SIZE]);
    reopened.shutdown(false).unwrap();
}

#[test]
fn wt_defers_size_cleanup_and_merges_range_marker_retirement() {
    // Contract: committed metadata overrides the invalidated stage size immediately.
    // The marker keeps recovery safe until the next stage write can delete the old row.
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteThrough), None, None)
        .unwrap();
    let first = make(&pool, "first");
    assert_eq!(pool.write_at(first, 0, b"first").unwrap(), 5);
    set_cleanup_test_info(&pool, first);
    let entry = pool.stat_id(first).unwrap();
    assert_eq!(
        (entry.size, entry.attributes, entry.modified_ns),
        (5, CLEANUP_ATTRS, CLEANUP_MTIME)
    );
    let stage = rusqlite::Connection::open(
        fx.dir
            .path()
            .join("local")
            .join(crate::v6::stage::STAGE_FILE),
    )
    .unwrap();
    let staged = |file| {
        stage.query_row(
            "SELECT size FROM staged_sizes WHERE file_id=?1",
            [file],
            |row| row.get::<_, u64>(0),
        )
    };
    assert_eq!(staged(first).unwrap(), 5);
    assert_eq!(cleanup_marker_counts(&pool, first), (1, 0));

    let second = make(&pool, "second");
    assert_eq!(pool.write_at(second, 0, b"second").unwrap(), 6);
    assert!(matches!(
        staged(first),
        Err(rusqlite::Error::QueryReturnedNoRows)
    ));
    assert_eq!(staged(second).unwrap(), 6);
    assert_eq!(cleanup_marker_counts(&pool, first), (1, 0));
    make(&pool, "third");
    assert_eq!(cleanup_marker_counts(&pool, first), (0, 0));

    // Stage deletion precedes marker retirement, which shares the next metadata commit.
    assert_eq!(
        pool.write_at(second, 0, &vec![0x5a; CLUSTER_SIZE]).unwrap(),
        CLUSTER_SIZE
    );
    pool.zero_range(second, 0, CLUSTER).unwrap();
    pool.with(|s| {
        assert!(s
            .completed_range_cleanup
            .iter()
            .any(|&(file, start, end, _)| (file, start, end) == (second, 0, 1)));
        assert!(!s.stage.contains_cluster(second, 0));
        Ok(())
    })
    .unwrap();
    assert_eq!(cleanup_marker_counts(&pool, second), (0, 1));
    make(&pool, "fourth");
    assert_eq!(cleanup_marker_counts(&pool, second), (0, 0));
}

#[test]
fn wt_cleanup_crash_recovery_preserves_metadata_and_rewrites() {
    // Contract: a successful WT return survives process termination. Recovery must
    // clear invalidated sizes idempotently and must never erase newly staged content.
    for point in [
        "after-info",
        "pending-size",
        "completed-size",
        "completed-range",
    ] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        make(&pool, "target");
        make(&pool, "other");
        pool.shutdown(false).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "v6::pool::tests::wt_cleanup_crash_child",
                "--nocapture",
            ])
            .env("USBPOOL_TEST_WT_CLEANUP_ROOT", fx.dir.path())
            .env("USBPOOL_TEST_WT_CLEANUP_POINT", point)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{point}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let expected: &[u8] = if point == "after-info" {
            b"old"
        } else {
            b"new content"
        };
        for _ in 0..2 {
            let reopened = fx.open("local", None);
            stop_cleanup_workers(&reopened);
            let entry = reopened.stat_path("target").unwrap();
            assert_eq!(entry.size, expected.len() as u64, "{point}");
            assert_eq!(read(&reopened, entry.id), expected, "{point}");
            if point == "after-info" {
                assert_eq!(
                    (entry.attributes, entry.modified_ns),
                    (CLEANUP_ATTRS, CLEANUP_MTIME)
                );
            }
            reopened
                .with(|s| {
                    assert!(s.stage.staged_size(entry.id).is_none());
                    Ok(())
                })
                .unwrap();
            // Reopen again without orderly cleanup of completed markers.
            drop(reopened);
        }
    }
}

#[test]
fn t2_idle_barrier_restores_small_and_large_capacity() {
    assert_idle_barrier_restores_capacity(None);
}

#[test]
fn t4_idle_barrier_also_runs_with_zero_wb_cache_limit() {
    assert_idle_barrier_restores_capacity(Some(0));
}

#[test]
fn t6_public_quarantine_updates_wake_drain_and_schedule_the_idle_barrier() {
    let fx = Fixture::new();
    let pool = fx.init();
    let small = make(&pool, "small");
    let large = make(&pool, "large");
    pool.write_at(small, 0, &[0x31; 3 * CLUSTER_SIZE]).unwrap();
    pool.write_at(large, 0, &vec![0x32; ROW]).unwrap();
    pool.drain_all().unwrap();
    stop_cleanup_workers(&pool);

    // Listen on the drain condition variable without a background poll that could
    // release the quarantine independently of the public API's notification.
    let assert_wake = |mutate: &dyn Fn()| {
        thread::scope(|scope| {
            let (ready, waiting) = std::sync::mpsc::sync_channel(0);
            let (wake, signal) = &pool.inner.drain_wake;
            let waiter = scope.spawn(move || {
                let mut wake = wake.lock().unwrap();
                *wake = false;
                ready.send(()).unwrap();
                let deadline = Instant::now() + Duration::from_secs(5);
                while !*wake {
                    let (guard, timeout) = signal
                        .wait_timeout(wake, deadline.saturating_duration_since(Instant::now()))
                        .unwrap();
                    assert!(!timeout.timed_out(), "drain was not woken");
                    wake = guard;
                }
            });
            waiting.recv().unwrap();
            mutate();
            waiter.join().unwrap();
        });
        pool.with(|state| {
            assert!(state.db.has_unsynced_normal());
            let idle = Duration::from_millis(500);
            assert_eq!(state.wb_quarantine_wait(state.last_activity), Some(idle));
            assert_eq!(
                state.wb_quarantine_wait(state.last_activity + idle),
                Some(Duration::ZERO)
            );
            Ok(())
        })
        .unwrap();
    };

    assert_wake(&|| {
        pool.set_file_size(small, 2 * CLUSTER).unwrap();
    });
    let (key, mask) = pool
        .with(|state| {
            assert_eq!(state.quarantine_slots.len(), 1);
            let (&key, &mask) = state.quarantine_slots.iter().next().unwrap();
            assert_eq!(mask.count_ones(), 1);
            Ok((key, mask))
        })
        .unwrap();

    assert_wake(&|| {
        assert_eq!(
            pool.write_at(small, CLUSTER, &[0; CLUSTER_SIZE]).unwrap(),
            CLUSTER_SIZE
        );
    });
    pool.with(|state| {
        assert_eq!(state.quarantine_slots.len(), 1);
        assert_eq!(state.quarantine_slots[&key] & mask, mask);
        assert_eq!(state.quarantine_slots[&key].count_ones(), 2);
        Ok(())
    })
    .unwrap();

    assert_wake(&|| {
        assert_eq!(
            pool.write_at(small, 0, &[0; CLUSTER_SIZE]).unwrap(),
            CLUSTER_SIZE
        );
    });
    assert_wake(&|| pool.delete_path("large").unwrap());
    pool.with(|state| {
        assert!(state.quarantine_slots.is_empty());
        assert_eq!(state.quarantine_rows.len(), 2);
        Ok(())
    })
    .unwrap();
}

fn assert_idle_barrier_restores_capacity(max_cache_bytes: Option<u64>) {
    let fx = Fixture::new();
    let pool = fx.init();
    let small = make(&pool, "small");
    let large = make(&pool, "large");
    pool.write_at(small, 0, &[0x31; 2 * CLUSTER_SIZE]).unwrap();
    pool.drain_all().unwrap();
    pool.write_at(large, 0, &vec![0x32; ROW]).unwrap();
    pool.drain_all().unwrap();
    pool.override_cache(None, None, max_cache_bytes).unwrap();
    let before = pool.volume_space().unwrap();
    let start = {
        let _drain = pool.inner.lock_drain("t2_idle_barrier_setup");
        pool.set_file_size(small, CLUSTER).unwrap();
        pool.delete_path("large").unwrap();
        let last_activity = pool
            .with(|state| {
                assert!(state.has_quarantine());
                assert!(state.db.has_unsynced_normal());
                assert_eq!(state.cache_mode, CacheMode::WriteBack);
                if max_cache_bytes == Some(0) {
                    assert_eq!(state.config.max_cache_bytes, 0);
                    assert!(!state.wb_enabled());
                }
                assert_eq!(
                    state.wb_quarantine_wait(state.last_activity),
                    Some(Duration::from_millis(500))
                );
                Ok(state.last_activity)
            })
            .unwrap();
        let held = pool.volume_space().unwrap();
        assert_eq!(held.effective_free_bytes, before.effective_free_bytes);
        assert_eq!(held.large_writable_bytes, before.large_writable_bytes);
        last_activity
    };
    assert!(wait_for_state(&pool, |state| {
        !state.has_quarantine() && !state.db.has_unsynced_normal()
    }));
    assert!(start.elapsed() >= Duration::from_millis(500));
    let released = pool.volume_space().unwrap();
    assert_eq!(
        released.effective_free_bytes,
        before.effective_free_bytes + CLUSTER
    );
    assert_eq!(
        released.large_writable_bytes,
        before.large_writable_bytes + ROW as u64
    );
}

#[test]
fn t2_wb_size_cleanup_crash_recovers_after_same_or_other_stage_write() {
    const ROOT: &str = "USBPOOL_T2_WB_CLEANUP_ROOT";
    const CASE: &str = "USBPOOL_T2_WB_CLEANUP_CASE";
    if let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) {
        let members = (0..3)
            .map(|id| SlabMember {
                location: MemberRoot {
                    root: root.join(format!("usb-{id}")),
                    member_id: id,
                    label: format!("WUP{id}"),
                },
                hub_id: None,
            })
            .collect();
        let pool = mirror_crash_open(&root, members).unwrap();
        stop_cleanup_workers(&pool);
        pool.override_cache(Some(CacheMode::WriteBack), Some(0), None)
            .unwrap();
        let file = pool.stat_path("target").unwrap().id;
        let other = pool.stat_path("other").unwrap().id;
        pool.write_at(file, 0, b"old").unwrap();
        let point = std::env::var(CASE).unwrap();
        if point == "lost-normal-meta" {
            pool.with(|state| {
                state.db.flush_durable()?;
                let (busy, _, _): (u64, u64, u64) = state.db.connection().query_row(
                    "PRAGMA wal_checkpoint(TRUNCATE)",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                assert_eq!(busy, 0);
                Ok(())
            })
            .unwrap();
        }
        let size = 2 * CLUSTER;
        pool.set_file_size(file, size).unwrap();
        pool.with(|state| {
            assert_eq!(state.stage.staged_size(file).unwrap().0, 3);
            assert!(state.db.has_unsynced_normal());
            assert!(state.pending_size_cleanup.contains(&file));
            Ok(())
        })
        .unwrap();
        assert_eq!(cleanup_marker_counts(&pool, file), (1, 0));
        if point == "lost-normal-meta" {
            pool.write_at(other, CLUSTER, b"new").unwrap();
            pool.with(|state| {
                assert!(state.pending_size_cleanup.contains(&file));
                assert_eq!(state.stage.staged_size(file).unwrap().0, 3);
                assert!(state.db.has_unsynced_normal());
                state.stage.ensure_wal_synced()?;
                assert!(state.db.has_unsynced_normal());
                Ok(())
            })
            .unwrap();
            std::process::exit(86);
        }
        let other_first = point == "other-first";
        pool.with(|state| {
            // Force a FULL Stage transaction with an outstanding NORMAL
            // metadata size update, as in a durable Stage tail flush.
            let dst = if other_first { other } else { file };
            state.streams.append(dst, CLUSTER, b"new", now_ns());
            state.stage_stream_tail(dst, false, SyncMode::Full)?;
            state.streams.forget(dst);
            assert!(!state.db.has_unsynced_normal());
            assert!(!state.stage.has_unsynced_normal());
            assert!(!state.pending_size_cleanup.contains(&file));
            assert!(state.stage.staged_size(file).is_some() != other_first);
            Ok(())
        })
        .unwrap();
        std::process::exit(86);
    }

    for point in ["same-file", "other-first", "lost-normal-meta"] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        make(&pool, "target");
        make(&pool, "other");
        pool.shutdown(false).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "v6::pool::tests::write_durability::t2_wb_size_cleanup_crash_recovers_after_same_or_other_stage_write", "--nocapture"])
            .env(ROOT, fx.dir.path())
            .env(CASE, point)
            .output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{point}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if point == "lost-normal-meta" {
            // Simulate losing only the post-checkpoint NORMAL metadata WAL.
            // Both Stage writes survived their independent FULL barrier.
            let wal = fx
                .dir
                .path()
                .join("local")
                .join(format!("{META_DB_FILE}-wal"));
            let file = OpenOptions::new().write(true).open(wal).unwrap();
            assert!(file.metadata().unwrap().len() > 0);
            file.set_len(0).unwrap();
        }
        for _ in 0..2 {
            let pool = fx.open("local", None);
            stop_cleanup_workers(&pool);
            let file = pool.stat_path("target").unwrap();
            let other = pool.stat_path("other").unwrap();
            let target_size = if point == "lost-normal-meta" {
                3
            } else {
                2 * CLUSTER
            };
            let mut expected = vec![0; target_size as usize];
            expected[..3].copy_from_slice(b"old");
            if point == "same-file" {
                expected[CLUSTER_SIZE..CLUSTER_SIZE + 3].copy_from_slice(b"new");
            } else {
                let mut other_data = vec![0; CLUSTER_SIZE + 3];
                other_data[CLUSTER_SIZE..].copy_from_slice(b"new");
                assert_eq!(read(&pool, other.id), other_data);
            }
            assert_eq!(file.size, target_size);
            assert_eq!(read(&pool, file.id), expected);
        }
    }
}
