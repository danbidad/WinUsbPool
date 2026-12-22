use super::*;
use crate::v6::pool::namespace::new_node;
use std::num::NonZeroUsize;

#[test]
fn directory_listing_matches_stat_through_writes_and_namespace_changes() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteThrough), Some(0), None)
        .unwrap();
    let dir = pool.create_dir("Docs", 0).unwrap().id;
    let file = make(&pool, "Docs/zeta");
    let beta = make(&pool, "Docs/beta");
    let alpha = make(&pool, "Docs/Alpha");
    pool.with(|s| {
        *s.nodes.get_mut() = NodeCache::with_capacity(NonZeroUsize::new(2).unwrap());
        Ok(())
    })
    .unwrap();

    let check = |ids: &[u64]| {
        let listed = pool.list_dir_by_id(dir).unwrap();
        let expected: Vec<_> = ids.iter().map(|&id| pool.stat_id(id).unwrap()).collect();
        assert_eq!(listed, expected);
    };

    pool.write_at(file, 0, b"stage").unwrap();
    pool.with(|s| {
        assert!(s.stage.staged_size(file).is_some());
        assert_eq!(meta_db::get_node(s.db.connection(), file)?.unwrap().size, 0);
        Ok(())
    })
    .unwrap();
    check(&[alpha, beta, file]);

    pool.override_cache(Some(CacheMode::WriteBack), Some(16 * 1024 * 1024), None)
        .unwrap();
    pool.write_at(beta, 0, b"writeback").unwrap();
    pool.with(|s| {
        assert!(s.streams.get(beta).is_some());
        Ok(())
    })
    .unwrap();
    check(&[alpha, beta, file]);
    pool.with(|s| {
        s.admit_wb_file_for_flush(beta)?;
        assert!(s.wb_extents.contains_key(&beta));
        assert!(s.streams.get(beta).is_none());
        assert_eq!(meta_db::get_node(s.db.connection(), beta)?.unwrap().size, 0);
        Ok(())
    })
    .unwrap();
    check(&[alpha, beta, file]);

    pool.set_file_size(beta, 3).unwrap();
    check(&[alpha, beta, file]);
    pool.rename("Docs/zeta", "Docs/aardvark", false).unwrap();
    check(&[file, alpha, beta]);
    pool.rename("Docs/Alpha", "Docs/ALPHA", false).unwrap();
    check(&[file, alpha, beta]);
    pool.delete_path("Docs/beta").unwrap();
    check(&[file, alpha]);
    assert!(matches!(pool.stat_id(beta), Err(PoolError::NotFound)));
    let recreated = make(&pool, "Docs/BETA");
    assert_ne!(recreated, beta);
    check(&[file, alpha, recreated]);

    assert!(matches!(
        pool.list_dir_by_id(file),
        Err(PoolError::NotADirectory)
    ));
    assert!(matches!(
        pool.list_dir_by_id(beta),
        Err(PoolError::NotFound)
    ));
}

#[test]
fn lru_cleanup_preserves_recreated_dentries() {
    let mut cache = NodeCache::with_capacity(NonZeroUsize::new(2).unwrap());
    let insert = |cache: &mut NodeCache, id, name| {
        cache.insert(new_node(id, ROOT, name, NodeKind::File, 0));
    };
    let key = (ROOT, name_key("reused"));
    insert(&mut cache, 2, "reused");
    insert(&mut cache, 3, "other");
    assert_eq!(cache.get(2).unwrap().file_id, 2);
    insert(&mut cache, 4, "new");
    assert!(!cache.by_id.contains_key(&3));
    assert!(!cache.dentries.contains_key(&(ROOT, name_key("other"))));

    // The old ID is still cached when the recreated path takes over the key.
    assert_eq!(cache.get(2).unwrap().file_id, 2);
    insert(&mut cache, 5, "REUSED");
    assert!(cache.by_id.contains_key(&2));
    assert_eq!(cache.dentries.get(&key), Some(&5));
    insert(&mut cache, 6, "another");
    assert!(!cache.by_id.contains_key(&2));
    assert_eq!(cache.dentries.get(&key), Some(&5));

    insert(&mut cache, 5, "renamed");
    let renamed = (ROOT, name_key("renamed"));
    assert!(!cache.dentries.contains_key(&key));
    assert_eq!(cache.dentries.get(&renamed), Some(&5));
    insert(&mut cache, 7, "RENAMED");
    cache.remove(5);
    assert_eq!(cache.dentries.get(&renamed), Some(&7));
    cache.remove(7);
    assert!(!cache.dentries.contains_key(&renamed));
}

// A warmed lookup must track the committed namespace, including folded keys and attrs.
// Replacing a name must retire the destination ID as well as the source name.
#[test]
fn dentry_cache_follows_namespace_mutations() {
    let fx = Fixture::new();
    let pool = fx.init();
    let dir = pool.create_dir("Docs", 0).unwrap().id;
    let source = pool.create_file("Docs/Élan", 0x20).unwrap().id;
    let target = pool.create_file("Target", 0x04).unwrap().id;

    assert_eq!(pool.stat_child(dir, "éLAN").unwrap().id, source);
    assert_eq!(
        pool.stat_security_path("docs/éLAN").unwrap(),
        (NodeKind::File, 0x20)
    );
    pool.set_file_times_and_attrs(source, Some(0x02), None, None, None)
        .unwrap();
    assert_eq!(
        pool.stat_security_path("DOCS/ÉLAN").unwrap(),
        (NodeKind::File, 0x02)
    );

    pool.rename("docs/élan", "DOCS/éLAN", false).unwrap();
    assert_eq!(pool.stat_path("docs/Élan").unwrap().name, "éLAN");
    pool.rename("docs/élan", "target", true).unwrap();
    assert_eq!(pool.stat_path("TARGET").unwrap().id, source);
    assert!(matches!(pool.stat_id(target), Err(PoolError::NotFound)));
    assert!(matches!(
        pool.stat_path("Docs/Élan"),
        Err(PoolError::NotFound)
    ));
    pool.delete_path("DoCs").unwrap();
    pool.delete_path("TARGET").unwrap();
    assert!(matches!(pool.stat_path("docs"), Err(PoolError::NotFound)));
    assert!(matches!(pool.stat_path("target"), Err(PoolError::NotFound)));

    let replacement = pool.create_file("TARGET", 0x20).unwrap().id;
    assert_ne!(replacement, source);
    assert_eq!(pool.stat_path_opened("target").unwrap().id, replacement);
    pool.note_file_closed(replacement);
}

// On a transaction error, rebuild lookup facts from the committed database.
#[test]
fn metadata_rollback_clears_lookup_caches() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "original");
    pool.with(|s| {
        assert!(s.nodes.borrow().by_id.contains_key(&file));
        assert!(s.extent_free_files.contains(&file));
        let failed = s.commit::<()>(|tx| {
            tx.execute("UPDATE nodes SET name='other' WHERE file_id=?1", [file])?;
            Err(PoolError::InvalidPath)
        });
        assert!(matches!(failed, Err(PoolError::InvalidPath)));
        assert!(s.nodes.borrow().by_id.is_empty());
        assert!(s.nodes.borrow().dentries.is_empty());
        assert!(s.extent_free_files.is_empty());
        Ok(())
    })
    .unwrap();
    assert_eq!(pool.stat_path("original").unwrap().name, "original");
}

// A partial WT write preserves bytes from stage before publication and from
// the member extent afterward. The first published mapping retires the hint.
#[test]
fn extent_free_hint_preserves_staged_and_published_bytes() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.override_cache(Some(CacheMode::WriteThrough), Some(0), None)
        .unwrap();
    let file = pool.create_file_opened("file", 0).unwrap().id;
    let extent_free = || {
        pool.with(|s| Ok(s.extent_free_files.contains(&file)))
            .unwrap()
    };

    pool.write_at(file, 0, b"abcd").unwrap();
    assert!(extent_free());
    pool.write_at(file, 1, b"X").unwrap();
    assert!(extent_free());
    assert_eq!(read(&pool, file), b"aXcd");

    pool.flush_file(file).unwrap();
    assert!(!extent_free());
    assert!(pool.with(|s| Ok(s.locate(file, 0)?.is_some())).unwrap());
    pool.write_at(file, 2, b"Y").unwrap();
    assert_eq!(read(&pool, file), b"aXYd");
    pool.note_file_closed(file);
}

#[test]
fn t2_committed_namespace_operations_avoid_wb_full_commits_and_markers() {
    for mode in [CacheMode::WriteBack, CacheMode::WriteThrough] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        pool.override_cache(Some(mode), Some(0), None).unwrap();
        let deleted = make(&pool, "deleted");
        let zeroed = make(&pool, "zeroed");
        let replaced = make(&pool, "replaced");
        let source = make(&pool, "source");
        for file in [deleted, zeroed, replaced, source] {
            pool.write_at(file, 0, &[0x31; CLUSTER_SIZE]).unwrap();
        }
        pool.drain_all().unwrap();
        pool.with(|state| {
            assert!(state.stage.staged_file_ids().is_empty());
            assert!(state.wb_rows.is_empty());
            state.db.connection().execute_batch(
                "CREATE TEMP TABLE t2_marker_inserts(file_id);
                 CREATE TEMP TRIGGER t2_range AFTER INSERT ON main.v6_stage_cleanup
                 BEGIN INSERT INTO t2_marker_inserts VALUES (new.file_id); END;
                 CREATE TEMP TRIGGER t2_size AFTER INSERT ON main.v6_stage_size_cleanup
                 BEGIN INSERT INTO t2_marker_inserts VALUES (new.file_id); END;",
            )?;
            Ok(())
        })
        .unwrap();
        for (run, file) in [(0, deleted), (1, zeroed), (2, replaced)] {
            let timings = measure_meta_commits(&pool);
            match run {
                0 => pool.delete_path("deleted").unwrap(),
                1 => pool.zero_range(zeroed, 0, CLUSTER).unwrap(),
                _ => pool.rename("source", "replaced", true).unwrap(),
            }
            let full = meta_commits(&timings, "v6.meta.commit_full.sql");
            if mode == CacheMode::WriteBack {
                assert_eq!(full, 0, "operation {run}");
            } else {
                assert!(full > 0, "operation {run}");
            }
            assert_eq!(cleanup_marker_counts(&pool, file), (0, 0));
        }
        pool.with(|state| {
            let inserted: u64 = state.db.connection().query_row(
                "SELECT count(*) FROM t2_marker_inserts",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(inserted, 0);
            Ok(())
        })
        .unwrap();
        assert_eq!(read(&pool, zeroed), vec![0; CLUSTER_SIZE]);
        assert_eq!(pool.stat_path("replaced").unwrap().id, source);
    }
}

#[test]
fn t2_failed_zero_preserves_ram_stream_and_size() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    let file = make(&pool, "ram");
    let data = [0x56; 4096];
    pool.write_at(file, 0, &data).unwrap();
    let check_stream = || {
        pool.with(|state| {
            assert_eq!(state.streams.get(file).unwrap().bytes, data);
            assert!(!state.stage.has_file(file));
            Ok(())
        })
        .unwrap();
    };
    check_stream();
    inject_node_commit_failure(&pool, "UPDATE");
    let err = pool.set_file_size(file, 0).unwrap_err();
    assert!(
        err.to_string().contains("FOREIGN KEY constraint failed"),
        "{err}"
    );
    check_stream();
    assert_eq!(pool.stat_id(file).unwrap().size, data.len() as u64);
    assert_eq!(read(&pool, file), data);
    remove_node_commit_failure(&pool);
    pool.set_file_size(file, 0).unwrap();
    assert!(read(&pool, file).is_empty());
}

#[test]
fn t2_delete_and_replace_rollback_wb_rows_then_commit_atomically() {
    for replace in [false, true] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let file = make(&pool, "target");
        let source = make(&pool, "source");
        let data = vec![0x63; ROW];
        pool.write_at(file, 0, &data).unwrap();
        let snapshot = || {
            pool.with(|state| {
                let keys = state.wb_single_file_rows(file);
                let extents: Vec<_> = state
                    .wb_extents
                    .get(&file)
                    .into_iter()
                    .flatten()
                    .map(|(&logical, addr)| {
                        (
                            logical,
                            addr.slab_id,
                            addr.slab_slot_start,
                            addr.cluster_len,
                        )
                    })
                    .collect();
                let intents = meta_db::load_write_intents_with_epoch(state.db.connection())?;
                Ok((keys, extents, intents))
            })
            .unwrap()
        };
        let original = snapshot();
        assert!(!original.0.is_empty() && !original.1.is_empty() && !original.2.is_empty());
        let mutate = || {
            if replace {
                pool.rename("source", "target", true)
            } else {
                pool.delete_path("target")
            }
        };
        inject_node_commit_failure(&pool, "DELETE");
        let err = mutate().unwrap_err();
        assert!(
            err.to_string().contains("FOREIGN KEY constraint failed"),
            "{err}"
        );
        assert_eq!(snapshot(), original);
        assert_eq!(pool.stat_path("target").unwrap().id, file);
        assert_eq!(pool.stat_path("source").unwrap().id, source);
        assert_eq!(read(&pool, file), data);
        remove_node_commit_failure(&pool);
        let timings = measure_meta_commits(&pool);
        mutate().unwrap();
        assert_eq!(meta_commits(&timings, "v6.meta.commit_normal.sql"), 1);
        assert_eq!(meta_commits(&timings, "v6.meta.commit_full.sql"), 0);
        let remaining = snapshot();
        for key in original.0 {
            assert!(remaining
                .2
                .keys()
                .all(|&(slab, row, _)| { (slab, row) != (key.slab_id, key.stripe_idx) }));
        }
        assert!(remaining.0.is_empty() && remaining.1.is_empty());
        assert!(matches!(pool.stat_id(file), Err(PoolError::NotFound)));
        if replace {
            assert_eq!(pool.stat_path("target").unwrap().id, source);
            assert!(matches!(pool.stat_path("source"), Err(PoolError::NotFound)));
        } else {
            assert!(matches!(pool.stat_path("target"), Err(PoolError::NotFound)));
        }
    }
}

#[test]
fn t2_local_raid5_committed_delete_throughput() {
    const FILES: usize = 512;
    for (label, mode) in [
        ("WB", CacheMode::WriteBack),
        ("WT", CacheMode::WriteThrough),
    ] {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        pool.override_cache(Some(mode), Some(0), None).unwrap();
        let paths: Vec<_> = (0..FILES).map(|i| format!("file-{i:04}")).collect();
        let files: Vec<_> = paths.iter().map(|path| make(&pool, path)).collect();
        for chunk in files.chunks(64) {
            for &file in chunk {
                pool.write_at(file, 0, &[0x7e; 4096]).unwrap();
            }
            pool.drain_all().unwrap();
        }
        pool.with(|state| {
            assert!(state.stage.staged_file_ids().is_empty());
            assert!(state.wb_rows.is_empty());
            for &file in &files {
                assert!(state.locate(file, 0)?.is_some());
            }
            Ok(())
        })
        .unwrap();
        let timings = measure_meta_commits(&pool);
        let started = Instant::now();
        for path in &paths {
            pool.delete_path(path).unwrap();
        }
        let elapsed = started.elapsed().as_secs_f64();
        let full = meta_commits(&timings, "v6.meta.commit_full.sql");
        println!(
            "local RAID5 {label}: {FILES} x 4 KiB, {elapsed:.6} s, {:.2} files/sec, v6.meta.commit_full.sql={full}",
            FILES as f64 / elapsed,
        );
        assert_eq!(
            full,
            if mode == CacheMode::WriteBack {
                0
            } else {
                FILES as u64
            }
        );
    }
}

// Measure committed 4 KiB WriteBack deletes on a local three-member RAID5 fixture.
// Exclude setup and drain, then report sequential 500-file windows and core timings.
#[test]
#[ignore]
fn bench_delete_windows() {
    const FILES: usize = 4_000;
    const WINDOW: usize = 500;

    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteBack), None, None)
        .unwrap();
    let paths: Vec<_> = (0..FILES).map(|i| format!("file-{i:04}")).collect();
    let files: Vec<_> = paths
        .iter()
        .map(|path| {
            let file = make(&pool, path);
            pool.write_at(file, 0, &[0x7e; 4096]).unwrap();
            file
        })
        .collect();
    pool.drain_all().unwrap();
    let timings = measure_meta_commits(&pool);
    let before = pool
        .with(|state| {
            assert!(state.stage.staged_file_ids().is_empty());
            assert!(state.wb_rows.is_empty());
            for &file in &files {
                assert!(state.locate(file, 0)?.is_some());
            }
            state.timings = Some(timings.clone());
            Ok((state.free_rows_fifo.len(), state.wb_rows.len()))
        })
        .unwrap();
    println!("before free_rows_fifo={} wb_rows={}", before.0, before.1);

    let mut total = std::time::Duration::ZERO;
    for (index, paths) in paths.chunks_exact(WINDOW).enumerate() {
        let mut latencies = Vec::with_capacity(WINDOW);
        let window_started = Instant::now();
        for path in paths {
            let started = Instant::now();
            pool.delete_path(path).unwrap();
            latencies.push(started.elapsed());
        }
        let elapsed = window_started.elapsed();
        total += elapsed;
        latencies.sort_unstable();
        let micros = |rank: usize| latencies[rank - 1].as_secs_f64() * 1_000_000.0;
        let percentile = |percent: usize| micros((WINDOW * percent).div_ceil(100));
        println!(
            "window={} files/s={:.2} total_ms={:.3} p50_us={:.3} p95_us={:.3} p99_us={:.3} max_us={:.3}",
            index + 1,
            WINDOW as f64 / elapsed.as_secs_f64(),
            elapsed.as_secs_f64() * 1_000.0,
            percentile(50),
            percentile(95),
            percentile(99),
            micros(WINDOW),
        );
    }
    println!(
        "total files={FILES} total_ms={:.3} files/s={:.2}",
        total.as_secs_f64() * 1_000.0,
        FILES as f64 / total.as_secs_f64(),
    );
    for row in timings.snapshot().into_iter().filter(|row| row.count > 0) {
        println!(
            "{} count={} total_us={:.3} p50_us={} p95_us={} p99_us={} max_us={:.3}",
            row.operation, row.count, row.total_us, row.p50_us, row.p95_us, row.p99_us, row.max_us,
        );
    }
    let after = pool
        .with(|state| Ok((state.free_rows_fifo.len(), state.wb_rows.len())))
        .unwrap();
    println!("after free_rows_fifo={} wb_rows={}", after.0, after.1);
}
