use super::*;
use serde_json::{json, Value};
use std::sync::atomic::AtomicU64;

#[allow(dead_code)]
mod bench {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/compression_bench.rs"
    ));
}
use bench::{data, guard_bench_out, lat, ms, rate, result, rng, rss, Fixture, CLUSTER, CODECS, CU, MIB};

fn encode_stats(pool: &V6Pool) -> (u64, u64) {
    pool.with(|s| {
        Ok((
            s.streams.prepared_cus_produced,
            s.streams.prepared_cus_discarded,
        ))
    })
    .unwrap()
}

fn b3(root: &Path) -> Value {
    let bytes = data(256 * MIB, 0, 51);
    let mut rows = Vec::new();
    for codec in CODECS.into_iter().skip(1) {
        for chunk in [4096, 65536, CU, MIB] {
            let fx = Fixture::new(root, 5, codec, CacheMode::WriteBack, 128, 512);
            let file = fx.pool.create_file("b3.bin", 0).unwrap().id;
            let before = super::super::write_drain::BENCH_JOB_COUNTS
                .each_ref()
                .map(|n| n.load(Ordering::Relaxed));
            let peak = AtomicU64::new(0);
            let running = AtomicBool::new(true);
            let speed = thread::scope(|scope| {
                scope.spawn(|| {
                    while running.load(Ordering::Relaxed) {
                        let ledger = fx.pool.inner.ram_budget.ledger.lock().unwrap();
                        peak.fetch_max(ledger.compress + ledger.read, Ordering::Relaxed);
                        drop(ledger);
                        thread::sleep(Duration::from_millis(1));
                    }
                });
                let output =
                    std::panic::catch_unwind(|| bench::write(&fx.pool, file, &bytes, chunk));
                running.store(false, Ordering::Relaxed);
                output.unwrap()
            });
            let (produced, discards) = encode_stats(&fx.pool);
            fx.pool.shutdown(false).unwrap();
            let after = super::super::write_drain::BENCH_JOB_COUNTS
                .each_ref()
                .map(|n| n.load(Ordering::Relaxed));
            let [calls, cancelled, rejected] = std::array::from_fn(|i| after[i] - before[i]);
            rows.push(json!({"codec":codec,"chunk":chunk,"mib_s":speed,"logical_cus":1024,
                "encode_calls":calls,"cancelled_before_encode":cancelled,"rejected_after_encode":rejected,
                "prepared_produced":produced,"prepared_discarded":discards,
                "sampled_peak_reserved_bytes":peak.load(Ordering::Relaxed)}));
        }
    }
    json!(rows)
}

// Populate only the isolated metadata database. The extra records are never read as file data.
fn seed(fx: &Fixture, file: u64, count: u64) {
    fx.pool.with(|s| {
        let db = s.db.connection();
        db.execute(
            "WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<?1)
             INSERT INTO file_extents
             (file_id,logical_cluster,cluster_len,slab_id,slab_slot_start,flags,physical_len,codec,compressed_bytes)
             SELECT 9000000, i*16, e.cluster_len,e.slab_id,e.slab_slot_start,e.flags,e.physical_len,e.codec,e.compressed_bytes
             FROM seq CROSS JOIN
             (SELECT * FROM file_extents WHERE file_id=?2 ORDER BY logical_cluster LIMIT 1) AS e",
            rusqlite::params![count,file],
        )?;
        Ok(())
    }).unwrap();
}

fn temp_space(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .filter_map(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("meta_snapshot_")
                .then(|| entry.metadata().ok().map(|m| m.len()))
                .flatten()
        })
        .sum()
}

unsafe extern "C" fn vacuum_profile(
    _: u32,
    context: *mut std::ffi::c_void,
    statement: *mut std::ffi::c_void,
    elapsed: *mut std::ffi::c_void,
) -> std::ffi::c_int {
    let sql = rusqlite::ffi::sqlite3_sql(statement.cast());
    if !sql.is_null()
        && std::ffi::CStr::from_ptr(sql)
            .to_bytes()
            .starts_with(b"VACUUM INTO")
    {
        let total = &*context.cast::<AtomicU64>();
        total.fetch_add(*elapsed.cast::<u64>(), Ordering::Relaxed);
    }
    0
}

struct VacuumProfile<'a> {
    pool: &'a V6Pool,
    nanoseconds: Box<AtomicU64>,
}

impl Drop for VacuumProfile<'_> {
    fn drop(&mut self) {
        let mut guard = self
            .pool
            .inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(state) = guard.as_mut() {
            let handle = unsafe { state.db.connection().handle() };
            unsafe { rusqlite::ffi::sqlite3_trace_v2(handle, 0, None, std::ptr::null_mut()) };
        }
    }
}

fn b2(root: &Path) -> Value {
    let mut rows = Vec::new();
    for count in [100_000, 500_000, 1_000_000] {
        let fx = Fixture::new(
            root,
            5,
            CompressionCodec::Lz4,
            CacheMode::WriteBack,
            128,
            512,
        );
        let pool = &fx.pool;
        let file = pool.create_file("b2.bin", 0).unwrap().id;
        bench::write(pool, file, &data(4 * MIB, 0, 1), MIB);
        let target = pool.create_file("contender.bin", 0).unwrap().id;
        seed(&fx, file, count);
        let db = fx.db();
        let actual: u64 = db
            .query_row("SELECT count(*) FROM file_extents", [], |r| r.get(0))
            .unwrap();
        let db_path = fx.local.join(meta_db::META_DB_FILE);
        let db_file_bytes = fs::metadata(&db_path).unwrap().len();
        let pages: u64 = db.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
        let page_size: u64 = db.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
        let wal_bytes = fs::metadata(format!("{}-wal", db_path.display())).map_or(0, |m| m.len());
        let baseline = rss().unwrap_or(0);
        let peak_rss = AtomicU64::new(baseline);
        let peak_temp = AtomicU64::new(0);
        let stop = AtomicBool::new(false);
        let ready = std::sync::Barrier::new(4);
        let trace_before = pool
            .io_flight_snapshot()
            .events
            .last()
            .map_or(0, |event| event.seq);
        let vacuum = VacuumProfile {
            pool,
            nanoseconds: Box::new(AtomicU64::new(0)),
        };
        pool.with(|s| {
            let handle = unsafe { s.db.connection().handle() };
            let profile = unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    handle,
                    rusqlite::ffi::SQLITE_TRACE_PROFILE as u32,
                    Some(vacuum_profile),
                    (&*vacuum.nanoseconds as *const AtomicU64).cast_mut().cast(),
                )
            };
            assert_eq!(profile, rusqlite::ffi::SQLITE_OK);
            Ok(())
        })
        .unwrap();
        let (elapsed, summary) = thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    peak_rss.fetch_max(rss().unwrap_or(0), Ordering::Relaxed);
                    peak_temp.fetch_max(temp_space(&fx.local), Ordering::Relaxed);
                    thread::sleep(Duration::from_millis(1));
                }
            });
            let jobs: Vec<_> = (0..3)
                .map(|op| {
                    let stop = &stop;
                    let ready = &ready;
                    scope.spawn(move || {
                        let mut samples = Vec::new();
                        let mut buffer = [0; 4096];
                        let input = [0; 65536];
                        ready.wait();
                        thread::sleep(Duration::from_millis(10));
                        while !stop.load(Ordering::Relaxed) {
                            let before = Instant::now();
                            match op {
                                0 => {
                                    pool.stat_id(file).unwrap();
                                }
                                1 => {
                                    pool.read_at(file, 0, &mut buffer).unwrap();
                                }
                                _ => {
                                    pool.write_at(target, 0, &input).unwrap();
                                }
                            }
                            samples.push(ms(before));
                            thread::sleep(Duration::from_millis(10));
                        }
                        lat(&mut samples)
                    })
                })
                .collect();
            let start = Instant::now();
            ready.wait();
            let backup = pool.backup_metadata_snapshot();
            let elapsed = ms(start);
            stop.store(true, Ordering::Relaxed);
            let summary: Vec<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
            (elapsed, (backup, summary))
        });
        let vacuum_profile_ns = vacuum.nanoseconds.load(Ordering::Relaxed);
        drop(vacuum);
        let (backup, summary) = summary;
        backup.unwrap();
        let snapshot_writes: Vec<_> = pool
            .io_flight_snapshot()
            .events
            .into_iter()
            .filter(|event| {
                event.seq > trace_before
                    && event.op == "snapshot"
                    && event.phase == IoTracePhase::Done
            })
            .map(|event| event.io_ms)
            .collect();
        let vacuum_path = fx.local.join("phase-vacuum.sqlite");
        let start = Instant::now();
        db.execute("VACUUM INTO ?1", [vacuum_path.to_str().unwrap()])
            .unwrap();
        let vacuum = ms(start);
        let compressed_path = fx.local.join("phase-vacuum.zst");
        let start = Instant::now();
        zstd::stream::copy_encode(
            fs::File::open(&vacuum_path).unwrap(),
            fs::File::create(&compressed_path).unwrap(),
            3,
        )
        .unwrap();
        let zstd = ms(start);
        let start = Instant::now();
        for i in 0..5 {
            let output = fx.local.join(format!("phase-member-{i}.zst"));
            fs::copy(&compressed_path, &output).unwrap();
            fs::OpenOptions::new()
                .write(true)
                .open(output)
                .unwrap()
                .sync_all()
                .unwrap();
        }
        let copies = ms(start);
        rows.push(json!({"seed_extents":count,"actual_extents":actual,"db_bytes":pages*page_size,
            "db_file_bytes":db_file_bytes,"db_wal_bytes":wal_bytes,
            "vacuum_inside_backup_ms":vacuum_profile_ns as f64/1e6,
            "member_snapshot_publish_ms":snapshot_writes,
            "backup_ms":elapsed,"phase_replay":{"vacuum_ms":vacuum,"zstd_ms":zstd,"five_member_copy_sync_ms":copies},
            "stat":summary[0],"read":summary[1],"write":summary[2],
            "sampled_peak_rss_delta":peak_rss.load(Ordering::Relaxed)-baseline,
            "sampled_peak_temporary_bytes":peak_temp.load(Ordering::Relaxed)}));
    }
    json!(rows)
}

fn b4(root: &Path) -> Value {
    let mut rows = Vec::new();
    let bytes = data(16 * MIB, 0, 2);
    for count in [100_000, 500_000] {
        for (codec, fresh) in [
            (CompressionCodec::Lz4, false),
            (CompressionCodec::Lz4, true),
            (CompressionCodec::None, true),
        ] {
            let fx = Fixture::new(root, 5, codec, CacheMode::WriteBack, 128, 512);
            let pool = &fx.pool;
            let file = pool.create_file("overlap.bin", 0).unwrap().id;
            bench::write(pool, file, &bytes, MIB);
            seed(&fx, file, count);
            let fresh_files: Vec<_> = if fresh {
                let files = (0..1000)
                    .map(|i| pool.create_file(&format!("fresh-{i}.zip"), 0).unwrap().id)
                    .collect();
                let dirty = pool.create_file("dirty.bin", 0).unwrap().id;
                for i in 0..64 {
                    pool.write_at(dirty, (i * 2 * CLUSTER) as u64, &[17; 4096])
                        .unwrap();
                }
                files
            } else {
                Vec::new()
            };
            let dirty_before = pool.with(|s| Ok(s.stage.used_bytes()?)).unwrap();
            let timings = Arc::new(Timings::default());
            pool.with(|s| {
                s.timings = Some(timings.clone());
                Ok(())
            })
            .unwrap();
            let mut query_counts = Vec::new();
            let mut row_counts = Vec::new();
            let mut total_ms = 0.0;
            let mut seed = 59;
            for i in 0..1000 {
                let (id, offset) = if fresh {
                    (fresh_files[i], 0)
                } else {
                    (
                        file,
                        (rng(&mut seed) as usize % (bytes.len() / 4096) * 4096) as u64,
                    )
                };
                meta_db::bench_reset_overlap_counts();
                let start = Instant::now();
                pool.write_at(id, offset, &[17; 4096]).unwrap();
                total_ms += ms(start);
                let (q, r) = meta_db::bench_reset_overlap_counts();
                query_counts.push(q);
                row_counts.push(r);
            }
            let summary = |v: Vec<u64>| json!({"mean":v.iter().sum::<u64>() as f64/v.len() as f64,"max":v.iter().max()});
            let timings: Vec<_> = timings
                .snapshot()
                .into_iter()
                .filter(|r| r.operation == "v6.space.ensure_write_space")
                .collect();
            let dirty_after = pool.with(|s| Ok(s.stage.used_bytes()?)).unwrap();
            rows.push(json!({"seed_extents":count,"fresh":fresh,"codec":codec,
                "mib_s":rate(1000*4096,total_ms),"queries":summary(query_counts),
                "rows":summary(row_counts),"ensure_space_histogram":timings,
                "stage_used_bytes_before":dirty_before,"stage_used_bytes_after":dirty_after}));
        }
    }
    json!(rows)
}

fn allocation(db: &rusqlite::Connection, file: u64) -> Value {
    let counts: (u64,u64,u64,u64,u64) = db.query_row(
        "SELECT coalesce(sum(cluster_len),0),coalesce(sum(CASE WHEN codec=0 THEN cluster_len ELSE physical_len END),0),
         coalesce(sum(compressed_bytes),0),coalesce(sum(CASE WHEN codec=0 THEN cluster_len ELSE 0 END),0),
         coalesce(sum(CASE WHEN codec!=0 THEN cluster_len ELSE 0 END),0) FROM file_extents WHERE file_id=?1",
        [file],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).unwrap();
    let large: (u64,u64) = db.query_row(
        "SELECT count(*),coalesce(sum(live_clusters),0) FROM stripe_alloc a JOIN slabs s USING(slab_id) WHERE s.kind=0 AND a.live_clusters>0",
        [],|r|Ok((r.get(0)?,r.get(1)?)),
    ).unwrap();
    json!({"logical_slots":counts.0,"physical_slots":counts.1,"compressed_frame_bytes":counts.2,
        "raw_slots":counts.3,"encoded_logical_slots":counts.4,"large_rows":large.0,"large_live_slots":large.1})
}

fn b5(root: &Path) -> Value {
    let mut rows = Vec::new();
    for pattern in [[0, 1, 0, 1], [3, 5, 6, 7], [9, 10, 12, 13]] {
        let input: Vec<_> = (0..256)
            .flat_map(|i| data(CU, pattern[i % 4], i as u32 + 1))
            .collect();
        let slots = bench::slot_stream(CompressionCodec::Lz4, 256, &pattern);
        for (k, width) in [(3, 32), (5, 64), (8, 112)] {
            let fx = Fixture::new(
                root,
                k,
                CompressionCodec::Lz4,
                CacheMode::WriteBack,
                128,
                256,
            );
            let id = fx.pool.create_file("pack.bin", 0).unwrap().id;
            let speed = bench::write(&fx.pool, id, &input, MIB);
            let actual = allocation(&fx.db(), id);
            for multiplier in [1, 2, 4, 8, 16] {
                let t = Instant::now();
                let mut index = 0;
                let mut row_count = 0;
                let mut physical = 0;
                let mut logical = 0;
                let mut max_buffer = 0;
                while index < slots.len() {
                    let start = index;
                    let mut used = 0;
                    while index < slots.len() && used + slots[index] <= width {
                        used += slots[index];
                        index += 1;
                        if used == width || (index - start) * 16 >= multiplier * width {
                            break;
                        }
                    }
                    max_buffer = max_buffer.max((index - start) * CU);
                    physical += used;
                    logical += (index - start) * 16;
                    row_count += 1;
                }
                rows.push(json!({"members":k,"width":width,"pattern":pattern,"multiplier":multiplier,
                    "sim_rows":row_count,"sim_physical_occupancy":physical as f64/(width*row_count) as f64,
                    "sim_logical_density":logical as f64/(width*row_count) as f64,
                    "sim_logical_buffer_bytes":max_buffer,"simulation_ms":ms(t),
                    "pool_at_m4":actual,"pool_at_m4_mib_s":speed}));
            }
        }
    }
    json!(rows)
}

fn b7(root: &Path) -> Value {
    use super::super::write_drain::{
        BENCH_PROBE_WAIT_NS, BENCH_REDO_SYNC_COUNT, BENCH_REDO_SYNC_NS, BENCH_STAGE_TAIL_BYTES,
        BENCH_STAGE_TAIL_CALLS,
    };
    let mut rows = Vec::new();
    for (name, pattern) in [
        ("text.bin", 0),
        ("mixed.bin", 5),
        ("random.bin", 16),
        ("media.zip", 16),
    ] {
        let mut bytes = data(256 * MIB, pattern, 12);
        if name == "media.zip" {
            bytes[..4].copy_from_slice(b"PK\x03\x04");
        }
        for mode in [CacheMode::WriteBack, CacheMode::WriteThrough] {
            for codec in CODECS {
                let fx = Fixture::new(root, 5, codec, mode, 128, 512);
                let file = fx.pool.create_file(name, 0).unwrap().id;
                let before = fx.pool.member_io_bytes().1;
                let tail_calls_before = BENCH_STAGE_TAIL_CALLS.load(Ordering::Relaxed);
                let tail_bytes_before = BENCH_STAGE_TAIL_BYTES.load(Ordering::Relaxed);
                let redo_before = BENCH_REDO_SYNC_COUNT.load(Ordering::Relaxed);
                let redo_ns_before = BENCH_REDO_SYNC_NS.load(Ordering::Relaxed);
                let probe_before = BENCH_PROBE_WAIT_NS.load(Ordering::Relaxed);
                let speed = bench::write(&fx.pool, file, &bytes, MIB);
                let written = fx.pool.member_io_bytes().1 - before;
                let mut buf = vec![0; CU];
                let read_start = Instant::now();
                for (i, part) in bytes.chunks(CU).enumerate() {
                    assert_eq!(
                        fx.pool.read_at(file, (i * CU) as u64, &mut buf).unwrap(),
                        CU
                    );
                    assert_eq!(&buf, part);
                }
                rows.push(
                    json!({"file":name,"mode":mode,"codec":codec,"write_mib_s":speed,
                    "read_mib_s":rate(bytes.len(),ms(read_start)),"member_written_bytes":written,
                    "stage_tail_calls":BENCH_STAGE_TAIL_CALLS.load(Ordering::Relaxed)-tail_calls_before,
                    "stage_tail_bytes":BENCH_STAGE_TAIL_BYTES.load(Ordering::Relaxed)-tail_bytes_before,
                    "redo_sync_count":BENCH_REDO_SYNC_COUNT.load(Ordering::Relaxed)-redo_before,
                    "redo_sync_ms":(BENCH_REDO_SYNC_NS.load(Ordering::Relaxed)-redo_ns_before) as f64/1e6,
                    "probe_wait_ms":(BENCH_PROBE_WAIT_NS.load(Ordering::Relaxed)-probe_before) as f64/1e6,
                    "allocation":allocation(&fx.db(),file)}),
                );
            }
        }
    }
    json!(rows)
}

fn b8(root: &Path) -> Value {
    let mut rows = Vec::new();
    for k in [2, 5] {
        for pct in [30, 50, 70] {
            for threshold in [30, 60] {
                let fx = Fixture::new(
                    root,
                    k,
                    CompressionCodec::Lz4,
                    CacheMode::WriteBack,
                    128,
                    64,
                );
                let pool = &fx.pool;
                let mut active = Vec::new();
                let mut serial = 0;
                let mut seed = 528;
                let mut fill = |active: &mut Vec<(String, u64)>, target: usize| -> u64 {
                    while active.len() < target {
                        serial += 1;
                        let name = format!("small-{serial}.bin");
                        let file = pool.create_file(&name, 0).unwrap().id;
                        let bytes = data(CU, (serial % 7) + 8, serial as u32);
                        let written = pool
                            .write_at(file, 0, &bytes)
                            .and_then(|_| pool.flush_all_usb());
                        match written {
                            Ok(()) => active.push((name, file)),
                            Err(PoolError::OutOfSpace(_)) => {
                                pool.delete_path(&name).unwrap();
                                return 1;
                            }
                            Err(error) => panic!("{error}"),
                        }
                    }
                    0
                };
                let initial_oom = fill(&mut active, 300);
                for round in 1..=5 {
                    for _ in 0..active.len() * pct / 100 {
                        let index = rng(&mut seed) as usize % active.len();
                        pool.delete_path(&active.swap_remove(index).0).unwrap();
                    }
                    let reclaimed = pool.compact_slabs(threshold).unwrap();
                    let (failed, draining, slabs, oracle) = pool
                        .with(|s| {
                            let db = s.db.connection();
                            Ok((
                                s.compaction_failed_slabs.len(),
                                s.slab_cache
                                    .values()
                                    .filter(|slab| slab.state == SlabState::Draining)
                                    .count(),
                                s.slab_cache.len(),
                                space::DbStats::cached(db)? == space::DbStats::oracle(db)?,
                            ))
                        })
                        .unwrap();
                    let previous = active.len();
                    let oom = fill(&mut active, 300);
                    let db = fx.db();
                    let mut raw = 0;
                    for (_, id) in &active[previous..] {
                        let stats = allocation(&db, *id);
                        raw += usize::from(stats["encoded_logical_slots"] == 0);
                    }
                    rows.push(json!({"members":k,"delete_pct":pct,"threshold":threshold,"round":round,
                        "reclaimed_slabs":reclaimed,"registered_failed_slabs":failed,"draining":draining,
                        "slabs":slabs,"oracle_matches":oracle,"initial_out_of_space":initial_oom,
                        "refill_out_of_space":oom,"new_files":active.len()-previous,"all_raw_new_files":raw,
                        "active_files_after_refill":active.len()}));
                }
            }
        }
    }
    json!(rows)
}

fn b9(root: &Path) -> Value {
    use super::super::write_drain::{
        BENCH_BG_RAM_SHORT, BENCH_COMPRESS_REJECT, BENCH_CTX_PEAK, BENCH_RAW_FALLBACK,
        BENCH_SPILL_BYTES, BENCH_WAIT_RAM,
    };
    use super::super::BENCH_COMPRESSION_WORKERS;
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BENCH_COMPRESSION_WORKERS.store(0, Ordering::Relaxed);
        }
    }
    let _reset = Reset;
    let bytes = data(128 * MIB, 0, 17);
    let mut low_ram = Vec::new();
    for ram in [16, 32, 128] {
        for codec in [CompressionCodec::Lz4, CompressionCodec::ZstdFast] {
            let fx = Fixture::new(root, 5, codec, CacheMode::WriteBack, ram, 512);
            let id = fx.pool.create_file("low-ram.bin", 0).unwrap().id;
            let before = BENCH_WAIT_RAM.load(Ordering::Relaxed);
            let bg_before = BENCH_BG_RAM_SHORT.load(Ordering::Relaxed);
            let spill_before = BENCH_SPILL_BYTES.load(Ordering::Relaxed);
            let reject_before = BENCH_COMPRESS_REJECT.load(Ordering::Relaxed);
            let raw_before: Vec<u64> = BENCH_RAW_FALLBACK
                .iter()
                .map(|n| n.load(Ordering::Relaxed))
                .collect();
            let ctx_before = BENCH_CTX_PEAK.load(Ordering::Relaxed);
            let speed = bench::write(&fx.pool, id, &bytes, MIB);
            // plan §4.2 B9-a diagnosis: which budget actually throttles the
            // low-RAM write (background floor, spill, compress admission,
            // probe-skip Raw fallback) and the real context reservation peak.
            let raw_now: Vec<u64> = BENCH_RAW_FALLBACK
                .iter()
                .map(|n| n.load(Ordering::Relaxed))
                .collect();
            let raw_delta: Vec<u64> = raw_now
                .iter()
                .zip(&raw_before)
                .map(|(now, before)| now - before)
                .collect();
            low_ram.push(json!({"ram_mib":ram,"codec":codec,"mib_s":speed,
                "wait_ram":BENCH_WAIT_RAM.load(Ordering::Relaxed)-before,
                "background_ram_shortfall_count":BENCH_BG_RAM_SHORT.load(Ordering::Relaxed)-bg_before,
                "spill_bytes":BENCH_SPILL_BYTES.load(Ordering::Relaxed)-spill_before,
                "compress_reservation_rejections":BENCH_COMPRESS_REJECT.load(Ordering::Relaxed)-reject_before,
                "raw_fallback_by_reason":{"probe_skip":raw_delta[0],"magic_path_skip":raw_delta[1],"incompressible_frame":raw_delta[2],"ram_pressure":raw_delta[3]},
                "codec_context_peak_bytes":BENCH_CTX_PEAK.load(Ordering::Relaxed).max(ctx_before)}));
        }
    }
    let mut workers = Vec::new();
    for n in [1, 2, 4, 8] {
        BENCH_COMPRESSION_WORKERS.store(n, Ordering::Relaxed);
        for codec in CODECS.into_iter().skip(1) {
            let fx = Fixture::new(root, 5, codec, CacheMode::WriteBack, 128, 512);
            let id = fx.pool.create_file("workers.bin", 0).unwrap().id;
            let speed = bench::write(&fx.pool, id, &bytes, MIB);
            let started = Instant::now();
            thread::scope(|scope| {
                for i in 0..n {
                    let bytes = &bytes;
                    scope.spawn(move || {
                        for buf in bytes.chunks(CU).skip(i).step_by(n) {
                            std::hint::black_box(
                                crate::v6::compression::encode_cu(codec, buf).unwrap(),
                            );
                        }
                    });
                }
            });
            workers.push(json!({"workers":n,"codec":codec,"e2e_mib_s":speed,"encode_mib_s":rate(bytes.len(),ms(started))}));
        }
    }
    json!({"low_ram":low_ram,"workers":workers})
}

/// B7 stage separation (plan §2.4/§4.2): map WUP_BENCH_VARIANT onto the
/// cfg(test) toggles. Unset/`a3_a42_a43` is the full phase-2 build.
fn apply_bench_variant() {
    use crate::v6::compression::BENCH_DISABLE_PROBE_BACKOFF as NO_BACKOFF;
    use super::super::write_drain::BENCH_DISABLE_MULTI_ROW_DRAIN as NO_DRAIN;
    match std::env::var("WUP_BENCH_VARIANT").ok().as_deref() {
        Some("a3") => {
            NO_BACKOFF.store(true, Ordering::Relaxed);
            NO_DRAIN.store(true, Ordering::Relaxed);
        }
        Some("a3_a42_a43") | None => {
            NO_BACKOFF.store(false, Ordering::Relaxed);
            NO_DRAIN.store(false, Ordering::Relaxed);
        }
        Some("a3_a42") => {
            NO_BACKOFF.store(false, Ordering::Relaxed);
            NO_DRAIN.store(true, Ordering::Relaxed);
        }
        Some(other) => panic!("unknown WUP_BENCH_VARIANT: {other}"),
    }
}

#[test]
#[ignore = "isolated fixed-volume compression benchmark"]
fn compression_bench_probe() {
    assert_eq!(std::env::var("WUP_BENCH_ISOLATED").as_deref(), Ok("1"));
    // plan §4.2 P2-R2-CRIT-3: the probe only ever writes to the explicit
    // WUP_BENCH_OUT path; missing or protected targets refuse to run.
    let out_text = std::env::var("WUP_BENCH_OUT")
        .expect("WUP_BENCH_OUT must name a fresh output path");
    let out = PathBuf::from(out_text);
    guard_bench_out(&out);
    apply_bench_variant();
    let dir = bench::work_dir();
    let out = out.as_path();
    let functions: [(&str, fn(&Path) -> Value); 7] = [
        ("B2", b2),
        ("B3", b3),
        ("B4", b4),
        ("B5", b5),
        ("B7", b7),
        ("B8", b8),
        ("B9", b9),
    ];
    let only = std::env::var("WUP_BENCH_ONLY").ok();
    assert!(only.as_ref().is_none_or(|selected| {
        selected
            .split(',')
            .all(|key| functions.iter().any(|(name, _)| *name == key))
    }));
    let mut failed = Vec::new();
    for (key, run) in functions {
        if only
            .as_ref()
            .is_some_and(|selected| !selected.split(',').any(|name| name == key))
        {
            continue;
        }
        println!("starting {key}");
        match std::panic::catch_unwind(|| run(dir.path())) {
            Ok(value) => result(out, key, value),
            Err(_) => failed.push(key),
        }
    }
    bench::finish(dir);
    assert!(failed.is_empty(), "failed benchmark groups: {failed:?}");
}
