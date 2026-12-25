//! Diagnostic runs on local files with the real v6 workers and hub limiter.
use super::*;
use crate::v6::member_spill::SpillStore;
use std::sync::mpsc;
use std::time::{SystemTime, UNIX_EPOCH};

const HUB_A: u32 = 11;
const HUB_B: u32 = 12;
const STALL_MS: u64 = 2_500;
const MIB: u64 = 1024 * 1024;

struct Bench {
    pool: V6Pool,
    _fixture: Fixture,
    limiter: Arc<HubWriteLimiter>,
    row_bytes: usize,
    pool_id: [u8; 16],
}

impl Bench {
    fn new(a: u32, b: u32, b_limit: usize) -> Self {
        let fixture = Fixture::with_member_count(a + b);
        let pool = V6Pool::init(
            fixture.members.clone(),
            &fixture.dir.path().join("local"),
            V6PoolConfig {
                member_quota_bytes: Some(6 * SLAB_DISK_BYTES),
                ..V6PoolConfig::default()
            },
        )
        .unwrap();
        attach_test_identities(&pool, &fixture.members);
        let limiter = Arc::new(HubWriteLimiter::with_policy(
            BTreeMap::from([(HUB_A, 1), (HUB_B, b_limit)]),
            BTreeMap::from([(HUB_A, 0), (HUB_B, 0)]),
            true,
            false,
        ));
        pool.set_hub_policy(
            (0..a + b)
                .map(|id| (id, if id < a { HUB_A } else { HUB_B }))
                .collect(),
            Arc::clone(&limiter),
        )
        .unwrap();
        let (pool_id, row_bytes) = pool
            .with(|state| {
                assert!(state.wb_enabled());
                let mut allocator = state.allocator()?;
                let slab = state.create_slab(&mut allocator, SlabKind::Large)?;
                assert_eq!(
                    slab.members.iter().filter(|&&member| member < a).count(),
                    if a == 1 { 1 } else { 2 }
                );
                assert_eq!(
                    slab.members.iter().filter(|&&member| member >= a).count(),
                    b as usize
                );
                println!("preallocated Large slab_members={:?}", slab.members);
                Ok((
                    state.pool_id,
                    slab.row_clusters(RaidMode::Raid5) * CLUSTER_SIZE,
                ))
            })
            .unwrap();
        pool.inner.scheduler.set_budgets(192 * MIB, 128 * MIB);
        Self {
            pool,
            _fixture: fixture,
            limiter,
            row_bytes,
            pool_id,
        }
    }

    fn spill_records(&self) -> BTreeMap<u32, usize> {
        let records =
            SpillStore::scan_valid_records(&self.pool.inner.meta_dir.join("spill"), self.pool_id)
                .unwrap();
        let mut counts = BTreeMap::new();
        for record in records {
            *counts.entry(record.member_id).or_default() += 1;
        }
        counts
    }
}

#[derive(Clone, Copy)]
struct Epoch {
    instant: Instant,
    unix_ms: u64,
}

impl Epoch {
    fn now() -> Self {
        Self {
            instant: Instant::now(),
            unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        }
    }

    fn elapsed(self) -> u64 {
        self.instant.elapsed().as_millis() as u64
    }

    fn until(self, ms: u64) {
        thread::sleep(
            (self.instant + Duration::from_millis(ms)).saturating_duration_since(Instant::now()),
        );
    }
}

struct WriteCall {
    name: &'static str,
    start_ms: u64,
    end_ms: u64,
    bytes: usize,
}

struct Run<'a> {
    bench: &'a Bench,
    epoch: Epoch,
    calls: Mutex<Vec<WriteCall>>,
}

struct TimingGuard(bool);

impl TimingGuard {
    fn enable() -> Self {
        let previous = diagnostics::enabled();
        diagnostics::set_enabled(true);
        Self(previous)
    }
}

impl Drop for TimingGuard {
    fn drop(&mut self) {
        diagnostics::set_enabled(self.0);
    }
}

impl Run<'_> {
    fn write(&self, name: &'static str, file: u64, offset: usize, data: &[u8]) {
        let start_ms = self.epoch.elapsed();
        let bytes = self.bench.pool.write_at(file, offset as u64, data).unwrap();
        let end_ms = self.epoch.elapsed();
        assert_eq!(bytes, data.len());
        self.calls.lock().unwrap().push(WriteCall {
            name,
            start_ms,
            end_ms,
            bytes,
        });
    }

    fn feed(
        &self,
        file: u64,
        offset: usize,
        batches: u64,
        first_ms: u64,
        interval_ms: u64,
        rows: usize,
    ) {
        let batch = vec![0x61; self.bench.row_bytes * rows];
        for i in 0..batches {
            self.epoch.until(first_ms + i * interval_ms);
            self.write(
                "sequential",
                file,
                offset + (i as usize * batch.len()),
                &batch,
            );
        }
    }

    fn events(&self) -> Vec<IoTraceEvent> {
        let trace = self.bench.pool.io_flight_snapshot();
        assert!(trace.fault_reason.is_none(), "{:?}", trace.fault_reason);
        trace
            .events
            .into_iter()
            .filter(|event| event.unix_ms >= self.epoch.unix_ms)
            .collect()
    }

    fn wait_for_create_on_a(&self) -> u64 {
        while self.epoch.elapsed() < 1_800 {
            if let Some(event) = self.events().into_iter().find(|event| {
                event.hub_id == Some(HUB_A)
                    && event.op == "create"
                    && event.phase == IoTracePhase::Enqueue
            }) {
                return event.unix_ms - self.epoch.unix_ms;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!("slab creation did not reach Hub A during the stall");
    }
}

#[derive(Default)]
struct Samples {
    stragglers: usize,
    spill_bytes: u64,
    busy_state: usize,
    busy_scheduler: usize,
    max_queued: usize,
}

fn run_stall(bench: &Bench, name: &str, hub_stall: bool, action: impl FnOnce(&Run<'_>)) {
    let _timings = TimingGuard::enable();
    let scheduler = &bench.pool.inner.scheduler;
    let ram_waits = || super::super::write_drain::BENCH_WAIT_RAM.load(Ordering::Relaxed);
    let initial_ram_waits = ram_waits();
    let (run, end_ms, samples) = thread::scope(|scope| {
        let (started, armed) = mpsc::sync_channel(0);
        let injector = scope.spawn(move || {
            let permit = hub_stall.then(|| bench.limiter.acquire(Some(HUB_A)));
            let epoch = Epoch::now();
            started.send(epoch).unwrap();
            epoch.until(STALL_MS);
            drop(permit);
            epoch.elapsed()
        });
        let run = Run {
            bench,
            epoch: armed.recv().unwrap(),
            calls: Mutex::default(),
        };
        let (end_sampling, sampling) = mpsc::channel();
        let sampler = scope.spawn(move || {
            let mut samples = Samples::default();
            loop {
                if let Some(stats) = scheduler.try_stats() {
                    samples.stragglers = samples.stragglers.max(stats.stragglers);
                    samples.spill_bytes = samples.spill_bytes.max(stats.spill_bytes);
                    samples.max_queued = samples.max_queued.max(stats.queued);
                } else {
                    samples.busy_scheduler += 1;
                }
                if bench.pool.inner.state.try_lock().is_err() {
                    samples.busy_state += 1;
                }
                match sampling.recv_timeout(Duration::from_millis(20)) {
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    _ => return samples,
                }
            }
        });
        action(&run);
        let end_ms = injector.join().unwrap();
        end_sampling.send(()).unwrap();
        (run, end_ms, sampler.join().unwrap())
    });
    let slow_ops: Vec<_> = bench
        .pool
        .inner
        .timings
        .as_ref()
        .unwrap()
        .snapshot()
        .into_iter()
        .filter(|row| row.max_us >= 50_000.0)
        .map(|row| {
            (
                row.operation,
                row.drain_reason,
                (row.max_us / 1000.0).round() as u64,
            )
        })
        .collect();
    println!("{name} timing_max_ms_(op,reason,ms)={slow_ops:?}");
    // Include writes that were handed off before the release and completed afterwards.
    bench.pool.drain_all().unwrap();
    let events = run.events();
    let writes: Vec<_> = events
        .iter()
        .filter(|event| event.hub_id == Some(HUB_B) && event.op == "write")
        .collect();
    let mut bins = vec![(0usize, 0usize); end_ms.div_ceil(100) as usize];
    let mut last_ms = 0;
    let mut max_gap = 0;
    let mut max_gap_start = 0;
    let mut recovered = 0;
    let mut first_recovered = None;
    let mut counts = BTreeMap::new();
    for event in writes
        .iter()
        .filter(|event| event.phase == IoTracePhase::Done)
    {
        let elapsed = event.unix_ms - run.epoch.unix_ms;
        if elapsed >= end_ms {
            first_recovered.get_or_insert(elapsed);
            recovered += event.op_count;
            continue;
        }
        if elapsed - last_ms > max_gap {
            max_gap = elapsed - last_ms;
            max_gap_start = last_ms;
        }
        last_ms = elapsed;
        bins[(elapsed / 100) as usize].0 += event.op_count;
        bins[(elapsed / 100) as usize].1 += event.bytes;
        *counts.entry(event.member_id).or_insert(0) += event.op_count;
    }
    if end_ms - last_ms > max_gap {
        max_gap = end_ms - last_ms;
        max_gap_start = last_ms;
    }
    let submitted_in_gap = writes
        .iter()
        .filter(|event| {
            let elapsed = event.unix_ms - run.epoch.unix_ms;
            event.phase == IoTracePhase::Enqueue
                && elapsed > max_gap_start
                && elapsed < max_gap_start + max_gap
        })
        .count();
    let calls = run.calls.into_inner().unwrap();
    let unrelated_ms = calls
        .iter()
        .find(|call| call.name == "unrelated")
        .map(|call| call.end_ms - call.start_ms);
    println!(
        "{name} B_gap_across_release_ms={:?} unrelated_write_ms={unrelated_ms:?}",
        first_recovered.map(|time| time - last_ms)
    );
    if name == "S1a-fast" {
        // At each call boundary, assume the entire next batch has entered the
        // scheduler. Pieces already handed off to the runtime cannot be queued.
        let mut accepted_rows = 0;
        let mut upper_bound = 0;
        for call in &calls {
            accepted_rows += call.bytes / bench.row_bytes;
            for member in [1, 2] {
                let handed_off = writes
                    .iter()
                    .filter(|event| {
                        event.member_id == member
                            && event.phase == IoTracePhase::Enqueue
                            && event.unix_ms - run.epoch.unix_ms < call.start_ms
                    })
                    .count();
                upper_bound = upper_bound.max(accepted_rows.saturating_sub(handed_off));
            }
        }
        println!("S1a-fast B_queue_per_lane_upper_bound={upper_bound}");
    }
    let slowest = calls
        .iter()
        .max_by_key(|call| call.end_ms - call.start_ms)
        .unwrap();
    let done = counts.values().sum::<usize>();
    println!(
        "{name} window_ms={end_ms} foreground_max_ms={} slowest={}@{}..{} accepted_bytes={} calls={} B_gap_ms={max_gap} B_gap_start_ms={max_gap_start} B_enqueues_inside_gap={submitted_in_gap} B_done={done} B_done_per_member={counts:?} B_done_after_window={recovered} stragglers_peak={} spill_peak_bytes={} queue_peak={} busy_state_samples={} busy_scheduler_samples={} wait_ram={}",
        slowest.end_ms - slowest.start_ms, slowest.name, slowest.start_ms, slowest.end_ms,
        calls.iter().map(|call| call.bytes).sum::<usize>(), calls.len(), samples.stragglers,
        samples.spill_bytes, samples.max_queued, samples.busy_state, samples.busy_scheduler,
        ram_waits() - initial_ram_waits,
    );
    println!("{name} B_100ms_bins_(done,bytes)={bins:?}");
    assert!(done + recovered > 0, "{name}: no Hub B writes in the trace");
    if matches!(
        name,
        "S1a-fast" | "S2-natural-spill" | "S2-spill-io" | "S4-small-create" | "S5-spill-budget"
    ) {
        assert!(
            max_gap < 1_200,
            "{name}: Hub B writes paused for {max_gap}ms"
        );
    }
    if name == "S3-large-boundary" {
        assert!(
            max_gap < 1_000,
            "{name}: Hub B writes paused for {max_gap}ms"
        );
    }
    if hub_stall {
        let a_wait = events
            .iter()
            .filter(|event| event.hub_id == Some(HUB_A) && event.phase == IoTracePhase::Start)
            .map(|event| event.hub_wait_ms)
            .max()
            .unwrap_or_default();
        println!("{name} hub_A_max_wait_ms={a_wait}");
        assert!(
            a_wait >= 1_000,
            "{name}: the intended Hub A wait was not exercised"
        );
    }
}

#[test]
fn repro_s1_single_member_stall_preallocated_slab() {
    let fast = Bench::new(1, 2, 3);
    let file = make(&fast.pool, "fast");
    run_stall(&fast, "S1a-fast", true, |run| {
        run.feed(file, 0, 20, 0, 125, 2);
        println!("S1a-fast spill_records={:?}", fast.spill_records());
    });

    let loaded = Bench::new(1, 2, 1);
    let file = make(&loaded.pool, "loaded");
    run_stall(&loaded, "S1b-loaded", true, |run| {
        let permit = loaded.limiter.acquire(Some(HUB_B));
        thread::scope(|scope| {
            let after_burst = scope.spawn(|| {
                let burst = vec![0x53; 32 * loaded.row_bytes];
                run.write("burst", file, 0, &burst);
                run.feed(file, burst.len(), 19, 0, 125, 1);
            });
            run.epoch.until(700);
            let admitted = run
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|call| call.bytes / loaded.row_bytes)
                .sum::<usize>();
            let scheduler_queue_lower_bound = admitted.saturating_sub(16);
            let ready = loaded
                .pool
                .inner
                .scheduler
                .wait_for_pacing(&[0, 1, 2], Duration::ZERO);
            println!("S1b-loaded injected_B_load_ms={} admitted_rows={admitted} B_queue_per_lane_lower_bound={scheduler_queue_lower_bound} pacing_ready={ready}", run.epoch.elapsed());
            drop(permit);
            assert!(scheduler_queue_lower_bound >= 5);
            after_burst.join().unwrap();
            let b_times = run
                .events()
                .into_iter()
                .filter(|event| {
                    event.hub_id == Some(HUB_B)
                        && event.op == "write"
                        && event.phase == IoTracePhase::Done
                })
                .map(|event| event.unix_ms - run.epoch.unix_ms)
                .filter(|&ms| ms >= 700 && ms < STALL_MS);
            let post_load_gap = b_times
                .chain([STALL_MS])
                .fold((700, 0), |(last, max), ms| (ms, max.max(ms - last)))
                .1;
            println!("S1b-loaded B_gap_after_load_release_ms={post_load_gap}");
        });
        println!("S1b-loaded spill_records={:?}", loaded.spill_records());
    });
}

#[test]
fn repro_s2_two_members_same_hub_stall_triggers_spill_lock() {
    let bench = Bench::new(3, 2, 2);
    let file = make(&bench.pool, "spill");
    run_stall(&bench, "S2-natural-spill", true, |run| {
        thread::scope(|scope| {
            scope.spawn(|| run.feed(file, 0, 23, 0, 105, 2));
            run.epoch.until(2_350);
            let records = bench.spill_records();
            println!("S2-natural-spill spill_records={records:?}");
            assert!(records.keys().all(|&member| member < 3));
            assert!(!records.is_empty(), "the second straggler did not spill");
        });
    });

    #[cfg(windows)]
    {
        let control = Bench::new(3, 2, 2);
        let file = make(&control.pool, "spill-io");
        let scheduler = &control.pool.inner.scheduler;
        run_stall(&control, "S2-spill-io", false, |run| {
            thread::scope(|scope| {
                scope.spawn(|| run.feed(file, 0, 25, 0, 100, 1));
                run.epoch.until(400);
                let (entered, ready) = mpsc::sync_channel(0);
                let epoch = run.epoch;
                scheduler.before_spill_sync_for_test(move || {
                    let start = epoch.elapsed();
                    if entered.send(start).is_ok() {
                        epoch.until(start + 1_500);
                    }
                });
                let spill = scope.spawn(|| scheduler.spill_rows_durable(|_| true).unwrap());
                let start = ready.recv_timeout(Duration::from_secs(1)).unwrap();
                run.epoch.until(start + 1_250);
                assert!(
                    (0..20).any(|_| {
                        let ready = scheduler.try_stats().is_some();
                        if !ready {
                            thread::sleep(Duration::from_millis(5));
                        }
                        ready
                    }),
                    "SSD sync held the scheduler lock"
                );
                let done = run
                    .events()
                    .into_iter()
                    .filter(|event| {
                        event.hub_id == Some(HUB_B)
                            && event.op == "write"
                            && event.phase == IoTracePhase::Done
                            && (start + 250..start + 1_250)
                                .contains(&(event.unix_ms - run.epoch.unix_ms))
                    })
                    .count();
                println!("S2-spill-io sync_delay_ms=1500 B_writes_during_sync={done}");
                assert!(done >= 4, "Hub B stalled while SSD sync was delayed");
                spill.join().unwrap();
            });
        });
    }
}

#[test]
fn repro_s3_slab_boundary_creation_while_member_stalled() {
    let bench = Bench::new(1, 2, 3);
    let file = make(&bench.pool, "boundary");
    let other = make(&bench.pool, "other");
    let filled = (SLAB_STRIPES - 3) * bench.row_bytes;
    let data = vec![0x62; filled];
    assert_eq!(bench.pool.write_at(file, 0, &data).unwrap(), filled);
    bench.pool.drain_all().unwrap();
    let original = bench
        .pool
        .with(|state| {
            assert_eq!(state.slab_cache.len(), 1);
            assert_eq!(state.free_rows_fifo.len(), 3);
            Ok(*state.slab_cache.keys().next().unwrap())
        })
        .unwrap();
    run_stall(&bench, "S3-large-boundary", true, |run| {
        run.write("boundary", file, filled, &vec![0x63; 5 * bench.row_bytes]);
        let create_ms = run.wait_for_create_on_a();
        let replacement = bench
            .pool
            .with(|state| {
                let mut stmt = state
                    .db
                    .connection()
                    .prepare("SELECT slab_id,state FROM slabs WHERE slab_id>?1 ORDER BY slab_id")?;
                let states = stmt
                    .query_map([original], |row| {
                        Ok((row.get::<_, u32>(0)?, row.get::<_, u8>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(states.len(), 2);
                let [(abandoned, 3), (replacement, 0)] = states.as_slice() else {
                    panic!("expected Reclaiming and Active slabs, found {states:?}");
                };
                assert!(state.abandoned_slab_creates.contains_key(abandoned));
                assert_eq!(state.slab(*replacement)?.members, [1, 2]);
                Ok(*replacement)
            })
            .unwrap();
        run.write("unrelated", other, 0, &[0x64; CLUSTER_SIZE]);
        run.feed(file, filled + 5 * bench.row_bytes, 19, 100, 125, 1);
        let boundary = run
            .calls
            .lock()
            .unwrap()
            .iter()
            .find(|call| call.name == "boundary")
            .map(|call| call.end_ms - call.start_ms)
            .unwrap();
        println!("S3-large-boundary boundary_write_ms={boundary} create_A_ms={create_ms} replacement_slab={replacement}");
        assert!(boundary < 1_200, "Large boundary write took {boundary}ms");
        let creates_on_a = run
            .events()
            .iter()
            .filter(|event| {
                event.hub_id == Some(HUB_A)
                    && event.op == "create"
                    && event.phase == IoTracePhase::Enqueue
            })
            .count();
        assert_eq!(creates_on_a, 1, "the replacement retried creation on Hub A");
    });
}

#[test]
fn repro_s3_keeps_original_create_when_healthy_members_cannot_form_a_slab() {
    let bench = Bench::new(1, 1, 2);
    let file = make(&bench.pool, "boundary-no-replacement");
    let filled = (SLAB_STRIPES - 1) * bench.row_bytes;
    assert_eq!(
        bench.pool.write_at(file, 0, &vec![0x62; filled]).unwrap(),
        filled
    );
    bench.pool.drain_all().unwrap();
    bench.pool.with(|state| {
        assert_eq!(state.slab_cache.len(), 1);
        assert_eq!(state.free_rows_fifo.len(), 1);
        Ok(())
    }).unwrap();

    run_stall(&bench, "S3-no-healthy-layout", true, |run| {
        thread::scope(|scope| {
            let writer = scope.spawn(|| {
                // Request more than one WB window so the writer revisits
                // the buffered tail after admitting the final free row.
                run.write(
                    "boundary",
                    file,
                    filled,
                    &vec![0x63; (WB_ADMISSION_ROWS + 1) * bench.row_bytes],
                );
            });
            let create_ms = run.wait_for_create_on_a();
            run.epoch.until(create_ms + 400);
            bench
                .pool
                .with(|state| {
                    assert!(state.abandoned_slab_creates.is_empty());
                    let creating: u32 = state.db.connection().query_row(
                        "SELECT COUNT(*) FROM slabs WHERE state=2",
                        [],
                        |r| r.get(0),
                    )?;
                    assert_eq!(creating, 1);
                    Ok(())
                })
                .unwrap();
            assert!(!writer.is_finished());
            writer.join().unwrap();
        });
    });

    bench
        .pool
        .with(|state| {
            assert_eq!(state.slab_cache.len(), 2);
            assert!(state
                .slab_cache
                .values()
                .all(|slab| slab.state == SlabState::Active));
            Ok(())
        })
        .unwrap();
}

#[test]
fn repro_s4_small_slab_creation_while_member_stalled() {
    let bench = Bench::new(1, 2, 2);
    let small = make(&bench.pool, "small");
    let bulk = make(&bench.pool, "bulk");
    let other = make(&bench.pool, "unrelated");
    bench
        .pool
        .write_at(small, 0, &[0x65; CLUSTER_SIZE])
        .unwrap();
    // Age a few already-written rows so that Hub B's next flush falls inside
    // the state-lock hold, even though the rest of the writes complete later.
    let seed = vec![0x64; 2 * bench.row_bytes];
    bench.pool.write_at(bulk, 0, &seed).unwrap();
    assert!(wait_for_state(&bench.pool, |_| bench
        .pool
        .inner
        .scheduler
        .stats()
        .unflushed_rows
        == 6));
    thread::sleep(Duration::from_millis(650));
    run_stall(&bench, "S4-small-create", true, |run| {
        let permits: Vec<_> = (0..2).map(|_| bench.limiter.acquire(Some(HUB_B))).collect();
        run.write(
            "seed-B",
            bulk,
            seed.len(),
            &vec![0x66; 20 * bench.row_bytes],
        );
        thread::scope(|scope| {
            let flush = scope.spawn(|| {
                let start = run.epoch.elapsed();
                bench.pool.flush_file(small).unwrap();
                println!(
                    "S4-small-create triggering_flush_ms={}",
                    run.epoch.elapsed() - start
                );
            });
            let create_ms = run.wait_for_create_on_a();
            assert!(
                wait_for_state(&bench.pool, |_| true) && run.epoch.elapsed() < create_ms + 1_000,
                "Small slab creation kept pool state locked"
            );
            drop(permits);
            let writer = scope.spawn(|| {
                run.write("unrelated", other, 0, &vec![0x67; bench.row_bytes]);
                run.feed(other, bench.row_bytes, 17, 350, 125, 1);
            });
            run.epoch.until(2_350);
            let stats = bench.pool.inner.scheduler.stats();
            let flushes: Vec<_> = run
                .events()
                .into_iter()
                .filter(|event| {
                    event.hub_id == Some(HUB_B)
                        && event.op == "flush"
                        && event.phase == IoTracePhase::Done
                })
                .map(|event| (event.member_id, event.unix_ms - run.epoch.unix_ms))
                .collect();
            let state_busy = bench.pool.inner.state.try_lock().is_err();
            println!("S4-small-create create_A_ms={create_ms} state_busy_at_2350ms={state_busy} B_raw_flush_done_(member,ms)={flushes:?} scheduler_unflushed_rows={} spill_records_before_release={:?}", stats.unflushed_rows, bench.spill_records());
            writer.join().unwrap();
            let delay = run
                .calls
                .lock()
                .unwrap()
                .iter()
                .find(|call| call.name == "unrelated")
                .map(|call| call.end_ms - call.start_ms)
                .unwrap();
            assert!(
                delay < 1_200,
                "unrelated write took {delay}ms during Small creation"
            );
            flush.join().unwrap();
            println!(
                "S4-small-create spill_records_after_release={:?}",
                bench.spill_records()
            );
        });
    });
}

#[test]
fn repro_s5_spill_budget_exhausted_blocks_unrelated_hub() {
    let bench = Bench::new(1, 2, 3);
    let file = make(&bench.pool, "fill-budget");
    let other = make(&bench.pool, "unrelated");
    let scheduler = &bench.pool.inner.scheduler;
    scheduler.set_budgets(8 * MIB, 4 * MIB);
    run_stall(&bench, "S5-spill-budget", true, |run| {
        thread::scope(|scope| {
            scope.spawn(|| {
                run.feed(file, 0, 24, 0, 50, 2);
                // Keep work eligible through hub release so the measured gap
                // cannot be dominated by the tester no longer issuing writes.
                run.feed(file, 48 * bench.row_bytes, 10, 1_250, 125, 1);
            });
            while scheduler.wait_for_spill_budget(&[], Duration::ZERO)
                && run.epoch.elapsed() < 1_900
            {
                thread::sleep(Duration::from_millis(10));
            }
            let full_at = run.epoch.elapsed();
            assert!(
                full_at < 1_900,
                "spill budget did not fill during the stall"
            );
            let records = bench.spill_records();
            println!(
                "S5-spill-budget full_at_ms={full_at} spill_records={records:?} pacing_ready={}",
                scheduler.wait_for_pacing(&[0, 1, 2], Duration::ZERO)
            );
            assert!(records.contains_key(&0));
            run.write("unrelated", other, 0, &vec![0x68; bench.row_bytes]);
            let delay = run
                .calls
                .lock()
                .unwrap()
                .iter()
                .find(|call| call.name == "unrelated")
                .map(|call| call.end_ms - call.start_ms)
                .unwrap();
            assert!(
                delay < 1_200,
                "spill budget delayed unrelated write by {delay}ms"
            );
            assert!(
                bench
                    .pool
                    .with(|state| Ok(state.slab_cache.values().any(|slab| {
                        slab.kind == SlabKind::Large
                            && slab.state == SlabState::Active
                            && slab.members.as_slice() == [1, 2]
                    })))
                    .unwrap(),
                "the write did not create a healthy Large slab"
            );
        });
    });
}
