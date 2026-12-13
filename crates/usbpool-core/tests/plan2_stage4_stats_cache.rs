use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, PoolStatsSnapshot,
    RaidMode,
};

const STRIPE: usize = 4096;

struct Fixture {
    temp: tempfile::TempDir,
    roots: Vec<PathBuf>,
    mode: CacheMode,
}

impl Fixture {
    fn new(mode: CacheMode, raid: RaidMode) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..2)
            .map(|i| temp.path().join(format!("member{i}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                stripe_size: STRIPE,
                raid_mode: raid,
                cache_mode: mode,
                compression: CompressionCodec::None,
                pack_replication: 2,
                allow_shared_device_for_test: true,
                max_cache_bytes: if mode == CacheMode::WriteThrough {
                    0
                } else {
                    (STRIPE * 32) as u64
                },
                ram_cache_bytes: (STRIPE * 32) as u64,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { temp, roots, mode }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                auto_tier_enabled_override: Some(self.mode == CacheMode::WriteBack),
                destage_grace_ms: Some(60_000),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn metadata(&self) -> Connection {
        Connection::open_with_flags(
            self.temp.path().join("meta").join("meta.db"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    }

    fn allocated(&self) -> u64 {
        self.roots
            .iter()
            .map(|root| member_bytes(&root.join("data")) + member_bytes(&root.join("packs")))
            .sum()
    }
}

fn member_bytes(path: &Path) -> u64 {
    if path.is_dir() {
        fs::read_dir(path)
            .unwrap()
            .map(|entry| member_bytes(&entry.unwrap().path()))
            .sum()
    } else if path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            [".shd", ".shd.compact", ".par", ".par.compact", ".pak"]
                .iter()
                .any(|suffix| name.ends_with(suffix))
        })
    {
        fs::metadata(path).unwrap().len()
    } else {
        0
    }
}

fn write(pool: &PoolEngine, id: u64, offset: usize, data: &[u8]) {
    assert_eq!(pool.write_at(id, offset as u64, data).unwrap(), data.len());
}

fn assert_complete(stats: &PoolStatsSnapshot) {
    assert!(!stats.stats_incomplete, "{:?}", stats.last_stats_error);
    assert_eq!(stats.last_stats_error, None);
    assert!(stats.last_complete_stats_unix_ms.is_some());
}

fn assert_usage(pool: &PoolEngine, fixture: &Fixture, expected: (u64, u64, u64)) {
    let db = fixture.metadata();
    let sum = |sql| db.query_row(sql, [], |row| row.get::<_, u64>(0)).unwrap();
    let extents = sum("SELECT count(*) FROM stripe_map");
    let payload = sum("SELECT coalesce(sum(stored_len), 0) FROM stripe_map");
    let zeros = sum("SELECT coalesce(sum(stripe_count), 0) FROM zero_ranges");
    let pack_logical = sum("SELECT coalesce(sum(live_bytes), 0) FROM small_packs");
    let pack_payload =
        sum("SELECT coalesce(sum(stored_len), 0) FROM small_packs WHERE live_bytes > 0");
    let pack_physical = sum(
        "SELECT coalesce(sum((stored_len + 36) * (1 + (replica_disk_idx IS NOT NULL))), 0)
                             FROM small_packs WHERE live_bytes > 0",
    );
    let live_parity = sum("SELECT coalesce(sum(parity_len + 32), 0) FROM parity_groups");
    let stats = pool.stats();
    assert_complete(&stats);
    assert_eq!(
        (
            stats.logical_usb_bytes,
            stats.zero_stripes_skipped,
            pack_logical
        ),
        expected
    );
    assert_eq!(
        stats.logical_usb_bytes,
        (extents + zeros) * STRIPE as u64 + pack_logical
    );
    assert_eq!(stats.payload_usb_bytes, payload + pack_payload);
    assert_eq!(stats.parity_usb_bytes, live_parity);
    assert_eq!(stats.pack_overhead_usb_bytes, pack_physical - pack_payload);
    assert_eq!(stats.physical_usb_bytes, stats.active_protected_usb_bytes);
    assert_eq!(
        stats.active_protected_usb_bytes,
        stats.payload_usb_bytes
            + stats.parity_usb_bytes
            + stats.stripe_header_usb_bytes
            + stats.pack_overhead_usb_bytes
    );
    assert_eq!(
        stats.allocated_usb_bytes,
        stats.active_protected_usb_bytes + stats.pending_reclaim_usb_bytes
    );
    assert_eq!(stats.allocated_usb_bytes, fixture.allocated());
    assert_eq!(sum("PRAGMA user_version"), 1);

    let next = pool.stats();
    assert_eq!(next.stats_recomputes, stats.stats_recomputes);
    assert_eq!(next.stats_cache_hits, stats.stats_cache_hits + 1);
    assert_eq!(
        next.last_complete_stats_unix_ms,
        stats.last_complete_stats_unix_ms
    );
}

#[test]
fn stats_match_raid5_metadata_and_disk_through_mutations_and_reopen() {
    let fixture = Fixture::new(CacheMode::WriteThrough, RaidMode::Raid5);
    let pool = fixture.open();
    let stripe = STRIPE as u64;
    let id = pool.create_file("data.bin", 0).unwrap().id;
    assert_usage(&pool, &fixture, (0, 0, 0));

    write(&pool, id, 0, &[7; STRIPE]);
    pool.flush_file(id).unwrap();
    assert_usage(&pool, &fixture, (stripe, 0, 0));
    assert!(pool.stats().parity_usb_bytes > 0);
    assert!(pool.stats().stripe_header_usb_bytes > 44);
    write(&pool, id, 0, &[8; STRIPE]);
    pool.flush_file(id).unwrap();
    assert_usage(&pool, &fixture, (stripe, 0, 0));

    pool.set_file_size(id, 3 * stripe).unwrap();
    assert_usage(&pool, &fixture, (3 * stripe, 2, 0));
    write(&pool, id, STRIPE, &[9; STRIPE]);
    pool.flush_file(id).unwrap();
    assert_usage(&pool, &fixture, (3 * stripe, 1, 0));
    pool.set_file_size(id, stripe).unwrap();
    assert_usage(&pool, &fixture, (stripe, 0, 0));

    let tail = pool.create_file("tail.txt", 0).unwrap().id;
    write(&pool, tail, 0, &[6; 47]);
    pool.flush_file(tail).unwrap();
    assert_usage(&pool, &fixture, (stripe + 47, 0, 47));
    assert!(pool.stats().pack_overhead_usb_bytes > 36);

    pool.shutdown().unwrap();
    let pool = fixture.open();
    assert_usage(&pool, &fixture, (stripe + 47, 0, 47));
    pool.delete_path("data.bin").unwrap();
    pool.drain_all().unwrap();
    assert_usage(&pool, &fixture, (47, 0, 47));
    pool.delete_path("tail.txt").unwrap();
    pool.drain_all().unwrap();
    assert_usage(&pool, &fixture, (0, 0, 0));
    pool.shutdown().unwrap();
}

#[test]
fn cache_preserves_live_dirty_hot_and_replacement_tail_bytes() {
    let fixture = Fixture::new(CacheMode::WriteBack, RaidMode::Raid0);
    let pool = fixture.open();
    let id = pool.create_file("pending.bin", 0).unwrap().id;
    write(&pool, id, 0, &[5; STRIPE + 37]);
    pool.flush_file(id).unwrap();
    assert_eq!(pool.stats().pending_tail_bytes, 37);
    write(&pool, id, STRIPE + 37, &[6; 19]);
    let pending = pool.stats();
    assert_complete(&pending);
    assert_eq!(pending.pending_tail_bytes, 56);
    assert_eq!(pending.pending_drain_bytes, STRIPE as u64 + 56);
    assert_eq!(pending.ram_tail_bytes, 56);

    let hot = pool.create_file("hot.sqlite", 0).unwrap().id;
    write(&pool, hot, 0, &[7; STRIPE + 21]);
    let first = pool.stats();
    assert_complete(&first);
    assert_eq!(first.hot_files_count, 1);
    assert_eq!(first.hot_tier_bytes, STRIPE as u64 + 21);
    assert_eq!(first.pending_tail_bytes, 56);
    for hit in 1..=32 {
        let next = pool.stats();
        assert_eq!(next.stats_recomputes, first.stats_recomputes);
        assert_eq!(next.stats_cache_hits, first.stats_cache_hits + hit);
        assert_eq!(next.pending_tail_bytes, first.pending_tail_bytes);
        assert_eq!(next.hot_tier_bytes, first.hot_tier_bytes);
    }
    pool.set_file_size(hot, 13).unwrap();
    assert_eq!(pool.stats().hot_tier_bytes, 13);
    pool.shutdown().unwrap();
}

#[test]
fn physical_usage_failure_preserves_last_success_and_retries() {
    let fixture = Fixture::new(CacheMode::WriteThrough, RaidMode::Raid5);
    let pool = fixture.open();
    let data_dir = fixture.roots[0].join("data");
    let unavailable = data_dir.with_file_name("data-unavailable");
    fs::rename(&data_dir, &unavailable).unwrap();
    let failed = pool.stats();
    assert!(failed.stats_incomplete);
    assert!(failed.last_stats_error.is_some());
    assert_eq!(failed.last_complete_stats_unix_ms, None);
    fs::rename(&unavailable, &data_dir).unwrap();
    assert_complete(&pool.stats());

    let id = pool.create_file("data.bin", 0).unwrap().id;
    write(&pool, id, 0, &[5; STRIPE]);
    pool.flush_file(id).unwrap();
    let complete = pool.stats();
    assert_complete(&complete);
    assert!(complete.allocated_usb_bytes > 0);

    fs::rename(&data_dir, &unavailable).unwrap();
    pool.create_file("empty.bin", 0).unwrap();
    for attempt in 1..=2 {
        let failed = pool.stats();
        assert!(failed.stats_incomplete);
        assert!(failed.last_stats_error.is_some());
        assert_eq!(failed.stats_recomputes, complete.stats_recomputes + attempt);
        assert_eq!(failed.stats_cache_hits, complete.stats_cache_hits);
        assert_eq!(
            failed.last_complete_stats_unix_ms,
            complete.last_complete_stats_unix_ms
        );
        assert_eq!(failed.allocated_usb_bytes, complete.allocated_usb_bytes);
    }
    fs::rename(&unavailable, &data_dir).unwrap();
    let recovered = pool.stats();
    assert_complete(&recovered);
    assert_eq!(recovered.stats_recomputes, complete.stats_recomputes + 3);
    assert_eq!(recovered.allocated_usb_bytes, complete.allocated_usb_bytes);
    pool.shutdown().unwrap();
}

fn p99(mut samples: Vec<Duration>) -> Duration {
    samples.sort_unstable();
    samples
        .get((samples.len() * 99).div_ceil(100).saturating_sub(1))
        .copied()
        .unwrap_or_default()
}

#[test]
fn measures_writes_under_stats_polling() {
    const FILES: usize = 128;
    const WRITES: usize = 48;
    for hz in [0, 1, 10] {
        let fixture = Fixture::new(CacheMode::WriteThrough, RaidMode::Raid0);
        let pool = fixture.open();
        let existing = [3; STRIPE * 8];
        for index in 0..FILES {
            let id = pool
                .create_file(&format!("seed-{index}.bin"), 0)
                .unwrap()
                .id;
            write(&pool, id, 0, &existing);
        }
        let writer = pool.create_file("writer.bin", 0).unwrap().id;
        let baseline = pool.stats();
        assert_complete(&baseline);
        let (elapsed, writes, (polls, poll_hits)) = std::thread::scope(|scope| {
            let (stop, stopped) = mpsc::channel();
            let poller = (hz != 0).then(|| {
                let pool = &pool;
                let mut last_hits = baseline.stats_cache_hits;
                scope.spawn(move || {
                    let interval = Duration::from_millis(1000 / hz);
                    let mut next = Instant::now() + interval;
                    let mut samples = Vec::new();
                    while let Err(mpsc::RecvTimeoutError::Timeout) =
                        stopped.recv_timeout(next.saturating_duration_since(Instant::now()))
                    {
                        let start = Instant::now();
                        let stats = pool.stats();
                        samples.push(start.elapsed());
                        assert_complete(&stats);
                        last_hits = stats.stats_cache_hits;
                        next += interval;
                    }
                    (samples, last_hits - baseline.stats_cache_hits)
                })
            });
            let start = Instant::now();
            let mut writes = Vec::with_capacity(WRITES);
            for stripe in 0..WRITES {
                let write_start = Instant::now();
                write(&pool, writer, stripe * STRIPE, &[4; STRIPE]);
                writes.push(write_start.elapsed());
                std::thread::sleep(Duration::from_millis(30));
            }
            let elapsed = start.elapsed();
            // Leave enough time for repeated observations of a stable revision.
            std::thread::sleep(Duration::from_millis(2200));
            stop.send(()).ok();
            (
                elapsed,
                writes,
                poller.map_or_else(Default::default, |thread| thread.join().unwrap()),
            )
        });
        let end = pool.stats();
        assert_complete(&end);
        assert_eq!(
            end.logical_usb_bytes,
            ((FILES * 8 + WRITES) * STRIPE) as u64
        );
        assert!(hz == 0 || poll_hits > 0);
        let poll_count = polls.len();
        eprintln!(
            "{hz} Hz | {FILES} seed files, {} seed extents | {WRITES} writes in {:.1?} ({:.1} KiB/s) | write p99 {:.1?} | stats call p99 {:.1?} | {poll_hits}/{} poll hits",
            FILES * 8, elapsed, (WRITES * STRIPE) as f64 / 1024.0 / elapsed.as_secs_f64(),
            p99(writes), p99(polls), poll_count,
        );
        pool.shutdown().unwrap();
    }
}
