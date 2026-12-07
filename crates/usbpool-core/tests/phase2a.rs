use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use usbpool_core::{
    AutoTierConfig, CompressionCodec, FileTier, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions,
};

const STRIPE: usize = 4096;

struct Fixture {
    _dir: TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(members: usize, cache_stripes: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|index| dir.path().join(format!("member{index}")))
            .collect();
        let meta = dir.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                max_cache_bytes: (cache_stripes * STRIPE) as u64,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                meta_dir: Some(meta.clone()),
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..AutoTierConfig::default()
                },
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            roots,
            meta,
        }
    }

    fn open(&self, destage_cooldown_ms: Option<u64>) -> PoolEngine {
        self.open_with_options(PoolOpenOptions {
            destage_cooldown_ms_override: destage_cooldown_ms,
            ..PoolOpenOptions::default()
        })
    }

    fn open_with_options(&self, options: PoolOpenOptions) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(0),
                ..options
            },
        )
        .unwrap()
    }

    fn stage(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("stage/{:02x}/{id:016x}.stg", id & 0xff))
    }
}

fn until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while !condition() {
        assert!(Instant::now() < deadline, "condition timed out");
        thread::sleep(Duration::from_millis(10));
    }
}

fn bytes(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|index| seed.wrapping_add((index as u8).wrapping_mul(17)))
        .collect()
}

fn read_exact(pool: &PoolEngine, id: u64, offset: usize, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    assert_eq!(
        pool.read_at(id, offset as u64, &mut actual).unwrap(),
        expected.len()
    );
    assert_eq!(actual, expected);
}

fn disk_read_totals(stats: &usbpool_core::PoolStatsSnapshot) -> (u64, u64) {
    stats.disks.iter().fold((0, 0), |(bytes, ops), disk| {
        (bytes + disk.bytes_read, ops + disk.read_ops)
    })
}

#[test]
fn async_destage_retains_clean_stage_for_hits_then_drain_purges_it() {
    let fixture = Fixture::new(1, 8);
    let pool = fixture.open(None);
    let id = pool.create_file("cache.bin", 0).unwrap().id;
    let data = bytes(13, STRIPE);
    pool.write_at(id, 0, &data).unwrap();
    pool.flush_file(id).unwrap();

    until(|| {
        let stats = pool.stats();
        stats.pending_dirty_stripes == 0 && stats.clean_cache_bytes == STRIPE as u64
    });
    assert!(fixture.stage(id).is_file());
    let before = pool.stats();
    read_exact(&pool, id, 0, &data);
    let after = pool.stats();
    assert_eq!(after.clean_cache_hits, before.clean_cache_hits + 1);
    assert_eq!(after.stage_bytes_read - before.stage_bytes_read, STRIPE as u64);
    assert_eq!(disk_read_totals(&after), disk_read_totals(&before));
    assert_eq!(after.clean_cache_bytes, STRIPE as u64);

    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().clean_cache_bytes, 0);
    assert!(!fixture.stage(id).exists());
    pool.shutdown().unwrap();
}

#[test]
fn shutdown_purges_clean_stage_cache() {
    let fixture = Fixture::new(1, 8);
    let pool = fixture.open(None);
    let id = pool.create_file("shutdown.bin", 0).unwrap().id;
    pool.write_at(id, 0, &bytes(7, STRIPE)).unwrap();
    pool.flush_file(id).unwrap();
    until(|| {
        let stats = pool.stats();
        stats.pending_dirty_stripes == 0 && stats.clean_cache_bytes == STRIPE as u64
    });

    pool.shutdown().unwrap();
    assert_eq!(pool.stats().clean_cache_bytes, 0);
    assert!(!fixture.stage(id).exists());
}

#[test]
fn cache_pressure_evicts_the_lru_clean_stripe() {
    let fixture = Fixture::new(1, 4);
    // The overwrite can destage in a second batch. The cooldown also keeps the
    // pressure stripe staged while the test checks the eviction.
    let pool = fixture.open_with_options(PoolOpenOptions {
        destage_cooldown_ms_override: Some(2_000),
        auto_tier_enabled_override: Some(true),
        ..PoolOpenOptions::default()
    });
    let id = pool.create_file("lru.bin", 0).unwrap().id;
    let data = bytes(91, STRIPE * 4);
    pool.write_at(id, 0, &data).unwrap();
    // One random overwrite allows reserve usage while keeping the file Normal.
    pool.write_at(id, 0, &data[..STRIPE]).unwrap();
    assert_eq!(pool.stat_id(id).unwrap().tier, FileTier::Normal);
    pool.flush_file(id).unwrap();
    assert_eq!(pool.stats().stage_bytes_written, (4 * STRIPE) as u64);
    until(|| {
        let stats = pool.stats();
        stats.pending_dirty_stripes == 0 && stats.clean_cache_bytes == (4 * STRIPE) as u64
    });

    let hits = pool.stats().clean_cache_hits;
    read_exact(&pool, id, 0, &data[..STRIPE]); // Touch stripe 0; stripe 1 becomes least recent.
    assert_eq!(pool.stats().clean_cache_hits, hits + 1);

    let pressure_id = pool.create_file("pressure.bin", 0).unwrap().id;
    pool.write_at(pressure_id, 0, &bytes(33, STRIPE)).unwrap();
    pool.flush_file(pressure_id).unwrap();
    assert_eq!(pool.stats().clean_cache_bytes, (3 * STRIPE) as u64);
    assert_eq!(pool.stats().pending_dirty_stripes, 1);

    let hits = pool.stats().clean_cache_hits;
    read_exact(&pool, id, STRIPE, &data[STRIPE..2 * STRIPE]);
    assert_eq!(pool.stats().clean_cache_hits, hits);
    read_exact(&pool, id, 0, &data[..STRIPE]);
    assert_eq!(pool.stats().clean_cache_hits, hits + 1);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn overwrite_shrink_and_delete_invalidate_clean_cache_entries() {
    let fixture = Fixture::new(1, 8);
    let pool = fixture.open(Some(60_000));
    let id = pool.create_file("mutations.bin", 0).unwrap().id;
    let data = bytes(47, STRIPE * 3);
    pool.write_at(id, 0, &data).unwrap();
    until(|| {
        let stats = pool.stats();
        stats.pending_dirty_stripes == 0 && stats.clean_cache_bytes == (3 * STRIPE) as u64
    });

    let replacement = bytes(221, STRIPE);
    pool.write_at(id, 0, &replacement).unwrap();
    assert_eq!(pool.stats().clean_cache_bytes, (2 * STRIPE) as u64);
    read_exact(&pool, id, 0, &replacement);

    pool.set_file_size(id, (2 * STRIPE) as u64).unwrap();
    assert_eq!(pool.stats().clean_cache_bytes, STRIPE as u64);
    pool.delete_path("mutations.bin").unwrap();
    assert_eq!(pool.stats().clean_cache_bytes, 0);
    pool.shutdown_with_mode(false).unwrap();
}

fn disk_backed_pool(fixture: &Fixture) -> (u64, Vec<u8>) {
    let pool = fixture.open(None);
    let id = pool.create_file("recover.bin", 0).unwrap().id;
    let data = bytes(159, STRIPE);
    pool.write_at(id, 0, &data).unwrap();
    pool.drain_cache().unwrap();
    pool.shutdown().unwrap();
    (id, data)
}

#[test]
fn temporary_member_path_loss_recovers_without_faulting_the_pool() {
    let fixture = Fixture::new(1, 8);
    let (id, data) = disk_backed_pool(&fixture);
    let pool = PoolEngine::open_with_retry_delays(
        &fixture.roots,
        PoolOpenOptions::default(),
        vec![Duration::from_millis(100)],
    )
    .unwrap();

    let data_root = fixture.roots[0].join("data");
    let saved_root = fixture.roots[0].join("data.saved");
    fs::rename(&data_root, &saved_root).unwrap();
    let restore = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        fs::rename(saved_root, data_root).unwrap();
    });

    read_exact(&pool, id, 0, &data);
    restore.join().unwrap();
    assert!(!pool.is_faulted());
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn permanent_member_path_loss_reports_disconnect_and_faults_the_pool() {
    let fixture = Fixture::new(1, 8);
    let (id, _) = disk_backed_pool(&fixture);
    let pool = PoolEngine::open_with_retry_delays(
        &fixture.roots,
        PoolOpenOptions::default(),
        vec![Duration::from_millis(5), Duration::from_millis(5)],
    )
    .unwrap();

    let data_root = fixture.roots[0].join("data");
    let saved_root = fixture.roots[0].join("data.saved");
    fs::rename(&data_root, &saved_root).unwrap();
    let mut actual = vec![0; STRIPE];
    assert!(matches!(
        pool.read_at(id, 0, &mut actual),
        Err(PoolError::MemberDisconnected { member_index: 0, .. })
    ));
    assert!(pool.is_faulted());

    fs::rename(saved_root, data_root).unwrap();
    pool.shutdown_with_mode(false).unwrap();
}
