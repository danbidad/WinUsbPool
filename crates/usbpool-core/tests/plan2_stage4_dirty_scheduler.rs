use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::{
    CacheMode, CompressionCodec, FileTier, PoolEngine, PoolInitOptions, PoolOpenOptions,
};

const STRIPE: usize = 4096;
const FILES: usize = 2048;

struct Fixture {
    _dir: TempDir,
    roots: Vec<PathBuf>,
}

impl Fixture {
    fn new(stage_stripes: usize, ram_stripes: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = vec![dir.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                max_cache_bytes: (stage_stripes * STRIPE) as u64,
                ram_cache_bytes: (ram_stripes * STRIPE) as u64,
                cache_mode: CacheMode::WriteBack,
                compression: CompressionCodec::None,
                payload_mask: false,
                reserve_percent: 0,
                meta_dir: Some(dir.path().join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        Self { _dir: dir, roots }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(30 * 60 * 1000),
                destage_cooldown_ms_override: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap()
    }

    fn on_member(&self, id: u64) -> bool {
        shard_path(&self.roots[0], id).exists()
    }
}

fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !predicate() {
        assert!(Instant::now() < deadline, "timed out waiting for destage");
        thread::sleep(Duration::from_millis(5));
    }
}

fn assert_stripe(pool: &PoolEngine, id: u64, index: usize, value: u8) {
    let mut actual = [0; STRIPE];
    assert_eq!(
        pool.read_at(id, (index * STRIPE) as u64, &mut actual)
            .unwrap(),
        STRIPE
    );
    assert_eq!(actual, [value; STRIPE]);
}

fn measure_drain(pool: &PoolEngine, pattern: &str) -> u64 {
    assert_eq!(pool.stats().pending_dirty_stripes, FILES as u64);
    let (before_visits, before_lock) = pool.dirty_scheduler_metrics();
    let start = Instant::now();
    pool.drain_cache().unwrap();
    let drain = start.elapsed();
    let (after_visits, after_lock) = pool.dirty_scheduler_metrics();
    let visits = after_visits - before_visits;
    let selection_lock = after_lock - before_lock;
    eprintln!(
        "{pattern}: {visits} candidate visits, {selection_lock:?} selection lock, {drain:?} drain"
    );
    assert_eq!(pool.stats().pending_dirty_stripes, 0);
    visits
}

#[test]
fn dispersed_drain_is_linear_and_single_file_flush_stays_in_its_range() {
    let dispersed = Fixture::new(0, FILES * 4);
    let pool = dispersed.open();
    let mut ids = Vec::with_capacity(FILES);
    for index in 0..FILES {
        let id = pool
            .create_file(&format!("file-{index}.bin"), 0)
            .unwrap()
            .id;
        pool.write_at(id, 0, &[0x29; STRIPE]).unwrap();
        ids.push(id);
    }
    let target = ids[FILES - 1];
    let (before_visits, before_lock) = pool.dirty_scheduler_metrics();
    let start = Instant::now();
    pool.flush_file(target).unwrap();
    let flush = start.elapsed();
    let (after_visits, after_lock) = pool.dirty_scheduler_metrics();
    let flush_visits = after_visits - before_visits;
    let flush_lock = after_lock - before_lock;
    eprintln!("single file: {flush_visits} candidate visits, {flush_lock:?} selection lock, {flush:?} flush");
    assert!((1..=32).contains(&flush_visits));
    assert_eq!(pool.stats().pending_dirty_stripes, FILES as u64 - 1);
    assert!(dispersed.on_member(target));
    assert!(!dispersed.on_member(ids[0]));
    pool.write_at(target, 0, &[0x93; STRIPE]).unwrap();

    let dispersed_visits = measure_drain(&pool, "dispersed");
    assert!((FILES as u64..=(FILES * 4) as u64).contains(&dispersed_visits));
    assert_stripe(&pool, ids[0], 0, 0x29);
    assert_stripe(&pool, target, 0, 0x93);
    pool.shutdown_with_mode(false).unwrap();

    let continuous = Fixture::new(0, FILES * 4);
    let pool = continuous.open();
    let id = pool.create_file("continuous.bin", 0).unwrap().id;
    pool.write_at(id, 0, &vec![0x61; FILES * STRIPE]).unwrap();
    let continuous_visits = measure_drain(&pool, "continuous");
    assert!(continuous_visits > 0 && continuous_visits < dispersed_visits);
    assert_stripe(&pool, id, FILES - 1, 0x61);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn older_file_is_destaged_first_when_new_files_keep_arriving() {
    let fixture = Fixture::new(0, 16);
    let pool = fixture.open();
    // The older stripe has the highest file ID, so ID order would choose a newer one.
    let newer: Vec<_> = (0..10)
        .map(|index| pool.create_file(&format!("new-{index}.bin"), 0).unwrap().id)
        .collect();
    let older = pool.create_file("older.bin", 0).unwrap().id;
    pool.write_at(older, 0, &[0x36; STRIPE]).unwrap();
    thread::sleep(Duration::from_millis(5));
    for &id in &newer {
        pool.write_at(id, 0, &[0x71; STRIPE]).unwrap();
    }
    wait_until(|| pool.stats().pending_dirty_stripes == newer.len() as u64);
    assert!(fixture.on_member(older));
    assert!(newer.iter().all(|&id| !fixture.on_member(id)));
    assert_stripe(&pool, older, 0, 0x36);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn ram_pressure_favors_a_bypass_stream_over_older_normal_ram() {
    let fixture = Fixture::new(0, 8);
    let pool = fixture.open();
    let older = pool.create_file("normal.bin", 0).unwrap().id;
    pool.write_at(older, 0, &[0x83; STRIPE]).unwrap();
    let stream = pool.create_file("stream.bin", 0).unwrap().id;
    pool.set_file_size(stream, (3 * STRIPE) as u64).unwrap();
    pool.write_at(stream, 0, &[0x52; 3 * STRIPE]).unwrap();

    wait_until(|| pool.stats().pending_dirty_stripes == 1);
    assert!(!fixture.on_member(older));
    assert_stripe(&pool, stream, 2, 0x52);
    pool.drain_cache().unwrap();
    assert!(fixture.on_member(older));
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn hot_transitions_and_recovery_keep_only_live_stripes_eligible() {
    let fixture = Fixture::new(128, 128);
    let pool = fixture.open();
    let removed = pool.create_file("removed.bin", 0).unwrap().id;
    pool.write_at(removed, 0, &[0x14; STRIPE]).unwrap();
    pool.delete_path("removed.bin").unwrap();

    let hot = pool.create_file("shrink.db", 0).unwrap().id;
    pool.write_at(hot, 0, &[0x21; 3 * STRIPE]).unwrap();
    pool.set_file_size(hot, STRIPE as u64).unwrap();
    pool.write_at(hot, 0, &[0x32; STRIPE]).unwrap();

    let promoted = pool.create_file("promote.bin", 0).unwrap().id;
    pool.write_at(promoted, 0, &[0x43; STRIPE]).unwrap();
    pool.rename("promote.bin", "promote.db", false).unwrap();
    assert_eq!(pool.stat_id(promoted).unwrap().tier, FileTier::HotRule);
    assert_eq!(pool.stats().pending_dirty_stripes, 2);
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 2);
    assert!(!fixture.on_member(promoted));
    assert!(!fixture.on_member(hot));

    pool.shutdown_with_mode(false).unwrap();
    let pool = fixture.open();
    pool.rename("promote.db", "normal.bin", false).unwrap();
    assert_eq!(pool.stat_id(promoted).unwrap().tier, FileTier::Normal);
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 1);
    assert_stripe(&pool, promoted, 0, 0x43);
    assert!(fixture.on_member(promoted));
    assert!(!fixture.on_member(hot));

    pool.drain_all().unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 0);
    assert_eq!(pool.stat_id(hot).unwrap().size, STRIPE as u64);
    assert_stripe(&pool, hot, 0, 0x32);
    assert!(fixture.on_member(hot));
    assert!(!fixture.on_member(removed));
    pool.shutdown_with_mode(false).unwrap();
}
