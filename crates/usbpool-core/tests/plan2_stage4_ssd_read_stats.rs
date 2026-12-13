use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use usbpool_core::stats::PoolStatsSnapshot;
use usbpool_core::{
    AutoTierConfig, CacheMode, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions,
};

const STRIPE: usize = 256 * 1024;
const SLICE: usize = 4 * 1024;
const TAIL: usize = 64 * 1024;
const READS: usize = 16;

thread_local! {
    static LARGE_ALLOCATIONS: Cell<Option<usize>> = const { Cell::new(None) };
}

struct CountingAllocator;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

// Only count stripe-sized or larger allocations made on the reading thread.
fn count_allocation(size: usize) {
    if size >= STRIPE {
        let _ = LARGE_ALLOCATIONS.try_with(|count| count.set(count.get().map(|n| n + 1)));
    }
}

// SAFETY: The allocator delegates to System with the original arguments.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_allocation(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    roots: [PathBuf; 2],
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member0"), dir.path().join("member1")];
        let meta = dir.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                cache_mode: CacheMode::WriteBack,
                stripe_size: STRIPE,
                payload_mask: true,
                reserve_percent: 0,
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            roots,
            meta,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                max_cache_bytes_override: Some((128 * STRIPE) as u64),
                // Keep the fixture below the background RAM destage watermark.
                ram_cache_bytes_override: Some((64 * STRIPE) as u64),
                destage_grace_ms: Some(60_000),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn stage(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("stage/{:02x}/{id:016x}.stg", id & 0xff))
    }
}

fn put(pool: &PoolEngine, data: &[u8]) -> u64 {
    let id = pool.create_file("data", 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    pool.flush_file(id).unwrap();
    id
}

fn assert_ssd_delta(before: &PoolStatsSnapshot, after: &PoolStatsSnapshot, expected: [usize; 4]) {
    assert_eq!(after.ssd_read_bytes, after.ssd_read_requested_bytes);
    assert_eq!(
        [
            after.ssd_read_requested_bytes - before.ssd_read_requested_bytes,
            after.ssd_file_read_bytes - before.ssd_file_read_bytes,
            after.ssd_verified_bytes - before.ssd_verified_bytes,
            after.ssd_cache_hit_bytes - before.ssd_cache_hit_bytes,
        ],
        expected.map(|bytes| bytes as u64),
        "[requested bytes, file bytes, verified bytes, memory hit bytes]",
    );
}

fn assert_slice(pool: &PoolEngine, id: u64, offset: usize, value: u8) {
    let mut sample = [0; SLICE];
    assert_eq!(pool.read_at(id, offset as u64, &mut sample).unwrap(), SLICE);
    assert_eq!(sample, [value; SLICE]);
}

fn measure_reads(pool: &PoolEngine, id: u64, name: &str, offsets: [usize; READS]) -> usize {
    let before = pool.stats();
    let mut sample = [0; SLICE];
    LARGE_ALLOCATIONS.with(|count| count.set(Some(0)));
    let start = Instant::now();
    for offset in offsets {
        let len = pool.read_at(id, offset as u64, &mut sample).unwrap();
        assert_eq!(len, SLICE);
        assert_eq!(sample[0], (offset / SLICE) as u8);
        std::hint::black_box(&sample);
    }
    let elapsed = start.elapsed();
    let allocations = LARGE_ALLOCATIONS.with(|count| count.replace(None).unwrap());
    let after = pool.stats();
    println!(
        "{name}: {READS} x {SLICE} B, file_read_bytes={}, mean={:.1} us/read, allocations_256kib_or_more={allocations}",
        after.ssd_file_read_bytes - before.ssd_file_read_bytes,
        elapsed.as_secs_f64() * 1_000_000.0 / READS as f64,
    );
    allocations
}

#[test]
fn staged_small_reads_distinguish_amplification_hits_and_new_generations() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let mut data = vec![0; STRIPE * (READS + 1)];
    for (index, slice) in data.chunks_exact_mut(SLICE).enumerate() {
        slice.fill(index as u8);
    }
    let id = put(&pool, &data);
    assert_eq!(pool.stats().pending_stage_bytes, data.len() as u64);

    let before = pool.stats();
    assert_slice(&pool, id, 2 * SLICE, 2);
    let cold = pool.stats();
    assert_ssd_delta(&before, &cold, [SLICE, STRIPE, STRIPE, 0]);

    let repeated = std::array::from_fn(|i| ((i * 7 + 2) % 8) * SLICE);
    let warm_allocations = measure_reads(&pool, id, "warm repeated stripe", repeated);
    let warm = pool.stats();
    assert_ssd_delta(&cold, &warm, [READS * SLICE, 0, 0, READS * SLICE]);
    assert_eq!(warm_allocations, 0);

    // A deterministic permutation selects a different cold stripe per request.
    let random = std::array::from_fn(|i| {
        let idx = 1 + (i * 13 + 5) % READS;
        idx * STRIPE + ((i * 7 + 2) % 8) * SLICE
    });
    measure_reads(&pool, id, "cold random stripes", random);
    let after_random = pool.stats();
    assert_ssd_delta(
        &warm,
        &after_random,
        [READS * SLICE, READS * STRIPE, READS * STRIPE, 0],
    );

    let replacement = vec![0xdc; STRIPE];
    assert_eq!(pool.write_at(id, 0, &replacement).unwrap(), STRIPE);
    let before_pending = pool.stats();
    assert_slice(&pool, id, 2 * SLICE, 0xdc);
    assert_ssd_delta(&before_pending, &pool.stats(), [SLICE, 0, 0, 0]);
    pool.flush_file(id).unwrap();
    let before_new_gen = pool.stats();
    assert_slice(&pool, id, 2 * SLICE, 0xdc);
    assert_ssd_delta(&before_new_gen, &pool.stats(), [SLICE, STRIPE, STRIPE, 0]);
    assert_slice(&pool, id, 0, 0xdc);
    assert_ssd_delta(
        &before_new_gen,
        &pool.stats(),
        [2 * SLICE, STRIPE, STRIPE, SLICE],
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn corrupt_stage_is_detected_on_first_read_and_never_cached() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = put(&pool, &vec![0x37; STRIPE]);
    pool.shutdown_with_mode(false).unwrap();
    let path = fixture.stage(id);
    let original = fs::read(&path).unwrap();
    let mut damaged = original.clone();
    damaged[STRIPE - 1] ^= 1;
    fs::write(&path, damaged).unwrap();

    let pool = fixture.open();
    let before = pool.stats();
    let mut sample = [0xa5; SLICE];
    for reads in 1..=2 {
        assert!(matches!(
            pool.read_at(id, 0, &mut sample),
            Err(PoolError::InvalidPoolState(message)) if message.contains("corrupted SSD stage stripe")
        ));
        assert_eq!(sample, [0xa5; SLICE]);
        assert_ssd_delta(
            &before,
            &pool.stats(),
            [reads * SLICE, reads * STRIPE, reads * STRIPE, 0],
        );
    }
    fs::write(path, original).unwrap();
    let before_repair_read = pool.stats();
    assert_slice(&pool, id, SLICE, 0x37);
    assert_ssd_delta(
        &before_repair_read,
        &pool.stats(),
        [SLICE, STRIPE, STRIPE, 0],
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn shrink_and_delete_retire_cached_stage_stripes() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = put(&pool, &vec![0x22; 2 * STRIPE]);
    assert_slice(&pool, id, 0, 0x22);
    assert_slice(&pool, id, STRIPE, 0x22);

    pool.set_file_size(id, STRIPE as u64).unwrap();
    assert_eq!(
        fs::metadata(fixture.stage(id)).unwrap().len(),
        STRIPE as u64
    );
    pool.set_file_size(id, (2 * STRIPE) as u64).unwrap();
    let before = pool.stats();
    assert_slice(&pool, id, STRIPE, 0);
    assert_ssd_delta(&before, &pool.stats(), [0; 4]);
    assert_slice(&pool, id, 0, 0x22);
    assert_ssd_delta(&before, &pool.stats(), [SLICE, 0, 0, SLICE]);

    pool.delete_path("data").unwrap();
    let mut sample = [0xa5; SLICE];
    assert!(pool.read_at(id, 0, &mut sample).is_err());
    assert_eq!(sample, [0xa5; SLICE]);
    let recreated = put(&pool, &vec![0x77; STRIPE]);
    let before = pool.stats();
    assert_slice(&pool, recreated, 0, 0x77);
    assert_ssd_delta(&before, &pool.stats(), [SLICE, STRIPE, STRIPE, 0]);
    pool.shutdown_with_mode(false).unwrap();
    assert!(!fixture.stage(id).exists());
}

#[test]
fn tail_distinguishes_disk_verification_from_memory_hits() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = put(&pool, &vec![0x5a; TAIL]);
    assert_ssd_delta(&PoolStatsSnapshot::default(), &pool.stats(), [0; 4]);
    assert_slice(&pool, id, 0, 0x5a);
    assert_ssd_delta(
        &PoolStatsSnapshot::default(),
        &pool.stats(),
        [SLICE, 0, 0, SLICE],
    );
    pool.shutdown_with_mode(false).unwrap();

    for _ in 0..2 {
        let pool = fixture.open();
        let before = pool.stats();
        assert_slice(&pool, id, SLICE, 0x5a);
        let cold = pool.stats();
        assert_ssd_delta(&before, &cold, [SLICE, TAIL, TAIL, 0]);
        assert_slice(&pool, id, 2 * SLICE, 0x5a);
        assert_ssd_delta(&cold, &pool.stats(), [SLICE, 0, 0, SLICE]);
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn legacy_local_reads_count_file_bytes_without_verification() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = put(&pool, &vec![0x41; STRIPE + TAIL]);
    pool.shutdown_with_mode(false).unwrap();
    let db = rusqlite::Connection::open(fixture.meta.join("meta.db")).unwrap();
    db.execute(
        "UPDATE dirty_stripes SET crc32 = NULL WHERE file_id = ?1",
        [id],
    )
    .unwrap();
    db.execute(
        "UPDATE local_tails SET crc32 = NULL WHERE file_id = ?1",
        [id],
    )
    .unwrap();
    drop(db);

    let pool = fixture.open();
    let before = pool.stats();
    assert_slice(&pool, id, SLICE, 0x41);
    assert_ssd_delta(&before, &pool.stats(), [SLICE, SLICE, 0, 0]);
    let before_tail = pool.stats();
    assert_slice(&pool, id, STRIPE, 0x41);
    assert_ssd_delta(&before_tail, &pool.stats(), [SLICE, TAIL, 0, 0]);
    pool.shutdown_with_mode(false).unwrap();
}
