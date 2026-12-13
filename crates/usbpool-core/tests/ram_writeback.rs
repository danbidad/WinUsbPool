use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension};
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::pack::pack_path;
use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, FileTier, PoolEngine, PoolInitOptions,
    PoolOpenOptions, DEFAULT_RAM_CACHE_BYTES,
};

const STRIPE: usize = 4096;
const PREALLOCATED_CHUNKS: usize = 4;

#[derive(Clone, Copy, Debug)]
struct PackEntry {
    pack_id: u64,
    disk_idx: usize,
    offset_in_pack: u64,
    len: u64,
    file_offset: u64,
    write_gen: u64,
}

struct Fixture {
    _dir: TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(stage_cap: u64, ram_cap: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = vec![dir.path().join("usb0")];
        let meta = dir.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                max_cache_bytes: stage_cap,
                ram_cache_bytes: ram_cap,
                compression: CompressionCodec::None,
                payload_mask: false,
                reserve_percent: 0,
                meta_dir: Some(meta.clone()),
                auto_tier: AutoTierConfig::default(),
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

    fn open(&self, ram_override: Option<u64>, grace_ms: u64) -> PoolEngine {
        self.open_with_cooldown(ram_override, grace_ms, None)
    }

    fn open_with_cooldown(
        &self,
        ram_override: Option<u64>,
        grace_ms: u64,
        cooldown_ms: Option<u64>,
    ) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                ram_cache_bytes_override: ram_override,
                destage_grace_ms: Some(grace_ms),
                destage_cooldown_ms_override: cooldown_ms,
                ..PoolOpenOptions::default()
            },
        )
        .unwrap()
    }

    fn stage(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("stage/{:02x}/{id:016x}.stg", id & 0xff))
    }

    fn tail(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("tails/{:02x}/{id:016x}.tail", id & 0xff))
    }

    fn db(&self) -> Connection {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }

    fn dirty_rows(&self) -> u64 {
        self.db()
            .query_row("SELECT count(*) FROM dirty_stripes", [], |row| row.get(0))
            .unwrap()
    }

    fn committed_metadata_opt(&self, id: u64) -> Option<(u64, u32, i64, i64, i64)> {
        self.db()
            .query_row(
                "SELECT size, attributes, created_ns, modified_ns, accessed_ns FROM nodes WHERE id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .optional()
            .unwrap()
    }

    fn committed_metadata(&self, id: u64) -> (u64, u32, i64, i64, i64) {
        self.committed_metadata_opt(id).unwrap()
    }

    fn pack_entry(&self, id: u64) -> Option<PackEntry> {
        self.db()
            .query_row(
                "SELECT e.pack_id, p.disk_idx, e.offset_in_pack, e.len, e.file_offset, e.write_gen
                 FROM small_pack_entries e JOIN small_packs p USING (pack_id)
                 WHERE e.file_id = ?1",
                [id],
                |row| {
                    Ok(PackEntry {
                        pack_id: row.get(0)?,
                        disk_idx: row.get::<_, u64>(1)? as usize,
                        offset_in_pack: row.get(2)?,
                        len: row.get(3)?,
                        file_offset: row.get(4)?,
                        write_gen: row.get(5)?,
                    })
                },
            )
            .optional()
            .unwrap()
    }
}

fn bytes(seed: u32, len: usize) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect()
}

fn assert_read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut actual = vec![0xa5; expected.len() + 7];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(&actual[..expected.len()], expected);
    assert!(actual[expected.len()..].iter().all(|&byte| byte == 0xa5));
}

fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "RAM write-back condition timed out"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn open_with_cache_mode(fixture: &Fixture, mode: CacheMode) -> PoolEngine {
    PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            cache_mode_override: Some(mode),
            destage_grace_ms: Some(60_000),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap()
}

fn preallocate_file(pool: &PoolEngine, name: &str) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    pool.set_file_size(id, (PREALLOCATED_CHUNKS * STRIPE) as u64)
        .unwrap();
    id
}

fn write_chunk(pool: &PoolEngine, id: u64, index: usize, seed: u32) {
    let data = bytes(seed.wrapping_add(index as u32), STRIPE);
    assert_eq!(
        pool.write_at(id, (index * STRIPE) as u64, &data).unwrap(),
        STRIPE
    );
}

fn fill_chunks(pool: &PoolEngine, id: u64, order: &[usize], seed: u32) {
    for &index in order {
        write_chunk(pool, id, index, seed);
    }
}

fn assert_destages_under_continuous_writes(ram_stripes: u64, grace_ms: u64) {
    let fixture = Fixture::new(64 * STRIPE as u64, ram_stripes * STRIPE as u64);
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            destage_grace_ms: Some(grace_ms),
            auto_tier_enabled_override: Some(false),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    let older = pool.create_file("older.bin", 0).unwrap().id;
    let active = pool.create_file("active.bin", 0).unwrap().id;
    let expected = bytes(0x513e, STRIPE);
    let mut pulse = bytes(0xabcd, STRIPE);
    pool.write_at(older, 0, &expected).unwrap();

    // Reuse one stripe to keep pressure constant and avoid filling either cache.
    // The older stripe must reach USB before this copy stream stops.
    let shard = shard_path(&fixture.roots[0], older);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        pulse[0] = pulse[0].wrapping_add(1);
        pool.write_at(active, 0, &pulse).unwrap();
        if fs::metadata(&shard).is_ok_and(|meta| meta.len() >= STRIPE as u64) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "ongoing writes starved destaging"
        );
        thread::sleep(Duration::from_millis(1));
    }
    assert_read(&pool, older, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn continuous_writes_do_not_starve_destaging_at_half_ram_capacity() {
    assert_destages_under_continuous_writes(4, 60_000);
}

#[test]
fn continuous_writes_do_not_starve_an_older_stripe_after_its_grace() {
    assert_destages_under_continuous_writes(64, 0);
}

fn assert_small_copy_persists(drain: bool) {
    let fixture = Fixture::new(64 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = fixture.open(None, 60_000);
    let expected = bytes(0x5a01, 137);
    let id = pool.create_file("copied.bin", 0).unwrap().id;
    pool.note_file_opened(id);
    wait_until(|| fixture.committed_metadata_opt(id).is_some());
    let before = fixture.committed_metadata(id);

    pool.set_file_size(id, expected.len() as u64).unwrap();
    assert!(!fixture.tail(id).exists(), "extending EOF flushed a tail");
    assert_eq!(fixture.committed_metadata(id), before);
    assert_eq!(pool.write_at(id, 0, &expected).unwrap(), expected.len());
    pool.set_file_times_and_attrs(id, Some(0x21), Some(101), Some(202), Some(303))
        .unwrap();
    let assert_live_metadata = |pool: &PoolEngine| {
        let entry = pool.stat_id(id).unwrap();
        assert_eq!(entry.size, expected.len() as u64);
        assert_eq!(entry.attributes, 0x21);
        assert_eq!(
            (entry.created_ns, entry.modified_ns, entry.accessed_ns),
            (101, 202, 303)
        );
    };
    assert_live_metadata(&pool);
    assert_read(&pool, id, &expected);
    assert!(!fixture.tail(id).exists());
    assert!(!fixture.stage(id).exists());
    assert_eq!(pool.stats().ram_tail_bytes, expected.len() as u64);
    assert_eq!(fixture.committed_metadata(id), before);

    if drain {
        pool.drain_cache().unwrap();
        let entry = fixture.pack_entry(id).expect("drain packs the RAM tail");
        assert!(pack_path(&fixture.roots[entry.disk_idx], entry.pack_id).is_file());
        assert!(!fixture.tail(id).exists());
        pool.note_file_closed(id);
        pool.shutdown().unwrap();
    } else {
        pool.shutdown_with_mode(false).unwrap();
        assert_eq!(fs::read(fixture.tail(id)).unwrap(), expected);
    }

    let reopened = fixture.open(None, 60_000);
    assert_live_metadata(&reopened);
    assert_read(&reopened, id, &expected);
    reopened.shutdown_with_mode(false).unwrap();
}

#[test]
fn small_hybrid_copy_stays_in_ram_and_persists_through_drain() {
    assert_small_copy_persists(true);
}

#[test]
fn small_hybrid_copy_stays_in_ram_and_persists_through_fast_shutdown() {
    assert_small_copy_persists(false);
}

#[test]
fn write_through_growth_then_small_write_and_metadata_update_leaves_no_empty_ssd_tail() {
    // User-requested WriteThrough contract: growing to a partial-stripe EOF, writing a small
    // payload, and updating metadata while the handle remains open must keep tail bytes in RAM,
    // without creating an empty SSD .tail or publishing stale metadata before the idle pack.
    let fixture = Fixture::new(64 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = open_with_cache_mode(&fixture, CacheMode::WriteThrough);
    let id = pool.create_file("write-through-grown.bin", 0).unwrap().id;
    pool.note_file_opened(id);
    let original_row = fixture.committed_metadata(id);
    pool.set_file_size(id, 137).unwrap();
    let patch = bytes(0x5a10, 73);
    assert_eq!(pool.write_at(id, 0, &patch).unwrap(), patch.len());
    pool.set_file_times_and_attrs(id, Some(0x21), Some(101), Some(202), Some(303))
        .unwrap();

    let expected = {
        let mut data = vec![0; 137];
        data[..patch.len()].copy_from_slice(&patch);
        data
    };
    assert!(!fixture.tail(id).exists(), "metadata update created an SSD tail");
    assert_eq!(pool.stats().ram_tail_bytes, expected.len() as u64);
    assert_eq!(fixture.committed_metadata(id), original_row);
    assert_read(&pool, id, &expected);
    assert_eq!(
        pool.stat_id(id).unwrap().attributes,
        0x21,
        "live attributes should reflect the update"
    );

    pool.note_file_closed(id);
    thread::sleep(Duration::from_millis(500));
    assert!(
        fixture.pack_entry(id).is_none(),
        "a sub-threshold tail should remain pending during the short idle window"
    );
    wait_until(|| fixture.pack_entry(id).is_some() && !fixture.tail(id).exists());
    let packed = fixture.pack_entry(id).expect("idle packing publishes the tail on USB");
    assert!(pack_path(&fixture.roots[packed.disk_idx], packed.pack_id).is_file());
    let usb_reads = || pool.stats().disks.iter().map(|disk| disk.read_ops).sum::<u64>();
    let reads_before = usb_reads();
    assert_read(&pool, id, &expected);
    assert_eq!(usb_reads(), reads_before);
    pool.shutdown_with_mode(false).unwrap();

    let reopened = open_with_cache_mode(&fixture, CacheMode::WriteThrough);
    assert!(!fixture.tail(id).exists());
    assert_read(&reopened, id, &expected);
    let entry = reopened.stat_id(id).unwrap();
    assert_eq!(entry.attributes, 0x21);
    assert_eq!(entry.size, expected.len() as u64);
    assert_eq!(
        (entry.created_ns, entry.modified_ns, entry.accessed_ns),
        (101, 202, 303)
    );
    assert_eq!(
        fixture.committed_metadata(id),
        (expected.len() as u64, 0x21, 101, 202, 303),
        "the idle pack should persist the latest metadata"
    );
    reopened.shutdown_with_mode(false).unwrap();
}

#[test]
fn basic_info_commits_immediately_for_empty_and_flushed_files() {
    let fixture = Fixture::new(64 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = fixture.open(None, 60_000);
    let empty = pool.create_file("empty.bin", 0).unwrap().id;
    let flushed = pool.create_file("flushed.bin", 0).unwrap().id;
    pool.note_file_opened(flushed);
    let data = b"already durable";
    pool.write_at(flushed, 0, data).unwrap();
    pool.flush_file(flushed).unwrap();

    for (id, size) in [(empty, 0), (flushed, data.len() as u64)] {
        pool.set_file_times_and_attrs(id, Some(0x21), Some(101), Some(202), Some(303))
            .unwrap();
        wait_until(|| fixture.committed_metadata_opt(id) == Some((size, 0x21, 101, 202, 303)));
        assert_eq!(fixture.committed_metadata(id), (size, 0x21, 101, 202, 303));
    }
    pool.note_file_closed(flushed);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn ram_cache_defaults_and_zero_stage_cap_disable_automatic_tiering() {
    assert_eq!(
        PoolInitOptions::default().ram_cache_bytes,
        DEFAULT_RAM_CACHE_BYTES
    );
    assert_eq!(DEFAULT_RAM_CACHE_BYTES, 512 * 1024 * 1024);

    let fixture = Fixture::new(0, 4 * STRIPE as u64);
    let pool = fixture.open(Some(3 * STRIPE as u64), 60_000);
    assert_eq!(pool.manifest().max_cache_bytes, 0);
    assert!(!pool.manifest().auto_tier.enabled);
    let stats = pool.stats();
    assert_eq!(stats.stage_cache_cap_bytes, 0);
    assert_eq!(stats.ram_cache_cap_bytes, 3 * STRIPE as u64);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn writes_stay_in_ram_until_pressure_then_hybrid_spills_to_stage() {
    let fixture = Fixture::new(4 * STRIPE as u64, 2 * STRIPE as u64);
    let pool = fixture.open_with_cooldown(None, 60_000, Some(60_000));
    // Start a cooldown so background destaging cannot race these spill checks.
    let primer = pool.create_file("primer.bin", 0).unwrap().id;
    pool.write_at(primer, 0, &bytes(0x310f, STRIPE)).unwrap();
    wait_until(|| pool.stats().logical_usb_bytes == STRIPE as u64);
    let id = pool.create_file("pressure.bin", 0).unwrap().id;
    let mut expected = bytes(0x51a7, 2 * STRIPE);
    pool.write_at(id, 0, &expected).unwrap();

    let before_pressure = pool.stats();
    assert_eq!(before_pressure.ram_cache_cap_bytes, 2 * STRIPE as u64);
    assert_eq!(before_pressure.stage_cache_cap_bytes, 4 * STRIPE as u64);
    assert_eq!(before_pressure.ram_dirty_bytes, 2 * STRIPE as u64);
    assert_eq!(before_pressure.ram_dirty_stripes, 2);
    assert_eq!(fixture.dirty_rows(), 0);
    assert!(!fixture.stage(id).exists());

    let third = bytes(0x8d23, STRIPE);
    pool.write_at(id, expected.len() as u64, &third).unwrap();
    expected.extend_from_slice(&third);

    assert!(
        fixture.stage(id).is_file(),
        "RAM pressure spills a stripe to SSD"
    );
    assert!(
        fixture.dirty_rows() > 0,
        "only the spilled stripe is published to SQLite"
    );
    let after_pressure = pool.stats();
    assert!(after_pressure.ram_dirty_bytes <= after_pressure.ram_cache_cap_bytes);
    assert!(after_pressure.pending_dirty_stripes > 0);
    assert_read(&pool, id, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn ram_only_pressure_destages_to_usb_and_keeps_clean_ram_hits() {
    let fixture = Fixture::new(0, 2 * STRIPE as u64);
    let pool = fixture.open(Some(2 * STRIPE as u64), 60_000);
    let id = pool.create_file("ram-only.bin", 0).unwrap().id;
    let expected = bytes(0xcafe, 3 * STRIPE);
    pool.write_at(id, 0, &expected).unwrap();

    wait_until(|| {
        let stats = pool.stats();
        stats.logical_usb_bytes >= STRIPE as u64
            && stats.pending_drain_bytes == 0
            && stats.ram_dirty_bytes <= stats.ram_cache_cap_bytes
    });
    assert!(!fixture.stage(id).exists());
    assert!(shard_path(&fixture.roots[0], id).is_file());
    assert_eq!(fixture.dirty_rows(), 0);

    let before_read = pool.stats();
    for stripe in 0..3 {
        let start = stripe * STRIPE;
        let mut actual = vec![0; STRIPE];
        assert_eq!(pool.read_at(id, start as u64, &mut actual).unwrap(), STRIPE);
        assert_eq!(actual, expected[start..start + STRIPE]);
        if pool.stats().ram_clean_hits > before_read.ram_clean_hits {
            break;
        }
    }
    let after_read = pool.stats();
    assert!(after_read.ram_clean_bytes > 0);
    assert!(after_read.ram_clean_hits > before_read.ram_clean_hits);
    assert_read(&pool, id, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn hybrid_flush_syncs_full_stripes_and_the_tail_to_ssd() {
    let fixture = Fixture::new(8 * STRIPE as u64, 4 * STRIPE as u64);
    let pool = fixture.open(None, 60_000);
    let id = pool.create_file("hybrid.bin", 0).unwrap().id;
    let expected = bytes(0x77, STRIPE + 37);
    pool.write_at(id, 0, &expected).unwrap();
    assert!(!fixture.stage(id).exists());
    assert!(!fixture.tail(id).exists());
    assert_eq!(fixture.dirty_rows(), 0);
    let before_flush = pool.stats();
    assert_eq!(before_flush.ram_tail_bytes, 37);
    assert_eq!(before_flush.pending_tail_bytes, 37);

    pool.flush_file(id).unwrap();
    assert!(fixture.stage(id).is_file());
    assert_eq!(fs::read(fixture.tail(id)).unwrap(), expected[STRIPE..]);
    assert!(!shard_path(&fixture.roots[0], id).exists());
    let stats = pool.stats();
    assert_eq!(stats.pending_tail_bytes, 37);
    assert_eq!(stats.ram_tail_bytes, 0);
    assert!(stats.pending_stage_bytes >= STRIPE as u64);
    assert_read(&pool, id, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn ram_only_flush_and_drain_pack_small_and_large_tails_at_file_offsets() {
    let fixture = Fixture::new(0, 8 * STRIPE as u64);
    let pool = fixture.open(Some(6 * STRIPE as u64), 60_000);

    let small_a = bytes(0x111, 137);
    let small_a_id = pool.create_file("small-a", 0).unwrap().id;
    pool.note_file_opened(small_a_id);
    pool.write_at(small_a_id, 0, &small_a).unwrap();

    let small_b = bytes(0x222, 251);
    let small_b_id = pool.create_file("small-b", 0).unwrap().id;
    pool.note_file_opened(small_b_id);
    pool.write_at(small_b_id, 0, &small_b).unwrap();

    let large = bytes(0x333, 2 * STRIPE + 73);
    let large_id = pool.create_file("large-tail.bin", 0).unwrap().id;
    pool.note_file_opened(large_id);
    pool.write_at(large_id, 0, &large).unwrap();

    // Explicit flush bypasses the open-file background deferral and writes this
    // file's full stripes and packed tail directly to USB in RAM-only mode.
    pool.flush_file(large_id).unwrap();
    assert!(shard_path(&fixture.roots[0], large_id).is_file());
    assert!(!fixture.stage(large_id).exists());
    let large_entry = fixture
        .pack_entry(large_id)
        .expect("large tail is packed on USB");
    assert_eq!(large_entry.file_offset, (2 * STRIPE) as u64);
    assert_eq!(large_entry.len, 73);
    pool.note_file_closed(large_id);

    // Drain packs the remaining Normal tails even while their handles are open.
    pool.drain_cache().unwrap();
    let a_entry = fixture
        .pack_entry(small_a_id)
        .expect("small file tail is packed");
    let b_entry = fixture
        .pack_entry(small_b_id)
        .expect("second small file tail is packed");
    assert_eq!(a_entry.pack_id, b_entry.pack_id);
    assert_eq!(a_entry.file_offset, 0);
    assert_eq!(a_entry.len, small_a.len() as u64);
    assert_eq!(b_entry.file_offset, 0);
    assert_eq!(b_entry.len, small_b.len() as u64);
    assert!(a_entry.offset_in_pack != b_entry.offset_in_pack);
    assert!(pack_path(&fixture.roots[a_entry.disk_idx], a_entry.pack_id).is_file());
    assert!(!fixture.tail(small_a_id).exists());
    assert!(!fixture.tail(small_b_id).exists());
    assert!(!fixture.tail(large_id).exists());
    assert_read(&pool, small_a_id, &small_a);
    assert_read(&pool, small_b_id, &small_b);
    assert_read(&pool, large_id, &large);
    assert_eq!(pool.stats().pending_tail_bytes, 0);
    pool.note_file_closed(small_a_id);
    pool.note_file_closed(small_b_id);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn open_file_rewrites_shadow_packed_tail_then_repack_latest_bytes() {
    let fixture = Fixture::new(0, 4 * STRIPE as u64);
    let pool = fixture.open(None, 200);
    let mut expected = bytes(0xabc, 311);
    let id = pool.create_file("open-rewrite", 0).unwrap().id;
    pool.note_file_opened(id);
    pool.write_at(id, 0, &expected).unwrap();

    // The background packer must not remove the tail while the file is open.
    thread::sleep(Duration::from_millis(100));
    assert!(fixture.pack_entry(id).is_none());
    pool.note_file_closed(id);
    wait_until(|| fixture.pack_entry(id).is_some());
    let old = fixture.pack_entry(id).unwrap();

    pool.note_file_opened(id);
    let patch = b"shadow rewrite";
    pool.write_at(id, 37, patch).unwrap();
    expected[37..37 + patch.len()].copy_from_slice(patch);
    assert_read(&pool, id, &expected);
    assert!(pool.stats().pending_tail_bytes > 0);
    pool.note_file_closed(id);
    let rewrite_started = Instant::now();
    thread::sleep(Duration::from_millis(300));
    assert_eq!(fixture.pack_entry(id).unwrap().write_gen, old.write_gen);
    wait_until(|| {
        fixture
            .pack_entry(id)
            .is_some_and(|entry| entry.write_gen > old.write_gen)
    });
    assert!(rewrite_started.elapsed() >= Duration::from_millis(350));

    let new = fixture.pack_entry(id).unwrap();
    assert_eq!(new.file_offset, 0);
    assert_eq!(new.len, expected.len() as u64);
    assert_read(&pool, id, &expected);
    assert!(!fixture.tail(id).exists());
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn shrinking_and_promoting_a_large_tail_rebuilds_from_usb_without_backup() {
    let fixture = Fixture::new(0, 8 * STRIPE as u64);
    let pool = fixture.open(None, 60_000);
    let original = bytes(0x7123, 2 * STRIPE + 131);
    let id = pool.create_file("large-tail.bin", 0).unwrap().id;
    pool.note_file_opened(id);
    pool.write_at(id, 0, &original).unwrap();
    pool.note_file_closed(id);

    let other = bytes(0x8211, 193);
    let other_id = pool.create_file("other-open.bin", 0).unwrap().id;
    pool.note_file_opened(other_id);
    pool.write_at(other_id, 0, &other).unwrap();

    // A targeted flush writes the selected large file and leaves the other
    // open file's tail in RAM, unindexed by any USB pack.
    pool.flush_file(id).unwrap();
    let original_pack = fixture.pack_entry(id).expect("target tail was packed");
    assert_eq!(original_pack.file_offset, (2 * STRIPE) as u64);
    assert_eq!(original_pack.len, 131);
    assert!(fixture.pack_entry(other_id).is_none());
    assert!(!shard_path(&fixture.roots[0], other_id).exists());

    let shrunk_len = 2 * STRIPE + 29;
    pool.set_file_size(id, shrunk_len as u64).unwrap();
    let mut expected = original[..shrunk_len].to_vec();
    assert_read(&pool, id, &expected);

    // Growing beyond the partial third stripe promotes that old tail into a
    // full USB stripe and creates a new tail at the next logical offset.
    let grown_len = 3 * STRIPE + 47;
    pool.set_file_size(id, grown_len as u64).unwrap();
    expected.resize(grown_len, 0);
    let tail_patch = b"new tail bytes";
    let tail_offset = 3 * STRIPE + 7;
    pool.write_at(id, tail_offset as u64, tail_patch).unwrap();
    expected[tail_offset..tail_offset + tail_patch.len()].copy_from_slice(tail_patch);
    pool.flush_file(id).unwrap();

    let final_pack = fixture.pack_entry(id).expect("regrown tail was packed");
    assert_eq!(final_pack.file_offset, (3 * STRIPE) as u64);
    assert_eq!(final_pack.len, 47);
    assert!(fixture.pack_entry(other_id).is_none());
    assert_read(&pool, id, &expected);

    let stripes: u64 = fixture
        .db()
        .query_row(
            "SELECT (SELECT count(*) FROM stripe_map WHERE file_id = ?1)
                + (SELECT coalesce(sum(stripe_count), 0) FROM zero_ranges WHERE file_id = ?1)",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stripes, 3);

    pool.note_file_closed(other_id);
    pool.flush_file(other_id).unwrap();
    assert!(fixture.pack_entry(other_id).is_some());
    assert_read(&pool, other_id, &other);
    pool.drain_cache().unwrap();
    assert!(!fixture.stage(id).exists());
    assert!(!fixture.tail(id).exists());
    pool.shutdown_with_mode(false).unwrap();

    for root in &fixture.roots {
        let backups = root.join("meta_backups");
        if backups.exists() {
            fs::remove_dir_all(backups).unwrap();
        }
    }
    let restored = fixture._dir.path().join("merged-usb-meta");
    let report = usbpool_core::rebuild_meta_from_members(&fixture.roots, &restored, false).unwrap();
    assert_eq!(report.used_backup_gen, None);
    let rebuilt = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            meta_dir_override: Some(restored),
            destage_grace_ms: Some(60_000),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    assert_read(&rebuilt, id, &expected);
    assert_read(&rebuilt, other_id, &other);
    rebuilt.shutdown_with_mode(false).unwrap();
}

#[test]
fn emergency_shutdown_recovers_ram_then_usb_rebuild_preserves_exact_bytes() {
    let fixture = Fixture::new(0, 8 * STRIPE as u64);
    let pool = fixture.open(None, 60_000);
    let expected = bytes(0x5eed, 2 * STRIPE + 91);
    let id = pool.create_file("emergency.bin", 0).unwrap().id;
    pool.write_at(id, 0, &expected).unwrap();
    assert!(!shard_path(&fixture.roots[0], id).exists());
    assert!(!fixture.stage(id).exists());
    assert_eq!(pool.stats().pending_drain_bytes, expected.len() as u64);
    pool.shutdown_with_mode(false).unwrap();
    assert!(fixture.stage(id).is_file());
    assert_eq!(
        fs::metadata(fixture.stage(id)).unwrap().len(),
        (2 * STRIPE) as u64
    );
    assert!(fixture.tail(id).is_file());
    assert_eq!(fs::read(fixture.tail(id)).unwrap().len(), 91);

    let pool = fixture.open(None, 60_000);
    assert_read(&pool, id, &expected);
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_drain_bytes, 0);
    assert!(shard_path(&fixture.roots[0], id).is_file());
    let packed = fixture
        .pack_entry(id)
        .expect("partial stripe reclaimed to USB pack");
    assert_eq!(packed.file_offset, (2 * STRIPE) as u64);
    assert_eq!(packed.len, 91);
    assert!(!fixture.stage(id).exists());
    assert!(!fixture.tail(id).exists());
    assert_read(&pool, id, &expected);
    pool.shutdown_with_mode(false).unwrap();

    // Rebuild from USB packs and shard frames alone, without local metadata backups.
    for root in &fixture.roots {
        let backups = root.join("meta_backups");
        if backups.exists() {
            fs::remove_dir_all(backups).unwrap();
        }
    }
    let restored = fixture._dir.path().join("rebuilt-meta");
    usbpool_core::rebuild_meta_from_members(&fixture.roots, &restored, false).unwrap();
    let rebuilt = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            meta_dir_override: Some(restored),
            destage_grace_ms: Some(60_000),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    assert_read(&rebuilt, id, &expected);
    rebuilt.shutdown_with_mode(false).unwrap();
}

#[test]
fn sequential_writes_to_preallocated_file_stay_normal_in_both_cache_modes() {
    for mode in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        let fixture = Fixture::new(64 * STRIPE as u64, 16 * STRIPE as u64);
        let pool = open_with_cache_mode(&fixture, mode);
        let id = preallocate_file(&pool, "preallocated-sequential.bin");

        // Windows sets EOF before streaming the copy payload. The new range
        // reads as zero without filling the write-back caches with placeholder data.
        assert_read(&pool, id, &vec![0; PREALLOCATED_CHUNKS * STRIPE]);
        if mode == CacheMode::WriteBack {
            let stats = pool.stats();
            assert_eq!(stats.ram_dirty_stripes, 0);
            assert_eq!(stats.stage_bytes_written, 0);
            assert_eq!(fixture.dirty_rows(), 0);
        }

        // User contract: extending a file with set_file_size and then filling its
        // preallocated stripes in order is sequential in both cache modes. It must
        // remain Normal; write-through must also avoid creating dirty rows or hot bytes.
        for index in 0..PREALLOCATED_CHUNKS {
            write_chunk(&pool, id, index, 0x2010);
            let entry = pool.stat_id(id).unwrap();
            assert_eq!(entry.tier, FileTier::Normal, "mode={mode:?}, chunk={index}");
            assert_eq!(entry.size, (PREALLOCATED_CHUNKS * STRIPE) as u64);

            if mode == CacheMode::WriteThrough {
                assert_eq!(fixture.dirty_rows(), 0, "chunk={index}");
                assert_eq!(pool.stats().hot_tier_bytes, 0, "chunk={index}");
            }
        }

        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn out_of_order_writes_to_preallocated_unwritten_chunks_stay_normal() {
    let fixture = Fixture::new(64 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = open_with_cache_mode(&fixture, CacheMode::WriteBack);
    let id = preallocate_file(&pool, "preallocated-out-of-order.bin");

    // User contract: a write fully covering an unwritten portion of a file made
    // with set_file_size is initialization, even when chunk offsets arrive in the
    // order 1, 0, 3, 2; these writes must not promote the file to HotAuto.
    for index in [1, 0, 3, 2] {
        write_chunk(&pool, id, index, 0x3020);
        assert_eq!(
            pool.stat_id(id).unwrap().tier,
            FileTier::Normal,
            "chunk={index}"
        );
    }

    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn sequential_rewrites_of_existing_chunks_stay_normal() {
    let fixture = Fixture::new(64 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = open_with_cache_mode(&fixture, CacheMode::WriteBack);
    let id = preallocate_file(&pool, "existing-sequential-rewrite.bin");
    fill_chunks(&pool, id, &[0, 1, 2, 3], 0x4030);
    pool.drain_cache().unwrap();

    let original: Vec<_> = (0..PREALLOCATED_CHUNKS)
        .flat_map(|index| bytes(0x4030 + index as u32, STRIPE))
        .collect();
    assert_read(&pool, id, &original);

    // User contract: rewriting an existing file's chunks sequentially from 0
    // through 3 is still a sequential stream, even though these ranges were
    // written before; it must not accumulate enough random writes for HotAuto.
    for index in 0..PREALLOCATED_CHUNKS {
        write_chunk(&pool, id, index, 0x5040);
        assert_eq!(
            pool.stat_id(id).unwrap().tier,
            FileTier::Normal,
            "chunk={index}"
        );
    }

    let rewritten: Vec<_> = (0..PREALLOCATED_CHUNKS)
        .flat_map(|index| bytes(0x5040 + index as u32, STRIPE))
        .collect();
    assert_read(&pool, id, &rewritten);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn three_nonsequential_overwrites_promote_preallocated_file_to_hot_auto() {
    let fixture = Fixture::new(64 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = open_with_cache_mode(&fixture, CacheMode::WriteBack);
    let id = preallocate_file(&pool, "preallocated-random-rewrite.bin");
    fill_chunks(&pool, id, &[0, 1, 2, 3], 0x6050);
    pool.drain_cache().unwrap();

    // User contract: after all preallocated regions contain data, three genuinely
    // nonsequential overwrites of those written regions cross the existing threshold:
    // the first two stay Normal, and the third promotes the file to HotAuto.
    for (attempt, index) in [0, 2, 1].into_iter().enumerate() {
        write_chunk(&pool, id, index, 0x7060);
        let expected = if attempt < 2 {
            FileTier::Normal
        } else {
            FileTier::HotAuto
        };
        assert_eq!(
            pool.stat_id(id).unwrap().tier,
            expected,
            "overwrite={attempt}, chunk={index}"
        );
    }

    pool.shutdown_with_mode(false).unwrap();
}
