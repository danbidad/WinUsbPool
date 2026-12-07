use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension};
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::pack::pack_path;
use usbpool_core::{
    AutoTierConfig, CompressionCodec, FileTier, PoolEngine, PoolInitOptions, PoolOpenOptions,
};

const STRIPE: usize = 4096;

#[derive(Clone, Copy, Debug)]
struct PackEntry {
    pack_id: u64,
    disk_idx: usize,
    offset_in_pack: u64,
    len: u64,
    file_offset: u64,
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

    fn open(&self, grace_ms: u64, cooldown_ms: Option<u64>) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(grace_ms),
                destage_cooldown_ms_override: cooldown_ms,
                ..PoolOpenOptions::default()
            },
        )
        .unwrap()
    }

    fn open_with_ram(&self, ram_cap: u64, grace_ms: u64) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                ram_cache_bytes_override: Some(ram_cap),
                destage_grace_ms: Some(grace_ms),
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

    fn pack_entry(&self, id: u64) -> Option<PackEntry> {
        self.db()
            .query_row(
                "SELECT e.pack_id, p.disk_idx, e.offset_in_pack, e.len, e.file_offset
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
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "write-back cache condition timed out"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn prime_destage_cooldown(pool: &PoolEngine, name: &str) {
    let before = pool.stats().logical_usb_bytes;
    let id = pool.create_file(name, 0).unwrap().id;
    pool.write_at(id, 0, &bytes(0xc001, STRIPE)).unwrap();
    wait_until(|| pool.stats().logical_usb_bytes >= before + STRIPE as u64);
}

#[test]
fn preallocated_normal_file_larger_than_stage_cap_bypasses_ssd_stage_and_reopens() {
    let fixture = Fixture::new(4 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = fixture.open(60_000, None);
    let id = pool.create_file("large-preallocation.bin", 0).unwrap().id;
    let expected = bytes(0x11a2, 8 * STRIPE);
    pool.set_file_size(id, expected.len() as u64).unwrap();
    assert_eq!(pool.stat_id(id).unwrap().tier, FileTier::Normal);

    // A preallocation larger than stage must bypass SSD starting with its first payload.
    assert_eq!(pool.write_at(id, 0, &expected).unwrap(), expected.len());
    assert_eq!(pool.stats().stage_bytes_written, 0);
    assert_eq!(pool.stats().pending_stage_bytes, 0);
    assert!(!fixture.stage(id).exists());
    assert_read(&pool, id, &expected);

    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 0);
    assert!(!fixture.stage(id).exists());
    assert!(shard_path(&fixture.roots[0], id).is_file());
    pool.shutdown_with_mode(false).unwrap();

    let reopened = fixture.open(60_000, None);
    assert_read(&reopened, id, &expected);
    reopened.shutdown_with_mode(false).unwrap();
}

#[test]
fn sequential_soft_watermark_routes_to_usb_and_small_files_use_the_stage_reserve() {
    let fixture = Fixture::new(16 * STRIPE as u64, 24 * STRIPE as u64);
    let pool = fixture.open(0, Some(60_000));
    prime_destage_cooldown(&pool, "soft-cooldown-primer.bin");
    let normal = pool.create_file("soft-watermark.bin", 0).unwrap().id;
    let streamed = bytes(0x21, 13 * STRIPE);

    // The same sequential stream switches to USB at 75%, leaving room for small files.
    for stripe in 0..13 {
        let range = stripe * STRIPE..(stripe + 1) * STRIPE;
        pool.write_at(normal, range.start as u64, &streamed[range])
            .unwrap();
        pool.flush_file(normal).unwrap();
    }
    assert_eq!(pool.stats().pending_stage_bytes, 12 * STRIPE as u64);
    assert!(fixture.stage(normal).is_file());
    assert!(shard_path(&fixture.roots[0], normal).is_file());
    assert_read(&pool, normal, &streamed);

    for (index, seed) in [0x23, 0x24].into_iter().enumerate() {
        let id = pool
            .create_file(&format!("small-reserve-{index}.bin"), 0)
            .unwrap()
            .id;
        let data = bytes(seed, 2 * STRIPE);
        pool.write_at(id, 0, &data).unwrap();
        pool.flush_file(id).unwrap();
        assert_read(&pool, id, &data);
    }
    assert_eq!(pool.stats().pending_stage_bytes, 16 * STRIPE as u64);

    // Once the reserve fills, the next small Normal fsync uses USB.
    let hard = pool.create_file("small-hard-bypass.bin", 0).unwrap().id;
    let hard_data = bytes(0x25, STRIPE);
    pool.write_at(hard, 0, &hard_data).unwrap();
    pool.flush_file(hard).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 16 * STRIPE as u64);
    assert!(shard_path(&fixture.roots[0], hard).is_file());
    assert_read(&pool, hard, &hard_data);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn long_copy_progresses_with_fullish_stage_then_idle_drain_resumes_stage() {
    let fixture = Fixture::new(8 * STRIPE as u64, 8 * STRIPE as u64);
    let pool = fixture.open(0, Some(2_500));
    prime_destage_cooldown(&pool, "copy-cooldown-primer.bin");
    let prefix_id = pool.create_file("fullish-stage-prefix.bin", 0).unwrap().id;
    let prefix = bytes(0x30, 6 * STRIPE);
    pool.write_at(prefix_id, 0, &prefix).unwrap();
    pool.flush_file(prefix_id).unwrap();
    let backlog = pool.stats();
    assert_eq!(backlog.pending_stage_bytes, 6 * STRIPE as u64);

    let id = pool.create_file("long-stream.bin", 0).unwrap().id;
    let expected = bytes(0x31, 48 * STRIPE);
    pool.set_file_size(id, expected.len() as u64).unwrap();
    pool.write_at(id, 0, &expected).unwrap();

    // A copy that starts at the soft watermark can advance without staging more payload.
    let pressured = pool.stats();
    assert_eq!(pressured.stage_bytes_written, backlog.stage_bytes_written);
    assert!(shard_path(&fixture.roots[0], id).is_file());
    assert_read(&pool, id, &expected);

    wait_until(|| {
        let stats = pool.stats();
        stats.pending_stage_bytes <= 4 * STRIPE as u64
            && stats.pending_drain_bytes == 0
            && stats.ram_dirty_bytes == 0
    });
    let drained = pool.stats();
    assert!(drained.pending_stage_bytes <= 4 * STRIPE as u64);
    assert_eq!(drained.pending_drain_bytes, 0);
    assert!(drained.logical_usb_bytes >= expected.len() as u64);
    assert_read(&pool, prefix_id, &prefix);
    assert_read(&pool, id, &expected);

    let resumed = pool.create_file("resumed-normal.bin", 0).unwrap().id;
    let resumed_data = bytes(0x32, 2 * STRIPE);
    pool.write_at(resumed, 0, &resumed_data).unwrap();
    pool.flush_file(resumed).unwrap();
    assert_eq!(
        pool.stats().stage_bytes_written - drained.stage_bytes_written,
        2 * STRIPE as u64
    );
    assert!(fixture.stage(resumed).is_file());
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn hard_bypass_releases_at_soft_watermark_for_random_reserve_spill() {
    let fixture = Fixture::new(8 * STRIPE as u64, 24 * STRIPE as u64);
    let pool = fixture.open(0, Some(60_000));
    let random = pool.create_file("random-normal.bin", 0).unwrap().id;
    let original = bytes(0x41, 2 * STRIPE);
    pool.write_at(random, 0, &original).unwrap();
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 0);
    prime_destage_cooldown(&pool, "hard-cooldown-primer.bin");

    let mut staged_ids = Vec::new();
    for index in 0..8 {
        let id = pool
            .create_file(&format!("stage-small-{index}.bin"), 0)
            .unwrap()
            .id;
        let data = bytes(0x4200 + index, STRIPE);
        pool.write_at(id, 0, &data).unwrap();
        pool.flush_file(id).unwrap();
        staged_ids.push(id);
    }
    assert_eq!(pool.stats().pending_stage_bytes, 8 * STRIPE as u64);

    // Normal files bypass at 100%. Random Normal files can use the reserve again at 75%.
    let tiny = pool.create_file("hard-small.bin", 0).unwrap().id;
    let tiny_data = bytes(0x43, STRIPE);
    pool.write_at(tiny, 0, &tiny_data).unwrap();
    pool.flush_file(tiny).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 8 * STRIPE as u64);
    assert!(shard_path(&fixture.roots[0], tiny).is_file());

    let patch_at_hard = bytes(0x44, STRIPE);
    pool.write_at(random, 0, &patch_at_hard).unwrap();
    pool.flush_file(random).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 8 * STRIPE as u64);

    pool.set_file_size(staged_ids[0], 0).unwrap();
    wait_until(|| pool.stats().pending_stage_bytes == 7 * STRIPE as u64);
    pool.set_file_size(staged_ids[1], 0).unwrap();
    wait_until(|| pool.stats().pending_stage_bytes == 6 * STRIPE as u64);

    let patch_after_release = bytes(0x45, STRIPE);
    pool.write_at(random, 0, &patch_after_release).unwrap();
    pool.flush_file(random).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 7 * STRIPE as u64);
    assert_read(
        &pool,
        random,
        &patch_after_release
            .iter()
            .copied()
            .chain(original[STRIPE..].iter().copied())
            .collect::<Vec<_>>(),
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn hard_fsync_keeps_hot_ssd_tails_and_sends_normal_tails_to_usb() {
    let fixture = Fixture::new(8 * STRIPE as u64, 16 * STRIPE as u64);
    let pool = fixture.open(0, Some(60_000));
    prime_destage_cooldown(&pool, "hot-cooldown-primer.bin");
    let mut staged_ids = Vec::new();
    for index in 0..8 {
        let id = pool
            .create_file(&format!("small-fill-{index}.bin"), 0)
            .unwrap()
            .id;
        let data = bytes(0x51 + index, STRIPE);
        pool.write_at(id, 0, &data).unwrap();
        pool.flush_file(id).unwrap();
        staged_ids.push(id);
    }
    assert_eq!(pool.stats().pending_stage_bytes, 8 * STRIPE as u64);

    // During hard bypass, Normal tails pack to USB and Hot tails stay on SSD.
    let normal = pool.create_file("normal-hard-tail.bin", 0).unwrap().id;
    let normal_data = bytes(0x61, 137);
    pool.write_at(normal, 0, &normal_data).unwrap();
    pool.flush_file(normal).unwrap();
    assert!(!fixture.tail(normal).exists());
    let normal_pack = fixture
        .pack_entry(normal)
        .expect("Normal hard-bypass tail is packed to USB");
    assert_eq!(normal_pack.file_offset, 0);
    assert_eq!(normal_pack.len, normal_data.len() as u64);

    let hot = pool.create_file("hot-hard-tail.db", 0).unwrap().id;
    let hot_data = bytes(0x62, 137);
    assert_eq!(pool.stat_id(hot).unwrap().tier, FileTier::HotRule);
    pool.write_at(hot, 0, &hot_data).unwrap();
    pool.flush_file(hot).unwrap();
    assert_eq!(fs::read(fixture.tail(hot)).unwrap(), hot_data);
    assert!(fixture.pack_entry(hot).is_none());

    pool.set_file_size(staged_ids[0], 0).unwrap();
    wait_until(|| pool.stats().pending_stage_bytes == 7 * STRIPE as u64);
    let hot_full = pool.create_file("hot-hard-full.db", 0).unwrap().id;
    let hot_full_data = bytes(0x63, STRIPE + 137);
    assert_eq!(pool.stat_id(hot_full).unwrap().tier, FileTier::HotRule);
    pool.write_at(hot_full, 0, &hot_full_data).unwrap();
    pool.flush_file(hot_full).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 8 * STRIPE as u64);
    assert!(fixture.stage(hot_full).is_file());
    assert_eq!(
        fs::read(fixture.tail(hot_full)).unwrap(),
        hot_full_data[STRIPE..]
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn fsync_spill_switches_from_stage_to_usb_at_soft_and_hard_watermarks() {
    let fixture = Fixture::new(8 * STRIPE as u64, 24 * STRIPE as u64);
    let pool = fixture.open(0, Some(60_000));
    prime_destage_cooldown(&pool, "fsync-cooldown-primer.bin");
    let first = pool.create_file("first-stage.bin", 0).unwrap().id;
    let first_data = bytes(0x71, 4 * STRIPE);
    pool.write_at(first, 0, &first_data).unwrap();
    pool.flush_file(first).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 4 * STRIPE as u64);

    let tail_only = pool.create_file("tail-only-before-hard.bin", 0).unwrap().id;
    let tail_only_data = bytes(0x70, 137);
    pool.write_at(tail_only, 0, &tail_only_data).unwrap();
    pool.flush_file(tail_only).unwrap();
    assert_eq!(fs::read(fixture.tail(tail_only)).unwrap(), tail_only_data);

    let crossing = pool.create_file("soft-fsync-crossing.bin", 0).unwrap().id;
    let crossing_data = bytes(0x72, 4 * STRIPE + 137);
    pool.write_at(crossing, 0, &crossing_data).unwrap();

    // When fsync crosses the soft watermark, it sends the remaining stripes and tail to USB.
    pool.flush_file(crossing).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 6 * STRIPE as u64);
    assert!(pool.stats().logical_usb_bytes >= 2 * STRIPE as u64);
    assert!(!fixture.tail(crossing).exists());
    let crossing_pack = fixture
        .pack_entry(crossing)
        .expect("uncommitted tail is packed to USB");
    assert_eq!(crossing_pack.file_offset, (4 * STRIPE) as u64);
    assert_eq!(crossing_pack.len, 137);
    assert_read(&pool, crossing, &crossing_data);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn mixed_stage_and_out_of_order_ram_usb_commit_survives_drain_reopen_and_rebuild() {
    let fixture = Fixture::new(16 * STRIPE as u64, 24 * STRIPE as u64);
    let pool = fixture.open(0, Some(60_000));
    prime_destage_cooldown(&pool, "mixed-cooldown-primer.bin");
    let id = pool.create_file("mixed-location.bin", 0).unwrap().id;
    pool.set_file_size(id, 14 * STRIPE as u64).unwrap();
    let prefix = bytes(0x81, 12 * STRIPE);

    // A later stripe can reach USB while the staged prefix stays on SSD.
    pool.write_at(id, 0, &prefix).unwrap();
    pool.flush_file(id).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 12 * STRIPE as u64);
    assert!(fixture.stage(id).is_file());

    let suffix = bytes(0x82, STRIPE);
    pool.write_at(id, (13 * STRIPE) as u64, &suffix).unwrap();
    let mut expected = vec![0; 14 * STRIPE];
    expected[..prefix.len()].copy_from_slice(&prefix);
    expected[13 * STRIPE..14 * STRIPE].copy_from_slice(&suffix);
    assert_read(&pool, id, &expected);
    let staged_before_suffix_flush = pool.stats().pending_stage_bytes;
    pool.flush_file(id).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, staged_before_suffix_flush);
    assert!(shard_path(&fixture.roots[0], id).is_file());
    assert_read(&pool, id, &expected);
    pool.shutdown_with_mode(false).unwrap();

    let reopened = fixture.open(60_000, Some(60_000));
    assert!(reopened.stats().pending_stage_bytes >= 12 * STRIPE as u64);
    assert_read(&reopened, id, &expected);
    reopened.drain_cache().unwrap();
    assert_eq!(reopened.stats().pending_stage_bytes, 0);
    assert_eq!(reopened.stats().pending_drain_bytes, 0);
    assert_read(&reopened, id, &expected);
    reopened.shutdown_with_mode(false).unwrap();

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
fn bypass_ram_reserve_and_concurrent_small_tail_packing_progress_in_hybrid_and_ram_only() {
    for stage_cap in [0, 16 * STRIPE as u64] {
        let fixture = Fixture::new(stage_cap, 8 * STRIPE as u64);
        let pool = Arc::new(fixture.open_with_ram(8 * STRIPE as u64, 60_000));
        let large = pool.create_file("bypass-stream.bin", 0).unwrap().id;
        let large_data = bytes(0x91, 24 * STRIPE);
        pool.set_file_size(large, large_data.len() as u64).unwrap();

        // Small tails must pack during concurrent copy pressure in both cache modes.
        let barrier = Arc::new(Barrier::new(9));
        let packed_ids = Arc::new(Mutex::new(Vec::new()));
        let large_writer = {
            let pool = Arc::clone(&pool);
            let barrier = Arc::clone(&barrier);
            let large_data = large_data.clone();
            thread::spawn(move || {
                barrier.wait();
                for stripe in 0..24 {
                    let range = stripe * STRIPE..(stripe + 1) * STRIPE;
                    pool.write_at(large, range.start as u64, &large_data[range])
                        .unwrap();
                }
            })
        };
        let mut writers = Vec::new();
        for worker in 0..8u32 {
            let pool = Arc::clone(&pool);
            let barrier = Arc::clone(&barrier);
            let packed_ids = Arc::clone(&packed_ids);
            writers.push(thread::spawn(move || {
                barrier.wait();
                for local in 0..4u32 {
                    let index = worker * 4 + local;
                    let id = pool
                        .create_file(&format!("concurrent-small-{stage_cap}-{index}"), 0)
                        .unwrap()
                        .id;
                    let data = bytes(0xa100 + index, STRIPE / 2);
                    pool.write_at(id, 0, &data).unwrap();
                    packed_ids.lock().unwrap().push((id, data));
                }
            }));
        }
        large_writer.join().unwrap();
        for writer in writers {
            writer.join().unwrap();
        }

        let ids = packed_ids.lock().unwrap().clone();
        wait_until(|| {
            ids.iter()
                .filter(|(id, _)| fixture.pack_entry(*id).is_some())
                .count()
                > 0
        });
        assert!(
            pool.stats().ram_dirty_bytes <= 6 * STRIPE as u64,
            "stage_cap={stage_cap}"
        );
        assert_read(&pool, large, &large_data);
        pool.drain_cache().unwrap();
        for (id, expected) in ids {
            let entry = fixture
                .pack_entry(id)
                .expect("concurrent small tail was packed");
            assert_eq!(entry.file_offset, 0);
            assert_eq!(entry.len, expected.len() as u64);
            let packed_path = pack_path(&fixture.roots[entry.disk_idx], entry.pack_id);
            assert!(packed_path.is_file());
            let packed_len = fs::metadata(packed_path).unwrap().len();
            assert!(entry.offset_in_pack + entry.len <= packed_len);
            assert!(!fixture.tail(id).exists());
            assert_read(&pool, id, &expected);
        }
        assert!(pool.stats().ram_dirty_bytes <= pool.stats().ram_cache_cap_bytes);
        pool.shutdown_with_mode(false).unwrap();
    }
}
