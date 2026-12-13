use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::io::shard_path;
use usbpool_core::{
    rebuild_meta_from_members, AutoTierConfig, CacheMode, CompressionCodec, LostRangeKind,
    PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;
const CACHE: u64 = 16 * STRIPE as u64;

fn read_exact(pool: &PoolEngine, id: u64, offset: usize, expected: &[u8]) {
    let mut bytes = vec![0; expected.len()];
    assert_eq!(
        pool.read_at(id, offset as u64, &mut bytes).unwrap(),
        expected.len()
    );
    assert_eq!(bytes, expected);
}

fn assert_lost(pool: &PoolEngine, id: u64, offset: usize) {
    assert!(matches!(
        pool.read_at(id, offset as u64, &mut [0]),
        Err(PoolError::InvalidPoolState(message)) if message.contains("unrecovered lost data")
    ));
}

fn assert_saved_loss(meta: &Path, id: u64, expected: &[(usize, usize)]) {
    let db = Connection::open(meta.join("meta.db")).unwrap();
    let mut stmt = db
        .prepare("SELECT offset, len FROM lost_ranges WHERE file_id = ?1 ORDER BY offset")
        .unwrap();
    let actual = stmt
        .query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn shrink_preserves_missing_and_stale_ranges_across_cache_modes() {
    for mode in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        for capacity in [0, CACHE] {
            let dir = tempfile::tempdir().unwrap();
            let roots = [dir.path().join("usb")];
            let source = dir.path().join("source");
            let restored = dir.path().join("restored");
            PoolEngine::init(
                &roots,
                PoolInitOptions {
                    meta_dir: Some(source),
                    stripe_size: STRIPE,
                    max_cache_bytes: CACHE,
                    cache_mode: CacheMode::WriteBack,
                    reserve_percent: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            let pool = PoolEngine::open_with_options(
                &roots,
                PoolOpenOptions {
                    auto_tier_enabled_override: Some(true),
                    destage_grace_ms: Some(60_000),
                    ..Default::default()
                },
            )
            .unwrap();
            let id = pool.create_file("file.bin", 0).unwrap().id;
            pool.write_at(id, 0, &[41; 2 * STRIPE]).unwrap();
            pool.drain_all().unwrap();
            // The hot rule retains the overwrite and append on the original SSD.
            pool.rename("file.bin", "file.db", false).unwrap();
            pool.write_at(id, STRIPE as u64, &[77; 2 * STRIPE]).unwrap();
            pool.flush_file(id).unwrap();
            pool.shutdown().unwrap();

            let report = rebuild_meta_from_members(&roots, &restored, false).unwrap();
            let losses = &report.file_reports[0].lost_ranges;
            assert_eq!(losses.len(), 2);
            assert_eq!(losses[0].kind, LostRangeKind::StaleUsbAvailable);
            assert_eq!(losses[1].kind, LostRangeKind::Missing);

            let open = || {
                PoolEngine::open_with_options(
                    &roots,
                    PoolOpenOptions {
                        meta_dir_override: Some(restored.clone()),
                        max_cache_bytes_override: Some(capacity),
                        cache_mode_override: Some(mode),
                        auto_tier_enabled_override: Some(false),
                        ..Default::default()
                    },
                )
                .unwrap()
            };
            let pool = open();
            for size in [2 * STRIPE + 99, 2 * STRIPE, 2 * STRIPE - 100] {
                pool.set_file_size(id, size as u64).unwrap();
                assert_lost(&pool, id, size - 1);
                assert_saved_loss(&restored, id, &[(STRIPE, size - STRIPE)]);
                let report = pool.scrub_with_repair(false).unwrap();
                assert!(report.errors.iter().any(|message| {
                    message.contains(&format!("unrecovered lost data in range {STRIPE}..{size}"))
                }));
            }
            pool.shutdown().unwrap();

            let pool = open();
            let remaining = STRIPE - 100;
            read_exact(&pool, id, 0, &[41; STRIPE]);
            assert_lost(&pool, id, STRIPE);
            let mut stale = [0; 10];
            assert_eq!(
                pool.read_stale_at(id, STRIPE as u64, &mut stale).unwrap(),
                10
            );
            assert_eq!(stale, [41; 10]);
            assert!(pool
                .scrub_with_repair(false)
                .unwrap()
                .errors
                .iter()
                .any(|message| message.contains("unrecovered lost data")));
            // A partial overwrite restores only the bytes supplied by the writer.
            pool.write_at(id, STRIPE as u64, &[92; 10]).unwrap();
            read_exact(&pool, id, STRIPE, &[92; 10]);
            assert_lost(&pool, id, STRIPE + 10);
            pool.shutdown().unwrap();

            let pool = open();
            assert_saved_loss(&restored, id, &[(STRIPE + 10, remaining - 10)]);
            read_exact(&pool, id, STRIPE, &[92; 10]);
            assert_lost(&pool, id, STRIPE + 10);
            pool.write_at(id, (STRIPE + 10) as u64, &vec![92; remaining - 10])
                .unwrap();
            pool.shutdown().unwrap();

            let pool = open();
            read_exact(&pool, id, STRIPE, &vec![92; remaining]);
            assert_saved_loss(&restored, id, &[]);
            assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
            pool.shutdown().unwrap();
        }
    }
}

fn stage_path(meta: &Path, id: u64) -> std::path::PathBuf {
    meta.join(format!("stage/{:02x}/{id:016x}.stg", id & 255))
}

fn flip_bit(path: &Path, offset: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[offset] ^= 1;
    fs::write(path, bytes).unwrap();
}

#[test]
fn clean_stage_corruption_falls_back_for_read_and_rmw() {
    for raid_mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("ssd");
        let roots: Vec<_> = (0..3)
            .map(|disk| dir.path().join(format!("usb{disk}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                max_cache_bytes: CACHE,
                cache_mode: CacheMode::WriteBack,
                raid_mode,
                allow_shared_device_for_test: true,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(0),
                ..Default::default()
            },
        )
        .unwrap();

        let original = vec![100; STRIPE];
        let [read, rmw] = ["read.bin", "rmw.bin"].map(|name| {
            let id = pool.create_file(name, 0).unwrap().id;
            pool.write_at(id, 0, &original).unwrap();
            pool.flush_file(id).unwrap();
            id
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while pool.stats().clean_cache_bytes != 2 * STRIPE as u64
            || pool.stats().pending_dirty_stripes != 0
        {
            assert!(
                Instant::now() < deadline,
                "clean SSD copies were not retained"
            );
            thread::sleep(Duration::from_millis(10));
        }

        // Populate any verified read cache before changing bytes on disk.
        read_exact(&pool, read, 123, &[100]);
        flip_bit(&stage_path(&meta, read), 123);
        flip_bit(&stage_path(&meta, rmw), 123);
        if raid_mode == RaidMode::Raid5 {
            // Require parity reconstruction when the data frame also fails verification.
            for id in [read, rmw] {
                let shard = roots
                    .iter()
                    .map(|root| shard_path(root, id))
                    .find(|path| path.is_file())
                    .unwrap();
                let end = fs::metadata(&shard).unwrap().len() as usize;
                flip_bit(&shard, end - 1);
            }
        }
        let hits = pool.stats().clean_cache_hits;
        read_exact(&pool, read, 0, &original);
        assert_eq!(pool.stats().clean_cache_hits, hits);
        assert!(!stage_path(&meta, read).exists());

        pool.write_at(rmw, 0, &[11]).unwrap();
        assert_eq!(pool.stats().clean_cache_hits, hits);
        pool.drain_all().unwrap();
        pool.shutdown().unwrap();

        // Simulate an unindexed SSD cache file left behind by an interrupted shutdown.
        let orphan = stage_path(&meta, rmw);
        fs::create_dir_all(orphan.parent().unwrap()).unwrap();
        fs::write(&orphan, &[0xff; STRIPE]).unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        assert!(!orphan.exists());
        let mut expected = original;
        expected[0] = 11;
        read_exact(&pool, rmw, 0, &expected);
        pool.shutdown().unwrap();
    }
}

#[test]
fn dirty_stage_corruption_fails_read_and_rmw_with_older_usb_available() {
    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("usb")];
    let meta = dir.path().join("ssd");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            max_cache_bytes: CACHE,
            cache_mode: CacheMode::WriteBack,
            reserve_percent: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            destage_grace_ms: Some(60_000),
            ..Default::default()
        },
    )
    .unwrap();
    let id = pool.create_file("dirty.bin", 0).unwrap().id;
    pool.write_at(id, 0, &[100; STRIPE]).unwrap();
    pool.drain_all().unwrap();
    assert!(shard_path(&roots[0], id).exists());
    pool.write_at(id, 0, &[101; STRIPE]).unwrap();
    pool.flush_file(id).unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 1);
    let stage = stage_path(&meta, id);
    let original = fs::read(&stage).unwrap();
    flip_bit(&stage, 123);
    assert!(matches!(
        pool.read_at(id, 0, &mut [0]),
        Err(PoolError::InvalidPoolState(message)) if message.contains("corrupted SSD stage")
    ));
    assert!(matches!(
        pool.write_at(id, 0, &[11]),
        Err(PoolError::InvalidPoolState(message)) if message.contains("corrupted SSD stage")
    ));
    fs::write(stage, original).unwrap();
    pool.shutdown().unwrap();
}
