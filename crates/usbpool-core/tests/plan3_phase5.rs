use std::collections::BTreeMap;
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use rusqlite::{params, Connection};
use usbpool_core::io::shard_path;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
    ScrubOptions,
};

const STRIPE: usize = 4096;
const RAM_CAP: u64 = 16 * 1024;

fn members(root: &Path, count: usize) -> Vec<PathBuf> {
    (0..count)
        .map(|id| root.join(format!("member-{id}")))
        .collect()
}

fn read(pool: &PoolEngine, id: u64, offset: usize, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    assert_eq!(
        pool.read_at(id, offset as u64, &mut actual).unwrap(),
        expected.len()
    );
    assert_eq!(actual, expected);
}

#[test]
fn compressed_appends_only_write_the_new_frames() {
    let temp = tempfile::tempdir().unwrap();
    let roots = members(temp.path(), 1);
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.path().join("meta")),
            stripe_size: STRIPE,
            cache_mode: CacheMode::WriteBack,
            compression: CompressionCodec::Lz4,
            reserve_percent: 0,
            max_cache_bytes: 0,
            destage_grace_secs: 600,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&roots).unwrap();
    let id = pool.create_file("append.bin", 0).unwrap().id;
    let chunk = vec![7; 1024 * STRIPE];
    let mut offset = 0;
    // Retained frame headers alone exceed the minimum reclaim threshold.
    for _ in 0..24 {
        pool.write_at(id, offset as u64, &chunk).unwrap();
        offset += chunk.len();
    }
    pool.drain_all().unwrap();
    let path = shard_path(&roots[0], id);
    for _ in 0..2 {
        let before = pool.stats();
        let old_len = fs::metadata(&path).unwrap().len();
        let bytes = &chunk[..STRIPE];
        pool.write_at(id, offset as u64, bytes).unwrap();
        pool.drain_all().unwrap();
        let after = pool.stats();
        let added = fs::metadata(&path).unwrap().len() - old_len;
        assert!(added > 44 && added < STRIPE as u64);
        assert_eq!(
            after.disks[0].bytes_written - before.disks[0].bytes_written,
            added
        );
        assert_eq!(after.disks[0].bytes_read, before.disks[0].bytes_read);
        offset += bytes.len();
    }
    read(&pool, id, 0, &chunk[..STRIPE]);
    read(&pool, id, offset - STRIPE, &chunk[..STRIPE]);
    pool.shutdown().unwrap();
}

#[test]
fn overwrites_reclaim_a_shard_with_enough_stale_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let roots = members(temp.path(), 1);
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.path().join("meta")),
            stripe_size: STRIPE,
            cache_mode: CacheMode::WriteBack,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            max_cache_bytes: 0,
            destage_grace_secs: 600,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&roots).unwrap();
    let id = pool.create_file("overwrite.bin", 0).unwrap().id;
    let mut data = vec![7; 320 * STRIPE];
    pool.write_at(id, 0, &data).unwrap();
    pool.drain_all().unwrap();
    let path = shard_path(&roots[0], id);
    let original_len = fs::metadata(&path).unwrap().len();
    let bytes_read = pool.stats().disks[0].bytes_read;
    data.fill(17);
    pool.write_at(id, 0, &data).unwrap();
    pool.drain_all().unwrap();
    assert!(pool.stats().disks[0].bytes_read - bytes_read >= original_len);
    assert!(fs::metadata(&path).unwrap().len() < original_len + 1024 * 1024);
    read(&pool, id, 0, &data);
    pool.shutdown().unwrap();
}

#[test]
fn raid5_read_cache_uses_the_ram_budget_across_stripe_and_request_sizes() {
    for stripe in [STRIPE, 2 * STRIPE] {
        let temp = tempfile::tempdir().unwrap();
        let roots = members(temp.path(), 3);
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                stripe_size: stripe,
                raid_mode: RaidMode::Raid5,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                allow_shared_device_for_test: true,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let id = pool.create_file("raid.bin", 0).unwrap().id;
        let data: Vec<_> = (0..32)
            .flat_map(|stripe_index| vec![stripe_index + 1; stripe])
            .collect();
        pool.write_at(id, 0, &data).unwrap();
        pool.shutdown().unwrap();

        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                ram_cache_bytes_override: Some(RAM_CAP),
                cache_mode_override: Some(CacheMode::WriteBack),
                destage_grace_ms: Some(600_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        let dirty = pool.create_file("dirty", 0).unwrap().id;
        pool.write_at(dirty, 0, &[3; 123]).unwrap();
        for (offset, len) in [
            (0, data.len()),
            (data.len() - 17, 17),
            (17, 3 * stripe + 91),
        ] {
            read(&pool, id, offset, &data[offset..offset + len]);
            let stats = pool.stats();
            assert_eq!(stats.ram_tail_bytes, 123);
            assert!(stats.ram_clean_bytes >= stripe as u64);
            assert!(
                stats.ram_dirty_bytes + stats.ram_tail_bytes + stats.ram_clean_bytes <= RAM_CAP
            );
        }
        let stats = pool.stats();
        read(&pool, id, 3 * stripe, &data[3 * stripe..3 * stripe + 1]);
        assert!(pool.stats().ram_clean_hits > stats.ram_clean_hits);
        pool.shutdown().unwrap();

        let no_cache = PoolOpenOptions {
            ram_cache_bytes_override: Some(0),
            ..PoolOpenOptions::default()
        };
        let pool = PoolEngine::open_degraded(&roots[1..], no_cache.with_read_only(true)).unwrap();
        read(&pool, id, 0, &data);
        assert_eq!(pool.stats().ram_clean_bytes, 0);
        pool.shutdown_with_mode(false).unwrap();
    }
}

fn fingerprint_tree(root: &Path) -> BTreeMap<PathBuf, Option<(usize, u64)>> {
    fn walk(root: &Path, dir: &Path, result: &mut BTreeMap<PathBuf, Option<(usize, u64)>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if entry.file_type().unwrap().is_dir() {
                result.insert(relative, None);
                walk(root, &path, result);
            } else {
                let data = fs::read(&path).unwrap();
                let mut hash = DefaultHasher::new();
                data.hash(&mut hash);
                result.insert(relative, Some((data.len(), hash.finish())));
            }
        }
    }
    let mut result = BTreeMap::new();
    walk(root, root, &mut result);
    result
}

#[test]
fn read_only_recovery_preserves_original_files_with_and_without_a_missing_member() {
    let temp = tempfile::tempdir().unwrap();
    let roots = members(temp.path(), 3);
    let meta = temp.path().join("meta");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteBack,
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            destage_grace_ms: Some(600_000),
            auto_tier_enabled_override: Some(false),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    let member_file = pool.create_file("member.bin", 0).unwrap().id;
    let member_data = vec![0x6c; 6 * STRIPE];
    pool.write_at(member_file, 0, &member_data).unwrap();
    pool.drain_cache().unwrap();

    let local_file = pool.create_file("local.bin", 0).unwrap().id;
    let local_data = vec![0x27; STRIPE + 100];
    pool.write_at(local_file, 0, &local_data).unwrap();
    pool.flush_file(local_file).unwrap();
    pool.shutdown_with_mode(false).unwrap();

    // Keep a committed metadata change in the original WAL during every open.
    let sqlite = Connection::open(meta.join("meta.db")).unwrap();
    sqlite.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    sqlite
        .execute(
            "UPDATE nodes SET attributes = 32 WHERE id = ?1",
            params![member_file],
        )
        .unwrap();
    assert!(fs::metadata(meta.join("meta.db-wal")).unwrap().len() > 32);
    let before = fingerprint_tree(temp.path());

    for missing in [false, true] {
        for close in [None, Some(false), Some(true)] {
            let options = PoolOpenOptions::default().with_read_only(true);
            let pool = if missing {
                PoolEngine::open_degraded(&roots[1..], options).unwrap()
            } else {
                PoolEngine::open_with_options(&roots, options).unwrap()
            };
            assert!(pool.is_read_only());
            assert_eq!(pool.is_degraded(), missing);
            assert_eq!(pool.stat_id(member_file).unwrap().attributes, 32);
            read(&pool, member_file, 0, &member_data);
            read(&pool, local_file, 0, &local_data);
            let report = pool
                .scrub_cancellable(
                    ScrubOptions {
                        repair: false,
                        include_local_cache: true,
                        batch_size: 1,
                        ..ScrubOptions::default()
                    },
                    &AtomicBool::new(false),
                )
                .unwrap();
            assert!(report.stripes_checked > 0);
            assert!(report.local_stage_checked > 0);
            assert!(report.local_tail_checked > 0);
            assert!(!report.checkpoint_saved);
            let errors = [
                pool.create_file("new", 0).map(|_| ()),
                pool.create_file_opened("new", 0).map(|_| ()),
                pool.create_dir("new", 0).map(|_| ()),
                pool.write_at(member_file, 0, b"!").map(|_| ()),
                pool.zero_range(member_file, 0, STRIPE as u64),
                pool.set_file_size(member_file, 1).map(|_| ()),
                pool.rename("member.bin", "renamed", false),
                pool.delete_path("member.bin"),
                pool.set_file_times_and_attrs(member_file, Some(1), None, None, None)
                    .map(|_| ()),
                pool.drain_cache(),
                pool.drain_all(),
                pool.re_replicate_packs().map(|_| ()),
                pool.scrub_with_repair(true).map(|_| ()),
            ];
            for result in errors {
                assert!(
                    matches!(
                        result,
                        Err(PoolError::InvalidPoolState(ref message)) if message.contains("read-only")
                    ),
                    "{result:?}"
                );
            }
            pool.flush_file(member_file).unwrap();
            pool.flush_all().unwrap();
            assert_eq!(fingerprint_tree(temp.path()), before);
            match close {
                Some(true) => pool.shutdown().unwrap(),
                Some(false) => pool.shutdown_with_mode(false).unwrap(),
                None => {}
            }
            drop(pool);
            assert_eq!(fingerprint_tree(temp.path()), before);
        }
    }
}
