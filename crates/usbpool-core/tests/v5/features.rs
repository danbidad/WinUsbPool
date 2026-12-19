use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use usbpool_core::v5::RecoveryStatus;
use usbpool_core::config::{AutoTierConfig, CompressionCodec};
use usbpool_core::{
    rebuild_meta_from_members, remove_member_cancellable, CacheMode, FileTier, MemberTarget,
    PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
};

fn make_roots(base: &Path, count: usize) -> Vec<PathBuf> {
    (0..count)
        .map(|i| {
            let p = base.join(format!("m{i}"));
            std::fs::create_dir_all(&p).unwrap();
            p
        })
        .collect()
}

fn init_v5(
    roots: &[PathBuf],
    meta: &Path,
    raid_mode: RaidMode,
    cache_mode: CacheMode,
    auto_tier: AutoTierConfig,
) {
    PoolEngine::init(
        roots,
        PoolInitOptions {
            pool_name: "v5-feat".into(),
            stripe_size: 64 * 1024,
            raid_mode,
            meta_dir: Some(meta.to_path_buf()),
            cache_mode,
            ram_cache_bytes: 16 * 1024 * 1024,
            max_cache_bytes: if cache_mode == CacheMode::WriteBack {
                32 * 1024 * 1024
            } else {
                0
            },
            compression: CompressionCodec::Lz4,
            destage_grace_secs: 0,
            destage_cooldown_ms: 20,
            auto_tier,
            payload_mask: true,
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
}

fn read_all(pool: &PoolEngine, path: &str) -> Vec<u8> {
    let entry = pool.stat_path(path).unwrap();
    let mut out = vec![0u8; entry.size as usize];
    let n = pool.read_at(entry.id, 0, &mut out).unwrap();
    out.truncate(n);
    out
}

#[test]
fn v5_raid0_single_member_write_read_reclaim_and_rebuild() {
    let tmp = TempDir::new().unwrap();
    let roots = make_roots(tmp.path(), 1);
    let meta = tmp.path().join("meta");
    init_v5(
        &roots,
        &meta,
        RaidMode::Raid0,
        CacheMode::WriteBack,
        AutoTierConfig {
            enabled: false,
            ..AutoTierConfig::default()
        },
    );

    assert!(roots[0].join("commit.v5").is_file());
    assert!(!roots[0].join("data").join("parity.par").exists());

    let pool = PoolEngine::open(&roots).unwrap();
    let a = pool.create_file("keep.bin", 0).unwrap();
    let b = pool.create_file("drop.bin", 0).unwrap();
    let data_a: Vec<u8> = (0..(200 * 1024)).map(|i| ((i * 31) % 251) as u8).collect();
    let data_b: Vec<u8> = (0..(150 * 1024)).map(|i| ((i * 17) % 241) as u8).collect();
    pool.write_at(a.id, 0, &data_a).unwrap();
    pool.write_at(b.id, 0, &data_b).unwrap();
    pool.flush_all().unwrap();

    // RAID 0 must not create any parity.par file.
    assert!(!roots[0].join("data").join("parity.par").exists());
    assert_eq!(read_all(&pool, "keep.bin"), data_a);
    assert_eq!(read_all(&pool, "drop.bin"), data_b);

    // Delete b and flush -> physical shard reclaimed.
    pool.delete_path("drop.bin").unwrap();
    pool.flush_all().unwrap();
    assert!(pool.stat_path("drop.bin").is_err());

    let scrub = pool.scrub_with_repair(false).unwrap();
    assert!(scrub.errors.is_empty(), "scrub errors: {:?}", scrub.errors);
    assert_eq!(scrub.parity_checked, 0);
    assert_eq!(scrub.v5.as_ref().unwrap().status, RecoveryStatus::Complete);
    pool.shutdown().unwrap();

    // Rebuild metadata from USB-only into a brand-new meta directory.
    let rebuilt_meta = tmp.path().join("rebuilt-meta");
    let report = rebuild_meta_from_members(&roots, &rebuilt_meta, false).unwrap();
    assert_eq!(report.lost_bytes, 0);
    let reopened = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt_meta),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(read_all(&reopened, "keep.bin"), data_a);
    assert!(reopened.stat_path("drop.bin").is_err());
    reopened.shutdown().unwrap();
}

#[test]
fn v5_raid0_multi_member_striping_degraded_read_and_compact() {
    let tmp = TempDir::new().unwrap();
    let roots = make_roots(tmp.path(), 3);
    let meta = tmp.path().join("meta");
    init_v5(
        &roots,
        &meta,
        RaidMode::Raid0,
        CacheMode::WriteThrough,
        AutoTierConfig {
            enabled: false,
            ..AutoTierConfig::default()
        },
    );

    assert!(roots[0].join("commit.v5").is_file());
    assert!(roots[1].join("commit.v5").is_file());
    assert!(!roots[2].join("commit.v5").exists());

    let pool = PoolEngine::open(&roots).unwrap();
    let f = pool.create_file("striped.bin", 0).unwrap();
    let payload: Vec<u8> = (0..(512 * 1024)).map(|i| ((i * 29 + 7) % 253) as u8).collect();
    pool.write_at(f.id, 0, &payload).unwrap();
    assert_eq!(read_all(&pool, "striped.bin"), payload);
    for root in &roots {
        assert!(!root.join("data").join("parity.par").exists());
    }
    pool.shutdown().unwrap();

    // Opening with 1 missing member in RAID 0 opens degraded read-only.
    let degraded = PoolEngine::open_with_options(
        &roots[..2],
        PoolOpenOptions {
            meta_dir_override: Some(meta.clone()),
            ..Default::default()
        }
        .with_read_only(true),
    )
    .unwrap();
    assert!(degraded.is_read_only());
    degraded.shutdown().unwrap();

    // Compact (rebalance) works cleanly on RAID 0.
    let preflight = PoolEngine::preflight_rebalance(&meta, &roots).unwrap();
    assert!(preflight.movable, "reasons: {:?}", preflight.reasons);
    let cancel = AtomicBool::new(false);
    PoolEngine::rebalance_cancellable(&meta, &roots, &cancel, |_| {}).unwrap();
    let reopened = PoolEngine::open(&roots).unwrap();
    assert_eq!(read_all(&reopened, "striped.bin"), payload);
    reopened.shutdown().unwrap();
}

#[test]
fn v5_auto_tier_rule_and_random_write_hold_and_cooldown() {
    let tmp = TempDir::new().unwrap();
    let roots = make_roots(tmp.path(), 3);
    let meta = tmp.path().join("meta");
    init_v5(
        &roots,
        &meta,
        RaidMode::Raid5,
        CacheMode::WriteBack,
        AutoTierConfig {
            enabled: true,
            max_hot_tier_bytes: 16 * 1024 * 1024,
            max_hot_file_bytes: 4 * 1024 * 1024,
            cold_after_secs: 2,
            random_write_threshold: 3,
            ..AutoTierConfig::default()
        },
    );

    let pool = PoolEngine::open(&roots).unwrap();
    let db = pool.create_file("app.db", 0).unwrap();
    assert_eq!(db.tier, FileTier::HotRule);

    let cold = pool.create_file("cold.bin", 0).unwrap();
    assert_eq!(cold.tier, FileTier::Normal);

    let rand = pool.create_file("rand.dat", 0).unwrap();
    assert_eq!(rand.tier, FileTier::Normal);

    let db_data = vec![0xA5u8; 96 * 1024];
    let cold_data = vec![0x5Au8; 96 * 1024];
    let mut rand_data = vec![0x11u8; 128 * 1024];

    pool.write_at(db.id, 0, &db_data).unwrap();
    pool.write_at(cold.id, 0, &cold_data).unwrap();
    pool.write_at(rand.id, 0, &rand_data).unwrap();

    // 3 random overwrites inside rand.dat should promote it to HotAuto.
    for step in 0u8..3 {
        let off = (step as usize) * 4096;
        let patch = vec![0x20 + step; 1024];
        rand_data[off..off + 1024].copy_from_slice(&patch);
        pool.write_at(rand.id, off as u64, &patch).unwrap();
    }
    assert_eq!(pool.stat_path("app.db").unwrap().tier, FileTier::HotRule);
    assert_eq!(pool.stat_path("rand.dat").unwrap().tier, FileTier::HotAuto);
    assert_eq!(pool.stat_path("cold.bin").unwrap().tier, FileTier::Normal);

    // Write both stripes of rand.dat while it is HotAuto so they are guaranteed held in local cache.
    let patch_hot = vec![0x77u8; 4096];
    rand_data[0..4096].copy_from_slice(&patch_hot);
    rand_data[64 * 1024..64 * 1024 + 4096].copy_from_slice(&patch_hot);
    pool.write_at(rand.id, 0, &patch_hot).unwrap();
    pool.write_at(rand.id, 64 * 1024, &patch_hot).unwrap();

    let stats_hot = pool.stats();
    assert_eq!(stats_hot.hot_files_count, 2);
    assert_eq!(
        stats_hot.hot_tier_bytes,
        (db_data.len() + rand_data.len()) as u64
    );

    // Wait briefly (past grace=0, well before cold_after_secs=2):
    // cold.bin should be destaged, while app.db (2 stripes) + rand.dat (2 stripes) stay hot in cache.
    thread::sleep(Duration::from_millis(450));
    let mid_stats = pool.stats();
    assert_eq!(mid_stats.hot_files_count, 2);
    assert_eq!(
        mid_stats.pending_dirty_stripes, 4,
        "only the 4 hot stripes (2 from app.db + 2 from rand.dat) should remain pending; cold.bin should be destaged"
    );

    // Wait for cold_after_secs=2 to expire and background worker to demote & destage.
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        let s = pool.stats();
        if s.hot_files_count == 0 && s.pending_dirty_stripes == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    let after_stats = pool.stats();
    assert_eq!(
        after_stats.hot_files_count, 0,
        "hot files should have cooled down and demoted"
    );
    assert_eq!(
        after_stats.pending_dirty_stripes, 0,
        "cooled hot files should have destaged to USB"
    );
    pool.shutdown().unwrap();

    // Verify all data survives USB-only rebuild.
    let rebuilt_meta = tmp.path().join("rebuilt");
    let report = rebuild_meta_from_members(&roots, &rebuilt_meta, false).unwrap();
    assert_eq!(report.lost_bytes, 0);
    let reopened = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt_meta),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(read_all(&reopened, "app.db"), db_data);
    assert_eq!(read_all(&reopened, "cold.bin"), cold_data);
    assert_eq!(read_all(&reopened, "rand.dat"), rand_data);
    reopened.shutdown().unwrap();
}

#[test]
fn v5_auto_tier_rename_and_lru_cap() {
    let tmp = TempDir::new().unwrap();
    let roots = make_roots(tmp.path(), 2);
    let meta = tmp.path().join("meta");
    init_v5(
        &roots,
        &meta,
        RaidMode::Raid5,
        CacheMode::WriteBack,
        AutoTierConfig {
            enabled: true,
            max_hot_tier_bytes: 128 * 1024, // fits 2 x 64 KiB, not 3
            max_hot_file_bytes: 128 * 1024,
            cold_after_secs: 60,
            random_write_threshold: 4,
            ..AutoTierConfig::default()
        },
    );

    let pool = PoolEngine::open(&roots).unwrap();
    // Rename .txt -> .sqlite promotes; .sqlite -> .txt demotes.
    let f = pool.create_file("note.txt", 0).unwrap();
    assert_eq!(f.tier, FileTier::Normal);
    pool.rename("note.txt", "note.sqlite", false).unwrap();
    assert_eq!(pool.stat_path("note.sqlite").unwrap().tier, FileTier::HotRule);
    pool.rename("note.sqlite", "note.txt", false).unwrap();
    assert_eq!(pool.stat_path("note.txt").unwrap().tier, FileTier::Normal);

    // Create 3 hot .db files of 64 KiB each (192 KiB > 128 KiB cap).
    for i in 0..3 {
        let e = pool.create_file(&format!("h{i}.db"), 0).unwrap();
        pool.write_at(e.id, 0, &vec![(i + 1) as u8; 64 * 1024]).unwrap();
        thread::sleep(Duration::from_millis(20));
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if pool.stats().hot_tier_bytes <= 128 * 1024 {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let stats = pool.stats();
    assert!(
        stats.hot_tier_bytes <= 128 * 1024,
        "LRU demotion should cap hot_tier_bytes <= 128 KiB, got {}",
        stats.hot_tier_bytes
    );
    assert_eq!(pool.stat_path("h0.db").unwrap().tier, FileTier::Normal);
    assert_eq!(pool.stat_path("h2.db").unwrap().tier, FileTier::HotRule);

    pool.shutdown().unwrap();
}

#[test]
fn v5_remove_member_raid5_reindexing_and_log_shift() {
    let tmp = TempDir::new().unwrap();
    let roots = make_roots(tmp.path(), 3);
    let meta = tmp.path().join("meta");
    init_v5(
        &roots,
        &meta,
        RaidMode::Raid5,
        CacheMode::WriteBack,
        AutoTierConfig {
            enabled: false,
            ..AutoTierConfig::default()
        },
    );

    let pool = PoolEngine::open(&roots).unwrap();
    let f1 = pool.create_file("alpha.bin", 0).unwrap();
    let f2 = pool.create_file("sparse.bin", 0).unwrap();
    let data1: Vec<u8> = (0..(300 * 1024)).map(|i| ((i * 13 + 3) % 251) as u8).collect();
    pool.write_at(f1.id, 0, &data1).unwrap();
    pool.write_at(f2.id, 128 * 1024, b"sparse-tail-v5").unwrap();
    pool.shutdown().unwrap();

    // Remove member 0 (shifts M1 -> 0, M2 -> 1, installs new commit.v5 on M2).
    let pre = PoolEngine::preflight_remove_member(&meta, &roots, MemberTarget::Id(0)).unwrap();
    assert!(pre.movable, "preflight reasons: {:?}", pre.reasons);

    let cancel = AtomicBool::new(false);
    let report =
        remove_member_cancellable(&meta, &roots, MemberTarget::Id(0), &cancel, |_| {}).unwrap();
    assert_eq!(report.removed_member_id, Some(0));
    assert!(!roots[0].join("pool.json").exists());

    let surviving = vec![roots[1].clone(), roots[2].clone()];
    assert!(surviving[0].join("commit.v5").is_file());
    assert!(surviving[1].join("commit.v5").is_file());

    // Open surviving 2-member RAID 5 pool and verify all data + new writes.
    let reopened = PoolEngine::open(&surviving).unwrap();
    assert_eq!(reopened.manifest().member_ids.as_slice(), &[0, 1][..]);
    assert_eq!(read_all(&reopened, "alpha.bin"), data1);
    let sparse = read_all(&reopened, "sparse.bin");
    assert_eq!(sparse.len(), 128 * 1024 + 14);
    assert!(sparse[..128 * 1024].iter().all(|&b| b == 0));
    assert_eq!(&sparse[128 * 1024..], b"sparse-tail-v5");

    let f3 = reopened.create_file("after-remove.txt", 0).unwrap();
    reopened.write_at(f3.id, 0, b"still-healthy").unwrap();
    reopened.shutdown().unwrap();

    // Cannot shrink RAID 5 below 2 members.
    assert!(
        remove_member_cancellable(&meta, &surviving, MemberTarget::Id(1), &cancel, |_| {}).is_err()
    );

    // USB-only rebuild of surviving 2-member pool succeeds cleanly.
    let rebuilt_meta = tmp.path().join("rebuilt-after-remove");
    let rebuilt = rebuild_meta_from_members(&surviving, &rebuilt_meta, false).unwrap();
    assert_eq!(rebuilt.lost_bytes, 0);
    let verified = PoolEngine::open_with_options(
        &surviving,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt_meta),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(read_all(&verified, "alpha.bin"), data1);
    assert_eq!(read_all(&verified, "after-remove.txt"), b"still-healthy");
    verified.shutdown().unwrap();
}

#[test]
fn v5_remove_member_raid0_shrink_to_one_and_add_back() {
    let tmp = TempDir::new().unwrap();
    let roots = make_roots(tmp.path(), 2);
    let meta = tmp.path().join("meta");
    init_v5(
        &roots,
        &meta,
        RaidMode::Raid0,
        CacheMode::WriteThrough,
        AutoTierConfig {
            enabled: false,
            ..AutoTierConfig::default()
        },
    );

    let pool = PoolEngine::open(&roots).unwrap();
    let f = pool.create_file("doc.bin", 0).unwrap();
    let payload: Vec<u8> = (0..(256 * 1024)).map(|i| ((i * 7 + 5) % 247) as u8).collect();
    pool.write_at(f.id, 0, &payload).unwrap();
    pool.shutdown().unwrap();

    // Shrink 2-member RAID 0 -> 1-member RAID 0 by removing member 0.
    let cancel = AtomicBool::new(false);
    let report =
        remove_member_cancellable(&meta, &roots, MemberTarget::Id(0), &cancel, |_| {}).unwrap();
    assert_eq!(report.removed_member_id, Some(0));
    assert!(!roots[0].join("pool.json").exists());

    let single = vec![roots[1].clone()];
    assert!(single[0].join("commit.v5").is_file());
    let reopened = PoolEngine::open(&single).unwrap();
    assert_eq!(reopened.manifest().member_ids.as_slice(), &[0][..]);
    assert_eq!(read_all(&reopened, "doc.bin"), payload);
    let f2 = reopened.create_file("solo.txt", 0).unwrap();
    reopened.write_at(f2.id, 0, b"solo-ok").unwrap();
    reopened.shutdown().unwrap();

    // Cannot remove the last member of RAID 0.
    assert!(remove_member_cancellable(&meta, &single, MemberTarget::Id(0), &cancel, |_| {}).is_err());

    // Add a new member to grow 1-member RAID 0 back to 2-member RAID 0.
    let fresh = tmp.path().join("m_new");
    // Contract: growing a 1-member RAID0 back to 2 members uses the single
    // v5 facade (add_member_with_options); force=false, test bypass=true.
    let added_id = PoolEngine::add_member_with_options(&meta, &single, &fresh, false, true)
        .unwrap();
    assert_eq!(added_id, 1);

    let grown = vec![roots[1].clone(), fresh];
    assert!(grown[0].join("commit.v5").is_file());
    assert!(grown[1].join("commit.v5").is_file());
    let final_pool = PoolEngine::open(&grown).unwrap();
    assert_eq!(final_pool.manifest().member_ids.as_slice(), &[0, 1][..]);
    assert_eq!(read_all(&final_pool, "doc.bin"), payload);
    assert_eq!(read_all(&final_pool, "solo.txt"), b"solo-ok");
    final_pool.shutdown().unwrap();
}
