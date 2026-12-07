use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::io::shard_path;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, FileEntry, FileTier, MemberTarget,
    PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;

struct Fixture {
    dir: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(count: usize, masked: bool, mode: CacheMode) -> Self {
        Self::with_raid(count, masked, mode, RaidMode::Raid0)
    }

    fn with_raid(count: usize, masked: bool, mode: CacheMode, raid_mode: RaidMode) -> Self {
        Self::with_stage_capacity(count, masked, mode, raid_mode, None)
    }

    fn with_stage_capacity(
        count: usize,
        masked: bool,
        mode: CacheMode,
        raid_mode: RaidMode,
        stage_capacity: Option<u64>,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = (0..count)
            .map(|id| dir.path().join(format!("usb{id}")))
            .collect::<Vec<_>>();
        let meta = dir.path().join("ssd");
        let mut options = PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            raid_mode,
            reserve_percent: 0,
            payload_mask: masked,
            cache_mode: mode,
            compression: CompressionCodec::Lz4,
            ..Default::default()
        };
        if let Some(stage_capacity) = stage_capacity {
            options.max_cache_bytes = stage_capacity;
        }
        PoolEngine::init(&roots, options).unwrap();
        Self { dir, roots, meta }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(10),
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn wait_packed(&self, id: u64, minimum: u64) -> u64 {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let mut stmt = db
                .prepare("SELECT write_gen FROM small_pack_entries WHERE file_id = ?1")
                .unwrap();
            let gen: u64 = stmt.query_row([id], |r| r.get(0)).unwrap_or(0);
            if gen > minimum {
                return gen;
            }
            assert!(Instant::now() < deadline, "file {id} was not packed");
            thread::sleep(Duration::from_millis(15));
        }
    }

    fn discard_backup(&self) {
        for root in &self.roots {
            let backups = root.join("meta_backups");
            if backups.exists() {
                fs::remove_dir_all(backups).unwrap();
            }
        }
    }
}

fn write(pool: &PoolEngine, path: &str, data: &[u8]) -> FileEntry {
    let id = pool.create_file(path, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    pool.flush_file(id).unwrap();
    pool.stat_id(id).unwrap()
}

fn check(pool: &PoolEngine, path: &str, original: &FileEntry, data: &[u8]) {
    let file = pool.stat_path(path).unwrap();
    assert_eq!(file.id, original.id);
    assert_eq!(file.size, data.len() as u64);
    assert_eq!(file.modified_ns, original.modified_ns);
    let mut actual = vec![0xff; data.len() + 1];
    assert_eq!(pool.read_at(file.id, 0, &mut actual).unwrap(), data.len());
    assert_eq!(&actual[..data.len()], data);
}

fn sparse_data() -> Vec<u8> {
    let mut data = vec![0; 3 * STRIPE];
    data[..STRIPE].fill(0x23);
    for (i, byte) in data[2 * STRIPE..].iter_mut().enumerate() {
        *byte = (i % 241) as u8;
    }
    data
}

fn backup_and_later_frames(masked: bool) {
    let f = Fixture::new(2, masked, CacheMode::WriteBack);
    let pool = f.open();
    let old = write(&pool, "old", b"before the backup");
    let original_gen = f.wait_packed(old.id, 0);
    let backed = write(&pool, "backed", &vec![9; STRIPE]);
    pool.shutdown().unwrap();

    let pool = f.open();
    pool.rename("backed", "renamed", false).unwrap();
    pool.create_dir("new", 0).unwrap();
    let small_bytes = b"written after the backup";
    pool.set_file_size(old.id, 0).unwrap();
    pool.write_at(old.id, 0, small_bytes).unwrap();
    pool.flush_file(old.id).unwrap();
    let old = pool.stat_id(old.id).unwrap();
    f.wait_packed(old.id, original_gen);
    let small = write(&pool, "new/small", small_bytes);
    f.wait_packed(small.id, 0);
    let large_data = sparse_data();
    let large = write(&pool, "new/large", &large_data);
    pool.drain_cache().unwrap();
    pool.shutdown_with_mode(false).unwrap();
    fs::remove_file(f.meta.join("meta.db")).unwrap();

    // A damaged newer backup must leave the older valid generation available.
    fs::write(
        f.roots[0].join("meta_backups/meta_0000000000ffffff.db.zst"),
        b"bad",
    )
    .unwrap();
    let restored = f.dir.path().join("restored");
    let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
    assert!(report.used_backup_gen.is_some());
    assert_eq!(report.recovered_files, 4);
    assert!(report.recovered_packs > 0);
    assert_eq!(report.recovered_stripes, 3);
    assert_eq!(report.skipped_corrupt, 1);

    let pool = PoolEngine::open_with_options(
        &f.roots,
        PoolOpenOptions {
            meta_dir_override: Some(restored),
            ..Default::default()
        },
    )
    .unwrap();
    check(&pool, "old", &old, small_bytes);
    assert!(matches!(pool.stat_path("backed"), Err(PoolError::NotFound)));
    check(&pool, "renamed", &backed, &vec![9; STRIPE]);
    check(&pool, "new/small", &small, small_bytes);
    check(&pool, "new/large", &large, &large_data);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn merges_files_and_newer_pack_entries_after_the_latest_valid_backup() {
    backup_and_later_frames(false);
}

#[test]
fn restores_masked_backups_packs_and_stripes() {
    backup_and_later_frames(true);
}

// Losing the SSD drops files that remained on the hot tier and preserves drained files.
#[test]
fn drops_ssd_only_hot_files_and_keeps_drained_data_after_ssd_loss() {
    for masked in [false, true] {
        let f = Fixture::new(2, masked, CacheMode::WriteBack);
        let pool = f.open();
        pool.create_dir("dir", 0).unwrap();
        let packed = write(&pool, "dir/packed", b"on the USB pack");
        f.wait_packed(packed.id, 0);
        pool.shutdown_with_mode(false).unwrap();

        let pool = PoolEngine::open_with_options(
            &f.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..Default::default()
            },
        )
        .unwrap();
        let empty = pool.create_file("dir/empty", 0).unwrap();
        let lost_tail = write(&pool, "dir/lost.db", b"only on the SSD");
        let lost_stage = write(&pool, "dir/hot.db", &vec![0x19; STRIPE]);
        assert_eq!(lost_stage.tier, FileTier::HotRule);
        let data = vec![0x42; 2 * STRIPE + 17];
        let prefix = write(&pool, "dir/partial", &data);
        pool.shutdown().unwrap();

        let db = Connection::open(f.meta.join("meta.db")).unwrap();
        let packed_count: u64 = db
            .query_row(
                "SELECT count(*) FROM small_pack_entries WHERE file_id = ?1",
                [lost_tail.id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(packed_count, 0);
        drop(db);
        fs::remove_dir_all(&f.meta).unwrap();

        let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
        assert!(report.used_backup_gen.is_some());
        assert_eq!(report.unrecoverable_files, 2);
        assert_eq!(report.recovered_files, 3);

        let pool = f.open();
        assert!(matches!(
            pool.stat_path("dir/lost.db"),
            Err(PoolError::NotFound)
        ));
        assert!(matches!(
            pool.stat_path("dir/hot.db"),
            Err(PoolError::NotFound)
        ));
        check(&pool, "dir/empty", &empty, b"");
        check(&pool, "dir/packed", &packed, b"on the USB pack");
        check(&pool, "dir/partial", &prefix, &data);
        pool.shutdown_with_mode(false).unwrap();
    }
}

fn scan_without_backup(masked: bool) {
    let f = Fixture::new(2, masked, CacheMode::WriteThrough);
    let pool = f.open();
    pool.create_dir("dir", 0).unwrap();
    pool.create_dir("dir/nested", 0).unwrap();
    let small_data = b"recover me from the pack";
    let small = write(&pool, "dir/nested/small.txt", small_data);
    f.wait_packed(small.id, 0);
    let large_data = sparse_data();
    let large = write(&pool, "dir/nested/large.bin", &large_data);
    pool.shutdown().unwrap();

    f.discard_backup();
    fs::remove_file(f.meta.join("meta.db")).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
    assert_eq!(report.used_backup_gen, None);
    assert_eq!(report.recovered_files, 2);
    assert_eq!(report.recovered_packs, 1);
    assert_eq!(report.recovered_stripes, 2);
    assert_eq!(report.skipped_corrupt, 0);
    let db = Connection::open(f.meta.join("meta.db")).unwrap();
    let zero: (u8, u64, u64) = db.query_row(
        "SELECT codec, disk_offset, stored_len FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 1",
        [large.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    assert_eq!(zero, (3, 0, 0));
    drop(db);

    let pool = f.open();
    check(&pool, "dir/nested/small.txt", &small, small_data);
    check(&pool, "dir/nested/large.bin", &large, &large_data);
    let new = pool.create_file("dir/new", 0).unwrap();
    assert!(new.id > small.id.max(large.id));
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn scans_member_paths_and_sparse_stripes_without_metadata() {
    scan_without_backup(false);
}

#[test]
fn scans_masked_packs_and_stripes_without_metadata() {
    scan_without_backup(true);
}

#[test]
fn keeps_latest_stripes_through_compaction_and_member_evacuation() {
    let mut f = Fixture::new(1, true, CacheMode::WriteThrough);
    let pool = f.open();
    let mut data = vec![0x1a; 300 * STRIPE];
    let original = write(&pool, "overwritten", &data);
    let shard = shard_path(&f.roots[0], original.id);
    let initial_len = fs::metadata(&shard).unwrap().len();

    // Cross the stale-byte threshold and exercise compaction before moving the shard.
    data[..280 * STRIPE].fill(0x92);
    pool.write_at(original.id, 0, &data[..280 * STRIPE])
        .unwrap();
    pool.drain_cache().unwrap();
    let after_compact = fs::metadata(&shard).unwrap().len();
    assert!(after_compact < initial_len + 100 * STRIPE as u64);
    // A subsequent overwrite leaves two physical generations for the same stripe.
    data[..STRIPE].fill(0x54);
    pool.write_at(original.id, 0, &data[..STRIPE]).unwrap();
    pool.shutdown().unwrap();

    f.discard_backup();
    let intermediate_meta = f.dir.path().join("before-move");
    let report = rebuild_meta_from_members(&f.roots, &intermediate_meta, false).unwrap();
    assert_eq!(report.recovered_stripes, 300);
    let recovery = PoolEngine::open_with_options(
        &f.roots,
        PoolOpenOptions {
            meta_dir_override: Some(intermediate_meta),
            ..Default::default()
        },
    )
    .unwrap();
    check(&recovery, "overwritten", &original, &data);
    recovery.shutdown_with_mode(false).unwrap();

    let destination = f.dir.path().join("other");
    PoolEngine::add_member(&f.meta, &f.roots, &destination, false).unwrap();
    f.roots.push(destination);
    PoolEngine::remove_member(&f.meta, &f.roots, MemberTarget::Id(0), |_| {}).unwrap();
    f.roots.remove(0);
    let moved = fs::read(shard_path(&f.roots[0], original.id)).unwrap();
    assert_eq!(&moved[..8], b"USBSHDR1");
    let hint_len = u32::from_le_bytes(moved[12..16].try_into().unwrap()) as usize;
    assert_eq!(&moved[hint_len..hint_len + 8], b"USBSTRP1");

    f.discard_backup();
    fs::remove_file(f.meta.join("meta.db")).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
    assert_eq!(report.recovered_stripes, 300);
    assert_eq!(report.skipped_corrupt, 0);
    let pool = f.open();
    check(&pool, "overwritten", &original, &data);
    assert_eq!(pool.member_ids().collect::<Vec<_>>(), [1]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn protects_existing_metadata_unless_forced() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    let pool = f.open();
    let data = vec![0x11; STRIPE];
    let original = write(&pool, "large", &data);
    pool.shutdown().unwrap();
    let db = f.meta.join("meta.db");
    let before = fs::read(&db).unwrap();
    assert!(matches!(
        rebuild_meta_from_members(&f.roots, &f.meta, false),
        Err(PoolError::AlreadyExists)
    ));
    assert_eq!(fs::read(&db).unwrap(), before);

    fs::write(db, b"broken database").unwrap();
    assert!(rebuild_meta_from_members(&f.roots, &f.meta, true)
        .unwrap()
        .used_backup_gen
        .is_some());
    let pool = f.open();
    check(&pool, "large", &original, &data);
    pool.shutdown_with_mode(false).unwrap();
}

// P-05: a failed late member preparation must not leave meta.db behind and
// block a force retry with the same metadata directory after the member is repaired.
#[cfg(windows)]
#[test]
fn failed_late_member_preparation_can_be_retried_with_force() {
    use std::process::Command;

    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("usb0"), dir.path().join("usb1")];
    for root in &roots {
        fs::create_dir_all(root).unwrap();
    }
    let meta = dir.path().join("ssd");

    // Deny directory creation while leaving preflight reads available. The
    // second root therefore fails in prepare_root after the first root is ready.
    let denied = Command::new("icacls")
        .args([
            roots[1].as_os_str(),
            std::ffi::OsStr::new("/deny"),
            std::ffi::OsStr::new("*S-1-1-0:(AD)"),
        ])
        .status()
        .unwrap();
    assert!(
        denied.success(),
        "could not set the test ACL on the second member"
    );
    let failed = PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            reserve_percent: 0,
            ..Default::default()
        },
    );
    let restored_acl = Command::new("icacls")
        .args([
            roots[1].as_os_str(),
            std::ffi::OsStr::new("/remove:d"),
            std::ffi::OsStr::new("*S-1-1-0"),
        ])
        .status()
        .unwrap();
    assert!(restored_acl.success(), "could not restore the test ACL");

    assert!(failed.is_err());
    assert!(
        roots[0].join("data").is_dir(),
        "the first root should have been prepared"
    );
    assert!(
        !roots[1].join("data").exists(),
        "the denied root must remain unprepared"
    );
    assert!(
        !meta.join("meta.db").exists(),
        "failed preparation must not publish metadata"
    );

    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            reserve_percent: 0,
            force: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(meta.join("meta.db").is_file());
}

// P-05: force initialization may replace metadata owned by its member roots,
// but must preserve a populated metadata directory belonging to another pool.
#[test]
fn force_init_does_not_replace_another_pools_populated_metadata() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    let pool = f.open();
    let data = vec![0x6d; STRIPE];
    let original = write(&pool, "keep.bin", &data);
    pool.shutdown().unwrap();
    let db = f.meta.join("meta.db");
    let before = fs::read(&db).unwrap();

    let other_roots = [f.dir.path().join("unrelated-usb")];
    assert!(matches!(
        PoolEngine::init(
            &other_roots,
            PoolInitOptions {
                meta_dir: Some(f.meta.clone()),
                stripe_size: STRIPE,
                reserve_percent: 0,
                force: true,
                ..Default::default()
            }
        ),
        Err(PoolError::AlreadyExists)
    ));
    assert_eq!(fs::read(&db).unwrap(), before);

    let pool = f.open();
    check(&pool, "keep.bin", &original, &data);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn raid0_rebuild_reports_missing_data_and_preserves_sparse_stripes() {
    let f = Fixture::new(2, true, CacheMode::WriteThrough);
    let pool = f.open();
    // Each two-stripe write uses both hubs regardless of measured USB latency.
    pool.set_member_hub_groups([(0, 0), (1, 1)].into());
    let data: Vec<_> = (0..6 * STRIPE)
        .map(|idx| (idx / STRIPE + 1) as u8)
        .collect();
    let original = write(&pool, "partial", &data);
    let sparse = write(&pool, "sparse", &vec![0; 6 * STRIPE]);
    pool.shutdown().unwrap();
    let restored = f.dir.path().join("restored");
    let members = &f.roots[..1];
    let report = rebuild_meta_from_members(members, &restored, false).unwrap();
    assert_eq!(report.missing_members, [1]);
    assert_eq!(report.recovered_files, 1);
    assert_eq!(report.partial_files, 1);
    assert_eq!(report.lost_bytes, 3 * STRIPE as u64);
    assert_eq!(report.lost_ranges.len(), 3);
    let pool = PoolEngine::open_with_options(
        members,
        PoolOpenOptions {
            meta_dir_override: Some(restored.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let mut buf = vec![1; data.len()];
    assert_eq!(pool.read_at(sparse.id, 0, &mut buf).unwrap(), buf.len());
    assert!(buf.iter().all(|&byte| byte == 0));
    assert_eq!(pool.scrub_with_repair(false).unwrap().errors.len(), 3);
    for offset in (0..data.len()).step_by(STRIPE) {
        let result = pool.read_at(original.id, offset as u64, &mut buf[..STRIPE]);
        if report.lost_ranges.iter().any(|r| r.offset == offset as u64) {
            assert!(matches!(result, Err(PoolError::InvalidPoolState(_))));
        } else {
            assert_eq!(result.unwrap(), STRIPE);
            assert_eq!(buf[..STRIPE], data[offset..offset + STRIPE]);
        }
    }
    let lost = &report.lost_ranges[0];
    pool.write_at(original.id, lost.offset, &vec![7; STRIPE])
        .unwrap();
    assert_eq!(
        pool.read_at(original.id, lost.offset, &mut buf[..STRIPE])
            .unwrap(),
        STRIPE
    );
    assert!(buf[..STRIPE].iter().all(|&byte| byte == 7));
    pool.delete_path("partial").unwrap();
    assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
    pool.shutdown().unwrap();
}

#[test]
fn raid5_rebuild_without_a_backup_regenerates_parity_for_each_member_loss() {
    let f = Fixture::with_raid(2, true, CacheMode::WriteThrough, RaidMode::Raid5);
    let pool = f.open();
    let data: Vec<_> = (0..6 * STRIPE).map(|idx| (idx % 241 + 1) as u8).collect();
    let file = write(&pool, "protected", &data);
    pool.shutdown().unwrap();
    f.discard_backup();
    let restored = f.dir.path().join("restored");
    let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
    assert_eq!(report.used_backup_gen, None);
    assert_eq!(report.unprotected_stripes, 0);
    assert_eq!(report.regenerated_parity_groups, 6);
    for root in &f.roots {
        let degraded = PoolEngine::open_degraded(
            &[root.clone()],
            PoolOpenOptions {
                meta_dir_override: Some(restored.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        check(&degraded, "protected", &file, &data);
        degraded.shutdown().unwrap();
    }
}

#[test]
fn truncated_latest_stripe_does_not_recover_an_old_overwrite() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    let pool = f.open();
    let file = write(&pool, "data", &vec![3; 2 * STRIPE]);
    pool.write_at(file.id, STRIPE as u64, &vec![8; STRIPE])
        .unwrap();
    pool.shutdown().unwrap();
    let shard = shard_path(&f.roots[0], file.id);
    let shard = fs::OpenOptions::new().write(true).open(shard).unwrap();
    shard.set_len(shard.metadata().unwrap().len() - 1).unwrap();
    drop(shard);

    let restored = f.dir.path().join("restored");
    let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
    assert_eq!(report.recovered_files, 0);
    assert_eq!(report.partial_files, 1);
    assert_eq!(report.lost_bytes, STRIPE as u64);
    assert_eq!(report.lost_ranges[0].offset, STRIPE as u64);
    let pool = PoolEngine::open_with_options(
        &f.roots,
        PoolOpenOptions {
            meta_dir_override: Some(restored),
            ..Default::default()
        },
    )
    .unwrap();
    let mut bytes = vec![0; STRIPE];
    assert_eq!(pool.read_at(file.id, 0, &mut bytes).unwrap(), STRIPE);
    assert!(bytes.iter().all(|&byte| byte == 3));
    assert!(matches!(
        pool.read_at(file.id, STRIPE as u64, &mut bytes),
        Err(PoolError::InvalidPoolState(_))
    ));
    pool.set_file_size(file.id, STRIPE as u64 + 19).unwrap();
    let report = pool.scrub_with_repair(false).unwrap();
    assert!(report.errors[0].ends_with("4096..4115"));
    pool.set_file_size(file.id, STRIPE as u64).unwrap();
    assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
    pool.shutdown().unwrap();
}

// M-02/P-06: rebuild must retain the original size and report an SSD-only lost
// tail; partial repair is rejected, while replacing the complete tail is
// readable from the dirty tail cache before flush and from disk after flush.
#[test]
fn rebuild_reports_lost_tail_and_allows_only_a_complete_repair() {
    let f = Fixture::new(1, false, CacheMode::WriteBack);
    let open_hot = || {
        PoolEngine::open_with_options(
            &f.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(10),
                auto_tier_enabled_override: Some(true),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let pool = open_hot();
    let mut data = vec![0x31; STRIPE + 37];
    data[STRIPE..].copy_from_slice(&[0x74; 37]);
    let original = pool.create_file("tail.bin", 0).unwrap();
    pool.write_at(original.id, 0, &data[..STRIPE]).unwrap();
    pool.flush_file(original.id).unwrap();
    pool.drain_cache().unwrap();
    pool.rename("tail.bin", "tail.db", false).unwrap();
    pool.write_at(original.id, STRIPE as u64, &data[STRIPE..])
        .unwrap();
    pool.flush_file(original.id).unwrap();
    let original = pool.stat_id(original.id).unwrap();
    assert_eq!(original.size, data.len() as u64);
    assert_eq!(original.tier, FileTier::HotRule);
    pool.shutdown().unwrap();

    let db = Connection::open(f.meta.join("meta.db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM small_pack_entries WHERE file_id = ?1",
            [original.id],
            |row| row.get::<_, u64>(0),
        )
        .unwrap(),
        0
    );
    drop(db);

    fs::remove_dir_all(&f.meta).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
    assert_eq!(report.partial_files, 1, "{report:?}");
    assert_eq!(report.recovered_files, 0);
    assert_eq!(report.unrecoverable_files, 0);
    assert_eq!(report.lost_bytes, 37);
    assert_eq!(report.lost_ranges.len(), 1);
    assert_eq!(report.lost_ranges[0].file_id, original.id);
    assert_eq!(report.lost_ranges[0].offset, STRIPE as u64);
    assert_eq!(report.lost_ranges[0].len, 37);

    let pool = open_hot();
    assert_eq!(pool.stat_id(original.id).unwrap().size, data.len() as u64);
    let mut first = vec![0; STRIPE];
    assert_eq!(pool.read_at(original.id, 0, &mut first).unwrap(), STRIPE);
    assert_eq!(first, data[..STRIPE]);
    let mut tail = vec![0; 37];
    assert!(matches!(
        pool.read_at(original.id, STRIPE as u64, &mut tail),
        Err(PoolError::InvalidPoolState(_))
    ));
    assert!(matches!(
        pool.write_at(original.id, STRIPE as u64, b"partial"),
        Err(PoolError::InvalidPoolState(_))
    ));
    assert_eq!(pool.stat_id(original.id).unwrap().size, data.len() as u64);

    let repaired_tail = vec![0xa7; 37];
    assert_eq!(
        pool.write_at(original.id, STRIPE as u64, &repaired_tail)
            .unwrap(),
        repaired_tail.len()
    );
    assert_eq!(
        pool.read_at(original.id, STRIPE as u64, &mut tail).unwrap(),
        repaired_tail.len()
    );
    assert_eq!(tail, repaired_tail);

    pool.flush_file(original.id).unwrap();
    tail.fill(0);
    assert_eq!(
        pool.read_at(original.id, STRIPE as u64, &mut tail).unwrap(),
        repaired_tail.len()
    );
    assert_eq!(tail, repaired_tail);
    assert_eq!(pool.stat_id(original.id).unwrap().size, data.len() as u64);
    pool.shutdown_with_mode(false).unwrap();
}

// M-02/P-06: when the stage cache is disabled, whole-tail repair must publish
// through the normal small-pack path and remain readable after that flush.
#[test]
fn stage_disabled_tail_repair_is_readable_after_pack_publication() {
    let f =
        Fixture::with_stage_capacity(1, false, CacheMode::WriteThrough, RaidMode::Raid0, Some(0));
    let pool = f.open();
    let data = vec![0x28; STRIPE + 29];
    let original = pool.create_file("normal-tail.bin", 0).unwrap();
    pool.write_at(original.id, 0, &data[..STRIPE]).unwrap();
    pool.flush_file(original.id).unwrap();
    pool.note_file_opened(original.id);
    pool.write_at(original.id, STRIPE as u64, &data[STRIPE..])
        .unwrap();
    pool.shutdown_with_mode(false).unwrap();
    let members = [(0, f.roots[0].clone())];
    usbpool_core::meta_backup::backup_meta_online_to_members(&f.meta, &members, None)
        .unwrap()
        .unwrap();

    let db = Connection::open(f.meta.join("meta.db")).unwrap();
    let packed: u64 = db
        .query_row(
            "SELECT count(*) FROM small_pack_entries WHERE file_id = ?1",
            [original.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        packed, 0,
        "shutdown must leave the Normal tail on SSD for rebuild"
    );
    drop(db);

    fs::remove_dir_all(&f.meta).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
    assert_eq!(report.partial_files, 1, "{report:?}");
    assert_eq!(report.lost_bytes, 29);
    assert_eq!(report.lost_ranges[0].offset, STRIPE as u64);
    assert_eq!(report.lost_ranges[0].len, 29);

    let pool = f.open();
    assert_eq!(pool.stat_id(original.id).unwrap().tier, FileTier::Normal);
    assert_eq!(
        pool.stat_id(original.id).unwrap().size,
        (STRIPE + 29) as u64
    );
    let repaired_tail = vec![0xc4; 29];
    pool.write_at(original.id, STRIPE as u64, &repaired_tail)
        .unwrap();
    let mut tail = vec![0; repaired_tail.len()];
    assert_eq!(
        pool.read_at(original.id, STRIPE as u64, &mut tail).unwrap(),
        repaired_tail.len()
    );
    assert_eq!(tail, repaired_tail);

    pool.flush_file(original.id).unwrap();
    let packed: u64 = Connection::open(f.meta.join("meta.db"))
        .unwrap()
        .query_row(
            "SELECT count(*) FROM small_pack_entries WHERE file_id = ?1",
            [original.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        packed, 1,
        "stage-disabled flush must publish the tail in a pack"
    );
    tail.fill(0);
    assert_eq!(
        pool.read_at(original.id, STRIPE as u64, &mut tail).unwrap(),
        repaired_tail.len()
    );
    assert_eq!(tail, repaired_tail);
    assert_eq!(
        pool.stat_id(original.id).unwrap().size,
        (STRIPE + 29) as u64
    );
    pool.shutdown_with_mode(false).unwrap();
}

// P-06: when a lost range spans two stripes, repairing the first dirty stripe
// must not make reads from the still-lost second stripe appear successful.
#[test]
fn repairing_first_stripe_does_not_hide_later_stripe_in_same_lost_range() {
    let f = Fixture::new(1, false, CacheMode::WriteBack);
    let pool = f.open();
    let data: Vec<_> = (0..3 * STRIPE)
        .map(|idx| (idx / STRIPE + 1) as u8)
        .collect();
    let original = write(&pool, "wide-loss.bin", &data);
    pool.shutdown().unwrap();

    let db = Connection::open(f.meta.join("meta.db")).unwrap();
    let (disk, payload_offset): (usize, u64) = db
        .query_row(
            "SELECT disk_idx, disk_offset FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 1",
            [original.id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    drop(db);
    let shard = shard_path(&f.roots[disk], original.id);
    fs::OpenOptions::new()
        .write(true)
        .open(&shard)
        .unwrap()
        .set_len(payload_offset - 44)
        .unwrap();

    let restored = f.dir.path().join("restored-wide-loss");
    let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
    assert_eq!(report.partial_files, 1);
    assert_eq!(report.lost_bytes, 2 * STRIPE as u64);
    assert_eq!(report.lost_ranges.len(), 2);

    // Rebuild records individual unreadable stripes; coalesce those adjacent
    // records to exercise the supported multi-stripe lost-range shape.
    let db = Connection::open(restored.join("meta.db")).unwrap();
    db.execute("DELETE FROM lost_ranges WHERE file_id = ?1", [original.id])
        .unwrap();
    db.execute(
        "INSERT INTO lost_ranges (file_id, offset, len) VALUES (?1, ?2, ?3)",
        rusqlite::params![original.id, STRIPE as u64, 2 * STRIPE as u64],
    )
    .unwrap();
    drop(db);

    let pool = PoolEngine::open_with_options(
        &f.roots,
        PoolOpenOptions {
            meta_dir_override: Some(restored),
            destage_grace_ms: Some(60_000),
            auto_tier_enabled_override: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    let repaired_first = vec![0x9b; STRIPE];
    assert_eq!(
        pool.write_at(original.id, STRIPE as u64, &repaired_first)
            .unwrap(),
        STRIPE
    );
    assert_eq!(pool.stats().ram_dirty_stripes, 1);
    let mut first = vec![0; STRIPE];
    assert_eq!(
        pool.read_at(original.id, STRIPE as u64, &mut first)
            .unwrap(),
        STRIPE
    );
    assert_eq!(first, repaired_first);
    let mut second = vec![0; STRIPE];
    assert!(matches!(
        pool.read_at(original.id, 2 * STRIPE as u64, &mut second),
        Err(PoolError::InvalidPoolState(_))
    ));
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn raid5_rebuild_uses_backup_parity_when_a_member_is_missing() {
    let f = Fixture::with_raid(2, false, CacheMode::WriteThrough, RaidMode::Raid5);
    let pool = f.open();
    let data = vec![7; 6 * STRIPE];
    let file = write(&pool, "protected", &data);
    pool.shutdown().unwrap();
    let restored = f.dir.path().join("restored");
    let members = &f.roots[..1];
    let report = rebuild_meta_from_members(members, &restored, false).unwrap();
    assert_eq!(report.missing_members, [1]);
    assert_eq!(report.recovered_files, 1);
    assert_eq!(report.partial_files, 0);
    assert_eq!(report.regenerated_parity_groups, 0);
    let pool = PoolEngine::open_degraded(
        members,
        PoolOpenOptions {
            meta_dir_override: Some(restored),
            ..Default::default()
        },
    )
    .unwrap();
    check(&pool, "protected", &file, &data);
    pool.shutdown().unwrap();
}
