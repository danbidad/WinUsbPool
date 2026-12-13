use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::io::shard_path;
use usbpool_core::{
    rebuild_meta_from_members, rebuild_meta_with_options, restore_preserved_meta_backup, CacheMode,
    CompressionCodec, FileEntry, FileRecoveryStatus, FileTier, LostRangeKind, MemberTarget,
    PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode, RebuildOptions,
};

const STRIPE: usize = 4096;

fn directory_snapshot(root: &Path) -> BTreeMap<PathBuf, (std::time::SystemTime, Option<Vec<u8>>)> {
    fn visit(
        root: &Path,
        path: &Path,
        entries: &mut BTreeMap<PathBuf, (std::time::SystemTime, Option<Vec<u8>>)>,
    ) {
        let info = path.metadata().unwrap();
        let bytes = if info.is_dir() {
            None
        } else {
            Some(fs::read(path).unwrap())
        };
        entries.insert(
            path.strip_prefix(root).unwrap().to_owned(),
            (info.modified().unwrap(), bytes),
        );
        if info.is_dir() {
            for child in fs::read_dir(path).unwrap() {
                visit(root, &child.unwrap().path(), entries);
            }
        }
    }
    let mut entries = BTreeMap::new();
    visit(root, root, &mut entries);
    entries
}

fn directory_bytes(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    directory_snapshot(root)
        .into_iter()
        .map(|(path, (_, bytes))| (path, bytes))
        .collect()
}

fn preservation_manifest(root: &Path) -> serde_json::Value {
    serde_json::from_slice(&fs::read(root.join("preservation.json")).unwrap()).unwrap()
}

fn leave_wal(meta: &Path, sql: &str) {
    let conn = Connection::open(meta.join("meta.db")).unwrap();
    conn.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    conn.execute_batch(sql).unwrap();
    conn.close().unwrap();
    assert!(meta.join("meta.db-wal").metadata().unwrap().len() > 32);
}

#[test]
fn streams_large_backups_with_and_without_masking_and_skips_a_truncated_generation() {
    for masked in [false, true] {
        let f = Fixture::new(1, masked, CacheMode::WriteThrough);
        let pool = f.open();
        for id in 0..512 {
            pool.create_file(&format!("file-{id:04}"), 0).unwrap();
        }
        let mask = pool
            .manifest()
            .payload_mask_key
            .as_deref()
            .map(usbpool_core::PayloadMask::from_hex)
            .transpose()
            .unwrap();
        let conn = Connection::open(f.meta.join("meta.db")).unwrap();
        conn.execute_batch(
            "CREATE TABLE payload (bytes BLOB); INSERT INTO payload VALUES (randomblob(524288));",
        )
        .unwrap();
        drop(conn);
        pool.shutdown().unwrap();

        let backups = f.roots[0].join("meta_backups");
        let good = fs::read_dir(&backups)
            .unwrap()
            .map(|item| item.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("meta_")
            })
            .max()
            .unwrap();
        let filename = good.file_name().unwrap().to_str().unwrap();
        let gen = u64::from_str_radix(&filename[5..21], 16).unwrap();
        let mut truncated = fs::read(&good).unwrap();
        assert!(truncated.len() > 512 * 1024);
        truncated.truncate(truncated.len() - 43);
        if let Some(mask) = mask {
            // Translate the nonce from the valid backup generation to its truncated successor.
            mask.apply(5, gen, 0, 0, &mut truncated);
            mask.apply(5, gen + 1, 0, 0, &mut truncated);
        }
        fs::write(
            backups.join(format!("meta_{:016x}.db.zst", gen + 1)),
            truncated,
        )
        .unwrap();
        let restored = f.dir.path().join("large-restored");
        let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
        assert_eq!(report.used_backup_gen, Some(gen));
        assert_eq!(report.skipped_corrupt, 1);
        assert_eq!(report.recovered_files, 512);
        assert!(report.estimated_meta_bytes > 512 * 1024);
        let db = Connection::open(restored.join("meta.db")).unwrap();
        let len: u64 = db
            .query_row("SELECT length(bytes) FROM payload", [], |row| row.get(0))
            .unwrap();
        assert_eq!(len, 512 * 1024);
        assert!(fs::read_dir(restored).unwrap().all(|item| !item
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".rebuild-")));
    }
}

#[test]
fn preview_regenerates_no_parity_and_leaves_all_source_artifacts_byte_exact() {
    let f = Fixture::with_raid(2, true, CacheMode::WriteThrough, RaidMode::Raid5);
    let pool = f.open();
    write(&pool, "protected.bin", &vec![43; 6 * STRIPE]);
    pool.shutdown().unwrap();
    f.discard_backup();
    for root in &f.roots {
        let parity = root.join("data/parity.par");
        if parity.exists() {
            fs::remove_file(parity).unwrap();
        }
    }
    leave_wal(
        &f.meta,
        "CREATE TABLE wal_only (v INTEGER); INSERT INTO wal_only VALUES (42);",
    );
    for name in ["stage", "tails"] {
        fs::create_dir_all(f.meta.join(name)).unwrap();
        fs::write(f.meta.join(name).join("keep"), name).unwrap();
    }
    let paths: Vec<_> = std::iter::once(&f.meta).chain(&f.roots).collect();
    let before: Vec<_> = paths.iter().map(|path| directory_snapshot(path)).collect();
    let options = RebuildOptions {
        dry_run: true,
        force: false,
    };
    let preview = rebuild_meta_with_options(&f.roots, &f.meta, options.clone()).unwrap();
    assert!(
        preview.dry_run && preview.estimated_meta_bytes > 0 && preview.estimated_parity_bytes > 0
    );
    assert_eq!(preview.preserved_backup_dir, None);
    assert_eq!(
        before,
        paths
            .iter()
            .map(|path| directory_snapshot(path))
            .collect::<Vec<_>>()
    );
    let absent = f.dir.path().join("absent").join("ssd");
    rebuild_meta_with_options(&f.roots, &absent, options).unwrap();
    assert!(!absent.parent().unwrap().exists());

    let mut applied = rebuild_meta_from_members(&f.roots, &f.meta, true).unwrap();
    assert_eq!(applied.regenerated_parity_groups, 6);
    assert_eq!(
        applied.estimated_parity_bytes,
        preview.estimated_parity_bytes
    );
    assert!(applied.preserved_backup_dir.take().is_some());
    applied.dry_run = true;
    applied.estimated_meta_bytes = preview.estimated_meta_bytes;
    assert_eq!(preview, applied);
}

#[test]
fn forced_rebuild_preserves_wal_stage_and_tail_and_restores_the_original_pool() {
    let (f, file) = writeback_recovery_fixture(2, STRIPE, 1);
    let mut expected = vec![11; STRIPE];
    expected.extend(vec![22; STRIPE]);
    expected.extend(b"local tail");
    let pool = open_recovery_pool(&f, &f.meta);
    pool.write_at(file.id, (2 * STRIPE) as u64, b"local tail")
        .unwrap();
    pool.flush_file(file.id).unwrap();
    let file = pool.stat_id(file.id).unwrap();
    pool.shutdown().unwrap();
    assert!(fs::read_dir(f.meta.join("stage")).unwrap().next().is_some());
    assert!(fs::read_dir(f.meta.join("tails")).unwrap().next().is_some());
    leave_wal(
        &f.meta,
        "CREATE TABLE wal_only (v INTEGER); INSERT INTO wal_only VALUES (42);",
    );
    let stage = directory_snapshot(&f.meta.join("stage"));
    let tails = directory_snapshot(&f.meta.join("tails"));

    let first = rebuild_meta_from_members(&f.roots, &f.meta, true)
        .unwrap()
        .preserved_backup_dir
        .unwrap();
    let manifest = preservation_manifest(&first);
    assert_eq!(manifest["version"], 2);
    assert_eq!(manifest["mode"], "sqlite_snapshot");
    let pool_id = usbpool_core::inspect_meta_dir(&f.meta).unwrap().pool_id;
    assert_eq!(manifest["pool_id"], pool_id);
    assert!(!first.join("meta.db-wal").exists());
    let second = rebuild_meta_from_members(&f.roots, &f.meta, true)
        .unwrap()
        .preserved_backup_dir
        .unwrap();
    assert_ne!(first, second);
    assert!(!second.join("rebuild_backups").exists());
    assert_eq!(fs::read_dir(first.parent().unwrap()).unwrap().count(), 2);

    fs::write(f.meta.join("meta.db-wal"), b"stale replacement WAL").unwrap();
    fs::write(f.meta.join("meta.db-shm"), b"stale replacement SHM").unwrap();
    fs::remove_dir_all(f.meta.join("stage")).unwrap();
    fs::remove_dir_all(f.meta.join("tails")).unwrap();
    restore_preserved_meta_backup(&first, &f.meta).unwrap();
    assert!(!f.meta.join("meta.db-wal").exists());
    assert!(!f.meta.join("meta.db-shm").exists());
    for (name, original) in [("stage", stage), ("tails", tails)] {
        let bytes = |entries: BTreeMap<_, (_, _)>| {
            entries
                .into_iter()
                .map(|(path, (_, bytes))| (path, bytes))
                .collect::<BTreeMap<_, _>>()
        };
        assert_eq!(
            bytes(directory_snapshot(&f.meta.join(name))),
            bytes(original)
        );
    }
    let db = Connection::open(f.meta.join("meta.db")).unwrap();
    assert_eq!(
        db.query_row("SELECT v FROM wal_only", [], |row| row.get::<_, u64>(0))
            .unwrap(),
        42
    );
    drop(db);
    let pool = open_recovery_pool(&f, &f.meta);
    check(&pool, "x.db", &file, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn forced_rebuild_preserves_and_can_restore_corrupt_metadata_as_raw_files() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    let pool = f.open();
    let data = vec![82; 2 * STRIPE];
    let file = write(&pool, "file.bin", &data);
    pool.shutdown().unwrap();
    let originals = [
        ("meta.db", b"broken database".as_slice()),
        ("meta.db-wal", b"old WAL"),
        ("meta.db-shm", b"old SHM"),
        ("meta.db-journal", b"old journal"),
    ];
    for (name, bytes) in originals {
        fs::write(f.meta.join(name), bytes).unwrap();
    }
    let backup = rebuild_meta_from_members(&f.roots, &f.meta, true)
        .unwrap()
        .preserved_backup_dir
        .unwrap();
    let manifest = preservation_manifest(&backup);
    assert_eq!(manifest["version"], 2);
    assert_eq!(manifest["mode"], "raw_corrupt_files");
    assert!(manifest["pool_id"].is_null());
    for (name, bytes) in originals {
        assert_eq!(fs::read(backup.join(name)).unwrap(), bytes);
    }
    let pool = f.open();
    check(&pool, "file.bin", &file, &data);
    pool.shutdown_with_mode(false).unwrap();
    let missing = backup.join("meta.db-wal");
    fs::remove_file(&missing).unwrap();
    let before = directory_bytes(&f.meta);
    assert!(restore_preserved_meta_backup(&backup, &f.meta).is_err());
    assert_eq!(directory_bytes(&f.meta), before);
    fs::write(missing, b"old WAL").unwrap();
    restore_preserved_meta_backup(&backup, &f.meta).unwrap();
    for (name, bytes) in originals {
        assert_eq!(fs::read(f.meta.join(name)).unwrap(), bytes);
    }
}

#[test]
fn restore_rejects_incomplete_or_damaged_v2_backups_without_changing_target() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    f.open().shutdown().unwrap();
    fs::create_dir_all(f.meta.join("stage/nested")).unwrap();
    fs::write(f.meta.join("stage/nested/cache"), b"abc").unwrap();
    let backup = rebuild_meta_from_members(&f.roots, &f.meta, true)
        .unwrap()
        .preserved_backup_dir
        .unwrap();
    let manifest = preservation_manifest(&backup);
    assert!(manifest["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry
            == &serde_json::json!({
                "rel_path": "stage/nested/cache", "kind": "file", "size": 3,
                "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
            })));

    // Use a separate target with no pre-existing rebuild lock.
    let target = Fixture::new(1, false, CacheMode::WriteThrough);
    target.open().shutdown().unwrap();
    fs::create_dir_all(target.meta.join("stage")).unwrap();
    fs::write(target.meta.join("stage/keep"), b"destination cache").unwrap();
    fs::write(target.meta.join("meta.db-wal"), b"destination WAL").unwrap();
    let assert_rejected = || {
        let before = directory_bytes(&target.meta);
        assert!(restore_preserved_meta_backup(&backup, &target.meta).is_err());
        assert_eq!(directory_bytes(&target.meta), before);
    };
    for name in ["meta.db", "stage/nested/cache"] {
        let path = backup.join(name);
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        assert_rejected();
        fs::write(path, bytes).unwrap();
    }
    let cache = backup.join("stage/nested/cache");
    for damage in [b"ab".as_slice(), b"abd"] {
        fs::write(&cache, damage).unwrap();
        assert_rejected();
    }
    fs::write(&cache, b"abc").unwrap();
    let manifest_path = backup.join("preservation.json");
    fs::write(&manifest_path, b"{\"version\":2,\"mode\":").unwrap();
    assert_rejected();
    let mut wrong_pool_id = manifest;
    wrong_pool_id["pool_id"] = serde_json::json!("foreign-metadata-id");
    fs::write(manifest_path, serde_json::to_vec(&wrong_pool_id).unwrap()).unwrap();
    assert_rejected();
}

#[test]
fn legacy_snapshot_requires_an_intact_database_before_restore() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    f.open().shutdown().unwrap();
    let backup = f.dir.path().join("legacy-backup");
    fs::create_dir(&backup).unwrap();
    fs::write(
        backup.join("preservation.json"),
        r#"{"mode":"sqlite_snapshot"}"#,
    )
    .unwrap();
    fs::create_dir_all(backup.join("tails")).unwrap();
    fs::write(backup.join("tails/marker"), b"legacy tail").unwrap();
    let before = directory_bytes(&f.meta);
    assert!(restore_preserved_meta_backup(&backup, &f.meta).is_err());
    assert_eq!(directory_bytes(&f.meta), before);
    fs::write(backup.join("meta.db"), b"broken SQLite").unwrap();
    assert!(restore_preserved_meta_backup(&backup, &f.meta).is_err());
    assert_eq!(directory_bytes(&f.meta), before);
    fs::copy(f.meta.join("meta.db"), backup.join("meta.db")).unwrap();
    restore_preserved_meta_backup(&backup, &f.meta).unwrap();
    assert_eq!(
        fs::read(f.meta.join("tails/marker")).unwrap(),
        b"legacy tail"
    );
}

#[test]
fn force_and_preview_reject_a_foreign_pool_without_changing_the_target() {
    let a = Fixture::new(1, false, CacheMode::WriteThrough);
    let b = Fixture::new(1, false, CacheMode::WriteThrough);
    a.open().shutdown().unwrap();
    b.open().shutdown().unwrap();
    let expected = usbpool_core::inspect_meta_dir(&a.meta).unwrap().pool_id;
    let foreign = usbpool_core::inspect_meta_dir(&b.meta).unwrap().pool_id;
    fs::create_dir_all(b.meta.join("tails")).unwrap();
    fs::write(b.meta.join("tails/keep"), b"foreign cache").unwrap();

    let assert_conflict = |observed: &str| {
        let before = directory_snapshot(&b.meta);
        for (force, dry_run) in [(true, false), (false, true), (true, true)] {
            let err =
                rebuild_meta_with_options(&a.roots, &b.meta, RebuildOptions { force, dry_run })
                    .unwrap_err();
            assert!(matches!(err, PoolError::MemberMismatch(message)
                if message.contains(&expected)
                    && message.contains(observed)
                    && message.contains(&*b.meta.join("meta.db").to_string_lossy())));
            assert_eq!(directory_snapshot(&b.meta), before);
        }
    };
    assert_conflict(&foreign);
    let wal_id = "pool-id-committed-in-wal";
    leave_wal(
        &b.meta,
        &format!("UPDATE meta_state SET pool_id = '{wal_id}';"),
    );
    assert_conflict(wal_id);
}

#[test]
fn force_and_preview_allow_an_empty_target_or_an_unreadable_pool_id_in_a_corrupt_db() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    f.open().shutdown().unwrap();
    for corrupt in [false, true] {
        let target = f.dir.path().join(if corrupt { "corrupt" } else { "empty" });
        if corrupt {
            fs::create_dir(&target).unwrap();
            fs::write(target.join("meta.db"), b"not a SQLite database").unwrap();
        }
        let before = corrupt.then(|| directory_snapshot(&target));
        let preview = rebuild_meta_with_options(
            &f.roots,
            &target,
            RebuildOptions {
                force: false,
                dry_run: true,
            },
        )
        .unwrap();
        assert!(preview.dry_run);
        assert_eq!(target.exists(), corrupt);
        assert_eq!(corrupt.then(|| directory_snapshot(&target)), before);
        let applied = rebuild_meta_from_members(&f.roots, &target, true).unwrap();
        assert!(target.join("meta.db").is_file());
        assert_eq!(applied.preserved_backup_dir.is_some(), corrupt);
    }
}

#[test]
fn forced_rebuild_aborts_when_the_backup_directory_cannot_be_created() {
    let (f, _) = writeback_recovery_fixture(2, STRIPE, 1);
    leave_wal(&f.meta, "CREATE TABLE wal_only (v INTEGER);");
    fs::create_dir_all(f.meta.join("tails")).unwrap();
    fs::write(f.meta.join("tails/keep"), b"original tail").unwrap();
    fs::write(f.meta.join("rebuild_backups"), b"blocks directory creation").unwrap();
    let before = directory_snapshot(&f.meta);
    assert!(matches!(
        rebuild_meta_from_members(&f.roots, &f.meta, true),
        Err(PoolError::InvalidPoolState(_))
    ));
    let mut after = directory_snapshot(&f.meta);
    let mut before = before;
    // Creating and removing scratch changes the parent directory timestamp.
    before.remove(Path::new(""));
    after.remove(Path::new(""));
    assert_eq!(before, after);
}

fn open_recovery_pool(f: &Fixture, meta: &std::path::Path) -> PoolEngine {
    PoolEngine::open_with_options(
        &f.roots,
        PoolOpenOptions {
            meta_dir_override: Some(meta.to_owned()),
            destage_grace_ms: Some(60_000),
            auto_tier_enabled_override: Some(true),
            ..Default::default()
        },
    )
    .unwrap()
}

fn saved_loss(meta: &std::path::Path, id: u64) -> Vec<(u64, u64)> {
    let db = Connection::open(meta.join("meta.db")).unwrap();
    let mut stmt = db
        .prepare("SELECT offset, len FROM lost_ranges WHERE file_id = ?1 ORDER BY offset")
        .unwrap();
    stmt.query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn dirty_generations(meta: &std::path::Path, id: u64) -> Vec<(u64, u64)> {
    let db = Connection::open(meta.join("meta.db")).unwrap();
    let mut stmt = db.prepare("SELECT stripe_idx, write_gen FROM dirty_stripes WHERE file_id = ?1 ORDER BY stripe_idx").unwrap();
    stmt.query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn writeback_recovery_fixture(
    initial_stripes: usize,
    offset: usize,
    stripes: usize,
) -> (Fixture, FileEntry) {
    let f = Fixture::new(2, false, CacheMode::WriteBack);
    let pool = open_recovery_pool(&f, &f.meta);
    let initial = write(&pool, "x", &vec![11; initial_stripes * STRIPE]);
    pool.drain_cache().unwrap();
    pool.rename("x", "x.db", false).unwrap();
    assert_eq!(
        pool.write_at(initial.id, offset as u64, &vec![22; stripes * STRIPE])
            .unwrap(),
        stripes * STRIPE
    );
    pool.flush_file(initial.id).unwrap();
    let file = pool.stat_id(initial.id).unwrap();
    assert_eq!(file.tier, FileTier::HotRule);
    pool.shutdown().unwrap();
    let dirty = dirty_generations(&f.meta, file.id);
    assert_eq!(dirty.len(), stripes);
    for (i, &(idx, gen)) in dirty.iter().enumerate() {
        assert_eq!(idx as usize, offset / STRIPE + i);
        assert!(gen > 0);
    }
    (f, file)
}

#[test]
fn rebuild_retains_staged_overwrite_and_append_with_ssd() {
    for offset in [STRIPE, 2 * STRIPE] {
        let (f, file) = writeback_recovery_fixture(2, offset, 1);
        let mut expected = vec![11; offset];
        expected.extend(vec![22; STRIPE]);
        let runs = if offset == STRIPE { 2 } else { 1 };
        for _ in 0..runs {
            let report = rebuild_meta_from_members(&f.roots, &f.meta, true).unwrap();
            assert_eq!(report.lost_bytes, 0);
            assert_eq!(report.recovered_files, 1);
            assert_eq!(report.file_reports.len(), 1);
            let recovered = &report.file_reports[0];
            assert_eq!(recovered.file_id, file.id);
            assert_eq!(recovered.path, "x.db");
            assert_eq!(recovered.status, FileRecoveryStatus::Recovered);
            assert_eq!(recovered.size, expected.len() as u64);
            assert_eq!(recovered.lost_bytes, Some(0));
            assert!(recovered.lost_ranges.is_empty());
            assert!(recovered.evidence_gen.is_some());
            assert_eq!(dirty_generations(&f.meta, file.id).len(), 1);
            let pool = open_recovery_pool(&f, &f.meta);
            check(&pool, "x.db", &file, &expected);
            pool.shutdown_with_mode(false).unwrap();
        }
    }
}

#[test]
fn rebuild_reports_missing_or_stale_stripe_without_ssd() {
    for (offset, kind) in [
        (STRIPE, LostRangeKind::StaleUsbAvailable),
        (2 * STRIPE, LostRangeKind::Missing),
    ] {
        let (f, file) = writeback_recovery_fixture(2, offset, 1);
        let restored = f.dir.path().join("without-ssd");
        let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
        assert_eq!(report.partial_files, 1);
        assert_eq!(report.lost_bytes, STRIPE as u64);
        assert_eq!(report.lost_ranges.len(), 1);
        let lost = &report.lost_ranges[0];
        assert_eq!(
            (lost.file_id, lost.offset, lost.len, lost.kind),
            (file.id, offset as u64, STRIPE as u64, kind)
        );
        let recovered = &report.file_reports[0];
        assert_eq!(recovered.status, FileRecoveryStatus::PartialLoss);
        assert_eq!(recovered.lost_ranges, report.lost_ranges);
        assert_eq!(recovered.lost_bytes, Some(STRIPE as u64));
        assert_eq!(
            recovered.notes.contains(&"stale_usb_available".into()),
            kind == LostRangeKind::StaleUsbAvailable
        );
        let saved = [(offset as u64, STRIPE as u64)];
        for _ in 0..2 {
            assert_eq!(saved_loss(&restored, file.id), saved);
            let pool = open_recovery_pool(&f, &restored);
            assert_eq!(
                pool.stat_path("x.db").unwrap().size,
                (offset + STRIPE) as u64
            );
            let mut prefix = vec![0; offset];
            assert_eq!(pool.read_at(file.id, 0, &mut prefix).unwrap(), offset);
            assert_eq!(prefix, vec![11; offset]);
            let mut data = vec![0; STRIPE];
            assert!(matches!(
                pool.read_at(file.id, offset as u64, &mut data),
                Err(PoolError::InvalidPoolState(_))
            ));
            if kind == LostRangeKind::StaleUsbAvailable {
                assert_eq!(
                    pool.read_stale_at(file.id, offset as u64, &mut data)
                        .unwrap(),
                    STRIPE
                );
                assert_eq!(data, vec![11; STRIPE]);
            }
            assert!(matches!(
                pool.write_at(file.id, offset as u64, &[8; 100]),
                Err(PoolError::InvalidPoolState(_))
            ));
            assert_eq!(saved_loss(&restored, file.id), saved);
            pool.shutdown_with_mode(false).unwrap();
        }
    }
}

#[test]
fn rebuild_distinguishes_stale_only_from_adjacent_missing_bytes() {
    for stripes in [1, 2] {
        let (f, file) = writeback_recovery_fixture(1, 0, stripes);
        let restored = f.dir.path().join("without-ssd");
        let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
        let info = &report.file_reports[0];
        assert_eq!(info.lost_ranges[0].kind, LostRangeKind::StaleUsbAvailable);
        assert_eq!(info.lost_ranges[0].len, STRIPE as u64);
        assert_eq!(info.lost_bytes, Some((stripes * STRIPE) as u64));
        assert_eq!(
            saved_loss(&restored, file.id),
            [(0, (stripes * STRIPE) as u64)]
        );
        if stripes == 1 {
            assert_eq!(report.stale_only_files, 1);
            assert_eq!(info.status, FileRecoveryStatus::StaleOnly);
        } else {
            assert_eq!(report.partial_files, 1);
            assert_eq!(info.status, FileRecoveryStatus::PartialLoss);
            assert_eq!(info.lost_ranges[1].kind, LostRangeKind::Missing);
            assert_eq!(info.lost_ranges[1].offset, STRIPE as u64);
        }
        let pool = open_recovery_pool(&f, &restored);
        let mut data = vec![0; STRIPE];
        assert!(matches!(
            pool.read_at(file.id, 0, &mut data),
            Err(PoolError::InvalidPoolState(_))
        ));
        assert_eq!(pool.read_stale_at(file.id, 0, &mut data).unwrap(), STRIPE);
        assert_eq!(data, vec![11; STRIPE]);
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn rebuild_chooses_newer_destage_over_old_staging_file() {
    let (f, file) = writeback_recovery_fixture(2, STRIPE, 1);
    let stage_path = stage_file(&f, file.id);
    let old_stage = fs::read(&stage_path).unwrap();
    let old_backup: Vec<_> = f
        .roots
        .iter()
        .flat_map(|root| {
            fs::read_dir(root.join("meta_backups"))
                .unwrap()
                .map(|entry| {
                    let path = entry.unwrap().path();
                    let data = fs::read(&path).unwrap();
                    (path, data)
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let old_gen = dirty_generations(&f.meta, file.id)[0].1;
    let pool = open_recovery_pool(&f, &f.meta);
    pool.write_at(file.id, STRIPE as u64, &vec![33; STRIPE])
        .unwrap();
    pool.flush_file(file.id).unwrap();
    assert!(dirty_generations(&f.meta, file.id)[0].1 > old_gen);
    pool.rename("x.db", "destaging", false).unwrap();
    pool.drain_cache().unwrap();
    pool.shutdown().unwrap();
    assert!(dirty_generations(&f.meta, file.id).is_empty());
    f.discard_backup();
    for (path, data) in old_backup {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, data).unwrap();
    }
    fs::create_dir_all(stage_path.parent().unwrap()).unwrap();
    fs::write(stage_path, old_stage).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, true).unwrap();
    assert_eq!(report.lost_bytes, 0);
    assert_eq!(report.file_reports[0].status, FileRecoveryStatus::Recovered);
    assert!(report.file_reports[0].evidence_gen.unwrap() > old_gen);
    assert!(dirty_generations(&f.meta, file.id).is_empty());
    let pool = open_recovery_pool(&f, &f.meta);
    let mut actual = vec![0; 2 * STRIPE];
    assert_eq!(pool.read_at(file.id, 0, &mut actual).unwrap(), actual.len());
    assert_eq!(&actual[..STRIPE], vec![11; STRIPE]);
    assert_eq!(&actual[STRIPE..], vec![33; STRIPE]);
    pool.shutdown_with_mode(false).unwrap();
}

fn stage_file(f: &Fixture, id: u64) -> PathBuf {
    f.meta
        .join("stage")
        .join(format!("{:02x}/{id:016x}.stg", id & 0xff))
}

#[test]
fn rebuild_distinguishes_truncated_stage_from_missing_old_usb_extent() {
    let (f, file) = writeback_recovery_fixture(1, 0, 1);
    fs::OpenOptions::new()
        .write(true)
        .open(stage_file(&f, file.id))
        .unwrap()
        .set_len(STRIPE as u64 - 1)
        .unwrap();
    let loss = rebuild_meta_from_members(&f.roots, &f.meta, true).unwrap();
    assert_eq!(loss.stale_only_files, 1);
    assert_eq!(loss.lost_ranges[0].kind, LostRangeKind::StaleUsbAvailable);

    let (f, file) = writeback_recovery_fixture(1, 0, 1);
    let old_shard = f
        .roots
        .iter()
        .map(|root| shard_path(root, file.id))
        .find(|path| path.is_file())
        .unwrap();
    fs::remove_file(old_shard).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, true).unwrap();
    assert_eq!(report.recovered_files, 1);
    assert_eq!(report.skipped_corrupt, 0);
    assert!(report.lost_ranges.is_empty());
    let pool = open_recovery_pool(&f, &f.meta);
    check(&pool, "x.db", &file, &vec![22; STRIPE]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rebuild_reads_legacy_pending_rows_without_generations() {
    let (f, file) = writeback_recovery_fixture(2, STRIPE, 1);
    let scratch = f.dir.path().join("legacy-backup.db");
    for root in &f.roots {
        for entry in fs::read_dir(root.join("meta_backups")).unwrap() {
            let path = entry.unwrap().path();
            if !path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .ends_with(".db.zst")
            {
                continue;
            }
            let data = zstd::stream::decode_all(fs::File::open(&path).unwrap()).unwrap();
            fs::write(&scratch, data).unwrap();
            let db = Connection::open(&scratch).unwrap();
            db.execute("ALTER TABLE dirty_stripes DROP COLUMN write_gen", [])
                .unwrap();
            db.execute("ALTER TABLE dirty_stripes DROP COLUMN crc32", [])
                .unwrap();
            drop(db);
            let old_backup =
                zstd::stream::encode_all(fs::File::open(&scratch).unwrap(), 0).unwrap();
            fs::write(path, old_backup).unwrap();
        }
    }
    let report = rebuild_meta_from_members(&f.roots, &f.meta, true).unwrap();
    assert!(report.used_backup_gen.is_some());
    assert_eq!(report.lost_bytes, 0);
    assert_eq!(dirty_generations(&f.meta, file.id), [(1, 0)]);
    assert_eq!(report.unverifiable_files, 1);
    assert_eq!(report.file_reports[0].status, FileRecoveryStatus::Unverifiable);
    assert!(report.file_reports[0].notes.iter().any(|note| note == "unverified_legacy_stage"));
    let pool = open_recovery_pool(&f, &f.meta);
    let mut expected = vec![11; STRIPE];
    expected.extend(vec![22; STRIPE]);
    check(&pool, "x.db", &file, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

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
            allow_shared_device_for_test: true,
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
    let zero: (u64, u64) = db.query_row(
        "SELECT start_stripe, stripe_count FROM zero_ranges WHERE file_id = ?1",
        [large.id], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(zero, (1, 1));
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
    let latest = pool.stat_id(original.id).unwrap();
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
    check(&recovery, "overwritten", &latest, &data);
    recovery.shutdown_with_mode(false).unwrap();

    let destination = f.dir.path().join("other");
    PoolEngine::add_member(&f.meta, &f.roots, &destination, false).unwrap();
    f.roots.push(destination);
    PoolEngine::remove_member(&f.meta, &f.roots, MemberTarget::Id(0), |_| {}).unwrap();
    f.roots.remove(0);
    let moved = fs::read(shard_path(&f.roots[0], original.id)).unwrap();
    assert_eq!(&moved[..8], b"USBSHDR1");
    let hint_len = u32::from_le_bytes(moved[12..16].try_into().unwrap()) as usize;
    assert_eq!(&moved[hint_len..hint_len + 2], b"U3");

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
    let missing_indices: Vec<u64> = {
        let db = Connection::open(f.meta.join("meta.db")).unwrap();
        let mut stmt = db.prepare(
            "SELECT stripe_idx FROM stripe_map WHERE file_id = ?1 AND disk_idx = 1 ORDER BY stripe_idx",
        ).unwrap();
        stmt.query_map([original.id], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let mut expected: Vec<(u64, u64)> = Vec::new();
    for &idx in &missing_indices {
        let offset = idx * STRIPE as u64;
        match expected.last_mut() {
            Some((start, len)) if *start + *len == offset => *len += STRIPE as u64,
            _ => expected.push((offset, STRIPE as u64)),
        }
    }
    let restored = f.dir.path().join("restored");
    let members = &f.roots[..1];
    let report = rebuild_meta_from_members(members, &restored, false).unwrap();
    assert_eq!(report.missing_members, [1]);
    assert_eq!(report.recovered_files, 1);
    assert_eq!(report.partial_files, 1);
    assert_eq!(report.lost_bytes, 3 * STRIPE as u64);
    assert_eq!(
        report
            .lost_ranges
            .iter()
            .map(|r| (r.offset, r.len))
            .collect::<Vec<_>>(),
        expected
    );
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
    assert_eq!(
        pool.scrub_with_repair(false).unwrap().errors.len(),
        expected.len()
    );
    for offset in (0..data.len()).step_by(STRIPE) {
        let result = pool.read_at(original.id, offset as u64, &mut buf[..STRIPE]);
        if missing_indices.contains(&((offset / STRIPE) as u64)) {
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
    assert_eq!(report.lost_ranges.len(), 1);
    assert_eq!(report.lost_ranges[0].len, 2 * STRIPE as u64);
    assert_eq!(
        saved_loss(&restored, original.id),
        [(STRIPE as u64, 2 * STRIPE as u64)]
    );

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

#[test]
fn recovery_log_preserves_zero_suffix_all_zero_and_regrown_data() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    let pool = f.open();
    let mut suffix_data = vec![7; 3 * STRIPE];
    suffix_data[2 * STRIPE..].fill(0);
    let suffix = write(&pool, "suffix", &suffix_data);
    let all_zero = write(&pool, "all-zero", &vec![0; 3 * STRIPE]);
    let regrown = write(&pool, "regrown", &vec![9; 3 * STRIPE]);
    let old_shard = shard_path(&f.roots[0], regrown.id);
    let old_data = fs::read(&old_shard).unwrap();
    pool.set_file_size(regrown.id, STRIPE as u64).unwrap();
    let regrown = pool.set_file_size(regrown.id, (3 * STRIPE) as u64).unwrap();
    pool.shutdown().unwrap();
    // Simulate an offline member retaining superseded frames.
    fs::write(old_shard, old_data).unwrap();

    f.discard_backup();
    fs::remove_file(f.meta.join("meta.db")).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
    assert_eq!(report.recovered_files, 3);
    assert_eq!(report.lost_bytes, 0);
    assert!(report.file_reports.iter().all(|file|
        file.status == FileRecoveryStatus::Recovered && file.size == (3 * STRIPE) as u64));

    let pool = f.open();
    check(&pool, "suffix", &suffix, &suffix_data);
    check(&pool, "all-zero", &all_zero, &vec![0; 3 * STRIPE]);
    let mut expected = vec![0; 3 * STRIPE];
    expected[..STRIPE].fill(9);
    check(&pool, "regrown", &regrown, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn recovery_log_delete_survives_a_stale_shard_and_torn_log_suffix() {
    let f = Fixture::new(1, true, CacheMode::WriteThrough);
    let pool = f.open();
    let file = write(&pool, "deleted", &vec![9; STRIPE]);
    let path = shard_path(&f.roots[0], file.id);
    let old = fs::read(&path).unwrap();
    pool.delete_path("deleted").unwrap();
    pool.shutdown().unwrap();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, old).unwrap();
    std::io::Write::write_all(
        &mut fs::OpenOptions::new().append(true).open(f.roots[0].join("data/file_meta.log")).unwrap(),
        b"USBFREC1",
    ).unwrap();
    f.discard_backup();
    let restored = f.dir.path().join("restored");
    let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
    assert!(report.file_reports.is_empty());
    assert!(report.skipped_corrupt >= 1);
    let pool = open_recovery_pool(&f, &restored);
    assert!(matches!(pool.stat_path("deleted"), Err(PoolError::NotFound)));
    assert!(pool.create_file("new", 0).unwrap().id > file.id);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rebuild_does_not_invent_loss_bytes_for_legacy_length() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    let pool = f.open();
    let mut data = vec![7; 3 * STRIPE];
    data[2 * STRIPE..].fill(0);
    write(&pool, "legacy", &data);
    pool.shutdown().unwrap();
    f.discard_backup();
    fs::remove_file(f.roots[0].join("data/file_meta.log")).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.dir.path().join("restored"), false).unwrap();
    let file = &report.file_reports[0];
    assert_eq!(file.size, (2 * STRIPE) as u64);
    assert_eq!(file.status, FileRecoveryStatus::Unverifiable);
    assert_eq!(file.lost_bytes, None);
    assert_eq!(report.unverifiable_files, 1);
    assert!(report.loss_bytes_unknown);
    assert!(file.notes.iter().any(|note| note == "length_unverified_without_backup"));
}

fn physical_stripe(f: &Fixture, id: u64, idx: usize) -> (PathBuf, usize) {
    let meta = Connection::open(f.meta.join("meta.db")).unwrap();
    let (disk, offset): (usize, usize) = meta.query_row(
        "SELECT disk_idx, disk_offset FROM stripe_map WHERE file_id = ?1 AND stripe_idx = ?2",
        rusqlite::params![id, idx],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    (shard_path(&f.roots[disk], id), offset)
}

#[test]
fn p2_crc_valid_compressed_damage_is_reported_as_loss() {
    for masked in [false, true] {
        let f = Fixture::new(1, masked, CacheMode::WriteThrough);
        let pool = f.open();
        let mask = pool
            .manifest()
            .payload_mask_key
            .as_deref()
            .map(|key| usbpool_core::PayloadMask::from_hex(key).unwrap());
        let file = write(&pool, "invalid-lz4", &vec![7; 3 * STRIPE]);
        pool.shutdown().unwrap();
        let (path, offset) = physical_stripe(&f, file.id, 1);
        let mut bytes = fs::read(&path).unwrap();
        let header_start = offset - 44;
        let codec = match bytes[header_start + 8] {
            1 => bytes[header_start + 10],
            2 | 3 => bytes[header_start + 9] & 0x07,
            version => panic!("unexpected stripe frame version {version}"),
        };
        assert_eq!(codec, usbpool_core::StoredCodec::Lz4 as u8);
        let len = u32::from_le_bytes(bytes[offset - 8..offset - 4].try_into().unwrap()) as usize;
        let mut payload = vec![0; len];
        assert!(usbpool_core::compress::decompress_stripe(
            usbpool_core::StoredCodec::Lz4,
            &payload,
            STRIPE,
            &mut [0; STRIPE],
        )
        .is_err());
        if let Some(mask) = mask {
            mask.apply(
                usbpool_core::mask::DOMAIN_STRIPE,
                file.id,
                1,
                0,
                &mut payload,
            );
        }
        let mut crc = !0u32;
        for &byte in &payload {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
            }
        }
        let crc = !crc;
        bytes[offset - 4..offset].copy_from_slice(&crc.to_le_bytes());
        if matches!(bytes[header_start + 8], 2 | 3) {
            let mut hcrc = 0xffffu16;
            for &byte in bytes[header_start..header_start + 10]
                .iter()
                .chain(&bytes[header_start + 12..offset])
            {
                hcrc ^= u16::from(byte) << 8;
                for _ in 0..8 {
                    let feedback = (hcrc >> 15).wrapping_neg() & 0x755b;
                    hcrc = (hcrc << 1) ^ feedback;
                }
            }
            bytes[header_start + 10..header_start + 12].copy_from_slice(&hcrc.to_le_bytes());
        }
        bytes[offset..offset + len].copy_from_slice(&payload);
        fs::write(path, bytes).unwrap();
        f.discard_backup();
        fs::remove_file(f.meta.join("meta.db")).unwrap();

        let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
        assert_eq!(report.skipped_corrupt, 1);
        assert_eq!(report.recovered_stripes, 2);
        assert_eq!(report.lost_ranges.len(), 1);
        let lost = &report.lost_ranges[0];
        assert_eq!(
            (lost.offset, lost.len, lost.kind),
            (STRIPE as u64, STRIPE as u64, LostRangeKind::Missing)
        );
        let db = Connection::open(f.meta.join("meta.db")).unwrap();
        let ranges: u64 = db
            .query_row("SELECT count(*) FROM zero_ranges", [], |row| row.get(0))
            .unwrap();
        assert_eq!(ranges, 0);
        drop(db);
        let pool = f.open();
        for idx in [0, 2] {
            let mut buf = [0; STRIPE];
            assert_eq!(
                pool.read_at(file.id, (idx * STRIPE) as u64, &mut buf)
                    .unwrap(),
                STRIPE
            );
            assert_eq!(buf, [7; STRIPE]);
        }
        assert!(pool.read_at(file.id, STRIPE as u64, &mut [0]).is_err());
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn rebuild_recovers_stripes_after_middle_payload_or_header_damage() {
    for header in [false, true] {
        let f = Fixture::new(1, false, CacheMode::WriteThrough);
        let pool = f.open();
        let file = write(&pool, "damaged", &vec![7; 3 * STRIPE]);
        pool.shutdown().unwrap();
        let (path, offset) = physical_stripe(&f, file.id, 1);
        let mut bytes = fs::read(&path).unwrap();
        bytes[if header { offset - 8 } else { offset }] ^= 1;
        fs::write(path, bytes).unwrap();
        f.discard_backup();
        fs::remove_file(f.meta.join("meta.db")).unwrap();
        let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
        assert!(report.skipped_corrupt >= 1);
        assert_eq!(report.file_reports[0].size, (3 * STRIPE) as u64);
        assert_eq!(report.file_reports[0].status, FileRecoveryStatus::PartialLoss);
        assert_eq!(report.lost_ranges.len(), 1);
        let lost = &report.lost_ranges[0];
        assert_eq!((lost.offset, lost.len, lost.kind),
            (STRIPE as u64, STRIPE as u64, LostRangeKind::Missing));
        let pool = f.open();
        for idx in [0, 2] {
            let mut buf = vec![0; STRIPE];
            assert_eq!(pool.read_at(file.id, (idx * STRIPE) as u64, &mut buf).unwrap(), STRIPE);
            assert_eq!(buf, vec![7; STRIPE]);
        }
        assert!(matches!(pool.read_at(file.id, STRIPE as u64, &mut [0]), Err(PoolError::InvalidPoolState(_))));
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn rebuild_ignores_corrupt_superseded_frame() {
    let f = Fixture::new(1, false, CacheMode::WriteThrough);
    let pool = f.open();
    let file = write(&pool, "overwritten", &vec![7; 3 * STRIPE]);
    let (path, old_offset) = physical_stripe(&f, file.id, 1);
    pool.write_at(file.id, STRIPE as u64, &vec![9; STRIPE]).unwrap();
    let file = pool.stat_id(file.id).unwrap();
    pool.shutdown().unwrap();
    let (_, new_offset) = physical_stripe(&f, file.id, 1);
    assert_ne!(old_offset, new_offset);
    let mut bytes = fs::read(&path).unwrap();
    bytes[old_offset] ^= 1;
    fs::write(path, bytes).unwrap();
    f.discard_backup();
    let restored = f.dir.path().join("restored");
    let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
    assert!(report.skipped_corrupt >= 1);
    assert_eq!(report.lost_bytes, 0);
    let pool = open_recovery_pool(&f, &restored);
    let mut expected = vec![7; 3 * STRIPE];
    expected[STRIPE..2 * STRIPE].fill(9);
    check(&pool, "overwritten", &file, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rebuild_keeps_verified_raid5_protection_for_corrupt_middle_stripe() {
    let f = Fixture::with_raid(3, true, CacheMode::WriteThrough, RaidMode::Raid5);
    let pool = f.open();
    let data = vec![7; 5 * STRIPE];
    let file = write(&pool, "protected", &data);
    pool.shutdown().unwrap();
    let (path, offset) = physical_stripe(&f, file.id, 2);
    let mut bytes = fs::read(&path).unwrap();
    bytes[offset] ^= 1;
    fs::write(path, bytes).unwrap();

    let restored = f.dir.path().join("restored");
    let report = rebuild_meta_from_members(&f.roots, &restored, false).unwrap();
    assert!(report.skipped_corrupt >= 1);
    assert_eq!(report.lost_bytes, 0);
    let pool = open_recovery_pool(&f, &restored);
    check(&pool, "protected", &file, &data);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rebuild_rejects_same_length_stage_bitflip_and_old_stage_snapshot() {
    for old_stage in [false, true] {
        let (f, file) = writeback_recovery_fixture(2, STRIPE, 1);
        let path = stage_file(&f, file.id);
        if old_stage {
            let old = fs::read(&path).unwrap();
            let pool = open_recovery_pool(&f, &f.meta);
            pool.write_at(file.id, STRIPE as u64, &vec![33; STRIPE]).unwrap();
            pool.flush_file(file.id).unwrap();
            pool.shutdown().unwrap();
            assert_eq!(fs::metadata(&path).unwrap().len(), old.len() as u64);
            fs::write(&path, old).unwrap();
        } else {
            let mut data = fs::read(&path).unwrap();
            data[STRIPE] ^= 1;
            fs::write(&path, data).unwrap();
        }

        let pool = open_recovery_pool(&f, &f.meta);
        assert!(matches!(pool.read_at(file.id, STRIPE as u64, &mut [0]),
            Err(PoolError::InvalidPoolState(message)) if message.contains("corrupted SSD stage stripe")));
        pool.shutdown_with_mode(false).unwrap();
        let report = rebuild_meta_from_members(&f.roots, &f.meta, true).unwrap();
        assert!(report.skipped_corrupt >= 1);
        assert_eq!(report.lost_bytes, STRIPE as u64);
        assert_eq!(report.lost_ranges[0].kind, LostRangeKind::StaleUsbAvailable);
        assert!(dirty_generations(&f.meta, file.id).is_empty());
    }
}
