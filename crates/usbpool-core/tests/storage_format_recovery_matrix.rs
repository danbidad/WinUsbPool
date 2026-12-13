//! Regression coverage for CORE_IMPROVEMENT_PLAN.md sections 7.2 and 7.3.
//! Each test documents the compatibility or recovery contract it protects.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::{
    rebuild_meta_from_members, restore_preserved_meta_backup, CacheMode, FileRecoveryStatus,
    LostRangeKind, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
    RebuildReport,
};

const STRIPE: usize = 4096;

fn write_file(fixture: &Fixture, name: &str, bytes: &[u8]) -> u64 {
    let pool = fixture.open();
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, bytes).unwrap(), bytes.len());
    pool.shutdown().unwrap();
    id
}

fn future_frame(path: &Path) -> Vec<u8> {
    let bytes = snapshot(path);
    assert_eq!(&bytes[..8], b"USBFREC1");
    let end = 24 + u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let mut frame = bytes[..end].to_vec();
    frame[8..10].copy_from_slice(&127u16.to_le_bytes());
    // IEEE CRC32 over the header and payload, excluding the checksum field.
    let mut crc = !0u32;
    for &byte in &frame {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
        }
    }
    frame.extend_from_slice(&(!crc).to_le_bytes());
    frame
}

fn tree_bytes(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, path: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &path, files);
            } else {
                files.insert(path.strip_prefix(root).unwrap().to_owned(), snapshot(&path));
            }
        }
    }
    let mut files = BTreeMap::new();
    if root.exists() {
        visit(root, root, &mut files);
    }
    files
}

fn member_bytes(roots: &[PathBuf]) -> Vec<BTreeMap<PathBuf, Vec<u8>>> {
    roots.iter().map(|root| tree_bytes(root)).collect()
}

fn source_bytes(fixture: &Fixture) -> (Vec<u8>, Vec<BTreeMap<PathBuf, Vec<u8>>>) {
    (
        snapshot(&fixture.meta.join("meta.db")),
        member_bytes(&fixture.roots),
    )
}

#[test]
fn wrong_crc_and_torn_future_frames_are_skipped_without_losing_valid_records() {
    // CRC or length failure is evidence of corruption. Resynchronization must
    // reach the valid records that follow, including the latest file state.
    let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteThrough, false);
    let expected = payload(STRIPE * 2 + 73, 45);
    let id = write_file(&fixture, "valid.bin", &expected);
    for root in &fixture.roots {
        let path = root.join("data/file_meta.log");
        let valid = snapshot(&path);
        let mut damaged = future_frame(&path);
        *damaged.last_mut().unwrap() ^= 1;
        damaged.extend_from_slice(b"USBFREC1\x7f");
        damaged.extend(valid);
        let mut torn = future_frame(&path);
        torn.pop();
        damaged.extend(torn);
        fs::write(path, damaged).unwrap();
        fs::remove_dir_all(root.join("meta_backups")).unwrap();
    }
    let originals = source_bytes(&fixture);
    let pool = fixture.open();
    assert_file_bytes(&pool, "valid.bin", id, &expected);
    pool.shutdown_with_mode(false).unwrap();
    // Fast shutdown can regenerate missing snapshots. Test recovery from the logs alone.
    for root in &fixture.roots {
        let backups = root.join("meta_backups");
        if backups.exists() {
            fs::remove_dir_all(backups).unwrap();
        }
    }
    let rebuilt = fixture.temp.path().join("rebuilt");
    let report = rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
    assert!(report.skipped_corrupt >= 3 * fixture.roots.len() as u64);
    assert_eq!(report.used_backup_gen, None);
    assert_eq!(report.lost_bytes, 0);
    assert_eq!(member_bytes(&fixture.roots), originals.1);
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt),
            ..Default::default()
        },
    )
    .unwrap();
    assert_file_bytes(&pool, "valid.bin", id, &expected);
    pool.shutdown_with_mode(false).unwrap();
}

fn leave_wal(fixture: &Fixture, sql: &str) {
    let db = fixture.db();
    db.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .unwrap();
    db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;")
        .unwrap();
    db.execute_batch(sql).unwrap();
    db.close().unwrap();
    assert!(fixture.meta.join("meta.db-wal").metadata().unwrap().len() > 32);
    assert!(fixture.meta.join("meta.db-shm").is_file());
}

#[test]
fn unsupported_sqlite_schema_version_is_rejected_without_changing_source_bytes() {
    // Future schema metadata can reside in the DB header or in a committed WAL.
    // A missing additive table would expose any migration attempted before rejection.
    for in_wal in [false, true] {
        let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteThrough, false);
        write_file(&fixture, "future-schema.bin", &payload(STRIPE, 57));
        let sql = "DROP TABLE zero_ranges; PRAGMA user_version = 99;";
        if in_wal {
            leave_wal(&fixture, sql);
        } else {
            let db = fixture.db();
            db.execute_batch("PRAGMA journal_mode = DELETE;").unwrap();
            db.execute_batch(sql).unwrap();
        }
        let originals = source_bytes(&fixture);
        let wal_path = fixture.meta.join("meta.db-wal");
        let wal = in_wal.then(|| snapshot(&wal_path));
        assert!(
            matches!(PoolEngine::open(&fixture.roots), Err(PoolError::InvalidConfig(message))
            if message == "unsupported metadata schema version 99")
        );
        assert_eq!(source_bytes(&fixture), originals);
        assert_eq!(in_wal.then(|| snapshot(&wal_path)), wal);
        let before_rebuild = tree_bytes(&fixture.meta);
        for force in [false, true] {
            assert!(
                matches!(rebuild_meta_from_members(&fixture.roots, &fixture.meta, force),
                Err(PoolError::InvalidConfig(message)) if message == "unsupported metadata schema version 99")
            );
        }
        for (path, bytes) in before_rebuild {
            assert_eq!(snapshot(&fixture.meta.join(path)), bytes);
        }
        assert_eq!(source_bytes(&fixture), originals);
        assert!(!fixture.meta.join("rebuild_backups").exists());
    }
}

fn assert_file_bytes(pool: &PoolEngine, name: &str, id: u64, expected: &[u8]) {
    let entry = pool.stat_path(name).unwrap();
    assert_eq!(entry.id, id);
    assert_eq!(entry.size, expected.len() as u64);
    let mut actual = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), actual.len());
    assert_eq!(actual, expected);
}

fn force_rebuild_twice(roots: &[PathBuf], meta: &Path) -> (RebuildReport, PathBuf) {
    let first = rebuild_meta_from_members(roots, meta, true).unwrap();
    let second = rebuild_meta_from_members(roots, meta, true).unwrap();
    let first_backup = first.preserved_backup_dir.as_ref().unwrap();
    let second_backup = second.preserved_backup_dir.as_ref().unwrap();
    assert!(first_backup.join("meta.db").is_file());
    assert!(second_backup.join("meta.db").is_file());
    assert_ne!(first_backup, second_backup);
    let mut comparable = second;
    comparable
        .preserved_backup_dir
        .clone_from(&first.preserved_backup_dir);
    assert_eq!(first, comparable);
    let first_backup = first_backup.clone();
    (first, first_backup)
}

#[derive(Clone, Copy, Debug)]
enum StageFailure {
    Missing,
    Truncated,
    FlippedBit,
}

#[test]
fn staged_write_faults_report_stale_usb_and_preserve_the_original() {
    for failure in [
        StageFailure::Missing,
        StageFailure::Truncated,
        StageFailure::FlippedBit,
    ] {
        let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteBack, true);
        let original = payload(STRIPE * 2, 12);
        let id = write_file(&fixture, "stage", &original);
        let pool = fixture.open();
        pool.rename("stage", "stage.db", false).unwrap();
        let update = payload(STRIPE, 82);
        pool.write_at(id, STRIPE as u64, &update).unwrap();
        pool.flush_file(id).unwrap();
        pool.shutdown().unwrap();
        let stage = fixture.meta.join("stage");
        let relative = PathBuf::from(format!("{:02x}/{id:016x}.stg", id & 0xff));
        let path = stage.join(&relative);
        let mut data = snapshot(&path);
        assert!(data.len() >= 2 * STRIPE);
        match failure {
            // Missing stage has no usable evidence for the newer generation.
            StageFailure::Missing => fs::remove_dir_all(&stage).unwrap(),
            // A partial stripe cannot prove that a full SSD write completed.
            StageFailure::Truncated => fs::write(&path, &data[..STRIPE + STRIPE / 2]).unwrap(),
            // File length remains valid, so the stripe checksum must reject it.
            StageFailure::FlippedBit => {
                data[STRIPE + STRIPE / 2] ^= 1;
                fs::write(&path, &data).unwrap();
            }
        }
        let injected = tree_bytes(&stage);
        let members = member_bytes(&fixture.roots);
        let (report, backup) = force_rebuild_twice(&fixture.roots, &fixture.meta);
        assert_eq!(tree_bytes(&backup.join("stage")), injected);
        assert_eq!(tree_bytes(&stage), injected);
        assert_eq!(member_bytes(&fixture.roots), members);
        assert_eq!(report.lost_bytes, STRIPE as u64, "{failure:?}");
        assert_eq!(report.lost_ranges.len(), 1, "{failure:?}");
        let loss = &report.lost_ranges[0];
        assert_eq!(
            (loss.file_id, loss.offset, loss.len),
            (id, STRIPE as u64, STRIPE as u64)
        );
        assert_eq!(loss.kind, LostRangeKind::StaleUsbAvailable, "{failure:?}");
        if matches!(failure, StageFailure::FlippedBit) {
            assert!(report.skipped_corrupt > 0);
        }
        let pool = fixture.open();
        let mut bytes = vec![0; STRIPE];
        assert_eq!(pool.read_at(id, 0, &mut bytes).unwrap(), STRIPE);
        assert_eq!(bytes, original[..STRIPE]);
        assert!(matches!(
            pool.read_at(id, STRIPE as u64, &mut bytes),
            Err(PoolError::InvalidPoolState(_))
        ));
        assert_eq!(
            pool.read_stale_at(id, STRIPE as u64, &mut bytes).unwrap(),
            STRIPE
        );
        assert_eq!(bytes, original[STRIPE..]);
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn one_missing_usb_member_loses_raid0_ranges_but_raid5_recovers_every_byte() {
    for raid in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(raid, CacheMode::WriteThrough, true);
        let pool = fixture.open();
        pool.set_member_hub_groups((0..fixture.roots.len() as u32).map(|id| (id, id)).collect());
        let data = payload(6 * STRIPE, 99);
        let id = pool.create_file("distributed", 0).unwrap().id;
        pool.write_at(id, 0, &data).unwrap();
        pool.shutdown().unwrap();
        let missing = (fixture.roots.len() - 1) as u32;
        let missing_stripes: Vec<usize> = {
            let db = fixture.db();
            let mut stmt = db
                .prepare("SELECT stripe_idx FROM stripe_map WHERE file_id = ?1 AND disk_idx = ?2")
                .unwrap();
            stmt.query_map((id, missing), |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        assert!(!missing_stripes.is_empty());
        let unplugged = fixture.temp.path().join("unplugged");
        fs::rename(&fixture.roots[missing as usize], &unplugged).unwrap();
        let members = &fixture.roots[..missing as usize];
        let original_members = member_bytes(members);
        let removed_member = tree_bytes(&unplugged);
        let (report, _) = force_rebuild_twice(members, &fixture.meta);
        assert_eq!(report.missing_members, [missing]);
        assert_eq!(member_bytes(members), original_members);
        assert_eq!(tree_bytes(&unplugged), removed_member);
        if raid == RaidMode::Raid0 {
            // The saved placement proves which ranges went offline. Surviving
            // ranges must keep their bytes, and each missing range must fail reads.
            assert_eq!(
                report.file_reports[0].status,
                FileRecoveryStatus::PartialLoss
            );
            assert_eq!(report.lost_bytes, (missing_stripes.len() * STRIPE) as u64);
            let pool = PoolEngine::open(members).unwrap();
            let mut buf = vec![0; STRIPE];
            for (idx, expected) in data.chunks_exact(STRIPE).enumerate() {
                let offset = (idx * STRIPE) as u64;
                let read = pool.read_at(id, offset, &mut buf);
                if missing_stripes.contains(&idx) {
                    assert!(matches!(read, Err(PoolError::InvalidPoolState(_))));
                    assert!(report.lost_ranges.iter().any(|r| r.file_id == id
                        && r.offset <= offset
                        && offset < r.offset + r.len));
                } else {
                    assert_eq!(read.unwrap(), STRIPE);
                    assert_eq!(buf, expected);
                }
            }
            pool.shutdown_with_mode(false).unwrap();
        } else {
            // The parity map must still reconstruct the stripes shown by the
            // prior DB to be on the unplugged USB member.
            assert_eq!(report.file_reports[0].status, FileRecoveryStatus::Recovered);
            assert_eq!(report.lost_bytes, 0);
            let pool = PoolEngine::open_degraded(members, PoolOpenOptions::default()).unwrap();
            assert!(pool.is_degraded());
            assert_file_bytes(&pool, "distributed", id, &data);
            pool.shutdown_with_mode(false).unwrap();
        }
    }
}

#[test]
fn stale_backup_is_merged_with_newer_usb_frames() {
    // Keep the old snapshot but remove delta journals. The overwritten stripe
    // and new file can then be recovered only from newer USB evidence.
    let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteThrough, false);
    let mut expected = payload(STRIPE * 2, 19);
    let id = write_file(&fixture, "old", &expected);
    let old_backup = fixture
        .db()
        .query_row("SELECT last_backup_gen FROM pack_state", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap();
    let pool = fixture.open();
    let replacement = payload(STRIPE, 71);
    pool.write_at(id, STRIPE as u64, &replacement).unwrap();
    expected[STRIPE..].copy_from_slice(&replacement);
    let added = payload(STRIPE * 2, 233);
    let new_id = pool.create_file("new", 0).unwrap().id;
    pool.write_at(new_id, 0, &added).unwrap();
    pool.drain_cache().unwrap();
    pool.shutdown_with_mode(false).unwrap();
    for root in &fixture.roots {
        for entry in fs::read_dir(root.join("meta_backups")).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().starts_with("delta_") {
                fs::remove_file(entry.path()).unwrap();
            }
        }
    }
    let originals = member_bytes(&fixture.roots);
    let (report, _) = force_rebuild_twice(&fixture.roots, &fixture.meta);
    assert_eq!(report.used_backup_gen, Some(old_backup));
    assert_eq!(report.recovered_files, 2);
    assert_eq!(report.lost_bytes, 0);
    assert_eq!(member_bytes(&fixture.roots), originals);
    let pool = fixture.open();
    assert_file_bytes(&pool, "old", id, &expected);
    assert_file_bytes(&pool, "new", new_id, &added);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn forced_rebuild_preserves_and_restores_committed_wal() {
    // The sentinel exists only in the WAL. Restoring the first preservation
    // directory must bring it back after two consecutive forced rebuilds.
    let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteThrough, false);
    let data = payload(STRIPE * 2, 33);
    let id = write_file(&fixture, "wal-file", &data);
    leave_wal(
        &fixture,
        "CREATE TABLE wal_only (value INTEGER); INSERT INTO wal_only VALUES (42);",
    );
    let originals = member_bytes(&fixture.roots);
    let (report, backup) = force_rebuild_twice(&fixture.roots, &fixture.meta);
    assert_eq!(report.lost_bytes, 0);
    assert_eq!(member_bytes(&fixture.roots), originals);
    assert!(!fixture.meta.join("meta.db-wal").exists());
    assert!(!fixture.meta.join("meta.db-shm").exists());
    assert!(fixture
        .db()
        .query_row("SELECT value FROM wal_only", [], |row| row.get::<_, i64>(0))
        .is_err());
    let rebuilt = fixture.open();
    assert_file_bytes(&rebuilt, "wal-file", id, &data);
    rebuilt.shutdown_with_mode(false).unwrap();
    restore_preserved_meta_backup(&backup, &fixture.meta).unwrap();
    assert_eq!(
        fixture
            .db()
            .query_row("SELECT value FROM wal_only", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        42
    );
    let restored = fixture.open();
    assert_file_bytes(&restored, "wal-file", id, &data);
    restored.shutdown_with_mode(false).unwrap();
}

#[test]
fn forced_rebuild_ignores_unpublished_scratch_and_preservation_directories() {
    // Incomplete output from an interrupted rebuild or preservation attempt
    // has never been published. Only the live metadata belongs in the backup.
    let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteThrough, false);
    let data = payload(STRIPE * 2, 102);
    let id = write_file(&fixture, "crash-file", &data);
    fixture
        .db()
        .execute_batch(
            "CREATE TABLE before_rebuild (value INTEGER); INSERT INTO before_rebuild VALUES (79);",
        )
        .unwrap();
    let stale_dirs = [
        fixture.meta.join(".rebuild-crashed"),
        fixture.meta.join("rebuild_backups/.tmp-crashed"),
    ];
    for dir in &stale_dirs {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join("meta.db"), b"partial, never published").unwrap();
    }
    let originals = member_bytes(&fixture.roots);
    let (report, backup) = force_rebuild_twice(&fixture.roots, &fixture.meta);
    assert_eq!(report.lost_bytes, 0);
    assert_eq!(member_bytes(&fixture.roots), originals);
    for dir in stale_dirs {
        assert_eq!(snapshot(&dir.join("meta.db")), b"partial, never published");
    }
    let pool = fixture.open();
    assert_file_bytes(&pool, "crash-file", id, &data);
    pool.shutdown_with_mode(false).unwrap();
    restore_preserved_meta_backup(&backup, &fixture.meta).unwrap();
    assert_eq!(
        fixture
            .db()
            .query_row("SELECT value FROM before_rebuild", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        79
    );
    let pool = fixture.open();
    assert_file_bytes(&pool, "crash-file", id, &data);
    pool.shutdown_with_mode(false).unwrap();
}

struct Fixture {
    temp: TempDir,
    meta: PathBuf,
    roots: Vec<PathBuf>,
}

impl Fixture {
    fn new(raid: RaidMode, cache: CacheMode, masked: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let meta = temp.path().join("ssd");
        let count = if raid == RaidMode::Raid0 { 2 } else { 3 };
        let roots = (0..count)
            .map(|index| temp.path().join(format!("member-{index}")))
            .collect::<Vec<_>>();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                raid_mode: raid,
                allow_shared_device_for_test: true,
                cache_mode: cache,
                payload_mask: masked,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { temp, meta, roots }
    }

    fn db(&self) -> Connection {
        Connection::open(self.meta.join("meta.db")).unwrap()
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..Default::default()
            },
        )
        .unwrap()
    }
}

fn payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(37).wrapping_add(seed))
        .collect()
}

fn snapshot(path: &Path) -> Vec<u8> {
    fs::read(path).unwrap()
}

#[test]
fn legacy_schema_migrates_and_preserves_io_in_all_eight_configuration_combinations() {
    // Section 7.2 requires old pools without write_gen/crc32, zero_ranges,
    // nodes.last_write_gen, scrub tables, or file_meta.log to remain usable.
    // Exercise both migration starting points in all eight pool configurations.
    for masked in [false, true] {
        for raid in [RaidMode::Raid0, RaidMode::Raid5] {
            for cache in [CacheMode::WriteBack, CacheMode::WriteThrough] {
                for partially_migrated in [false, true] {
                    let fixture = Fixture::new(raid, cache, masked);
                    let initial = payload(STRIPE * 2 + 73, 19);
                    let pool = fixture.open();
                    let id = pool.create_file("legacy.bin", 0).unwrap().id;
                    pool.write_at(id, 0, &initial).unwrap();
                    pool.drain_cache().unwrap();
                    pool.shutdown().unwrap();

                    // Revert only the additive schema introduced by the improvements.
                    // This models a pre-improvement DB while leaving its file data intact.
                    let db = fixture.db();
                    db.execute_batch(
                        "PRAGMA user_version = 0;
                     ALTER TABLE dirty_stripes DROP COLUMN write_gen;
                     ALTER TABLE dirty_stripes DROP COLUMN crc32;
                     DROP TABLE IF EXISTS zero_ranges;
                     ALTER TABLE nodes DROP COLUMN last_write_gen;
                     DROP TABLE IF EXISTS scrub_file_state;
                     DROP TABLE IF EXISTS scrub_state;
                     DROP TABLE IF EXISTS scrub_checkpoint;",
                    )
                    .unwrap();
                    // Leave one additive migration already applied to model an interrupted,
                    // partially migrated DB which must safely resume on the next open.
                    if partially_migrated {
                        db.execute_batch(
                        "ALTER TABLE dirty_stripes ADD COLUMN write_gen INTEGER NOT NULL DEFAULT 0;",
                    )
                    .unwrap();
                    }
                    drop(db);
                    for root in &fixture.roots {
                        let log = root.join("data/file_meta.log");
                        if log.exists() {
                            fs::remove_file(log).unwrap();
                        }
                    }

                    let reopened = fixture.open();
                    let mut actual = vec![0; initial.len()];
                    assert_eq!(reopened.read_at(id, 0, &mut actual).unwrap(), initial.len());
                    assert_eq!(actual, initial);
                    let update = payload(97, 211);
                    assert_eq!(reopened.write_at(id, 31, &update).unwrap(), update.len());
                    let mut expected = initial.clone();
                    expected[31..31 + update.len()].copy_from_slice(&update);
                    reopened.drain_cache().unwrap();
                    reopened.shutdown().unwrap();

                    let reopened = fixture.open();
                    let mut actual = vec![0; expected.len()];
                    assert_eq!(
                        reopened.read_at(id, 0, &mut actual).unwrap(),
                        expected.len()
                    );
                    assert_eq!(actual, expected);
                    reopened.shutdown().unwrap();
                    let db = fixture.db();
                    let version: i32 = db
                        .pragma_query_value(None, "user_version", |row| row.get(0))
                        .unwrap();
                    assert_eq!(version, 1);
                    let dirty_columns = {
                        let mut statement = db.prepare("PRAGMA table_info(dirty_stripes)").unwrap();
                        statement
                            .query_map([], |row| row.get::<_, String>(1))
                            .unwrap()
                            .collect::<rusqlite::Result<Vec<_>>>()
                            .unwrap()
                    };
                    assert!(dirty_columns.iter().any(|name| name == "write_gen"));
                    assert!(dirty_columns.iter().any(|name| name == "crc32"));
                    assert!(db
                        .query_row(
                            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='zero_ranges'",
                            [],
                            |_| Ok(())
                        )
                        .is_ok());
                    drop(db);
                }
            }
        }
    }
}

#[test]
fn unsupported_recovery_log_version_is_not_replayed_or_rewritten() {
    // Section 7.2 requires a recovery log written by an unsupported format version
    // to block open/recovery without changing the on-disk source artifacts.
    for masked in [false, true] {
        let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteThrough, masked);
        write_file(&fixture, "recovery-version.bin", &payload(STRIPE, 81));
        // Put the future frame after a valid frame and a torn prefix on the last member.
        let log = fixture.roots.last().unwrap().join("data/file_meta.log");
        let mut bytes = snapshot(&log);
        bytes.extend_from_slice(b"USBFREC1\x01");
        bytes.extend(future_frame(&log));
        fs::write(&log, bytes).unwrap();
        let originals = source_bytes(&fixture);
        let opened = PoolEngine::open_with_options(&fixture.roots, PoolOpenOptions::default());
        assert!(matches!(opened, Err(PoolError::InvalidConfig(message))
            if message == "unsupported recovery log version 127"));
        assert_eq!(source_bytes(&fixture), originals);
        assert!(
            matches!(rebuild_meta_from_members(&fixture.roots, &fixture.meta, true),
            Err(PoolError::InvalidConfig(message)) if message == "unsupported recovery log version 127")
        );
        assert_eq!(source_bytes(&fixture), originals);
        assert!(!fixture.meta.join("rebuild_backups").exists());
    }
}

#[test]
fn unknown_manifest_format_is_rejected_without_changing_member_or_meta_bytes() {
    // Section 7.2 requires versions this binary cannot understand to be blocked
    // before open/write/recovery mutates the pool's source artifacts.
    let fixture = Fixture::new(RaidMode::Raid5, CacheMode::WriteThrough, false);
    let pool = fixture.open();
    let id = pool.create_file("version.bin", 0).unwrap().id;
    pool.write_at(id, 0, &payload(STRIPE, 7)).unwrap();
    pool.drain_cache().unwrap();
    pool.shutdown().unwrap();

    let mut paths = vec![fixture.meta.join("meta.db")];
    paths.extend(fixture.roots.iter().flat_map(|root| {
        let shard = shard_path(root, id);
        std::iter::once(root.join("pool.json")).chain(shard.is_file().then_some(shard))
    }));
    let before = paths.iter().map(|path| snapshot(path)).collect::<Vec<_>>();
    for root in &fixture.roots {
        let manifest_path = root.join("pool.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
        manifest["format_version"] = 999.into();
        fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    }
    let unsupported_manifests = fixture
        .roots
        .iter()
        .map(|root| snapshot(&root.join("pool.json")))
        .collect::<Vec<_>>();
    assert!(PoolEngine::open(&fixture.roots).is_err());
    assert!(rebuild_meta_from_members(&fixture.roots, &fixture.meta, true).is_err());
    assert_eq!(
        unsupported_manifests,
        fixture
            .roots
            .iter()
            .map(|root| snapshot(&root.join("pool.json")))
            .collect::<Vec<_>>()
    );
    for (index, path) in paths.iter().enumerate() {
        if !path.ends_with("pool.json") {
            assert_eq!(snapshot(path), before[index]);
        }
    }
}
