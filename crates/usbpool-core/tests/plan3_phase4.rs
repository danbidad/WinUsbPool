use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::Connection;
use usbpool_core::{
    rebuild_meta_from_members, rebuild_meta_with_options, CacheMode, FileEntry, FileRecoveryStatus,
    PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RebuildOptions,
};

const STRIPE: usize = 4096;

struct Fixture {
    dir: tempfile::TempDir,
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
                stripe_size: STRIPE,
                cache_mode: CacheMode::WriteBack,
                payload_mask: true,
                reserve_percent: 0,
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, roots, meta }
    }

    fn open_at(&self, meta: &Path) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                meta_dir_override: Some(meta.to_owned()),
                destage_grace_ms: Some(60_000),
                auto_tier_enabled_override: Some(true),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn remove_deltas(&self) -> usize {
        let mut removed = 0;
        for root in &self.roots {
            for file in fs::read_dir(root.join("meta_backups")).unwrap() {
                let file = file.unwrap();
                if file.file_name().to_string_lossy().starts_with("delta_") {
                    fs::remove_file(file.path()).unwrap();
                    removed += 1;
                }
            }
        }
        removed
    }

    fn tail(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("tails/{:02x}/{id:016x}.tail", id & 255))
    }
}

fn metadata(entry: &FileEntry) -> (u64, u64, u32, i64, i64, i64) {
    (
        entry.id,
        entry.parent_id,
        entry.attributes,
        entry.created_ns,
        entry.modified_ns,
        entry.accessed_ns,
    )
}

#[test]
fn directories_replay_with_original_ids_after_delete_recreate_and_rename_without_delta() {
    let fixture = Fixture::new();
    let pool = fixture.open_at(&fixture.meta);
    let deleted = pool.create_dir("deleted", 0x10).unwrap();
    let old = pool.create_dir("same", 0x10).unwrap();
    pool.shutdown().unwrap();

    let pool = fixture.open_at(&fixture.meta);
    pool.delete_path("deleted").unwrap();
    pool.delete_path("same").unwrap();
    let same = pool.create_dir("same", 0x12).unwrap();
    let parent = pool.create_dir("before-move", 0x10).unwrap();
    let child = pool.create_dir("before-move/empty", 0x12).unwrap();
    pool.rename("before-move", "after-move", false).unwrap();
    let grandchild = pool.create_dir("after-move/empty/deeper", 0x11).unwrap();
    let reused_path = pool.create_dir("before-move", 0x10).unwrap();
    pool.flush_all().unwrap();
    pool.shutdown_with_mode(false).unwrap();
    assert!(fixture.remove_deltas() > 0);

    let dest = fixture.dir.path().join("rebuilt");
    let report = rebuild_meta_from_members(&fixture.roots, &dest, false).unwrap();
    assert!(report.used_backup_gen.is_some());
    assert_eq!(report.unverifiable_files, 0, "{report:?}");
    let pool = fixture.open_at(&dest);
    assert!(matches!(pool.stat_id(deleted.id), Err(PoolError::NotFound)));
    assert!(matches!(pool.stat_id(old.id), Err(PoolError::NotFound)));
    for (path, original) in [
        ("same", same),
        ("after-move", parent),
        ("after-move/empty", child),
        ("after-move/empty/deeper", grandchild),
        ("before-move", reused_path),
    ] {
        assert_eq!(
            metadata(&pool.stat_path(path).unwrap()),
            metadata(&original)
        );
    }
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn metadata_preserves_older_and_newer_times_and_attribute_bits_with_or_without_delta() {
    let fixture = Fixture::new();
    let pool = fixture.open_at(&fixture.meta);
    let file = pool.create_file("data", 0).unwrap().id;
    let dir = pool.create_dir("empty", 0x10).unwrap().id;
    pool.write_at(file, 0, &[3; STRIPE]).unwrap();
    pool.shutdown().unwrap();

    for (round, (attrs, time)) in [(3, i64::MAX / 2), (0, -789)].into_iter().enumerate() {
        let pool = fixture.open_at(&fixture.meta);
        let expected_file = pool
            .set_file_times_and_attrs(
                file,
                Some(attrs),
                Some(time - 1),
                Some(time),
                Some(time + 1),
            )
            .unwrap();
        let expected_dir = pool
            .set_file_times_and_attrs(
                dir,
                Some(attrs | 0x10),
                Some(time - 1),
                Some(time),
                Some(time + 1),
            )
            .unwrap();
        pool.flush_file(file).unwrap();
        pool.flush_all().unwrap();
        pool.shutdown_with_mode(false).unwrap();

        for with_delta in [true, false] {
            if !with_delta {
                assert!(fixture.remove_deltas() > 0);
            }
            let dest = fixture
                .dir
                .path()
                .join(format!("metadata-{round}-{with_delta}"));
            let report = rebuild_meta_from_members(&fixture.roots, &dest, false).unwrap();
            assert!(report.used_backup_gen.is_some());
            let db = Connection::open(dest.join("meta.db")).unwrap();
            for entry in [&expected_file, &expected_dir] {
                let restored = db
                    .query_row(
                        "SELECT id, parent_id, attributes, created_ns, modified_ns, accessed_ns
                     FROM nodes WHERE name = ?1",
                        [&entry.name],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                            ))
                        },
                    )
                    .unwrap();
                assert_eq!(restored, metadata(entry));
            }
        }
    }
}

#[test]
fn preview_rebuild_and_read_agree_on_local_tails() {
    let fixture = Fixture::new();
    let pool = fixture.open_at(&fixture.meta);
    let ids = ["valid.db", "flipped.db", "stale.db", "legacy.db", "io.db"].map(|name| {
        let id = pool.create_file(name, 0).unwrap().id;
        pool.write_at(id, 0, &[11; STRIPE + 100]).unwrap();
        pool.flush_file(id).unwrap();
        id
    });
    let [valid, flipped, stale, legacy, io] = ids;
    pool.shutdown().unwrap();
    let before = fs::read(fixture.tail(stale)).unwrap();

    let pool = fixture.open_at(&fixture.meta);
    pool.write_at(stale, STRIPE as u64, &[22; 100]).unwrap();
    pool.flush_file(stale).unwrap();
    pool.shutdown_with_mode(false).unwrap();
    assert_ne!(fs::read(fixture.tail(stale)).unwrap(), before);
    fs::write(fixture.tail(stale), before).unwrap();
    let mut damaged = fs::read(fixture.tail(flipped)).unwrap();
    damaged[0] ^= 1;
    fs::write(fixture.tail(flipped), damaged).unwrap();
    let db = Connection::open(fixture.meta.join("meta.db")).unwrap();
    db.execute(
        "UPDATE local_tails SET crc32 = NULL WHERE file_id = ?1",
        [legacy],
    )
    .unwrap();
    drop(db);
    fs::remove_file(fixture.tail(io)).unwrap();
    fs::create_dir(fixture.tail(io)).unwrap();

    let check_reads = |rebuilt| {
        let pool = fixture.open_at(&fixture.meta);
        for id in ids {
            let mut read = [0; 100];
            let result = pool.read_at(id, STRIPE as u64, &mut read);
            match id {
                id if id == valid || id == legacy => {
                    assert_eq!(result.unwrap(), 100);
                    assert_eq!(read, [11; 100]);
                }
                _ if rebuilt => assert!(matches!(result, Err(PoolError::InvalidPoolState(_)))),
                id if id == flipped || id == stale => {
                    assert!(result
                        .unwrap_err()
                        .to_string()
                        .contains("local tail CRC32 mismatch"));
                }
                _ => assert!(matches!(result, Err(PoolError::Io(_)))),
            }
        }
        assert_eq!(pool.stats().legacy_unverified_reads, 1);
        pool.shutdown_with_mode(false).unwrap();
    };
    check_reads(false);
    let preview = rebuild_meta_with_options(
        &fixture.roots,
        &fixture.meta,
        RebuildOptions {
            dry_run: true,
            ..Default::default()
        },
    )
    .unwrap();
    let actual = rebuild_meta_from_members(&fixture.roots, &fixture.meta, true).unwrap();
    assert_eq!(preview.file_reports, actual.file_reports);
    assert_eq!(preview.local_tail_io_errors, 1);
    assert_eq!(actual.local_tail_io_errors, 1);
    for file in &actual.file_reports {
        let expected = match file.file_id {
            id if id == valid => FileRecoveryStatus::Recovered,
            id if id == legacy => {
                assert!(file
                    .notes
                    .iter()
                    .any(|note| note == "unverified_legacy_tail"));
                FileRecoveryStatus::Unverifiable
            }
            id if id == flipped || id == stale => {
                assert!(file
                    .notes
                    .iter()
                    .any(|note| note.contains("local tail CRC32 mismatch")));
                FileRecoveryStatus::PartialLoss
            }
            _ => {
                assert!(file
                    .notes
                    .iter()
                    .any(|note| note.starts_with("local_tail_io_error")));
                FileRecoveryStatus::PartialLoss
            }
        };
        assert_eq!(file.status, expected, "{file:?}");
    }
    assert_eq!(actual.lost_bytes, 300);
    check_reads(true);
}
