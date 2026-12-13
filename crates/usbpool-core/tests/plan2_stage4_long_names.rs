use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{params, Connection};
use usbpool_core::io::shard_path;
use usbpool_core::meta::MAX_NAME_UTF16_UNITS;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions,
};

const STRIPE: usize = 4096;

struct Fixture {
    temp: tempfile::TempDir,
    roots: [PathBuf; 1],
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        let meta = temp.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                reserve_percent: 0,
                payload_mask: false,
                cache_mode: CacheMode::WriteThrough,
                max_cache_bytes: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { temp, roots, meta }
    }

    fn open(&self, meta: &Path) -> PoolEngine {
        let pool = PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                meta_dir_override: Some(meta.to_owned()),
                ..Default::default()
            },
        )
        .unwrap();
        let interval = Duration::from_secs(3600);
        pool.set_metadata_backup_intervals(interval, interval);
        pool
    }

    fn install_legacy_names(&self, names: &[(u64, &str)]) {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        for &(id, name) in names {
            assert_eq!(
                db.execute(
                    "UPDATE nodes SET name = ?2 WHERE id = ?1",
                    params![id, name]
                )
                .unwrap(),
                1
            );
        }
    }
}

fn assert_contents(pool: &PoolEngine, path: &str, id: u64, expected: &[u8]) {
    let entry = pool.stat_path(path).unwrap();
    assert_eq!(entry.id, id);
    assert_eq!(entry.size, expected.len() as u64);
    let mut actual = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(actual, expected);
}

#[test]
fn create_and_rename_enforce_the_utf16_component_limit() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    for (name, units) in [
        ("a".repeat(254), 254),
        ("a".repeat(255), 255),
        (format!("{}\u{1F600}", "a".repeat(253)), 255),
        ("a".repeat(256), 256),
        (format!("{}\u{1F600}", "a".repeat(254)), 256),
    ] {
        assert_eq!(name.encode_utf16().count(), units);
        let file = pool.create_file("source-file", 0).unwrap();
        let dir = pool.create_dir("source-dir", 0).unwrap();
        if units <= MAX_NAME_UTF16_UNITS {
            assert_eq!(pool.create_file(&name, 0).unwrap().name, name);
            pool.delete_path(&name).unwrap();
            assert_eq!(pool.create_dir(&name, 0).unwrap().name, name);
            pool.delete_path(&name).unwrap();
            for (source, id) in [("source-file", file.id), ("source-dir", dir.id)] {
                pool.rename(source, &name, false).unwrap();
                assert_eq!(pool.stat_path(&name).unwrap().id, id);
                pool.delete_path(&name).unwrap();
            }
        } else {
            assert!(matches!(
                pool.create_file(&name, 0),
                Err(PoolError::InvalidPath)
            ));
            assert!(matches!(
                pool.create_dir(&name, 0),
                Err(PoolError::InvalidPath)
            ));
            for source in ["source-file", "source-dir"] {
                assert!(matches!(
                    pool.rename(source, &name, false),
                    Err(PoolError::InvalidPath)
                ));
                pool.delete_path(source).unwrap();
            }
            assert!(matches!(
                pool.create_file(&format!("{name}/child"), 0),
                Err(PoolError::InvalidPath)
            ));
        }
    }
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn legacy_sqlite_names_can_be_opened_read_shortened_and_deleted() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    pool.create_dir("files", 0).unwrap();
    let normal = pool.create_file("files/normal", 0).unwrap().id;
    let rename = pool.create_file("files/rename", 0).unwrap().id;
    let delete = pool.create_file("files/delete", 0).unwrap().id;
    for (id, byte) in [(normal, 1), (rename, 2), (delete, 3)] {
        assert_eq!(pool.write_at(id, 0, &[byte; STRIPE]).unwrap(), STRIPE);
    }
    pool.shutdown_with_mode(false).unwrap();
    let ascii = "a".repeat(256);
    let supplementary = format!("{}\u{1F600}", "b".repeat(254));
    fixture.install_legacy_names(&[(rename, &ascii), (delete, &supplementary)]);

    let pool = fixture.open(&fixture.meta);
    let rename_path = format!("files/{ascii}");
    let delete_path = format!("files/{supplementary}");
    assert_eq!(pool.list_dir("files").unwrap().len(), 3);
    assert_contents(&pool, "files/normal", normal, &[1; STRIPE]);
    assert_contents(&pool, &rename_path, rename, &[2; STRIPE]);
    assert_contents(&pool, &delete_path, delete, &[3; STRIPE]);
    pool.set_file_size(rename, (STRIPE / 2) as u64).unwrap();
    pool.rename(&rename_path, "files/short", false).unwrap();
    pool.can_delete_path(&delete_path).unwrap();
    pool.delete_path(&delete_path).unwrap();
    assert!(matches!(
        pool.stat_path(&rename_path),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_path(&delete_path),
        Err(PoolError::NotFound)
    ));
    assert_contents(&pool, "files/short", rename, &[2; STRIPE / 2]);
    assert_contents(&pool, "files/normal", normal, &[1; STRIPE]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rebuild_preserves_long_hint_and_log_paths_and_all_bytes() {
    for keep_log in [false, true] {
        let fixture = Fixture::new();
        let pool = fixture.open(&fixture.meta);
        let collision = pool.create_file("recovered", 0).unwrap().id;
        let file = pool.create_file("long-file", 0).unwrap().id;
        let parent = pool.create_dir("long-dir", 0).unwrap().id;
        let nested = pool.create_file("long-dir/nested", 0).unwrap().id;
        pool.shutdown_with_mode(false).unwrap();

        let leaf_name = format!("{}\u{1F600}", "a".repeat(254));
        let dir_name = "b".repeat(256);
        fixture.install_legacy_names(&[(file, &leaf_name), (parent, &dir_name)]);
        let pool = fixture.open(&fixture.meta);
        for (id, byte) in [(collision, 4), (file, 5), (nested, 6)] {
            assert_eq!(pool.write_at(id, 0, &[byte; STRIPE]).unwrap(), STRIPE);
            pool.flush_file(id).unwrap();
        }
        pool.shutdown_with_mode(false).unwrap();

        let nested_path = format!("{dir_name}/nested");
        for (id, original) in [(file, leaf_name.as_str()), (nested, nested_path.as_str())] {
            let shard = fs::read(shard_path(&fixture.roots[0], id)).unwrap();
            assert_eq!(&shard[..8], b"USBSHDR1");
            let path_len = u16::from_le_bytes(shard[36..38].try_into().unwrap()) as usize;
            assert_eq!(&shard[38..38 + path_len], original.as_bytes());
        }
        let _ = fs::remove_dir_all(fixture.roots[0].join("meta_backups"));
        let log = fixture.roots[0].join("data/file_meta.log");
        assert!(fs::metadata(&log).unwrap().len() > 0);
        if !keep_log {
            fs::remove_file(log).unwrap();
        }

        let rebuilt = fixture.temp.path().join("rebuilt");
        let report = rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
        assert_eq!(report.used_backup_gen, None);
        assert_eq!(report.lost_bytes, 0);
        let pool = fixture.open(&rebuilt);
        assert_contents(&pool, "recovered", collision, &[4; STRIPE]);
        for (id, original, byte) in [(file, leaf_name, 5), (nested, nested_path, 6)] {
            let restored = report
                .file_reports
                .iter()
                .find(|entry| entry.file_id == id)
                .unwrap();
            assert!(restored
                .notes
                .contains(&format!("original_path: {original}")));
            assert_ne!(restored.path, original);
            assert!(restored
                .path
                .split('/')
                .all(|part| part.encode_utf16().count() <= 255));
            assert_contents(&pool, &restored.path, id, &[byte; STRIPE]);
            assert!(matches!(
                pool.stat_path(&original),
                Err(PoolError::NotFound)
            ));
        }
        pool.shutdown_with_mode(false).unwrap();
    }
}
