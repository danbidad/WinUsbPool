use std::path::{Path, PathBuf};

use usbpool_core::MAX_NAME_UTF16_UNITS;
use usbpool_core::{CacheMode, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions};

struct Fixture {
    _temp: tempfile::TempDir,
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
                reserve_percent: 0,
                cache_mode: CacheMode::WriteThrough,
                max_cache_bytes: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _temp: temp,
            roots,
            meta,
        }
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
        pool
    }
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
                Err(PoolError::NotFound)
            ));
        }
    }
    pool.shutdown_with_mode(false).unwrap();
}
