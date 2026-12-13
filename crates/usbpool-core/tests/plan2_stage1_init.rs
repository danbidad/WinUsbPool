use std::fs;
use std::path::{Path, PathBuf};

use tempfile::tempdir;
use usbpool_core::{
    rebuild_meta_with_options, PoolEngine, PoolError, PoolInitOptions, RebuildOptions,
};

fn options(meta: &Path, force: bool) -> PoolInitOptions {
    PoolInitOptions {
        meta_dir: Some(meta.to_path_buf()),
        force,
        ..PoolInitOptions::default()
    }
}

fn members(parent: &Path) -> [PathBuf; 2] {
    [parent.join("m1"), parent.join("m2")]
}

fn write(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

#[test]
fn force_rejects_cache_data_without_db() {
    let temp = tempdir().unwrap();
    let meta = temp.path().join("meta");
    let stage = meta.join("stage/independent.txt");
    let tail = meta.join("tails/custom.txt");
    write(&stage, b"independent\x00stage data");
    write(&tail, b"custom\xfftail data");
    let roots = members(temp.path());

    assert!(matches!(
        PoolEngine::init(&roots, options(&meta, true)),
        Err(PoolError::AlreadyExists)
    ));
    assert_eq!(fs::read(stage).unwrap(), b"independent\x00stage data");
    assert_eq!(fs::read(tail).unwrap(), b"custom\xfftail data");
    assert!(!meta.join("meta.db").exists());
    assert!(roots.iter().all(|root| !root.exists()));
}

#[test]
fn rejects_residual_db_artifact_without_db() {
    let temp = tempdir().unwrap();
    let meta = temp.path().join("meta");
    let artifact = meta.join("meta.db.tmp");
    write(&artifact, b"orphaned metadata");
    let roots = members(temp.path());

    for force in [false, true] {
        assert!(matches!(
            PoolEngine::init(&roots, options(&meta, force)),
            Err(PoolError::AlreadyExists)
        ));
        assert_eq!(fs::read(&artifact).unwrap(), b"orphaned metadata");
        assert!(roots.iter().all(|root| !root.exists()));
        assert!(!meta.join("stage").exists());
        assert!(!meta.join("tails").exists());
    }
}

#[test]
fn force_rejects_other_pools_cache_even_when_its_db_is_empty() {
    let temp = tempdir().unwrap();
    let meta = temp.path().join("meta");
    let old_roots = members(&temp.path().join("old-pool"));
    PoolEngine::init(&old_roots, options(&meta, false)).unwrap();
    let db = meta.join("meta.db");
    let db_before = fs::read(&db).unwrap();
    let stage = meta.join("stage/01/0000000000000001.stg");
    let tail = meta.join("tails/02/0000000000000002.tail");
    write(&stage, b"old stage");
    write(&tail, b"old tail");
    let new_parent = temp.path().join("new-pool");

    assert!(matches!(
        PoolEngine::init(&members(&new_parent), options(&meta, true)),
        Err(PoolError::AlreadyExists)
    ));
    assert_eq!(fs::read(db).unwrap(), db_before);
    assert_eq!(fs::read(stage).unwrap(), b"old stage");
    assert_eq!(fs::read(tail).unwrap(), b"old tail");
    assert!(!new_parent.exists());
    assert!(!meta.join("meta.db-shm").exists());
    assert!(!meta.join("meta.db-wal").exists());
}

#[test]
fn force_checks_committed_wal_without_changing_metadata_artifacts() {
    let temp = tempdir().unwrap();
    let original = temp.path().join("original");
    let old_roots = members(&temp.path().join("old-pool"));
    PoolEngine::init(&old_roots, options(&original, false)).unwrap();
    let source_db = original.join("meta.db");
    let conn = rusqlite::Connection::open(&source_db).unwrap();
    conn.execute_batch(
        "PRAGMA wal_autocheckpoint = 0;
         INSERT INTO nodes
             (id, parent_id, name, kind, size, created_ns, modified_ns, accessed_ns, attributes)
         VALUES (2, 1, 'retained', 0, 0, 0, 0, 0, 0);",
    )
    .unwrap();

    let db_before = fs::read(source_db).unwrap();
    let wal_before = fs::read(original.join("meta.db-wal")).unwrap();
    let meta = temp.path().join("meta");
    let db = meta.join("meta.db");
    let wal = meta.join("meta.db-wal");
    write(&db, &db_before);
    write(&wal, &wal_before);
    let roots = members(temp.path());

    assert!(matches!(
        PoolEngine::init(&roots, options(&meta, true)),
        Err(PoolError::AlreadyExists)
    ));
    assert_eq!(fs::read(db).unwrap(), db_before);
    assert_eq!(fs::read(wal).unwrap(), wal_before);
    assert!(!meta.join("meta.db-shm").exists());
    assert!(roots.iter().all(|root| !root.exists()));
    PoolEngine::init(&old_roots, options(&meta, true)).unwrap();
}

#[test]
fn force_rejects_unexpected_cache_structure_even_for_the_same_pool() {
    let temp = tempdir().unwrap();
    let meta = temp.path().join("meta");
    let roots = members(temp.path());
    PoolEngine::init(&roots, options(&meta, false)).unwrap();
    let manifest = roots[0].join("pool.json");
    let manifest_before = fs::read(&manifest).unwrap();
    let db = meta.join("meta.db");
    let db_before = fs::read(&db).unwrap();

    for relative in [
        "stage/independent.txt",
        "stage/01/0000000000000001.stg/unexpected.txt",
    ] {
        let file = meta.join(relative);
        write(&file, b"unrelated content");
        assert!(matches!(
            PoolEngine::init(&roots, options(&meta, true)),
            Err(PoolError::AlreadyExists)
        ));
        assert_eq!(fs::read(&file).unwrap(), b"unrelated content");
        assert_eq!(fs::read(&manifest).unwrap(), manifest_before);
        assert_eq!(fs::read(&db).unwrap(), db_before);
        fs::remove_file(file).unwrap();
    }
}

#[test]
fn rejects_path_nesting_before_creating_any_directories() {
    let temp = tempdir().unwrap();
    let meta = temp.path().join("meta");
    let keep = meta.join("keep.txt");
    write(&keep, b"keep me");
    let sibling = temp.path().join("sibling");

    for force in [false, true] {
        for nested in ["stage/m1", "member"] {
            let roots = [sibling.clone(), meta.join(nested)];
            assert!(matches!(
                PoolEngine::init(&roots, options(&meta, force)),
                Err(PoolError::InvalidConfig(_))
            ));
            assert_eq!(fs::read(&keep).unwrap(), b"keep me");
            assert_eq!(fs::read_dir(&meta).unwrap().count(), 1);
            assert!(!sibling.exists());
        }

        let roots = [temp.path().join("missing-member"), sibling.clone()];
        assert!(matches!(
            PoolEngine::init(&roots, options(&roots[0].join("meta"), force)),
            Err(PoolError::InvalidConfig(_))
        ));
        let nested_roots = [roots[0].clone(), roots[0].join("child")];
        assert!(matches!(
            PoolEngine::init(&nested_roots, options(&meta, force)),
            Err(PoolError::InvalidConfig(_))
        ));
        assert!(roots.iter().all(|root| !root.exists()));
        assert_eq!(fs::read(&keep).unwrap(), b"keep me");
    }
}

#[cfg(windows)]
#[test]
fn rejects_path_nesting_with_different_casing_before_creation() {
    let temp = tempdir().unwrap();
    let meta = temp.path().join("Metadata");
    let roots = [
        temp.path().join("METADATA/member"),
        temp.path().join("other"),
    ];

    assert!(matches!(
        PoolEngine::init(&roots, options(&meta, true)),
        Err(PoolError::InvalidConfig(_))
    ));
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[test]
fn initializes_missing_sibling_paths() {
    let temp = tempdir().unwrap();
    let parent = temp.path().join("parent");
    let meta = parent.join("meta");
    let roots = members(&parent);

    let manifest = PoolEngine::init(&roots, options(&meta, false)).unwrap();
    assert_eq!(manifest.meta_dir, fs::canonicalize(&meta).unwrap());
    assert!(meta.join("meta.db").is_file());
    assert!(roots.iter().all(|root| root.join("pool.json").is_file()));
}

#[test]
fn force_reinitializes_owned_metadata_and_cache() {
    let temp = tempdir().unwrap();
    let meta = temp.path().join("meta");
    let roots = members(temp.path());
    let original = PoolEngine::init(&roots, options(&meta, false)).unwrap();
    let files = [
        meta.join("stage/01/0000000000000001.stg"),
        meta.join("tails/02/0000000000000002.tail"),
        meta.join("tails/03/0000000000000003.tail.tmp"),
    ];
    for file in &files {
        write(file, b"owned cache");
    }
    let keep = meta.join("keep.txt");
    write(&keep, b"unrelated");

    let new = PoolEngine::init(&roots, options(&meta, true)).unwrap();
    assert_ne!(new.pool_id, original.pool_id);
    assert!(files.iter().all(|file| !file.exists()));
    assert_eq!(fs::read(keep).unwrap(), b"unrelated");
    assert_eq!(
        PoolEngine::inspect(&roots).unwrap().manifest.pool_id,
        new.pool_id
    );
}

#[test]
fn rebuild_accepts_missing_siblings_and_rejects_missing_nested_targets() {
    let temp = tempdir().unwrap();
    let roots = members(temp.path());
    PoolEngine::init(&roots, options(&temp.path().join("meta"), false)).unwrap();
    let sibling = temp.path().join("rebuilt");
    let nested = roots[0].join("rebuilt");

    for dry_run in [true, false] {
        let opts = RebuildOptions {
            force: false,
            dry_run,
        };
        assert!(matches!(
            rebuild_meta_with_options(&roots, &nested, opts.clone()),
            Err(PoolError::InvalidConfig(_))
        ));
        assert!(!nested.exists());
        rebuild_meta_with_options(&roots, &sibling, opts).unwrap();
        assert_eq!(sibling.exists(), !dry_run);
    }
    assert!(sibling.join("meta.db").is_file());
}
