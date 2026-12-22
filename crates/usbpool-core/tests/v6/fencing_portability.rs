use super::{
    redo_crash::log_mirror_overwrite,
    support::{make, read, Fixture, ROW},
};
use sha2::{Digest, Sha256};
use std::fs;
use usbpool_core::{
    rebuild_meta_with_options,
    v6::{meta_db::META_DB_FILE, redo::REDO_FILE, stage::STAGE_FILE, META_SNAPSHOT_FILE},
    PoolEngine, PoolOpenOptions, RebuildOptions, ShutdownOptions, CLUSTER_SIZE,
};

fn open_at(fx: &Fixture, label: &str) -> PoolEngine {
    PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            meta_dir_override: Some(fx.other(label)),
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn newer_pc_discards_stale_redo_and_staging() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pc_a = fx.open();
    let file = make(&pc_a, "portable", &vec![0x11; CLUSTER_SIZE]);
    pc_a.backup_metadata_snapshot().unwrap();
    assert_eq!(pc_a.write_at(file, 0, b"stale stage").unwrap(), 11);
    assert!(pc_a.stats().staged_bytes > 0);
    // Drop stops workers without a safe-removal snapshot or USB drain.
    drop(pc_a);
    // Mirror redo (A19/A23): the stale record must be fenced by generation on
    // the newer PC's open, leaving the new data intact.
    log_mirror_overwrite(&fx, file, 0x33);
    assert!(fx.meta.join(STAGE_FILE).exists());
    assert!(fs::metadata(fx.meta.join(REDO_FILE)).unwrap().len() > 0);

    let pc_b = open_at(&fx, "pc-b");
    let expected = vec![0x42; CLUSTER_SIZE];
    assert_eq!(pc_b.write_at(file, 0, &expected).unwrap(), expected.len());
    let extra = make(&pc_b, "created-on-b", b"new namespace");
    pc_b.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pc_b);

    let pc_a = fx.open();
    assert_eq!(pc_a.stats().staged_bytes, 0);
    assert_eq!(fs::metadata(fx.meta.join(REDO_FILE)).unwrap().len(), 0);
    assert_eq!(read(&pc_a, file), expected);
    assert_eq!(read(&pc_a, extra), b"new namespace");
}

#[test]
fn safe_removal_restores_snapshot_and_supports_offline_rebuild() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let files = [
        make(&pool, "large", &vec![0x71; ROW + 23]),
        make(&pool, "small", b"small file"),
        make(&pool, "sparse", &[]),
    ];
    pool.set_file_size(files[2], 8 * CLUSTER_SIZE as u64)
        .unwrap();
    let expected = files.map(|file| Sha256::digest(read(&pool, file)));
    pool.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);

    for root in &fx.roots {
        assert!(root.join(META_SNAPSHOT_FILE).is_file());
    }
    let rebuilt = fx.other("rebuilt");
    let dry = rebuild_meta_with_options(
        &fx.roots,
        &rebuilt,
        RebuildOptions {
            dry_run: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.recovered_files, 3);
    assert!(!rebuilt.join(META_DB_FILE).exists());
    let report = rebuild_meta_with_options(&fx.roots, &rebuilt, RebuildOptions::default()).unwrap();
    assert_eq!((report.recovered_files, report.lost_bytes), (3, 0));

    for location in ["restored", "rebuilt"] {
        let pool = open_at(&fx, location);
        for (file, hash) in files.into_iter().zip(expected) {
            assert_eq!(Sha256::digest(read(&pool, file)), hash);
        }
        pool.shutdown().unwrap();
    }
}
