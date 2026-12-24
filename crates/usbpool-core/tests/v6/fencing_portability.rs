use super::{
    redo_crash::log_mirror_overwrite,
    support::{make, read, Fixture, ROW},
};
use sha2::{Digest, Sha256};
use std::fs;
use usbpool_core::{
    rebuild_meta_with_options,
    v6::{meta_db::META_DB_FILE, redo::REDO_FILE, stage::STAGE_FILE, superblock::SuperblockV6},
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
        let block = SuperblockV6::read_member_root(root).unwrap();
        assert!(root.join(block.snapshot_file_name()).is_file());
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
    // A successful snapshot restore must discard any CRCs from the old local metadata.
    let old_crc_dir = rebuilt.join(usbpool_core::v6::CRC_DIR_NAME);
    fs::create_dir_all(&old_crc_dir).unwrap();
    fs::write(old_crc_dir.join("stale"), b"old checksums").unwrap();
    let report = rebuild_meta_with_options(&fx.roots, &rebuilt, RebuildOptions::default()).unwrap();
    assert!(!old_crc_dir.exists());
    assert_eq!((report.recovered_files, report.lost_bytes), (3, 0));

    for location in ["restored", "rebuilt"] {
        let pool = open_at(&fx, location);
        for (file, hash) in files.into_iter().zip(expected) {
            assert_eq!(Sha256::digest(read(&pool, file)), hash);
        }
        pool.shutdown().unwrap();
    }
}

#[test]
fn isolated_read_only_keeps_usb_and_meta_unchanged_and_excludes_writers() {
    use std::path::{Path, PathBuf};
    use usbpool_core::PoolError;

    fn contents(root: &Path) -> Vec<(PathBuf, Option<[u8; 32]>)> {
        if !root.exists() {
            return vec![];
        }
        let mut entries = vec![(root.to_path_buf(), None)];
        for entry in fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                entries.extend(contents(&path));
            } else {
                entries.push((
                    path.clone(),
                    Some(Sha256::digest(fs::read(&path).unwrap()).into()),
                ));
            }
        }
        entries.sort();
        entries
    }

    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let writer = fx.open();
    let data = vec![0x74; CLUSTER_SIZE];
    let file = make(&writer, "isolated", &data);
    let access = |target| PoolOpenOptions {
        meta_dir_override: Some(target),
        device_identity_overrides: fx.identities.clone(),
        ..Default::default()
    };
    let empty = fx.other("reader-empty");
    let open_ro =
        |target| PoolEngine::open_degraded(&fx.roots, access(target).with_read_only(true));
    assert!(matches!(open_ro(empty.clone()), Err(PoolError::Busy)));
    writer
        .shutdown_with_options(ShutdownOptions {
            drain: true,
            backup_snapshot: true,
        })
        .unwrap();
    drop(writer);

    let usb = || {
        fx.roots
            .iter()
            .flat_map(|root| contents(root))
            .collect::<Vec<_>>()
    };
    let usb_before = usb();
    let local_before = contents(&fx.meta);
    let reader = open_ro(fx.meta.clone()).unwrap();
    assert_eq!(read(&reader, file), data);
    reader.shutdown().unwrap();
    let reader = open_ro(empty.clone()).unwrap();
    assert_eq!(read(&reader, file), data);
    for target in [fx.meta.clone(), fx.other("writer-other")] {
        assert!(matches!(
            PoolEngine::open_with_options(&fx.roots, access(target)),
            Err(PoolError::Busy)
        ));
    }
    reader.shutdown().unwrap();
    assert!(!empty.exists());
    assert_eq!(usb(), usb_before);
    assert_eq!(contents(&fx.meta), local_before);

    #[cfg(windows)]
    {
        // Keep pending Redo in the writer's metadata while the reader recovers
        // the latest clean snapshot into an isolated directory.
        fx.db()
            .execute_batch(
                "PRAGMA user_version=7;
             ALTER TABLE file_extents DROP COLUMN physical_len;
             ALTER TABLE file_extents DROP COLUMN codec;
             ALTER TABLE file_extents DROP COLUMN compressed_bytes;
             ALTER TABLE write_intent_bitmap DROP COLUMN expected_epoch;
             DROP TABLE v6_pending_batch;
             DROP TABLE v6_restore_identity;",
            )
            .unwrap();
        for root in &fx.roots {
            fs::remove_file(root.join("member_v6.lock")).unwrap();
        }
        let legacy_before = contents(&fx.meta);
        let reader = open_ro(fx.meta.clone()).unwrap();
        assert_eq!(read(&reader, file), data);
        reader.shutdown().unwrap();
        assert_eq!(contents(&fx.meta), legacy_before);
        log_mirror_overwrite(&fx, file, 0x79);
        let undo_before = fs::read(fx.meta.join(REDO_FILE)).unwrap();
        let usb_before = usb();
        let reader = open_ro(empty.clone()).unwrap();
        assert_eq!(read(&reader, file), data);
        assert!(matches!(
            PoolEngine::open_with_options(&fx.roots, access(fx.meta.clone())),
            Err(PoolError::Busy)
        ));
        assert_eq!(usb(), usb_before);
        assert_eq!(fs::read(fx.meta.join(REDO_FILE)).unwrap(), undo_before);
        reader.shutdown().unwrap();
        assert!(!empty.exists());
    }
}

#[test]
fn partially_failed_snapshot_keeps_each_members_previous_slot_for_retry() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let first = &fx.roots[0];
    let second = &fx.roots[1];
    let first_before = SuperblockV6::read_member_root(first).unwrap();
    let second_before = SuperblockV6::read_member_root(second).unwrap();
    let prior_second_bytes = fs::read(second.join(second_before.snapshot_file_name())).unwrap();
    let blocked = second.join(if second_before.snapshot_file_name().ends_with(".0") {
        "meta_core.db.zst.1"
    } else {
        "meta_core.db.zst.0"
    });
    fs::create_dir(&blocked).unwrap();
    assert!(pool.backup_metadata_snapshot().is_err());
    let first_partial = SuperblockV6::read_member_root(first).unwrap();
    let second_partial = SuperblockV6::read_member_root(second).unwrap();
    assert_ne!(
        first_partial.snapshot_file_name(),
        first_before.snapshot_file_name()
    );
    assert_eq!(
        second_partial.snapshot_file_name(),
        second_before.snapshot_file_name()
    );
    assert_eq!(
        fs::read(second.join(second_partial.snapshot_file_name())).unwrap(),
        prior_second_bytes
    );
    fs::remove_dir(&blocked).unwrap();

    pool.backup_metadata_snapshot().unwrap();
    let first_retried = SuperblockV6::read_member_root(first).unwrap();
    let second_retried = SuperblockV6::read_member_root(second).unwrap();
    assert_eq!(
        first_retried.snapshot_file_name(),
        first_before.snapshot_file_name()
    );
    assert_ne!(
        second_retried.snapshot_file_name(),
        second_before.snapshot_file_name()
    );
    assert_eq!(
        first_retried.meta_snapshot_gen,
        second_retried.meta_snapshot_gen
    );
    assert_eq!(
        fs::read(second.join(second_before.snapshot_file_name())).unwrap(),
        prior_second_bytes
    );
    pool.shutdown().unwrap();
}
