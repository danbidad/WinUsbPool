mod format_v5_support;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use format_v5_support::{bytes, hash, image, open, read, Fixture, S};
use usbpool_core::{
    rebuild_meta_from_members, scan_pools, CacheMode, CompressionCodec, PoolEngine, PoolError,
    PoolInitOptions, RaidMode,
};

fn inventory(roots: &[PathBuf]) -> BTreeMap<PathBuf, String> {
    fn descend(dir: &Path, output: &mut BTreeMap<PathBuf, String>) {
        for entry in fs::read_dir(dir).unwrap().map(Result::unwrap) {
            if entry.file_type().unwrap().is_dir() {
                descend(&entry.path(), output);
            } else {
                output.insert(entry.path(), hash(&fs::read(entry.path()).unwrap()));
            }
        }
    }
    let mut output = BTreeMap::new();
    for root in roots {
        descend(root, &mut output);
    }
    output
}

fn edit_manifest(path: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let path = path.join("pool.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    edit(&mut manifest);
    fs::write(&path, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();
}

#[test]
fn discovery_and_all_legacy_mutating_paths_preserve_v5_bytes() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough, CompressionCodec::None, true);
    let pool = fixture.open();
    let node = pool.create_file("file", 0).unwrap();
    pool.write_at(node.id, 0, &bytes(3, S)).unwrap();
    let initial = inventory(&fixture.roots);
    assert!(matches!(
        pool.re_replicate_packs(),
        Err(PoolError::UnsupportedV5Operation(_))
    ));
    assert!(matches!(
        pool.scrub_with_repair(true),
        Err(PoolError::UnsupportedV5Operation(_))
    ));
    assert!(matches!(
        pool.shutdown_with_options(usbpool_core::ShutdownOptions {
            drain: true,
            require_usb_backup: true
        }),
        Err(PoolError::UnsupportedV5Operation(_))
    ));
    assert!(pool.scrub_with_repair(false).unwrap().v5.is_some());
    let members = pool.member_roots_with_ids();
    assert!(matches!(
        usbpool_core::meta_backup::backup_meta_online_to_members(&fixture.meta, &members, None),
        Err(PoolError::UnsupportedV5Operation(_))
    ));
    pool.shutdown().unwrap();
    assert!(matches!(
        PoolEngine::add_member(
            &fixture.meta,
            &fixture.roots,
            &fixture.temp.path().join("unused"),
            false
        ),
        Err(PoolError::UnsupportedV5Operation(_))
    ));
    assert!(matches!(
        PoolEngine::rebalance(&fixture.meta, &fixture.roots, |_| {}),
        Err(PoolError::UnsupportedV5Operation(_))
    ));
    let found = scan_pools(&fixture.roots).unwrap();
    let matched = found
        .iter()
        .find(|found| found.pool_id == pool.manifest().pool_id)
        .unwrap();
    assert_eq!(matched.format_version, 5);
    assert_eq!(matched.expected_member_ids.as_deref(), Some(&[0, 1, 2][..]));
    assert_eq!(inventory(&fixture.roots), initial);
}

#[test]
fn rejects_mixed_duplicate_unknown_and_wrong_key_without_changes() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough, CompressionCodec::Lz4, true);
    for (label, edit) in [
        ("mixed", ("format_version", serde_json::json!(4))),
        ("unknown", ("format_version", serde_json::json!(99))),
        ("duplicate", ("member_id", serde_json::json!(1))),
        (
            "mask",
            ("payload_mask_key", serde_json::json!("00".repeat(32))),
        ),
        (
            "genesis",
            ("genesis_sha256", serde_json::json!("11".repeat(32))),
        ),
    ] {
        let roots = image(&fixture, label);
        edit_manifest(&roots[2], |manifest| manifest[edit.0] = edit.1);
        let initial = inventory(&roots);
        let dest = fixture.temp.path().join(format!("db-{label}"));
        assert!(
            rebuild_meta_from_members(&roots, &dest, true).is_err(),
            "accepted {label}"
        );
        assert!(PoolEngine::open(&roots).is_err());
        assert_eq!(inventory(&roots), initial);
        assert!(!dest.exists());
    }
}

#[test]
fn default_remains_v4_and_opens_and_rebuilds_normally() {
    let temp = tempfile::tempdir().unwrap();
    let roots = vec![temp.path().join("v4")];
    let meta = temp.path().join("meta");
    let manifest = PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteThrough,
            stripe_size: S,
            meta_dir: Some(meta.clone()),
            reserve_percent: 0,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(manifest.format_version, 4);
    let pool = open(&roots, &meta, false);
    let id = pool.create_file("v4-file", 0).unwrap().id;
    let data = bytes(10, S);
    pool.write_at(id, 0, &data).unwrap();
    pool.shutdown().unwrap();
    let rebuilt = temp.path().join("reconstructed");
    let report = rebuild_meta_from_members(&roots, &rebuilt, false).unwrap();
    assert!(report.v5.is_none());
    let pool = open(&roots, &rebuilt, false);
    read(&pool, id, &data);
}

#[test]
fn valid_fork_and_corrupt_latest_replica_never_rollback_or_modify_logs() {
    use std::io::Write;
    use usbpool_core::commit_v5::{codec, LOG_NAME};

    let fixture = Fixture::new(3, CacheMode::WriteThrough, CompressionCodec::None, false);
    let pool = fixture.open();
    let node = pool.create_file("first", 0).unwrap();
    pool.shutdown().unwrap();
    let original = fs::read(fixture.roots[0].join(LOG_NAME)).unwrap();
    let start = codec::decode_header(&original[..codec::HEADER_LEN])
        .unwrap()
        .total_len;
    let genesis = codec::decode(&original[..start], None).unwrap();
    let mut renamed = node;
    renamed.name = "fork".into();
    let child = codec::encode_commit(
        genesis.header.pool_id,
        1,
        uuid::Uuid::new_v4(),
        genesis.hash,
        &[codec::Operation::Node(renamed)],
        None,
    )
    .unwrap();
    let fork = image(&fixture, "fork");
    let mut changed = original[..start].to_vec();
    changed.extend_from_slice(&child);
    fs::write(fork[1].join(LOG_NAME), &changed).unwrap();
    let before = inventory(&fork);
    assert!(matches!(
        rebuild_meta_from_members(&fork, &fixture.temp.path().join("fork-db"), true),
        Err(PoolError::ForkDetected(1))
    ));
    assert_eq!(inventory(&fork), before);

    let damaged = image(&fixture, "damaged-latest");
    fs::write(damaged[0].join(LOG_NAME), &original[..start]).unwrap();
    let mut log = fs::OpenOptions::new()
        .append(true)
        .open(damaged[1].join(LOG_NAME))
        .unwrap();
    log.write_all(b"not a valid header").unwrap();
    log.sync_all().unwrap();
    drop(log);
    let before = inventory(&damaged);
    assert!(
        rebuild_meta_from_members(&damaged, &fixture.temp.path().join("damaged-db"), false)
            .is_err()
    );
    assert_eq!(inventory(&damaged), before);
}
