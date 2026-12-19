// Contract: format rejection/fork/corruption suite migrated from tests/format_v5_compat.rs.
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::support::{bytes, hash, image, open, read, Fixture, S};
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
    // S1-5 migration: the removed v4-only guards (re_replicate_packs,
    // require_usb_backup, meta_backup::backup_meta_online_to_members and
    // add_member(force=true)) no longer exist in the
    // single v5 API (S1-1). Their contract is now that a normal scrub still
    // reports v5 verification and that every member byte stays untouched.
    assert!(pool.scrub_with_repair(false).unwrap().v5.is_some());
    pool.shutdown().unwrap();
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
fn valid_fork_and_corrupt_latest_replica_never_rollback_or_modify_logs() {
    use std::io::Write;
    use usbpool_core::v5::{codec, LOG_NAME};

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
