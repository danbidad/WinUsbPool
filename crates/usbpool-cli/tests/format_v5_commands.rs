#![cfg(windows)]

use std::fs::{self, OpenOptions};
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
};

fn paths(roots: &[PathBuf]) -> String {
    roots
        .iter()
        .map(|root| root.to_string_lossy())
        .collect::<Vec<_>>()
        .join(",")
}

fn command(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_usbpool"))
        .args(args)
        .output()
        .unwrap()
}

fn success(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn open(roots: &[PathBuf], meta: &Path) -> PoolEngine {
    PoolEngine::open_with_options(
        roots,
        PoolOpenOptions {
            meta_dir_override: Some(meta.to_path_buf()),
            ..Default::default()
        }
        .with_read_only(true),
    )
    .unwrap()
}

#[test]
fn verified_import_checks_source_sharing_and_rebuilds_replacement_from_usb() {
    let root = tempfile::tempdir().unwrap();
    let members = vec![
        root.path().join("usb0"),
        root.path().join("usb1"),
        root.path().join("usb2"),
    ];
    let local = root.path().join("working");
    let source = root.path().join("source.bin");
    let data = vec![0x91; 500_007];
    fs::write(&source, &data).unwrap();
    let disks = paths(&members);
    let meta = local.to_str().unwrap();
    let from = source.to_str().unwrap();
    let output = command(&[
        "init",
        "--disks",
        &disks,
        "--meta",
        meta,
        "--mode",
        "raid5",
        "--format-version",
        "5",
        "--stripe-kb",
        "4",
        "--cache-mode",
        "write-back",
        "--reserve-pct",
        "0",
        "--allow-shared-device-for-test",
    ]);
    assert!(success(output).contains("Format version: 5"));
    let handle = OpenOptions::new()
        .write(true)
        .share_mode(1)
        .open(&source)
        .unwrap();
    let args = [
        "import-verified",
        "--disks",
        &disks,
        "--meta",
        meta,
        "--source",
        from,
        "--target",
        "published",
    ];
    let denied = command(&args);
    assert!(!denied.status.success(), "{denied:?}");
    assert!(String::from_utf8_lossy(&denied.stderr).contains("excluding writers"));
    drop(handle);
    success(command(&args));
    assert!(!command(&args).status.success());
    let new = vec![0xca; 201_013];
    fs::write(&source, &new).unwrap();
    let mut args = args.to_vec();
    args.push("--replace");
    success(command(&args));

    let rebuilt = root.path().join("rebuild");
    let report = success(command(&[
        "rebuild",
        "--disks",
        &disks,
        "--meta",
        rebuilt.to_str().unwrap(),
        "--json",
    ]));
    let report: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(report["v5"]["status"], "Complete");
    assert_eq!(report["v5"]["lost_bytes"], 0);
    let pool = open(&members, &rebuilt);
    let node = pool.stat_path("published").unwrap();
    assert_eq!(node.size, new.len() as u64);
    let mut out = vec![0; new.len()];
    assert_eq!(pool.read_at(node.id, 0, &mut out).unwrap(), new.len());
    assert!(out == new);
}

#[test]
fn offline_migration_preserves_empty_directories_and_file_metadata() {
    let root = tempfile::tempdir().unwrap();
    let source = vec![root.path().join("original")];
    let source_meta = root.path().join("original-meta");
    PoolEngine::init(
        &source,
        PoolInitOptions {
            stripe_size: 4096,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            meta_dir: Some(source_meta.clone()),
            reserve_percent: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let original = PoolEngine::open(&source).unwrap();
    let dir = original.create_dir("empty", 0x32).unwrap();
    let file = original.create_file("file", 0).unwrap();
    let bytes = vec![0x47; 9001];
    original.write_at(file.id, 0, &bytes).unwrap();
    let file = original
        .set_file_times_and_attrs(file.id, Some(0x21), Some(12), Some(34), Some(56))
        .unwrap();
    original.shutdown().unwrap();
    drop(original);
    let target = vec![root.path().join("new-a"), root.path().join("new-b")];
    let target_meta = root.path().join("new-meta");
    PoolEngine::init(
        &target,
        PoolInitOptions {
            format: usbpool_core::PoolFormat::V5,
            raid_mode: RaidMode::Raid5,
            stripe_size: 4096,
            cache_mode: CacheMode::WriteThrough,
            meta_dir: Some(target_meta.clone()),
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    success(command(&[
        "migrate-v4",
        "--source-disks",
        &paths(&source),
        "--source-meta",
        source_meta.to_str().unwrap(),
        "--target-disks",
        &paths(&target),
        "--target-meta",
        target_meta.to_str().unwrap(),
    ]));
    let pool = open(&target, &root.path().join("usb-only"));
    assert!(pool.list_dir("empty").unwrap().is_empty());
    assert_eq!(pool.stat_path("empty").unwrap().attributes, dir.attributes);
    let dst = pool.stat_path("file").unwrap();
    assert_eq!(
        (
            dst.attributes,
            dst.created_ns,
            dst.modified_ns,
            dst.accessed_ns
        ),
        (
            file.attributes,
            file.created_ns,
            file.modified_ns,
            file.accessed_ns
        )
    );
    let mut out = vec![0; bytes.len()];
    pool.read_at(dst.id, 0, &mut out).unwrap();
    assert!(out == bytes);
}
