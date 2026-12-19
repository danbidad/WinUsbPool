#![cfg(windows)]

use std::fs::{self, OpenOptions};
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use usbpool_core::{PoolEngine, PoolOpenOptions};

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
fn legacy_commands_and_options_are_rejected_by_the_parser() {
    for args in [
        &["migrate-v4"][..],
        &["init", "--format-version", "4"],
        &["mount", "--require-usb-backup"],
        &["daemon", "--require-usb-backup", "--pipe"],
        &["scrub", "--incremental"],
        &["scrub", "--resume"],
        &["scrub", "--include-local-cache"],
        &["scrub", "--stale-after-secs", "1"],
        &["scrub", "--full-interval-secs", "1"],
    ] {
        let output = command(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        let rejected = if args[0] == "init" {
            args[2]
        } else {
            args.get(1).copied().unwrap_or(args[0])
        };
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(rejected), "{args:?}: {stderr}");
    }
}
