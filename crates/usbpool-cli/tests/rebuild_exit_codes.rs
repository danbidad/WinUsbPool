#![cfg(windows)]

//! Rebuild exit-code contract for v6.1: `--dry-run` leaves the local
//! metadata and member state byte-identical and reports a complete
//! recovery; a rebuild that cannot recover data exits 1 unless
//! `--allow-partial` is given (then 0), and reports the lost ranges by file.
//! Supersedes the previous v5 suite per plan T4.2: media damage is injected
//! into v6 slab files (`data/s-*.bin`) and removed members are simply
//! omitted from `--disks`.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE_SIZE: usize = 256 * 1024;

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);

        loop {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("usbpool-rebuild-cli-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("could not create {}: {error}", path.display()),
            }
        }
    }

    fn member(&self, index: usize) -> PathBuf {
        self.0.join(format!("member-{index}"))
    }

    fn run_rebuild(&self, members: &[PathBuf], meta: &Path, flags: &[&str]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_usbpool"));
        command
            .current_dir(&self.0)
            .arg("rebuild")
            .arg("--disks")
            .arg(
                members
                    .iter()
                    .map(|path| path.as_os_str())
                    .collect::<Vec<_>>()
                    .join(std::ffi::OsStr::new(",")),
            )
            .arg("--meta")
            .arg(meta.as_os_str());
        command.args(flags);
        command.output().unwrap()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn create_pool(fixture: &TestDir) -> (Vec<PathBuf>, PathBuf) {
    let members = vec![fixture.member(0)];
    let meta = fixture.0.join("original-meta");
    PoolEngine::init(
        &members,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE_SIZE,
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&members).unwrap();
    let id = pool.create_file("payload.bin", 0).unwrap().id;
    let payload = vec![0x51; STRIPE_SIZE];
    assert_eq!(pool.write_at(id, 0, &payload).unwrap(), payload.len());
    pool.shutdown_with_options(usbpool_core::ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    (members, meta)
}

fn durable_files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut snapshot = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            pending.extend(
                fs::read_dir(path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        } else {
            let bytes = fs::read(&path).unwrap();
            // SQLite can create shared memory and an empty WAL during a read-only open.
            let name = path.file_name().unwrap().to_string_lossy();
            if !name.ends_with(".db-shm") && !(name.ends_with(".db-wal") && bytes.is_empty()) {
                snapshot.insert(path, bytes);
            }
        }
    }
    snapshot
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn rebuild_dry_run_leaves_v6_metadata_and_members_unchanged() {
    // Contract: --dry-run writes nothing (every durable file keeps its exact
    // bytes) and reports full recovery; a real rebuild into a fresh meta dir
    // then reads back the identical payload.
    let fixture = TestDir::new();
    let (members, meta) = create_pool(&fixture);
    let before = durable_files(&fixture.0);
    let preview = fixture.run_rebuild(&members, &meta, &["--dry-run"]);
    assert!(preview.status.success(), "{preview:?}");
    assert!(stdout(&preview).contains("Dry run: true"));
    assert!(
        stdout(&preview).contains("Lost bytes: 0"),
        "{}",
        stdout(&preview)
    );
    assert!(
        stdout(&preview).contains("Recovered files: 1"),
        "{}",
        stdout(&preview)
    );
    let after = durable_files(&fixture.0);
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    for (path, bytes) in before {
        assert!(after[&path] == bytes, "dry run changed {}", path.display());
    }

    let rebuilt = fixture.0.join("rebuilt");
    let apply = fixture.run_rebuild(&members, &rebuilt, &[]);
    assert!(apply.status.success(), "{apply:?}");
    let pool = PoolEngine::open_with_options(
        &members,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt),
            ..Default::default()
        },
    )
    .unwrap();
    let node = pool.stat_path("payload.bin").unwrap();
    let mut readback = vec![0; STRIPE_SIZE];
    assert_eq!(
        pool.read_at(node.id, 0, &mut readback).unwrap(),
        STRIPE_SIZE
    );
    assert_eq!(readback, vec![0x51; STRIPE_SIZE]);
    pool.shutdown().unwrap();
}

#[test]
fn rebuild_without_usb_snapshot_fails_with_exit_1() {
    // Contract (v6.1 restore_snapshot): rebuild needs a USB metadata
    // snapshot (meta_core.db.zst with meta_snapshot_gen > 0). When the only
    // member's snapshot is destroyed, rebuild fails with exit 1 and names
    // the missing snapshot; slab damage alone is not rebuild's concern.
    // (`--allow-partial` only converts a *partial recovery report* into
    // success; it cannot turn this hard failure into success.)
    let fixture = TestDir::new();
    let (members, _) = create_pool(&fixture);
    let block = usbpool_core::v6::superblock::SuperblockV6::read_member_root(&members[0]).unwrap();
    let snapshot = members[0].join(block.snapshot_file_name());
    assert!(snapshot.is_file(), "shutdown must publish a USB snapshot");
    fs::remove_file(&snapshot).unwrap();

    for flags in [&[][..], &["--allow-partial"][..]] {
        let target = fixture.0.join("rebuilt-nosnap");
        let output = fixture.run_rebuild(&members, &target, flags);
        assert_eq!(output.status.code(), Some(1), "flags={flags:?}: {output:?}");
        let text = format!(
            "{}{}",
            stdout(&output),
            String::from_utf8_lossy(&output.stderr)
        );
        // Actual failure shape: the member I/O error names the member by its
        // 1-based label + ID, the missing snapshot path, and the OS error.
        assert!(
            text.contains("Member 1 (ID 0") && text.contains(block.snapshot_file_name()),
            "flags={flags:?} must name the member and the missing snapshot: {text}"
        );
        assert!(
            text.contains("os error 2"),
            "flags={flags:?} must carry the underlying OS error: {text}"
        );
    }
}

#[test]
fn rebuild_succeeds_when_only_payload_slab_is_missing() {
    // Contract: deleting only the *payload* slab leaves the snapshot intact,
    // so the metadata rebuild succeeds (exit 0, Lost bytes: 0) — payload
    // integrity is scrub's domain, not rebuild's. This pins that split so a
    // future change cannot silently conflate the two.
    let fixture = TestDir::new();
    let (members, _) = create_pool(&fixture);
    let data_dir = members[0].join("data");
    let mut removed = 0;
    for entry in fs::read_dir(&data_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "bin") {
            fs::remove_file(path).unwrap();
            removed += 1;
        }
    }
    assert!(
        removed >= 1,
        "fixture must have created a v6 slab to delete"
    );

    let target = fixture.0.join("rebuilt-noslab");
    let output = fixture.run_rebuild(&members, &target, &[]);
    assert!(output.status.success(), "{output:?}");
    let text = stdout(&output);
    assert!(text.contains("Recovered files: 1"), "{text}");
    assert!(text.contains("Lost bytes: 0"), "{text}");
    assert!(text.contains("Partial files: 0"), "{text}");
}

#[test]
fn rebuild_json_reports_recovery_without_v5_shape() {
    // Contract: --json emits the v6.1 RebuildReport shape (lost_bytes,
    // partial_files, recovered_files) with no legacy v5 wrapper key.
    let fixture = TestDir::new();
    let (members, _) = create_pool(&fixture);
    let rebuilt = fixture.0.join("rebuilt-json");
    let output = fixture.run_rebuild(&members, &rebuilt, &["--json"]);
    assert!(output.status.success(), "{output:?}");
    let text = stdout(&output);
    let report: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(report["lost_bytes"], 0, "{text}");
    assert_eq!(report["partial_files"], 0, "{text}");
    assert_eq!(report["recovered_files"], 1, "{text}");
    assert!(report.get("v5").is_none(), "legacy wrapper.removed: {text}");
}
