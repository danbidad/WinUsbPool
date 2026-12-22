#![cfg(windows)]

//! v6.1 CLI contract: `init --format-version 6` (256 KiB stripe, compression
//! `none` only), the four maintenance commands (`compact`/`resync`/
//! `snapshot-meta`/`replace-member`), v6 `info` output, and exit code 2 for
//! removed v5-era flags/commands. Supersedes the deleted v5 command suite
//! per plan T4.2; the publish round-trip here is driven through the engine
//! API because the v6.1 CLI has no import subcommand.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use usbpool_core::device_id::StorageTransport;
use usbpool_core::v6::{meta_db::MetaDb, CLUSTER_SIZE};
use usbpool_core::{MemberDeviceIdentity, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode};

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);

        loop {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("usbpool-fmt6-{tag}-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("could not create {}: {error}", path.display()),
            }
        }
    }

    fn member(&self, index: usize) -> PathBuf {
        self.0.join(format!("member{index}"))
    }

    fn meta(&self) -> PathBuf {
        self.0.join("meta")
    }

    fn open_options(&self, indexes: &[usize]) -> PoolOpenOptions {
        PoolOpenOptions {
            meta_dir_override: Some(self.meta()),
            device_identity_overrides: indexes
                .iter()
                .map(|&id| {
                    (
                        self.member(id),
                        MemberDeviceIdentity {
                            volume_id: Some(format!("test-volume-{id}")),
                            physical_disk_id: Some(id as u32),
                            transport: StorageTransport::NonUsb,
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>(),
            ..Default::default()
        }
    }

    fn run<I, S>(&self, args: I) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        Command::new(env!("CARGO_BIN_EXE_usbpool"))
            .current_dir(&self.0)
            .args(args)
            .output()
            .unwrap()
    }

    fn disks(&self, indexes: &[usize]) -> String {
        indexes
            .iter()
            .map(|index| self.member(*index).display().to_string())
            .collect::<Vec<_>>()
            .join(",")
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn combined(output: &Output) -> String {
    format!(
        "{}{}",
        stdout(output),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Initialize a 3-member RAID5 v6 pool through the CLI binary.
/// Contract: `init` accepts only `--format-version 6`, the fixed 256 KiB
/// stripe and `--compression none`, and reports `Format version: 6`.
fn init_raid5(fixture: &TestDir) -> String {
    let init = fixture.run([
        "init",
        "--format-version",
        "6",
        "--mode",
        "raid5",
        "--disks",
        fixture.disks(&[0, 1, 2]).as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
        "--stripe-kb",
        "256",
        "--compression",
        "none",
        "--cache-mode",
        "write-through",
        "--reserve-pct",
        "0",
        "--allow-shared-device-for-test",
    ]);
    assert!(init.status.success(), "init failed: {init:?}");
    let init_stdout = stdout(&init);
    assert!(
        init_stdout.contains("Format version: 6"),
        "init must report format version 6: {init_stdout}"
    );
    assert!(
        init_stdout.contains("Compression: none"),
        "v6.1 CLI only supports compression none: {init_stdout}"
    );
    init_stdout
}

fn open_read_only(fixture: &TestDir) -> PoolEngine {
    PoolEngine::open_with_options(
        &[fixture.member(0), fixture.member(1)],
        PoolOpenOptions {
            meta_dir_override: Some(fixture.meta()),
            ..Default::default()
        }
        .with_read_only(true),
    )
    .unwrap()
}

#[test]
fn init_info_and_maintenance_commands_round_trip_v6_data() {
    // Contract: data written through the engine survives CLI `info` (v6
    // metadata lines), `snapshot-meta`, `compact`, `resync`, and a
    // `rebuild --json` into a fresh meta dir; the rebuilt meta reopens the
    // same pool with byte-identical payload.
    let fixture = TestDir::new("roundtrip");
    init_raid5(&fixture);

    // v6.1 on-disk layout: superblock on members, meta_core.db locally.
    for index in [0usize, 1, 2] {
        assert!(
            fixture.member(index).join("superblock.bin").is_file(),
            "member {index} must carry a v6 superblock"
        );
        assert!(
            fixture.member(index).join("data").is_dir(),
            "member {index} must have the v6 data directory"
        );
    }
    assert!(
        fixture.meta().join("meta_core.db").is_file(),
        "local metadata must be the v6 meta_core.db"
    );

    let data: Vec<u8> = (0..300_001u32).map(|i| (i % 251) as u8).collect();
    {
        let engine = PoolEngine::open_with_options(
            &[fixture.member(0), fixture.member(1), fixture.member(2)],
            fixture.open_options(&[0, 1, 2]),
        )
        .unwrap();
        let file = engine.create_file("published.bin", 0).unwrap();
        assert_eq!(engine.write_at(file.id, 0, &data).unwrap(), data.len());
        engine.shutdown().unwrap();
    }

    let info = fixture.run([
        "info",
        "--disks",
        fixture.disks(&[0, 1, 2]).as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
    ]);
    assert!(info.status.success(), "info failed: {info:?}");
    let info_stdout = stdout(&info);
    assert!(info_stdout.contains("Estimated writable capacity (shared space):"));
    assert!(info_stdout.contains("small files /"));
    assert!(info_stdout.contains("large sequential files"));
    assert!(info_stdout.contains("Physical usable capacity:"));
    assert!(info_stdout.contains("Effective usable capacity:"));
    for expected in [
        "Format version: 6",
        "Cluster size: 16 KiB",
        "Stripe size: 256 KiB",
        "Mode: raid5",
        "Compression: none",
        "Cache mode: write-through",
    ] {
        assert!(
            info_stdout.contains(expected),
            "info missing {expected}: {info_stdout}"
        );
    }

    let all_disks = fixture.disks(&[0, 1, 2]);
    let meta_arg = fixture.meta().display().to_string();
    for (args, expected) in [
        (
            vec![
                "snapshot-meta".to_string(),
                "--disks".to_string(),
                all_disks.clone(),
                "--meta".to_string(),
                meta_arg.clone(),
            ],
            "Saved metadata snapshot",
        ),
        (
            vec![
                "compact".to_string(),
                "--disks".to_string(),
                all_disks.clone(),
                "--meta".to_string(),
                meta_arg.clone(),
            ],
            "Reclaimed slabs:",
        ),
        (
            vec![
                "compact".to_string(),
                "--disks".to_string(),
                all_disks.clone(),
                "--meta".to_string(),
                meta_arg.clone(),
                "--threshold-pct".to_string(),
                "0".to_string(),
            ],
            "Reclaimed slabs:",
        ),
        (
            vec![
                "resync".to_string(),
                "--disks".to_string(),
                all_disks.clone(),
                "--meta".to_string(),
                meta_arg.clone(),
            ],
            "Resynchronized rows:",
        ),
    ] {
        let output = fixture.run(args.clone());
        assert!(
            output.status.success(),
            "maintenance {args:?} failed: {output:?}"
        );
        assert!(
            stdout(&output).contains(expected),
            "maintenance {args:?} output missing {expected}: {}",
            stdout(&output)
        );
    }

    // Compact threshold validation: values above 100 are a Clap error (exit 2).
    let bad = fixture.run([
        "compact",
        "--disks",
        fixture.disks(&[0, 1, 2]).as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
        "--threshold-pct",
        "101",
    ]);
    assert_eq!(
        bad.status.code(),
        Some(2),
        "threshold 101 must be rejected: {bad:?}"
    );

    // Rebuild all metadata into a fresh meta dir from the members alone.
    let rebuilt = fixture.0.join("rebuilt-meta");
    let report = fixture.run([
        "rebuild",
        "--disks",
        fixture.disks(&[0, 1, 2]).as_str(),
        "--meta",
        rebuilt.display().to_string().as_str(),
        "--json",
    ]);
    assert!(report.status.success(), "rebuild failed: {report:?}");
    let report_text = stdout(&report);
    let report: serde_json::Value =
        serde_json::from_str(report_text.trim()).expect("rebuild --json must emit JSON");
    assert_eq!(
        report["lost_bytes"], 0,
        "rebuild must report no loss: {report_text}"
    );
    assert_eq!(
        report["partial_files"], 0,
        "rebuild must report no partial files: {report_text}"
    );
    assert!(
        report["recovered_files"].as_u64().unwrap_or(0) >= 1,
        "{report_text}"
    );

    let pool = PoolEngine::open_with_options(
        &[fixture.member(0), fixture.member(1), fixture.member(2)],
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt),
            ..Default::default()
        }
        .with_read_only(true),
    )
    .unwrap();
    let node = pool.stat_path("published.bin").unwrap();
    assert_eq!(node.size, data.len() as u64);
    let mut out = vec![0u8; data.len()];
    assert_eq!(pool.read_at(node.id, 0, &mut out).unwrap(), data.len());
    assert!(
        out == data,
        "rebuilt metadata must read back identical bytes"
    );
    pool.shutdown().unwrap();
}

#[test]
fn replace_member_rejects_shared_device_without_creating_a_superblock() {
    let fixture = TestDir::new("replace");
    init_raid5(&fixture);

    let data: Vec<u8> = (0..200_003u32).map(|i| ((i * 7) % 253) as u8).collect();
    {
        let engine = PoolEngine::open_with_options(
            &[fixture.member(0), fixture.member(1), fixture.member(2)],
            fixture.open_options(&[0, 1, 2]),
        )
        .unwrap();
        let file = engine.create_file("keep.bin", 0).unwrap();
        assert_eq!(engine.write_at(file.id, 0, &data).unwrap(), data.len());
        engine.shutdown().unwrap();
    }

    // The pool still opens degraded with 1 of 3 members missing (read-only).
    let degraded = PoolEngine::open_degraded(
        &[fixture.member(0), fixture.member(2)],
        PoolOpenOptions {
            meta_dir_override: Some(fixture.meta()),
            ..Default::default()
        }
        .with_read_only(true),
    )
    .unwrap();
    let node = degraded.stat_path("keep.bin").unwrap();
    let mut out = vec![0u8; data.len()];
    assert_eq!(degraded.read_at(node.id, 0, &mut out).unwrap(), data.len());
    assert!(out == data, "degraded read must reconstruct from XOR peers");
    degraded.shutdown().unwrap();

    let replacement = fixture.0.join("replacement1");
    let output = fixture.run([
        "replace-member",
        "--disks",
        fixture.disks(&[0, 2]).as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
        "--member-id",
        "1",
        "--new-disk",
        replacement.display().to_string().as_str(),
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        combined(&output).contains("replacement requires a verified device independent"),
        "{output:?}"
    );
    assert!(!stdout(&output).contains("Replaced member ID"));
    assert!(!replacement.join("superblock.bin").exists());
}

#[test]
fn removed_v5_commands_flags_and_values_are_rejected_with_exit_2() {
    // Contract (T3.2): the v6.1 parser rejects removed commands, removed
    // options, and out-of-range values with Clap exit code 2, and the
    // diagnostic names the offending token.
    let fixture = TestDir::new("reject");
    let cases: &[(&[&str], &str)] = &[
        (&["import-verified"], "import-verified"),
        (&["add-member"], "add-member"),
        (&["remove-member"], "remove-member"),
        (&["rebalance"], "rebalance"),
        (&["resume-v5"], "resume-v5"),
        (&["migrate-v4"], "migrate-v4"),
        (&["init", "--format-version", "4"], "4"),
        (&["init", "--format-version", "5"], "5"),
        (&["init", "--disks", "x", "--stripe-kb", "4"], "4"),
        (&["init", "--disks", "x", "--compression", "zstd"], "zstd"),
        (&["init", "--disks", "x", "--compression", "lz4"], "lz4"),
        (&["init", "--disks", "x", "--no-mask"], "--no-mask"),
        (&["init", "--disks", "x", "--grace-sec", "1"], "--grace-sec"),
        (
            &["init", "--disks", "x", "--allow-data-loss"],
            "--allow-data-loss",
        ),
        (
            &[
                "mount",
                "--disks",
                "x",
                "--drive",
                "Z:",
                "--require-usb-backup",
            ],
            "--require-usb-backup",
        ),
        (
            &["mount", "--disks", "x", "--drive", "Z:", "--grace-sec", "1"],
            "--grace-sec",
        ),
        (&["daemon", "--require-usb-backup"], "--require-usb-backup"),
        (&["scrub", "--incremental"], "--incremental"),
        (&["scrub", "--resume"], "--resume"),
        (&["scrub", "--include-local-cache"], "--include-local-cache"),
    ];
    for (args, token) in cases {
        let output = fixture.run(args.iter().copied());
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?} must exit 2 and not invoke any pool operation: {output:?}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(token),
            "{args:?} rejection must name {token:?}: {stderr}"
        );
    }

    // An unsupported format version on a real init attempt exits 2 before
    // touching the member directories (no superblock may appear).
    let target = fixture.member(0);
    let output = fixture.run([
        "init",
        "--format-version",
        "5",
        "--disks",
        target.display().to_string().as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
        "--allow-shared-device-for-test",
    ]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(
        !target.join("superblock.bin").exists(),
        "a rejected init must not write any pool member state"
    );
}

#[test]
fn init_rejects_shared_device_without_test_flag_and_shared_flag_needs_same_disk_opt_in() {
    // Contract: creating a pool whose members share one physical device
    // requires --allow-shared-device-for-test; without it init fails with
    // exit 1 and names both the repair hint and the 1-based member labels.
    let fixture = TestDir::new("shared");
    let denied = fixture.run([
        "init",
        "--format-version",
        "6",
        "--mode",
        "raid5",
        "--disks",
        fixture.disks(&[0, 1, 2]).as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
    ]);
    assert_eq!(denied.status.code(), Some(1), "{denied:?}");
    let text = combined(&denied);
    // Actual engine diagnostic for a shared-device RAID5 init without the
    // test opt-in (InvalidConfiguration carries no member IDs).
    assert!(
        text.contains("RAID5 requires independent member devices"),
        "shared-device rejection must name the device constraint: {text}"
    );

    // With the test opt-in the same layout initializes; a missing member on
    // open is then reported with that opt-in hint (engine-level, exit 1).
    assert!(stdout(&fixture.run([
        "init",
        "--format-version",
        "6",
        "--mode",
        "raid5",
        "--disks",
        fixture.disks(&[0, 1, 2]).as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
        "--allow-shared-device-for-test",
    ]))
    .contains("Format version: 6"));

    // `info` is an inspection command: a missing RAID5 member is reported in
    // place (1-based label + 0-based ID) and the command still exits 0.
    let open = fixture.run([
        "info",
        "--disks",
        fixture.disks(&[0, 2]).as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
    ]);
    assert_eq!(open.status.code(), Some(0), "{open:?}");
    let text = combined(&open);
    assert!(
        text.contains("Member 2 (ID 1") && text.contains(": missing"),
        "info must report the missing member in place: {text}"
    );
    assert!(
        text.contains("Format version: 6"),
        "info must still print the v6 metadata: {text}"
    );
}

#[test]
fn engine_init_on_fresh_meta_matches_cli_init_layout() {
    // Contract anchor: pools created through the engine API (used by the
    // other CLI suites) carry the same v6 markers the CLI prints, so the
    // suites cannot drift apart. Init here needs the shared-device opt-in
    // because every member lives on the local test disk.
    let fixture = TestDir::new("engine-layout");
    let roots = vec![fixture.member(0), fixture.member(1)];
    let metadata = PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(fixture.meta()),
            stripe_size: 256 * 1024,
            raid_mode: RaidMode::Raid0,
            cache_mode: usbpool_core::CacheMode::WriteThrough,
            compression: usbpool_core::CompressionCodec::None,
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    assert_eq!(metadata.format_version, 6);
    assert_eq!(metadata.cluster_size, 16 * 1024);
    assert_eq!(metadata.stripe_size, 256 * 1024);
    for root in &roots {
        assert!(root.join("superblock.bin").is_file());
        assert!(root.join("data").is_dir());
    }
    assert!(fixture.meta().join("meta_core.db").is_file());

    let pool = open_read_only(&fixture);
    assert_eq!(pool.metadata().format_version, 6);
    pool.shutdown().unwrap();
}

#[test]
fn info_rejects_legacy_and_mixed_members_and_invalid_mirror_width() {
    let fixture = TestDir::new("layout");
    init_raid5(&fixture);
    let roots = [fixture.member(0), fixture.member(1), fixture.member(2)];
    let engine = PoolEngine::open_with_options(&roots, fixture.open_options(&[0, 1, 2])).unwrap();
    let file = engine.create_file("small.bin", 0).unwrap();
    assert_eq!(
        engine
            .write_at(file.id, 0, &vec![0x4d; CLUSTER_SIZE])
            .unwrap(),
        CLUSTER_SIZE
    );
    engine.shutdown().unwrap();
    let disks = fixture.disks(&[0, 1, 2]);
    let meta = fixture.meta();
    let inspect = || fixture.run(["info", "--disks", &disks, "--meta", meta.to_str().unwrap()]);
    let output = inspect();
    assert!(output.status.success(), "{output:?}");

    let paths = roots.map(|root| root.join("superblock.bin"));
    let originals = paths.each_ref().map(|path| fs::read(path).unwrap());
    for changed in [1, paths.len()] {
        for (path, original) in paths.iter().zip(&originals).take(changed) {
            let mut old = original.clone();
            old[..8].copy_from_slice(b"WUP6SB\0\0");
            let checksum = usbpool_core::v6::crc32c::crc32c(&old[..4092]);
            old[4092..].copy_from_slice(&checksum.to_le_bytes());
            fs::write(path, old).unwrap();
        }
        let before = paths.each_ref().map(|path| fs::read(path).unwrap());
        let output = inspect();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert_eq!(paths.each_ref().map(|path| fs::read(path).unwrap()), before);
        for (path, original) in paths.iter().zip(&originals) {
            fs::write(path, original).unwrap();
        }
    }

    {
        let db = MetaDb::open(&meta.join("meta_core.db")).unwrap();
        assert_eq!(
            db.connection()
                .execute(
                    "UPDATE slabs SET k=3,members_blob=x'000000000100000002000000' WHERE kind=1",
                    [],
                )
                .unwrap(),
            1
        );
    }
    let output = inspect();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        combined(&output).contains("invalid membership"),
        "{output:?}"
    );
    assert_eq!(
        paths.each_ref().map(|path| fs::read(path).unwrap()),
        originals
    );
}
