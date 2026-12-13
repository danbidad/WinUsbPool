use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, RaidMode,
};

const STRIPE_SIZE: usize = 4096;
const STRIPE_COUNT: usize = 6;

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

fn create_partial_pool(fixture: &TestDir) -> Vec<PathBuf> {
    let members = [fixture.member(0), fixture.member(1)];
    PoolEngine::init(
        &members,
        PoolInitOptions {
            meta_dir: Some(fixture.0.join("original-meta")),
            stripe_size: STRIPE_SIZE,
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            auto_tier: AutoTierConfig {
                enabled: false,
                ..AutoTierConfig::default()
            },
            ..PoolInitOptions::default()
        },
    )
    .unwrap();

    let pool = PoolEngine::open_with_options(
        &members,
        PoolOpenOptions {
            auto_tier_enabled_override: Some(false),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    // Pin each member to a distinct hub so the core rebuild regression's placement rule leaves both recoverable and missing RAID0 stripes.
    pool.set_member_hub_groups([(0, 0), (1, 1)].into());
    let file = pool.create_file("partial.bin", 0).unwrap();
    let data = (0..STRIPE_COUNT * STRIPE_SIZE)
        .map(|offset| (offset / STRIPE_SIZE + 1) as u8)
        .collect::<Vec<_>>();
    assert_eq!(pool.write_at(file.id, 0, &data).unwrap(), data.len());
    pool.flush_file(file.id).unwrap();
    pool.shutdown().unwrap();
    members.to_vec()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn rebuild_dry_run_reports_parity_space_without_changing_existing_metadata_or_members() {
    fn files(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        let mut snapshot = BTreeMap::new();
        let mut pending = vec![root.to_owned()];
        while let Some(path) = pending.pop() {
            let bytes = if path.is_dir() {
                pending.extend(
                    fs::read_dir(&path)
                        .unwrap()
                        .map(|entry| entry.unwrap().path()),
                );
                None
            } else {
                Some(fs::read(&path).unwrap())
            };
            snapshot.insert(path.strip_prefix(root).unwrap().to_owned(), bytes);
        }
        snapshot
    }

    let fixture = TestDir::new();
    let members = [fixture.member(0), fixture.member(1)];
    let meta = fixture.0.join("meta");
    PoolEngine::init(
        &members,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE_SIZE,
            raid_mode: RaidMode::Raid5,
            allow_shared_device_for_test: true,
            cache_mode: CacheMode::WriteThrough,
            reserve_percent: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&members).unwrap();
    let file = pool.create_file("parity.bin", 0).unwrap();
    let data = vec![25; STRIPE_COUNT * STRIPE_SIZE];
    assert_eq!(pool.write_at(file.id, 0, &data).unwrap(), data.len());
    pool.shutdown().unwrap();
    for member in &members {
        let backups = member.join("meta_backups");
        if backups.exists() {
            fs::remove_dir_all(backups).unwrap();
        }
        let parity = member.join("data/parity.par");
        if parity.exists() {
            fs::remove_file(parity).unwrap();
        }
    }
    fs::write(meta.join("meta.db-wal"), b"").unwrap();
    let before = files(&fixture.0);
    let preview = fixture.run_rebuild(&members, &meta, &["--dry-run"]);
    assert!(preview.status.success(), "{preview:?}");
    let preview = stdout(&preview);
    assert!(preview.contains("Dry run: true (no files modified)"));
    let parity_line = preview
        .lines()
        .find(|line| line.starts_with("Estimated parity bytes: "))
        .unwrap();
    let parity_bytes: u64 = parity_line.split_once(": ").unwrap().1.parse().unwrap();
    assert!(parity_bytes > 0);
    let json = fixture.run_rebuild(&members, &meta, &["--dry-run", "--json"]);
    assert!(json.status.success(), "{json:?}");
    let json = stdout(&json);
    assert!(json.contains("\"dry_run\":true"));
    assert!(json.contains(&format!("\"estimated_parity_bytes\":{parity_bytes},")));
    assert!(!json.contains("\"estimated_meta_bytes\":0,"));
    assert_eq!(files(&fixture.0), before);

    let apply = fixture.run_rebuild(&members, &meta, &["--force"]);
    assert!(apply.status.success(), "{apply:?}");
    let apply = stdout(&apply);
    assert!(apply.contains(parity_line));
    assert!(apply.contains("Preserved original metadata: "));
    for line in [
        "Recovered files: 1",
        "Partial files: 0",
        "Lost bytes: 0",
        "Regenerated parity groups: 6",
    ] {
        assert!(preview.contains(line), "{preview}");
        assert!(apply.contains(line), "{apply}");
    }
}

#[test]
fn rebuild_requires_opt_in_for_partial_recovery_but_reports_summary() {
    let fixture = TestDir::new();
    let members = create_partial_pool(&fixture);

    // F-05: rebuilding from one RAID0 member must print its incomplete summary
    // and exit 1 by default. --allow-partial opts into a successful exit with
    // that same summary.
    let strict = fixture.run_rebuild(&members[..1], &fixture.0.join("restored-strict"), &[]);
    assert_eq!(strict.status.code(), Some(1), "{strict:?}");
    let strict_stdout = stdout(&strict);
    assert!(strict_stdout.contains("Partial files: 1"), "{strict_stdout}");
    assert!(
        strict_stdout.contains(&format!("Lost bytes: {}", 3 * STRIPE_SIZE)),
        "{strict_stdout}"
    );
    assert!(strict_stdout.contains("Missing members: [1]"), "{strict_stdout}");
    assert!(
        String::from_utf8_lossy(&strict.stderr).contains("rebuild did not fully recover the pool"),
        "{strict:?}"
    );

    let allowed = fixture.run_rebuild(
        &members[..1],
        &fixture.0.join("restored-allowed"),
        &["--allow-partial"],
    );
    assert!(allowed.status.success(), "{allowed:?}");
    let allowed_stdout = stdout(&allowed);
    assert!(allowed_stdout.contains("Partial files: 1"), "{allowed_stdout}");
    assert!(
        allowed_stdout.contains(&format!("Lost bytes: {}", 3 * STRIPE_SIZE)),
        "{allowed_stdout}"
    );
    assert!(allowed_stdout.contains("Missing members: [1]"), "{allowed_stdout}");
}

fn create_pending_pool(fixture: &TestDir, offset: usize) -> (Vec<PathBuf>, PathBuf, u64) {
    let members = vec![fixture.member(0), fixture.member(1)];
    let meta = fixture.0.join("original-meta");
    PoolEngine::init(
        &members,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE_SIZE,
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteBack,
            reserve_percent: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = open_pending_pool(&members, &meta);
    let id = pool.create_file("x", 0).unwrap().id;
    pool.write_at(id, 0, &vec![11; 2 * STRIPE_SIZE]).unwrap();
    pool.drain_cache().unwrap();
    pool.rename("x", "x.db", false).unwrap();
    pool.write_at(id, offset as u64, &vec![22; STRIPE_SIZE])
        .unwrap();
    pool.flush_file(id).unwrap();
    pool.shutdown().unwrap();
    assert_eq!(
        PoolEngine::inspect_with_meta(&members, Some(&meta))
            .unwrap()
            .pending_dirty_stripes,
        1
    );
    (members, meta, id)
}

fn open_pending_pool(members: &[PathBuf], meta: &Path) -> PoolEngine {
    PoolEngine::open_with_options(
        members,
        PoolOpenOptions {
            meta_dir_override: Some(meta.to_path_buf()),
            destage_grace_ms: Some(60_000),
            auto_tier_enabled_override: Some(true),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn rebuild_exit_codes_for_pending_overwrites_and_appends() {
    for (offset, text_kind, json_kind) in [
        (STRIPE_SIZE, "stale-usb-available", "StaleUsbAvailable"),
        (2 * STRIPE_SIZE, "missing", "Missing"),
    ] {
        let fixture = TestDir::new();
        let (members, meta, id) = create_pending_pool(&fixture, offset);
        let retained = fixture.run_rebuild(&members, &meta, &["--force"]);
        assert_eq!(retained.status.code(), Some(0), "{retained:?}");
        assert!(stdout(&retained).contains("Lost bytes: 0"));
        let retained_json = fixture.run_rebuild(&members, &meta, &["--force", "--json"]);
        assert_eq!(retained_json.status.code(), Some(0), "{retained_json:?}");
        check_json(&retained_json, id, offset, json_kind, false);

        let lost = fixture.0.join("lost-meta");
        let strict = fixture.run_rebuild(&members, &lost, &[]);
        let allowed = fixture.run_rebuild(&members, &lost, &["--force", "--allow-partial"]);
        for (output, code) in [(&strict, 1), (&allowed, 0)] {
            assert_eq!(output.status.code(), Some(code), "{output:?}");
            let text = stdout(output);
            assert!(text.contains("Partial files: 1"), "{text}");
            assert!(text.contains("Lost bytes: 4096"), "{text}");
            assert!(
                text.contains(&format!("File {id} \"x.db\": PartialLoss")),
                "{text}"
            );
            assert!(
                text.contains(&format!("{offset}..{} {text_kind}", offset + STRIPE_SIZE)),
                "{text}"
            );
        }

        let json = fixture.run_rebuild(&members, &fixture.0.join("lost-json"), &["--json"]);
        assert_eq!(json.status.code(), Some(1), "{json:?}");
        check_json(&json, id, offset, json_kind, true);

        let pool = open_pending_pool(&members, &lost);
        let mut buf = vec![0; STRIPE_SIZE];
        assert_eq!(pool.read_at(id, 0, &mut buf).unwrap(), STRIPE_SIZE);
        assert_eq!(buf, vec![11; STRIPE_SIZE]);
        assert!(matches!(
            pool.read_at(id, offset as u64, &mut buf),
            Err(PoolError::InvalidPoolState(_))
        ));
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[cfg(windows)]
fn check_json(output: &Output, id: u64, offset: usize, kind: &str, lost: bool) {
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let file = &report["file_reports"][0];
    assert_eq!(report["file_reports"].as_array().unwrap().len(), 1);
    assert_eq!(report["partial_files"], u64::from(lost));
    assert_eq!(report["recovered_files"], u64::from(!lost));
    assert_eq!(report["loss_bytes_unknown"], false);
    assert_eq!(file["file_id"], id);
    assert_eq!(file["path"], "x.db");
    assert_eq!(file["size"], offset + STRIPE_SIZE);
    assert!(file["evidence_gen"].is_u64());
    assert_eq!(
        file["status"],
        if lost { "PartialLoss" } else { "Recovered" }
    );
    let bytes = if lost { STRIPE_SIZE } else { 0 };
    assert_eq!(file["lost_bytes"], bytes);
    assert_eq!(report["lost_bytes"], bytes);
    assert_eq!(file["lost_ranges"], report["lost_ranges"]);
    if lost {
        let range = &file["lost_ranges"][0];
        assert_eq!(file["lost_ranges"].as_array().unwrap().len(), 1);
        assert_eq!(range["offset"], offset);
        assert_eq!(range["len"], STRIPE_SIZE);
        assert_eq!(range["kind"], kind);
        assert_eq!(
            file["notes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|note| note == "stale_usb_available"),
            kind == "StaleUsbAvailable"
        );
    } else {
        assert!(file["lost_ranges"].as_array().unwrap().is_empty());
    }
}

#[cfg(not(windows))]
fn check_json(output: &Output, id: u64, offset: usize, kind: &str, lost: bool) {
    let json = stdout(output);
    assert!(json.contains(&format!("\"file_reports\":[{{\"file_id\":{id},")));
    assert!(json.contains(&format!("\"size\":{},", offset + STRIPE_SIZE)));
    if lost {
        assert!(json.contains(&format!(
            "\"offset\":{offset},\"len\":4096,\"kind\":\"{kind}\""
        )));
    } else {
        assert!(json.contains("\"status\":\"Recovered\""));
        assert!(json.contains("\"lost_ranges\":[]"));
    }
}

#[test]
fn rebuild_requires_opt_in_when_legacy_length_cannot_be_verified() {
    let fixture = TestDir::new();
    let members = create_partial_pool(&fixture);
    for member in &members {
        fs::remove_dir_all(member.join("meta_backups")).unwrap();
        fs::remove_file(member.join("data/file_meta.log")).unwrap();
    }

    let strict = fixture.run_rebuild(&members, &fixture.0.join("legacy-strict"), &["--json"]);
    assert_eq!(strict.status.code(), Some(1), "{strict:?}");
    let json = stdout(&strict);
    assert!(json.contains("\"status\":\"Unverifiable\""));
    assert!(json.contains("\"lost_bytes\":null"));
    assert!(json.contains("\"loss_bytes_unknown\":true"));
    assert!(json.contains("length_unverified_without_backup"));

    let allowed = fixture.run_rebuild(
        &members,
        &fixture.0.join("legacy-allowed"),
        &["--allow-partial"],
    );
    assert!(allowed.status.success(), "{allowed:?}");
}
