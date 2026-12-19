use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE_SIZE: usize = 4096;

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
    pool.shutdown().unwrap();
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
fn rebuild_dry_run_leaves_v5_metadata_and_members_unchanged() {
    let fixture = TestDir::new();
    let (members, meta) = create_pool(&fixture);
    let before = durable_files(&fixture.0);
    let preview = fixture.run_rebuild(&members, &meta, &["--dry-run"]);
    assert!(preview.status.success(), "{preview:?}");
    assert!(stdout(&preview).contains("Dry run: true"));
    assert!(stdout(&preview).contains("v5 recovery: Complete"));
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
fn rebuild_requires_opt_in_for_v5_data_loss_and_reports_lost_ranges() {
    let fixture = TestDir::new();
    let (members, _) = create_pool(&fixture);
    for entry in fs::read_dir(members[0].join("data/packs")).unwrap() {
        fs::remove_file(entry.unwrap().path()).unwrap();
    }

    for (flags, code) in [(&[][..], 1), (&["--allow-partial"][..], 0)] {
        let target = fixture.0.join(format!("rebuilt-{code}"));
        let output = fixture.run_rebuild(&members, &target, flags);
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        let text = stdout(&output);
        assert!(text.contains("v5 recovery: Incomplete"), "{text}");
        assert!(text.contains("Partial files: 1"), "{text}");
        assert!(
            text.contains(&format!("Lost bytes: {STRIPE_SIZE}")),
            "{text}"
        );
        assert!(text.contains("payload.bin"), "{text}");
        assert!(
            text.contains(&format!("0..{STRIPE_SIZE} missing")),
            "{text}"
        );
    }
}
