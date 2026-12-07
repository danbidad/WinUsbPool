use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions,
    RaidMode,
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

    fn run_rebuild(&self, members: &[PathBuf], meta: &Path, allow_partial: bool) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_usbpool"));
        command
            .current_dir(&self.0)
            .arg("rebuild")
            .arg("--disks")
            .arg(members[0].as_os_str())
            .arg("--meta")
            .arg(meta.as_os_str());
        if allow_partial {
            command.arg("--allow-partial");
        }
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
fn rebuild_requires_opt_in_for_partial_recovery_but_reports_summary() {
    let fixture = TestDir::new();
    let members = create_partial_pool(&fixture);

    // F-05: rebuilding from one RAID0 member must print its incomplete summary
    // and exit 1 by default. --allow-partial opts into a successful exit with
    // that same summary.
    let strict = fixture.run_rebuild(&members, &fixture.0.join("restored-strict"), false);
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

    let allowed = fixture.run_rebuild(&members, &fixture.0.join("restored-allowed"), true);
    assert!(allowed.status.success(), "{allowed:?}");
    let allowed_stdout = stdout(&allowed);
    assert!(allowed_stdout.contains("Partial files: 1"), "{allowed_stdout}");
    assert!(
        allowed_stdout.contains(&format!("Lost bytes: {}", 3 * STRIPE_SIZE)),
        "{allowed_stdout}"
    );
    assert!(allowed_stdout.contains("Missing members: [1]"), "{allowed_stdout}");
}
