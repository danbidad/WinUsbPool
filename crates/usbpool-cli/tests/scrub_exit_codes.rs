use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use usbpool_core::io::shard_path;
use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, RaidMode,
};

const STRIPE_SIZE: usize = 4096;
const STRIPE_COUNT: usize = 6;

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);

        loop {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("usbpool-scrub-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("could not create {}: {error}", path.display()),
            }
        }
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct PoolFixture {
    temp: TestDir,
    roots: [PathBuf; 2],
    file_id: u64,
}

impl PoolFixture {
    fn new(raid_mode: RaidMode) -> Self {
        let temp = TestDir::new();
        let roots = [temp.0.join("member0"), temp.0.join("member1")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.0.join("meta")),
                stripe_size: STRIPE_SIZE,
                raid_mode,
                allow_shared_device_for_test: true,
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
        let pool = PoolEngine::open(&roots).unwrap();
        let file_id = pool.create_file("scrub.bin", 0).unwrap().id;
        let data = vec![0x5a; STRIPE_SIZE * STRIPE_COUNT];
        assert_eq!(pool.write_at(file_id, 0, &data).unwrap(), data.len());
        pool.shutdown().unwrap();
        Self {
            temp,
            roots,
            file_id,
        }
    }

    fn scrub(&self) -> Output {
        Command::new(env!("CARGO_BIN_EXE_usbpool"))
            .current_dir(&self.temp.0)
            .args(["scrub", "--meta", "meta", "--disks", "member0,member1"])
            .output()
            .unwrap()
    }
}

fn flip_one_bit(paths: impl IntoIterator<Item = PathBuf>) {
    let path = paths
        .into_iter()
        .find(|path| path.metadata().is_ok_and(|metadata| metadata.len() > 0))
        .expect("fixture must contain an on-member data file");
    let mut bytes = fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(path, bytes).unwrap();
}

fn assert_clean(output: &Output) {
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(&format!(
            "Stripes checked: {STRIPE_COUNT}, corrupt: 0, repaired: 0"
        )),
        "{stdout}"
    );
    for category in ["Parity checked: ", "Packs checked: "] {
        assert!(
            stdout
                .lines()
                .any(|line| line.starts_with(category)
                    && line.ends_with(", corrupt: 0, repaired: 0")),
            "{stdout}"
        );
    }
}

#[test]
fn clean_pool_scrub_exits_successfully() {
    // A clean pool with stored stripes must print zero corruption and exit successfully.
    let fixture = PoolFixture::new(RaidMode::Raid0);
    assert_clean(&fixture.scrub());
}

#[test]
fn raid5_scrub_exits_successfully_after_repairing_parity() {
    // Repairing a single bit of parity corruption must succeed and persist across CLI invocations.
    let fixture = PoolFixture::new(RaidMode::Raid5);
    flip_one_bit(
        fixture
            .roots
            .iter()
            .map(|root| root.join("data/parity.par")),
    );

    let output = fixture.scrub();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("Parity checked: ")
                && line.ends_with(", corrupt: 1, repaired: 1")),
        "{stdout}"
    );
    assert_clean(&fixture.scrub());
}

#[test]
fn raid0_scrub_fails_after_reporting_unrepaired_shard() {
    // RAID0 cannot repair a bit flip, so scrub must print the stripe error and fail.
    let fixture = PoolFixture::new(RaidMode::Raid0);
    flip_one_bit(
        fixture
            .roots
            .iter()
            .map(|root| shard_path(root, fixture.file_id)),
    );

    let output = fixture.scrub();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(&format!(
            "Stripes checked: {STRIPE_COUNT}, corrupt: 1, repaired: 0"
        )),
        "{stdout}"
    );
    assert!(stdout.contains("stripe CRC32 mismatch"), "{stdout}");
}
