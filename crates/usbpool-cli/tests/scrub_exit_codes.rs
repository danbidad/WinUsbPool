use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, RaidMode,
};

const STRIPE_SIZE: usize = 4096;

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
        let data = vec![0x5a; STRIPE_SIZE];
        assert_eq!(pool.write_at(file_id, 0, &data).unwrap(), data.len());
        pool.shutdown().unwrap();
        Self { temp, roots }
    }

    fn scrub(&self, flags: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_usbpool"))
            .current_dir(&self.temp.0)
            .args(["scrub", "--meta", "meta", "--disks", "member0,member1"])
            .args(flags)
            .output()
            .unwrap()
    }
}

fn damage_pack(fixture: &PoolFixture) {
    let path = fixture
        .roots
        .iter()
        .flat_map(|root| fs::read_dir(root.join("data/packs")).into_iter().flatten())
        .map(|entry| entry.unwrap().path())
        .find(|path| path.metadata().unwrap().len() > 0)
        .expect("fixture must contain a v5 pack");
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
}

fn assert_clean(output: &Output) {
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("v5 recovery: Complete (Verified)"),
        "{stdout}"
    );
}

#[test]
fn clean_pool_scrub_exits_successfully() {
    let fixture = PoolFixture::new(RaidMode::Raid0);
    assert_clean(&fixture.scrub(&[]));
    assert_clean(&fixture.scrub(&["--verify-only"]));
}

#[test]
fn raid5_scrub_exits_successfully_after_repairing_a_damaged_group() {
    let fixture = PoolFixture::new(RaidMode::Raid5);
    damage_pack(&fixture);

    let output = fixture.scrub(&[]);
    assert_clean(&output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Parity checked: 1, corrupt: 1, repaired: 1"),
        "{stdout}"
    );
    assert_clean(&fixture.scrub(&["--verify-only"]));
}

#[test]
fn raid0_scrub_fails_after_reporting_unrecoverable_data() {
    let fixture = PoolFixture::new(RaidMode::Raid0);
    damage_pack(&fixture);

    for flags in [&[][..], &["--verify-only"][..]] {
        let output = fixture.scrub(flags);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("v5 recovery: Incomplete"), "{stdout}");
        assert!(stdout.contains("lost bytes: 4096"), "{stdout}");
    }
}
