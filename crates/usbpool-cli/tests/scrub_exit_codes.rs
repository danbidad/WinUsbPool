#![cfg(windows)]

//! Scrub exit-code contract for v6.1: a clean pool exits 0 in both repair
//! and `--verify-only` modes; RAID5 damage is repaired by a plain scrub
//! (exit 0, stripe and mirror counters reported) but fails `--verify-only`;
//! RAID0 damage is unrecoverable (exit 1) in both modes. Damage is injected
//! into a v6 slab file (`data/s-*.bin`) instead of the removed v5 pack.

use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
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
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                device_identity_overrides: roots
                    .iter()
                    .enumerate()
                    .map(|(id, root)| {
                        (
                            root.clone(),
                            usbpool_core::MemberDeviceIdentity {
                                volume_id: Some(format!("test-volume-{id}")),
                                physical_disk_id: Some(id as u32),
                                transport: usbpool_core::device_id::StorageTransport::NonUsb,
                            },
                        )
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .unwrap();
        let file_id = pool.create_file("scrub.bin", 0).unwrap().id;
        let data = vec![0x5a; usbpool_core::v6::CLUSTER_SIZE];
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

/// Flip one payload byte in the first v6 slab found under `data/`.
/// Contract: v6 slabs are fixed-size `s-*.bin` files (32 MiB payload) with a
/// 8 KiB checksum file under local metadata. A single-byte flip must be caught.
fn damage_slab(fixture: &PoolFixture) {
    let path = fixture
        .roots
        .iter()
        .flat_map(|root| fs::read_dir(root.join("data")).into_iter().flatten())
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.extension().is_some_and(|ext| ext == "bin") && path.metadata().unwrap().len() > 0
        })
        .expect("fixture must contain a v6 slab file");
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
}

fn assert_clean(output: &Output) {
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("corrupt: 0, repaired: 0"),
        "clean scrub must report zero corruption: {stdout}"
    );
    assert!(
        stdout.contains("repaired: 0"),
        "clean scrub must report zero repairs: {stdout}"
    );
}

#[test]
fn clean_pool_scrub_exits_successfully() {
    // Contract: an undamaged pool scrubs clean (exit 0) both with repair and
    // with --verify-only, reporting checked stripes and zero corruption.
    let fixture = PoolFixture::new(RaidMode::Raid0);
    for flags in [&[][..], &["--verify-only"][..]] {
        let output = fixture.scrub(flags);
        assert_clean(&output);
        assert!(!String::from_utf8_lossy(&output.stdout).contains("Mirror checked:"));
    }
}

#[test]
fn raid5_scrub_repairs_damage_and_verify_only_reports_it() {
    // Contract: with RAID5 the damaged stripe is reconstructible — a plain
    // scrub repairs it (exit 0, corrupt/repaired counters >= 1) — while
    // --verify-only leaves it damaged, reports the corruption, and exits 1.
    let fixture = PoolFixture::new(RaidMode::Raid5);
    damage_slab(&fixture);

    let verify = fixture.scrub(&["--verify-only"]);
    assert_eq!(
        verify.status.code(),
        Some(1),
        "verify-only must fail on damage: {verify:?}"
    );
    let verify_stdout = String::from_utf8_lossy(&verify.stdout);
    assert!(
        verify_stdout.contains("Mirror checked: 1, corrupt: 1, repaired: 0"),
        "{verify_stdout}"
    );

    let output = fixture.scrub(&[]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Stripes checked: 1, corrupt: 1, repaired: 1"),
        "repair scrub must report the repaired stripe: {stdout}"
    );
    assert!(
        stdout.contains("Parity checked: 0, corrupt: 0, repaired: 0"),
        "mirror repair must not count as parity repair: {stdout}"
    );
    assert!(
        stdout.contains("Mirror checked: 1, corrupt: 1, repaired: 1"),
        "{stdout}"
    );
    // And the pool is now clean.
    assert_clean(&fixture.scrub(&["--verify-only"]));
}

#[test]
fn raid0_scrub_fails_after_reporting_unrecoverable_data() {
    // Contract: RAID0 has no redundant copy, so damage is unrecoverable —
    // both plain and --verify-only scrubs report corruption and exit 1.
    let fixture = PoolFixture::new(RaidMode::Raid0);
    damage_slab(&fixture);

    for flags in [&[][..], &["--verify-only"][..]] {
        let output = fixture.scrub(flags);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("Stripes checked: 1, corrupt: 1, repaired: 0"),
            "{stdout}"
        );
        assert!(!stdout.contains("Mirror checked:"), "{stdout}");
    }
}
