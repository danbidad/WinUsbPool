use std::path::{Path, PathBuf};

use usbpool_core::{
    MemberDeviceIdentity, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const PROTECTED_MODES: [(RaidMode, u8); 2] = [(RaidMode::Raid5, 1), (RaidMode::Raid0, 2)];

fn roots(base: &Path) -> [PathBuf; 2] {
    [base.join("member0"), base.join("member1")]
}

fn options(base: &Path, raid_mode: RaidMode, pack_replication: u8) -> PoolInitOptions {
    PoolInitOptions {
        meta_dir: Some(base.join("metadata")),
        stripe_size: 4096,
        reserve_percent: 0,
        raid_mode,
        pack_replication,
        ..Default::default()
    }
}

fn identity(volume: &str, disk: u32) -> MemberDeviceIdentity {
    MemberDeviceIdentity {
        volume_id: Some(volume.into()),
        physical_disk_id: Some(disk),
    }
}

#[cfg(windows)]
#[test]
fn raid0_counts_two_local_folders_as_one_volume() {
    let temp = tempfile::tempdir().unwrap();
    let roots = roots(temp.path());
    PoolEngine::init(&roots, options(temp.path(), RaidMode::Raid0, 1)).unwrap();
    let pool = PoolEngine::open(&roots).unwrap();
    let space = pool.volume_space().unwrap();
    assert_eq!(space.members[0].total_bytes, space.members[1].total_bytes);
    assert_eq!(space.effective_total_bytes, space.members[0].total_bytes);
    assert_eq!(space.effective_free_bytes, space.members[0].free_bytes);
    assert_eq!(space.physical_usable_total_bytes, space.members[0].total_bytes);
    assert_eq!(space.physical_usable_free_bytes, space.members[0].free_bytes);
    assert_eq!(pool.device_topology_report().shared_volume_groups, [vec![0, 1]]);
    pool.shutdown().unwrap();

    let info = PoolEngine::inspect(&roots).unwrap();
    assert_eq!(info.effective_total_bytes, space.effective_total_bytes);
    assert_eq!(info.device_topology.shared_volume_groups, [vec![0, 1]]);
}

#[test]
fn protected_pools_reject_shared_or_unidentified_devices() {
    for (mode, replicas) in PROTECTED_MODES {
        for (second_identity, reason) in [
            (identity("volume-a", 1), "shared volume groups: [[0, 1]]"),
            (identity("volume-b", 1), "shared physical disk groups: [[0, 1]]"),
            (MemberDeviceIdentity::default(), "unidentifiable members: [1]"),
            (
                MemberDeviceIdentity {
                    volume_id: None,
                    physical_disk_id: Some(2),
                },
                "unidentifiable members: [1]",
            ),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let roots = roots(temp.path());
            let mut opts = options(temp.path(), mode, replicas);
            opts.device_identity_overrides = [
                (roots[0].clone(), identity("volume-a", 1)),
                (roots[1].clone(), second_identity),
            ]
            .into();
            let error = PoolEngine::init(&roots, opts).unwrap_err();
            assert!(
                matches!(error, PoolError::InvalidConfig(ref message)
                    if message.contains(reason) && message.contains("--allow-shared-device-for-test")),
                "{error}"
            );
            assert!(roots.iter().all(|root| !root.exists()));
            assert!(!temp.path().join("metadata").exists());
        }
    }
}

#[test]
fn protected_pools_accept_and_count_two_independent_devices() {
    for (mode, replicas) in PROTECTED_MODES {
        let temp = tempfile::tempdir().unwrap();
        let roots = roots(temp.path());
        let mut opts = options(temp.path(), mode, replicas);
        opts.device_identity_overrides = [
            (roots[0].clone(), identity("volume-a", 1)),
            (roots[1].clone(), identity("volume-b", 2)),
        ]
        .into();
        let open_opts = PoolOpenOptions {
            device_identity_overrides: opts.device_identity_overrides.clone(),
            ..Default::default()
        };
        PoolEngine::init(&roots, opts).unwrap();
        let pool = PoolEngine::open_with_options(&roots, open_opts).unwrap();
        let report = pool.device_topology_report();
        assert!(report.protection_fault_domain_satisfied);
        assert_eq!(report.independent_physical_devices, 2);
        assert!(report.shared_volume_groups.is_empty());
        assert!(report.shared_physical_disk_groups.is_empty());

        let space = pool.volume_space().unwrap();
        let total: u64 = space.members.iter().map(|member| member.total_bytes).sum();
        let free: u64 = space.members.iter().map(|member| member.free_bytes).sum();
        assert_eq!(space.physical_usable_total_bytes, total);
        assert_eq!(space.physical_usable_free_bytes, free);
        if mode == RaidMode::Raid0 {
            assert_eq!(space.effective_total_bytes, total);
            assert_eq!(space.effective_free_bytes, free);
        } else {
            assert!(space.effective_total_bytes > 0);
            assert!(space.effective_total_bytes <= space.members[0].total_bytes);
        }
        pool.shutdown().unwrap();
    }
}

#[test]
fn test_bypass_preserves_shared_device_diagnostics() {
    for (mode, replicas) in PROTECTED_MODES {
        let temp = tempfile::tempdir().unwrap();
        let roots = roots(temp.path());
        let mut opts = options(temp.path(), mode, replicas);
        opts.allow_shared_device_for_test = true;
        opts.device_identity_overrides = [
            (roots[0].clone(), identity("volume-a", 1)),
            (roots[1].clone(), identity("volume-a", 1)),
        ]
        .into();
        let open_opts = PoolOpenOptions {
            device_identity_overrides: opts.device_identity_overrides.clone(),
            ..Default::default()
        };
        PoolEngine::init(&roots, opts).unwrap();
        let pool = PoolEngine::open_with_options(&roots, open_opts).unwrap();
        let report = pool.device_topology_report();
        assert!(!report.protection_fault_domain_satisfied);
        assert_eq!(report.independent_physical_devices, 1);
        assert_eq!(report.shared_volume_groups, [vec![0, 1]]);
        assert_eq!(report.shared_physical_disk_groups, [vec![0, 1]]);
        let space = pool.volume_space().unwrap();
        assert_eq!(space.physical_usable_total_bytes, space.members[0].total_bytes);
        pool.shutdown().unwrap();
    }
}

#[test]
fn protected_add_requires_its_own_test_bypass() {
    let temp = tempfile::tempdir().unwrap();
    let roots = roots(temp.path());
    let mut opts = options(temp.path(), RaidMode::Raid5, 1);
    opts.allow_shared_device_for_test = true;
    let manifest = PoolEngine::init(&roots, opts).unwrap();
    let new_root = temp.path().join("member2");

    let error = PoolEngine::add_member(&manifest.meta_dir, &roots, &new_root, false).unwrap_err();
    assert!(
        matches!(error, PoolError::InvalidConfig(ref message)
            if message.contains("--allow-shared-device-for-test")),
        "{error}"
    );
    assert!(!new_root.exists());
    let id = PoolEngine::add_member_with_options(&manifest.meta_dir, &roots, &new_root, false, true)
        .unwrap();
    assert_eq!(id, 2);
}
