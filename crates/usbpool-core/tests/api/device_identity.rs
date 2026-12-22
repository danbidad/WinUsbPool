use usbpool_core::device_id::StorageTransport;
use usbpool_core::{
    MemberDeviceIdentity, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
};

#[test]
fn raid5_requires_independent_devices_at_creation_and_reports_existing_members() {
    for (volume, disk, usb, independent) in [
        (Some("A"), Some(2), Some("usb-b"), false),
        (Some("b"), Some(1), Some("usb-b"), false),
        (Some("b"), Some(2), Some("USB-A"), false),
        (Some("b"), Some(2), None, false),
        (Some("b"), Some(2), Some("usb-b"), true),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member-0"), temp.path().join("member-1")];
        let identities = [
            (
                roots[0].clone(),
                identity(Some("a"), Some(1), Some("usb-a")),
            ),
            (roots[1].clone(), identity(volume, disk, usb)),
        ]
        .into();
        let opts = PoolInitOptions {
            meta_dir: Some(temp.path().join("meta")),
            raid_mode: RaidMode::Raid5,
            device_identity_overrides: identities,
            ..Default::default()
        };
        if !independent {
            assert!(matches!(
                PoolEngine::init(&roots, opts.clone()),
                Err(PoolError::InvalidConfig(_))
            ));
            assert!(roots.iter().all(|root| !root.exists()));
        }
        let open_opts = PoolOpenOptions {
            device_identity_overrides: opts.device_identity_overrides.clone(),
            ..Default::default()
        };
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                allow_shared_device_for_test: !independent,
                ..opts
            },
        )
        .unwrap();
        let pool = PoolEngine::open_with_options(&roots, open_opts).unwrap();
        let topology = pool.device_topology_report();
        assert_eq!(topology.protection_fault_domain_satisfied, independent);
        if volume == Some("A") {
            assert_eq!(topology.shared_volume_groups, [vec![0, 1]]);
        }
        if disk == Some(1) {
            assert_eq!(topology.shared_physical_disk_groups, [vec![0, 1]]);
        }
        if usb == Some("USB-A") {
            assert_eq!(topology.shared_usb_device_groups, [vec![0, 1]]);
            assert_eq!(topology.independent_physical_devices, 1);
        }
        if usb.is_none() {
            assert_eq!(topology.unidentifiable_members, [1]);
        }
        let first = &topology.members[0].identity;
        let second = &topology.members[1].identity;
        assert_eq!(first.is_independent_of(second), independent);
        assert_eq!(first.shares_usb_hub(second), usb.is_some());
        pool.shutdown().unwrap();
    }
}

#[test]
fn resync_and_replacement_use_open_session_identities() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("member-0"), temp.path().join("member-1")];
    let shared = temp.path().join("shared-lun");
    let unknown = temp.path().join("unknown");
    let independent = temp.path().join("independent");
    let first = identity(Some("a"), Some(1), Some("usb-a"));
    let second = identity(Some("b"), Some(2), Some("usb-b"));
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.path().join("meta")),
            raid_mode: RaidMode::Raid5,
            device_identity_overrides: [
                (roots[0].clone(), first.clone()),
                (roots[1].clone(), second.clone()),
            ]
            .into(),
            ..Default::default()
        },
    )
    .unwrap();

    let pool = PoolEngine::open_degraded(
        &roots[1..],
        PoolOpenOptions {
            device_identity_overrides: [
                (roots[1].clone(), second.clone()),
                (roots[0].clone(), identity(Some("a"), Some(1), None)),
            ]
            .into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(pool.device_topology_report().members[0].member_idx, 1);
    pool.resync_members(&roots).unwrap();
    assert_eq!(pool.device_topology_report().unidentifiable_members, [0]);
    pool.shutdown().unwrap();
    drop(pool);

    let pool = PoolEngine::open_degraded(
        &roots[..1],
        PoolOpenOptions {
            device_identity_overrides: [
                (roots[0].clone(), first),
                (shared.clone(), identity(Some("c"), Some(3), Some("usb-a"))),
                (unknown.clone(), identity(Some("d"), Some(4), None)),
                (
                    independent.clone(),
                    identity(Some("e"), Some(5), Some("usb-e")),
                ),
            ]
            .into(),
            ..Default::default()
        },
    )
    .unwrap();
    for rejected in [&shared, &unknown] {
        assert!(matches!(
            pool.rebuild_replaced_member(1, rejected),
            Err(PoolError::InvalidConfig(_))
        ));
        assert!(!rejected.exists());
    }
    pool.rebuild_replaced_member(1, &independent).unwrap();
    assert!(
        pool.device_topology_report()
            .protection_fault_domain_satisfied
    );
    pool.shutdown().unwrap();
}

fn identity(volume: Option<&str>, disk: Option<u32>, usb: Option<&str>) -> MemberDeviceIdentity {
    MemberDeviceIdentity {
        volume_id: volume.map(str::to_owned),
        physical_disk_id: disk,
        transport: usb.map_or(StorageTransport::Unknown, |id| StorageTransport::Usb {
            device_id: id.into(),
            hub_id: "hub".into(),
        }),
    }
}
