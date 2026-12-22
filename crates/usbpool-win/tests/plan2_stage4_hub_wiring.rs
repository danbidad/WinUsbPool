#![cfg(windows)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::{fs, io};

use usbpool_core::{CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, RaidMode};
use usbpool_win::volumes::{
    member_hub_groups_from_volumes, BusKind, DriveKind, MemberUsbTopology, UsbLinkSpeed, VolumeInfo,
};

const STRIPE: usize = usbpool_core::DEFAULT_STRIPE_SIZE;
const DIRECT_GUID: &str = r"\\?\Volume{00000000-0000-0000-0000-000000000005}\";

fn volume(guid: &str, access: &Path, hub: Option<&str>) -> VolumeInfo {
    VolumeInfo {
        volume_guid: guid.into(),
        disk_number: None,
        partition_number: None,
        disk_partition_count: 0,
        disk_total_bytes: 0,
        can_merge_disk_format: false,
        merge_block_reason: None,
        drive_letter: None,
        mount_folders: Vec::new(),
        access_paths: vec![access.to_string_lossy().into_owned()],
        label: String::new(),
        filesystem: "NTFS".into(),
        drive_type: DriveKind::Fixed,
        bus_type: BusKind::Usb,
        usb_hub_id: hub.map(str::to_owned),
        usb_hub_name: None,
        usb_hub_is_external: hub.is_some_and(|hub| !hub.is_empty()),
        usb_speed: UsbLinkSpeed::SuperSpeed,
        usb_speed_warning: None,
        product_name: String::new(),
        total_bytes: 0,
        free_bytes: 0,
        has_media: true,
        is_system_protected: false,
        protection_reason: None,
        disk_only: false,
        disk_path: None,
        pool_membership: None,
        has_usbpool_dir: false,
        has_pool_manifest: false,
    }
}

#[test]
fn matches_sparse_ids_by_guid_and_deepest_mount_point_with_safe_fallbacks() {
    let mut local = volume("local", Path::new(r"C:\"), Some("discard-this-hub"));
    local.bus_type = BusKind::Nvme;
    let mut usb2 = volume("usb2", Path::new(r"C:\mounted\usb2\"), Some("HUB-A"));
    usb2.usb_speed = UsbLinkSpeed::HighSpeed;
    let volumes = [
        local,
        volume("usb3", Path::new(r"C:\mounted\"), Some("hub-a")),
        usb2,
        volume(DIRECT_GUID, Path::new(r"D:\"), Some("hub-b")),
        volume("empty", Path::new(r"E:\"), Some("")),
        volume("missing-hub", Path::new(r"F:\"), None),
    ];
    let members = [
        (5, PathBuf::from(r"C:\mounted\junction\pool")),
        (0, PathBuf::from(r"C:\mounted\pool")),
        (2, PathBuf::from(r"c:/mounted/USB2/pool")),
        (7, PathBuf::from(r"C:\mounted-sibling\pool")),
        (8, PathBuf::from(r"E:\pool")),
        (9, PathBuf::from(r"F:\pool")),
        (11, PathBuf::from(r"Z:\unidentified")),
        (12, Path::new(DIRECT_GUID).join("pool")),
    ];
    let resolve_guid =
        |root: &Path| (root == members[0].1).then(|| DIRECT_GUID.to_ascii_lowercase());
    let expected = BTreeMap::from([(0, 1), (2, 1), (5, 2), (12, 2)]);
    assert_eq!(
        member_hub_groups_from_volumes(&members, &volumes, resolve_guid),
        expected
    );
    let reversed_volumes = volumes.into_iter().rev().collect::<Vec<_>>();
    let topology = MemberUsbTopology::from_volumes(&members, &reversed_volumes, resolve_guid);
    assert_eq!(topology.member_hub_groups, expected);
    assert_eq!(
        topology.usb3_member_roots,
        [0, 1, 4, 5, 7]
            .into_iter()
            .map(|index| members[index].1.clone())
            .collect::<BTreeSet<_>>()
    );
}

#[test]
fn v6_pool_placement_and_scrub_with_discovered_usb_hubs() {
    let temp = tempfile::tempdir().unwrap();
    let roots: Vec<_> = (0..4)
        .map(|id| temp.path().join(format!("member-{id}")))
        .collect();
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.path().join("meta")),
            stripe_size: STRIPE,
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let members: Vec<_> = (0..4).zip(roots.iter().cloned()).collect();
    let volumes = [
        volume("volume-0", &roots[0], Some("shared")),
        volume("volume-1", &roots[1], Some("shared")),
        volume("volume-2", &roots[2], Some("other")),
        volume("volume-3", &roots[3], Some("shared")),
    ];
    let topology = MemberUsbTopology::from_volumes(&members, &volumes, |_| None);
    let pool = PoolEngine::open(&roots).unwrap();
    assert_eq!(pool.member_ids().collect::<Vec<_>>(), [0, 1, 2, 3]);
    let (member_hubs, hub_limits) = topology.unpowered_hub_write_limits_with_overrides(
        &BTreeMap::new(),
        &BTreeMap::from([("SHARED".into(), 1)]),
        2,
    );
    assert_eq!(member_hubs[&0], member_hubs[&1]);
    assert_ne!(member_hubs[&0], member_hubs[&2]);
    assert_eq!(hub_limits[&member_hubs[&0]], 1);
    assert_eq!(hub_limits[&member_hubs[&2]], 2);
    pool.set_hub_write_limits(
        topology
            .member_external_hubs
            .iter()
            .map(|(member, name)| (name.clone(), hub_limits[&member_hubs[member]]))
            .collect(),
    )
    .unwrap();
    pool.set_member_hub_groups(topology.member_external_hubs)
        .unwrap();

    let id = pool.create_file("placement.bin", 0).unwrap().id;
    let data = vec![0xa9; 2 * STRIPE];
    assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
    pool.flush_file(id).unwrap();
    let has_slab = |member: usize| match fs::read_dir(roots[member].join("data")) {
        Ok(mut entries) => entries.any(|entry| {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            name.starts_with("s-") && name.ends_with(".bin")
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => panic!("cannot inspect slabs for member {member}: {error}"),
    };
    assert!(has_slab(2), "use the separate hub");
    assert_eq!(
        [0, 1, 3]
            .into_iter()
            .filter(|&member| has_slab(member))
            .count(),
        2
    );
    let report = pool.scrub_with_repair(false).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.stripes_corrupt, 0);
    assert!(report.stripes_checked > 0);
    pool.shutdown().unwrap();
}
