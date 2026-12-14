#![cfg(windows)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use usbpool_core::io::shard_path;
use usbpool_core::{
    CacheMode, CompressionCodec, MemberTarget, PoolEngine, PoolInitOptions, PoolOpenOptions,
};
use usbpool_win::volumes::{
    member_hub_groups_from_volumes, BusKind, DriveKind, MemberUsbTopology, UsbLinkSpeed, VolumeInfo,
};

const STRIPE: usize = 64 * 1024;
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
fn sparse_pool_placement_and_scrub_use_discovered_hub_groups() {
    let temp = tempfile::tempdir().unwrap();
    let meta = temp.path().join("meta");
    let mut roots: Vec<_> = (0..6)
        .map(|id| temp.path().join(format!("member-{id}")))
        .collect();
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    for id in [4, 3, 1] {
        PoolEngine::remove_member(&meta, &roots, MemberTarget::Id(id), |_| {}).unwrap();
        roots.remove(id as usize);
    }
    roots.rotate_right(1);
    let members: Vec<_> = [5, 0, 2].into_iter().zip(roots.iter().cloned()).collect();
    let volumes = [
        volume("volume-5", &roots[0], Some("other")),
        volume("volume-0", &roots[1], Some("shared")),
        volume("volume-2", &roots[2], Some("shared")),
    ];
    let topology = MemberUsbTopology::from_volumes(&members, &volumes, |_| None);
    let pool = PoolEngine::open(&roots).unwrap();
    assert_eq!(pool.member_ids().collect::<Vec<_>>(), [0, 2, 5]);

    // Seed every member using the default placement before exercising hub avoidance.
    let id = pool.create_file("scrub.bin", 0).unwrap().id;
    assert_eq!(
        pool.write_at(id, 0, &vec![0x35; 192 * STRIPE]).unwrap(),
        192 * STRIPE
    );
    assert!(roots.iter().all(|root| shard_path(root, id).is_file()));

    pool.set_member_hub_groups(topology.member_hub_groups.clone());
    let id = pool.create_file("placement.bin", 0).unwrap().id;
    pool.write_at(id, 0, &vec![0xa9; 2 * STRIPE]).unwrap();
    assert!(shard_path(&roots[0], id).is_file(), "use the separate hub");
    assert_ne!(
        shard_path(&roots[1], id).is_file(),
        shard_path(&roots[2], id).is_file(),
        "use only one member of the shared hub"
    );
    pool.shutdown().unwrap();

    // Keep requests observable in the public I/O statistics using the USB limiter.
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            usb3_member_roots: topology.usb3_member_roots,
            usb_speed_limit_percent_override: Some(1),
            usb_speed_full_grace_ms_override: Some(0),
            usb_speed_ramp_ms_override: Some(0),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    let (shared, separate) = observe_scrub_overlap(&pool);
    assert!(
        shared && separate,
        "unknown topology permits per-member reads"
    );
    pool.set_member_hub_groups(topology.member_hub_groups);
    let (shared, separate) = observe_scrub_overlap(&pool);
    assert!(separate, "different hubs read concurrently");
    assert!(!shared, "members on the same hub read serially");
    pool.shutdown().unwrap();
}

fn observe_scrub_overlap(pool: &PoolEngine) -> (bool, bool) {
    thread::scope(|scope| {
        let scrub = scope.spawn(|| pool.scrub_with_repair(false));
        let mut shared = false;
        let mut separate = false;
        while !scrub.is_finished() {
            let pending = pool.stats();
            let disks = &pending.disks;
            if disks.iter().filter(|disk| disk.pending_ops > 0).count() > 1 {
                let confirm = pool.stats();
                // Read counters identify the same in-flight requests in both snapshots.
                let observed = |i: usize| {
                    disks[i].pending_ops > 0
                        && confirm.disks[i].pending_ops > 0
                        && disks[i].read_ops == confirm.disks[i].read_ops
                };
                shared |= observed(0) && observed(1);
                separate |= (observed(0) || observed(1)) && observed(2);
            }
            thread::sleep(Duration::from_millis(1));
        }
        let report = scrub.join().unwrap().unwrap();
        assert_eq!(report.stripes_checked, 194);
        assert!(report.errors.is_empty());
        assert_eq!(report.stripes_corrupt, 0);
        (shared, separate)
    })
}
