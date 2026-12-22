#![cfg(windows)]

use std::collections::HashSet;

use tempfile::tempdir;
use usbpool_win::{
    admin::{AdminBatchRequest, AdminOp, ReviewedDisk, ReviewedDiskVolume},
    usb_topology::{usb_speed_warning, UsbLinkSpeed},
    volumes::{
        analyze_usb_hub_groups, detect_shared_hub_warnings, inspect_local_storage, BusKind,
        DriveKind, VolumeInfo,
    },
};

const GIB: u64 = 1024 * 1024 * 1024;

fn volume(volume_guid: &str, disk_number: Option<u32>, usb_hub_id: Option<&str>) -> VolumeInfo {
    VolumeInfo {
        volume_guid: volume_guid.into(),
        disk_number,
        partition_number: None,
        disk_partition_count: 0,
        disk_total_bytes: 0,
        can_merge_disk_format: false,
        merge_block_reason: None,
        drive_letter: None,
        mount_folders: Vec::new(),
        access_paths: Vec::new(),
        label: String::new(),
        filesystem: "NTFS".into(),
        drive_type: DriveKind::Removable,
        bus_type: BusKind::Usb,
        product_name: String::new(),
        total_bytes: 16 * GIB,
        free_bytes: 8 * GIB,
        has_media: true,
        is_system_protected: false,
        protection_reason: None,
        disk_only: false,
        disk_path: None,
        pool_membership: None,
        has_usbpool_dir: false,
        has_pool_manifest: false,
        usb_hub_id: usb_hub_id.map(str::to_owned),
        usb_hub_name: None,
        usb_hub_is_external: false,
        usb_speed: UsbLinkSpeed::SuperSpeed,
        usb_speed_warning: None,
    }
}

#[test]
fn usb_hub_groups_share_by_hub_and_are_independent_of_volume_order() {
    let volumes = vec![
        volume("volume-a", Some(1), Some("hub-a")),
        volume("volume-b", Some(2), Some("hub-a")),
        volume("volume-c", Some(3), Some("hub-b")),
    ];

    let groups = analyze_usb_hub_groups(&volumes);
    assert_eq!(groups["volume-a"], groups["volume-b"]);
    assert_ne!(groups["volume-a"], groups["volume-c"]);

    let reversed_groups =
        analyze_usb_hub_groups(&volumes.iter().cloned().rev().collect::<Vec<_>>());
    assert_eq!(groups, reversed_groups);
}

#[test]
fn partitions_of_one_disk_do_not_trigger_a_shared_hub_warning() {
    let volumes = vec![
        volume("volume-a", Some(7), Some("hub-a")),
        volume("volume-b", Some(7), Some("hub-a")),
    ];

    assert!(detect_shared_hub_warnings(&volumes).is_empty());
}

#[test]
fn multiple_physical_usb_disks_on_one_hub_warn_each_volume() {
    let volumes = vec![
        volume("volume-a", Some(7), Some("hub-a")),
        volume("volume-b", Some(7), Some("hub-a")),
        volume("volume-c", Some(9), Some("hub-a")),
    ];

    let warnings = detect_shared_hub_warnings(&volumes);
    let warned_volumes: HashSet<_> = warnings.iter().map(|(guid, _)| guid.as_str()).collect();
    assert_eq!(
        warned_volumes,
        HashSet::from(["volume-a", "volume-b", "volume-c"])
    );
    assert!(warnings
        .iter()
        .all(|(_, message)| !message.trim().is_empty()));
}

#[test]
fn volumes_without_disk_numbers_are_counted_by_volume_guid() {
    let volumes = vec![
        volume("volume-a", None, Some("hub-a")),
        volume("volume-b", None, Some("hub-a")),
    ];

    let warnings = detect_shared_hub_warnings(&volumes);
    let warned_volumes: HashSet<_> = warnings.iter().map(|(guid, _)| guid.as_str()).collect();
    assert_eq!(warned_volumes, HashSet::from(["volume-a", "volume-b"]));
}

#[test]
fn high_speed_on_usb3_capable_path_warns_but_supported_cases_do_not() {
    let warning = usb_speed_warning(UsbLinkSpeed::HighSpeed, true);
    assert!(warning.is_some_and(|message| !message.trim().is_empty()));

    assert!(usb_speed_warning(UsbLinkSpeed::HighSpeed, false).is_none());
    assert!(usb_speed_warning(UsbLinkSpeed::SuperSpeed, true).is_none());
    assert!(usb_speed_warning(UsbLinkSpeed::Unknown, true).is_none());
}

#[test]
fn legacy_volume_json_defaults_new_fields() {
    let mut legacy_json = serde_json::to_value(volume("volume-a", Some(4), None)).unwrap();
    let object = legacy_json.as_object_mut().unwrap();
    object.remove("disk_partition_count");
    object.remove("disk_total_bytes");
    object.remove("can_merge_disk_format");
    object.remove("merge_block_reason");
    object.remove("usb_hub_id");
    object.remove("usb_speed");
    object.remove("usb_speed_warning");

    let decoded: VolumeInfo = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(decoded.disk_partition_count, 0);
    assert_eq!(decoded.disk_total_bytes, 0);
    assert!(!decoded.can_merge_disk_format);
    assert_eq!(decoded.merge_block_reason, None);
    assert_eq!(decoded.usb_hub_id, None);
    assert_eq!(decoded.usb_speed, UsbLinkSpeed::Unknown);
    assert_eq!(decoded.usb_speed_warning, None);
}

#[test]
fn legacy_format_admin_op_defaults_review_fields() {
    // Older helper requests omit the new review fields; the wire contract keeps them optional.
    let operation: AdminOp = serde_json::from_value(serde_json::json!({
        "op": "format_ntfs",
        "volume_guid": "volume-a",
        "label": "USB",
        "cluster_bytes": 16384
    }))
    .unwrap();

    assert!(matches!(
        operation,
        AdminOp::FormatNtfs {
            expected_data: None,
            expected_fingerprint: None,
            storage_paths,
            ..
        } if storage_paths.is_empty()
    ));
}

#[test]
fn merge_disk_ntfs_admin_op_round_trips_reviewed_volumes() {
    // The elevated helper must preserve the exact reviewed disk and per-volume data snapshot.
    let request = AdminBatchRequest {
        operations: vec![AdminOp::MergeDiskNtfs {
            target: ReviewedDisk {
                disk_number: 12,
                disk_path: None,
                volumes: vec![ReviewedDiskVolume {
                    volume_guid: "volume-a".into(),
                    readable: true,
                    expected_data: Some(usbpool_win::backup::UserDataCounts {
                        files: 2,
                        dirs: 1,
                        bytes: 42,
                    }),
                    expected_fingerprint: Some("reviewed-fingerprint".into()),
                }],
                storage_paths: vec![std::path::PathBuf::from(r"C:\UsbPool\backups")],
            },
            label: "USB".into(),
            cluster_bytes: 16384,
        }],
    };

    let encoded = serde_json::to_value(&request).unwrap();
    assert_eq!(encoded["operations"][0]["op"], "merge_disk_ntfs");
    let decoded: AdminBatchRequest = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
}

#[test]
fn local_storage_inspection_handles_tempdir_and_future_child_without_creating_it() {
    let temporary = tempdir().unwrap();
    let existing = inspect_local_storage(temporary.path()).unwrap();
    assert!(existing.free_bytes > 0);
    assert!(existing.total_bytes >= existing.free_bytes);

    let future_child = temporary.path().join("not-yet-created");
    assert!(!future_child.exists());
    let child = inspect_local_storage(&future_child).unwrap();
    assert!(child.free_bytes > 0);
    assert!(child.total_bytes >= child.free_bytes);
    assert!(!future_child.exists());
}
