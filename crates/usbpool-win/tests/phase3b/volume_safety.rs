use std::collections::{HashMap, HashSet};

use super::*;

const SYSTEM_GUID: &str = "11111111-1111-1111-1111-111111111111";
const DATA_GUID: &str = "01234567-89ab-cdef-0123-456789abcdef";

fn volume(guid: &str) -> VolumeInfo {
    VolumeInfo {
        volume_guid: canonical_guid(guid).unwrap_or_else(|| guid.into()),
        disk_number: Some(7),
        partition_number: Some(1),
        disk_partition_count: 0,
        disk_total_bytes: 64 * 1024 * 1024,
        can_merge_disk_format: false,
        merge_block_reason: None,
        drive_letter: None,
        mount_folders: Vec::new(),
        access_paths: Vec::new(),
        label: String::new(),
        filesystem: "NTFS".into(),
        drive_type: DriveKind::Removable,
        bus_type: BusKind::Unknown,
        usb_hub_id: None,
        usb_hub_name: None,
        usb_hub_is_external: false,
        usb_speed: UsbLinkSpeed::Unknown,
        usb_speed_warning: None,
        product_name: String::new(),
        total_bytes: 32 * 1024 * 1024,
        free_bytes: 16 * 1024 * 1024,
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

fn cim_volume(guid: &str, protected: bool) -> CimVolume {
    CimVolume {
        device_id: guid.into(),
        boot_volume: Some(protected),
        system_volume: Some(false),
        page_file_present: Some(false),
    }
}

fn inventory_for(guid: &str) -> ProtectionInventory {
    ProtectionInventory {
        windows_volume: Some(canonical_guid(SYSTEM_GUID).unwrap()),
        system_drive: None,
        volumes: HashMap::from([(
            canonical_guid(guid).unwrap_or_else(|| guid.into()),
            cim_volume(guid, false),
        )]),
        protected_disk_numbers: HashSet::new(),
        disks: Vec::new(),
    }
}

#[test]
fn ntfs_format_still_requires_an_unprotected_nonmember_usb_volume() {
    let mut target = volume(DATA_GUID);
    target.bus_type = BusKind::Usb;
    assert!(target.ensure_formattable().is_ok());

    let mut protected = target.clone();
    protected.is_system_protected = true;
    let mut fixed = target.clone();
    fixed.drive_type = DriveKind::Fixed;
    fixed.bus_type = BusKind::Sata;
    let mut member = target;
    member.pool_membership = Some(VolumePoolMembership {
        pool_id: "pool-a".into(),
        pool_name: "Pool A".into(),
        member_id: 1,
        meta_dir: PathBuf::from("metadata"),
    });

    for volume in [protected, fixed] {
        assert!(matches!(
            volume.ensure_formattable(),
            Err(WinError::ProtectedVolume(_))
        ));
    }
    assert!(matches!(
        member.ensure_formattable(),
        Err(WinError::InvalidInput(reason)) if reason.contains("remove this volume from its usbpool")
    ));
}

#[test]
fn merge_eligibility_needs_multiple_partitions_or_volumes() {
    // Disk merge is offered only when layout discovery proves multiple partitions or volumes.
    let one = volume("volume-a");
    let two = volume("volume-b");
    assert!(!has_multiple_partitions(&[]));
    assert!(!has_multiple_partitions(&[&one]));

    let mut inspected_layout = volume("volume-c");
    inspected_layout.disk_partition_count = 2;
    assert!(has_multiple_partitions(&[&inspected_layout]));
    assert!(has_multiple_partitions(&[&one, &two]));
}

#[test]
fn merge_eligibility_requires_a_complete_windows_protection_inventory() {
    // Unknown Windows boot/system/pagefile state must block a destructive disk merge.
    let target = volume(DATA_GUID);
    let group = [&target];
    let mut no_windows_volume = inventory_for(&target.volume_guid);
    no_windows_volume.windows_volume = None;
    assert_eq!(
        no_windows_volume.disk_merge_block_reason(7, &group),
        Some("Windows could not verify boot, system and pagefile safety")
    );

    let mut no_cim_inventory = inventory_for(&target.volume_guid);
    no_cim_inventory.volumes.clear();
    assert_eq!(
        no_cim_inventory.disk_merge_block_reason(7, &group),
        Some("Windows could not verify boot, system and pagefile safety")
    );
}

#[test]
fn merge_eligibility_blocks_protected_disk_or_volume_and_allows_safe_removable_media() {
    // Windows system disks and CIM-marked boot volumes remain ineligible; verified data media can pass.
    let target = volume(DATA_GUID);
    let group = [&target];
    let inventory = inventory_for(&target.volume_guid);
    assert_eq!(inventory.disk_merge_block_reason(7, &group), None);

    let mut protected_disk = inventory_for(&target.volume_guid);
    protected_disk.protected_disk_numbers.insert(7);
    assert_eq!(
        protected_disk.disk_merge_block_reason(7, &group),
        Some("the disk contains a Windows system, boot or pagefile volume")
    );

    let system_volume = volume(SYSTEM_GUID);
    let system_group = [&system_volume];
    let protected_volume = ProtectionInventory {
        windows_volume: Some(canonical_guid("22222222-2222-2222-2222-222222222222").unwrap()),
        system_drive: None,
        volumes: HashMap::from([(
            system_volume.volume_guid.clone(),
            cim_volume(SYSTEM_GUID, true),
        )]),
        protected_disk_numbers: HashSet::new(),
        disks: Vec::new(),
    };
    assert_eq!(
        protected_volume.disk_merge_block_reason(7, &system_group),
        Some("the disk contains a Windows system, boot or pagefile volume")
    );
}

#[test]
fn merge_eligibility_blocks_unavailable_nonremovable_and_pool_volumes() {
    // At least one volume needs media; every disk volume must be USB/removable and outside a pool.
    let target = volume(DATA_GUID);
    let group = [&target];
    let inventory = inventory_for(&target.volume_guid);

    let mut unavailable = target.clone();
    unavailable.has_media = false;
    assert_eq!(
        inventory.disk_merge_block_reason(7, &[&unavailable]),
        Some("media is unavailable")
    );
    assert_eq!(
        inventory.disk_merge_block_reason(7, &[&unavailable, &target]),
        None
    );

    let mut fixed_non_usb = target.clone();
    fixed_non_usb.drive_type = DriveKind::Fixed;
    fixed_non_usb.bus_type = BusKind::Sata;
    assert_eq!(
        inventory.disk_merge_block_reason(7, &[&fixed_non_usb]),
        Some("the disk contains a volume that is neither USB nor removable")
    );

    let mut pool_member = target.clone();
    pool_member.pool_membership = Some(VolumePoolMembership {
        pool_id: "pool-a".into(),
        pool_name: "Pool A".into(),
        member_id: 1,
        meta_dir: PathBuf::from("metadata"),
    });
    assert_eq!(
        inventory.disk_merge_block_reason(7, &[&pool_member]),
        Some("remove all volumes on the disk from their pools before formatting")
    );
    assert_eq!(inventory.disk_merge_block_reason(7, &group), None);
}

#[test]
fn reserved_partition_protection_does_not_mistake_a_usb_disk_for_a_windows_system_disk() {
    // A locally protected EFI/active partition can share a removable USB disk; CIM inventory still decides system-disk safety.
    let mut reserved_partition = volume(DATA_GUID);
    reserved_partition.is_system_protected = true;
    reserved_partition.protection_reason =
        Some("EFI, recovery, active or reserved partition".into());
    let usb_sibling = volume("22222222-2222-2222-2222-222222222222");
    let mut usb_sibling = usb_sibling;
    usb_sibling.bus_type = BusKind::Usb;
    assert!(usb_sibling.has_media);
    let inventory = inventory_for(DATA_GUID);

    assert_eq!(
        inventory.disk_merge_block_reason(7, &[&reserved_partition, &usb_sibling]),
        None
    );
}

#[test]
fn reviewed_disk_volume_guids_match_case_insensitively_and_reject_changed_sets() {
    // The reviewed set must identify the current disk volume set exactly, regardless of GUID casing.
    let volumes = vec![volume("Volume-A"), volume("Volume-B")];
    assert!(verify_disk_volume_guids(&volumes, ["volume-a", "VOLUME-b"]).is_ok());
    assert!(verify_disk_volume_guids(&volumes, ["volume-a", "volume-a", "volume-b"]).is_err());
    assert!(verify_disk_volume_guids(&volumes, ["volume-a"]).is_err());
}

fn make_layout(entries: &[(i64, PARTITION_STYLE, Option<u8>)]) -> Vec<u8> {
    let base = mem::offset_of!(DRIVE_LAYOUT_INFORMATION_EX, PartitionEntry);
    let entry_size = mem::size_of::<PARTITION_INFORMATION_EX>();
    let mut layout = vec![0; base + entries.len() * entry_size];
    let count_offset = mem::offset_of!(DRIVE_LAYOUT_INFORMATION_EX, PartitionCount);
    layout[count_offset..count_offset + 4].copy_from_slice(&(entries.len() as u32).to_le_bytes());

    for (index, &(length, style, partition_type)) in entries.iter().enumerate() {
        let entry = base + index * entry_size;
        let length_offset = entry + mem::offset_of!(PARTITION_INFORMATION_EX, PartitionLength);
        layout[length_offset..length_offset + 8].copy_from_slice(&length.to_le_bytes());
        let style_offset = entry + mem::offset_of!(PARTITION_INFORMATION_EX, PartitionStyle);
        layout[style_offset..style_offset + 4].copy_from_slice(&style.to_le_bytes());
        if let Some(partition_type) = partition_type {
            if style == PARTITION_STYLE_MBR {
                let type_offset = entry
                    + mem::offset_of!(PARTITION_INFORMATION_EX, Anonymous)
                    + mem::offset_of!(PARTITION_INFORMATION_MBR, PartitionType);
                layout[type_offset] = partition_type;
            } else if style == PARTITION_STYLE_GPT {
                let type_offset = entry
                    + mem::offset_of!(PARTITION_INFORMATION_EX, Anonymous)
                    + mem::offset_of!(PARTITION_INFORMATION_GPT, PartitionType);
                layout[type_offset] = partition_type;
            }
        }
    }
    layout
}

#[test]
fn partition_count_filters_nonpositive_lengths_unused_types_and_unknown_styles() {
    // Only positive-length MBR/GPT entries with a nonzero partition type count as real partitions.
    let layout = make_layout(&[
        (1024, PARTITION_STYLE_MBR, Some(0x07)),
        (0, PARTITION_STYLE_MBR, Some(0x07)),
        (1024, PARTITION_STYLE_MBR, Some(0)),
        (2048, PARTITION_STYLE_GPT, Some(1)),
        (4096, PARTITION_STYLE_GPT, Some(0)),
        (1024, 99, Some(1)),
    ]);
    assert_eq!(count_disk_partitions(&layout), Some(2));
}

#[test]
fn partition_count_rejects_layouts_with_truncated_entries() {
    // A corrupt PartitionCount cannot make a partial layout appear mergeable.
    let mut layout = make_layout(&[(1024, PARTITION_STYLE_MBR, Some(0x07))]);
    let count_offset = mem::offset_of!(DRIVE_LAYOUT_INFORMATION_EX, PartitionCount);
    layout[count_offset..count_offset + 4].copy_from_slice(&2_u32.to_le_bytes());
    assert_eq!(count_disk_partitions(&layout), None);
}

fn gpt_partition(kind: GUID, attributes: u64) -> PARTITION_INFORMATION_EX {
    let mut partition = PARTITION_INFORMATION_EX::default();
    partition.PartitionStyle = PARTITION_STYLE_GPT;
    partition.Anonymous.Gpt.PartitionType = kind;
    partition.Anonymous.Gpt.Attributes = attributes;
    partition
}

#[test]
fn gpt_data_partition_safety_matches_the_basic_data_guid_and_rejects_reserved_attributes() {
    // A GPT partition is user data only for the basic-data GUID without hidden, system, or no-drive-letter flags.
    const BASIC_DATA: GUID = GUID::from_u128(0xebd0a0a2_b9e5_4433_87c0_68b6b72699c7);
    const OTHER_TYPE: GUID = GUID::from_u128(0x00000000_0000_0000_0000_000000000001);
    assert_eq!(
        partition_safety(gpt_partition(BASIC_DATA, 0)),
        PartitionSafety::Data
    );
    assert_eq!(
        partition_safety(gpt_partition(OTHER_TYPE, 0)),
        PartitionSafety::Reserved
    );
    assert_eq!(
        partition_safety(gpt_partition(BASIC_DATA, 1 << 63)),
        PartitionSafety::Reserved
    );
}

#[test]
fn guid_matching_compares_all_guid_fields() {
    // Partition type classification depends on exact GUID equality, including the final data bytes.
    let expected = GUID::from_u128(0xebd0a0a2_b9e5_4433_87c0_68b6b72699c7);
    let same = GUID::from_u128(0xebd0a0a2_b9e5_4433_87c0_68b6b72699c7);
    let different = GUID::from_u128(0xebd0a0a2_b9e5_4433_87c0_68b6b72699c6);
    assert!(guid_eq(&expected, &same));
    assert!(!guid_eq(&expected, &different));
}

#[test]
fn disk_only_usb_rejects_single_volume_mutation_and_checks_disk_flags_for_merge() {
    let mut disk_only = volume("disk:15");
    disk_only.disk_number = Some(15);
    disk_only.partition_number = None;
    disk_only.disk_only = true;
    disk_only.disk_path = Some(r"\\?\usbstor#disk&test".into());
    disk_only.bus_type = BusKind::Usb;
    disk_only.filesystem = "GPT".into();
    disk_only.free_bytes = 0;

    assert!(disk_only.ensure_mutable().is_err());
    assert!(disk_only.ensure_formattable().is_err());

    let mut inventory = inventory_for(DATA_GUID);
    inventory.disks.push(CimDisk {
        number: 15,
        friendly_name: "Linux USB".into(),
        bus_type: "USB".into(),
        size: 16_000_000_000,
        partition_style: "GPT".into(),
        number_of_partitions: 2,
        operational_status: "Online".into(),
        is_system: false,
        is_boot: false,
        is_read_only: false,
        is_offline: false,
        path: r"\\?\usbstor#disk&test".into(),
    });
    assert_eq!(inventory.disk_merge_block_reason(15, &[&disk_only]), None);

    inventory.disks[0].is_read_only = true;
    assert_eq!(
        inventory.disk_merge_block_reason(15, &[&disk_only]),
        Some("the disk is read-only or offline")
    );
}
