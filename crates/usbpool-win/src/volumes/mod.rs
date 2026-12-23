use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use usbpool_core::config::APP_DATA_DIR;

#[cfg(test)]
use crate::usb_topology::UsbTopologyInfo;
use crate::{Result, WinError};

#[cfg(test)]
use std::{collections::BTreeMap, mem};
#[cfg(test)]
use windows_sys::{core::GUID, Win32::System::Ioctl::*};

#[cfg(test)]
use enumerate::count_disk_partitions;
#[cfg(test)]
use protection::{
    guid_eq, has_multiple_partitions, local_storage_warnings, partition_safety, CimDisk, CimVolume,
    PartitionSafety,
};
#[cfg(test)]
use topology::is_external_hub;

mod enumerate;
mod protection;
mod topology;

pub use enumerate::{
    available_drive_letters, list_volumes, mount_point_volume_guid, resolve_volume,
    volume_guid_exists,
};
pub(crate) use enumerate::{
    canonical_guid, containing_volume_guid, containing_volume_root, device_disk_number, disk_space,
    drive_letter, open_device,
};
pub use protection::{
    ensure_disk_mergeable, ensure_storage_paths_outside, inspect_local_storage,
    verify_disk_volume_guids, verify_ntfs_mount_root,
};
pub(crate) use protection::{
    ensure_disk_mergeable_with_inventory, volume_for_change_with_inventory, ProtectionInventory,
};
pub use topology::{
    inspect_member_usb_topology, inspect_member_usb_topology_with_overrides,
    inspect_member_usb_topology_with_volumes, member_hub_groups_for_members,
    member_hub_groups_from_volumes, usb3_member_roots, usb3_member_roots_with_volumes,
    MemberUsbTopology,
};

pub use crate::usb_topology::{
    analyze_usb_hub_groups, detect_shared_hub_warnings, inspect_companion_hubs, normalize_hub_id,
    CompanionHubDiagnostics, CompanionHubEvidence, CompanionHubSuggestion, UsbLinkSpeed,
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum DriveKind {
    Unknown,
    NoRoot,
    Removable,
    Fixed,
    Remote,
    CdRom,
    RamDisk,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum BusKind {
    Unknown,
    Usb,
    Scsi,
    Ata,
    Sata,
    Nvme,
    Sd,
    Mmc,
    Other(i32),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LocalStorageCheck {
    pub is_ssd: Option<bool>,
    pub has_seek_penalty: Option<bool>,
    pub bus_type: BusKind,
    pub is_removable: bool,
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VolumePoolMembership {
    pub pool_id: String,
    pub pool_name: String,
    pub member_id: u32,
    pub meta_dir: PathBuf,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VolumeInfo {
    pub volume_guid: String,
    pub disk_number: Option<u32>,
    pub partition_number: Option<u32>,
    #[serde(default)]
    pub disk_partition_count: u32,
    #[serde(default)]
    pub disk_total_bytes: u64,
    #[serde(default)]
    pub can_merge_disk_format: bool,
    #[serde(default)]
    pub merge_block_reason: Option<String>,
    pub drive_letter: Option<char>,
    pub mount_folders: Vec<PathBuf>,
    pub access_paths: Vec<String>,
    pub label: String,
    pub filesystem: String,
    pub drive_type: DriveKind,
    pub bus_type: BusKind,
    #[serde(default)]
    pub usb_hub_id: Option<String>,
    #[serde(default)]
    pub usb_hub_name: Option<String>,
    #[serde(default)]
    pub usb_hub_is_external: bool,
    #[serde(default)]
    pub usb_speed: UsbLinkSpeed,
    #[serde(default)]
    pub usb_speed_warning: Option<String>,
    pub product_name: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub has_media: bool,
    pub is_system_protected: bool,
    pub protection_reason: Option<String>,
    #[serde(default)]
    pub disk_only: bool,
    #[serde(default)]
    pub disk_path: Option<String>,
    pub pool_membership: Option<VolumePoolMembership>,
    #[serde(default)]
    pub has_usbpool_dir: bool,
    #[serde(default)]
    pub has_pool_manifest: bool,
}

impl VolumeInfo {
    pub fn ensure_mutable(&self) -> Result<()> {
        if self.disk_only {
            return Err(WinError::InvalidInput(format!(
                "{} has no Windows-recognized volume; use merge/format disk instead",
                self.volume_guid
            )));
        }
        if self.is_system_protected {
            return Err(WinError::ProtectedVolume(format!(
                "{} ({})",
                self.volume_guid,
                self.protection_reason.as_deref().unwrap_or("system volume")
            )));
        }
        Ok(())
    }

    pub fn ensure_formattable(&self) -> Result<()> {
        self.ensure_mutable()?;
        if self.drive_type != DriveKind::Removable && self.bus_type != BusKind::Usb {
            return Err(WinError::ProtectedVolume(format!(
                "{} is neither removable nor USB",
                self.volume_guid
            )));
        }
        if self.pool_membership.is_some() {
            return Err(WinError::InvalidInput(
                "remove this volume from its usbpool before formatting".into(),
            ));
        }
        Ok(())
    }
}

/// Upper bound for concurrent writes configured through the GUI or its saved settings.
pub const HUB_WRITE_LIMIT_MAX: usize = 16;

#[cfg(test)]
mod tests {
    use super::*;
    use usbpool_core::UNPOWERED_HUB_MAX_CONCURRENT_WRITES;

    fn volume(id: u32, bus: BusKind, hub_id: Option<&str>, is_root: bool) -> VolumeInfo {
        // Deserialize an older inventory entry to exercise the defaults for both new fields.
        let mut volume: VolumeInfo = serde_json::from_value(serde_json::json!({
            "volume_guid": id.to_string(),
            "mount_folders": [],
            "access_paths": [format!("C:\\member{id}")],
            "label": "",
            "filesystem": "NTFS",
            "drive_type": "Fixed",
            "bus_type": bus,
            "product_name": "",
            "total_bytes": 0,
            "free_bytes": 0,
            "has_media": true,
            "is_system_protected": false
        }))
        .unwrap();
        assert_eq!(volume.usb_hub_name, None);
        assert!(!volume.usb_hub_is_external);
        let topology = UsbTopologyInfo {
            hub_id: hub_id.map(str::to_owned),
            hub_is_root: is_root,
            ..Default::default()
        };
        volume.usb_hub_is_external = is_external_hub(&topology);
        volume.usb_hub_id = topology.hub_id;
        volume
    }

    #[test]
    fn unpowered_hub_write_limits_use_overrides_only_for_unpowered_hubs() {
        let topology = MemberUsbTopology {
            member_external_hubs: BTreeMap::from([
                (2, "HUB-A".into()),
                (4, "HUB-A".into()),
                (6, "HUB-B".into()),
                (8, "HUB-C".into()),
                (10, "HUB-D".into()),
            ]),
            ..MemberUsbTopology::default()
        };
        let power = BTreeMap::from([("HUB-A".into(), false), ("HUB-C".into(), true)]);
        let overrides = BTreeMap::from([
            ("HUB-A".into(), 3),
            ("HUB-C".into(), 4),
            ("HUB-D".into(), 0),
        ]);
        assert_eq!(
            topology.unpowered_hub_write_limits_with_overrides(&power, &overrides, 1),
            (
                BTreeMap::from([(2, 1), (4, 1), (6, 2)]),
                BTreeMap::from([(1, 3), (2, 1)])
            )
        );
    }

    #[test]
    fn unpowered_hub_write_limits_cover_only_external_usb_hubs() {
        let volumes = [
            volume(1, BusKind::Usb, Some(" hub-b "), false),
            volume(2, BusKind::Usb, Some("HUB-B"), false),
            volume(7, BusKind::Usb, Some("hub-a"), false),
            volume(8, BusKind::Usb, Some(r"USB\ROOT_HUB30"), true),
            volume(9, BusKind::Usb, None, false),
            volume(10, BusKind::Usb, Some("  "), false),
            volume(11, BusKind::Nvme, Some("hub-a"), false),
        ];
        let members = volumes
            .iter()
            .map(|volume| {
                (
                    volume.volume_guid.parse().unwrap(),
                    PathBuf::from(&volume.access_paths[0]),
                )
            })
            .collect::<Vec<_>>();
        let topology = MemberUsbTopology::from_volumes(&members, &volumes, |_| None);
        let max = UNPOWERED_HUB_MAX_CONCURRENT_WRITES;

        assert_eq!(
            topology.unpowered_hub_write_limits(&BTreeMap::new(), max),
            (
                BTreeMap::from([(1, 2), (2, 2), (7, 1)]),
                BTreeMap::from([(1, max), (2, max)]),
            )
        );
        let power = BTreeMap::from([("HUB-A".into(), true), ("HUB-B".into(), false)]);
        assert_eq!(
            topology.unpowered_hub_write_limits(&power, max),
            (BTreeMap::from([(1, 1), (2, 1)]), BTreeMap::from([(1, max)]))
        );
        assert_eq!(
            topology.unpowered_hub_write_limits(&power, 0),
            (BTreeMap::new(), BTreeMap::new())
        );
    }

    #[test]
    fn manual_hubs_share_groups_and_limits_with_automatically_detected_hubs() {
        let mut removable = volume(3, BusKind::Unknown, None, false);
        removable.drive_type = DriveKind::Removable;
        let mut direct = volume(2, BusKind::Usb, Some(r"USB\ROOT_HUB30"), true);
        direct.volume_guid = "Volume-GUID".into();
        let volumes = [
            volume(1, BusKind::Usb, Some(" hub-a "), false),
            direct,
            removable,
            volume(4, BusKind::Usb, None, false),
            volume(5, BusKind::Usb, Some(r"USB\ROOT_HUB30"), true),
            volume(6, BusKind::Nvme, None, false),
        ];
        let members: Vec<_> = (1..)
            .zip(
                volumes
                    .iter()
                    .map(|volume| PathBuf::from(&volume.access_paths[0])),
            )
            .collect();
        let overrides = BTreeMap::from([
            ("1".into(), "ignored hub".into()),
            (" VOLUME-guid ".into(), " HUB-a ".into()),
            ("3".into(), "hub-a".into()),
            ("4".into(), "disconnected hub".into()),
            ("5".into(), "  ".into()),
            ("6".into(), "hub-a".into()),
        ]);
        let topology =
            MemberUsbTopology::from_volumes_with_overrides(&members, &volumes, &overrides, |_| {
                None
            });
        assert_eq!(
            topology.member_external_hubs,
            BTreeMap::from([
                (1, "HUB-A".into()),
                (2, "HUB-A".into()),
                (3, "HUB-A".into()),
                (4, "DISCONNECTED HUB".into()),
            ])
        );
        let groups = &topology.member_hub_groups;
        assert_eq!(groups[&1], groups[&2]);
        assert_eq!(groups[&1], groups[&3]);
        assert_ne!(groups[&1], groups[&4]);
        assert_ne!(groups[&1], groups[&5]);
        assert!(!groups.contains_key(&6));

        let max = UNPOWERED_HUB_MAX_CONCURRENT_WRITES;
        assert_eq!(
            topology.unpowered_hub_write_limits(&BTreeMap::new(), max),
            (
                BTreeMap::from([(1, 2), (2, 2), (3, 2), (4, 1)]),
                BTreeMap::from([(1, max), (2, max)]),
            )
        );
        let power = BTreeMap::from([("HUB-A".into(), true)]);
        assert_eq!(
            topology.unpowered_hub_write_limits(&power, max),
            (BTreeMap::from([(4, 1)]), BTreeMap::from([(1, max)]))
        );

        let direct = MemberUsbTopology::from_volumes(&members, &volumes, |_| None);
        assert!(!direct.member_external_hubs.contains_key(&2));
        assert_eq!(direct.member_hub_groups[&2], direct.member_hub_groups[&5]);
    }

    #[test]
    fn manual_hub_is_shared_with_other_partitions_on_the_same_disk() {
        let mut volumes = [
            volume(1, BusKind::Usb, Some(r"USB\ROOT_HUB30"), true),
            volume(2, BusKind::Usb, None, false),
            volume(3, BusKind::Usb, Some(r"USB\ROOT_HUB30"), true),
        ];
        volumes[0].disk_number = Some(0);
        volumes[1].disk_number = Some(0);
        volumes[2].disk_number = Some(1);
        let members: Vec<_> = (1..)
            .zip(volumes.iter().map(|v| PathBuf::from(&v.access_paths[0])))
            .collect();
        let mut overrides = BTreeMap::from([("2".into(), "hub-a".into())]);
        let topology =
            MemberUsbTopology::from_volumes_with_overrides(&members, &volumes, &overrides, |_| {
                None
            });

        assert_eq!(
            topology.member_hub_groups[&1],
            topology.member_hub_groups[&2]
        );
        assert_ne!(
            topology.member_hub_groups[&1],
            topology.member_hub_groups[&3]
        );
        let max = UNPOWERED_HUB_MAX_CONCURRENT_WRITES;
        assert_eq!(
            topology.unpowered_hub_write_limits(&BTreeMap::new(), max),
            (BTreeMap::from([(1, 1), (2, 1)]), BTreeMap::from([(1, max)]))
        );

        overrides.insert("1".into(), "hub-b".into());
        let topology =
            MemberUsbTopology::from_volumes_with_overrides(&members, &volumes, &overrides, |_| {
                None
            });
        assert_eq!(topology.member_external_hubs[&1], "HUB-B");
        assert_eq!(topology.member_external_hubs[&2], "HUB-A");
    }

    #[test]
    fn detected_hub_on_a_sibling_takes_precedence_over_a_manual_override() {
        let mut volumes = [
            volume(1, BusKind::Usb, None, false),
            volume(2, BusKind::Usb, Some("automatic"), false),
        ];
        volumes[0].disk_number = Some(0);
        volumes[1].disk_number = Some(0);
        let members = [(1, PathBuf::from(&volumes[0].access_paths[0]))];
        let overrides = BTreeMap::from([("1".into(), "manual".into())]);
        let topology =
            MemberUsbTopology::from_volumes_with_overrides(&members, &volumes, &overrides, |_| {
                None
            });
        assert_eq!(topology.member_external_hubs[&1], "AUTOMATIC");
    }
}

pub(crate) fn app_root() -> PathBuf {
    std::env::var_os("LOCALAPPDATA")
        .filter(|value| !value.is_empty())
        .map_or_else(std::env::temp_dir, PathBuf::from)
        .join(APP_DATA_DIR)
}

pub fn default_mount_root() -> PathBuf {
    app_root().join("mounts")
}
pub fn default_backup_root() -> PathBuf {
    app_root().join("backups")
}

#[cfg(test)]
#[path = "../../tests/phase3b/storage_warnings.rs"]
mod storage_warnings_tests;

#[cfg(test)]
#[path = "../../tests/phase3b/volume_safety.rs"]
mod volume_safety_tests;
