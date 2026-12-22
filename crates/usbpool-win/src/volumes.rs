use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    ffi::OsString,
    fs, io, mem,
    path::{Path, PathBuf},
    ptr::{null, null_mut},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use usbpool_core::{config::APP_DATA_DIR, v6::SUPERBLOCK_FILE, SuperblockV6};
use uuid::Uuid;
use windows_sys::{
    core::GUID,
    Win32::{
        Foundation::{ERROR_NO_MORE_FILES, GENERIC_READ, HANDLE, INVALID_HANDLE_VALUE},
        Storage::FileSystem::*,
        System::{
            Ioctl::*,
            SystemInformation::GetWindowsDirectoryW,
            WindowsProgramming::{
                DRIVE_CDROM, DRIVE_FIXED, DRIVE_NO_ROOT_DIR, DRIVE_RAMDISK, DRIVE_REMOTE,
                DRIVE_REMOVABLE,
            },
            IO::DeviceIoControl,
        },
    },
};

use crate::{
    usb_topology::{UsbTopologyInfo, UsbTopologyProbe},
    win::{
        existing_ancestor, from_wide, ok, path_with_slash, powershell_with_timeout, wide, Handle,
        QuietVolumes,
    },
    Result, WinError,
};

pub use crate::usb_topology::{analyze_usb_hub_groups, detect_shared_hub_warnings, UsbLinkSpeed};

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

struct VolumeSearch(HANDLE);
impl Drop for VolumeSearch {
    fn drop(&mut self) {
        unsafe { FindVolumeClose(self.0) };
    }
}

/// Check the current volume names without opening or inspecting any volume.
pub fn volume_guid_exists(guid: &str) -> Result<bool> {
    let guid = canonical_guid(guid)
        .ok_or_else(|| WinError::InvalidInput("expected a volume GUID".into()))?;
    let _quiet = QuietVolumes::new()?;
    let mut name = [0u16; 64];
    let handle = unsafe { FindFirstVolumeW(name.as_mut_ptr(), name.len() as u32) };
    if handle == INVALID_HANDLE_VALUE {
        let error = io::Error::last_os_error();
        return if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
            Ok(false)
        } else {
            Err(error.into())
        };
    }
    let search = VolumeSearch(handle);
    loop {
        if from_wide(&name)
            .to_string_lossy()
            .eq_ignore_ascii_case(&guid)
        {
            return Ok(true);
        }
        if unsafe { FindNextVolumeW(search.0, name.as_mut_ptr(), name.len() as u32) } == 0 {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                Ok(false)
            } else {
                Err(error.into())
            };
        }
    }
}

/// Upper bound for concurrent writes configured through the GUI or its saved settings.
pub const HUB_WRITE_LIMIT_MAX: usize = 16;

pub fn list_volumes(include_empty_readers: bool) -> Result<Vec<VolumeInfo>> {
    let _quiet = QuietVolumes::new()?;
    let protection = ProtectionInventory::read();
    let mut volumes = enumerate_volumes(&protection)?;
    if !include_empty_readers {
        volumes.retain(|info| info.has_media);
    }
    Ok(volumes)
}

fn list_volumes_for_topology() -> Result<Vec<VolumeInfo>> {
    let _quiet = QuietVolumes::new()?;
    enumerate_volumes(&ProtectionInventory::empty())
}

fn enumerate_volumes(protection: &ProtectionInventory) -> Result<Vec<VolumeInfo>> {
    let mut name = [0u16; 64];
    let handle = unsafe { FindFirstVolumeW(name.as_mut_ptr(), name.len() as u32) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error().into());
    }
    let search = VolumeSearch(handle);
    let mut volumes = Vec::new();
    let mut usb_topology = UsbTopologyProbe::default();
    let mut disks = HashMap::new();
    loop {
        volumes.push(inspect_volume(
            from_wide(&name).to_string_lossy().into_owned(),
            protection,
            &mut usb_topology,
            &mut disks,
        ));
        if unsafe { FindNextVolumeW(search.0, name.as_mut_ptr(), name.len() as u32) } == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                break;
            }
            return Err(error.into());
        }
    }
    let mut disk_volumes = HashMap::<_, Vec<_>>::new();
    let mut seen_disks = HashSet::new();
    for (index, volume) in volumes.iter().enumerate() {
        if let Some(number) = volume.disk_number {
            seen_disks.insert(number);
            disk_volumes.entry(number).or_default().push(index);
        }
    }
    for (number, indices) in disk_volumes {
        let group: Vec<_> = indices.iter().map(|&index| &volumes[index]).collect();
        if !can_format_disk_volumes(&group) {
            continue;
        }
        let reason = protection.disk_merge_block_reason(number, &group);
        for index in indices {
            volumes[index].can_merge_disk_format = reason.is_none();
            volumes[index].merge_block_reason = reason.map(str::to_owned);
        }
    }
    for disk in &protection.disks {
        if seen_disks.contains(&disk.number) {
            continue;
        }
        let Some(bus_type) = disk.supported_bus() else {
            continue;
        };
        if disk.size == 0 {
            continue;
        }
        let has_media = !disk.operational_status.eq_ignore_ascii_case("No Media");
        let topology = if bus_type == BusKind::Usb {
            usb_topology.inspect(disk.number).unwrap_or_default()
        } else {
            Default::default()
        };
        let is_system_protected =
            disk.is_system || disk.is_boot || disk.is_read_only || disk.is_offline;
        let protection_reason = if disk.is_system || disk.is_boot {
            Some("Windows system or boot disk".to_owned())
        } else if disk.is_read_only {
            Some("disk is read-only".to_owned())
        } else if disk.is_offline {
            Some("disk is offline".to_owned())
        } else {
            None
        };
        let mut info = VolumeInfo {
            volume_guid: format!("disk:{}", disk.number),
            disk_number: Some(disk.number),
            partition_number: None,
            disk_partition_count: disk.number_of_partitions,
            disk_total_bytes: disk.size,
            can_merge_disk_format: false,
            merge_block_reason: None,
            drive_letter: None,
            mount_folders: Vec::new(),
            access_paths: Vec::new(),
            label: String::new(),
            filesystem: disk.partition_style.clone(),
            drive_type: DriveKind::Removable,
            bus_type,
            usb_hub_is_external: is_external_hub(&topology),
            usb_hub_id: topology.hub_id,
            usb_hub_name: topology.hub_name,
            usb_speed: topology.link_speed,
            usb_speed_warning: topology.speed_warning,
            product_name: disk.friendly_name.trim().to_owned(),
            total_bytes: disk.size,
            free_bytes: 0,
            has_media,
            is_system_protected,
            protection_reason,
            disk_only: true,
            disk_path: (!disk.path.is_empty()).then(|| disk.path.clone()),
            pool_membership: None,
            has_usbpool_dir: false,
            has_pool_manifest: false,
        };
        let reason = protection.disk_merge_block_reason(disk.number, &[&info]);
        info.can_merge_disk_format = reason.is_none();
        info.merge_block_reason = reason.map(str::to_owned);
        volumes.push(info);
    }
    Ok(volumes)
}

fn has_multiple_partitions(volumes: &[&VolumeInfo]) -> bool {
    volumes.len() >= 2 || volumes.iter().any(|v| v.disk_partition_count >= 2)
}

fn has_unknown_partition_volume(volumes: &[&VolumeInfo]) -> bool {
    volumes.iter().any(|v| {
        v.has_media
            && !v.disk_only
            && v.total_bytes == 0
            && v.filesystem.is_empty()
            && v.disk_total_bytes > 0
    })
}

fn can_format_disk_volumes(volumes: &[&VolumeInfo]) -> bool {
    has_multiple_partitions(volumes) || has_unknown_partition_volume(volumes)
}

pub fn ensure_disk_mergeable(
    disk_number: u32,
    storage_paths: &[PathBuf],
) -> Result<Vec<VolumeInfo>> {
    let _quiet = QuietVolumes::new()?;
    ensure_disk_mergeable_with_inventory(disk_number, storage_paths, &ProtectionInventory::read())
}

pub(crate) fn ensure_disk_mergeable_with_inventory(
    disk_number: u32,
    storage_paths: &[PathBuf],
    protection: &ProtectionInventory,
) -> Result<Vec<VolumeInfo>> {
    let targets: Vec<_> = enumerate_volumes(protection)?
        .into_iter()
        .filter(|v| v.disk_number == Some(disk_number))
        .collect();
    let first = targets
        .first()
        .ok_or_else(|| WinError::VolumeNotFound(format!("disk {disk_number}")))?;
    if !first.can_merge_disk_format {
        return Err(WinError::ProtectedVolume(format!(
            "disk {disk_number}: {}",
            first
                .merge_block_reason
                .as_deref()
                .unwrap_or("the disk does not have multiple partitions or volumes")
        )));
    }
    ensure_storage_paths_outside(&targets, storage_paths)?;
    Ok(targets)
}

pub fn verify_disk_volume_guids<'a>(
    volumes: &[VolumeInfo],
    reviewed_guids: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    let current: HashSet<_> = volumes
        .iter()
        .map(|v| v.volume_guid.to_ascii_lowercase())
        .collect();
    let mut reviewed = HashSet::new();
    for guid in reviewed_guids {
        if !reviewed.insert(guid.to_ascii_lowercase()) {
            return Err(WinError::InvalidInput(
                "a disk volume was reviewed twice".into(),
            ));
        }
    }
    if current != reviewed {
        return Err(WinError::InvalidInput(
            "the disk's volume list changed; inspect the disk again".into(),
        ));
    }
    Ok(())
}

/// Identify pool members on volumes currently connected at USB 3.x speeds.
pub fn usb3_member_roots(member_roots: &[PathBuf]) -> BTreeSet<PathBuf> {
    let Ok(volumes) = list_volumes_for_topology() else {
        return BTreeSet::new();
    };
    usb3_member_roots_with_volumes(member_roots, &volumes)
}

/// Identify USB 3.x member roots using an existing Windows volume inventory.
pub fn usb3_member_roots_with_volumes(
    member_roots: &[PathBuf],
    volumes: &[VolumeInfo],
) -> BTreeSet<PathBuf> {
    if volumes.is_empty() {
        return BTreeSet::new();
    }
    member_roots
        .iter()
        .filter(|root| {
            let resolved = resolved_member_root(root);
            member_volume(&resolved, volumes, |path| containing_volume_guid(path).ok())
                .is_some_and(is_usb3_volume)
        })
        .cloned()
        .collect()
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MemberUsbTopology {
    pub usb3_member_roots: BTreeSet<PathBuf>,
    pub member_hub_groups: BTreeMap<u32, u32>,
    pub member_external_hubs: BTreeMap<u32, String>,
}

impl MemberUsbTopology {
    /// Match supplied member paths against an inventory, optionally resolving their volume GUIDs.
    pub fn from_volumes(
        members: &[(u32, PathBuf)],
        volumes: &[VolumeInfo],
        resolve_guid: impl FnMut(&Path) -> Option<String>,
    ) -> Self {
        Self::from_volumes_with_overrides(members, volumes, &BTreeMap::new(), resolve_guid)
    }

    /// Match members and apply manual external hub assignments to direct connections.
    pub fn from_volumes_with_overrides(
        members: &[(u32, PathBuf)],
        volumes: &[VolumeInfo],
        volume_hub_overrides: &BTreeMap<String, String>,
        mut resolve_guid: impl FnMut(&Path) -> Option<String>,
    ) -> Self {
        collect_member_usb_topology(members, volumes, volume_hub_overrides, |root| {
            member_volume(root, volumes, &mut resolve_guid)
        })
    }

    /// Build write limits for external hubs whose separate power is off or unset.
    pub fn unpowered_hub_write_limits(
        &self,
        hub_external_power: &BTreeMap<String, bool>,
        max_concurrent: usize,
    ) -> (BTreeMap<u32, u32>, BTreeMap<u32, usize>) {
        self.unpowered_hub_write_limits_with_overrides(
            hub_external_power,
            &BTreeMap::new(),
            max_concurrent,
        )
    }

    /// Build write limits using the saved override for each unpowered external hub.
    pub fn unpowered_hub_write_limits_with_overrides(
        &self,
        hub_external_power: &BTreeMap<String, bool>,
        hub_write_limits: &BTreeMap<String, usize>,
        default_max_concurrent: usize,
    ) -> (BTreeMap<u32, u32>, BTreeMap<u32, usize>) {
        let mut member_hubs = BTreeMap::new();
        let mut hub_limits = BTreeMap::new();

        let mut groups = BTreeMap::<&str, Vec<u32>>::new();
        for (&member_id, hub_id) in &self.member_external_hubs {
            if !hub_external_power.get(hub_id).copied().unwrap_or(false) {
                groups.entry(hub_id).or_default().push(member_id);
            }
        }
        let limited_groups = groups.into_iter().filter_map(|(hub_id, members)| {
            let limit = hub_write_limits
                .get(hub_id)
                .copied()
                .unwrap_or(default_max_concurrent);
            (limit > 0).then_some((members, limit))
        });
        for (group_id, (members, limit)) in (1u32..).zip(limited_groups) {
            member_hubs.extend(members.into_iter().map(|member_id| (member_id, group_id)));
            hub_limits.insert(group_id, limit);
        }
        (member_hubs, hub_limits)
    }
}

/// Map actual member IDs to known hub groups using the supplied inventory and GUID resolver.
pub fn member_hub_groups_from_volumes(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    resolve_guid: impl FnMut(&Path) -> Option<String>,
) -> BTreeMap<u32, u32> {
    MemberUsbTopology::from_volumes(members, volumes, resolve_guid).member_hub_groups
}

/// Inspect both USB link speeds and hub groups with a single Windows volume enumeration.
pub fn inspect_member_usb_topology(members: &[(u32, PathBuf)]) -> MemberUsbTopology {
    let Ok(volumes) = list_volumes_for_topology() else {
        return MemberUsbTopology::default();
    };
    inspect_member_usb_topology_with_volumes(members, &volumes)
}

/// Inspect member topology using an existing Windows volume inventory.
pub fn inspect_member_usb_topology_with_volumes(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
) -> MemberUsbTopology {
    inspect_member_usb_topology_with_overrides(members, volumes, &BTreeMap::new())
}

/// Inspect member topology and apply stored external hub assignments.
pub fn inspect_member_usb_topology_with_overrides(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    volume_hub_overrides: &BTreeMap<String, String>,
) -> MemberUsbTopology {
    collect_member_usb_topology(members, volumes, volume_hub_overrides, |root| {
        let resolved = resolved_member_root(root);
        member_volume(&resolved, volumes, |path| containing_volume_guid(path).ok())
    })
}

pub fn member_hub_groups_for_members(members: &[(u32, PathBuf)]) -> BTreeMap<u32, u32> {
    inspect_member_usb_topology(members).member_hub_groups
}

fn collect_member_usb_topology<'a>(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    volume_hub_overrides: &BTreeMap<String, String>,
    mut find_volume: impl FnMut(&Path) -> Option<&'a VolumeInfo>,
) -> MemberUsbTopology {
    let mut topology = MemberUsbTopology::default();
    if volumes.is_empty() {
        return topology;
    }
    let overrides: BTreeMap<_, _> = volume_hub_overrides
        .iter()
        .filter_map(|(guid, hub_id)| {
            nonempty_hub_id(Some(hub_id)).map(|hub_id| (guid.trim().to_ascii_lowercase(), hub_id))
        })
        .collect();
    let mut detected_hubs_by_disk = HashMap::new();
    let mut overrides_by_disk = HashMap::new();
    for volume in volumes {
        let Some(disk) = volume.disk_number else {
            continue;
        };
        if let Some(hub) = detected_external_hub_id(volume) {
            detected_hubs_by_disk.entry(disk).or_insert(hub);
        }
        if let Some(hub) = manual_external_hub_id(volume, &overrides) {
            overrides_by_disk.entry(disk).or_insert(hub);
        }
    }
    let external_hubs: HashMap<_, _> = volumes
        .iter()
        .filter_map(|volume| {
            let disk = volume.disk_number;
            let hub = detected_external_hub_id(volume)
                .or_else(|| disk.and_then(|disk| detected_hubs_by_disk.get(&disk).copied()))
                .or_else(|| manual_external_hub_id(volume, &overrides))
                .or_else(|| disk.and_then(|disk| overrides_by_disk.get(&disk).copied()));
            hub.map(|hub_id| (volume.volume_guid.as_str(), hub_id))
        })
        .collect();
    let groups = crate::usb_topology::analyze_usb_hub_groups_by(volumes, |volume| {
        external_hubs
            .get(volume.volume_guid.as_str())
            .copied()
            .or_else(|| {
                // Keep the detected USB root hub for placement when there is no override.
                if volume.bus_type == BusKind::Usb {
                    nonempty_hub_id(volume.usb_hub_id.as_deref())
                } else {
                    None
                }
            })
    });
    for (id, root) in members {
        let Some(volume) = find_volume(root) else {
            continue;
        };
        if is_usb3_volume(volume) {
            topology.usb3_member_roots.insert(root.clone());
        }
        if let Some(&group) = groups.get(&volume.volume_guid) {
            topology.member_hub_groups.insert(*id, group);
        }
        if let Some(hub_id) = external_hubs.get(volume.volume_guid.as_str()) {
            topology
                .member_external_hubs
                .insert(*id, hub_id.to_ascii_uppercase());
        }
    }
    topology
}

fn detected_external_hub_id(volume: &VolumeInfo) -> Option<&str> {
    if volume.bus_type == BusKind::Usb && volume.usb_hub_is_external {
        return nonempty_hub_id(volume.usb_hub_id.as_deref());
    }
    None
}

fn manual_external_hub_id<'a>(
    volume: &VolumeInfo,
    overrides: &BTreeMap<String, &'a str>,
) -> Option<&'a str> {
    if !volume.disk_only
        && (matches!(volume.bus_type, BusKind::Usb | BusKind::Sd | BusKind::Mmc)
            || volume.drive_type == DriveKind::Removable)
    {
        return overrides
            .get(&volume.volume_guid.trim().to_ascii_lowercase())
            .copied();
    }
    None
}

fn is_usb3_volume(volume: &VolumeInfo) -> bool {
    volume.bus_type == BusKind::Usb && volume.usb_speed.is_usb3()
}

fn nonempty_hub_id(hub_id: Option<&str>) -> Option<&str> {
    hub_id.map(str::trim).filter(|id| !id.is_empty())
}

fn is_external_hub(topology: &UsbTopologyInfo) -> bool {
    nonempty_hub_id(topology.hub_id.as_deref()).is_some() && !topology.hub_is_root
}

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

fn resolved_member_root(root: &Path) -> PathBuf {
    // Follow junctions and symlinks to the volume that will serve the I/O.
    fs::canonicalize(root)
        .or_else(|_| std::path::absolute(root))
        .unwrap_or_else(|_| root.to_owned())
}

fn member_volume<'a>(
    root: &Path,
    volumes: &'a [VolumeInfo],
    mut resolve_guid: impl FnMut(&Path) -> Option<String>,
) -> Option<&'a VolumeInfo> {
    let guid = resolve_guid(root).or_else(|| {
        root.ancestors()
            .find_map(|path| canonical_guid(&path.to_string_lossy()))
    });
    if let Some(guid) = guid {
        return volumes
            .iter()
            .find(|volume| volume.volume_guid.eq_ignore_ascii_case(&guid));
    }

    let root_key = access_key(&root.to_string_lossy());
    // Prefer the deepest mount point when one volume is mounted inside another.
    volumes
        .iter()
        .flat_map(|volume| volume.access_paths.iter().map(move |path| (volume, path)))
        .filter_map(|(volume, path)| {
            let key = access_key(path);
            let matches_root = root_key == key
                || root_key
                    .strip_prefix(&key)
                    .is_some_and(|rest| rest.starts_with('\\'));
            matches_root.then_some((volume, key.len()))
        })
        .max_by_key(|(_, len)| *len)
        .map(|(volume, _)| volume)
}

pub fn resolve_volume(query: &str) -> Result<VolumeInfo> {
    let query = query.trim();
    let volumes = list_volumes(true)?;
    let guid = canonical_guid(query);
    let matches_path = |info: &&VolumeInfo| {
        guid.as_ref()
            .is_some_and(|g| g.eq_ignore_ascii_case(&info.volume_guid))
            || info
                .access_paths
                .iter()
                .any(|path| access_key(query) == access_key(path))
    };
    if let Some(volume) = volumes.iter().find(matches_path) {
        return Ok(volume.clone());
    }
    if query.contains(['\\', '/']) {
        if let Ok(guid) = mount_point_volume_guid(Path::new(query)) {
            if let Some(volume) = volumes
                .iter()
                .find(|volume| guid.eq_ignore_ascii_case(&volume.volume_guid))
            {
                return Ok(volume.clone());
            }
        }
    }
    let mut matches = volumes
        .into_iter()
        .filter(|info| !info.label.is_empty() && info.label.to_lowercase() == query.to_lowercase());
    let volume = matches
        .next()
        .ok_or_else(|| WinError::VolumeNotFound(query.into()))?;
    if matches.next().is_some() {
        return Err(WinError::AmbiguousVolume(query.into()));
    }
    Ok(volume)
}

#[allow(dead_code)] // Standalone counterpart to the batch helper.
pub(crate) fn volume_for_change(guid: &str) -> Result<VolumeInfo> {
    let _quiet = QuietVolumes::new()?;
    volume_for_change_with_inventory(guid, &ProtectionInventory::read())
}

pub(crate) fn volume_for_change_with_inventory(
    guid: &str,
    protection: &ProtectionInventory,
) -> Result<VolumeInfo> {
    let _quiet = QuietVolumes::new()?;
    let guid = canonical_guid(guid)
        .ok_or_else(|| WinError::InvalidInput("expected a volume GUID".into()))?;
    let info = inspect_volume(
        guid,
        protection,
        &mut UsbTopologyProbe::default(),
        &mut HashMap::new(),
    );
    info.ensure_mutable()?;
    Ok(info)
}

fn access_key(path: &str) -> String {
    let path = path.replace('/', "\\");
    path.strip_prefix(r"\\?\")
        .unwrap_or(&path)
        .trim_end_matches('\\')
        .to_lowercase()
}

pub(crate) fn canonical_guid(query: &str) -> Option<String> {
    let query = query.trim_end_matches(['\\', '/']);
    let query = if query
        .get(..10)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(r"\\?\Volume"))
    {
        &query[10..]
    } else {
        query
    };
    let id = Uuid::parse_str(query.trim_start_matches('{').trim_end_matches('}')).ok()?;
    Some(format!("\\\\?\\Volume{{{id}}}\\"))
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CimVolume {
    #[serde(rename = "DeviceID")]
    device_id: String,
    boot_volume: Option<bool>,
    system_volume: Option<bool>,
    page_file_present: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CimDisk {
    number: u32,
    #[serde(default)]
    friendly_name: String,
    #[serde(default)]
    bus_type: String,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    partition_style: String,
    #[serde(default)]
    number_of_partitions: u32,
    #[serde(default)]
    operational_status: String,
    #[serde(default)]
    is_system: bool,
    #[serde(default)]
    is_boot: bool,
    #[serde(default)]
    is_read_only: bool,
    #[serde(default)]
    is_offline: bool,
    #[serde(default)]
    path: String,
}

impl CimDisk {
    fn supported_bus(&self) -> Option<BusKind> {
        match self.bus_type.to_ascii_uppercase().as_str() {
            "USB" => Some(BusKind::Usb),
            "SD" => Some(BusKind::Sd),
            "MMC" => Some(BusKind::Mmc),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CimInventory {
    #[serde(default)]
    volumes: Vec<CimVolume>,
    #[serde(default)]
    disks: Vec<CimDisk>,
}

pub(crate) struct ProtectionInventory {
    windows_volume: Option<String>,
    system_drive: Option<String>,
    volumes: HashMap<String, CimVolume>,
    protected_disk_numbers: HashSet<u32>,
    disks: Vec<CimDisk>,
}

impl ProtectionInventory {
    pub(crate) fn empty() -> Self {
        Self {
            windows_volume: None,
            system_drive: None,
            volumes: HashMap::new(),
            protected_disk_numbers: HashSet::new(),
            disks: Vec::new(),
        }
    }

    pub(crate) fn read() -> Self {
        let mut dir = [0; 32768];
        let len = unsafe { GetWindowsDirectoryW(dir.as_mut_ptr(), dir.len() as u32) };
        let windows_volume = (len != 0 && (len as usize) < dir.len())
            .then(|| PathBuf::from(from_wide(&dir)))
            .and_then(|path| containing_volume_guid(&path).ok());
        let script = r"
            $volumes = @(Get-CimInstance Win32_Volume -OperationTimeoutSec 10 | Select-Object DeviceID,BootVolume,SystemVolume,PageFilePresent)
            $disks = @(Get-Disk -ErrorAction SilentlyContinue | ForEach-Object {
                [pscustomobject]@{
                    Number = [uint32]$_.Number
                    FriendlyName = [string]$_.FriendlyName
                    BusType = [string]$_.BusType
                    Size = [uint64]$_.Size
                    PartitionStyle = [string]$_.PartitionStyle
                    NumberOfPartitions = [uint32]$_.NumberOfPartitions
                    OperationalStatus = [string]$_.OperationalStatus
                    IsSystem = [bool]$_.IsSystem
                    IsBoot = [bool]$_.IsBoot
                    IsReadOnly = [bool]$_.IsReadOnly
                    IsOffline = [bool]$_.IsOffline
                    Path = [string]$_.Path
                }
            })
            ConvertTo-Json -InputObject ([pscustomobject]@{ Volumes = $volumes; Disks = $disks }) -Depth 3 -Compress
        ";
        let inventory = powershell_with_timeout(script, &[], Duration::from_secs(15))
            .ok()
            .and_then(|json| serde_json::from_str::<CimInventory>(&json).ok());
        let (raw_volumes, disks) = match inventory {
            Some(inv) => (inv.volumes, inv.disks),
            None => (Vec::new(), Vec::new()),
        };
        let volumes: HashMap<_, _> = raw_volumes
            .into_iter()
            .filter_map(|volume| Some((canonical_guid(&volume.device_id)?, volume)))
            .collect();
        let system_drive = std::env::var("SystemDrive").ok();
        let system_volume = system_drive.as_deref().and_then(|drive| {
            let root = format!("{drive}\\");
            mount_point_volume_guid(Path::new(&root)).ok()
        });
        let mut protected_disk_numbers: HashSet<u32> = windows_volume
            .iter()
            .chain(system_volume.iter())
            .chain(
                volumes
                    .iter()
                    .filter(|(_, v)| v.is_protected())
                    .map(|(guid, _)| guid),
            )
            .filter_map(|guid| device(guid.trim_end_matches('\\')))
            .flat_map(|handle| volume_disk_numbers(&handle))
            .collect();
        for disk in &disks {
            if disk.is_system || disk.is_boot {
                protected_disk_numbers.insert(disk.number);
            }
        }
        Self {
            windows_volume,
            system_drive,
            volumes,
            protected_disk_numbers,
            disks,
        }
    }

    fn system_volume_reason(&self, info: &VolumeInfo) -> Option<&'static str> {
        if self
            .windows_volume
            .as_ref()
            .is_some_and(|guid| guid.eq_ignore_ascii_case(&info.volume_guid))
            || self.system_drive.as_ref().is_some_and(|drive| {
                info.access_paths
                    .iter()
                    .any(|path| access_key(path) == access_key(drive))
            })
        {
            return Some("Windows system drive");
        }
        if self
            .volume_identity(info)
            .is_some_and(CimVolume::is_protected)
        {
            return Some("boot, system or pagefile volume");
        }
        None
    }

    fn volume_identity(&self, info: &VolumeInfo) -> Option<&CimVolume> {
        self.volumes.get(&canonical_guid(&info.volume_guid)?)
    }

    fn disk_merge_block_reason(&self, number: u32, group: &[&VolumeInfo]) -> Option<&'static str> {
        if self.windows_volume.is_none() || self.volumes.is_empty() {
            Some("Windows could not verify boot, system and pagefile safety")
        } else if self.protected_disk_numbers.contains(&number)
            || group.iter().any(|v| self.system_volume_reason(v).is_some())
        {
            Some("the disk contains a Windows system, boot or pagefile volume")
        } else if !group.iter().any(|v| v.has_media) {
            Some("media is unavailable")
        } else if self
            .disks
            .iter()
            .find(|d| d.number == number)
            .is_some_and(|d| d.is_read_only || d.is_offline)
        {
            Some("the disk is read-only or offline")
        } else if group
            .iter()
            .any(|v| v.drive_type != DriveKind::Removable && v.bus_type != BusKind::Usb)
        {
            Some("the disk contains a volume that is neither USB nor removable")
        } else if group.iter().any(|v| v.pool_membership.is_some()) {
            Some("remove all volumes on the disk from their pools before formatting")
        } else {
            None
        }
    }

    fn reason(&self, info: &VolumeInfo, partition: PartitionSafety) -> Option<&'static str> {
        if let Some(reason) = self.system_volume_reason(info) {
            return Some(reason);
        }
        if partition == PartitionSafety::Reserved {
            return Some("EFI, recovery, active or reserved partition");
        }
        if info.drive_type == DriveKind::Fixed && info.bus_type != BusKind::Usb {
            return Some("fixed non-USB volume");
        }
        if !matches!(info.drive_type, DriveKind::Removable | DriveKind::Fixed) || !info.has_media {
            return Some("unsupported drive type or media unavailable");
        }
        if self.windows_volume.is_none()
            || partition != PartitionSafety::Data
            || !self.volume_identity(info).is_some_and(|entry| {
                entry.boot_volume == Some(false)
                    && entry.system_volume == Some(false)
                    && entry.page_file_present == Some(false)
            })
        {
            return Some("Windows could not verify boot, recovery and pagefile safety");
        }
        None
    }
}

impl CimVolume {
    fn is_protected(&self) -> bool {
        self.boot_volume == Some(true)
            || self.system_volume == Some(true)
            || self.page_file_present == Some(true)
    }
}

fn inspect_volume(
    guid: String,
    protection: &ProtectionInventory,
    usb_topology: &mut UsbTopologyProbe,
    disks: &mut HashMap<u32, DiskDetails>,
) -> VolumeInfo {
    let path = wide(&guid);
    let paths = access_paths(&path).unwrap_or_default();
    let letter = paths.iter().find_map(|path| drive_letter(path));
    let mount_folders = paths
        .iter()
        .filter(|path| drive_letter(path).is_none())
        .map(PathBuf::from)
        .collect();
    let mut label = [0u16; 256];
    let mut filesystem = [0u16; 64];
    let volume_information = unsafe {
        GetVolumeInformationW(
            path.as_ptr(),
            label.as_mut_ptr(),
            label.len() as u32,
            null_mut(),
            null_mut(),
            null_mut(),
            filesystem.as_mut_ptr(),
            filesystem.len() as u32,
        )
    };
    let (total_bytes, free_bytes) = disk_space(Path::new(&guid)).unwrap_or_default();
    let storage = storage_details(&guid);
    let disk_number = physical_disk_number(storage.number.as_ref());
    let disk = disk_number
        .map(|number| {
            *disks
                .entry(number)
                .or_insert_with(|| DiskDetails::read(number))
        })
        .unwrap_or_default();
    let has_media = volume_information != 0 || total_bytes != 0 || disk.total_bytes > 0;
    let drive_type = match unsafe { GetDriveTypeW(path.as_ptr()) } {
        DRIVE_FIXED => DriveKind::Fixed,
        DRIVE_REMOVABLE => DriveKind::Removable,
        DRIVE_NO_ROOT_DIR => DriveKind::NoRoot,
        DRIVE_REMOTE => DriveKind::Remote,
        DRIVE_CDROM => DriveKind::CdRom,
        DRIVE_RAMDISK => DriveKind::RamDisk,
        _ => DriveKind::Unknown,
    };
    let topology = if storage.bus == BusKind::Usb {
        disk_number
            .and_then(|number| usb_topology.inspect(number))
            .unwrap_or_default()
    } else {
        Default::default()
    };
    let (pool_membership, has_usbpool_dir, has_pool_manifest) = if has_media {
        let root = Path::new(&guid);
        let usbpool_dir = root.join(".usbpool");
        let direct_marker = root.join(SUPERBLOCK_FILE).try_exists().unwrap_or(false);
        (
            membership(root),
            usbpool_dir.is_dir() || direct_marker,
            usbpool_dir.join(SUPERBLOCK_FILE).is_file() || direct_marker,
        )
    } else {
        (None, false, false)
    };
    let mut info = VolumeInfo {
        volume_guid: guid,
        disk_number,
        partition_number: storage
            .number
            .as_ref()
            .map(|number| number.PartitionNumber)
            .filter(|&n| n != u32::MAX),
        disk_partition_count: disk.partition_count,
        disk_total_bytes: disk.total_bytes,
        can_merge_disk_format: false,
        merge_block_reason: None,
        drive_letter: letter,
        mount_folders,
        access_paths: paths,
        label: from_wide(&label).to_string_lossy().into_owned(),
        filesystem: from_wide(&filesystem).to_string_lossy().into_owned(),
        drive_type,
        bus_type: storage.bus,
        usb_hub_is_external: is_external_hub(&topology),
        usb_hub_id: topology.hub_id,
        usb_hub_name: topology.hub_name,
        usb_speed: topology.link_speed,
        usb_speed_warning: topology.speed_warning,
        product_name: storage.product,
        total_bytes,
        free_bytes,
        has_media,
        is_system_protected: false,
        protection_reason: None,
        disk_only: false,
        disk_path: None,
        pool_membership,
        has_usbpool_dir,
        has_pool_manifest,
    };
    info.protection_reason = protection
        .reason(&info, storage.partition)
        .map(str::to_owned);
    info.is_system_protected = info.protection_reason.is_some();
    info
}

fn membership(root: &Path) -> Option<VolumePoolMembership> {
    let block = SuperblockV6::read_member_root(root).ok()?;
    Some(VolumePoolMembership {
        pool_id: block.pool_id_string(),
        meta_dir: block.meta_dir().unwrap_or_default(),
        pool_name: block.pool_name,
        member_id: block.member_id,
    })
}

fn access_paths(name: &[u16]) -> io::Result<Vec<String>> {
    let mut buf = vec![0u16; 256];
    loop {
        let mut needed = 0;
        let result = unsafe {
            GetVolumePathNamesForVolumeNameW(
                name.as_ptr(),
                buf.as_mut_ptr(),
                buf.len() as u32,
                &mut needed,
            )
        };
        if result != 0 {
            return Ok(buf
                .split(|&ch| ch == 0)
                .take_while(|part| !part.is_empty())
                .map(String::from_utf16_lossy)
                .collect());
        }
        let error = io::Error::last_os_error();
        if needed as usize <= buf.len() {
            return Err(error);
        }
        buf.resize(needed as usize, 0);
    }
}

pub(crate) fn drive_letter(path: &str) -> Option<char> {
    match path.trim_end_matches('\\').as_bytes() {
        [letter, b':'] if letter.is_ascii_alphabetic() => Some(letter.to_ascii_uppercase().into()),
        _ => None,
    }
}

fn device(path: &str) -> Option<Handle> {
    open_device(&wide(path), 0)
}

pub(crate) fn open_device(path: &[u16], access: u32) -> Option<Handle> {
    if path.last() != Some(&0) {
        return None;
    }
    let handle = unsafe {
        CreateFileW(
            path.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            null(),
            OPEN_EXISTING,
            0,
            null_mut(),
        )
    };
    (handle != INVALID_HANDLE_VALUE).then(|| Handle(handle))
}

fn query<T: Default>(device: &Handle, code: u32) -> Option<T> {
    let mut result = T::default();
    let mut bytes = 0;
    let success = unsafe {
        DeviceIoControl(
            device.0,
            code,
            null(),
            0,
            (&mut result as *mut T).cast(),
            mem::size_of::<T>() as u32,
            &mut bytes,
            null_mut(),
        )
    };
    (success != 0 && bytes as usize >= mem::size_of::<T>()).then_some(result)
}

fn physical_disk_number(number: Option<&STORAGE_DEVICE_NUMBER>) -> Option<u32> {
    number
        .filter(|number| number.DeviceType == FILE_DEVICE_DISK && number.DeviceNumber != u32::MAX)
        .map(|number| number.DeviceNumber)
}

pub(crate) fn device_disk_number(handle: &Handle) -> Option<u32> {
    let number = query(handle, IOCTL_STORAGE_GET_DEVICE_NUMBER);
    physical_disk_number(number.as_ref())
}

fn physical_disk(number: u32) -> Option<Handle> {
    device(&format!(r"\\.\PhysicalDrive{number}"))
}

fn query_buffer(device: &Handle, code: u32, buffer: &mut [u8]) -> Option<usize> {
    let mut bytes = 0;
    let success = unsafe {
        DeviceIoControl(
            device.0,
            code,
            null(),
            0,
            buffer.as_mut_ptr().cast(),
            buffer.len() as u32,
            &mut bytes,
            null_mut(),
        )
    };
    (success != 0 && bytes as usize <= buffer.len()).then_some(bytes as usize)
}

fn volume_disk_numbers(volume: &Handle) -> Vec<u32> {
    let mut buffer = vec![0; 64 * 1024];
    if let Some(bytes) = query_buffer(volume, IOCTL_VOLUME_GET_VOLUME_DISK_EXTENTS, &mut buffer) {
        buffer.truncate(bytes);
        let count_offset = mem::offset_of!(VOLUME_DISK_EXTENTS, NumberOfDiskExtents);
        let entries_offset = mem::offset_of!(VOLUME_DISK_EXTENTS, Extents);
        let number_offset = mem::offset_of!(DISK_EXTENT, DiskNumber);
        if let Some((count, entries)) =
            read_u32(&buffer, count_offset).zip(buffer.get(entries_offset..))
        {
            let entries = entries.chunks_exact(mem::size_of::<DISK_EXTENT>());
            if count > 0 && count as usize <= entries.len() {
                return entries
                    .take(count as usize)
                    .filter_map(|entry| read_u32(entry, number_offset))
                    .collect();
            }
        }
    }
    device_disk_number(volume).into_iter().collect()
}

#[derive(Clone, Copy, Default)]
struct DiskDetails {
    total_bytes: u64,
    partition_count: u32,
}

impl DiskDetails {
    fn read(number: u32) -> Self {
        let path = wide(format!(r"\\.\PhysicalDrive{number}"));
        let Some(disk) = open_device(&path, GENERIC_READ).or_else(|| open_device(&path, 0)) else {
            return Self::default();
        };
        // The length IOCTL requires read access. A standard user can still query geometry.
        let total_bytes = query::<GET_LENGTH_INFORMATION>(&disk, IOCTL_DISK_GET_LENGTH_INFO)
            .and_then(|info| u64::try_from(info.Length).ok())
            .or_else(|| {
                let mut buffer = [0; 1024];
                let bytes = query_buffer(&disk, IOCTL_DISK_GET_DRIVE_GEOMETRY_EX, &mut buffer)?;
                let offset = mem::offset_of!(DISK_GEOMETRY_EX, DiskSize);
                u64::try_from(read_i64(&buffer[..bytes], offset)?).ok()
            })
            .unwrap_or_default();
        // Allocate enough space for the layout in one call, including MBR padding entries.
        let mut buffer = vec![0; 64 * 1024];
        let partition_count = query_buffer(&disk, IOCTL_DISK_GET_DRIVE_LAYOUT_EX, &mut buffer)
            .and_then(|bytes| count_disk_partitions(&buffer[..bytes]))
            .unwrap_or_default();
        Self {
            total_bytes,
            partition_count,
        }
    }
}

fn read_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(offset..offset + 4)?.try_into().ok()?,
    ))
}

fn read_i64(bytes: &[u8], offset: usize) -> Option<i64> {
    Some(i64::from_le_bytes(
        bytes.get(offset..offset + 8)?.try_into().ok()?,
    ))
}

fn count_disk_partitions(layout: &[u8]) -> Option<u32> {
    let count = read_u32(
        layout,
        mem::offset_of!(DRIVE_LAYOUT_INFORMATION_EX, PartitionCount),
    )?;
    let entries = layout
        .get(mem::offset_of!(DRIVE_LAYOUT_INFORMATION_EX, PartitionEntry)..)?
        .chunks_exact(mem::size_of::<PARTITION_INFORMATION_EX>());
    if count as usize > entries.len() {
        return None;
    }
    // Decode the layout as bytes so no Win32 BOOLEAN is read as a Rust bool.
    let valid = entries.take(count as usize).filter(|entry| {
        let length = mem::offset_of!(PARTITION_INFORMATION_EX, PartitionLength);
        let style = mem::offset_of!(PARTITION_INFORMATION_EX, PartitionStyle);
        let data = mem::offset_of!(PARTITION_INFORMATION_EX, Anonymous);
        if read_i64(entry, length).unwrap_or_default() <= 0 {
            return false;
        }
        match read_u32(entry, style).map(|value| value as PARTITION_STYLE) {
            Some(PARTITION_STYLE_MBR) => {
                entry[data + mem::offset_of!(PARTITION_INFORMATION_MBR, PartitionType)] != 0
            }
            Some(PARTITION_STYLE_GPT) => {
                let offset = data + mem::offset_of!(PARTITION_INFORMATION_GPT, PartitionType);
                entry[offset..offset + mem::size_of::<GUID>()]
                    .iter()
                    .any(|&byte| byte != 0)
            }
            _ => false,
        }
    });
    Some(valid.count() as u32)
}

struct StorageDetails {
    number: Option<STORAGE_DEVICE_NUMBER>,
    bus: BusKind,
    product: String,
    partition: PartitionSafety,
}

fn storage_details(guid: &str) -> StorageDetails {
    let mut details = StorageDetails {
        number: None,
        bus: BusKind::Unknown,
        product: String::new(),
        partition: PartitionSafety::Unknown,
    };
    if let Some(volume) = device(guid.trim_end_matches('\\')) {
        details.number = query(&volume, IOCTL_STORAGE_GET_DEVICE_NUMBER);
        details.partition = query(&volume, IOCTL_DISK_GET_PARTITION_INFO_EX)
            .map_or(PartitionSafety::Unknown, partition_safety);
        if let Some(description) = device_description(&volume).or_else(|| {
            let number = physical_disk_number(details.number.as_ref())?;
            device_description(&physical_disk(number)?)
        }) {
            details.bus = description.bus;
            details.product = description.product;
        }
    }
    details
}

fn storage_property(
    handle: &Handle,
    property: STORAGE_PROPERTY_ID,
    buffer: &mut [u8],
) -> Option<usize> {
    let query = STORAGE_PROPERTY_QUERY {
        PropertyId: property,
        QueryType: PropertyStandardQuery,
        ..Default::default()
    };
    let mut count = 0u32;
    let success = unsafe {
        DeviceIoControl(
            handle.0,
            IOCTL_STORAGE_QUERY_PROPERTY,
            (&query as *const STORAGE_PROPERTY_QUERY).cast(),
            mem::size_of_val(&query) as u32,
            buffer.as_mut_ptr().cast(),
            buffer.len() as u32,
            &mut count,
            null_mut(),
        )
    };
    (success != 0 && count as usize <= buffer.len()).then_some(count as usize)
}

struct DeviceDescription {
    bus: BusKind,
    product: String,
    removable: bool,
}

fn device_description(handle: &Handle) -> Option<DeviceDescription> {
    let mut buf = [0u8; 4096];
    let count = storage_property(handle, StorageDeviceProperty, &mut buf)?;
    let header_len = mem::offset_of!(STORAGE_DEVICE_DESCRIPTOR, RawDeviceProperties);
    if count < header_len {
        return None;
    }
    // Decode individual fields because Windows BOOLEAN can be any nonzero byte.
    let field = |offset: usize| buf[offset..][..4].try_into().unwrap();
    let bus_type = i32::from_le_bytes(field(mem::offset_of!(STORAGE_DEVICE_DESCRIPTOR, BusType)));
    #[allow(non_upper_case_globals)] // Win32 SDK constant names.
    let bus = match bus_type {
        BusTypeUnknown => BusKind::Unknown,
        BusTypeUsb => BusKind::Usb,
        BusTypeScsi => BusKind::Scsi,
        BusTypeAta => BusKind::Ata,
        BusTypeSata => BusKind::Sata,
        BusTypeNvme => BusKind::Nvme,
        BusTypeSd => BusKind::Sd,
        BusTypeMmc => BusKind::Mmc,
        value => BusKind::Other(value),
    };
    let product_offset = u32::from_le_bytes(field(mem::offset_of!(
        STORAGE_DEVICE_DESCRIPTOR,
        ProductIdOffset
    ))) as usize;
    let product = buf[..count]
        .get(product_offset..)
        .filter(|_| product_offset >= header_len)
        .and_then(|tail| tail.split(|&ch| ch == 0).next())
        .map_or_else(String::new, |data| {
            String::from_utf8_lossy(data).trim().into()
        });
    Some(DeviceDescription {
        bus,
        product,
        removable: buf[mem::offset_of!(STORAGE_DEVICE_DESCRIPTOR, RemovableMedia)] != 0,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PartitionSafety {
    Unknown,
    Data,
    Reserved,
}

fn partition_safety(partition: PARTITION_INFORMATION_EX) -> PartitionSafety {
    const BASIC_DATA: GUID = GUID::from_u128(0xebd0a0a2_b9e5_4433_87c0_68b6b72699c7);
    match partition.PartitionStyle {
        PARTITION_STYLE_GPT => {
            let gpt = unsafe { partition.Anonymous.Gpt };
            if guid_eq(&gpt.PartitionType, &BASIC_DATA)
                && gpt.Attributes & 0xc000_0000_0000_0001 == 0
            {
                PartitionSafety::Data
            } else {
                PartitionSafety::Reserved
            }
        }
        PARTITION_STYLE_MBR => {
            let mbr = unsafe { partition.Anonymous.Mbr };
            if !mbr.BootIndicator
                && matches!(
                    mbr.PartitionType,
                    0x01 | 0x04 | 0x06 | 0x07 | 0x0b | 0x0c | 0x0e
                )
            {
                PartitionSafety::Data
            } else {
                PartitionSafety::Reserved
            }
        }
        _ => PartitionSafety::Unknown,
    }
}

fn guid_eq(a: &GUID, b: &GUID) -> bool {
    (a.data1, a.data2, a.data3, a.data4) == (b.data1, b.data2, b.data3, b.data4)
}

pub fn available_drive_letters() -> Vec<char> {
    let mask = unsafe { GetLogicalDrives() };
    if mask == 0 {
        return Vec::new();
    }
    ('E'..='Z')
        .chain('C'..='D')
        .filter(|&letter| mask & (1 << (letter as u32 - 'A' as u32)) == 0)
        .collect()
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

pub(crate) fn containing_volume_root(path: &Path) -> Result<OsString> {
    let path = std::path::absolute(path)?;
    let mut buf = vec![0u16; 32768];
    ok(unsafe { GetVolumePathNameW(wide(path).as_ptr(), buf.as_mut_ptr(), buf.len() as u32) })?;
    Ok(from_wide(&buf))
}

/// Resolve an actual mount point. Ordinary directories on a volume do not qualify.
pub fn mount_point_volume_guid(path: &Path) -> Result<String> {
    let _quiet = QuietVolumes::new()?;
    let absolute = std::path::absolute(path)?;
    let mut buf = [0; 64];
    ok(unsafe {
        GetVolumeNameForVolumeMountPointW(
            wide(path_with_slash(&absolute)).as_ptr(),
            buf.as_mut_ptr(),
            buf.len() as u32,
        )
    })?;
    Ok(from_wide(&buf).to_string_lossy().into_owned())
}

pub(crate) fn containing_volume_guid(path: &Path) -> Result<String> {
    mount_point_volume_guid(Path::new(&containing_volume_root(path)?))
}

/// Inspect the volume that would contain a local metadata directory.
pub fn inspect_local_storage(path: &Path) -> Result<LocalStorageCheck> {
    let _quiet = QuietVolumes::new()?;
    let ancestor = existing_ancestor(path)?;
    let directory = if fs::metadata(&ancestor)?.is_dir() {
        &ancestor
    } else {
        ancestor
            .parent()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?
    };
    // Resolve junctions and symlinks before querying their backing volume.
    let directory = fs::canonicalize(directory)?;
    let root = containing_volume_root(&directory)?;
    let (total_bytes, free_bytes) = disk_space(&directory)?;
    let volume = mount_point_volume_guid(Path::new(&root))
        .ok()
        .and_then(|guid| device(guid.trim_end_matches('\\')));
    let disk = volume
        .as_ref()
        .and_then(device_disk_number)
        .and_then(physical_disk);
    let mut handles = [disk.as_ref(), volume.as_ref()].into_iter().flatten();
    let description = handles.clone().find_map(device_description);
    let has_seek_penalty = handles.find_map(seek_penalty);
    let bus_type = description
        .as_ref()
        .map_or(BusKind::Unknown, |desc| desc.bus);
    let is_removable = unsafe { GetDriveTypeW(wide(root).as_ptr()) } == DRIVE_REMOVABLE
        || description.is_some_and(|desc| desc.removable);
    Ok(LocalStorageCheck {
        is_ssd: has_seek_penalty.map(|penalty| !penalty),
        has_seek_penalty,
        bus_type,
        is_removable,
        free_bytes,
        total_bytes,
        warnings: local_storage_warnings(has_seek_penalty, bus_type, is_removable, free_bytes),
    })
}

fn seek_penalty(handle: &Handle) -> Option<bool> {
    let mut buf = [0u8; mem::size_of::<DEVICE_SEEK_PENALTY_DESCRIPTOR>()];
    let count = storage_property(handle, StorageDeviceSeekPenaltyProperty, &mut buf)?;
    let offset = mem::offset_of!(DEVICE_SEEK_PENALTY_DESCRIPTOR, IncursSeekPenalty);
    buf[..count].get(offset).map(|&penalty| penalty != 0)
}

fn local_storage_warnings(
    has_seek_penalty: Option<bool>,
    bus_type: BusKind,
    is_removable: bool,
    free_bytes: u64,
) -> Vec<String> {
    let mut warnings = Vec::new();
    if has_seek_penalty == Some(true) {
        warnings.push("The metadata directory is on a drive with a seek penalty (HDD).".into());
    }
    if bus_type == BusKind::Usb || is_removable {
        warnings.push("The metadata directory is on USB or removable storage.".into());
    }
    if free_bytes < 1024 * 1024 * 1024 {
        warnings.push("The metadata directory has less than 1 GiB of available space.".into());
    }
    warnings
}

#[cfg(test)]
#[path = "../tests/phase3b/storage_warnings.rs"]
mod storage_warnings_tests;

#[cfg(test)]
#[path = "../tests/phase3b/volume_safety.rs"]
mod volume_safety_tests;

pub fn ensure_storage_paths_outside(
    targets: &[VolumeInfo],
    storage_paths: &[PathBuf],
) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    for path in storage_paths {
        let ancestor = existing_ancestor(path)?;
        for host in [&ancestor, &fs::canonicalize(&ancestor)?] {
            let guid = containing_volume_guid(host)?;
            let disk_numbers = device(guid.trim_end_matches('\\'))
                .map_or_else(Vec::new, |handle| volume_disk_numbers(&handle));
            if targets.iter().any(|v| {
                guid.eq_ignore_ascii_case(&v.volume_guid)
                    || v.disk_number
                        .is_some_and(|number| disk_numbers.contains(&number))
            }) {
                return Err(WinError::InvalidInput(format!(
                    "The target disk contains an application storage path: {}",
                    path.display()
                )));
            }
        }
    }
    Ok(())
}

pub fn verify_ntfs_mount_root(path: &Path) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    let ancestor = existing_ancestor(path)?;
    let canonical = fs::canonicalize(&ancestor)?;
    let root = containing_volume_root(&canonical)?;
    let mut filesystem = [0u16; 64];
    ok(unsafe {
        GetVolumeInformationW(
            wide(root).as_ptr(),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            null_mut(),
            filesystem.as_mut_ptr(),
            filesystem.len() as u32,
        )
    })?;
    if !from_wide(&filesystem).eq_ignore_ascii_case("NTFS") {
        return Err(WinError::NotNtfs(path.to_owned()));
    }
    Ok(())
}

/// Total capacity and free bytes available to the current caller.
pub(crate) fn disk_space(root: &Path) -> Result<(u64, u64)> {
    let (mut total, mut available) = (0, 0);
    ok(unsafe {
        GetDiskFreeSpaceExW(wide(root).as_ptr(), &mut available, &mut total, null_mut())
    })?;
    Ok((total, available))
}
