use std::{
    collections::{HashMap, HashSet},
    fs, io, mem,
    path::{Path, PathBuf},
    ptr::null_mut,
    time::Duration,
};

use serde::Deserialize;
use windows_sys::{
    core::GUID,
    Win32::{
        Storage::FileSystem::{GetDriveTypeW, GetVolumeInformationW},
        System::{
            Ioctl::{
                StorageDeviceSeekPenaltyProperty, DEVICE_SEEK_PENALTY_DESCRIPTOR,
                PARTITION_INFORMATION_EX, PARTITION_STYLE_GPT, PARTITION_STYLE_MBR,
            },
            SystemInformation::GetWindowsDirectoryW,
            WindowsProgramming::DRIVE_REMOVABLE,
        },
    },
};

use crate::{
    usb_topology::UsbTopologyProbe,
    win::{existing_ancestor, from_wide, ok, powershell_with_timeout, wide, Handle, QuietVolumes},
    Result, WinError,
};

use super::{
    enumerate::{
        access_key, canonical_guid, containing_volume_guid, containing_volume_root, device,
        device_description, device_disk_number, disk_space, enumerate_volumes, inspect_volume,
        mount_point_volume_guid, physical_disk, storage_property, volume_disk_numbers,
    },
    BusKind, DriveKind, LocalStorageCheck, VolumeInfo,
};

pub(super) fn has_multiple_partitions(volumes: &[&VolumeInfo]) -> bool {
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

pub(super) fn can_format_disk_volumes(volumes: &[&VolumeInfo]) -> bool {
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

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct CimVolume {
    #[serde(rename = "DeviceID")]
    pub(super) device_id: String,
    pub(super) boot_volume: Option<bool>,
    pub(super) system_volume: Option<bool>,
    pub(super) page_file_present: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct CimDisk {
    pub(super) number: u32,
    #[serde(default)]
    pub(super) friendly_name: String,
    #[serde(default)]
    pub(super) bus_type: String,
    #[serde(default)]
    pub(super) size: u64,
    #[serde(default)]
    pub(super) partition_style: String,
    #[serde(default)]
    pub(super) number_of_partitions: u32,
    #[serde(default)]
    pub(super) operational_status: String,
    #[serde(default)]
    pub(super) is_system: bool,
    #[serde(default)]
    pub(super) is_boot: bool,
    #[serde(default)]
    pub(super) is_read_only: bool,
    #[serde(default)]
    pub(super) is_offline: bool,
    #[serde(default)]
    pub(super) path: String,
}

impl CimDisk {
    pub(super) fn supported_bus(&self) -> Option<BusKind> {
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
    pub(super) disks: Vec<CimDisk>,
}

pub(crate) struct ProtectionInventory {
    pub(super) windows_volume: Option<String>,
    pub(super) system_drive: Option<String>,
    pub(super) volumes: HashMap<String, CimVolume>,
    pub(super) protected_disk_numbers: HashSet<u32>,
    pub(super) disks: Vec<CimDisk>,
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

    pub(super) fn system_volume_reason(&self, info: &VolumeInfo) -> Option<&'static str> {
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

    pub(super) fn disk_merge_block_reason(
        &self,
        number: u32,
        group: &[&VolumeInfo],
    ) -> Option<&'static str> {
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

    pub(super) fn reason(
        &self,
        info: &VolumeInfo,
        partition: PartitionSafety,
    ) -> Option<&'static str> {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartitionSafety {
    Unknown,
    Data,
    Reserved,
}

pub(super) fn partition_safety(partition: PARTITION_INFORMATION_EX) -> PartitionSafety {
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

pub(super) fn guid_eq(a: &GUID, b: &GUID) -> bool {
    (a.data1, a.data2, a.data3, a.data4) == (b.data1, b.data2, b.data3, b.data4)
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

pub(super) fn local_storage_warnings(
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
