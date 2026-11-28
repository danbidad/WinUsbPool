use std::{
    collections::HashMap,
    ffi::OsString,
    fs, io, mem,
    path::{Path, PathBuf},
    ptr::{null, null_mut},
};

use serde::{Deserialize, Serialize};
use usbpool_core::PoolManifest;
use uuid::Uuid;
use windows_sys::{
    core::GUID,
    Win32::{
        Foundation::{ERROR_NO_MORE_FILES, HANDLE, INVALID_HANDLE_VALUE},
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
    win::{
        existing_ancestor, from_wide, ok, path_with_slash, powershell, wide, Handle, QuietVolumes,
    },
    Result, WinError,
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
    pub drive_letter: Option<char>,
    pub mount_folders: Vec<PathBuf>,
    pub access_paths: Vec<String>,
    pub label: String,
    pub filesystem: String,
    pub drive_type: DriveKind,
    pub bus_type: BusKind,
    pub product_name: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub has_media: bool,
    pub is_system_protected: bool,
    pub protection_reason: Option<String>,
    pub pool_membership: Option<VolumePoolMembership>,
}

impl VolumeInfo {
    pub fn ensure_mutable(&self) -> Result<()> {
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

pub fn list_volumes(include_empty_readers: bool) -> Result<Vec<VolumeInfo>> {
    let _quiet = QuietVolumes::new()?;
    let protection = ProtectionInventory::read();
    let mut name = [0u16; 64];
    let handle = unsafe { FindFirstVolumeW(name.as_mut_ptr(), name.len() as u32) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error().into());
    }
    let search = VolumeSearch(handle);
    let mut volumes = Vec::new();
    loop {
        let info = inspect_volume(from_wide(&name).to_string_lossy().into_owned(), &protection);
        if include_empty_readers || (info.has_media && info.total_bytes != 0) {
            volumes.push(info);
        }
        if unsafe { FindNextVolumeW(search.0, name.as_mut_ptr(), name.len() as u32) } == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                break;
            }
            return Err(error.into());
        }
    }
    Ok(volumes)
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

pub(crate) fn volume_for_change(guid: &str) -> Result<VolumeInfo> {
    let _quiet = QuietVolumes::new()?;
    let guid = canonical_guid(guid)
        .ok_or_else(|| WinError::InvalidInput("expected a volume GUID".into()))?;
    let info = inspect_volume(guid, &ProtectionInventory::read());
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

struct ProtectionInventory {
    windows_volume: Option<String>,
    system_drive: Option<String>,
    volumes: HashMap<String, CimVolume>,
}

impl ProtectionInventory {
    fn read() -> Self {
        let mut dir = [0; 32768];
        let len = unsafe { GetWindowsDirectoryW(dir.as_mut_ptr(), dir.len() as u32) };
        let windows_volume = (len != 0 && (len as usize) < dir.len())
            .then(|| PathBuf::from(from_wide(&dir)))
            .and_then(|path| containing_volume_guid(&path).ok());
        let script = r"
            $volumes = @(Get-CimInstance Win32_Volume | Select-Object DeviceID,BootVolume,SystemVolume,PageFilePresent)
            ConvertTo-Json -InputObject $volumes -Compress
        ";
        let volumes = powershell(script, &[])
            .ok()
            .and_then(|json| serde_json::from_str::<Vec<CimVolume>>(&json).ok())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|volume| Some((canonical_guid(&volume.device_id)?, volume)))
            .collect();
        Self {
            windows_volume,
            system_drive: std::env::var("SystemDrive").ok(),
            volumes,
        }
    }

    fn reason(&self, info: &VolumeInfo, partition: PartitionSafety) -> Option<&'static str> {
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
        let identity = self.volumes.get(&info.volume_guid);
        if let Some(identity) = identity {
            if identity.boot_volume == Some(true)
                || identity.system_volume == Some(true)
                || identity.page_file_present == Some(true)
            {
                return Some("boot, system or pagefile volume");
            }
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
            || !identity.is_some_and(|entry| {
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

fn inspect_volume(guid: String, protection: &ProtectionInventory) -> VolumeInfo {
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
    let has_media = volume_information != 0 || total_bytes != 0;
    let drive_type = match unsafe { GetDriveTypeW(path.as_ptr()) } {
        DRIVE_FIXED => DriveKind::Fixed,
        DRIVE_REMOVABLE => DriveKind::Removable,
        DRIVE_NO_ROOT_DIR => DriveKind::NoRoot,
        DRIVE_REMOTE => DriveKind::Remote,
        DRIVE_CDROM => DriveKind::CdRom,
        DRIVE_RAMDISK => DriveKind::RamDisk,
        _ => DriveKind::Unknown,
    };
    let storage = storage_details(&guid);
    let pool_membership = if has_media {
        membership(Path::new(&guid))
    } else {
        None
    };
    let mut info = VolumeInfo {
        volume_guid: guid,
        disk_number: storage
            .number
            .as_ref()
            .map(|number| number.DeviceNumber)
            .filter(|&n| n != u32::MAX),
        partition_number: storage
            .number
            .as_ref()
            .map(|number| number.PartitionNumber)
            .filter(|&n| n != u32::MAX),
        drive_letter: letter,
        mount_folders,
        access_paths: paths,
        label: from_wide(&label).to_string_lossy().into_owned(),
        filesystem: from_wide(&filesystem).to_string_lossy().into_owned(),
        drive_type,
        bus_type: storage.bus,
        product_name: storage.product,
        total_bytes,
        free_bytes,
        has_media,
        is_system_protected: false,
        protection_reason: None,
        pool_membership,
    };
    info.protection_reason = protection
        .reason(&info, storage.partition)
        .map(str::to_owned);
    info.is_system_protected = info.protection_reason.is_some();
    info
}

fn membership(root: &Path) -> Option<VolumePoolMembership> {
    let manifest: PoolManifest = [
        root.join(".usbpool").join("pool.json"),
        root.join("pool.json"),
    ]
    .iter()
    .find_map(|path| serde_json::from_reader(fs::File::open(path).ok()?).ok())?;
    Some(VolumePoolMembership {
        pool_id: manifest.pool_id,
        pool_name: manifest.pool_name,
        member_id: manifest.member_id,
        meta_dir: manifest.meta_dir,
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
    let handle = unsafe {
        CreateFileW(
            wide(path).as_ptr(),
            0,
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
        if let Some((bus, product)) = device_description(&volume).or_else(|| {
            let number = details.number.as_ref()?;
            if number.DeviceType != FILE_DEVICE_DISK {
                return None;
            }
            device(&format!(r"\\.\PhysicalDrive{}", number.DeviceNumber))
                .and_then(|handle| device_description(&handle))
        }) {
            details.bus = bus;
            details.product = product;
        }
    }
    details
}

fn device_description(handle: &Handle) -> Option<(BusKind, String)> {
    let query = STORAGE_PROPERTY_QUERY {
        PropertyId: StorageDeviceProperty,
        QueryType: PropertyStandardQuery,
        ..Default::default()
    };
    let mut buf = [0u8; 4096];
    let mut count = 0u32;
    let success = unsafe {
        DeviceIoControl(
            handle.0,
            IOCTL_STORAGE_QUERY_PROPERTY,
            (&query as *const STORAGE_PROPERTY_QUERY).cast(),
            mem::size_of_val(&query) as u32,
            buf.as_mut_ptr().cast(),
            buf.len() as u32,
            &mut count,
            null_mut(),
        )
    };
    if success == 0 || (count as usize) < mem::size_of::<STORAGE_DEVICE_DESCRIPTOR>() {
        return None;
    }
    let descriptor = unsafe {
        buf.as_ptr()
            .cast::<STORAGE_DEVICE_DESCRIPTOR>()
            .read_unaligned()
    };
    #[allow(non_upper_case_globals)] // Win32 SDK constant names.
    let bus = match descriptor.BusType {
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
    let product = buf[..(count as usize).min(buf.len())]
        .get(descriptor.ProductIdOffset as usize..)
        .filter(|_| descriptor.ProductIdOffset != 0)
        .and_then(|tail| tail.split(|&ch| ch == 0).next())
        .map_or_else(String::new, |data| {
            String::from_utf8_lossy(data).trim().into()
        });
    Some((bus, product))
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
        .chain('A'..='D')
        .filter(|&letter| mask & (1 << (letter as u32 - 'A' as u32)) == 0)
        .collect()
}

pub(crate) fn app_root() -> PathBuf {
    std::env::var_os("LOCALAPPDATA")
        .filter(|value| !value.is_empty())
        .map_or_else(std::env::temp_dir, PathBuf::from)
        .join("usbpool")
}

pub fn default_mount_root() -> PathBuf {
    app_root().join("mounts")
}
pub fn default_backup_root() -> PathBuf {
    app_root().join("backups")
}

fn containing_volume_root(path: &Path) -> Result<OsString> {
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

pub fn verify_ntfs_mount_root(path: &Path) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    let ancestor = existing_ancestor(path)?;
    let root = containing_volume_root(&ancestor)?;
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
