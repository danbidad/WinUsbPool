use std::{
    collections::{HashMap, HashSet},
    ffi::OsString,
    io, mem,
    path::{Path, PathBuf},
    ptr::{null, null_mut},
};

use usbpool_core::{v6::SUPERBLOCK_FILE, SuperblockV6};
use uuid::Uuid;
use windows_sys::{
    core::GUID,
    Win32::{
        Foundation::{ERROR_NO_MORE_FILES, GENERIC_READ, HANDLE, INVALID_HANDLE_VALUE},
        Storage::FileSystem::*,
        System::{
            Ioctl::*,
            WindowsProgramming::{
                DRIVE_CDROM, DRIVE_FIXED, DRIVE_NO_ROOT_DIR, DRIVE_RAMDISK, DRIVE_REMOTE,
                DRIVE_REMOVABLE,
            },
            IO::DeviceIoControl,
        },
    },
};

use crate::{
    usb_topology::UsbTopologyProbe,
    win::{from_wide, ok, path_with_slash, wide, Handle, QuietVolumes},
    Result, WinError,
};

use super::{
    protection::{can_format_disk_volumes, partition_safety, PartitionSafety, ProtectionInventory},
    topology::is_external_hub,
    BusKind, DriveKind, VolumeInfo, VolumePoolMembership,
};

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

pub fn list_volumes(include_empty_readers: bool) -> Result<Vec<VolumeInfo>> {
    let _quiet = QuietVolumes::new()?;
    let protection = ProtectionInventory::read();
    let mut volumes = enumerate_volumes(&protection)?;
    if !include_empty_readers {
        volumes.retain(|info| info.has_media);
    }
    Ok(volumes)
}

pub(super) fn list_volumes_for_topology() -> Result<Vec<VolumeInfo>> {
    let _quiet = QuietVolumes::new()?;
    enumerate_volumes(&ProtectionInventory::empty())
}

pub(super) fn enumerate_volumes(protection: &ProtectionInventory) -> Result<Vec<VolumeInfo>> {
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

pub(super) fn access_key(path: &str) -> String {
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

pub(super) fn inspect_volume(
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

pub(super) fn device(path: &str) -> Option<Handle> {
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

pub(super) fn physical_disk(number: u32) -> Option<Handle> {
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

pub(super) fn volume_disk_numbers(volume: &Handle) -> Vec<u32> {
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
pub(super) struct DiskDetails {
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

pub(super) fn count_disk_partitions(layout: &[u8]) -> Option<u32> {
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

pub(super) fn storage_property(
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

pub(super) struct DeviceDescription {
    pub(super) bus: BusKind,
    product: String,
    pub(super) removable: bool,
}

pub(super) fn device_description(handle: &Handle) -> Option<DeviceDescription> {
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

/// Total capacity and free bytes available to the current caller.
pub(crate) fn disk_space(root: &Path) -> Result<(u64, u64)> {
    let (mut total, mut available) = (0, 0);
    ok(unsafe {
        GetDiskFreeSpaceExW(wide(root).as_ptr(), &mut available, &mut total, null_mut())
    })?;
    Ok((total, available))
}
