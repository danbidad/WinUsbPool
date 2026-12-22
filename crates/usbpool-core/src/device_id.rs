//! Volume and physical disk identities for pool member directories.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemberDeviceIdentity {
    pub volume_id: Option<String>,
    pub physical_disk_id: Option<u32>,
    pub transport: StorageTransport,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum StorageTransport {
    #[default]
    Unknown,
    NonUsb,
    Usb {
        device_id: String,
        hub_id: String,
    },
}

impl MemberDeviceIdentity {
    pub fn is_verified(&self) -> bool {
        self.volume_id.as_ref().is_some_and(|id| !id.is_empty())
            && self.physical_disk_id.is_some_and(|id| id != u32::MAX)
            && match &self.transport {
                StorageTransport::Unknown => false,
                StorageTransport::NonUsb => true,
                StorageTransport::Usb { device_id, .. } => !device_id.is_empty(),
            }
    }

    pub fn shares_fault_domain(&self, other: &Self) -> bool {
        same_id(self.volume_id.as_deref(), other.volume_id.as_deref())
            || self.physical_disk_id.is_some() && self.physical_disk_id == other.physical_disk_id
            || same_id(self.usb_device_id(), other.usb_device_id())
    }

    pub fn is_independent_of(&self, other: &Self) -> bool {
        self.is_verified() && other.is_verified() && !self.shares_fault_domain(other)
    }

    pub fn shares_usb_hub(&self, other: &Self) -> bool {
        match (&self.transport, &other.transport) {
            (
                StorageTransport::Usb { hub_id: first, .. },
                StorageTransport::Usb { hub_id: second, .. },
            ) => same_id(Some(first), Some(second)),
            _ => false,
        }
    }

    fn usb_device_id(&self) -> Option<&str> {
        match &self.transport {
            StorageTransport::Usb { device_id, .. } => Some(device_id),
            _ => None,
        }
    }
}

fn same_id(first: Option<&str>, second: Option<&str>) -> bool {
    first
        .zip(second)
        .is_some_and(|(first, second)| !first.is_empty() && first.eq_ignore_ascii_case(second))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberDeviceReport {
    pub member_idx: usize,
    pub root: PathBuf,
    pub identity: MemberDeviceIdentity,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeviceFaultDomainReport {
    pub members: Vec<MemberDeviceReport>,
    pub shared_volume_groups: Vec<Vec<usize>>,
    pub shared_physical_disk_groups: Vec<Vec<usize>>,
    pub shared_usb_device_groups: Vec<Vec<usize>>,
    /// Member indices whose physical identity could not be verified.
    pub unidentifiable_members: Vec<usize>,
    pub independent_physical_devices: usize,
    pub protection_fault_domain_satisfied: bool,
}

/// Probe the member's backing storage. Unknown identifiers are returned as `None`.
pub fn probe_member_identity(root: &Path) -> MemberDeviceIdentity {
    #[cfg(windows)]
    {
        windows::probe(root)
    }
    #[cfg(not(windows))]
    {
        let _ = root;
        MemberDeviceIdentity::default()
    }
}

/// Prefer an exact override, then an override for the canonical member path.
pub fn resolve_member_identity(
    root: &Path,
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
) -> MemberDeviceIdentity {
    if let Some(identity) = overrides.get(root) {
        return identity.clone();
    }
    if !overrides.is_empty() {
        #[cfg(windows)]
        let _quiet = windows::QuietVolumes::new();

        if let Ok(canonical_root) = crate::common::durable_fs::prospective_canonical_path(root) {
            let identity = overrides.get(&canonical_root).or_else(|| {
                overrides.iter().find_map(|(path, identity)| {
                    let canonical_path =
                        crate::common::durable_fs::prospective_canonical_path(path).ok()?;
                    (canonical_path == canonical_root).then_some(identity)
                })
            });
            if let Some(identity) = identity {
                return identity.clone();
            }
        }
    }
    probe_member_identity(root)
}

/// Inspect members in input order and check for at least two independent devices.
pub fn inspect_member_devices(roots: &[PathBuf]) -> DeviceFaultDomainReport {
    inspect_member_devices_with_overrides(roots, &BTreeMap::new(), 2)
}

/// Inspect members with optional injected identities and a caller-supplied disk requirement.
pub fn inspect_member_devices_with_overrides(
    roots: &[PathBuf],
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    required_independent_devices: usize,
) -> DeviceFaultDomainReport {
    let members = roots
        .iter()
        .enumerate()
        .map(|(member_idx, root)| MemberDeviceReport {
            member_idx,
            root: root.clone(),
            identity: resolve_member_identity(root, overrides),
        })
        .collect();
    evaluate_fault_domains(members, required_independent_devices)
}

pub(crate) fn evaluate_fault_domains(
    members: Vec<MemberDeviceReport>,
    required_independent_devices: usize,
) -> DeviceFaultDomainReport {
    let mut volumes = BTreeMap::new();
    let mut physical_disks = BTreeMap::new();
    let mut usb_devices = BTreeMap::new();
    let mut unidentifiable_members = Vec::new();
    for member in &members {
        if let Some(volume_id) = member
            .identity
            .volume_id
            .as_ref()
            .filter(|id| !id.is_empty())
        {
            volumes
                .entry(volume_id.to_ascii_lowercase())
                .or_insert_with(Vec::new)
                .push(member.member_idx);
        }
        if let Some(physical_disk_id) = member.identity.physical_disk_id {
            physical_disks
                .entry(physical_disk_id)
                .or_insert_with(Vec::new)
                .push(member.member_idx);
        }
        if let Some(id) = member.identity.usb_device_id().filter(|id| !id.is_empty()) {
            usb_devices
                .entry(id.to_ascii_lowercase())
                .or_insert_with(Vec::new)
                .push(member.member_idx);
        }
        if !member.identity.is_verified() {
            unidentifiable_members.push(member.member_idx);
        }
    }

    // A partially identified member can link two otherwise distinct identifiers.
    let mut domains: Vec<_> = (0..members.len()).collect();
    for (index, member) in members.iter().enumerate() {
        for (other, peer) in members[..index].iter().enumerate() {
            if member.identity.shares_fault_domain(&peer.identity) {
                let (from, to) = (domains[index], domains[other]);
                for domain in &mut domains {
                    if *domain == from {
                        *domain = to;
                    }
                }
            }
        }
    }
    let independent_physical_devices = members
        .iter()
        .zip(domains)
        .filter_map(|(member, domain)| member.identity.is_verified().then_some(domain))
        .collect::<BTreeSet<_>>()
        .len();
    let protection_fault_domain_satisfied = unidentifiable_members.is_empty()
        && independent_physical_devices == members.len()
        && independent_physical_devices >= required_independent_devices;
    DeviceFaultDomainReport {
        shared_volume_groups: shared_groups(volumes.into_values()),
        shared_physical_disk_groups: shared_groups(physical_disks.into_values()),
        shared_usb_device_groups: shared_groups(usb_devices.into_values()),
        unidentifiable_members,
        independent_physical_devices,
        protection_fault_domain_satisfied,
        members,
    }
}

fn shared_groups(groups: impl Iterator<Item = Vec<usize>>) -> Vec<Vec<usize>> {
    let mut groups: Vec<_> = groups.filter(|group| group.len() >= 2).collect();
    groups.sort_unstable();
    groups
}

#[cfg(windows)]
#[doc(hidden)]
pub mod windows {
    use super::{MemberDeviceIdentity, StorageTransport};
    use std::collections::BTreeSet;
    use std::ffi::c_void;
    use std::fs;
    use std::io::ErrorKind;
    use std::mem::size_of;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::path::{Path, PathBuf, Prefix};
    use std::ptr::{null, null_mut};
    use windows_sys::core::GUID;
    use windows_sys::Win32::Devices::DeviceAndDriverInstallation::{
        CM_Get_Device_IDW, CM_Get_Device_Interface_ListW, CM_Get_Device_Interface_List_SizeW,
        CM_Get_Device_Interface_PropertyW, CM_Get_Parent, CM_Locate_DevNodeW, CR_BUFFER_SMALL,
        CR_SUCCESS, MAX_DEVICE_ID_LEN,
    };
    use windows_sys::Win32::Devices::Properties::{DEVPKEY_Device_InstanceId, DEVPROP_TYPE_STRING};
    use windows_sys::Win32::Foundation::{HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{
        GetVolumeNameForVolumeMountPointW, GetVolumePathNameW, FILE_DEVICE_DISK, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
    };
    use windows_sys::Win32::System::Diagnostics::Debug::{
        GetThreadErrorMode, SetThreadErrorMode, SEM_FAILCRITICALERRORS,
    };
    use windows_sys::Win32::System::Ioctl::{
        GUID_DEVINTERFACE_DISK, IOCTL_STORAGE_GET_DEVICE_NUMBER, STORAGE_DEVICE_NUMBER,
    };
    use windows_sys::Win32::System::IO::DeviceIoControl;

    // The windows-sys declaration requires the Win32_Security feature. This call passes
    // a null security attributes pointer.
    #[link(name = "kernel32")]
    extern "system" {
        fn CreateFileW(
            file_name: *const u16,
            desired_access: u32,
            share_mode: u32,
            security_attributes: *const c_void,
            creation_disposition: u32,
            flags_and_attributes: u32,
            template_file: HANDLE,
        ) -> HANDLE;
    }

    pub(super) struct QuietVolumes(Option<u32>);

    impl QuietVolumes {
        pub(super) fn new() -> Self {
            let mut previous = 0;
            // Preserve the existing flags while suppressing dialogs for removable media errors.
            let changed = unsafe {
                SetThreadErrorMode(GetThreadErrorMode() | SEM_FAILCRITICALERRORS, &mut previous)
            };
            Self((changed != 0).then_some(previous))
        }
    }

    impl Drop for QuietVolumes {
        fn drop(&mut self) {
            if let Some(previous) = self.0 {
                // The probe runs synchronously on the thread that changed the mode.
                unsafe { SetThreadErrorMode(previous, null_mut()) };
            }
        }
    }

    pub(super) fn probe(root: &Path) -> MemberDeviceIdentity {
        let _quiet = QuietVolumes::new();
        let Some(volume_id) = existing_canonical_ancestor(root).and_then(|path| volume_id(&path))
        else {
            return MemberDeviceIdentity::default();
        };
        let physical_disk_id = physical_disk_id(&volume_id);
        MemberDeviceIdentity {
            volume_id: Some(volume_id),
            physical_disk_id,
            transport: physical_disk_id
                .and_then(storage_transport)
                .unwrap_or_default(),
        }
    }

    pub const GUID_DEVINTERFACE_USB_HUB: GUID =
        GUID::from_u128(0xf18a0e88_c30c_11d0_8815_00a0c906bed8);

    pub fn present_interfaces(class: &GUID) -> Vec<Vec<u16>> {
        // Arrival can enlarge the list between the size and data calls.
        for _ in 0..2 {
            let mut length = 0;
            if unsafe { CM_Get_Device_Interface_List_SizeW(&mut length, class, null(), 0) }
                != CR_SUCCESS
                || length == 0
            {
                break;
            }
            let mut buffer = vec![0; length as usize];
            match unsafe {
                CM_Get_Device_Interface_ListW(class, null(), buffer.as_mut_ptr(), length, 0)
            } {
                CR_SUCCESS => {
                    return buffer
                        .split(|&unit| unit == 0)
                        .take_while(|path| !path.is_empty())
                        .map(|path| path.iter().copied().chain([0]).collect())
                        .collect();
                }
                CR_BUFFER_SMALL => {}
                _ => break,
            }
        }
        Vec::new()
    }

    pub fn interface_instance(path: &[u16]) -> Option<(u32, String)> {
        if path.last() != Some(&0) {
            return None;
        }
        let mut id = [0u16; MAX_DEVICE_ID_LEN as usize];
        let mut length = size_of::<[u16; MAX_DEVICE_ID_LEN as usize]>() as u32;
        let mut kind = 0;
        let status = unsafe {
            CM_Get_Device_Interface_PropertyW(
                path.as_ptr(),
                &DEVPKEY_Device_InstanceId,
                &mut kind,
                id.as_mut_ptr().cast(),
                &mut length,
                0,
            )
        };
        if status != CR_SUCCESS || kind != DEVPROP_TYPE_STRING {
            return None;
        }
        let name = device_id_string(&id)?;
        let mut node = 0;
        (unsafe { CM_Locate_DevNodeW(&mut node, id.as_ptr(), 0) } == CR_SUCCESS)
            .then_some((node, name))
    }

    fn device_id_string(id: &[u16]) -> Option<String> {
        let end = id.iter().position(|&unit| unit == 0)?;
        (end > 0).then_some(())?;
        String::from_utf16(&id[..end]).ok()
    }

    fn device_instance_id(node: u32) -> Option<String> {
        let mut id = [0u16; MAX_DEVICE_ID_LEN as usize];
        (unsafe { CM_Get_Device_IDW(node, id.as_mut_ptr(), MAX_DEVICE_ID_LEN, 0) } == CR_SUCCESS)
            .then_some(())?;
        device_id_string(&id)
    }

    /// Find the physical USB node below the nearest hub. A successful walk to the
    /// root with no USB nodes identifies non-USB storage.
    pub fn usb_ancestry(
        mut child: u32,
        is_hub: impl Fn(u32) -> bool,
    ) -> Option<Option<(u32, u32)>> {
        let mut root = 0;
        (unsafe { CM_Locate_DevNodeW(&mut root, null(), 0) } == CR_SUCCESS).then_some(())?;
        let mut seen = BTreeSet::new();
        let mut saw_usb = false;
        while child != root && seen.insert(child) {
            let mut parent = 0;
            if unsafe { CM_Get_Parent(&mut parent, child, 0) } != CR_SUCCESS {
                return None;
            }
            if is_hub(parent) {
                return Some(Some((child, parent)));
            }
            let id = device_instance_id(child)?.to_ascii_uppercase();
            saw_usb |= id.starts_with(r"USB\") || id.starts_with(r"USBSTOR\");
            child = parent;
        }
        (child == root && !saw_usb).then_some(None)
    }

    fn storage_transport(disk: u32) -> Option<StorageTransport> {
        let node = present_interfaces(&GUID_DEVINTERFACE_DISK)
            .into_iter()
            .find_map(|path| {
                let handle = open_device(&path)?;
                (disk_number(&handle)? == disk).then_some(())?;
                interface_instance(&path).map(|(node, _)| node)
            })?;
        let hubs: BTreeSet<_> = present_interfaces(&GUID_DEVINTERFACE_USB_HUB)
            .iter()
            .filter_map(|path| interface_instance(path).map(|(node, _)| node))
            .collect();
        match usb_ancestry(node, |parent| hubs.contains(&parent))? {
            Some((device, hub)) => Some(StorageTransport::Usb {
                device_id: device_instance_id(device)?,
                hub_id: device_instance_id(hub)?,
            }),
            None => Some(StorageTransport::NonUsb),
        }
    }

    fn path_prefix(path: &Path) -> Option<Prefix<'_>> {
        match path.components().next()? {
            std::path::Component::Prefix(prefix) => Some(prefix.kind()),
            _ => None,
        }
    }

    fn existing_canonical_ancestor(root: &Path) -> Option<PathBuf> {
        let root = crate::common::durable_fs::absolute_directory_path(root).ok()?;
        if matches!(
            path_prefix(&root),
            Some(Prefix::UNC(..) | Prefix::VerbatimUNC(..))
        ) {
            return None;
        }
        for ancestor in root.ancestors() {
            match fs::symlink_metadata(ancestor) {
                Ok(_) => return crate::common::durable_fs::canonicalize(ancestor).ok(),
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(_) => return None,
            }
        }
        None
    }

    fn volume_id(path: &Path) -> Option<String> {
        // A canonical local path starts with a drive letter or a volume GUID.
        match path_prefix(path)? {
            Prefix::Disk(_) | Prefix::VerbatimDisk(_) => {}
            Prefix::Verbatim(name) if name.as_encoded_bytes().starts_with(b"Volume{") => {}
            _ => return None,
        }
        let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
        let mut mount_point = vec![0; 32768];
        let mut volume_name = [0; 64];
        // The path is NUL terminated and the lengths describe the writable buffers.
        unsafe {
            if GetVolumePathNameW(
                path.as_ptr(),
                mount_point.as_mut_ptr(),
                mount_point.len() as u32,
            ) == 0
                || GetVolumeNameForVolumeMountPointW(
                    mount_point.as_ptr(),
                    volume_name.as_mut_ptr(),
                    volume_name.len() as u32,
                ) == 0
            {
                return None;
            }
        }
        let end = volume_name.iter().position(|&ch| ch == 0)?;
        Some(
            String::from_utf16(&volume_name[..end])
                .ok()?
                .to_ascii_lowercase(),
        )
    }

    fn physical_disk_id(volume_id: &str) -> Option<u32> {
        let device_path: Vec<_> = volume_id
            .strip_suffix('\\')?
            .encode_utf16()
            .chain([0])
            .collect();
        disk_number(&open_device(&device_path)?)
    }

    fn open_device(device_path: &[u16]) -> Option<OwnedHandle> {
        // A zero-access handle suffices for this IOCTL. The path is NUL terminated.
        let handle = unsafe {
            CreateFileW(
                device_path.as_ptr(),
                0,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                0,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return None;
        }
        // Transfer the newly opened handle to Rust so all return paths close it.
        Some(unsafe { OwnedHandle::from_raw_handle(handle) })
    }

    fn disk_number(handle: &OwnedHandle) -> Option<u32> {
        let mut number = STORAGE_DEVICE_NUMBER::default();
        let mut returned = 0;
        let size = size_of::<STORAGE_DEVICE_NUMBER>() as u32;
        // The handle and output buffer remain valid for this synchronous call.
        let result = unsafe {
            DeviceIoControl(
                handle.as_raw_handle(),
                IOCTL_STORAGE_GET_DEVICE_NUMBER,
                null(),
                0,
                (&mut number as *mut STORAGE_DEVICE_NUMBER).cast(),
                size,
                &mut returned,
                null_mut(),
            )
        };
        (result != 0
            && returned >= size
            && number.DeviceType == FILE_DEVICE_DISK
            && number.DeviceNumber != u32::MAX)
            .then_some(number.DeviceNumber)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[cfg(windows)]
    #[test]
    fn local_folders_share_a_volume() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("first"), temp.path().join("second")];
        for root in &roots {
            fs::create_dir(root).unwrap();
        }

        let report = inspect_member_devices(&roots);
        let first = &report.members[0].identity;
        let volume_id = first.volume_id.as_deref().expect("local volume GUID");
        assert!(volume_id.starts_with(r"\\?\volume{") && volume_id.ends_with("}\\"));
        assert_eq!(&report.members[1].identity, first);
        assert_eq!(report.shared_volume_groups, [vec![0, 1]]);
        assert!(!report.protection_fault_domain_satisfied);

        if first.physical_disk_id.is_some() {
            assert_eq!(report.shared_physical_disk_groups, [vec![0, 1]]);
        }
        if first.is_verified() {
            assert_eq!(report.independent_physical_devices, 1);
        } else {
            assert_eq!(report.unidentifiable_members, [0, 1]);
        }
        println!(
            "Windows local folders: {first:?}, shared volumes: {:?}, shared disks: {:?}, independent disks: {}",
            report.shared_volume_groups,
            report.shared_physical_disk_groups,
            report.independent_physical_devices,
        );
    }

    #[cfg(windows)]
    #[test]
    fn missing_folders_use_the_existing_ancestor() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("future").join("member");
        assert!(!root.exists());
        let existing = probe_member_identity(temp.path());
        assert!(existing.volume_id.is_some());
        assert_eq!(probe_member_identity(&root), existing);
    }

    #[test]
    fn injected_identities_distinguish_volumes_and_physical_disks() {
        let identities = [
            identity(Some("volume-a"), Some(4)),
            identity(Some("volume-a"), Some(4)),
            identity(Some("volume-b"), Some(4)),
            identity(Some("volume-c"), Some(8)),
            identity(None, None),
            identity(Some("volume-d"), None),
            identity(None, Some(8)),
        ];
        let roots: Vec<_> = (0..identities.len())
            .map(|index| PathBuf::from(format!("member-{index}")))
            .collect();
        let overrides = roots
            .iter()
            .cloned()
            .zip(identities.iter().cloned())
            .collect();

        let report = inspect_member_devices_with_overrides(&roots, &overrides, 2);
        assert_eq!(report.shared_volume_groups, [vec![0, 1]]);
        assert_eq!(
            report.shared_physical_disk_groups,
            [vec![0, 1, 2], vec![3, 6]]
        );
        assert_eq!(report.unidentifiable_members, [4, 5, 6]);
        assert_eq!(report.independent_physical_devices, 2);
        assert!(!report.protection_fault_domain_satisfied);
        for (member_idx, member) in report.members.iter().enumerate() {
            assert_eq!(member.member_idx, member_idx);
            assert_eq!(member.root, roots[member_idx]);
            assert_eq!(member.identity, identities[member_idx]);
        }

        let single_disk = inspect_member_devices_with_overrides(&roots[..3], &overrides, 2);
        assert_eq!(single_disk.independent_physical_devices, 1);
        assert!(!single_disk.protection_fault_domain_satisfied);
        let three_required = inspect_member_devices_with_overrides(&roots, &overrides, 3);
        assert!(!three_required.protection_fault_domain_satisfied);
    }

    #[test]
    fn overrides_match_original_and_canonical_paths() {
        let temp = tempfile::tempdir().unwrap();
        let subdir = temp.path().join("subdir");
        fs::create_dir(&subdir).unwrap();
        let original = subdir.join("..").join("future");
        let canonical = fs::canonicalize(temp.path()).unwrap().join("future");
        assert_ne!(original, canonical);

        let injected = identity(Some("injected"), Some(12));
        let overrides = BTreeMap::from([(canonical.clone(), injected.clone())]);
        assert_eq!(resolve_member_identity(&original, &overrides), injected);

        let mut overrides = BTreeMap::from([(original.clone(), injected.clone())]);
        assert_eq!(resolve_member_identity(&canonical, &overrides), injected);

        let unknown = MemberDeviceIdentity::default();
        overrides.insert(canonical.clone(), unknown.clone());
        assert_eq!(resolve_member_identity(&canonical, &overrides), unknown);
        assert_eq!(resolve_member_identity(&original, &overrides), injected);
    }

    fn identity(volume_id: Option<&str>, physical_disk_id: Option<u32>) -> MemberDeviceIdentity {
        MemberDeviceIdentity {
            volume_id: volume_id.map(str::to_owned),
            physical_disk_id,
            transport: StorageTransport::NonUsb,
        }
    }
}
