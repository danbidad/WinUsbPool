//! Volume and physical disk identities for pool member directories.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemberDeviceIdentity {
    pub volume_id: Option<String>,
    pub physical_disk_id: Option<u32>,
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
    /// Member indices with either identifier missing.
    pub unidentifiable_members: Vec<usize>,
    pub independent_physical_devices: usize,
    pub protection_fault_domain_satisfied: bool,
}

/// Identity of the actual data directory, independent of its path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DataDirectoryIdentity {
    volume: u64,
    directory: u64,
}

pub(crate) fn data_directory_identity(path: &Path) -> std::io::Result<DataDirectoryIdentity> {
    #[cfg(windows)]
    {
        windows::directory_identity(path)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        let info = std::fs::metadata(path)?;
        if !info.is_dir() {
            return Err(std::io::ErrorKind::NotADirectory.into());
        }
        Ok(DataDirectoryIdentity {
            volume: info.dev(),
            directory: info.ino(),
        })
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(std::io::ErrorKind::Unsupported.into())
    }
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

        if let Ok(canonical_root) = crate::pool::prospective_canonical_path(root) {
            let identity = overrides.get(&canonical_root).or_else(|| {
                overrides.iter().find_map(|(path, identity)| {
                    let canonical_path = crate::pool::prospective_canonical_path(path).ok()?;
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

/// Inspect members in input order and check for at least two known physical disks.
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

fn evaluate_fault_domains(
    members: Vec<MemberDeviceReport>,
    required_independent_devices: usize,
) -> DeviceFaultDomainReport {
    let mut volumes = BTreeMap::new();
    let mut physical_disks = BTreeMap::new();
    let mut unidentifiable_members = Vec::new();
    for member in &members {
        let MemberDeviceIdentity {
            volume_id,
            physical_disk_id,
        } = &member.identity;
        if let Some(volume_id) = volume_id {
            volumes
                .entry(volume_id)
                .or_insert_with(Vec::new)
                .push(member.member_idx);
        }
        if let Some(physical_disk_id) = physical_disk_id {
            physical_disks
                .entry(*physical_disk_id)
                .or_insert_with(Vec::new)
                .push(member.member_idx);
        }
        if volume_id.is_none() || physical_disk_id.is_none() {
            unidentifiable_members.push(member.member_idx);
        }
    }

    let independent_physical_devices = physical_disks.len();
    DeviceFaultDomainReport {
        shared_volume_groups: shared_groups(volumes.into_values()),
        shared_physical_disk_groups: shared_groups(physical_disks.into_values()),
        unidentifiable_members,
        independent_physical_devices,
        protection_fault_domain_satisfied: independent_physical_devices
            >= required_independent_devices,
        members,
    }
}

fn shared_groups(groups: impl Iterator<Item = Vec<usize>>) -> Vec<Vec<usize>> {
    let mut groups: Vec<_> = groups.filter(|group| group.len() >= 2).collect();
    groups.sort_unstable();
    groups
}

#[cfg(windows)]
mod windows {
    use super::{DataDirectoryIdentity, MemberDeviceIdentity};
    use std::ffi::c_void;
    use std::fs;
    use std::io::{self, ErrorKind};
    use std::os::windows::fs::OpenOptionsExt;
    use std::mem::size_of;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::path::{Path, PathBuf, Prefix};
    use std::ptr::{null, null_mut};
    use windows_sys::Win32::Foundation::{HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, GetVolumeNameForVolumeMountPointW, GetVolumePathNameW,
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY, FILE_DEVICE_DISK,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
    };
    use windows_sys::Win32::System::Diagnostics::Debug::{
        GetThreadErrorMode, SetThreadErrorMode, SEM_FAILCRITICALERRORS,
    };
    use windows_sys::Win32::System::Ioctl::{
        IOCTL_STORAGE_GET_DEVICE_NUMBER, STORAGE_DEVICE_NUMBER,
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

    pub(super) fn directory_identity(path: &Path) -> io::Result<DataDirectoryIdentity> {
        let _quiet = QuietVolumes::new();
        let handle = fs::OpenOptions::new()
            .access_mode(0)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?;
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        if unsafe { GetFileInformationByHandle(handle.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0 {
            return Err(ErrorKind::NotADirectory.into());
        }
        Ok(DataDirectoryIdentity {
            volume: u64::from(info.dwVolumeSerialNumber),
            directory: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
        })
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
        }
    }

    fn path_prefix(path: &Path) -> Option<Prefix<'_>> {
        match path.components().next()? {
            std::path::Component::Prefix(prefix) => Some(prefix.kind()),
            _ => None,
        }
    }

    fn existing_canonical_ancestor(root: &Path) -> Option<PathBuf> {
        let root = crate::pool::absolute_directory_path(root).ok()?;
        if matches!(
            path_prefix(&root),
            Some(Prefix::UNC(..) | Prefix::VerbatimUNC(..))
        ) {
            return None;
        }
        for ancestor in root.ancestors() {
            match fs::symlink_metadata(ancestor) {
                Ok(_) => return crate::pool::canonicalize(ancestor).ok(),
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
        let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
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
        assert!(report.protection_fault_domain_satisfied);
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
        }
    }
}
