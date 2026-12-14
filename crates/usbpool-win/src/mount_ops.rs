use std::{
    ffi::OsStr,
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use windows_sys::Win32::Storage::FileSystem::{
    DeleteVolumeMountPointW, SetVolumeMountPointW, FILE_ATTRIBUTE_REPARSE_POINT,
};

use crate::{
    admin::{is_elevated, ReviewedDisk, ReviewedDiskVolume},
    backup::{
        inspect_data_for_fingerprint, inspect_quick_reviewed_disk_volume,
        UserDataCounts,
    },
    volumes::{
        available_drive_letters, canonical_guid, containing_volume_guid, drive_letter,
        ensure_disk_mergeable_with_inventory, ensure_storage_paths_outside, mount_point_volume_guid,
        verify_disk_volume_guids, verify_ntfs_mount_root, volume_for_change_with_inventory,
        volume_guid_exists, ProtectionInventory, VolumeInfo,
    },
    win::{
        attributes, clear_ntfs_compression, existing_ancestor, ok, path_with_slash,
        powershell_streaming_with_timeout, powershell_with_timeout, set_not_indexed, wide,
        QuietVolumes,
    },
    Result, WinError,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MountSwitchResult {
    pub volume_guid: String,
    pub previous_drive_letter: Option<char>,
    pub mount_folder: PathBuf,
}

pub fn mount_volume_to_folder(volume_guid: &str, folder: &Path) -> Result<MountSwitchResult> {
    let _quiet = QuietVolumes::new()?;
    mount_volume_to_folder_with_inventory(volume_guid, folder, &ProtectionInventory::read())
}

pub(crate) fn mount_volume_to_folder_with_inventory(
    volume_guid: &str,
    folder: &Path,
    protection: &ProtectionInventory,
) -> Result<MountSwitchResult> {
    let _quiet = QuietVolumes::new()?;
    let _ = crate::autoplay::ensure_cancel_autoplay_clsid_registered();
    let volume = volume_for_change_with_inventory(volume_guid, protection)?;
    let guid = &volume.volume_guid;
    let folder = std::path::absolute(folder)?;
    let parent = folder
        .parent()
        .ok_or_else(|| WinError::InvalidInput("mount point must be a subfolder".into()))?;
    verify_mount_folder_parent(parent, guid)?;

    let already_mounted = prepare_folder_mount_with(
        mount_point_volume_guid(&folder).ok().as_deref(),
        guid,
        volume_guid_exists,
        |current| delete_verified(&folder, current),
    )?;
    if !already_mounted {
        fs::create_dir_all(&folder)?;
        if attributes(&folder)? & FILE_ATTRIBUTE_REPARSE_POINT != 0
            || fs::read_dir(&folder)?.next().transpose()?.is_some()
        {
            return Err(WinError::InvalidInput(format!(
                "mount folder must be an empty ordinary directory: {}",
                folder.display()
            )));
        }
        set_not_indexed(&folder)?;
        clear_ntfs_compression(&folder)?;
    }

    let mut removed = Vec::new();
    let result = (|| {
        for path in &volume.access_paths {
            let drive = Path::new(path);
            if drive_letter(path).is_some() {
                delete_verified(drive, guid)?;
                removed.push(drive);
            }
        }
        if !already_mounted {
            set_mount(&folder, guid)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        let failures: Vec<_> = removed
            .into_iter()
            .filter_map(|path| set_mount(path, guid).err())
            .collect();
        if failures.is_empty() {
            return Err(error);
        }
        return Err(WinError::CommandFailed(format!(
            "{error}; restoring the drive letter failed: {failures:?}"
        )));
    }

    // The target remains reachable if removing a previous mount fails.
    cleanup_previous_folder_mounts(
        &volume.mount_folders,
        &folder,
        |old| delete_verified(old, guid),
        |old| fs::remove_dir(old),
    )?;

    Ok(MountSwitchResult {
        volume_guid: volume.volume_guid,
        previous_drive_letter: volume.drive_letter,
        mount_folder: folder,
    })
}

fn cleanup_previous_folder_mounts(
    mount_folders: &[PathBuf],
    folder: &Path,
    mut delete_mount: impl FnMut(&Path) -> Result<()>,
    mut remove_dir: impl FnMut(&Path) -> io::Result<()>,
) -> Result<()> {
    if mount_folders.is_empty() {
        return Ok(());
    }

    let target = mount_path_key(folder)?;
    for old in mount_folders {
        if mount_path_key(old)? != target {
            delete_mount(old)?;
            remove_empty_mount_dir(old, &mut remove_dir)?;
        }
    }
    Ok(())
}

fn prepare_folder_mount_with(
    current: Option<&str>,
    guid: &str,
    volume_exists: impl FnOnce(&str) -> Result<bool>,
    delete_mount: impl FnOnce(&str) -> Result<()>,
) -> Result<bool> {
    let Some(current) = current else {
        return Ok(false);
    };
    if current.eq_ignore_ascii_case(guid) {
        return Ok(true);
    }
    if volume_exists(current)? {
        return Err(WinError::InvalidInput(format!(
            "folder already mounts {current}"
        )));
    }
    delete_mount(current)?;
    Ok(false)
}

fn verify_mount_folder_parent(parent: &Path, guid: &str) -> Result<()> {
    let ancestor = existing_ancestor(parent)?;
    let canonical = fs::canonicalize(&ancestor)?;
    if containing_volume_guid(&ancestor)?.eq_ignore_ascii_case(guid)
        || containing_volume_guid(&canonical)?.eq_ignore_ascii_case(guid)
    {
        return Err(WinError::InvalidInput(
            "mount point is inside the target volume".into(),
        ));
    }
    verify_ntfs_mount_root(parent)
}

pub fn restore_volume_drive_letter(
    volume_guid: &str,
    preferred_letter: Option<char>,
    managed_mount_root: &Path,
) -> Result<char> {
    let _quiet = QuietVolumes::new()?;
    restore_volume_drive_letter_with_inventory(
        volume_guid,
        preferred_letter,
        managed_mount_root,
        &ProtectionInventory::read(),
    )
}

pub(crate) fn restore_volume_drive_letter_with_inventory(
    volume_guid: &str,
    preferred_letter: Option<char>,
    managed_mount_root: &Path,
    protection: &ProtectionInventory,
) -> Result<char> {
    let _quiet = QuietVolumes::new()?;
    let _ = crate::autoplay::ensure_cancel_autoplay_clsid_registered();
    let volume = volume_for_change_with_inventory(volume_guid, protection)?;
    let guid = &volume.volume_guid;
    let root = std::path::absolute(managed_mount_root)?;
    if root.parent().is_none() {
        return Err(WinError::InvalidInput(
            "managed mount root must be a subfolder".into(),
        ));
    }
    let root = fs::canonicalize(&root).or_else(|err| {
        if err.kind() == io::ErrorKind::NotFound {
            Ok(root)
        } else {
            Err(err)
        }
    })?;
    let root = path_key(&root);
    let managed: Vec<_> = volume
        .mount_folders
        .iter()
        .filter(|folder| {
            let Some(parent) = folder.parent() else {
                return false;
            };
            fs::canonicalize(parent).is_ok_and(|parent| path_key(&parent).starts_with(&root))
        })
        .collect();

    let preferred = preferred_letter.map(validate_letter).transpose()?;
    let free = available_drive_letters();
    let letter = preferred
        .filter(|&letter| {
            free.contains(&letter)
                || mount_point_volume_guid(&drive_root(letter))
                    .is_ok_and(|current| current.eq_ignore_ascii_case(guid))
        })
        .or(volume.drive_letter)
        .or_else(|| free.first().copied())
        .ok_or_else(|| WinError::CommandFailed("no drive letter is available".into()))?;
    let drive = drive_root(letter);
    if !mount_point_volume_guid(&drive).is_ok_and(|current| current.eq_ignore_ascii_case(guid)) {
        switch_drive_letter_with(
            volume.drive_letter,
            letter,
            |path| delete_verified(path, guid),
            |path| set_mount(path, guid),
        )?;
    }
    // The volume remains reachable through the assigned drive if a folder removal fails.
    for folder in managed {
        delete_verified(folder, guid)?;
        remove_empty_mount_dir(folder, |path| fs::remove_dir(path))?;
    }
    Ok(letter)
}

fn remove_empty_mount_dir(
    path: &Path,
    remove_dir: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<()> {
    match remove_dir(path) {
        Ok(()) => Ok(()),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
            ) =>
        {
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

fn switch_drive_letter_with(
    old_letter: Option<char>,
    new_letter: char,
    mut delete: impl FnMut(&Path) -> Result<()>,
    mut set: impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    let old_drive = old_letter.filter(|&old| old != new_letter).map(drive_root);
    if let Some(path) = &old_drive {
        delete(path)?;
    }
    if let Err(error) = set(&drive_root(new_letter)) {
        if let Some(path) = &old_drive {
            let _ = set(path);
        }
        return Err(error);
    }
    Ok(())
}

fn mount_path_key(path: &Path) -> Result<PathBuf> {
    let path: PathBuf = path.components().collect();
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Ok(path_key(&path));
    };
    // Resolving the mount point itself would identify the mounted volume instead of the folder.
    Ok(path_key(&fs::canonicalize(parent)?.join(name)))
}

fn path_key(path: &Path) -> PathBuf {
    let path = path.to_string_lossy();
    PathBuf::from(path.strip_prefix(r"\\?\").unwrap_or(&path).to_lowercase())
}

fn validate_letter(letter: char) -> Result<char> {
    let upper = letter.to_ascii_uppercase();
    if matches!(upper, 'C'..='Z') {
        Ok(upper)
    } else {
        Err(WinError::InvalidInput("drive letter must be C–Z".into()))
    }
}

fn drive_root(letter: char) -> PathBuf {
    PathBuf::from(format!("{letter}:\\"))
}

fn set_mount(path: &Path, volume: &str) -> Result<()> {
    ok(unsafe {
        SetVolumeMountPointW(wide(path_with_slash(path)).as_ptr(), wide(volume).as_ptr())
    })?;
    Ok(())
}

fn delete_verified(path: &Path, guid: &str) -> Result<()> {
    if !mount_point_volume_guid(path)?.eq_ignore_ascii_case(guid) {
        return Err(WinError::CommandFailed(format!(
            "mount point changed: {}",
            path.display()
        )));
    }
    ok(unsafe { DeleteVolumeMountPointW(wide(path_with_slash(path)).as_ptr()) })?;
    Ok(())
}

pub fn validate_exfat_format(label: &str, cluster_bytes: u32) -> Result<()> {
    if label.encode_utf16().count() > 11
        || label
            .chars()
            .any(|ch| ch.is_control() || r#"<>:"/\|?*"#.contains(ch))
    {
        return Err(WinError::InvalidInput(
            "exFAT label must have at most 11 UTF-16 units and no forbidden characters".into(),
        ));
    }
    if !cluster_bytes.is_power_of_two() || !(512..=32 * 1024 * 1024).contains(&cluster_bytes) {
        return Err(WinError::InvalidInput(
            "exFAT cluster size must be a power of two between 512 bytes and 32 MiB".into(),
        ));
    }
    Ok(())
}

pub fn format_volume_exfat(volume_guid: &str, label: &str, cluster_bytes: u32) -> Result<()> {
    format_volume_exfat_checked(volume_guid, label, cluster_bytes, &[], None, None)
}

pub fn verify_volume_before_format(
    volume_root: &Path,
    expected_data: Option<UserDataCounts>,
    expected_fingerprint: Option<&str>,
) -> Result<()> {
    ensure_no_pool_directory(volume_root)?;
    let fingerprint = expected_fingerprint
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            WinError::InvalidInput("a volume fingerprint is required before formatting".into())
        })?;
    let report = inspect_data_for_fingerprint(volume_root, &AtomicBool::new(false), fingerprint)?;
    if report.has_usbpool_dir {
        return Err(WinError::ProtectedVolume(format!(
            "{} contains pool storage",
            volume_root.display()
        )));
    }
    let matches = report.matches_fingerprint(fingerprint)
        && expected_data.is_none_or(|counts| report.user_data_counts() == counts);
    if !matches {
        return Err(WinError::CommandFailed(
            "files on the volume changed after inspection or backup; retry the format command"
                .into(),
        ));
    }
    Ok(())
}

fn ensure_no_pool_directory(root: &Path) -> Result<()> {
    match fs::metadata(root.join(".usbpool")) {
        Ok(metadata) if metadata.is_dir() => Err(WinError::ProtectedVolume(format!(
            "{} contains pool storage",
            root.display()
        ))),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn format_volume_exfat_checked(
    volume_guid: &str,
    label: &str,
    cluster_bytes: u32,
    storage_paths: &[PathBuf],
    expected_data: Option<UserDataCounts>,
    expected_fingerprint: Option<&str>,
) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    format_volume_exfat_with_inventory(
        volume_guid,
        label,
        cluster_bytes,
        storage_paths,
        expected_data,
        expected_fingerprint,
        &ProtectionInventory::read(),
    )
}

pub(crate) fn format_volume_exfat_with_inventory(
    volume_guid: &str,
    label: &str,
    cluster_bytes: u32,
    storage_paths: &[PathBuf],
    expected_data: Option<UserDataCounts>,
    expected_fingerprint: Option<&str>,
    protection: &ProtectionInventory,
) -> Result<()> {
    format_volume_exfat_with_inventory_progress(
        volume_guid,
        label,
        cluster_bytes,
        storage_paths,
        expected_data,
        expected_fingerprint,
        protection,
        &mut |_| {},
    )
}

pub(crate) fn format_volume_exfat_with_inventory_progress(
    volume_guid: &str,
    label: &str,
    cluster_bytes: u32,
    storage_paths: &[PathBuf],
    expected_data: Option<UserDataCounts>,
    expected_fingerprint: Option<&str>,
    protection: &ProtectionInventory,
    on_progress: &mut dyn FnMut(&str),
) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    let _ = crate::autoplay::ensure_cancel_autoplay_clsid_registered();
    let volume = validate_format_exfat_with_inventory(
        volume_guid,
        label,
        cluster_bytes,
        storage_paths,
        expected_data,
        expected_fingerprint,
        protection,
    )?;
    let script = r"
        $cluster = [uint32]$env:USBPOOL_CLUSTER
        $matches = @(Get-Volume | Where-Object { $_.UniqueId -eq $env:USBPOOL_VOL_GUID })
        if ($matches.Count -ne 1) { throw 'Volume GUID must match exactly one volume' }
        $label = [string]$env:USBPOOL_VOL_LABEL
        $matches[0] | Format-Volume -FileSystem exFAT -AllocationUnitSize $cluster -NewFileSystemLabel $label -Confirm:$false -Force | Out-Null
    ";
    on_progress("format_exfat");
    powershell_with_timeout(
        script,
        &[
            ("USBPOOL_VOL_GUID", OsStr::new(&volume.volume_guid)),
            ("USBPOOL_VOL_LABEL", OsStr::new(label)),
            ("USBPOOL_CLUSTER", OsStr::new(&cluster_bytes.to_string())),
        ],
        Duration::from_secs(900),
    )?;
    // exFAT does not persist FILE_ATTRIBUTE_NOT_CONTENT_INDEXED; folder mount roots and
    // Windows Search CSM rules enforce indexing exclusion for exFAT volumes.
    let _ = set_not_indexed(Path::new(&volume.volume_guid));
    Ok(())
}

pub(crate) fn validate_format_exfat_with_inventory(
    volume_guid: &str,
    label: &str,
    cluster_bytes: u32,
    storage_paths: &[PathBuf],
    expected_data: Option<UserDataCounts>,
    expected_fingerprint: Option<&str>,
    protection: &ProtectionInventory,
) -> Result<VolumeInfo> {
    let volume = volume_for_change_with_inventory(volume_guid, protection)?;
    volume.ensure_formattable()?;
    ensure_storage_paths_outside(std::slice::from_ref(&volume), storage_paths)?;
    validate_exfat_format(label, cluster_bytes)?;
    verify_volume_before_format(
        Path::new(&volume.volume_guid),
        expected_data,
        expected_fingerprint,
    )?;
    Ok(volume)
}

fn verify_disk_volume_before_format(root: &Path, reviewed: &ReviewedDiskVolume) -> Result<()> {
    if reviewed.readable {
        let fingerprint = reviewed
            .expected_fingerprint
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                WinError::InvalidInput("a readable disk volume requires a fingerprint".into())
            })?;
        verify_volume_before_format(root, reviewed.expected_data, Some(fingerprint))?;
        ensure_no_pool_directory(root)?;
    } else if root.join(".usbpool").is_dir()
        || inspect_quick_reviewed_disk_volume(root, &AtomicBool::new(false))?.is_some()
    {
        return Err(WinError::CommandFailed(
            "an unreadable volume became accessible or contains pool storage; inspect the disk again".into(),
        ));
    }
    Ok(())
}

#[allow(dead_code)] // Standalone counterpart to the batch helper.
pub(crate) fn merge_disk_to_single_exfat_checked(
    target: &ReviewedDisk,
    label: &str,
    cluster_bytes: u32,
) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    merge_disk_to_single_exfat_with_inventory(
        target,
        label,
        cluster_bytes,
        &ProtectionInventory::read(),
    )
}

pub(crate) fn merge_disk_to_single_exfat_with_inventory(
    target: &ReviewedDisk,
    label: &str,
    cluster_bytes: u32,
    protection: &ProtectionInventory,
) -> Result<()> {
    merge_disk_to_single_exfat_with_inventory_progress(
        target,
        label,
        cluster_bytes,
        protection,
        &mut |_| {},
    )
}

pub(crate) fn merge_disk_to_single_exfat_with_inventory_progress(
    target: &ReviewedDisk,
    label: &str,
    cluster_bytes: u32,
    protection: &ProtectionInventory,
    on_progress: &mut dyn FnMut(&str),
) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    let _ = crate::autoplay::ensure_cancel_autoplay_clsid_registered();
    on_progress("verify_target");
    let volumes = validate_merge_disk_with_inventory(target, label, cluster_bytes, protection)?;
    let guids = volumes
        .iter()
        .filter(|v| !v.disk_only)
        .map(|v| v.volume_guid.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let disk_path = target
        .disk_path
        .as_deref()
        .or_else(|| volumes.iter().find_map(|v| v.disk_path.as_deref()))
        .unwrap_or("");
    let new_guid = powershell_streaming_with_timeout(
        MERGE_DISK_EXFAT_SCRIPT,
        &[
            (
                "USBPOOL_DISK_NUMBER",
                OsStr::new(&target.disk_number.to_string()),
            ),
            ("USBPOOL_DISK_PATH", OsStr::new(disk_path)),
            ("USBPOOL_DISK_VOLUME_GUIDS", OsStr::new(&guids)),
            ("USBPOOL_VOL_LABEL", OsStr::new(label)),
            ("USBPOOL_CLUSTER", OsStr::new(&cluster_bytes.to_string())),
        ],
        Duration::from_secs(900),
        on_progress,
    )?;
    let new_guid = canonical_guid(&new_guid).ok_or_else(|| {
        WinError::CommandFailed("the formatted volume did not return a volume GUID".into())
    })?;
    // As with single-volume formatting, exFAT may not retain the indexing attribute.
    let _ = set_not_indexed(Path::new(&new_guid));
    Ok(())
}

pub(crate) fn validate_merge_disk_with_inventory(
    target: &ReviewedDisk,
    label: &str,
    cluster_bytes: u32,
    protection: &ProtectionInventory,
) -> Result<Vec<VolumeInfo>> {
    validate_exfat_format(label, cluster_bytes)?;
    if !is_elevated() {
        return Err(WinError::CommandFailed(
            "merging a disk requires administrator privileges".into(),
        ));
    }
    let volumes =
        ensure_disk_mergeable_with_inventory(target.disk_number, &target.storage_paths, protection)?;
    if let Some(expected_path) = target.disk_path.as_deref().filter(|p| !p.is_empty()) {
        if let Some(actual_path) = volumes.iter().find_map(|v| v.disk_path.as_deref()) {
            if !actual_path.eq_ignore_ascii_case(expected_path) {
                return Err(WinError::InvalidInput(
                    "the physical disk changed; inspect the disk again".into(),
                ));
            }
        }
    }
    verify_disk_volume_guids(
        &volumes,
        target.volumes.iter().map(|v| v.volume_guid.as_str()),
    )?;
    for reviewed in &target.volumes {
        let volume = volumes
            .iter()
            .find(|v| v.volume_guid.eq_ignore_ascii_case(&reviewed.volume_guid))
            .expect("the reviewed volume set was verified");
        if volume.disk_only {
            continue;
        }
        verify_disk_volume_before_format(Path::new(&volume.volume_guid), reviewed)?;
    }
    Ok(volumes)
}

const MERGE_DISK_EXFAT_SCRIPT: &str = r#"
    $WarningPreference = 'SilentlyContinue'
    $diskNum = [uint32]$env:USBPOOL_DISK_NUMBER
    Write-Output "STEP:verify_disk"
    $disk = Get-Disk -Number $diskNum
    if ($disk.IsSystem -or $disk.IsBoot -or $disk.IsReadOnly -or $disk.IsOffline -or
        $disk.BusType -notin @('USB', 'SD', 'MMC')) {
        throw 'The disk is protected, read-only, offline or on an unsupported bus'
    }

    # Anchor the disk number to its physical path (for disk-only targets) or a reviewed volume GUID.
    $diskPath = [string]$env:USBPOOL_DISK_PATH
    if ($diskPath -ne '') {
        if ($disk.Path -ne $diskPath) { throw 'The physical disk changed before clearing' }
    } else {
        $reviewed = $env:USBPOOL_DISK_VOLUME_GUIDS -split ';'
        $matched = @(
            foreach ($partition in (Get-Partition -DiskNumber $diskNum)) {
                @($partition.AccessPaths) + @(
                    $partition | Get-Volume -ErrorAction SilentlyContinue |
                        ForEach-Object { $_.Path; $_.UniqueId }
                ) | Where-Object { $_ -in $reviewed }
            }
        )
        if ($matched.Count -eq 0) { throw 'The disk no longer contains any reviewed volume' }
    }

    Write-Output "STEP:clear_disk"
    if ($disk.PartitionStyle -ne 'RAW') {
        Clear-Disk -Number $diskNum -RemoveData -RemoveOEM -Confirm:$false | Out-Null
    }
    Write-Output "STEP:init_disk"
    Update-Disk -Number $diskNum | Out-Null
    $updated = Get-Disk -Number $diskNum
    if ($updated.Path -ne $disk.Path) { throw 'The physical disk changed after clearing' }
    $style = if ($updated.Size -gt 2TB) { 'GPT' } else { 'MBR' }
    if ($updated.PartitionStyle -eq 'RAW') {
        Initialize-Disk -Number $diskNum -PartitionStyle $style | Out-Null
    } elseif ($updated.NumberOfPartitions -ne 0) {
        throw 'The cleared disk is not empty'
    } elseif ($updated.PartitionStyle -ne $style) {
        Set-Disk -Number $diskNum -PartitionStyle $style | Out-Null
    }

    Write-Output "STEP:new_partition"
    $partitionArgs = @{ DiskNumber = $diskNum; UseMaximumSize = $true }
    if ($style -eq 'MBR') { $partitionArgs.MbrType = 'IFS' }
    $existing = @(Get-Partition -DiskNumber $diskNum -ErrorAction SilentlyContinue |
        Select-Object -ExpandProperty PartitionNumber)
    try {
        $partition = New-Partition @partitionArgs -AssignDriveLetter
    } catch {
        if ($_.FullyQualifiedErrorId -notlike 'StorageWMI 42002,*' -and
            [IO.Directory]::GetLogicalDrives().Count -lt 26) { throw }
        # The provider may have created the partition before drive letter assignment failed.
        $created = @(Get-Partition -DiskNumber $diskNum -ErrorAction SilentlyContinue |
            Where-Object { $_.PartitionNumber -notin $existing })
        $partition = switch ($created.Count) {
            0 { New-Partition @partitionArgs }
            1 { $created[0] }
            default { throw 'More than one new partition was found' }
        }
    }

    Write-Output "STEP:wait_volume"
    $volume = @()
    for ($attempt = 0; $attempt -lt 20; $attempt++) {
        $volume = @($partition | Get-Volume -ErrorAction SilentlyContinue)
        if ($volume.Count -gt 0) { break }
        Start-Sleep -Milliseconds 250
    }
    if ($volume.Count -ne 1) { throw 'Could not find exactly one volume for the new partition' }
    $cluster = [uint32]$env:USBPOOL_CLUSTER
    $label = [string]$env:USBPOOL_VOL_LABEL
    Write-Output "STEP:format_exfat"
    $formatted = $volume[0] | Format-Volume -FileSystem exFAT -AllocationUnitSize $cluster -NewFileSystemLabel $label -Confirm:$false -Force
    $formatted.Path
"#;

#[cfg(test)]
#[path = "../tests/phase3b/mount_parent.rs"]
mod mount_parent_tests;
