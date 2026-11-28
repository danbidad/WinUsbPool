use std::{
    ffi::OsStr,
    fs, io,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use windows_sys::Win32::Storage::FileSystem::{
    DeleteVolumeMountPointW, SetVolumeMountPointW, FILE_ATTRIBUTE_REPARSE_POINT,
};

use crate::{
    backup::{inspect_existing_data, UserDataCounts},
    volumes::{
        available_drive_letters, containing_volume_guid, drive_letter, mount_point_volume_guid,
        verify_ntfs_mount_root, volume_for_change,
    },
    win::{
        attributes, existing_ancestor, ok, path_with_slash, powershell, set_not_indexed, wide,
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
    let volume = volume_for_change(volume_guid)?;
    let guid = &volume.volume_guid;
    let folder = std::path::absolute(folder)?;
    let parent = folder
        .parent()
        .ok_or_else(|| WinError::InvalidInput("mount point must be a subfolder".into()))?;
    verify_ntfs_mount_root(parent)?;
    let host = containing_volume_guid(&existing_ancestor(parent)?)?;
    if host.eq_ignore_ascii_case(guid) {
        return Err(WinError::InvalidInput(
            "mount point is inside the target volume".into(),
        ));
    }

    let already_mounted = match mount_point_volume_guid(&folder) {
        Ok(current) if current.eq_ignore_ascii_case(guid) => true,
        Ok(current) => {
            return Err(WinError::InvalidInput(format!(
                "folder already mounts {current}"
            )))
        }
        Err(_) => false,
    };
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

    Ok(MountSwitchResult {
        volume_guid: volume.volume_guid,
        previous_drive_letter: volume.drive_letter,
        mount_folder: folder,
    })
}

pub fn restore_volume_drive_letter(
    volume_guid: &str,
    preferred_letter: Option<char>,
    managed_mount_root: &Path,
) -> Result<char> {
    let _quiet = QuietVolumes::new()?;
    let volume = volume_for_change(volume_guid)?;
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
        set_mount(&drive, guid)?;
    }
    // The volume remains reachable through the assigned drive if a folder removal fails.
    for folder in managed {
        delete_verified(folder, guid)?;
        match fs::remove_dir(folder) {
            Ok(()) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
                ) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(letter)
}

fn path_key(path: &Path) -> PathBuf {
    let path = path.to_string_lossy();
    PathBuf::from(path.strip_prefix(r"\\?\").unwrap_or(&path).to_lowercase())
}

fn validate_letter(letter: char) -> Result<char> {
    if letter.is_ascii_alphabetic() {
        Ok(letter.to_ascii_uppercase())
    } else {
        Err(WinError::InvalidInput("drive letter must be A–Z".into()))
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
    format_volume_exfat_checked(volume_guid, label, cluster_bytes, None)
}

pub(crate) fn format_volume_exfat_checked(
    volume_guid: &str,
    label: &str,
    cluster_bytes: u32,
    expected_data: Option<UserDataCounts>,
) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    let volume = volume_for_change(volume_guid)?;
    volume.ensure_formattable()?;
    validate_exfat_format(label, cluster_bytes)?;
    if let Some(expected) = expected_data {
        let actual = inspect_existing_data(Path::new(&volume.volume_guid))?.user_data_counts();
        if actual != expected {
            return Err(WinError::CommandFailed(
                "files on the volume changed after inspection or backup; retry the format command"
                    .into(),
            ));
        }
    }
    let script = r"
        $cluster = [uint32]$env:USBPOOL_CLUSTER
        $matches = @(Get-Volume | Where-Object { $_.UniqueId -eq $env:USBPOOL_VOL_GUID })
        if ($matches.Count -ne 1) { throw 'Volume GUID must match exactly one volume' }
        $label = [string]$env:USBPOOL_VOL_LABEL
        $matches[0] | Format-Volume -FileSystem exFAT -AllocationUnitSize $cluster -NewFileSystemLabel $label -Confirm:$false -Force | Out-Null
    ";
    powershell(
        script,
        &[
            ("USBPOOL_VOL_GUID", OsStr::new(&volume.volume_guid)),
            ("USBPOOL_VOL_LABEL", OsStr::new(label)),
            ("USBPOOL_CLUSTER", OsStr::new(&cluster_bytes.to_string())),
        ],
    )?;
    // exFAT does not persist FILE_ATTRIBUTE_NOT_CONTENT_INDEXED; folder mount roots and
    // Windows Search CSM rules enforce indexing exclusion for exFAT volumes.
    let _ = set_not_indexed(Path::new(&volume.volume_guid));
    Ok(())
}
