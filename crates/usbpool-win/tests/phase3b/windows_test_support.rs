#![allow(dead_code)]

use std::{
    ffi::OsString,
    fs,
    os::windows::ffi::{OsStrExt, OsStringExt},
    path::{Path, PathBuf},
    process::Command,
};

use tempfile::{Builder, TempDir};

const DRIVE_FIXED: u32 = 3;
pub const CROSS_VOLUME_REQUIREMENT: &str =
    "successful backup fixtures require writable source and backup paths on two fixed volumes";

#[link(name = "kernel32")]
extern "system" {
    fn GetDriveTypeW(root_path_name: *const u16) -> u32;
    fn GetLogicalDrives() -> u32;
    fn GetVolumePathNameW(file_name: *const u16, volume_path_name: *mut u16, length: u32) -> i32;
}

pub struct CrossVolumeDirs {
    pub source: TempDir,
    pub backup: TempDir,
}

/// Uses the system temp volume for sources and a distinct writable fixed volume for backups.
pub fn cross_volume_dirs() -> Option<CrossVolumeDirs> {
    let source = tempfile::tempdir().ok()?;
    let source_volume = volume_root(source.path())?;
    if drive_type(&source_volume) != DRIVE_FIXED {
        return None;
    }

    // Prefer the workspace build scratch volume, then try each fixed logical drive.
    let workspace_tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("target")
        .join("tmp");
    let mut candidates = Vec::new();
    if fs::create_dir_all(&workspace_tmp).is_ok() {
        candidates.push(workspace_tmp);
    }
    let drives = unsafe { GetLogicalDrives() };
    for index in 0..26 {
        if drives & (1 << index) != 0 {
            candidates.push(PathBuf::from(format!(
                "{}:\\",
                (b'A' + index as u8) as char
            )));
        }
    }

    for candidate in candidates {
        let Some(root) = volume_root(&candidate) else {
            continue;
        };
        if root
            .to_string_lossy()
            .eq_ignore_ascii_case(&source_volume.to_string_lossy())
            || drive_type(&root) != DRIVE_FIXED
        {
            continue;
        }
        let backup = Builder::new()
            .prefix("usbpool-win-backup-test-")
            .tempdir_in(&candidate)
            .ok();
        if let Some(backup) = backup {
            return Some(CrossVolumeDirs { source, backup });
        }
    }
    None
}

pub fn create_junction(link: &Path, target: &Path) {
    let output = Command::new("cmd.exe")
        .arg("/d")
        .arg("/c")
        .arg("mklink")
        .arg("/J")
        .arg(link)
        .arg(target)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "mklink /J failed: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn volume_root(path: &Path) -> Option<PathBuf> {
    let path = path
        .as_os_str()
        .encode_wide()
        .chain([0])
        .collect::<Vec<_>>();
    let mut root = vec![0u16; 32_768];
    if unsafe { GetVolumePathNameW(path.as_ptr(), root.as_mut_ptr(), root.len() as u32) } == 0 {
        return None;
    }
    let end = root.iter().position(|ch| *ch == 0)?;
    Some(PathBuf::from(OsString::from_wide(&root[..end])))
}

fn drive_type(root: &Path) -> u32 {
    let root = root
        .as_os_str()
        .encode_wide()
        .chain([0])
        .collect::<Vec<_>>();
    unsafe { GetDriveTypeW(root.as_ptr()) }
}
