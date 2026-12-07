//! Discover pool manifests and reconcile them with registered SSD membership.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::{Path, PathBuf};

use crate::config::validate_manifest_set;
use crate::meta::MetaStore;
use crate::pool::{canonicalize, check_member_ids, disk_space, read_manifest, MANIFEST_NAME};
use crate::{MemberState, PoolError, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScannedMember {
    pub member_id: u32,
    pub root: PathBuf,
    pub volume_name: Option<String>,
    pub total_bytes: u64,
    pub free_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScannedPool {
    pub pool_id: String,
    pub pool_name: String,
    pub meta_dir: PathBuf,
    pub found_members: Vec<ScannedMember>,
    pub expected_member_ids: Option<Vec<u32>>,
    pub missing_member_ids: Vec<u32>,
    pub removing_member_ids: Vec<u32>,
}

pub fn scan_pools(extra_dirs: &[PathBuf]) -> Result<Vec<ScannedPool>> {
    #[cfg(windows)]
    let _quiet = QuietVolumes::new();
    let mut candidates = volume_candidates();
    for dir in extra_dirs {
        candidates.push((dir.clone(), None));
        candidates.push((dir.join(".usbpool"), None));
    }
    let mut seen = BTreeSet::new();
    let mut pools = BTreeMap::new();
    for (path, volume_name) in candidates {
        let Ok(file) = File::open(path.join(MANIFEST_NAME)) else {
            continue;
        };
        let Ok(manifest) = read_manifest(file) else {
            continue;
        };
        if validate_manifest_set(std::slice::from_ref(&manifest), true).is_err() {
            continue;
        }
        let Ok(root) = canonicalize(&path) else {
            continue;
        };
        if !seen.insert(root.clone()) {
            continue;
        }
        let Ok((total_bytes, free_bytes)) = disk_space(&root) else {
            continue;
        };
        let pool = pools
            .entry(manifest.pool_id.clone())
            .or_insert_with(|| ScannedPool {
                pool_id: manifest.pool_id,
                pool_name: manifest.pool_name,
                meta_dir: manifest.meta_dir,
                found_members: Vec::new(),
                expected_member_ids: None,
                missing_member_ids: Vec::new(),
                removing_member_ids: Vec::new(),
            });
        pool.found_members.push(ScannedMember {
            member_id: manifest.member_id,
            root,
            volume_name,
            total_bytes,
            free_bytes,
        });
    }
    for pool in pools.values_mut() {
        pool.found_members
            .sort_by(|a, b| (a.member_id, &a.root).cmp(&(b.member_id, &b.root)));
        if let Ok((id, members)) = MetaStore::inspect_members(&pool.meta_dir) {
            if id == pool.pool_id {
                let found: BTreeSet<_> = pool.found_members.iter().map(|m| m.member_id).collect();
                pool.expected_member_ids = Some(members.iter().map(|m| m.member_id).collect());
                pool.missing_member_ids = members
                    .iter()
                    .filter(|m| !found.contains(&m.member_id))
                    .map(|m| m.member_id)
                    .collect();
                pool.removing_member_ids = members
                    .iter()
                    .filter(|m| m.state == MemberState::Removing)
                    .map(|m| m.member_id)
                    .collect();
            }
        }
    }
    Ok(pools.into_values().collect())
}

pub fn resolve_pool_members(
    meta_dir: &Path,
    explicit_disks: &[PathBuf],
    extra_scan_dirs: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    if !explicit_disks.is_empty() {
        return Ok(explicit_disks.to_vec());
    }
    let (id, members) = MetaStore::inspect_members(meta_dir)?;
    let expected: BTreeSet<_> = members.iter().map(|m| m.member_id).collect();
    let mut found = BTreeMap::new();
    if let Some(pool) = scan_pools(extra_scan_dirs)?
        .into_iter()
        .find(|p| p.pool_id == id)
    {
        for member in pool.found_members {
            if expected.contains(&member.member_id)
                && found.insert(member.member_id, member.root).is_some()
            {
                return Err(PoolError::MemberMismatch(format!(
                    "multiple roots for member ID {}",
                    member.member_id
                )));
            }
        }
    }
    check_member_ids(&members, &found.keys().copied().collect::<Vec<_>>())?;
    Ok(found.into_values().collect())
}

#[cfg(not(windows))]
fn volume_candidates() -> Vec<(PathBuf, Option<String>)> {
    Vec::new()
}

#[cfg(windows)]
fn volume_candidates() -> Vec<(PathBuf, Option<String>)> {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::Foundation::{HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{
        FindFirstVolumeW, FindNextVolumeW, FindVolumeClose, GetVolumePathNamesForVolumeNameW,
    };

    struct Search(HANDLE);
    impl Drop for Search {
        fn drop(&mut self) {
            // This handle was returned by FindFirstVolumeW.
            unsafe { FindVolumeClose(self.0) };
        }
    }

    let mut guid = [0u16; 64];
    // Windows volume GUID paths fit in this buffer, including the trailing NUL.
    let handle = unsafe { FindFirstVolumeW(guid.as_mut_ptr(), guid.len() as u32) };
    if handle == INVALID_HANDLE_VALUE {
        return Vec::new();
    }
    let search = Search(handle);
    let mut paths = vec![0u16; 256];
    let mut candidates = Vec::new();
    loop {
        let mut required = 0;
        let mut result;
        loop {
            // Both buffers are valid for the supplied lengths.
            result = unsafe {
                GetVolumePathNamesForVolumeNameW(
                    guid.as_ptr(),
                    paths.as_mut_ptr(),
                    paths.len() as u32,
                    &mut required,
                )
            };
            if result != 0 || required as usize <= paths.len() {
                break;
            }
            paths.resize(required as usize, 0);
        }
        if result != 0 {
            let guid = guid.split(|&ch| ch == 0).next().unwrap_or_default();
            let first = paths.split(|&ch| ch == 0).next().unwrap_or_default();
            let root = if first.is_empty() { guid } else { first };
            let root_path = PathBuf::from(OsString::from_wide(root));
            let vol_name = Some(String::from_utf16_lossy(guid));
            candidates.push((root_path.join(".usbpool"), vol_name.clone()));
            candidates.push((root_path, vol_name));
        }
        // The search handle and buffer remain valid until the end of this loop.
        if unsafe { FindNextVolumeW(search.0, guid.as_mut_ptr(), guid.len() as u32) } == 0 {
            break;
        }
    }
    candidates
}

#[cfg(windows)]
struct QuietVolumes(Option<u32>);

#[cfg(windows)]
impl QuietVolumes {
    fn new() -> Self {
        use windows_sys::Win32::System::Diagnostics::Debug::{
            GetThreadErrorMode, SetThreadErrorMode, SEM_FAILCRITICALERRORS,
        };
        let mut previous = 0;
        // Preserve the caller's flags and suppress critical-error dialogs for media probes.
        let changed = unsafe {
            SetThreadErrorMode(GetThreadErrorMode() | SEM_FAILCRITICALERRORS, &mut previous)
        };
        Self((changed != 0).then_some(previous))
    }
}

#[cfg(windows)]
impl Drop for QuietVolumes {
    fn drop(&mut self) {
        if let Some(previous) = self.0 {
            // Restore the original mode on the same thread.
            unsafe {
                windows_sys::Win32::System::Diagnostics::Debug::SetThreadErrorMode(
                    previous,
                    std::ptr::null_mut(),
                );
            }
        }
    }
}
