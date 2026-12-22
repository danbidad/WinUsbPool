//! Discover pool superblocks and reconcile them with registered SSD membership.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

use crate::common::durable_fs::default_meta_dir;
use crate::common::durable_fs::{
    absolute_directory_path, canonicalize, disk_space, prospective_canonical_path,
};
use crate::v6::SUPERBLOCK_FILE;
use crate::{PoolError, Result};
use crate::{SuperblockV6, FORMAT_VERSION_V6};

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
    pub format_version: u32,
    pub pool_id: String,
    pub pool_name: String,
    pub meta_dir: PathBuf,
    pub found_members: Vec<ScannedMember>,
    pub expected_member_ids: Option<Vec<u32>>,
    pub missing_member_ids: Vec<u32>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanCandidateSource {
    SystemVolume,
    ExplicitDir,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanFailureStage {
    ManifestOpen,
    ManifestParse,
    ManifestValidate,
    Canonicalize,
    DiskSpace,
    DuplicateMemberId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanFailureKind {
    MissingManifest,
    IoError,
    CorruptJson,
    UnsupportedVersion,
    InvalidManifest,
    CanonicalizeFailed,
    DiskSpaceFailed,
    DuplicateMemberId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanDiagnostic {
    /// Candidate member directory.
    pub path: PathBuf,
    pub source: ScanCandidateSource,
    pub stage: ScanFailureStage,
    pub kind: ScanFailureKind,
    pub pool_id: Option<String>,
    pub member_id: Option<u32>,
    pub detail: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanPoolsReport {
    pub pools: Vec<ScannedPool>,
    pub diagnostics: Vec<ScanDiagnostic>,
}

pub fn scan_pools(extra_dirs: &[PathBuf]) -> Result<Vec<ScannedPool>> {
    Ok(scan_pools_with_diagnostics(extra_dirs)?.pools)
}

/// Discovers pools and reports candidate and metadata failures in path and stage order.
pub fn scan_pools_with_diagnostics(extra_dirs: &[PathBuf]) -> Result<ScanPoolsReport> {
    scan_pools_with_diagnostics_and_options(extra_dirs, disk_space)
}

/// Scans using the supplied space query, which receives each canonical member root
/// and returns its total and available bytes.
pub fn scan_pools_with_diagnostics_and_options(
    extra_dirs: &[PathBuf],
    query_disk_space: impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> Result<ScanPoolsReport> {
    #[cfg(windows)]
    let _quiet = QuietVolumes::new();
    Ok(scan_candidates_with_diagnostics(
        volume_candidates(),
        extra_dirs,
        query_disk_space,
    ))
}

fn scan_candidates_with_diagnostics(
    system_candidates: Vec<(PathBuf, Option<String>)>,
    extra_dirs: &[PathBuf],
    query_disk_space: impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> ScanPoolsReport {
    let mut scan = PoolScan::default();
    for (path, volume_name) in system_candidates {
        scan.scan_at(
            &path,
            ScanCandidateSource::SystemVolume,
            volume_name,
            &query_disk_space,
        );
    }
    for dir in extra_dirs {
        let source = ScanCandidateSource::ExplicitDir;
        if !scan.scan_at(dir, source, None, &query_disk_space) {
            scan.diagnostics.push(ScanDiagnostic {
                path: dir.clone(),
                source,
                stage: ScanFailureStage::ManifestOpen,
                kind: ScanFailureKind::MissingManifest,
                pool_id: None,
                member_id: None,
                detail: format!("{SUPERBLOCK_FILE} was not found in this directory or .usbpool"),
            });
        }
    }
    scan.finish()
}

struct DiscoveredPool {
    pool: ScannedPool,
    block: SuperblockV6,
    incompatible: bool,
    member_roots: BTreeMap<u32, PathBuf>,
}

#[derive(Default)]
struct PoolScan {
    seen: BTreeSet<PathBuf>,
    pools: BTreeMap<String, DiscoveredPool>,
    diagnostics: Vec<ScanDiagnostic>,
}

impl PoolScan {
    /// Returns false only if the candidate superblock was not found.
    fn scan_at(
        &mut self,
        path: &Path,
        source: ScanCandidateSource,
        volume_name: Option<String>,
        query_disk_space: impl Fn(&Path) -> io::Result<(u64, u64)>,
    ) -> bool {
        match self.scan_candidate(path, source, volume_name, query_disk_space) {
            Ok(found) => found,
            Err(diagnostic) => {
                self.diagnostics.push(diagnostic);
                true
            }
        }
    }

    fn scan_candidate(
        &mut self,
        path: &Path,
        source: ScanCandidateSource,
        volume_name: Option<String>,
        query_disk_space: impl Fn(&Path) -> io::Result<(u64, u64)>,
    ) -> std::result::Result<bool, ScanDiagnostic> {
        let failure = |stage, kind, detail| ScanDiagnostic {
            path: path.to_path_buf(),
            source,
            stage,
            kind,
            pool_id: None,
            member_id: None,
            detail,
        };
        let (block, member_root) = match SuperblockV6::read_member_location(path) {
            Ok(found) => found,
            Err(PoolError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(false)
            }
            Err(error) => {
                let (stage, kind) = superblock_failure(&error);
                return Err(failure(stage, kind, error.to_string()));
            }
        };
        let pool_id = block.pool_id_string();
        let member_failure = |stage, kind, detail| ScanDiagnostic {
            pool_id: Some(pool_id.clone()),
            member_id: Some(block.member_id),
            ..failure(stage, kind, detail)
        };
        let minimum = if block.raid_mode == crate::RaidMode::Raid5 {
            2
        } else {
            1
        };
        if !(minimum..=256).contains(&block.member_count) || block.member_id >= block.member_count {
            return Err(member_failure(
                ScanFailureStage::ManifestValidate,
                ScanFailureKind::InvalidManifest,
                "invalid superblock member ID or count".into(),
            ));
        }
        let root = canonicalize(&member_root).map_err(|error| {
            member_failure(
                ScanFailureStage::Canonicalize,
                ScanFailureKind::CanonicalizeFailed,
                error.to_string(),
            )
        })?;
        if !self.seen.insert(root.clone()) {
            return Ok(true);
        }
        let (total_bytes, free_bytes) = query_disk_space(&root).map_err(|error| {
            member_failure(
                ScanFailureStage::DiskSpace,
                ScanFailureKind::DiskSpaceFailed,
                error.to_string(),
            )
        })?;
        let discovered = self
            .pools
            .entry(pool_id.clone())
            .or_insert_with(|| DiscoveredPool {
                pool: ScannedPool {
                    format_version: FORMAT_VERSION_V6,
                    pool_id: pool_id.clone(),
                    pool_name: block.pool_name.clone(),
                    meta_dir: block
                        .meta_dir()
                        .unwrap_or_else(|| default_meta_dir(&pool_id)),
                    found_members: Vec::new(),
                    expected_member_ids: None,
                    missing_member_ids: Vec::new(),
                },
                block: block.clone(),
                incompatible: false,
                member_roots: BTreeMap::new(),
            });
        if !block.same_membership(&discovered.block) {
            discovered.incompatible = true;
            self.diagnostics.push(member_failure(
                ScanFailureStage::ManifestValidate,
                ScanFailureKind::InvalidManifest,
                "inconsistent pool superblocks".into(),
            ));
        }
        if let Some(first_root) = discovered.member_roots.get(&block.member_id) {
            self.diagnostics.push(member_failure(
                ScanFailureStage::DuplicateMemberId,
                ScanFailureKind::DuplicateMemberId,
                format!("member ID also found at {}", first_root.display()),
            ));
        } else {
            discovered
                .member_roots
                .insert(block.member_id, root.clone());
        }
        // Keep both roots so resolution still detects ambiguous member IDs.
        discovered.pool.found_members.push(ScannedMember {
            member_id: block.member_id,
            root,
            volume_name,
            total_bytes,
            free_bytes,
        });
        Ok(true)
    }

    fn finish(mut self) -> ScanPoolsReport {
        let mut pools = Vec::with_capacity(self.pools.len());
        for discovered in self.pools.into_values() {
            if discovered.incompatible {
                continue;
            }
            let DiscoveredPool {
                mut pool,
                block,
                member_roots,
                ..
            } = discovered;
            pool.found_members
                .sort_by(|a, b| (a.member_id, &a.root).cmp(&(b.member_id, &b.root)));
            let ids = block.member_ids();
            pool.missing_member_ids = ids
                .iter()
                .copied()
                .filter(|id| !member_roots.contains_key(id))
                .collect();
            pool.expected_member_ids = Some(ids);
            pools.push(pool);
        }
        self.diagnostics.sort_by(|a, b| {
            (&a.path, a.stage as u8, a.source as u8).cmp(&(&b.path, b.stage as u8, b.source as u8))
        });
        ScanPoolsReport {
            pools,
            diagnostics: self.diagnostics,
        }
    }
}

fn superblock_failure(error: &PoolError) -> (ScanFailureStage, ScanFailureKind) {
    use ScanFailureKind::{CorruptJson, InvalidManifest, IoError, UnsupportedVersion};
    use ScanFailureStage::{ManifestOpen, ManifestParse, ManifestValidate};

    match error {
        PoolError::Io(_) | PoolError::MemberIo { .. } => (ManifestOpen, IoError),
        PoolError::Json(error) if error.is_io() => (ManifestOpen, IoError),
        PoolError::Json(_) => (ManifestParse, CorruptJson),
        PoolError::UnsupportedFormat(_) => (ManifestValidate, UnsupportedVersion),
        _ => (ManifestValidate, InvalidManifest),
    }
}

pub fn resolve_pool_members(
    meta_dir: &Path,
    explicit_disks: &[PathBuf],
    extra_scan_dirs: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    if !explicit_disks.is_empty() {
        return Ok(explicit_disks.to_vec());
    }
    let id = match crate::inspect_meta_dir(meta_dir) {
        Ok(meta) => Some(meta.pool_id),
        Err(PoolError::NotFound) => None,
        Err(error) => return Err(error),
    };
    let expected_path = prospective_canonical_path(&absolute_directory_path(meta_dir)?)?;
    if let Some(pool) = scan_pools(extra_scan_dirs)?.into_iter().find(|pool| {
        id.as_ref().map_or_else(
            || prospective_canonical_path(&pool.meta_dir).is_ok_and(|path| path == expected_path),
            |id| *id == pool.pool_id,
        )
    }) {
        if pool.missing_member_ids.len() > 1 {
            return Err(PoolError::MissingMembers {
                member_ids: pool.missing_member_ids,
            });
        }
        let mut seen = BTreeSet::new();
        for member in &pool.found_members {
            if !seen.insert(member.member_id) {
                return Err(PoolError::DuplicateMember {
                    member_id: member.member_id,
                    paths: pool
                        .found_members
                        .iter()
                        .filter(|found| found.member_id == member.member_id)
                        .map(|found| found.root.clone())
                        .collect(),
                });
            }
        }
        let roots = pool
            .found_members
            .into_iter()
            .map(|member| member.root)
            .collect();
        return Ok(roots);
    }
    Err(PoolError::MemberMismatch(
        "no members found for the selected metadata directory".into(),
    ))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_volumes_skip_absent_superblocks_but_report_io_errors() {
        let temp = tempfile::tempdir().unwrap();
        let empty = temp.path().join("empty");
        let unreadable = temp.path().join("unreadable");
        std::fs::create_dir(&empty).unwrap();
        std::fs::create_dir_all(unreadable.join(SUPERBLOCK_FILE)).unwrap();

        let report = scan_candidates_with_diagnostics(
            vec![(empty, None), (unreadable.clone(), None)],
            &[],
            |_| panic!("space queried without a valid superblock"),
        );
        let [diagnostic] = report.diagnostics.as_slice() else {
            panic!(
                "expected only the I/O failure, got {:?}",
                report.diagnostics
            );
        };
        assert!(report.pools.is_empty());
        assert_eq!(diagnostic.path, unreadable);
        assert_eq!(diagnostic.source, ScanCandidateSource::SystemVolume);
        assert_eq!(diagnostic.stage, ScanFailureStage::ManifestOpen);
        assert_eq!(diagnostic.kind, ScanFailureKind::IoError);
    }
}
