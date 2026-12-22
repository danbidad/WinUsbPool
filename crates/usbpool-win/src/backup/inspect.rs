use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    ffi::OsStr,
    fs::{self, OpenOptions},
    io::{self, Read},
    os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
};

use crate::{win::QuietVolumes, Result, WinError};

use super::{
    copy::{make_writable, MIB},
    manifest::UserDataCounts,
    verify::check_cancel,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReviewMode {
    Full,
    Quick,
}

impl ReviewMode {
    pub(super) fn for_fingerprint(fingerprint: &str) -> Self {
        if fingerprint.starts_with("quick:") {
            Self::Quick
        } else {
            Self::Full
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExistingDataReport {
    pub root: PathBuf,
    pub user_file_count: u64,
    pub user_dir_count: u64,
    pub user_total_bytes: u64,
    pub sample_entries: Vec<String>,
    /// Pool directory or a storage marker at the volume root.
    pub has_usbpool_dir: bool,
    #[serde(default)]
    pub has_pool_manifest: bool,
    pub has_user_data: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fingerprint: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InspectProgress {
    pub files: u64,
    pub dirs: u64,
    pub bytes: u64,
}

impl ExistingDataReport {
    pub fn matches_fingerprint(&self, fingerprint: &str) -> bool {
        self.fingerprint == fingerprint.strip_prefix("full:").unwrap_or(fingerprint)
    }

    pub fn user_data_counts(&self) -> UserDataCounts {
        UserDataCounts {
            files: self.user_file_count,
            dirs: self.user_dir_count,
            bytes: self.user_total_bytes,
        }
    }
}

pub(super) fn is_user_entry(name: &OsStr) -> bool {
    !["System Volume Information", "$RECYCLE.BIN", ".usbpool"]
        .iter()
        .any(|excluded| name.eq_ignore_ascii_case(excluded))
}

fn inspect_io(path: &Path, error: io::Error) -> WinError {
    WinError::CommandFailed(format!("{}: {error}", path.display()))
}

pub(super) fn visit(
    root: &Path,
    include_root_entry: impl Fn(&OsStr) -> bool,
    cancel: &AtomicBool,
    reject_reparse_points: bool,
    mut on_progress: impl FnMut(&InspectProgress),
    mut entry: impl FnMut(&fs::DirEntry, &fs::Metadata) -> Result<()>,
) -> Result<UserDataCounts> {
    let mut pending = vec![root.to_owned()];
    let mut counts = UserDataCounts::default();
    while let Some(dir) = pending.pop() {
        check_cancel(cancel)?;
        for item in fs::read_dir(&dir).map_err(|error| inspect_io(&dir, error))? {
            check_cancel(cancel)?;
            let item = item.map_err(|error| inspect_io(&dir, error))?;
            if dir == root && !include_root_entry(&item.file_name()) {
                continue;
            }
            let metadata = item
                .metadata()
                .map_err(|error| inspect_io(&item.path(), error))?;
            let reparse_point = metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0;
            if reparse_point && reject_reparse_points {
                return Err(WinError::InvalidInput(format!(
                    "cannot safely back up a reparse point: {}",
                    item.path().display()
                )));
            }
            if metadata.is_dir() {
                counts.dirs += 1;
                if !reparse_point {
                    pending.push(item.path());
                }
            } else {
                counts.files += 1;
                counts.bytes = counts
                    .bytes
                    .checked_add(metadata.len())
                    .ok_or_else(|| WinError::InvalidInput("source data size overflow".into()))?;
            }
            entry(&item, &metadata)?;
            on_progress(&InspectProgress {
                files: counts.files,
                dirs: counts.dirs,
                bytes: counts.bytes,
            });
        }
    }
    Ok(counts)
}

pub fn inspect_existing_data(volume_root: &Path) -> Result<ExistingDataReport> {
    inspect_existing_data_with_progress(volume_root, |_| {})
}

pub fn inspect_existing_data_with_progress(
    volume_root: &Path,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<ExistingDataReport> {
    let _quiet = QuietVolumes::new()?;
    inspect(volume_root, &AtomicBool::new(false), None, on_progress)
}

pub fn inspect_reviewed_data(
    volume_root: &Path,
    cancel: &AtomicBool,
) -> Result<ExistingDataReport> {
    inspect_reviewed_data_with_progress(volume_root, cancel, |_| {})
}

pub fn inspect_reviewed_data_with_progress(
    volume_root: &Path,
    cancel: &AtomicBool,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<ExistingDataReport> {
    inspect_review(volume_root, cancel, ReviewMode::Full, on_progress)
}

pub fn inspect_quick_reviewed_data(
    volume_root: &Path,
    cancel: &AtomicBool,
) -> Result<ExistingDataReport> {
    inspect_quick_reviewed_data_with_progress(volume_root, cancel, |_| {})
}

pub fn inspect_quick_reviewed_data_with_progress(
    volume_root: &Path,
    cancel: &AtomicBool,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<ExistingDataReport> {
    inspect_review(volume_root, cancel, ReviewMode::Quick, on_progress)
}

pub fn inspect_data_for_fingerprint(
    volume_root: &Path,
    cancel: &AtomicBool,
    fingerprint: &str,
) -> Result<ExistingDataReport> {
    inspect_data_for_fingerprint_with_progress(volume_root, cancel, fingerprint, |_| {})
}

pub fn inspect_data_for_fingerprint_with_progress(
    volume_root: &Path,
    cancel: &AtomicBool,
    fingerprint: &str,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<ExistingDataReport> {
    inspect_review(
        volume_root,
        cancel,
        ReviewMode::for_fingerprint(fingerprint),
        on_progress,
    )
}

fn inspect_review(
    volume_root: &Path,
    cancel: &AtomicBool,
    mode: ReviewMode,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<ExistingDataReport> {
    let _quiet = QuietVolumes::new()?;
    inspect(
        volume_root,
        cancel,
        Some(&mut Review::new(mode)),
        on_progress,
    )
}

/// A disk review can include volumes whose filesystem Windows cannot open.
pub fn inspect_reviewed_disk_volume(
    volume_root: &Path,
    cancel: &AtomicBool,
) -> Result<Option<ExistingDataReport>> {
    inspect_reviewed_disk_volume_with_progress(volume_root, cancel, |_| {})
}

pub fn inspect_reviewed_disk_volume_with_progress(
    volume_root: &Path,
    cancel: &AtomicBool,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<Option<ExistingDataReport>> {
    inspect_disk_volume(volume_root, cancel, ReviewMode::Full, on_progress)
}

pub fn inspect_quick_reviewed_disk_volume(
    volume_root: &Path,
    cancel: &AtomicBool,
) -> Result<Option<ExistingDataReport>> {
    inspect_quick_reviewed_disk_volume_with_progress(volume_root, cancel, |_| {})
}

pub fn inspect_quick_reviewed_disk_volume_with_progress(
    volume_root: &Path,
    cancel: &AtomicBool,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<Option<ExistingDataReport>> {
    inspect_disk_volume(volume_root, cancel, ReviewMode::Quick, on_progress)
}

fn inspect_disk_volume(
    volume_root: &Path,
    cancel: &AtomicBool,
    mode: ReviewMode,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<Option<ExistingDataReport>> {
    let _quiet = QuietVolumes::new()?;
    check_cancel(cancel)?;
    if fs::read_dir(volume_root).is_err() {
        check_cancel(cancel)?;
        return Ok(None);
    }
    // Once the root opens, an incomplete scan must block the operation.
    inspect(
        volume_root,
        cancel,
        Some(&mut Review::new(mode)),
        on_progress,
    )
    .map(Some)
}

type FileDigest = sha2::digest::Output<Sha256>;

pub(super) struct ReviewedEntry {
    pub(super) relative: PathBuf,
    pub(super) directory: bool,
    pub(super) metadata: [u64; 4],
    pub(super) last_access_time: u64,
    pub(super) digest: Option<FileDigest>,
}

pub(super) struct Review {
    mode: ReviewMode,
    pub(super) entries: Vec<ReviewedEntry>,
}

impl Review {
    pub(super) fn new(mode: ReviewMode) -> Self {
        Self {
            mode,
            entries: Vec::new(),
        }
    }

    pub(super) fn fingerprint(&self, mode: ReviewMode, cancel: &AtomicBool) -> Result<String> {
        let mut sorted: Vec<_> = self.entries.iter().collect();
        sorted.sort_unstable_by(|a, b| a.relative.cmp(&b.relative));
        let mut hash = Sha256::new();
        for entry in sorted {
            check_cancel(cancel)?;
            let path = entry.relative.as_os_str().encode_wide();
            hash.update((path.clone().count() as u64).to_le_bytes());
            for unit in path {
                hash.update(unit.to_le_bytes());
            }
            for field in entry.metadata {
                hash.update(field.to_le_bytes());
            }
            match mode {
                ReviewMode::Full => hash.update(entry.digest.as_ref().expect("full review digest")),
                ReviewMode::Quick => hash.update([u8::from(entry.directory)]),
            }
        }
        check_cancel(cancel)?;
        let digest = hex_digest(&hash.finalize());
        Ok(match mode {
            ReviewMode::Full => digest,
            ReviewMode::Quick => format!("quick:{digest}"),
        })
    }
}

pub(super) fn hex_digest(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(digest.len() * 2);
    for &byte in digest {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

pub(super) fn metadata_key(meta: &fs::Metadata) -> [u64; 4] {
    [
        meta.len(),
        meta.creation_time(),
        meta.last_write_time(),
        u64::from(meta.file_attributes()),
    ]
}

pub(super) fn inspect_file_hash(
    path: &Path,
    metadata: [u64; 4],
    buffer: &mut [u8],
    cancel: &AtomicBool,
    mut on_read: impl FnMut(u64) -> Result<()>,
) -> Result<FileDigest> {
    check_cancel(cancel)?;
    let mut file = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
        .map_err(|error| inspect_io(path, error))?;
    let changed = || {
        WinError::CommandFailed(format!(
            "File changed during inspection: {}",
            path.display()
        ))
    };
    if metadata_key(&file.metadata().map_err(|error| inspect_io(path, error))?) != metadata {
        return Err(changed());
    }
    let mut digest = Sha256::new();
    loop {
        check_cancel(cancel)?;
        let count = file.read(buffer).map_err(|error| inspect_io(path, error))?;
        if count == 0 {
            break;
        }
        on_read(count as u64)?;
        digest.update(&buffer[..count]);
    }
    if metadata_key(&file.metadata().map_err(|error| inspect_io(path, error))?) != metadata {
        return Err(changed());
    }
    Ok(digest.finalize())
}

fn inspect(
    root: &Path,
    cancel: &AtomicBool,
    reviewed: Option<&mut Review>,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<ExistingDataReport> {
    inspect_with_read_progress(root, cancel, reviewed, on_progress, |_| Ok(()))
}

pub(super) enum ScanProgress {
    Read(u64),
    FileDone,
}

pub(super) fn inspect_with_read_progress(
    root: &Path,
    cancel: &AtomicBool,
    mut reviewed: Option<&mut Review>,
    on_progress: impl FnMut(&InspectProgress),
    mut on_scan: impl FnMut(ScanProgress) -> Result<()>,
) -> Result<ExistingDataReport> {
    let mut samples = Vec::new();
    let mut buffer = reviewed
        .as_ref()
        .filter(|review| review.mode == ReviewMode::Full)
        .map(|_| vec![0; MIB as usize]);
    let counts = visit(
        root,
        is_user_entry,
        cancel,
        reviewed.is_some(),
        on_progress,
        |item, meta| {
            let path = item.path();
            let relative = path.strip_prefix(root).expect("entry under root");
            if samples.len() < 20 {
                samples.push(relative.to_string_lossy().into_owned());
            }
            if let Some(review) = &mut reviewed {
                let metadata = metadata_key(meta);
                let digest = match &mut buffer {
                    Some(_) if meta.is_dir() => Some(Sha256::digest([])),
                    Some(buffer) => Some(inspect_file_hash(
                        &path,
                        metadata,
                        buffer,
                        cancel,
                        |bytes| on_scan(ScanProgress::Read(bytes)),
                    )?),
                    None => None,
                };
                review.entries.push(ReviewedEntry {
                    relative: relative.to_owned(),
                    directory: meta.is_dir(),
                    metadata,
                    last_access_time: meta.last_access_time(),
                    digest,
                });
            }
            if !meta.is_dir() {
                on_scan(ScanProgress::FileDone)?;
            }
            Ok(())
        },
    )?;
    let fingerprint = match reviewed {
        Some(review) => review.fingerprint(review.mode, cancel)?,
        None => String::new(),
    };
    let usbpool_dir = root.join(".usbpool");
    let direct_marker = root.join(usbpool_core::v6::SUPERBLOCK_FILE).try_exists()?;
    let has_usbpool_dir = usbpool_dir.is_dir() || direct_marker;
    let has_pool_manifest = usbpool_dir
        .join(usbpool_core::v6::SUPERBLOCK_FILE)
        .is_file()
        || direct_marker;
    Ok(ExistingDataReport {
        root: root.to_owned(),
        user_file_count: counts.files,
        user_dir_count: counts.dirs,
        user_total_bytes: counts.bytes,
        sample_entries: samples,
        has_usbpool_dir,
        has_pool_manifest,
        has_user_data: counts.files != 0 || counts.dirs != 0,
        fingerprint,
    })
}

/// Remove an incomplete `.usbpool` directory left behind by an interrupted pool creation.
/// Refuses to remove a directory that contains `superblock.bin`.
pub fn remove_orphan_usbpool_dir(volume_root: &Path) -> Result<()> {
    let usbpool_dir = volume_root.join(".usbpool");
    match fs::metadata(&usbpool_dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    if usbpool_dir
        .join(usbpool_core::v6::SUPERBLOCK_FILE)
        .try_exists()?
        || volume_root
            .join(usbpool_core::v6::SUPERBLOCK_FILE)
            .try_exists()?
    {
        return Err(WinError::ProtectedVolume(format!(
            "{} contains a pool superblock marker",
            usbpool_dir.display()
        )));
    }
    fs::remove_dir_all(&usbpool_dir)?;
    Ok(())
}

pub(crate) fn clear_user_data(volume_root: &Path, expected_fingerprint: &str) -> Result<()> {
    let _quiet = QuietVolumes::new()?;
    let mut review = Review::new(ReviewMode::for_fingerprint(expected_fingerprint));
    let report = inspect(
        volume_root,
        &AtomicBool::new(false),
        Some(&mut review),
        |_| {},
    )?;
    if !report.matches_fingerprint(expected_fingerprint) || report.has_usbpool_dir {
        return Err(WinError::CommandFailed(
            "The volume data changed or contains pool storage. Inspect it again before continuing."
                .into(),
        ));
    }
    // The visitor records each parent before its descendants.
    for entry in review.entries.into_iter().rev() {
        let path = volume_root.join(entry.relative);
        let result = fs::symlink_metadata(&path).and_then(|meta| {
            if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
                || meta.is_dir() != entry.directory
                || (!entry.directory && metadata_key(&meta) != entry.metadata)
            {
                return Err(io::Error::other("Entry changed after inspection"));
            }
            if entry.directory {
                fs::remove_dir(&path)
            } else {
                let original_permissions = meta.permissions();
                if !original_permissions.readonly() {
                    return fs::remove_file(&path);
                }
                make_writable(&path, original_permissions.clone())?;
                let result = fs::remove_file(&path);
                if result.is_err() {
                    let _ = fs::set_permissions(&path, original_permissions);
                }
                result
            }
        });
        result.map_err(|error| {
            WinError::CommandFailed(format!(
                "Deletion stopped at {}. Earlier entries may already be deleted: {error}",
                path.display()
            ))
        })?;
    }
    Ok(())
}
