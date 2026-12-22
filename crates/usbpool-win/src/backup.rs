use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    ffi::OsStr,
    fs::{self, File, FileTimes, OpenOptions, Permissions},
    io::{self, Read, Write},
    os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    },
    path::{Path, PathBuf},
    ptr,
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use windows_sys::Win32::{
    Foundation::{FILETIME, SYSTEMTIME},
    Storage::FileSystem::{
        FileBasicInfo, SetFileAttributesW, SetFileInformationByHandle, SetFileTime,
        FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_HIDDEN, FILE_ATTRIBUTE_NORMAL,
        FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_SYSTEM,
        FILE_BASIC_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
        FILE_WRITE_ATTRIBUTES,
    },
    System::SystemInformation::GetLocalTime,
};

use crate::{
    volumes::{canonical_guid, containing_volume_guid, disk_space, mount_point_volume_guid},
    win::{existing_ancestor, ok, wide, QuietVolumes},
    Result, WinError,
};

const MIB: u64 = 1024 * 1024;
const PRESERVED_ATTRIBUTES: u32 = FILE_ATTRIBUTE_ARCHIVE
    | FILE_ATTRIBUTE_HIDDEN
    | FILE_ATTRIBUTE_READONLY
    | FILE_ATTRIBUTE_SYSTEM;
const UNIX_EPOCH_FILETIME: i128 = 116_444_736_000_000_000;
const TIME_FIELDS: [&str; 3] = ["created_ns", "modified_ns", "accessed_ns"];
pub const CURRENT_MANIFEST_VERSION: u32 = 2;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReviewMode {
    Full,
    Quick,
}

impl ReviewMode {
    fn for_fingerprint(fingerprint: &str) -> Self {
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

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct BackupProgress {
    pub copied_files: u64,
    pub total_files: u64,
    pub copied_bytes: u64,
    pub total_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InspectProgress {
    pub files: u64,
    pub dirs: u64,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum BackupPhase {
    #[default]
    PreInspect,
    Copy,
    VerifyDestination,
    VerifySource,
    Completed,
    Cancelled,
}

/// I/O counts cover file contents. Metadata and manifest serialization are excluded.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupPhaseMetrics {
    pub phase: BackupPhase,
    pub files_processed: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub elapsed_ms: u64,
}

/// `files_total` and `bytes_total` are zero until the initial scan completes.
/// The terminal events report elapsed time for the entire operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupPhaseProgress {
    pub phase: BackupPhase,
    pub files_done: u64,
    pub files_total: u64,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub phase_read_bytes: u64,
    pub total_source_read_bytes: u64,
    pub total_dest_read_bytes: u64,
    pub elapsed_ms: u64,
    pub cancelled: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackupOptions {
    /// Set only if the caller guarantees the source is immutable for the entire backup.
    /// Skips the final source scan. Copy-time hashing and destination verification still run.
    pub immutable_snapshot: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupPhaseReport {
    pub manifest: BackupManifest,
    /// Includes time spent publishing the manifest as the `Completed` phase.
    pub phases: Vec<BackupPhaseMetrics>,
    pub total_source_read_bytes: u64,
    pub total_dest_read_bytes: u64,
    pub total_elapsed_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupManifest {
    pub source_root: PathBuf,
    pub volume_guid: String,
    pub label: String,
    pub backup_dir: PathBuf,
    pub data_dir: PathBuf,
    pub created_at: String,
    pub file_count: u64,
    pub dir_count: u64,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_verification: Option<BackupVerificationLevel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<BackupManifestEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BackupVerificationLevel {
    CountsOnly,
    ContentHashes,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifestEntry {
    pub relative_path: String,
    pub is_dir: bool,
    pub size: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attributes: Option<u32>,
    /// Windows creation time in nanoseconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accessed_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreReport {
    pub verification_level: BackupVerificationLevel,
    pub metadata_warnings: Vec<RestoreMetadataWarning>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreMetadataWarning {
    pub path: PathBuf,
    pub field: String,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserDataCounts {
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

impl BackupManifest {
    pub fn user_data_counts(&self) -> UserDataCounts {
        UserDataCounts {
            files: self.file_count,
            dirs: self.dir_count,
            bytes: self.total_bytes,
        }
    }

    /// Compatibility query. Use `validate_verification_level` for verification decisions.
    pub fn verification_level(&self) -> BackupVerificationLevel {
        self.validate_verification_level()
            .unwrap_or(BackupVerificationLevel::CountsOnly)
    }

    pub fn validate_verification_level(&self) -> Result<BackupVerificationLevel> {
        self.validate_verification_level_with_cancel(&AtomicBool::new(false))
    }

    fn validate_verification_level_with_cancel(
        &self,
        cancel: &AtomicBool,
    ) -> Result<BackupVerificationLevel> {
        check_cancel(cancel)?;
        if let Some(version) = self.manifest_version {
            if version != CURRENT_MANIFEST_VERSION {
                return Err(WinError::CommandFailed(format!(
                    "unsupported backup manifest version {version}"
                )));
            }
            if self.required_verification != Some(BackupVerificationLevel::ContentHashes) {
                return Err(WinError::CommandFailed(format!(
                    "backup manifest version {version} requires ContentHashes verification"
                )));
            }
        } else if self.required_verification.is_none()
            && self.source_fingerprint.is_none()
            && self.entries.is_empty()
        {
            return Ok(BackupVerificationLevel::CountsOnly);
        } else if self.required_verification == Some(BackupVerificationLevel::CountsOnly) {
            return Err(WinError::CommandFailed(
                "backup manifest cannot declare CountsOnly verification".into(),
            ));
        }

        let valid_fingerprint = self
            .source_fingerprint
            .as_deref()
            .is_some_and(|fingerprint| {
                is_sha256_hex(fingerprint.strip_prefix("full:").unwrap_or(fingerprint))
            });
        if !valid_fingerprint {
            return Err(WinError::CommandFailed(
                "backup manifest is missing a valid full source fingerprint".into(),
            ));
        }

        self.validated_entries_by_path(cancel)?;
        let mut counts = UserDataCounts::default();
        for entry in &self.entries {
            check_cancel(cancel)?;
            if entry.is_dir {
                if entry.size != 0 || !entry.sha256.is_empty() {
                    return Err(WinError::CommandFailed(format!(
                        "invalid backup manifest directory entry: {}",
                        entry.relative_path
                    )));
                }
                counts.dirs += 1;
            } else {
                if !is_sha256_hex(&entry.sha256) {
                    return Err(WinError::CommandFailed(format!(
                        "invalid backup manifest file hash: {}",
                        entry.relative_path
                    )));
                }
                counts.bytes = counts.bytes.checked_add(entry.size).ok_or_else(|| {
                    WinError::CommandFailed("backup manifest byte count overflow".into())
                })?;
                counts.files += 1;
            }
        }
        if counts != self.user_data_counts() {
            return Err(WinError::CommandFailed(
                "backup manifest entry counts or total bytes do not match its totals".into(),
            ));
        }
        Ok(BackupVerificationLevel::ContentHashes)
    }

    pub fn load_with_verification_level(path: &Path) -> Result<(Self, BackupVerificationLevel)> {
        let manifest: Self = serde_json::from_reader(io::BufReader::new(File::open(path)?))?;
        let level = manifest.validate_verification_level()?;
        Ok((manifest, level))
    }

    fn validated_entries_by_path(
        &self,
        cancel: &AtomicBool,
    ) -> Result<HashMap<String, &BackupManifestEntry>> {
        let mut entries = HashMap::with_capacity(self.entries.len());
        for entry in &self.entries {
            check_cancel(cancel)?;
            let path = &entry.relative_path;
            // Manifest paths use forward slashes between ordinary Windows path components.
            if path.split('/').any(|part| matches!(part, "" | "." | ".."))
                || path.bytes().any(|b| {
                    matches!(
                        b,
                        0..=31 | b'<' | b'>' | b':' | b'"' | b'\\' | b'|' | b'?' | b'*'
                    )
                })
            {
                return Err(WinError::CommandFailed(format!(
                    "invalid backup manifest relative path: {path:?}"
                )));
            }
            if entries.insert(path.to_ascii_lowercase(), entry).is_some() {
                return Err(WinError::CommandFailed(format!(
                    "duplicate backup manifest relative path: {path:?}"
                )));
            }
        }
        Ok(entries)
    }
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_user_entry(name: &OsStr) -> bool {
    !["System Volume Information", "$RECYCLE.BIN", ".usbpool"]
        .iter()
        .any(|excluded| name.eq_ignore_ascii_case(excluded))
}

fn inspect_io(path: &Path, error: io::Error) -> WinError {
    WinError::CommandFailed(format!("{}: {error}", path.display()))
}

fn visit(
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

struct ReviewedEntry {
    relative: PathBuf,
    directory: bool,
    metadata: [u64; 4],
    last_access_time: u64,
    digest: Option<FileDigest>,
}

struct Review {
    mode: ReviewMode,
    entries: Vec<ReviewedEntry>,
}

impl Review {
    fn new(mode: ReviewMode) -> Self {
        Self {
            mode,
            entries: Vec::new(),
        }
    }

    fn fingerprint(&self, mode: ReviewMode, cancel: &AtomicBool) -> Result<String> {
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

fn manifest_path(relative: &Path) -> Result<String> {
    let path = relative.to_str().ok_or_else(|| {
        WinError::InvalidInput(format!(
            "backup path is not valid Unicode: {}",
            relative.display()
        ))
    })?;
    Ok(path.replace('\\', "/"))
}

fn hex_digest(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(digest.len() * 2);
    for &byte in digest {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

fn metadata_key(meta: &fs::Metadata) -> [u64; 4] {
    [
        meta.len(),
        meta.creation_time(),
        meta.last_write_time(),
        u64::from(meta.file_attributes()),
    ]
}

fn filetime_to_unix_ns(ticks: u64) -> Option<i64> {
    ((i128::from(ticks) - UNIX_EPOCH_FILETIME) * 100)
        .try_into()
        .ok()
}

fn unix_ns_to_filetime(ns: i64) -> io::Result<FILETIME> {
    if ns % 100 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Windows FILETIME requires 100 ns precision",
        ));
    }
    let ticks = (i128::from(ns) / 100 + UNIX_EPOCH_FILETIME) as u64;
    Ok(FILETIME {
        dwLowDateTime: ticks as u32,
        dwHighDateTime: (ticks >> 32) as u32,
    })
}

fn inspect_file_hash(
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

enum ScanProgress {
    Read(u64),
    FileDone,
}

fn inspect_with_read_progress(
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

fn check_cancel(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Relaxed) {
        Err(WinError::Cancelled)
    } else {
        Ok(())
    }
}

fn check_space(total: u64, available: u64) -> Result<()> {
    let needed = u128::from(total) * 105 / 100 + u128::from(16 * MIB);
    if u128::from(available) < needed {
        return Err(WinError::InsufficientSpace {
            needed: needed.try_into().unwrap_or(u64::MAX),
            available,
        });
    }
    Ok(())
}

fn timestamp() -> String {
    let mut time = SYSTEMTIME::default();
    unsafe { GetLocalTime(&mut time) };
    format!(
        "{:04}{:02}{:02}_{:02}{:02}{:02}",
        time.wYear, time.wMonth, time.wDay, time.wHour, time.wMinute, time.wSecond
    )
}

fn backup_name(label: &str, guid: &str) -> String {
    let clean: String = label
        .trim()
        .chars()
        .take(60)
        .map(|ch| {
            if ch.is_control() || r#"<>:"/\|?*"#.contains(ch) {
                '_'
            } else {
                ch
            }
        })
        .collect();
    let clean = clean.trim_matches(['.', ' ', '_']);
    if clean.is_empty() {
        guid.split('{')
            .next_back()
            .unwrap_or(guid)
            .chars()
            .filter(char::is_ascii_hexdigit)
            .take(8)
            .collect()
    } else {
        clean.to_owned()
    }
}

fn make_writable(path: &Path, mut permissions: Permissions) -> io::Result<()> {
    // On Windows this clears only FILE_ATTRIBUTE_READONLY.
    #[allow(clippy::permissions_set_readonly_false)]
    permissions.set_readonly(false);
    fs::set_permissions(path, permissions)
}

fn set_basic_attributes(file: &File, source: u32) -> io::Result<()> {
    let info = FILE_BASIC_INFO {
        FileAttributes: windows_attributes(source & PRESERVED_ATTRIBUTES),
        ..FILE_BASIC_INFO::default()
    };
    // Zero time fields leave the timestamps set on the same handle intact.
    ok(unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileBasicInfo,
            std::ptr::from_ref(&info).cast(),
            std::mem::size_of_val(&info) as u32,
        )
    })
}

fn windows_attributes(attributes: u32) -> u32 {
    if attributes == 0 {
        FILE_ATTRIBUTE_NORMAL
    } else {
        attributes
    }
}

struct RestoreMetadata {
    path: PathBuf,
    is_dir: bool,
    times: [Option<i64>; 3],
    attributes: Option<u32>,
}

impl RestoreMetadata {
    fn for_entry(
        path: &Path,
        source: &fs::Metadata,
        entry: Option<&BackupManifestEntry>,
    ) -> Option<Self> {
        let (mut times, mut attributes) = entry
            .map(|entry| {
                (
                    [entry.created_ns, entry.modified_ns, entry.accessed_ns],
                    entry.attributes,
                )
            })
            .unwrap_or_default();
        if attributes.is_none() && times == [None; 3] {
            // Older backups preserved these two fields on the copied file itself.
            if source.is_dir() {
                return None;
            }
            times[1] = filetime_to_unix_ns(source.last_write_time());
            attributes = Some(source.file_attributes() & PRESERVED_ATTRIBUTES);
        }
        Some(Self {
            path: path.to_owned(),
            is_dir: source.is_dir(),
            times,
            attributes,
        })
    }

    fn apply(&self, warnings: &mut Vec<RestoreMetadataWarning>) {
        let mut warn = |field: &str, reason: String| {
            warnings.push(RestoreMetadataWarning {
                path: self.path.clone(),
                field: field.into(),
                reason,
            });
        };
        let mut applied_times = [None; 3];
        if self.times.iter().any(Option::is_some) {
            let handle = OpenOptions::new()
                .access_mode(FILE_WRITE_ATTRIBUTES)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(&self.path);
            for (index, ns) in self.times.iter().copied().enumerate() {
                let Some(ns) = ns else { continue };
                let result = handle
                    .as_ref()
                    .map_err(ToString::to_string)
                    .and_then(|file| {
                        let time = unix_ns_to_filetime(ns).map_err(|error| error.to_string())?;
                        let mut fields = [ptr::null(); 3];
                        fields[index] = &time;
                        ok(unsafe {
                            // Windows takes creation, access, then last write time.
                            SetFileTime(file.as_raw_handle(), fields[0], fields[2], fields[1])
                        })
                        .map_err(|error| error.to_string())
                    });
                match result {
                    Ok(()) => applied_times[index] = Some(ns),
                    Err(reason) => warn(TIME_FIELDS[index], reason),
                }
            }
        }
        // Apply the attributes after timestamps so read-only is set last.
        let applied_attributes = self.attributes.and_then(|attributes| {
            let unsupported = attributes & !PRESERVED_ATTRIBUTES;
            if unsupported != 0 {
                warn(
                    "attributes",
                    format!("unsupported attribute bits: {unsupported:#x}"),
                );
            }
            let attributes = attributes & PRESERVED_ATTRIBUTES;
            let path = wide(&self.path);
            match ok(unsafe { SetFileAttributesW(path.as_ptr(), windows_attributes(attributes)) }) {
                Ok(()) => Some(attributes),
                Err(error) => {
                    warn("attributes", error.to_string());
                    None
                }
            }
        });
        // Some filesystems accept setters but round timestamps or ignore individual bits.
        let actual = fs::symlink_metadata(&self.path);
        for (index, expected) in applied_times.into_iter().enumerate() {
            if let Some(expected) = expected {
                match &actual {
                    Ok(meta) => {
                        let actual_ns = filetime_to_unix_ns(
                            [
                                meta.creation_time(),
                                meta.last_write_time(),
                                meta.last_access_time(),
                            ][index],
                        );
                        if actual_ns != Some(expected) {
                            warn(
                                TIME_FIELDS[index],
                                format!(
                                    "target did not retain {expected} ns (read back {actual_ns:?})"
                                ),
                            );
                        }
                    }
                    Err(error) => warn(
                        TIME_FIELDS[index],
                        format!("could not read back timestamp: {error}"),
                    ),
                }
            }
        }
        if let Some(expected) = applied_attributes {
            match actual {
                Ok(meta) => {
                    let actual = meta.file_attributes() & PRESERVED_ATTRIBUTES;
                    if actual != expected {
                        warn(
                            "attributes",
                            format!("target did not retain {expected:#x} (read back {actual:#x})"),
                        );
                    }
                }
                Err(error) => warn(
                    "attributes",
                    format!("could not read back attributes: {error}"),
                ),
            }
        }
    }
}

enum CopyEvent {
    Read(u64),
    Progress(BackupProgress),
}

fn copy_tree(
    source: &Path,
    destination: &Path,
    include_root_entry: impl Fn(&OsStr) -> bool,
    manifest: &BackupManifest,
    cancel: &AtomicBool,
    cleanup: &mut CopyCleanup,
    mut restore_metadata: Option<&mut Vec<RestoreMetadata>>,
    mut on_event: impl FnMut(CopyEvent),
) -> Result<UserDataCounts> {
    let mut progress = BackupProgress {
        total_files: manifest.file_count,
        total_bytes: manifest.total_bytes,
        ..Default::default()
    };
    let entries = match manifest.validate_verification_level_with_cancel(cancel)? {
        BackupVerificationLevel::ContentHashes => Some(manifest.validated_entries_by_path(cancel)?),
        BackupVerificationLevel::CountsOnly => None,
    };
    let mut buffer = vec![0; MIB as usize];
    on_event(CopyEvent::Progress(progress));
    visit(
        source,
        include_root_entry,
        cancel,
        true,
        |_| {},
        |item, metadata| {
            let source_path = item.path();
            let relative = source_path.strip_prefix(source).expect("entry under root");
            let target = destination.join(relative);
            let entry = if let Some(entries) = &entries {
                let relative = manifest_path(relative)?;
                entries
                    .get(&relative.to_ascii_lowercase())
                    .copied()
                    .filter(|entry| entry.relative_path == relative)
            } else {
                None
            };
            let mut created = || {
                cleanup.created(&target, metadata.is_dir());
                if let Some(pending) = &mut restore_metadata {
                    pending.extend(RestoreMetadata::for_entry(&target, metadata, entry));
                }
            };
            if metadata.is_dir() {
                fs::create_dir(&target)?;
                created();
                return Ok(());
            }
            let mut input = OpenOptions::new()
                .read(true)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                .open(&source_path)?;
            if metadata_key(&input.metadata()?) != metadata_key(metadata) {
                return Err(WinError::CommandFailed(format!(
                    "source file changed before copying: {}",
                    source_path.display()
                )));
            }
            let mut output = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&target)?;
            created();
            let mut digest = entries.as_ref().map(|_| Sha256::new());
            let before = progress.copied_bytes;
            loop {
                check_cancel(cancel)?;
                let count = input.read(&mut buffer)?;
                if count == 0 {
                    break;
                }
                on_event(CopyEvent::Read(count as u64));
                check_cancel(cancel)?;
                output.write_all(&buffer[..count])?;
                if let Some(digest) = &mut digest {
                    digest.update(&buffer[..count]);
                }
                progress.copied_bytes += count as u64;
                on_event(CopyEvent::Progress(progress));
            }
            if progress.copied_bytes - before != metadata.len()
                || metadata_key(&input.metadata()?) != metadata_key(metadata)
            {
                return Err(WinError::CommandFailed(format!(
                    "source file changed during copy: {}",
                    source_path.display()
                )));
            }
            if let Some(digest) = digest {
                if !entry.is_some_and(|entry| {
                    !entry.is_dir
                        && entry.size == metadata.len()
                        && entry
                            .sha256
                            .eq_ignore_ascii_case(&hex_digest(&digest.finalize()))
                }) {
                    return Err(WinError::CommandFailed(format!(
                        "copied file does not match the manifest: {}",
                        source_path.display()
                    )));
                }
            }
            if restore_metadata.is_none() {
                output.set_times(FileTimes::new().set_modified(metadata.modified()?))?;
                set_basic_attributes(&output, metadata.file_attributes())?;
            }
            output.sync_all()?;
            progress.copied_files += 1;
            on_event(CopyEvent::Progress(progress));
            check_cancel(cancel)?;
            Ok(())
        },
    )
}

#[derive(Default)]
struct CopyCleanup(Vec<(PathBuf, bool)>);

impl CopyCleanup {
    fn created(&mut self, path: &Path, directory: bool) {
        self.0.push((path.to_owned(), directory));
    }

    fn commit(mut self) {
        self.0.clear();
    }
}

impl Drop for CopyCleanup {
    fn drop(&mut self) {
        for (path, directory) in self.0.drain(..).rev() {
            if directory {
                let _ = fs::remove_dir(path);
            } else {
                if let Ok(meta) = fs::symlink_metadata(&path) {
                    if meta.permissions().readonly()
                        && meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
                    {
                        let _ = make_writable(&path, meta.permissions());
                    }
                }
                let _ = fs::remove_file(path);
            }
        }
    }
}

fn verify_manifest_entries(
    root: &Path,
    manifest: &BackupManifest,
    include_root_entry: impl Fn(&OsStr) -> bool,
    cancel: &AtomicBool,
    mut on_scan: impl FnMut(ScanProgress) -> Result<()>,
) -> Result<()> {
    let mut remaining = manifest.validated_entries_by_path(cancel)?;
    let mut buffer = vec![0; MIB as usize];
    let mismatch = || WinError::CommandFailed("data does not match the manifest".into());
    let counts = visit(
        root,
        include_root_entry,
        cancel,
        true,
        |_| {},
        |item, meta| {
            let path = item.path();
            let relative = manifest_path(path.strip_prefix(root).expect("entry under root"))?;
            let entry = remaining
                .remove(&relative.to_ascii_lowercase())
                .ok_or_else(mismatch)?;
            let size = if meta.is_dir() { 0 } else { meta.len() };
            if entry.relative_path != relative
                || entry.is_dir != meta.is_dir()
                || entry.size != size
            {
                return Err(mismatch());
            }
            if !meta.is_dir() {
                let digest =
                    inspect_file_hash(&path, metadata_key(meta), &mut buffer, cancel, |bytes| {
                        on_scan(ScanProgress::Read(bytes))
                    })?;
                if !entry.sha256.eq_ignore_ascii_case(&hex_digest(&digest)) {
                    return Err(WinError::CommandFailed(format!(
                        "file content does not match the manifest: {}",
                        path.display()
                    )));
                }
                on_scan(ScanProgress::FileDone)?;
            }
            Ok(())
        },
    )?;
    if !remaining.is_empty() || counts != manifest.user_data_counts() {
        return Err(mismatch());
    }
    check_cancel(cancel)
}

fn verify_backup_at(
    source: &Path,
    backup: &BackupManifest,
    require_content_hashes: bool,
    cancel: &AtomicBool,
) -> Result<BackupVerificationLevel> {
    let level = backup.validate_verification_level_with_cancel(cancel)?;
    match level {
        BackupVerificationLevel::ContentHashes => {
            verify_manifest_entries(source, backup, |_| true, cancel, |_| Ok(()))?;
        }
        BackupVerificationLevel::CountsOnly => {
            if require_content_hashes {
                return Err(WinError::CommandFailed(
                    "refusing automatic restore of counts-only legacy backup".into(),
                ));
            }
            if visit(source, |_| true, cancel, true, |_| {}, |_, _| Ok(()))?
                != backup.user_data_counts()
            {
                return Err(WinError::CommandFailed(
                    "backup data does not match the manifest".into(),
                ));
            }
        }
    }
    Ok(level)
}

pub fn verify_backup_contents(
    backup: &BackupManifest,
    cancel: &AtomicBool,
) -> Result<BackupVerificationLevel> {
    let _quiet = QuietVolumes::new()?;
    verify_backup_at(&backup.data_dir, backup, false, cancel)
}

/// Restore a backup into an existing directory. Each restored entry must be new.
pub fn restore_volume_data(
    backup: &BackupManifest,
    destination: &Path,
    cancel: &AtomicBool,
    on_progress: impl FnMut(BackupProgress),
) -> Result<()> {
    restore_volume_data_with_policy(backup, destination, false, cancel, on_progress).map(drop)
}

/// Restore a verified backup, optionally requiring content hashes, and report the level used.
pub fn restore_volume_data_with_policy(
    backup: &BackupManifest,
    destination: &Path,
    require_content_hashes: bool,
    cancel: &AtomicBool,
    on_progress: impl FnMut(BackupProgress),
) -> Result<BackupVerificationLevel> {
    restore_volume_data_with_report(
        backup,
        destination,
        require_content_hashes,
        cancel,
        on_progress,
    )
    .map(|report| report.verification_level)
}

/// Restore data and report metadata that could not be preserved after content verification.
pub fn restore_volume_data_with_report(
    backup: &BackupManifest,
    destination: &Path,
    require_content_hashes: bool,
    cancel: &AtomicBool,
    mut on_progress: impl FnMut(BackupProgress),
) -> Result<RestoreReport> {
    let _quiet = QuietVolumes::new()?;
    check_cancel(cancel)?;
    let source = fs::canonicalize(&backup.data_dir)?;
    let destination = fs::canonicalize(destination)?;
    if !destination.is_dir() || destination.starts_with(&source) || source.starts_with(&destination)
    {
        return Err(WinError::InvalidInput(
            "restore destination must be a directory separate from the backup".into(),
        ));
    }
    let expected = backup.user_data_counts();
    let level = verify_backup_at(&source, backup, require_content_hashes, cancel)?;
    check_space(expected.bytes, disk_space(&destination)?.1)?;
    let mut existing_entries = HashSet::new();
    if level == BackupVerificationLevel::ContentHashes {
        // Existing root entries are outside the restore. New subtrees must match in full.
        for entry in fs::read_dir(&destination)? {
            check_cancel(cancel)?;
            existing_entries.insert(entry?.file_name());
        }
    }
    let mut cleanup = CopyCleanup::default();
    let mut pending_metadata = Vec::new();
    let copied = copy_tree(
        &source,
        &destination,
        |_| true,
        backup,
        cancel,
        &mut cleanup,
        Some(&mut pending_metadata),
        |event| {
            if let CopyEvent::Progress(progress) = event {
                on_progress(progress);
            }
        },
    )?;
    if copied != expected {
        return Err(WinError::CommandFailed(
            "restored data does not match the manifest".into(),
        ));
    }
    if level == BackupVerificationLevel::ContentHashes {
        verify_manifest_entries(
            &destination,
            backup,
            |name| !existing_entries.contains(name),
            cancel,
            |_| Ok(()),
        )?;
    }
    check_cancel(cancel)?;
    let mut metadata_warnings = Vec::new();
    // Finish file metadata first, then restore each directory after its descendants.
    pending_metadata
        .sort_by_cached_key(|entry| Reverse((!entry.is_dir, entry.path.components().count())));
    for entry in pending_metadata {
        check_cancel(cancel)?;
        entry.apply(&mut metadata_warnings);
    }
    check_cancel(cancel)?;
    cleanup.commit();
    Ok(RestoreReport {
        verification_level: level,
        metadata_warnings,
    })
}

pub fn backup_volume_data<F>(
    source_root: &Path,
    volume_guid: &str,
    label: &str,
    backup_root: &Path,
    cancel: &AtomicBool,
    mut on_progress: F,
) -> Result<BackupManifest>
where
    F: FnMut(BackupProgress),
{
    backup_volume_data_inner(
        source_root,
        volume_guid,
        label,
        backup_root,
        cancel,
        None,
        BackupOptions::default(),
        BackupCallback::Copy(&mut on_progress),
    )
    .map(|report| report.manifest)
}

/// Match the approved review against the source snapshot used to build the backup manifest.
pub fn backup_reviewed_volume_data(
    source_root: &Path,
    volume_guid: &str,
    label: &str,
    backup_root: &Path,
    cancel: &AtomicBool,
    fingerprint: &str,
    mut on_progress: impl FnMut(BackupProgress),
) -> Result<BackupManifest> {
    backup_volume_data_inner(
        source_root,
        volume_guid,
        label,
        backup_root,
        cancel,
        Some(fingerprint),
        BackupOptions::default(),
        BackupCallback::Copy(&mut on_progress),
    )
    .map(|report| report.manifest)
}

/// Back up a volume and report progress throughout its scans, copy, and verification.
pub fn backup_volume_data_detailed<F>(
    source_root: &Path,
    volume_guid: &str,
    label: &str,
    backup_dir: &Path,
    options: BackupOptions,
    cancel: &AtomicBool,
    mut on_progress: F,
) -> Result<BackupPhaseReport>
where
    F: FnMut(BackupPhaseProgress),
{
    backup_volume_data_inner(
        source_root,
        volume_guid,
        label,
        backup_dir,
        cancel,
        None,
        options,
        BackupCallback::Detailed(&mut on_progress),
    )
}

/// Back up a previously reviewed volume with phase progress and metrics.
pub fn backup_reviewed_volume_data_detailed<F>(
    source_root: &Path,
    volume_guid: &str,
    label: &str,
    backup_dir: &Path,
    expected_fingerprint: &str,
    options: BackupOptions,
    cancel: &AtomicBool,
    mut on_progress: F,
) -> Result<BackupPhaseReport>
where
    F: FnMut(BackupPhaseProgress),
{
    backup_volume_data_inner(
        source_root,
        volume_guid,
        label,
        backup_dir,
        cancel,
        Some(expected_fingerprint),
        options,
        BackupCallback::Detailed(&mut on_progress),
    )
}

enum BackupCallback<'a> {
    Copy(&'a mut dyn FnMut(BackupProgress)),
    Detailed(&'a mut dyn FnMut(BackupPhaseProgress)),
}

struct BackupRun<'a> {
    callback: BackupCallback<'a>,
    started: Instant,
    phase_started: Instant,
    current: BackupPhaseMetrics,
    phases: Vec<BackupPhaseMetrics>,
    totals: UserDataCounts,
    source_read: u64,
    dest_read: u64,
}

impl<'a> BackupRun<'a> {
    fn new(callback: BackupCallback<'a>) -> Self {
        let started = Instant::now();
        Self {
            callback,
            started,
            phase_started: started,
            current: BackupPhaseMetrics::default(),
            phases: Vec::with_capacity(5),
            totals: UserDataCounts::default(),
            source_read: 0,
            dest_read: 0,
        }
    }

    fn emit(&mut self, phase: BackupPhase) -> u64 {
        let started = match phase {
            BackupPhase::Completed | BackupPhase::Cancelled => self.started,
            _ => self.phase_started,
        };
        let elapsed_ms = elapsed_ms(started);
        let BackupCallback::Detailed(callback) = &mut self.callback else {
            return elapsed_ms;
        };
        let (files_done, bytes_done) =
            if self.current.phase == BackupPhase::Completed || phase == BackupPhase::Completed {
                (self.totals.files, self.totals.bytes)
            } else if self.current.phase == BackupPhase::Copy {
                (self.current.files_processed, self.current.bytes_written)
            } else {
                (self.current.files_processed, self.current.bytes_read)
            };
        callback(BackupPhaseProgress {
            phase,
            files_done,
            files_total: self.totals.files,
            bytes_done,
            bytes_total: self.totals.bytes,
            phase_read_bytes: self.current.bytes_read,
            total_source_read_bytes: self.source_read,
            total_dest_read_bytes: self.dest_read,
            elapsed_ms,
            cancelled: phase == BackupPhase::Cancelled,
        });
        elapsed_ms
    }

    fn start_phase(&mut self, phase: BackupPhase, cancel: &AtomicBool) -> Result<()> {
        check_cancel(cancel)?;
        self.record_phase();
        self.current.phase = phase;
        self.emit(phase);
        check_cancel(cancel)
    }

    fn record_phase(&mut self) {
        self.current.elapsed_ms = elapsed_ms(self.phase_started);
        self.phases.push(std::mem::take(&mut self.current));
        self.phase_started = Instant::now();
    }

    fn read(&mut self, bytes: u64) {
        self.current.bytes_read += bytes;
        let total = if self.current.phase == BackupPhase::VerifyDestination {
            &mut self.dest_read
        } else {
            &mut self.source_read
        };
        *total = total.saturating_add(bytes);
    }

    fn scan(&mut self, progress: ScanProgress, cancel: &AtomicBool) -> Result<()> {
        match progress {
            ScanProgress::Read(bytes) => self.read(bytes),
            ScanProgress::FileDone => self.current.files_processed += 1,
        }
        self.emit(self.current.phase);
        check_cancel(cancel)
    }

    fn copy(&mut self, event: CopyEvent) {
        match event {
            CopyEvent::Read(bytes) => self.read(bytes),
            CopyEvent::Progress(progress) => {
                let advanced = self.current.files_processed != progress.copied_files
                    || self.current.bytes_written != progress.copied_bytes;
                self.current.files_processed = progress.copied_files;
                self.current.bytes_written = progress.copied_bytes;
                match &mut self.callback {
                    BackupCallback::Copy(callback) => callback(progress),
                    BackupCallback::Detailed(_) if advanced => {
                        self.emit(BackupPhase::Copy);
                    }
                    BackupCallback::Detailed(_) => {}
                }
            }
        }
    }

    fn complete(mut self, manifest: BackupManifest) -> BackupPhaseReport {
        self.record_phase();
        let total_elapsed_ms = self.emit(BackupPhase::Completed);
        BackupPhaseReport {
            manifest,
            phases: self.phases,
            total_source_read_bytes: self.source_read,
            total_dest_read_bytes: self.dest_read,
            total_elapsed_ms,
        }
    }

    fn error(&mut self, error: WinError, cancel: &AtomicBool) -> WinError {
        if matches!(error, WinError::Cancelled) || cancel.load(Ordering::Relaxed) {
            self.emit(BackupPhase::Cancelled);
            WinError::Cancelled
        } else {
            error
        }
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

fn backup_volume_data_inner(
    source_root: &Path,
    volume_guid: &str,
    label: &str,
    backup_root: &Path,
    cancel: &AtomicBool,
    fingerprint: Option<&str>,
    options: BackupOptions,
    callback: BackupCallback<'_>,
) -> Result<BackupPhaseReport> {
    let mut run = BackupRun::new(callback);
    run.emit(BackupPhase::PreInspect);
    let _quiet = check_cancel(cancel)
        .and_then(|()| QuietVolumes::new())
        .map_err(|error| run.error(error, cancel))?;
    let mut cleanup = CopyCleanup::default();
    let result = perform_backup(
        source_root,
        volume_guid,
        label,
        backup_root,
        cancel,
        fingerprint,
        options,
        &mut run,
        &mut cleanup,
    );
    match result {
        Ok(manifest) => {
            cleanup.commit();
            Ok(run.complete(manifest))
        }
        Err(error) => Err(run.error(error, cancel)),
    }
}

fn perform_backup(
    source_root: &Path,
    volume_guid: &str,
    label: &str,
    backup_root: &Path,
    cancel: &AtomicBool,
    fingerprint: Option<&str>,
    options: BackupOptions,
    run: &mut BackupRun<'_>,
    cleanup: &mut CopyCleanup,
) -> Result<BackupManifest> {
    check_cancel(cancel)?;
    let source = fs::canonicalize(source_root)?;
    let ancestor = existing_ancestor(backup_root)?;
    let canonical_ancestor = fs::canonicalize(&ancestor)?;
    let source_volume = source_root
        .to_str()
        .and_then(canonical_guid)
        .or_else(|| mount_point_volume_guid(source_root).ok())
        .or_else(|| containing_volume_guid(&source).ok());
    if canonical_ancestor.starts_with(&source)
        || match source_volume {
            Some(guid) => {
                containing_volume_guid(&canonical_ancestor)?.eq_ignore_ascii_case(&guid)
                    || containing_volume_guid(&ancestor)?.eq_ignore_ascii_case(&guid)
            }
            None => false,
        }
    {
        return Err(WinError::InvalidInput(
            "backup destination is on the source volume or inside the source folder".into(),
        ));
    }
    let mut reviewed = Review::new(ReviewMode::Full);
    let source_report = inspect_with_read_progress(
        &source,
        cancel,
        Some(&mut reviewed),
        |_| {},
        |progress| run.scan(progress, cancel),
    )?;
    let expected = source_report.user_data_counts();
    run.totals = expected;
    run.emit(BackupPhase::PreInspect);
    check_cancel(cancel)?;
    if let Some(fingerprint) = fingerprint {
        let matches = if ReviewMode::for_fingerprint(fingerprint) == ReviewMode::Quick {
            reviewed.fingerprint(ReviewMode::Quick, cancel)? == fingerprint
        } else {
            source_report.matches_fingerprint(fingerprint)
        };
        if !matches || source_report.has_usbpool_dir {
            return Err(WinError::CommandFailed(
                "source files changed after inspection or contain pool storage".into(),
            ));
        }
    }
    check_space(expected.bytes, disk_space(&canonical_ancestor)?.1)?;
    let mut entries = Vec::with_capacity(reviewed.entries.len());
    for entry in reviewed.entries {
        check_cancel(cancel)?;
        let (size, sha256) = if entry.directory {
            (0, String::new())
        } else {
            (
                entry.metadata[0],
                hex_digest(&entry.digest.expect("backup requires a full review")),
            )
        };
        entries.push(BackupManifestEntry {
            relative_path: manifest_path(&entry.relative)?,
            is_dir: entry.directory,
            size,
            sha256,
            attributes: Some(entry.metadata[3] as u32 & PRESERVED_ATTRIBUTES),
            created_ns: filetime_to_unix_ns(entry.metadata[1]),
            modified_ns: filetime_to_unix_ns(entry.metadata[2]),
            accessed_ns: filetime_to_unix_ns(entry.last_access_time),
        });
    }
    entries.sort_unstable_by(|a, b| a.relative_path.cmp(&b.relative_path));
    let backup_root = std::path::absolute(backup_root)?;
    let created_at = timestamp();
    let basename = format!("{created_at}_{}", backup_name(label, volume_guid));
    fs::create_dir_all(&backup_root)?;
    let mut backup_dir = backup_root.join(&basename);
    for suffix in 1.. {
        check_cancel(cancel)?;
        match fs::create_dir(&backup_dir) {
            Ok(()) => break,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                backup_dir = backup_root.join(format!("{basename}_{suffix}"));
            }
            Err(error) => return Err(error.into()),
        }
    }

    let data_dir = backup_dir.join("data");
    cleanup.created(&backup_dir, true);
    fs::create_dir(&data_dir)?;
    cleanup.created(&data_dir, true);
    let manifest = BackupManifest {
        source_root: source.clone(),
        volume_guid: volume_guid.into(),
        label: label.into(),
        backup_dir: backup_dir.clone(),
        data_dir,
        created_at,
        file_count: expected.files,
        dir_count: expected.dirs,
        total_bytes: expected.bytes,
        manifest_version: Some(CURRENT_MANIFEST_VERSION),
        required_verification: Some(BackupVerificationLevel::ContentHashes),
        source_fingerprint: Some(source_report.fingerprint.clone()),
        entries,
    };
    run.start_phase(BackupPhase::Copy, cancel)?;
    let copied = copy_tree(
        &source,
        &manifest.data_dir,
        is_user_entry,
        &manifest,
        cancel,
        cleanup,
        None,
        |event| run.copy(event),
    )?;
    if copied != expected {
        return Err(WinError::CommandFailed(
            "backup file count or byte count did not match the source".into(),
        ));
    }
    run.start_phase(BackupPhase::VerifyDestination, cancel)?;
    verify_manifest_entries(
        &manifest.data_dir,
        &manifest,
        |_| true,
        cancel,
        |progress| run.scan(progress, cancel),
    )?;
    if !options.immutable_snapshot {
        run.start_phase(BackupPhase::VerifySource, cancel)?;
        let rechecked = inspect_with_read_progress(
            &source,
            cancel,
            Some(&mut Review::new(ReviewMode::Full)),
            |_| {},
            |progress| run.scan(progress, cancel),
        )?;
        if rechecked.fingerprint != source_report.fingerprint {
            return Err(WinError::CommandFailed(
                "source files changed during backup".into(),
            ));
        }
    }
    check_cancel(cancel)?;
    // Include publication time in the completion metrics, and emit only after the manifest is durable.
    run.record_phase();
    run.current.phase = BackupPhase::Completed;
    let manifest_path = backup_dir.join("backup_manifest.json");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&manifest_path)?;
    cleanup.created(&manifest_path, false);
    let mut writer = io::BufWriter::new(ManifestWriter {
        file: &mut file,
        cancel,
    });
    serde_json::to_writer_pretty(&mut writer, &manifest)?;
    writer.flush()?;
    drop(writer);
    check_cancel(cancel)?;
    file.sync_all()?;
    check_cancel(cancel)?;
    Ok(manifest)
}

struct ManifestWriter<'a> {
    file: &'a mut File,
    cancel: &'a AtomicBool,
}

impl Write for ManifestWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        check_cancel(self.cancel).map_err(io::Error::other)?;
        self.file.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        check_cancel(self.cancel).map_err(io::Error::other)?;
        self.file.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clear_requires_reviewed_content_and_only_removes_user_entries() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let folder = root.join("documents");
        let system_folder = root.join("System Volume Information");
        fs::create_dir(&folder).unwrap();
        fs::create_dir(&system_folder).unwrap();
        let file = folder.join("note.txt");
        fs::write(&file, b"before").unwrap();
        let initial = inspect_reviewed_data(root, &AtomicBool::new(false)).unwrap();
        let modified = fs::metadata(&file).unwrap().modified().unwrap();
        fs::write(&file, b"edited").unwrap();
        OpenOptions::new()
            .write(true)
            .open(&file)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(modified))
            .unwrap();

        assert!(clear_user_data(root, &initial.fingerprint).is_err());
        assert_eq!(fs::read(&file).unwrap(), b"edited");
        let reviewed = inspect_reviewed_data(root, &AtomicBool::new(false)).unwrap();
        let mut permissions = fs::metadata(&file).unwrap().permissions();
        permissions.set_readonly(true);
        fs::set_permissions(&file, permissions).unwrap();
        assert!(clear_user_data(root, &reviewed.fingerprint).is_err());
        let reviewed = inspect_reviewed_data(root, &AtomicBool::new(false)).unwrap();
        clear_user_data(root, &reviewed.fingerprint).unwrap();
        assert!(!folder.exists());
        assert!(system_folder.is_dir());
    }

    #[test]
    fn storage_path_guard_rejects_a_target_on_the_host_disk() {
        use crate::volumes::{ensure_storage_paths_outside, resolve_volume};

        let temp = tempfile::tempdir().unwrap();
        let absent_path = temp.path().join("future-backup");
        let guid = containing_volume_guid(temp.path()).unwrap();
        let mut volume = resolve_volume(&guid).unwrap();
        ensure_storage_paths_outside(&[], std::slice::from_ref(&absent_path)).unwrap();
        assert!(ensure_storage_paths_outside(
            std::slice::from_ref(&volume),
            std::slice::from_ref(&absent_path)
        )
        .is_err());
        if volume.disk_number.is_some() {
            volume.volume_guid = "different-partition".into();
            assert!(ensure_storage_paths_outside(&[volume], &[absent_path]).is_err());
        }
    }

    #[test]
    fn reserve_includes_five_percent_and_sixteen_mib() {
        let expected = 16 * MIB + 105;
        assert!(matches!(
            check_space(100, expected - 1),
            Err(WinError::InsufficientSpace { needed, available })
                if needed == expected && available == expected - 1
        ));
        check_space(100, expected).unwrap();
        assert!(matches!(
            check_space(u64::MAX, u64::MAX),
            Err(WinError::InsufficientSpace { .. })
        ));
    }

    #[test]
    fn quick_review_tracks_large_file_metadata_without_opening_contents() {
        // Quick review must stay usable when another handle denies read sharing, proving it
        // relies on directory metadata instead of opening the file for content hashing.
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let file = root.join("large.bin");
        let large_contents = vec![0x5a; 8 * MIB as usize];
        fs::write(&file, &large_contents).unwrap();
        let cancel = AtomicBool::new(false);

        let reviewed = inspect_quick_reviewed_data(root, &cancel).unwrap();
        assert!(reviewed.fingerprint.starts_with("quick:"));
        assert_eq!(reviewed.user_total_bytes, large_contents.len() as u64);

        let exclusive = OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&file)
            .unwrap();
        let while_exclusive = inspect_quick_reviewed_data(root, &cancel).unwrap();
        assert_eq!(while_exclusive.fingerprint, reviewed.fingerprint);
        assert!(inspect_reviewed_data(root, &cancel).is_err());
        drop(exclusive);

        OpenOptions::new()
            .append(true)
            .open(&file)
            .unwrap()
            .write_all(b"x")
            .unwrap();
        let changed = inspect_quick_reviewed_data(root, &cancel).unwrap();
        assert_ne!(changed.fingerprint, reviewed.fingerprint);
        assert_eq!(changed.user_total_bytes, large_contents.len() as u64 + 1);
    }
}
