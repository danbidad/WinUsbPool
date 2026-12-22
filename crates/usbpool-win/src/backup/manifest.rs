use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};
use windows_sys::Win32::Foundation::FILETIME;

use crate::{Result, WinError};

use super::verify::check_cancel;

const UNIX_EPOCH_FILETIME: i128 = 116_444_736_000_000_000;
pub(super) const TIME_FIELDS: [&str; 3] = ["created_ns", "modified_ns", "accessed_ns"];
pub const CURRENT_MANIFEST_VERSION: u32 = 2;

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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserDataCounts {
    pub files: u64,
    pub dirs: u64,
    pub bytes: u64,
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

    pub(super) fn validate_verification_level_with_cancel(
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

    pub(super) fn validated_entries_by_path(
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

pub(super) fn manifest_path(relative: &Path) -> Result<String> {
    let path = relative.to_str().ok_or_else(|| {
        WinError::InvalidInput(format!(
            "backup path is not valid Unicode: {}",
            relative.display()
        ))
    })?;
    Ok(path.replace('\\', "/"))
}

pub(super) fn filetime_to_unix_ns(ticks: u64) -> Option<i64> {
    ((i128::from(ticks) - UNIX_EPOCH_FILETIME) * 100)
        .try_into()
        .ok()
}

pub(super) fn unix_ns_to_filetime(ns: i64) -> io::Result<FILETIME> {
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

pub(super) struct ManifestWriter<'a> {
    pub(super) file: &'a mut File,
    pub(super) cancel: &'a AtomicBool,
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
