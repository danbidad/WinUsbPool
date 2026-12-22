use std::{
    ffi::OsStr,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use crate::{win::QuietVolumes, Result, WinError};

use super::{
    copy::MIB,
    inspect::{hex_digest, inspect_file_hash, metadata_key, visit, ScanProgress},
    manifest::{manifest_path, BackupManifest, BackupVerificationLevel},
};

pub(super) fn check_cancel(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Relaxed) {
        Err(WinError::Cancelled)
    } else {
        Ok(())
    }
}

pub(super) fn verify_manifest_entries(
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

pub(super) fn verify_backup_at(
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
