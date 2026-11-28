use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::windows::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use serde::{Deserialize, Serialize};
use windows_sys::Win32::{
    Foundation::SYSTEMTIME,
    Storage::FileSystem::{FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT},
    System::SystemInformation::GetLocalTime,
};

use crate::{
    volumes::{canonical_guid, containing_volume_guid, disk_space, mount_point_volume_guid},
    win::{existing_ancestor, QuietVolumes},
    Result, WinError,
};

const MIB: u64 = 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExistingDataReport {
    pub root: PathBuf,
    pub user_file_count: u64,
    pub user_dir_count: u64,
    pub user_total_bytes: u64,
    pub sample_entries: Vec<String>,
    pub has_usbpool_dir: bool,
    pub has_user_data: bool,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct BackupProgress {
    pub copied_files: u64,
    pub total_files: u64,
    pub copied_bytes: u64,
    pub total_bytes: u64,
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
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserDataCounts {
    pub files: u64,
    pub dirs: u64,
    pub bytes: u64,
}

impl ExistingDataReport {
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
}

fn visit(
    root: &Path,
    skip_system_entries: bool,
    cancel: &AtomicBool,
    reject_reparse_points: bool,
    mut entry: impl FnMut(&fs::DirEntry, &fs::Metadata) -> Result<()>,
) -> Result<UserDataCounts> {
    let mut pending = vec![root.to_owned()];
    let mut counts = UserDataCounts::default();
    while let Some(dir) = pending.pop() {
        check_cancel(cancel)?;
        for item in fs::read_dir(&dir)? {
            check_cancel(cancel)?;
            let item = item?;
            if skip_system_entries
                && dir == root
                && ["System Volume Information", "$RECYCLE.BIN", ".usbpool"]
                    .iter()
                    .any(|name| item.file_name().eq_ignore_ascii_case(name))
            {
                continue;
            }
            let metadata = item.metadata()?;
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
        }
    }
    Ok(counts)
}

pub fn inspect_existing_data(volume_root: &Path) -> Result<ExistingDataReport> {
    let _quiet = QuietVolumes::new()?;
    inspect(volume_root, &AtomicBool::new(false))
}

fn inspect(root: &Path, cancel: &AtomicBool) -> Result<ExistingDataReport> {
    let mut samples = Vec::new();
    let counts = visit(root, true, cancel, false, |item, _| {
        if samples.len() < 20 {
            samples.push(
                item.path()
                    .strip_prefix(root)
                    .expect("entry under root")
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        Ok(())
    })?;
    Ok(ExistingDataReport {
        root: root.to_owned(),
        user_file_count: counts.files,
        user_dir_count: counts.dirs,
        user_total_bytes: counts.bytes,
        sample_entries: samples,
        has_usbpool_dir: root.join(".usbpool").is_dir(),
        has_user_data: counts.files != 0 || counts.dirs != 0,
    })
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
    let _quiet = QuietVolumes::new()?;
    check_cancel(cancel)?;
    let source = fs::canonicalize(source_root)?;
    let ancestor = existing_ancestor(backup_root)?;
    let canonical_ancestor = fs::canonicalize(&ancestor)?;
    let source_volume = source_root
        .to_str()
        .and_then(canonical_guid)
        .or_else(|| mount_point_volume_guid(source_root).ok());
    if canonical_ancestor.starts_with(&source)
        || match source_volume {
            Some(guid) => containing_volume_guid(&ancestor)?.eq_ignore_ascii_case(&guid),
            None => false,
        }
    {
        return Err(WinError::InvalidInput(
            "backup destination is on the source volume or inside the source folder".into(),
        ));
    }
    let expected = inspect(&source, cancel)?;
    check_space(expected.user_total_bytes, disk_space(&ancestor)?.1)?;
    let backup_root = std::path::absolute(backup_root)?;
    let created_at = timestamp();
    let basename = format!("{created_at}_{}", backup_name(label, volume_guid));
    fs::create_dir_all(&backup_root)?;
    let mut backup_dir = backup_root.join(&basename);
    for suffix in 1.. {
        match fs::create_dir(&backup_dir) {
            Ok(()) => break,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                backup_dir = backup_root.join(format!("{basename}_{suffix}"));
            }
            Err(error) => return Err(error.into()),
        }
    }

    let data_dir = backup_dir.join("data");
    let result = (|| {
        fs::create_dir(&data_dir)?;
        let mut progress = BackupProgress {
            total_files: expected.user_file_count,
            total_bytes: expected.user_total_bytes,
            ..Default::default()
        };
        let mut buffer = vec![0; MIB as usize];
        on_progress(progress);
        let copied = visit(&source, true, cancel, true, |item, metadata| {
            let item_path = item.path();
            let destination =
                data_dir.join(item_path.strip_prefix(&source).expect("entry under root"));
            if metadata.is_dir() {
                fs::create_dir(destination)?;
                return Ok(());
            }
            let mut input = OpenOptions::new()
                .read(true)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                .open(&item_path)?;
            if input.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(WinError::InvalidInput(format!(
                    "source became a reparse point: {}",
                    item_path.display()
                )));
            }
            let mut output = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(destination)?;
            let before = progress.copied_bytes;
            loop {
                check_cancel(cancel)?;
                let count = input.read(&mut buffer)?;
                if count == 0 {
                    break;
                }
                output.write_all(&buffer[..count])?;
                progress.copied_bytes += count as u64;
                on_progress(progress);
            }
            output.sync_all()?;
            if progress.copied_bytes - before != metadata.len()
                || input.metadata()?.last_write_time() != metadata.last_write_time()
            {
                return Err(WinError::CommandFailed(format!(
                    "source file changed during backup: {}",
                    item_path.display()
                )));
            }
            progress.copied_files += 1;
            on_progress(progress);
            Ok(())
        })?;
        let expected = expected.user_data_counts();
        if copied != expected
            || visit(&data_dir, false, cancel, true, |_, _| Ok(()))? != expected
            || visit(&source, true, cancel, true, |_, _| Ok(()))? != expected
        {
            return Err(WinError::CommandFailed(
                "backup file count or byte count did not match the source".into(),
            ));
        }
        check_cancel(cancel)?;
        let manifest = BackupManifest {
            source_root: source,
            volume_guid: volume_guid.into(),
            label: label.into(),
            backup_dir: backup_dir.clone(),
            data_dir,
            created_at,
            file_count: copied.files,
            dir_count: copied.dirs,
            total_bytes: copied.bytes,
        };
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(backup_dir.join("backup_manifest.json"))?;
        serde_json::to_writer_pretty(&mut file, &manifest)?;
        file.sync_all()?;
        Ok(manifest)
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&backup_dir);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
