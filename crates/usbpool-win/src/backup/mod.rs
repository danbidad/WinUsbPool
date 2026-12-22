use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[cfg(test)]
use copy::{check_space, MIB};

mod copy;
mod inspect;
mod manifest;
mod verify;

pub use copy::{
    backup_reviewed_volume_data, backup_reviewed_volume_data_detailed, backup_volume_data,
    backup_volume_data_detailed, restore_volume_data, restore_volume_data_with_policy,
    restore_volume_data_with_report, BackupOptions, BackupPhase, BackupPhaseMetrics,
    BackupPhaseProgress, BackupPhaseReport, BackupProgress,
};
pub(crate) use inspect::clear_user_data;
pub use inspect::{
    inspect_data_for_fingerprint, inspect_data_for_fingerprint_with_progress,
    inspect_existing_data, inspect_existing_data_with_progress, inspect_quick_reviewed_data,
    inspect_quick_reviewed_data_with_progress, inspect_quick_reviewed_disk_volume,
    inspect_quick_reviewed_disk_volume_with_progress, inspect_reviewed_data,
    inspect_reviewed_data_with_progress, inspect_reviewed_disk_volume,
    inspect_reviewed_disk_volume_with_progress, remove_orphan_usbpool_dir, ExistingDataReport,
    InspectProgress,
};
pub use manifest::{
    BackupManifest, BackupManifestEntry, BackupVerificationLevel, UserDataCounts,
    CURRENT_MANIFEST_VERSION,
};
pub use verify::verify_backup_contents;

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{volumes::containing_volume_guid, WinError};
    use std::{
        fs::{self, OpenOptions},
        io::Write,
        os::windows::fs::OpenOptionsExt,
        sync::atomic::AtomicBool,
    };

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
