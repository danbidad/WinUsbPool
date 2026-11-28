#![cfg(windows)]

use std::{
    fs,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use tempfile::tempdir;
use usbpool_win::{
    admin::{AdminBatchRequest, AdminBatchResponse, AdminOp, AdminOpResult},
    backup::{backup_volume_data, inspect_existing_data, BackupManifest, UserDataCounts},
    mount_ops::{format_volume_exfat, mount_volume_to_folder, restore_volume_drive_letter},
    protection::apply_protection,
    volumes::{mount_point_volume_guid, verify_ntfs_mount_root},
    WinError,
};

const GUID: &str = r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\";

#[test]
fn detects_only_user_entries_and_limits_samples() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    for system in ["System Volume Information", "$RECYCLE.BIN", ".usbpool"] {
        let folder = root.join(system);
        fs::create_dir(&folder).unwrap();
        fs::write(folder.join("internal"), b"ignore").unwrap();
    }
    let report = inspect_existing_data(root).unwrap();
    assert!(report.has_usbpool_dir);
    assert!(!report.has_user_data);

    fs::create_dir_all(root.join("photos/.usbpool")).unwrap();
    for number in 0..24 {
        fs::write(root.join("photos").join(format!("{number}.bin")), b"abc").unwrap();
    }
    fs::write(root.join("photos/.usbpool/user"), b"user").unwrap();
    let report = inspect_existing_data(root).unwrap();
    assert_eq!(
        report.user_data_counts(),
        UserDataCounts {
            files: 25,
            dirs: 2,
            bytes: 76
        }
    );
    assert!(report.has_user_data);
    assert_eq!(report.sample_entries.len(), 20);
    assert!(report
        .sample_entries
        .iter()
        .all(|entry| entry.starts_with("photos")));
}

#[test]
fn backup_copies_empty_folders_and_multichunk_files_and_writes_manifest() {
    let temp = tempdir().unwrap();
    let source = temp.path().join("source");
    let dest = temp.path().join("backups");
    fs::create_dir_all(source.join("empty")).unwrap();
    fs::create_dir(source.join(".usbpool")).unwrap();
    let bytes = vec![0xa5; 2 * 1024 * 1024 + 1];
    fs::write(source.join("backup_manifest.json"), &bytes).unwrap();
    let mut progress = Vec::new();
    let manifest = backup_volume_data(
        &source,
        GUID,
        "usb:pool",
        &dest,
        &AtomicBool::new(false),
        |state| progress.push(state),
    )
    .unwrap();

    let stored: BackupManifest = serde_json::from_slice(
        &fs::read(manifest.backup_dir.join("backup_manifest.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(stored.volume_guid, GUID);
    assert_eq!(stored.file_count, 1);
    assert_eq!(stored.dir_count, 1);
    assert_eq!(stored.total_bytes, bytes.len() as u64);
    assert!(stored
        .backup_dir
        .file_name()
        .unwrap()
        .to_string_lossy()
        .ends_with("_usb_pool"));
    assert_eq!(
        fs::read(stored.data_dir.join("backup_manifest.json")).unwrap(),
        bytes
    );
    assert!(stored.data_dir.join("empty").is_dir());
    assert!(!stored.data_dir.join(".usbpool").exists());
    assert_eq!(progress.first().unwrap().copied_bytes, 0);
    assert_eq!(progress.last().unwrap().copied_bytes, stored.total_bytes);
    assert_eq!(progress.last().unwrap().copied_files, 1);
}

#[test]
fn cancellation_removes_partial_backup_and_refuses_nested_destination() {
    let temp = tempdir().unwrap();
    let source = temp.path().join("source");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("file"), vec![42; 2 * 1024 * 1024]).unwrap();
    let nested = source.join("nested");
    assert!(matches!(
        backup_volume_data(
            &source,
            GUID,
            "test",
            &nested,
            &AtomicBool::new(false),
            |_| {}
        ),
        Err(WinError::InvalidInput(_))
    ));
    assert!(!nested.exists());
    let dest = temp.path().join("backups");
    let cancel = AtomicBool::new(false);
    let cancelled = backup_volume_data(&source, GUID, "test", &dest, &cancel, |p| {
        if p.copied_bytes > 0 {
            cancel.store(true, Ordering::Relaxed);
        }
    });
    assert!(matches!(cancelled, Err(WinError::Cancelled)));
    assert_eq!(fs::read_dir(dest).unwrap().count(), 0);
}

#[test]
fn ntfs_verification_uses_existing_parent_without_creating_directories() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("missing").join("child");
    verify_ntfs_mount_root(&path).unwrap();
    assert!(!path.exists());
    assert!(mount_point_volume_guid(temp.path()).is_err());
}

#[test]
fn unsafe_volume_is_denied_before_a_mount_or_format_is_attempted() {
    let temp = tempdir().unwrap();
    let folder = temp.path().join("never-created");
    assert!(matches!(
        mount_volume_to_folder(GUID, &folder),
        Err(WinError::ProtectedVolume(_))
    ));
    assert!(!folder.exists());
    assert!(matches!(
        restore_volume_drive_letter(GUID, Some('Z'), temp.path()),
        Err(WinError::ProtectedVolume(_))
    ));
    assert!(matches!(
        format_volume_exfat(GUID, "label", 131_072),
        Err(WinError::ProtectedVolume(_))
    ));
}

#[test]
fn rejects_drive_root_before_changing_protection() {
    let temp = tempdir().unwrap();
    let drive_root = temp.path().ancestors().last().unwrap();
    let pending = temp.path().join("not-created");
    assert!(matches!(
        apply_protection(&[pending.clone(), drive_root.to_owned()]),
        Err(WinError::InvalidInput(_))
    ));
    assert!(!pending.exists());
}

#[test]
fn admin_batch_request_and_response_survive_json_round_trip() {
    let request = AdminBatchRequest {
        operations: vec![
            AdminOp::MountToFolder {
                volume_guid: GUID.into(),
                folder: Path::new(r"C:\Pool\Usb 1").into(),
            },
            AdminOp::RestoreDriveLetter {
                volume_guid: GUID.into(),
                preferred_letter: Some('W'),
                managed_mount_root: Path::new(r"C:\Pool").into(),
            },
            AdminOp::FormatExfat {
                volume_guid: GUID.into(),
                label: "USB".into(),
                cluster_bytes: 131_072,
                expected_data: Some(UserDataCounts::default()),
            },
            AdminOp::ApplyProtection {
                backend_paths: vec![Path::new(r"C:\pool\meta").into()],
            },
            AdminOp::InspectProtection {
                backend_paths: Vec::new(),
            },
        ],
    };
    let encoded = serde_json::to_value(request).unwrap();
    let decoded: AdminBatchRequest = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
    let response = AdminBatchResponse {
        results: vec![
            AdminOpResult::RestoreDriveLetter('E'),
            AdminOpResult::Error("test".into()),
        ],
    };
    let encoded = serde_json::to_value(response).unwrap();
    let decoded: AdminBatchResponse = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
}
