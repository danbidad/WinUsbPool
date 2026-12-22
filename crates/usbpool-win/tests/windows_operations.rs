#![cfg(windows)]

use std::{
    fs::{self, OpenOptions},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use tempfile::tempdir;
#[path = "phase3b/windows_test_support.rs"]
mod windows_test_support;
use usbpool_win::{
    admin::{AdminBatchRequest, AdminBatchResponse, AdminOp, AdminOpResult},
    backup::{
        backup_volume_data, inspect_existing_data, inspect_reviewed_data, restore_volume_data,
        restore_volume_data_with_policy, verify_backup_contents, BackupManifest,
        BackupVerificationLevel, UserDataCounts, CURRENT_MANIFEST_VERSION,
    },
    mount_ops::{
        format_volume_ntfs, mount_volume_to_folder, restore_volume_drive_letter,
        validate_ntfs_format, verify_volume_before_format, DEFAULT_NTFS_CLUSTER_BYTES,
    },
    protection::apply_protection,
    volumes::{mount_point_volume_guid, verify_ntfs_mount_root},
    WinError,
};
use windows_test_support::{create_junction, cross_volume_dirs, CROSS_VOLUME_REQUIREMENT};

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
    assert!(!report.has_pool_manifest);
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
fn remove_orphan_usbpool_dir_protects_superblock() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    let usbpool_dir = root.join(".usbpool");
    fs::create_dir(&usbpool_dir).unwrap();
    fs::write(usbpool_dir.join("partial"), b"tmp").unwrap();

    let report = inspect_existing_data(root).unwrap();
    assert!(report.has_usbpool_dir);
    assert!(!report.has_pool_manifest);

    usbpool_win::backup::remove_orphan_usbpool_dir(root).unwrap();
    assert!(!usbpool_dir.exists());

    fs::create_dir(&usbpool_dir).unwrap();
    fs::write(usbpool_dir.join(usbpool_core::v6::SUPERBLOCK_FILE), b"{}").unwrap();

    let report = inspect_existing_data(root).unwrap();
    assert!(report.has_usbpool_dir);
    assert!(report.has_pool_manifest);

    let err = usbpool_win::backup::remove_orphan_usbpool_dir(root).unwrap_err();
    assert!(matches!(err, WinError::ProtectedVolume(_)));
    assert!(usbpool_dir.exists());
}

#[test]
fn backup_copies_empty_folders_and_multichunk_files_and_writes_manifest() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
    let dest = temp.backup.path().join("backups");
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
fn format_review_rejects_same_size_source_content_change() {
    let temp = tempdir().unwrap();
    let source = temp.path().join("source");
    fs::create_dir(&source).unwrap();
    let file = source.join("payload.bin");
    fs::write(&file, b"before").unwrap();
    let reviewed = inspect_reviewed_data(&source, &AtomicBool::new(false)).unwrap();
    let original_modified = fs::metadata(&file).unwrap().modified().unwrap();
    assert_eq!(fs::metadata(&file).unwrap().len(), 6);

    fs::write(&file, b"after!").unwrap();
    OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(original_modified))
        .unwrap();

    assert_eq!(fs::metadata(&file).unwrap().len(), 6);
    assert_eq!(
        inspect_existing_data(&source).unwrap().user_data_counts(),
        reviewed.user_data_counts()
    );
    assert!(verify_volume_before_format(
        &source,
        Some(reviewed.user_data_counts()),
        Some(&reviewed.fingerprint),
    )
    .is_err());
}

#[test]
fn format_review_protects_both_superblock_locations_even_if_corrupt() {
    for nested in [true, false] {
        let temp = tempdir().unwrap();
        let source = temp.path();
        let pool = if nested {
            source.join(".usbpool")
        } else {
            source.to_path_buf()
        };
        fs::create_dir_all(&pool).unwrap();
        let marker = pool.join(usbpool_core::v6::SUPERBLOCK_FILE);
        fs::write(&marker, b"invalid superblock").unwrap();
        let reviewed = inspect_reviewed_data(source, &AtomicBool::new(false)).unwrap();
        assert!(reviewed.has_pool_manifest);
        assert!(matches!(
            verify_volume_before_format(source, None, Some(&reviewed.fingerprint)),
            Err(WinError::ProtectedVolume(_))
        ));
        assert!(marker.exists());
    }
}

#[test]
fn format_review_requires_a_nonempty_fingerprint() {
    // An empty or omitted review token cannot authorize a destructive format operation.
    let temp = tempdir().unwrap();
    fs::write(temp.path().join("payload.bin"), b"reviewed data").unwrap();

    for fingerprint in [None, Some("")] {
        assert!(matches!(
            verify_volume_before_format(temp.path(), None, fingerprint),
            Err(WinError::InvalidInput(_))
        ));
    }
}

#[test]
fn backup_content_verification_rejects_same_size_change() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
    let backup_root = temp.backup.path().join("backups");
    fs::create_dir(&source).unwrap();
    let source_file = source.join("payload.bin");
    fs::write(&source_file, b"before").unwrap();
    let manifest = backup_volume_data(
        &source,
        GUID,
        "same-size-change",
        &backup_root,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    let backup_file = manifest.data_dir.join("payload.bin");
    let original_modified = fs::metadata(&backup_file).unwrap().modified().unwrap();
    assert_eq!(
        verify_backup_contents(&manifest, &AtomicBool::new(false)).unwrap(),
        BackupVerificationLevel::ContentHashes
    );

    fs::write(&backup_file, b"after!").unwrap();
    OpenOptions::new()
        .write(true)
        .open(&backup_file)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(original_modified))
        .unwrap();

    assert!(verify_backup_contents(&manifest, &AtomicBool::new(false)).is_err());
}

#[test]
fn restore_rejects_same_size_modified_backup_before_copying() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
    let backup_root = temp.backup.path().join("backups");
    let restored = temp.source.path().join("restored");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&restored).unwrap();
    fs::write(source.join("payload.bin"), b"before").unwrap();
    let manifest = backup_volume_data(
        &source,
        GUID,
        "same-size-change",
        &backup_root,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    let backup_file = manifest.data_dir.join("payload.bin");
    let original_modified = fs::metadata(&backup_file).unwrap().modified().unwrap();
    fs::write(&backup_file, b"after!").unwrap();
    OpenOptions::new()
        .write(true)
        .open(&backup_file)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(original_modified))
        .unwrap();

    assert!(restore_volume_data(&manifest, &restored, &AtomicBool::new(false), |_| {}).is_err());
    assert_eq!(fs::read_dir(&restored).unwrap().count(), 0);
}

#[test]
fn backup_manifest_load_reports_content_hash_and_legacy_count_levels() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
    let backup_root = temp.backup.path().join("backups");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("payload.bin"), b"verified contents").unwrap();
    let manifest = backup_volume_data(
        &source,
        GUID,
        "verification-level",
        &backup_root,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    let manifest_path = manifest.backup_dir.join("backup_manifest.json");

    let (loaded, level) = BackupManifest::load_with_verification_level(&manifest_path).unwrap();
    assert_eq!(loaded.file_count, 1);
    assert_eq!(loaded.manifest_version, Some(CURRENT_MANIFEST_VERSION));
    assert_eq!(
        loaded.required_verification,
        Some(BackupVerificationLevel::ContentHashes)
    );
    assert_eq!(level, BackupVerificationLevel::ContentHashes);
    let cancel = AtomicBool::new(false);
    assert_eq!(verify_backup_contents(&loaded, &cancel).unwrap(), level);
    let restored = temp.source.path().join("restored");
    fs::create_dir(&restored).unwrap();
    assert_eq!(
        restore_volume_data_with_policy(&loaded, &restored, true, &cancel, |_| {}).unwrap(),
        level
    );
    assert_eq!(
        fs::read(restored.join("payload.bin")).unwrap(),
        b"verified contents"
    );

    let mut legacy_value: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let fields = legacy_value.as_object_mut().unwrap();
    for key in [
        "manifest_version",
        "required_verification",
        "source_fingerprint",
        "entries",
    ] {
        fields.remove(key);
    }
    let legacy_path = temp.source.path().join("legacy_manifest.json");
    fs::write(&legacy_path, serde_json::to_vec(&legacy_value).unwrap()).unwrap();

    let (legacy, level) = BackupManifest::load_with_verification_level(&legacy_path).unwrap();
    assert_eq!(legacy.file_count, 1);
    assert_eq!(level, BackupVerificationLevel::CountsOnly);
    assert_eq!(verify_backup_contents(&legacy, &cancel).unwrap(), level);
    let legacy_destination = temp.source.path().join("legacy-restored");
    fs::create_dir(&legacy_destination).unwrap();
    assert!(matches!(
        restore_volume_data_with_policy(&legacy, &legacy_destination, true, &cancel, |_| {}),
        Err(WinError::CommandFailed(message)) if message == "refusing automatic restore of counts-only legacy backup"
    ));
    assert_eq!(fs::read_dir(legacy_destination).unwrap().count(), 0);
}

#[test]
fn cancellation_removes_partial_backup_and_refuses_nested_destination() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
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
    let dest = temp.backup.path().join("backups");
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
fn backup_rejects_a_same_volume_junction_when_source_is_a_subdirectory() {
    // A backup alias must be resolved to its fixed-volume target, even when the source is nested.
    let source_temp = tempdir().unwrap();
    let outer = source_temp.path().join("outer");
    let source = outer.join("source-subdir");
    let target = outer.join("backup-target");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir(&target).unwrap();
    fs::write(source.join("payload.bin"), b"safe contents").unwrap();
    let link_temp = cross_volume_dirs();
    let alias_parent = link_temp
        .as_ref()
        .map_or(source_temp.path(), |temp| temp.backup.path());
    let backup_alias = alias_parent.join("backup-alias");
    create_junction(&backup_alias, &target);

    let result = backup_volume_data(
        &source,
        GUID,
        "same-volume-junction",
        &backup_alias,
        &AtomicBool::new(false),
        |_| {},
    );

    assert!(matches!(result, Err(WinError::InvalidInput(_))));
    assert_eq!(fs::read_dir(&target).unwrap().count(), 0);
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
fn ntfs_verification_canonicalizes_junctions_without_creating_missing_children() {
    // A mount path reached through a junction is checked against the resolved NTFS volume root.
    let temp = cross_volume_dirs();
    let local_temp = tempdir().unwrap();
    let target_root = temp
        .as_ref()
        .map_or(local_temp.path(), |temp| temp.source.path());
    let junction_root = temp
        .as_ref()
        .map_or(local_temp.path(), |temp| temp.backup.path());
    let target = target_root.join("target");
    fs::create_dir(&target).unwrap();
    let junction = junction_root.join("ntfs-alias");
    create_junction(&junction, &target);
    let missing = junction.join("future").join("mount");

    verify_ntfs_mount_root(&missing).unwrap();
    assert!(!target.join("future").exists());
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
        format_volume_ntfs(GUID, "label", 16_384),
        Err(WinError::ProtectedVolume(_))
    ));
}

#[test]
fn ntfs_format_validates_utf16_labels_and_cluster_sizes() {
    assert_eq!(DEFAULT_NTFS_CLUSTER_BYTES, 16_384);
    for label in ["USB Pool".to_owned(), "가".repeat(32), "💾".repeat(16)] {
        assert!(validate_ntfs_format(&label, DEFAULT_NTFS_CLUSTER_BYTES).is_ok());
    }
    for label in ["가".repeat(33), "💾".repeat(17), "USB\0Pool".to_owned()] {
        assert!(matches!(
            validate_ntfs_format(&label, DEFAULT_NTFS_CLUSTER_BYTES),
            Err(WinError::InvalidInput(_))
        ));
    }
    for ch in "<>:\"/\\|?*\n".chars() {
        assert!(validate_ntfs_format(&format!("USB{ch}Pool"), DEFAULT_NTFS_CLUSTER_BYTES).is_err());
    }
    for cluster in [4096, 8192, 16_384, 32_768, 65_536] {
        assert!(validate_ntfs_format("USB", cluster).is_ok(), "{cluster}");
    }
    for cluster in [0, 512, 2048, 12_288, 65_537, 131_072] {
        assert!(validate_ntfs_format("USB", cluster).is_err(), "{cluster}");
    }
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
            AdminOp::FormatNtfs {
                volume_guid: GUID.into(),
                label: "USB".into(),
                cluster_bytes: 16_384,
                expected_data: Some(UserDataCounts::default()),
                expected_fingerprint: None,
                storage_paths: Vec::new(),
            },
            AdminOp::FormatNtfs {
                volume_guid: GUID.into(),
                label: "USB2".into(),
                cluster_bytes: 16_384,
                expected_data: None,
                expected_fingerprint: Some("reviewed-fingerprint".into()),
                storage_paths: vec![Path::new(r"C:\Pool\backups").into()],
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
    let encoded_operations = encoded["operations"].as_array().unwrap();
    assert_eq!(encoded_operations[2]["op"], "format_ntfs");
    assert!(encoded_operations[2].get("expected_fingerprint").is_none());
    assert_eq!(
        encoded_operations[3]["expected_fingerprint"],
        "reviewed-fingerprint"
    );
    assert_eq!(
        encoded_operations[3]["storage_paths"][0],
        r"C:\Pool\backups"
    );
    let decoded: AdminBatchRequest = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
    let response = AdminBatchResponse {
        results: vec![
            AdminOpResult::RestoreDriveLetter('E'),
            AdminOpResult::Error("test".into()),
            AdminOpResult::FormatNtfs,
            AdminOpResult::MergeDiskNtfs,
            AdminOpResult::ClearVolume,
        ],
    };
    let encoded = serde_json::to_value(response).unwrap();
    assert_eq!(encoded["results"][2]["result"], "format_ntfs");
    assert_eq!(encoded["results"][3]["result"], "merge_disk_ntfs");
    assert_eq!(encoded["results"][4]["result"], "clear_volume");
    let decoded: AdminBatchResponse = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
}
