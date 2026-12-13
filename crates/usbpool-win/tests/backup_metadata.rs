#![cfg(windows)]

use std::{
    fs::{self, OpenOptions},
    os::windows::{
        ffi::OsStrExt,
        fs::{FileTimesExt, MetadataExt, OpenOptionsExt},
    },
    path::Path,
    sync::atomic::AtomicBool,
    time::{Duration, UNIX_EPOCH},
};

#[path = "phase3b/windows_test_support.rs"]
mod windows_test_support;
use serde_json::{json, Value};
use tempfile::tempdir;
use usbpool_win::{
    backup::{
        backup_volume_data, inspect_reviewed_data, restore_volume_data,
        restore_volume_data_with_policy, restore_volume_data_with_report, verify_backup_contents,
        BackupManifest, BackupVerificationLevel, CURRENT_MANIFEST_VERSION,
    },
    WinError,
};
use windows_sys::Win32::Storage::FileSystem::{
    SetFileAttributesW, FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_HIDDEN,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_SYSTEM, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_WRITE_ATTRIBUTES,
};
use windows_test_support::{cross_volume_dirs, CROSS_VOLUME_REQUIREMENT};

const GUID: &str = r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\";

fn manifest_fixture(data_dir: &Path) -> Value {
    const PAYLOAD: &[u8] = b"before";
    const PAYLOAD_SHA256: &str = "6db7d803e74f1ffa7d8f5adc0bf95b3e15bf4c8373fffadf546227cc6c6742cb";
    fs::create_dir_all(data_dir.join("Photos")).unwrap();
    fs::write(data_dir.join("Photos/Payload.bin"), PAYLOAD).unwrap();
    let report = inspect_reviewed_data(data_dir, &AtomicBool::new(false)).unwrap();
    json!({
        "source_root": data_dir.with_file_name("source"),
        "volume_guid": GUID,
        "label": "manifest-policy",
        "backup_dir": data_dir.parent().unwrap(),
        "data_dir": data_dir,
        "created_at": "2026-12-12",
        "file_count": report.user_file_count,
        "dir_count": report.user_dir_count,
        "total_bytes": report.user_total_bytes,
        "manifest_version": CURRENT_MANIFEST_VERSION,
        "required_verification": BackupVerificationLevel::ContentHashes,
        "source_fingerprint": report.fingerprint,
        "entries": [
            {"relative_path": "Photos", "is_dir": true, "size": 0},
            {
                "relative_path": "Photos/Payload.bin",
                "is_dir": false,
                "size": PAYLOAD.len(),
                "sha256": PAYLOAD_SHA256,
            },
        ],
    })
}

#[test]
fn hash_manifest_versions_verify_and_restore_with_content_hashes() {
    let temp = tempdir().unwrap();
    let data_dir = temp.path().join("data");
    let manifest_path = temp.path().join("backup_manifest.json");
    let cancel = AtomicBool::new(false);
    let latest = manifest_fixture(&data_dir);
    let hashes = BackupVerificationLevel::ContentHashes;
    let mut unversioned = latest.clone();
    let fields = unversioned.as_object_mut().unwrap();
    fields.remove("manifest_version");
    fields.remove("required_verification");
    let fingerprint = fields["source_fingerprint"].as_str().unwrap();
    fields.insert(
        "source_fingerprint".into(),
        json!(format!("full:{fingerprint}")),
    );

    for (version, value) in [("unversioned", unversioned), ("v2", latest)] {
        let destination = temp.path().join(version);
        fs::create_dir(&destination).unwrap();
        fs::write(&manifest_path, serde_json::to_vec(&value).unwrap()).unwrap();
        let (manifest, level) =
            BackupManifest::load_with_verification_level(&manifest_path).unwrap();
        assert_eq!(level, hashes);
        assert_eq!(verify_backup_contents(&manifest, &cancel).unwrap(), hashes);
        for entry in &manifest.entries {
            assert_eq!(entry.attributes, None);
            assert_eq!(entry.created_ns, None);
            assert_eq!(entry.modified_ns, None);
            assert_eq!(entry.accessed_ns, None);
        }
        let serialized = serde_json::to_value(&manifest).unwrap();
        for entry in serialized["entries"].as_array().unwrap() {
            for field in ["attributes", "created_ns", "modified_ns", "accessed_ns"] {
                assert!(entry.get(field).is_none());
            }
        }
        let report =
            restore_volume_data_with_report(&manifest, &destination, true, &cancel, |_| {})
                .unwrap();
        assert_eq!(report.verification_level, hashes);
        assert!(report.metadata_warnings.is_empty(), "{report:?}");
        assert_eq!(
            fs::read(destination.join("Photos/Payload.bin")).unwrap(),
            b"before"
        );
    }

    let (manifest, _) = BackupManifest::load_with_verification_level(&manifest_path).unwrap();
    fs::write(data_dir.join("Photos/Payload.bin"), b"after!").unwrap();
    assert!(verify_backup_contents(&manifest, &cancel).is_err());
    let destination = temp.path().join("invalid");
    fs::create_dir(&destination).unwrap();
    assert!(restore_volume_data(&manifest, &destination, &cancel, |_| {}).is_err());
    assert_eq!(fs::read_dir(destination).unwrap().count(), 0);
}

#[test]
fn backup_and_restore_preserve_directory_and_file_metadata() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
    let destination = temp.source.path().join("restored");
    let backup_root = temp.backup.path().join("backups");
    fs::create_dir_all(source.join("hidden/nested")).unwrap();
    fs::create_dir(source.join("hidden/empty")).unwrap();
    fs::create_dir(&destination).unwrap();
    let contents = b"contents of an old file";
    fs::write(source.join("hidden/nested/old.bin"), contents).unwrap();
    let fixtures = [
        ("hidden/nested/old.bin", FILE_ATTRIBUTE_ARCHIVE),
        ("hidden/nested", FILE_ATTRIBUTE_SYSTEM),
        ("hidden/empty", FILE_ATTRIBUTE_HIDDEN),
        ("hidden", FILE_ATTRIBUTE_HIDDEN | FILE_ATTRIBUTE_SYSTEM),
    ];
    let mut expected = Vec::new();
    for (index, (relative, attributes)) in fixtures.into_iter().enumerate() {
        let path = source.join(relative);
        let wide: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
        assert_ne!(
            unsafe { SetFileAttributesW(wide.as_ptr(), attributes) },
            0,
            "{}",
            std::io::Error::last_os_error()
        );
        let seconds = 1_000_000_000 + index as u64 * 300_000;
        let [created, modified, accessed] = [seconds, seconds + 100_000, seconds + 200_000]
            .map(|seconds| UNIX_EPOCH + Duration::from_secs(seconds));
        let file = OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(&path)
            .unwrap();
        file.set_times(
            fs::FileTimes::new()
                .set_created(created)
                .set_modified(modified)
                .set_accessed(accessed),
        )
        .unwrap();
        expected.push((relative, attributes, [created, modified, accessed]));
    }

    let cancel = AtomicBool::new(false);
    let manifest = backup_volume_data(
        &source,
        GUID,
        "tree-metadata",
        &backup_root,
        &cancel,
        |_| {},
    )
    .unwrap();
    let manifest = BackupManifest::load_with_verification_level(
        &manifest.backup_dir.join("backup_manifest.json"),
    )
    .unwrap()
    .0;
    assert_eq!(manifest.entries.len(), expected.len());
    for (relative, attributes, times) in &expected {
        let entry = manifest
            .entries
            .iter()
            .find(|entry| &entry.relative_path == relative)
            .unwrap();
        assert_eq!(entry.attributes, Some(*attributes), "{relative}");
        assert_eq!(
            [entry.created_ns, entry.modified_ns, entry.accessed_ns],
            times.map(|time| Some(time.duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64)),
            "{relative}"
        );
    }

    let report =
        restore_volume_data_with_report(&manifest, &destination, true, &cancel, |_| {}).unwrap();
    assert_eq!(
        report.verification_level,
        BackupVerificationLevel::ContentHashes
    );
    assert!(report.metadata_warnings.is_empty(), "{report:?}");
    for (relative, attributes, times) in expected.into_iter().rev() {
        let meta = fs::metadata(destination.join(relative)).unwrap();
        let mask = FILE_ATTRIBUTE_ARCHIVE | FILE_ATTRIBUTE_HIDDEN | FILE_ATTRIBUTE_SYSTEM;
        assert_eq!(meta.file_attributes() & mask, attributes, "{relative}");
        assert_eq!(
            [
                meta.created().unwrap(),
                meta.modified().unwrap(),
                meta.accessed().unwrap()
            ],
            times,
            "{relative}"
        );
    }
    assert_eq!(
        fs::read_dir(destination.join("hidden/empty"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        fs::read(destination.join("hidden/nested/old.bin")).unwrap(),
        contents
    );
}

#[test]
fn unsupported_metadata_is_reported_after_successful_content_verification() {
    let temp = tempdir().unwrap();
    let data_dir = temp.path().join("data");
    let mut value = manifest_fixture(&data_dir);
    value["entries"][1]["attributes"] = json!(FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_HIDDEN);
    value["entries"][1]["created_ns"] = json!(1); // Finer than Windows FILETIME precision.
    value["entries"][1]["modified_ns"] = json!(1_000_000_000_000_000_000_i64);
    let manifest: BackupManifest = serde_json::from_value(value).unwrap();
    let destination = temp.path().join("restored");
    fs::create_dir(&destination).unwrap();
    let cancel = AtomicBool::new(false);
    let report =
        restore_volume_data_with_report(&manifest, &destination, true, &cancel, |_| {}).unwrap();
    assert_eq!(
        report.verification_level,
        BackupVerificationLevel::ContentHashes
    );
    let restored_file = destination.join("Photos/Payload.bin");
    let meta = fs::metadata(&restored_file).unwrap();
    assert_eq!(
        meta.file_attributes() & FILE_ATTRIBUTE_HIDDEN,
        FILE_ATTRIBUTE_HIDDEN
    );
    assert_eq!(
        meta.modified().unwrap(),
        UNIX_EPOCH + Duration::from_secs(1_000_000_000)
    );
    assert_eq!(fs::read(&restored_file).unwrap(), b"before");
    assert_eq!(report.metadata_warnings.len(), 2, "{report:?}");
    for (field, reason) in [
        ("attributes", "unsupported attribute bits"),
        ("created_ns", "100 ns"),
    ] {
        assert!(
            report.metadata_warnings.iter().any(|warning| {
                warning.path.ends_with("Photos/Payload.bin")
                    && warning.field == field
                    && warning.reason.contains(reason)
            }),
            "{report:?}"
        );
    }

    fs::write(data_dir.join("Photos/Payload.bin"), b"after!").unwrap();
    let untouched = temp.path().join("untouched");
    fs::create_dir(&untouched).unwrap();
    let error =
        restore_volume_data_with_report(&manifest, &untouched, true, &cancel, |_| {}).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("file content does not match the manifest"),
        "{error:?}"
    );
    assert_eq!(fs::read_dir(untouched).unwrap().count(), 0);
}

#[test]
fn automatic_restore_rejects_legacy_backup_without_hashes() {
    let temp = tempdir().unwrap();
    let mut value = manifest_fixture(&temp.path().join("data"));
    let fields = value.as_object_mut().unwrap();
    for key in [
        "manifest_version",
        "required_verification",
        "source_fingerprint",
        "entries",
    ] {
        fields.remove(key);
    }
    let manifest_path = temp.path().join("legacy_manifest.json");
    fs::write(&manifest_path, serde_json::to_vec(&value).unwrap()).unwrap();
    let (manifest, level) = BackupManifest::load_with_verification_level(&manifest_path).unwrap();
    let counts = BackupVerificationLevel::CountsOnly;
    let cancel = AtomicBool::new(false);
    let destination = temp.path().join("restored");
    fs::create_dir(&destination).unwrap();

    assert_eq!(level, counts);
    assert_eq!(verify_backup_contents(&manifest, &cancel).unwrap(), counts);
    let error = restore_volume_data_with_policy(&manifest, &destination, true, &cancel, |_| {})
        .unwrap_err();
    assert!(matches!(
        error,
        WinError::CommandFailed(message) if message == "refusing automatic restore of counts-only legacy backup"
    ));
    assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);
    restore_volume_data(&manifest, &destination, &cancel, |_| {}).unwrap();
    assert_eq!(
        fs::read(destination.join("Photos/Payload.bin")).unwrap(),
        b"before"
    );
}

#[test]
fn damaged_hash_manifests_are_rejected_by_load_verification_and_restore() {
    let temp = tempdir().unwrap();
    let manifest_path = temp.path().join("backup_manifest.json");
    let destination = temp.path().join("restored");
    fs::create_dir(&destination).unwrap();
    let original = manifest_fixture(&temp.path().join("data"));
    let cancel = AtomicBool::new(false);
    let mut overflowing_entries = original["entries"].clone();
    let mut large_file = overflowing_entries[1].clone();
    large_file["relative_path"] = json!("large.bin");
    large_file["size"] = json!(u64::MAX);
    overflowing_entries.as_array_mut().unwrap().push(large_file);

    for version in [Some(CURRENT_MANIFEST_VERSION), None] {
        let mut cases = vec![
            ("/entries/1/sha256", None, "file hash"),
            (
                "/entries/1/sha256",
                Some(json!("a".repeat(63))),
                "file hash",
            ),
            (
                "/entries/1/sha256",
                Some(json!("z".repeat(64))),
                "file hash",
            ),
            ("/source_fingerprint", None, "fingerprint"),
            ("/source_fingerprint", Some(json!("")), "fingerprint"),
            (
                "/source_fingerprint",
                Some(json!(format!("{}\n", "a".repeat(64)))),
                "fingerprint",
            ),
            (
                "/source_fingerprint",
                Some(json!(format!("quick:{}", "a".repeat(64)))),
                "fingerprint",
            ),
            ("/entries", None, "totals"),
            (
                "/entries",
                Some(overflowing_entries.clone()),
                "byte count overflow",
            ),
            ("/total_bytes", Some(json!(7)), "totals"),
            (
                "/required_verification",
                Some(json!("CountsOnly")),
                if version.is_some() {
                    "requires ContentHashes"
                } else {
                    "cannot declare CountsOnly"
                },
            ),
            ("/entries/0/size", Some(json!(1)), "directory entry"),
            (
                "/entries/0/sha256",
                Some(json!("a".repeat(64))),
                "directory entry",
            ),
            (
                "/entries/0/relative_path",
                Some(json!("")),
                "invalid backup manifest relative path",
            ),
            (
                "/entries/0/relative_path",
                Some(json!("Photos/../escape")),
                "invalid backup manifest relative path",
            ),
            (
                "/entries/0/relative_path",
                Some(json!("Photos/Payload.bin")),
                "duplicate backup manifest relative path",
            ),
            (
                "/entries/0/relative_path",
                Some(json!("photos/payload.BIN")),
                "duplicate backup manifest relative path",
            ),
        ];
        if version.is_some() {
            cases.extend([
                (
                    "/manifest_version",
                    Some(json!(CURRENT_MANIFEST_VERSION + 1)),
                    "unsupported backup manifest version",
                ),
                ("/required_verification", None, "requires ContentHashes"),
            ]);
        }
        for (field, replacement, error_text) in cases {
            let mut value = original.clone();
            if version.is_none() {
                let fields = value.as_object_mut().unwrap();
                fields.remove("manifest_version");
                fields.remove("required_verification");
            }
            let (object, key) = field.rsplit_once('/').unwrap();
            let fields = value.pointer_mut(object).unwrap().as_object_mut().unwrap();
            match replacement {
                Some(replacement) => {
                    fields.insert(key.to_owned(), replacement);
                }
                None => {
                    fields.remove(key);
                }
            }

            fs::write(&manifest_path, serde_json::to_vec(&value).unwrap()).unwrap();
            let manifest: BackupManifest = serde_json::from_value(value).unwrap();
            for error in [
                BackupManifest::load_with_verification_level(&manifest_path).unwrap_err(),
                verify_backup_contents(&manifest, &cancel).unwrap_err(),
                restore_volume_data(&manifest, &destination, &cancel, |_| {}).unwrap_err(),
            ] {
                assert!(
                    matches!(&error, WinError::CommandFailed(message) if message.contains(error_text)),
                    "{version:?} {field}: expected {error_text:?}, got {error:?}"
                );
            }
            assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);
        }
    }
}

#[test]
fn backup_preserves_file_modified_time_and_readonly_attribute() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
    let backup_root = temp.backup.path().join("backups");
    let restored_root = temp.source.path().join("restored");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&restored_root).unwrap();

    let source_file = source.join("readonly.txt");
    let contents = b"backup metadata must survive";
    fs::write(&source_file, contents).unwrap();
    let expected_modified = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    OpenOptions::new()
        .write(true)
        .open(&source_file)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(expected_modified))
        .unwrap();
    let writable_permissions = fs::metadata(&source_file).unwrap().permissions();
    let mut source_permissions = writable_permissions.clone();
    source_permissions.set_readonly(true);
    fs::set_permissions(&source_file, source_permissions).unwrap();

    let manifest = backup_volume_data(
        &source,
        GUID,
        "metadata-test",
        &backup_root,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    let backup_file = manifest.data_dir.join("readonly.txt");
    restore_volume_data(&manifest, &restored_root, &AtomicBool::new(false), |_| {}).unwrap();
    let restored_file = restored_root.join("readonly.txt");

    let backup_metadata = fs::metadata(&backup_file).unwrap();
    let copied_modified = backup_metadata.modified().unwrap();
    let copied_readonly = backup_metadata.permissions().readonly();
    let copied_contents = fs::read(&backup_file).unwrap();
    let restored_metadata = fs::metadata(&restored_file).unwrap();
    let restored_modified = restored_metadata.modified().unwrap();
    let restored_readonly = restored_metadata.permissions().readonly();
    let restored_contents = fs::read(&restored_file).unwrap();

    for path in [&source_file, &backup_file, &restored_file] {
        fs::set_permissions(path, writable_permissions.clone()).unwrap();
    }

    assert_eq!(copied_contents, contents);
    assert_eq!(copied_modified, expected_modified);
    assert!(
        copied_readonly,
        "backup lost the source read-only attribute"
    );
    assert_eq!(restored_contents, contents);
    assert_eq!(restored_modified, expected_modified);
    assert!(
        restored_readonly,
        "restore lost the backup read-only attribute"
    );
}

#[test]
fn restore_detects_post_copy_corruption_and_preserves_unrelated_files() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path().join("source");
    let backup_root = temp.backup.path().join("backups");
    let restored_root = temp.source.path().join("restored");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&restored_root).unwrap();
    fs::write(source.join("payload.bin"), b"original").unwrap();
    let unrelated = restored_root.join("keep.txt");
    fs::write(&unrelated, b"keep this file").unwrap();

    let manifest = backup_volume_data(
        &source,
        GUID,
        "post-copy-corruption",
        &backup_root,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    let restored_file = restored_root.join("payload.bin");
    let mut corrupted = false;
    let result = restore_volume_data(
        &manifest,
        &restored_root,
        &AtomicBool::new(false),
        |progress| {
            if progress.copied_files == 1 && !corrupted {
                fs::write(&restored_file, b"modified").unwrap();
                corrupted = true;
            }
        },
    );

    assert!(corrupted, "restore did not report file-copy progress");
    assert!(result.is_err(), "restore accepted a corrupted copied file");
    assert_eq!(fs::read(&unrelated).unwrap(), b"keep this file");
    assert!(
        !restored_file.exists(),
        "failed restore left its new file behind"
    );
}
