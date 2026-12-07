#![cfg(windows)]

use std::{
    fs::{self, OpenOptions},
    sync::atomic::AtomicBool,
    time::{Duration, UNIX_EPOCH},
};

#[path = "phase3b/windows_test_support.rs"]
mod windows_test_support;
use usbpool_win::backup::{backup_volume_data, restore_volume_data};
use windows_test_support::{cross_volume_dirs, CROSS_VOLUME_REQUIREMENT};

const GUID: &str = r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\";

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
