use super::*;
use std::io;
use tempfile::tempdir;

#[path = "windows_test_support.rs"]
mod windows_test_support;

#[test]
fn mount_parent_subdirectory_rejects_a_junction_to_the_target_volume() {
    // A mount folder reached through a junction must not be placed back onto the target volume.
    let cross_volume = windows_test_support::cross_volume_dirs();
    let local = tempdir().unwrap();
    let target_root = cross_volume
        .as_ref()
        .map_or(local.path(), |temp| temp.source.path());
    let junction_root = cross_volume
        .as_ref()
        .map_or(local.path(), |temp| temp.backup.path());
    let target = target_root.join("mount-target-volume");
    std::fs::create_dir(&target).unwrap();
    let junction = junction_root.join("mount-target-alias");
    windows_test_support::create_junction(&junction, &target);
    let parent = junction.join("new").join("mount-parent");
    let guid = containing_volume_guid(target_root).unwrap();

    assert!(matches!(
        verify_mount_folder_parent(&parent, &guid),
        Err(WinError::InvalidInput(_))
    ));
    assert!(!target.join("new").exists());
}

#[test]
fn drive_letter_switch_rolls_back_the_old_letter_when_replacement_fails() {
    // W-07: a failed preferred-letter assignment must restore the removed old letter and return the original assignment error.
    let calls = std::cell::RefCell::new(Vec::new());
    let result = switch_drive_letter_with(
        Some('D'),
        'E',
        |path| {
            calls.borrow_mut().push(("delete", path.to_path_buf()));
            Ok(())
        },
        |path| {
            calls.borrow_mut().push(("set", path.to_path_buf()));
            if path == Path::new(r"E:\") {
                Err(WinError::CommandFailed(
                    "preferred letter is unavailable".into(),
                ))
            } else {
                Ok(())
            }
        },
    );

    assert!(matches!(
        result,
        Err(WinError::CommandFailed(message)) if message == "preferred letter is unavailable"
    ));
    assert_eq!(
        calls.into_inner(),
        vec![
            ("delete", PathBuf::from(r"D:\")),
            ("set", PathBuf::from(r"E:\")),
            ("set", PathBuf::from(r"D:\")),
        ]
    );
}

#[test]
fn drive_letter_switch_replaces_the_old_letter_with_the_preferred_letter() {
    // W-07: a successful preferred-letter replacement removes the old letter before assigning the new one and does not attempt rollback.
    let calls = std::cell::RefCell::new(Vec::new());
    let result = switch_drive_letter_with(
        Some('D'),
        'E',
        |path| {
            calls.borrow_mut().push(("delete", path.to_path_buf()));
            Ok(())
        },
        |path| {
            calls.borrow_mut().push(("set", path.to_path_buf()));
            Ok(())
        },
    );

    assert!(result.is_ok());
    assert_eq!(
        calls.into_inner(),
        vec![
            ("delete", PathBuf::from(r"D:\")),
            ("set", PathBuf::from(r"E:\")),
        ]
    );
}

#[test]
fn folder_mount_keeps_the_same_volume_without_lookup_or_delete() {
    // User-requested mount contract: the same GUID is already the desired mount, so a stale-name
    // lookup or mount-point deletion would risk disturbing a valid existing mount.
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let current = TARGET.to_ascii_lowercase();

    let already_mounted = prepare_folder_mount_with(
        Some(&current),
        TARGET,
        |_| panic!("the same volume must not be enumerated"),
        |_| panic!("the same mount must not be deleted"),
    )
    .unwrap();

    assert!(already_mounted);
}

#[test]
fn folder_mount_rejects_a_different_connected_volume() {
    // User-requested mount contract: a different GUID that still names an enumerated volume is
    // occupied and must not be detached as if it were stale.
    const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let deleted = std::cell::Cell::new(false);

    let result = prepare_folder_mount_with(
        Some(CURRENT),
        TARGET,
        |guid| {
            assert_eq!(guid, CURRENT);
            Ok(true)
        },
        |_| {
            deleted.set(true);
            Ok(())
        },
    );

    assert!(matches!(result, Err(WinError::InvalidInput(_))));
    assert!(!deleted.get());
}

#[test]
fn folder_mount_releases_only_an_absent_stale_guid() {
    // User-requested stale-mount contract: validate the exact current GUID, delete that exact
    // mount point only when its volume no longer exists, then let the caller establish the target.
    const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let calls = std::cell::RefCell::new(Vec::new());

    let already_mounted = prepare_folder_mount_with(
        Some(CURRENT),
        TARGET,
        |guid| {
            calls.borrow_mut().push(("lookup", guid.to_owned()));
            Ok(false)
        },
        |guid| {
            calls.borrow_mut().push(("delete", guid.to_owned()));
            Ok(())
        },
    )
    .unwrap();

    assert!(!already_mounted);
    assert_eq!(
        calls.into_inner(),
        vec![
            ("lookup", CURRENT.to_owned()),
            ("delete", CURRENT.to_owned())
        ]
    );
}

#[test]
fn folder_mount_propagates_stale_lookup_and_delete_errors() {
    // User-requested failure contract: uncertainty while checking or removing a stale mount must
    // stop the switch instead of silently treating the folder as available.
    const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";

    let lookup_error = prepare_folder_mount_with(
        Some(CURRENT),
        TARGET,
        |_| Err(WinError::CommandFailed("volume lookup failed".into())),
        |_| panic!("delete must not run after a failed lookup"),
    );
    assert!(matches!(
        lookup_error,
        Err(WinError::CommandFailed(message)) if message == "volume lookup failed"
    ));

    let delete_error = prepare_folder_mount_with(
        Some(CURRENT),
        TARGET,
        |_| Ok(false),
        |guid| {
            assert_eq!(guid, CURRENT);
            Err(WinError::CommandFailed("mount deletion failed".into()))
        },
    );
    assert!(matches!(
        delete_error,
        Err(WinError::CommandFailed(message)) if message == "mount deletion failed"
    ));
}

#[test]
fn mount_path_key_canonicalizes_only_the_parent_and_normalizes_the_mount_path() {
    // User-requested path identity contract: resolve parent aliases and case/separator variants,
    // but retain the final mount-point name because resolving it can enter the mounted volume.
    let temporary = tempdir().unwrap();
    let root = temporary.path();
    let parent = root.join("mount-parent");
    let parent_alias = root.join("mount-parent-alias");
    let mounted_volume = root.join("mounted-volume");
    std::fs::create_dir(&parent).unwrap();
    std::fs::create_dir(&mounted_volume).unwrap();
    windows_test_support::create_junction(&parent_alias, &parent);

    let mount_folder = parent.join("CurrentMount");
    windows_test_support::create_junction(&mount_folder, &mounted_volume);
    let alias_with_forward_slash_and_different_case = PathBuf::from(format!(
        "{}/",
        parent_alias
            .join("CURRENTMOUNT")
            .to_string_lossy()
            .replace('\\', "/")
            .to_ascii_uppercase()
    ));

    let key = mount_path_key(&mount_folder).unwrap();
    assert_eq!(
        key,
        mount_path_key(&alias_with_forward_slash_and_different_case).unwrap()
    );
    assert_ne!(key, mount_path_key(&mounted_volume).unwrap());
}

#[test]
fn previous_folder_cleanup_preserves_target_variants_and_orders_other_mount_removal() {
    // User-requested cleanup contract: preserve the target even when old inventory spells it
    // with a trailing slash or different case; delete each other mount before removing its folder.
    let temporary = tempdir().unwrap();
    let parent = temporary.path().join("managed-mounts");
    std::fs::create_dir(&parent).unwrap();
    let target = parent.join("CurrentMount");
    std::fs::create_dir(&target).unwrap();
    let target_with_backslash = PathBuf::from(format!("{}\\", target.display()));
    let target_with_forward_slash_and_different_case = PathBuf::from(format!(
        "{}/",
        target
            .to_string_lossy()
            .replace('\\', "/")
            .to_ascii_uppercase()
    ));
    let old_a = parent.join("OldA");
    let old_b = parent.join("OldB");
    let mount_folders = vec![
        target_with_backslash,
        old_a.clone(),
        target_with_forward_slash_and_different_case,
        old_b.clone(),
    ];
    let calls = std::cell::RefCell::new(Vec::new());

    cleanup_previous_folder_mounts(
        &mount_folders,
        &target,
        |path| {
            calls
                .borrow_mut()
                .push(("delete_mount", path.to_path_buf()));
            Ok(())
        },
        |path| {
            calls.borrow_mut().push(("remove_dir", path.to_path_buf()));
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(
        calls.into_inner(),
        vec![
            ("delete_mount", old_a.clone()),
            ("remove_dir", old_a),
            ("delete_mount", old_b.clone()),
            ("remove_dir", old_b),
        ]
    );
}

#[test]
fn previous_folder_cleanup_ignores_missing_or_nonempty_directories_and_continues() {
    // User-requested cleanup contract: a missing or nonempty old directory is harmless, and later
    // old mounts still receive delete_mount followed by remove_dir.
    let temporary = tempdir().unwrap();
    let parent = temporary.path().join("managed-mounts");
    std::fs::create_dir(&parent).unwrap();
    let target = parent.join("CurrentMount");

    for ignored_kind in [io::ErrorKind::NotFound, io::ErrorKind::DirectoryNotEmpty] {
        let old_a = parent.join("OldA");
        let old_b = parent.join("OldB");
        let calls = std::cell::RefCell::new(Vec::new());
        let mut remove_count = 0;

        cleanup_previous_folder_mounts(
            &[old_a.clone(), old_b.clone()],
            &target,
            |path| {
                calls
                    .borrow_mut()
                    .push(("delete_mount", path.to_path_buf()));
                Ok(())
            },
            |path| {
                calls.borrow_mut().push(("remove_dir", path.to_path_buf()));
                remove_count += 1;
                if remove_count == 1 {
                    Err(io::Error::from(ignored_kind))
                } else {
                    Ok(())
                }
            },
        )
        .unwrap();

        assert_eq!(
            calls.into_inner(),
            vec![
                ("delete_mount", old_a.clone()),
                ("remove_dir", old_a),
                ("delete_mount", old_b.clone()),
                ("remove_dir", old_b),
            ],
            "cleanup should continue after {ignored_kind:?}"
        );
    }
}

#[test]
fn previous_folder_cleanup_propagates_delete_and_other_io_errors() {
    // User-requested failure contract: stop and return mount deletion or non-ignorable filesystem
    // errors so callers do not report cleanup as complete when an old mount remains.
    let temporary = tempdir().unwrap();
    let parent = temporary.path().join("managed-mounts");
    std::fs::create_dir(&parent).unwrap();
    let target = parent.join("CurrentMount");
    let old_a = parent.join("OldA");
    let old_b = parent.join("OldB");

    let delete_calls = std::cell::RefCell::new(Vec::new());
    let delete_error = cleanup_previous_folder_mounts(
        &[old_a.clone(), old_b.clone()],
        &target,
        |path| {
            delete_calls
                .borrow_mut()
                .push(("delete_mount", path.to_path_buf()));
            Err(WinError::CommandFailed("mount deletion failed".into()))
        },
        |path| {
            delete_calls
                .borrow_mut()
                .push(("remove_dir", path.to_path_buf()));
            Ok(())
        },
    );
    assert!(matches!(
        delete_error,
        Err(WinError::CommandFailed(message)) if message == "mount deletion failed"
    ));
    assert_eq!(
        delete_calls.into_inner(),
        vec![("delete_mount", old_a.clone())]
    );

    let remove_calls = std::cell::RefCell::new(Vec::new());
    let remove_error = cleanup_previous_folder_mounts(
        &[old_a.clone(), old_b],
        &target,
        |path| {
            remove_calls
                .borrow_mut()
                .push(("delete_mount", path.to_path_buf()));
            Ok(())
        },
        |path| {
            remove_calls
                .borrow_mut()
                .push(("remove_dir", path.to_path_buf()));
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "directory removal failed",
            ))
        },
    );
    assert!(matches!(
        remove_error,
        Err(WinError::Io(error)) if error.kind() == io::ErrorKind::PermissionDenied
    ));
    assert_eq!(
        remove_calls.into_inner(),
        vec![("delete_mount", old_a.clone()), ("remove_dir", old_a)]
    );
}

#[test]
fn volume_name_enumeration_finds_the_system_volume_without_mount_changes() {
    // User-requested read-only Windows check: enumerate the system drive's current GUID in both
    // canonical and normalized form, and report a fresh unregistered GUID as absent.
    let system_drive = std::env::var("SystemDrive").unwrap_or_else(|_| "C:".into());
    let system_root = PathBuf::from(format!("{}\\", system_drive.trim_end_matches(['\\', '/'])));
    let current = mount_point_volume_guid(&system_root).unwrap();

    assert!(volume_guid_exists(&current).unwrap());
    let raw_guid = current
        .strip_prefix(r"\\?\Volume{")
        .and_then(|guid| guid.strip_suffix("}\\"))
        .expect("the mount-point API returns a canonical volume GUID");
    assert!(volume_guid_exists(&raw_guid.to_ascii_uppercase()).unwrap());

    let unknown_guid = uuid::Uuid::new_v4().to_string();
    assert!(!volume_guid_exists(&unknown_guid).unwrap());
}
