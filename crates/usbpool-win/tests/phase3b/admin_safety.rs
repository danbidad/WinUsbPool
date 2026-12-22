use std::{
    fs,
    io::Write,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

use super::*;
use tempfile::tempdir;
use uuid::Uuid;

#[path = "windows_test_support.rs"]
mod windows_test_support;

fn exchange_paths(root: &std::path::Path) -> (PathBuf, PathBuf) {
    let directory = root.join(format!("usbpool-admin-{}", Uuid::new_v4()));
    fs::create_dir(&directory).unwrap();
    (directory.join(REQUEST), directory.join(RESPONSE))
}

#[test]
fn exchange_reads_a_locked_request_and_round_trips_a_response() {
    // The elevated helper must read the caller's create_new request while the caller keeps its read-shared lock.
    let temp = tempdir().unwrap();
    let (request_path, response_path) = exchange_paths(temp.path());
    let expected_request = AdminBatchRequest {
        operations: Vec::new(),
    };
    let mut request_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .share_mode(FILE_SHARE_READ)
        .open(&request_path)
        .unwrap();
    serde_json::to_writer(&mut request_lock, &expected_request).unwrap();
    request_lock.flush().unwrap();

    let (parent, request, mut response) =
        open_and_verify_exchange_files(&request_path, &response_path).unwrap();

    let decoded_request: AdminBatchRequest = serde_json::from_reader(request).unwrap();
    assert!(decoded_request.operations.is_empty());
    assert_eq!(response.metadata().unwrap().len(), 0);
    assert!(parent.metadata().unwrap().is_dir());

    let expected_response = AdminBatchResponse {
        results: vec![AdminOpResult::Error("verified".into())],
    };
    serde_json::to_writer(&mut response, &expected_response).unwrap();
    response.flush().unwrap();
    response.sync_all().unwrap();
    drop(response);
    drop(request_lock);

    let decoded_response: AdminBatchResponse =
        serde_json::from_slice(&fs::read(&response_path).unwrap()).unwrap();
    assert_eq!(
        serde_json::to_value(decoded_response).unwrap(),
        serde_json::to_value(expected_response).unwrap()
    );
}

#[test]
fn exchange_rejects_invalid_paths_without_creating_a_response() {
    // Only the UUID-named sibling request/response pair is a valid UAC exchange location.
    let temp = tempdir().unwrap();
    let directory = temp.path().join("not-an-exchange");
    fs::create_dir(&directory).unwrap();
    let request_path = directory.join(REQUEST);
    let response_path = directory.join(RESPONSE);
    fs::write(&request_path, b"{}").unwrap();

    assert!(matches!(
        open_and_verify_exchange_files(&request_path, &response_path),
        Err(WinError::InvalidInput(_))
    ));
    assert!(!response_path.exists());
}

#[test]
fn exchange_rejects_a_junction_parent() {
    // Reparse-point exchange directories can redirect the elevated helper's file operations.
    let temp = tempdir().unwrap();
    let actual = temp.path().join("actual");
    fs::create_dir(&actual).unwrap();
    let (actual_request, _) = exchange_paths(&actual);
    fs::write(&actual_request, b"{}").unwrap();
    let alias = temp
        .path()
        .join(format!("usbpool-admin-{}", Uuid::new_v4()));
    windows_test_support::create_junction(&alias, &actual_request.parent().unwrap());
    let request_path = alias.join(REQUEST);
    let response_path = alias.join(RESPONSE);

    assert!(matches!(
        open_and_verify_exchange_files(&request_path, &response_path),
        Err(WinError::InvalidInput(_))
    ));
    assert!(!response_path.exists());
}

#[test]
fn exchange_rejects_a_precreated_response() {
    // The elevated helper creates the response itself so an attacker cannot pre-seed its contents.
    let temp = tempdir().unwrap();
    let (request_path, response_path) = exchange_paths(temp.path());
    fs::write(&request_path, b"{}").unwrap();
    fs::write(&response_path, b"").unwrap();

    assert!(open_and_verify_exchange_files(&request_path, &response_path).is_err());
    assert_eq!(fs::metadata(response_path).unwrap().len(), 0);
}

#[test]
fn exchange_rejects_requests_larger_than_one_mib() {
    // The helper bounds untrusted request input before deserializing the JSON payload.
    let temp = tempdir().unwrap();
    let (request_path, response_path) = exchange_paths(temp.path());
    fs::write(&request_path, vec![b'x'; MAX_REQUEST_BYTES as usize + 1]).unwrap();

    assert!(matches!(
        open_and_verify_exchange_files(&request_path, &response_path),
        Err(WinError::InvalidInput(message)) if message.contains("1 MiB")
    ));
    assert!(!response_path.exists());
}

#[test]
fn exchange_rejects_a_hard_linked_request() {
    // The request must be a single-link file so another path cannot replace its contents during elevation.
    let temp = tempdir().unwrap();
    let (request_path, response_path) = exchange_paths(temp.path());
    fs::write(&request_path, b"{\"operations\":[]}").unwrap();
    fs::hard_link(&request_path, temp.path().join("request-copy.json")).unwrap();

    assert!(matches!(
        open_and_verify_exchange_files(&request_path, &response_path),
        Err(WinError::InvalidInput(_))
    ));
    assert!(!response_path.exists());
}

#[test]
fn empty_batch_does_not_read_protection_inventory() {
    // Empty requests need no machine inventory and must not start Windows discovery commands.
    let reads = AtomicUsize::new(0);
    let request = AdminBatchRequest {
        operations: Vec::new(),
    };

    let response = execute_admin_batch_with_inventory(&request, || {
        reads.fetch_add(1, Ordering::Relaxed);
        ProtectionInventory::read()
    });

    assert!(response.results.is_empty());
    assert_eq!(reads.load(Ordering::Relaxed), 0);
}

#[test]
fn invalid_multi_operation_volume_guids_fail_without_creating_paths() {
    // Invalid volume identifiers must stop before mounts, formats, or any other disk mutation.
    let temp = tempdir().unwrap();
    let mount_folder = temp.path().join("must-not-be-created");
    let request = AdminBatchRequest {
        operations: vec![
            AdminOp::MountToFolder {
                volume_guid: "not-a-volume-guid".into(),
                folder: mount_folder.clone(),
            },
            AdminOp::FormatNtfs {
                volume_guid: "also-not-a-volume-guid".into(),
                label: "USB".into(),
                cluster_bytes: 16_384,
                expected_data: None,
                expected_fingerprint: None,
                storage_paths: vec![temp.path().join("protected-backups")],
            },
        ],
    };
    let reads = AtomicUsize::new(0);

    let response = execute_admin_batch_with_inventory(&request, || {
        reads.fetch_add(1, Ordering::Relaxed);
        ProtectionInventory::read()
    });

    assert_eq!(reads.load(Ordering::Relaxed), 1);
    assert_eq!(response.results.len(), 2);
    assert!(matches!(response.results[0], AdminOpResult::Error(_)));
    assert!(matches!(response.results[1], AdminOpResult::Skipped(_)));
    assert!(!mount_folder.exists());
    assert!(!temp.path().join("protected-backups").exists());
}

#[test]
fn failed_pool_format_reports_verification_and_skips_mount() {
    let temp = tempdir().unwrap();
    let mount_folder = temp.path().join("must-not-be-created");
    let request = AdminBatchRequest {
        operations: vec![
            AdminOp::FormatPoolMemberNtfs {
                volume_guid: "not-a-volume-guid".into(),
                expected_pool_id: String::new(),
                expected_member_id: 3,
                label: "WUP4".into(),
                cluster_bytes: 16_384,
                storage_paths: Vec::new(),
                concurrency_group: None,
                concurrency_limit: None,
            },
            AdminOp::MountToFolder {
                volume_guid: "not-a-volume-guid".into(),
                folder: mount_folder.clone(),
            },
        ],
    };
    let mut events = Vec::new();
    let response = execute_admin_batch_with_inventory_progress(
        &request,
        ProtectionInventory::empty,
        &mut |step| events.push(step.to_owned()),
    );
    assert!(matches!(
        response.results.as_slice(),
        [AdminOpResult::Error(_), AdminOpResult::Skipped(_)]
    ));
    assert_eq!(events, ["pool_format_verify:3"]);
    assert!(!mount_folder.exists());
}

fn test_pool_format_pair(id: u32, group: Option<&str>, limit: Option<usize>) -> [AdminOp; 2] {
    let volume_guid = format!("volume-{id}");
    [
        AdminOp::FormatPoolMemberNtfs {
            volume_guid: volume_guid.clone(),
            expected_pool_id: "pool".into(),
            expected_member_id: id,
            label: format!("WUP{id}"),
            cluster_bytes: 16_384,
            storage_paths: Vec::new(),
            concurrency_group: group.map(str::to_owned),
            concurrency_limit: limit,
        },
        AdminOp::MountToFolder {
            volume_guid,
            folder: PathBuf::from(format!("mount-{id}")),
        },
    ]
}

#[test]
fn pool_format_limits_pairs_on_the_same_hub() {
    let operations = [
        test_pool_format_pair(0, Some("HUB A"), Some(1)),
        test_pool_format_pair(1, Some("hub a"), Some(1)),
        test_pool_format_pair(2, Some("HUB A"), Some(1)),
    ]
    .concat();
    let active = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let pairs = pool_format_pairs(&operations);
    let outcomes = run_pool_format_pairs(&pairs, &mut |_| {}, |_, _| {
        let count = active.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(count, Ordering::SeqCst);
        thread::sleep(Duration::from_millis(25));
        active.fetch_sub(1, Ordering::SeqCst);
        Ok(((0, "guid".into()), Ok(AdminOpResult::FormatNtfs)))
    });
    assert_eq!(outcomes.len(), 3);
    assert_eq!(peak.load(Ordering::SeqCst), 1);
}

#[test]
fn pool_format_runs_independent_pairs_and_records_failure_in_request_order() {
    let mut operations = [
        test_pool_format_pair(0, Some("HUB A"), Some(1)),
        test_pool_format_pair(1, Some("HUB B"), Some(1)),
    ]
    .concat();
    operations.push(AdminOp::ApplyProtection {
        backend_paths: vec![],
    });
    let inventory = ProtectionInventory::empty();
    let failed = AtomicBool::new(false);
    let active = AtomicUsize::new(0);
    let mut events = Vec::new();
    let response = execute_preflighted_admin_batch(
        &AdminBatchRequest { operations },
        || &inventory,
        &ProtectionInventory::empty,
        &mut |event| events.push(event.to_owned()),
        None,
        |pair, _, progress| {
            let AdminOp::FormatPoolMemberNtfs {
                expected_member_id: id,
                ..
            } = pair[0]
            else {
                unreachable!()
            };
            active.fetch_add(1, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(5);
            // Keep both workers active until they have entered. The timeout also catches serialization.
            while active.load(Ordering::SeqCst) < 2 {
                assert!(
                    Instant::now() < deadline,
                    "the pairs did not run concurrently"
                );
                thread::yield_now();
            }
            if *id == 1 {
                progress("failed");
                failed.store(true, Ordering::Release);
                return Err(WinError::InvalidInput("second pair failed".into()));
            }
            while !failed.load(Ordering::Acquire) {
                assert!(Instant::now() < deadline, "the second pair did not finish");
                thread::yield_now();
            }
            progress("mounted");
            Ok((
                (0, "new-guid".into()),
                Ok(AdminOpResult::MountToFolder(
                    crate::mount_ops::MountSwitchResult {
                        volume_guid: "new-guid".into(),
                        previous_drive_letter: None,
                        mount_folder: PathBuf::from("mount-0"),
                    },
                )),
            ))
        },
    );
    assert_eq!(events, ["failed", "mounted"]);
    assert!(matches!(response.results.as_slice(), [
        AdminOpResult::FormatNtfs,
        AdminOpResult::MountToFolder(mount),
        AdminOpResult::Error(error),
        AdminOpResult::Skipped(reason),
        AdminOpResult::Skipped(protection_reason),
    ] if mount.volume_guid == "new-guid"
        && error.contains("second pair failed")
        && reason == protection_reason));
}

#[test]
fn pool_format_parallel_batch_stops_before_any_progress_when_preflight_fails() {
    let request = AdminBatchRequest {
        operations: [
            test_pool_format_pair(0, None, None),
            test_pool_format_pair(1, None, None),
        ]
        .concat(),
    };
    let response = execute_admin_batch_with_inventory_progress(
        &request,
        ProtectionInventory::empty,
        &mut |event| panic!("preflight failure emitted progress: {event}"),
    );
    assert_eq!(response.results.len(), 4);
    assert!(response.results.iter().all(|result| matches!(result,
        AdminOpResult::Skipped(reason) if reason.contains("before any changes")
    )));
}

#[test]
fn legacy_pool_format_json_omits_concurrency_metadata() {
    let value = serde_json::json!({
        "op": "format_pool_member_ntfs",
        "volume_guid": "volume",
        "expected_pool_id": "pool",
        "expected_member_id": 0,
        "label": "WUP1",
        "cluster_bytes": 16384
    });
    let operation: AdminOp = serde_json::from_value(value).unwrap();
    assert!(matches!(
        &operation,
        AdminOp::FormatPoolMemberNtfs {
            concurrency_group: None,
            concurrency_limit: None,
            ..
        }
    ));
    let encoded = serde_json::to_value(operation).unwrap();
    assert!(encoded.get("concurrency_group").is_none());
    assert!(encoded.get("concurrency_limit").is_none());
}

#[test]
fn pool_member_format_progress_scopes_the_format_event() {
    let mut events = Vec::new();
    with_pool_member_format_progress(3, &mut |step| events.push(step.to_owned()), |emit| {
        emit("format_ntfs");
        emit("other_step");
    });
    assert_eq!(
        events,
        ["pool_format_verify:3", "pool_format_ntfs:3", "other_step"]
    );
}

#[test]
fn mixed_destructive_operations_preflight_before_mounting_for_each_format_operation() {
    // W-08: when at least two destructive operations are requested, every destructive kind participates in preflight; any invalid preflight skips the whole batch before a mount can create its folder.
    let temp = tempdir().unwrap();
    let mount_folder = temp.path().join("must-not-be-created");
    let mount = || AdminOp::MountToFolder {
        volume_guid: "not-a-volume-guid".into(),
        folder: mount_folder.clone(),
    };
    let invalid_format_ntfs = || AdminOp::FormatNtfs {
        volume_guid: "not-a-volume-guid".into(),
        label: "USB".into(),
        cluster_bytes: 16_384,
        expected_data: None,
        expected_fingerprint: None,
        storage_paths: Vec::new(),
    };
    let invalid_format_reviewed = || AdminOp::FormatReviewed {
        target: ReviewedVolume {
            volume_guid: "not-a-volume-guid".into(),
            fingerprint: "reviewed-fingerprint".into(),
            storage_paths: Vec::new(),
        },
        label: "USB".into(),
        cluster_bytes: 16_384,
    };
    let invalid_merge_disk = || AdminOp::MergeDiskNtfs {
        target: ReviewedDisk {
            disk_number: u32::MAX,
            disk_path: None,
            volumes: Vec::new(),
            storage_paths: Vec::new(),
        },
        label: "invalid/label".into(),
        cluster_bytes: 16_384,
    };
    let invalid_clear = || AdminOp::ClearVolume {
        target: ReviewedVolume {
            volume_guid: "not-a-volume-guid".into(),
            fingerprint: "reviewed-fingerprint".into(),
            storage_paths: Vec::new(),
        },
    };
    let destructive_pairs = vec![
        (
            vec![invalid_format_reviewed(), invalid_merge_disk()],
            "expected a volume GUID",
        ),
        (
            vec![invalid_format_ntfs(), invalid_merge_disk()],
            "expected a volume GUID",
        ),
        (
            vec![invalid_merge_disk(), invalid_format_ntfs()],
            "NTFS label",
        ),
        (
            vec![invalid_clear(), invalid_merge_disk()],
            "expected a volume GUID",
        ),
    ];

    for (pair, first_preflight_error) in destructive_pairs {
        let mut operations = vec![mount()];
        operations.extend(pair);
        let reads = AtomicUsize::new(0);
        let response =
            execute_admin_batch_with_inventory(&AdminBatchRequest { operations }, || {
                reads.fetch_add(1, Ordering::Relaxed);
                ProtectionInventory::read()
            });

        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(response.results.len(), 3);
        assert!(response
            .results
            .iter()
            .all(|result| matches!(result, AdminOpResult::Skipped(_))));
        assert!(matches!(
            &response.results[0],
            AdminOpResult::Skipped(reason) if reason.contains(first_preflight_error)
        ));
        assert!(!mount_folder.exists());
    }
}

#[test]
fn failed_single_merge_disk_operation_skips_a_following_mount() {
    // W-08: a failed single destructive operation returns Error and prevents later mount work, even when no destructive preflight is required.
    let temp = tempdir().unwrap();
    let mount_folder = temp.path().join("must-not-be-created");
    let request = AdminBatchRequest {
        operations: vec![
            AdminOp::MergeDiskNtfs {
                target: ReviewedDisk {
                    disk_number: u32::MAX,
                    disk_path: None,
                    volumes: Vec::new(),
                    storage_paths: Vec::new(),
                },
                label: "invalid/label".into(),
                cluster_bytes: 16_384,
            },
            AdminOp::MountToFolder {
                volume_guid: "not-a-volume-guid".into(),
                folder: mount_folder.clone(),
            },
        ],
    };

    let response = execute_admin_batch_with_inventory(&request, ProtectionInventory::read);

    assert_eq!(response.results.len(), 2);
    assert!(matches!(response.results[0], AdminOpResult::Error(_)));
    assert!(matches!(response.results[1], AdminOpResult::Skipped(_)));
    assert!(!mount_folder.exists());
}

#[test]
fn format_admin_storage_paths_still_trigger_volume_protection() {
    // Format requests carry the configured storage paths into the disk guard before formatting starts.
    let temp = tempdir().unwrap();
    let guid = crate::volumes::containing_volume_guid(temp.path()).unwrap();
    let target = crate::volumes::resolve_volume(&guid).unwrap();
    let storage_path = temp.path().join("future-backups");
    let operation = AdminOp::FormatNtfs {
        volume_guid: target.volume_guid.clone(),
        label: "USB".into(),
        cluster_bytes: 16_384,
        expected_data: None,
        expected_fingerprint: None,
        storage_paths: vec![storage_path.clone()],
    };
    let AdminOp::FormatNtfs { storage_paths, .. } = operation else {
        unreachable!();
    };

    assert!(ensure_storage_paths_outside(&[target], &storage_paths).is_err());
    assert!(!storage_path.exists());
}

#[test]
fn progress_file_must_be_a_named_sibling_of_the_request() {
    // The helper may only create the designated log beside the verified request.
    let temp = tempdir().unwrap();
    let (request_path, _) = exchange_paths(temp.path());
    let other_directory = temp.path().join("elsewhere");
    fs::create_dir(&other_directory).unwrap();
    let outside_path = other_directory.join(ExchangeDir::PROGRESS);
    let wrong_name = request_path.parent().unwrap().join("other.log");

    assert!(matches!(
        open_progress_file(&request_path, &outside_path),
        Err(WinError::InvalidInput(_))
    ));
    assert!(matches!(
        open_progress_file(&request_path, &wrong_name),
        Err(WinError::InvalidInput(_))
    ));
    assert!(!outside_path.exists());
    assert!(!wrong_name.exists());
}

#[test]
fn progress_file_creation_does_not_replace_a_preexisting_file() {
    // create_new protects the progress log from being redirected through a pre-seeded path.
    let temp = tempdir().unwrap();
    let (request_path, _) = exchange_paths(temp.path());
    let progress_path = request_path.parent().unwrap().join(ExchangeDir::PROGRESS);
    let existing = b"preserve this file";
    fs::write(&progress_path, existing).unwrap();

    assert!(open_progress_file(&request_path, &progress_path).is_err());
    assert_eq!(fs::read(progress_path).unwrap(), existing);
}

#[test]
fn progress_reader_relays_only_complete_utf8_lines_as_the_file_grows() {
    // A flushed partial line, including a split UTF-8 code point, stays pending until its newline arrives.
    let temp = tempdir().unwrap();
    let (request_path, _) = exchange_paths(temp.path());
    let progress_path = request_path.parent().unwrap().join(ExchangeDir::PROGRESS);
    let mut writer = open_progress_file(&request_path, &progress_path).unwrap();
    let mut reader = ProgressReader::default();
    let mut received = Vec::new();

    writer.write_all(b"STEP:Ready \xE2\x9C").unwrap();
    writer.flush().unwrap();
    reader
        .poll(&progress_path, &mut |step| received.push(step.to_owned()))
        .unwrap();
    assert!(received.is_empty());

    writer.write_all(b"\x93\nSTEP:done \xF0\x9F").unwrap();
    writer.flush().unwrap();
    reader
        .poll(&progress_path, &mut |step| received.push(step.to_owned()))
        .unwrap();
    assert_eq!(received, ["STEP:Ready \u{2713}"]);

    writer.write_all(b"\x9A\x80\n").unwrap();
    writer.flush().unwrap();
    reader
        .poll(&progress_path, &mut |step| received.push(step.to_owned()))
        .unwrap();
    assert_eq!(received, ["STEP:Ready \u{2713}", "STEP:done \u{1F680}"]);
}
