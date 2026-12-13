#![cfg(windows)]

use std::{
    fs::{self, FileTimes, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

#[path = "phase3b/windows_test_support.rs"]
mod windows_test_support;

use usbpool_win::{
    backup::{
        backup_reviewed_volume_data_detailed, backup_volume_data_detailed,
        inspect_quick_reviewed_data, BackupOptions, BackupPhase, BackupPhaseProgress,
        BackupVerificationLevel,
    },
    WinError,
};
use windows_test_support::{cross_volume_dirs, CROSS_VOLUME_REQUIREMENT};

const GUID: &str = r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\";
const MIB: usize = 1024 * 1024;

fn reported_phases(events: &[BackupPhaseProgress]) -> Vec<BackupPhase> {
    let mut phases: Vec<_> = events.iter().map(|event| event.phase).collect();
    phases.dedup();
    phases
}

#[test]
fn phase_reads_and_progress_match_large_and_small_files() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let large = temp.source.path().join("large");
    let small = temp.source.path().join("small");
    fs::create_dir(&large).unwrap();
    fs::create_dir(&small).unwrap();
    let large_bytes = 3 * MIB + 123;
    fs::write(large.join("payload.bin"), vec![0x5a; large_bytes]).unwrap();
    let mut small_bytes = 0;
    for i in 0..64 {
        let bytes = i * 11;
        fs::write(small.join(format!("{i}.bin")), vec![0x2a; bytes]).unwrap();
        small_bytes += bytes;
    }
    fs::create_dir(small.join(".usbpool")).unwrap();
    fs::write(small.join(".usbpool/ignored.bin"), b"ignored").unwrap();

    for (source, files, bytes) in [(&large, 1, large_bytes), (&small, 64, small_bytes)] {
        let bytes = bytes as u64;
        for immutable_snapshot in [false, true] {
            use BackupPhase::*;
            let mut expected_phases = vec![PreInspect, Copy, VerifyDestination];
            if !immutable_snapshot {
                expected_phases.push(VerifySource);
            }
            expected_phases.push(Completed);

            let mut events = Vec::new();
            let report = backup_volume_data_detailed(
                source,
                GUID,
                "phase-metrics",
                temp.backup.path(),
                BackupOptions { immutable_snapshot },
                &AtomicBool::new(false),
                |event| events.push(event),
            )
            .unwrap_or_else(|error| {
                panic!("{files} files, immutable={immutable_snapshot}: {error}")
            });
            assert_eq!(report.manifest.total_bytes, bytes);
            assert_eq!(report.manifest.file_count, files);
            assert_eq!(reported_phases(&events), expected_phases);
            assert_eq!(
                report
                    .phases
                    .iter()
                    .map(|metrics| metrics.phase)
                    .collect::<Vec<_>>(),
                expected_phases
            );

            let mut source_read = 0;
            let mut dest_read = 0;
            for metrics in &report.phases {
                let phase_events: Vec<_> = events
                    .iter()
                    .filter(|event| event.phase == metrics.phase)
                    .collect();
                let last = phase_events.last().unwrap();
                if metrics.phase == Completed {
                    assert_eq!(phase_events.len(), 1);
                    assert_eq!(metrics.bytes_read, 0);
                    assert_eq!(metrics.files_processed, 0);
                    assert_eq!(last.elapsed_ms, report.total_elapsed_ms);
                } else {
                    assert_eq!(phase_events[0].phase_read_bytes, 0);
                    assert_eq!(metrics.bytes_read, bytes);
                    assert_eq!(metrics.files_processed, files);
                    assert!(last.elapsed_ms <= metrics.elapsed_ms);
                    assert!(phase_events.windows(2).all(|pair| {
                        pair[0].elapsed_ms <= pair[1].elapsed_ms
                            && pair[0].files_done <= pair[1].files_done
                            && pair[0].bytes_done <= pair[1].bytes_done
                    }));
                }
                assert_eq!(
                    metrics.bytes_written,
                    if metrics.phase == Copy { bytes } else { 0 }
                );
                match metrics.phase {
                    PreInspect | Copy | VerifySource => source_read += bytes,
                    VerifyDestination => dest_read += bytes,
                    _ => {}
                }
                assert_eq!(last.phase_read_bytes, metrics.bytes_read);
                assert_eq!(last.total_source_read_bytes, source_read);
                assert_eq!(last.total_dest_read_bytes, dest_read);
                assert_eq!((last.files_done, last.files_total), (files, files));
                assert_eq!((last.bytes_done, last.bytes_total), (bytes, bytes));
                assert!(!last.cancelled);
            }
            assert_eq!(
                report.total_source_read_bytes,
                bytes * if immutable_snapshot { 2 } else { 3 }
            );
            assert_eq!(report.total_dest_read_bytes, bytes);
            assert!(report
                .manifest
                .backup_dir
                .join("backup_manifest.json")
                .is_file());
        }
    }
}

#[test]
fn quick_reviewed_backup_still_hashes_source_before_copy() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path();
    fs::write(source.join("payload.bin"), b"reviewed").unwrap();
    let cancel = AtomicBool::new(false);
    let review = inspect_quick_reviewed_data(source, &cancel).unwrap();

    let report = backup_reviewed_volume_data_detailed(
        source,
        GUID,
        "quick-reviewed",
        temp.backup.path(),
        &review.fingerprint,
        BackupOptions::default(),
        &cancel,
        |_| {},
    )
    .unwrap();
    assert_eq!(report.phases[0].phase, BackupPhase::PreInspect);
    assert_eq!(report.phases[0].bytes_read, 8);
    assert_eq!(report.total_source_read_bytes, 24);
    assert_eq!(report.total_dest_read_bytes, 8);
    assert_eq!(
        report.manifest.validate_verification_level().unwrap(),
        BackupVerificationLevel::ContentHashes
    );
}

fn change_first_byte_preserving_size_and_modified_time(path: &Path) {
    let before = fs::metadata(path).unwrap();
    let modified = before.modified().unwrap();
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.write_all(b"X").unwrap();
    file.set_times(FileTimes::new().set_modified(modified))
        .unwrap();
    drop(file);
    let after = fs::metadata(path).unwrap();
    assert_eq!(after.len(), before.len());
    assert_eq!(after.modified().unwrap(), modified);
}

#[test]
fn copy_hash_detects_same_size_source_change_after_inspection() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path();
    let file = source.join("payload.bin");
    for immutable_snapshot in [false, true] {
        fs::write(&file, b"original").unwrap();
        let mut changed = false;
        let result = backup_volume_data_detailed(
            source,
            GUID,
            "copy-hash",
            temp.backup.path(),
            BackupOptions { immutable_snapshot },
            &AtomicBool::new(false),
            |progress| {
                if progress.phase == BackupPhase::Copy && !changed {
                    change_first_byte_preserving_size_and_modified_time(&file);
                    changed = true;
                }
            },
        );
        assert!(changed);
        assert!(matches!(
            result,
            Err(WinError::CommandFailed(message)) if message.contains("copied file does not match the manifest")
        ));
        assert_eq!(fs::read_dir(temp.backup.path()).unwrap().count(), 0);
    }
}

#[test]
fn default_backup_detects_same_size_source_change_after_copy() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path();
    let file = source.join("payload.bin");
    fs::write(&file, b"original").unwrap();
    let mut events = Vec::new();
    let mut changed = false;
    let result = backup_volume_data_detailed(
        source,
        GUID,
        "source-change",
        temp.backup.path(),
        BackupOptions::default(),
        &AtomicBool::new(false),
        |progress| {
            if progress.phase == BackupPhase::VerifyDestination && !changed {
                change_first_byte_preserving_size_and_modified_time(&file);
                changed = true;
            }
            events.push(progress);
        },
    );
    assert!(changed);
    assert!(matches!(
        result,
        Err(WinError::CommandFailed(message)) if message == "source files changed during backup"
    ));
    let last = events.last().unwrap();
    assert_eq!(last.phase, BackupPhase::VerifySource);
    assert_eq!(last.phase_read_bytes, 8);
    assert_eq!(last.total_source_read_bytes, 24);
    assert_eq!(last.total_dest_read_bytes, 8);
    assert_eq!(fs::read_dir(temp.backup.path()).unwrap().count(), 0);
}

fn only_backup_dir(root: &Path) -> PathBuf {
    let mut entries = fs::read_dir(root).unwrap();
    let backup_dir = entries.next().unwrap().unwrap().path();
    assert!(entries.next().is_none());
    backup_dir
}

#[test]
fn destination_corruption_is_detected_with_or_without_snapshot() {
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path();
    fs::write(source.join("payload.bin"), b"original").unwrap();
    for immutable_snapshot in [false, true] {
        let mut changed = false;
        let mut events = Vec::new();
        let result = backup_volume_data_detailed(
            source,
            GUID,
            "destination-change",
            temp.backup.path(),
            BackupOptions { immutable_snapshot },
            &AtomicBool::new(false),
            |progress| {
                if progress.phase == BackupPhase::VerifyDestination && !changed {
                    let file = only_backup_dir(temp.backup.path()).join("data/payload.bin");
                    change_first_byte_preserving_size_and_modified_time(&file);
                    changed = true;
                }
                events.push(progress);
            },
        );
        assert!(changed);
        assert!(matches!(
            result,
            Err(WinError::CommandFailed(message)) if message.contains("file content does not match the manifest")
        ));
        let last = events.last().unwrap();
        assert_eq!(last.phase, BackupPhase::VerifyDestination);
        assert_eq!(last.total_dest_read_bytes, 8);
        assert_eq!(fs::read_dir(temp.backup.path()).unwrap().count(), 0);
    }
}

#[test]
fn cancelling_mid_file_stops_each_work_phase() {
    use BackupPhase::*;
    let temp = cross_volume_dirs().expect(CROSS_VOLUME_REQUIREMENT);
    let source = temp.source.path();
    let bytes = 3 * MIB;
    fs::write(source.join("large.bin"), vec![0x5a; bytes]).unwrap();

    let phases = [PreInspect, Copy, VerifyDestination, VerifySource];
    for (index, &phase) in phases.iter().enumerate() {
        let cancel = AtomicBool::new(false);
        let mut events = Vec::new();
        let result = backup_volume_data_detailed(
            source,
            GUID,
            "cancel",
            temp.backup.path(),
            BackupOptions::default(),
            &cancel,
            |progress| {
                if progress.phase == phase && progress.phase_read_bytes > 0 {
                    assert_eq!(progress.files_done, 0);
                    assert!(progress.phase_read_bytes < bytes as u64);
                    cancel.store(true, Ordering::Relaxed);
                }
                events.push(progress);
            },
        );
        assert!(
            matches!(result, Err(WinError::Cancelled)),
            "{phase:?}: {result:?}"
        );
        let (cancelled, earlier) = events.split_last().unwrap();
        assert_eq!(reported_phases(earlier), phases[..=index]);
        let interrupted = earlier.last().unwrap();
        assert_eq!(interrupted.phase, phase);
        assert_eq!(cancelled.phase, Cancelled);
        assert!(cancelled.cancelled);
        assert_eq!(cancelled.files_done, 0);
        assert_eq!(cancelled.phase_read_bytes, interrupted.phase_read_bytes);
        assert_eq!(
            cancelled.total_source_read_bytes,
            interrupted.total_source_read_bytes
        );
        assert_eq!(
            cancelled.total_dest_read_bytes,
            interrupted.total_dest_read_bytes
        );
        assert_eq!(fs::read_dir(temp.backup.path()).unwrap().count(), 0);
    }
}

#[test]
fn already_cancelled_backup_reports_cancellation_without_reading() {
    let temp = tempfile::tempdir().unwrap();
    let mut events = Vec::new();
    let result = backup_volume_data_detailed(
        &temp.path().join("missing-source"),
        GUID,
        "already-cancelled",
        &temp.path().join("backup"),
        BackupOptions::default(),
        &AtomicBool::new(true),
        |progress| events.push(progress),
    );
    assert!(matches!(result, Err(WinError::Cancelled)));
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].phase, BackupPhase::PreInspect);
    assert_eq!(events[1].phase, BackupPhase::Cancelled);
    assert!(events[1].cancelled);
    assert_eq!(events[1].total_source_read_bytes, 0);
    assert_eq!(events[1].total_dest_read_bytes, 0);
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);
}
