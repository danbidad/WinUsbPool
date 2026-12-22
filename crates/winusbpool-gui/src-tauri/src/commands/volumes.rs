use super::pools::{
    contains_storage_path, is_reparse_point, normalized_storage_path, real_directory,
};
use super::volume_ops::storage_paths;
use super::{background, background_logged, changed, require_unexpired};
use crate::{
    benchmark, benchmark::BenchmarkError, benchmark::VolumeBenchmarkProgress,
    benchmark::VolumeBenchmarkResult, diagnostics, fallible, i18n::is_ko, i18n::t, log::log,
    log::Level, state::AppState, state::RecoverLock, Result,
};
use serde::Serialize;
use std::{
    collections::BTreeSet, fs, io, os::windows::fs::OpenOptionsExt, path::Path, path::PathBuf,
    sync::atomic::AtomicBool, sync::atomic::Ordering, time::Duration, time::Instant,
};
use tauri::{AppHandle, Emitter, Manager, State};
use usbpool_core::{v6::SUPERBLOCK_FILE, SuperblockV6};
use usbpool_win::{
    backup::inspect_quick_reviewed_data_with_progress,
    backup::inspect_quick_reviewed_disk_volume_with_progress, backup::ExistingDataReport,
    backup::InspectProgress, volumes, volumes::BusKind, volumes::DriveKind, volumes::VolumeInfo,
};
use uuid::Uuid;

pub(super) fn usb(v: &VolumeInfo) -> bool {
    matches!(v.bus_type, BusKind::Usb | BusKind::Sd | BusKind::Mmc)
        || v.drive_type == DriveKind::Removable
}

#[tauri::command]
pub async fn list_volumes(include_empty_readers: bool) -> Result<Vec<VolumeInfo>> {
    background("list_volumes", move || {
        Ok(fallible(volumes::list_volumes(include_empty_readers))?
            .into_iter()
            .filter(usb)
            .collect())
    })
    .await
}

#[tauri::command]
pub async fn benchmark_volumes(
    app: AppHandle,
    state: State<'_, AppState>,
    volume_guids: Vec<String>,
) -> Result<Vec<VolumeBenchmarkResult>> {
    let run = state.begin_benchmark()?;
    background("benchmark_volumes", move || {
        let state = app.state::<AppState>();
        // The existing storage lock also makes orderly app shutdown wait for scratch cleanup.
        let _operation = state.begin_operation_named(t("USB 벤치마크", "USB benchmark"))?;
        let cancelled = || run.is_cancelled() || state.exiting.load(Ordering::Acquire);
        let mut seen = BTreeSet::new();
        let requests: Vec<_> = volume_guids
            .into_iter()
            .filter(|guid| seen.insert(guid.to_ascii_lowercase()))
            .collect();
        let total = requests.len();
        let run_id = Uuid::new_v4().to_string();
        let mut results = Vec::new();
        if total == 0 {
            return Ok(results);
        }
        let inventory = if cancelled() {
            Vec::new()
        } else {
            fallible(volumes::list_volumes(true))?
        };
        let active_volumes = if cancelled() {
            BTreeSet::new()
        } else {
            state.mounted_benchmark_volumes()
        };
        for (position, guid) in requests.into_iter().enumerate() {
            let volume = inventory
                .iter()
                .find(|volume| volume.volume_guid.eq_ignore_ascii_case(&guid));
            let mut event = VolumeBenchmarkProgress {
                run_id: run_id.clone(),
                volume_guid: volume.map_or(guid, |volume| volume.volume_guid.clone()),
                label: volume.map_or_else(String::new, |volume| volume.label.clone()),
                index: position + 1,
                total,
                stage: String::new(),
                result: None,
                error: None,
            };
            let measured = benchmark::check_cancelled(&cancelled).and_then(|()| {
                let volume = volume
                    .filter(|volume| usb(volume) && volume.has_media)
                    .ok_or_else(|| {
                        BenchmarkError::Failed(
                            t(
                                "연결된 USB 볼륨을 찾을 수 없어요.",
                                "No connected USB volume was found.",
                            )
                            .into_owned(),
                        )
                    })?;
                volume
                    .ensure_mutable()
                    .map_err(|error| BenchmarkError::Failed(error.to_string()))?;
                let active = active_volumes.contains(&volume.volume_guid.to_ascii_lowercase());
                benchmark::run(volume, active, &cancelled, |stage| {
                    stage.clone_into(&mut event.stage);
                    let _ = app.emit("volume://benchmark-progress", &event);
                })
            });
            match measured {
                Ok(result) => {
                    state
                        .benchmark_results
                        .lock_recover()
                        .insert(result.volume_guid.clone(), result.clone());
                    "done".clone_into(&mut event.stage);
                    event.result = Some(result.clone());
                    results.push(result);
                }
                Err(BenchmarkError::Failed(error)) => {
                    "error".clone_into(&mut event.stage);
                    event.error = Some(error);
                }
                Err(BenchmarkError::Cancelled) => {
                    "cancelled".clone_into(&mut event.stage);
                    let _ = app.emit("volume://benchmark-progress", &event);
                    break;
                }
            }
            let _ = app.emit("volume://benchmark-progress", &event);
        }
        Ok(results)
    })
    .await
}

#[tauri::command]
pub fn cancel_volume_benchmark(state: State<'_, AppState>) -> Result<()> {
    state.cancel_benchmark();
    Ok(())
}

#[tauri::command]
pub fn list_volume_benchmarks(state: State<'_, AppState>) -> Result<Vec<VolumeBenchmarkResult>> {
    Ok(state
        .benchmark_results
        .lock_recover()
        .values()
        .cloned()
        .collect())
}

pub(super) fn volume(guid: &str) -> Result<VolumeInfo> {
    let v = fallible(volumes::resolve_volume(guid))?;
    if !v.volume_guid.eq_ignore_ascii_case(guid) || !v.has_media {
        return Err(t(
            "연결된 볼륨의 GUID가 필요해요.",
            "Enter the GUID of a connected volume.",
        )
        .into_owned());
    }
    Ok(v)
}

#[tauri::command]
pub async fn reset_volume_assignment(
    app: AppHandle,
    volume_guid: String,
    pool_id: String,
    member_id: u32,
) -> Result<()> {
    require_unexpired()?;
    background("reset_volume_assignment", move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let v = volume(&volume_guid)?;
        fallible(v.ensure_mutable())?;
        if !usb(&v) {
            return Err(t(
                "USB 또는 이동식 볼륨을 선택해 주세요.",
                "Select a USB or removable volume.",
            )
            .into_owned());
        }
        if !v.pool_membership.as_ref().is_some_and(|membership| {
            membership.pool_id == pool_id && membership.member_id == member_id
        }) {
            return Err(volume_assignment_changed());
        }
        let config = state.config();
        if config.pools.iter().any(|pool| pool.pool_id == pool_id) {
            return Err(t(
                "등록된 풀에서는 멤버 대피로 할당을 해제해 주세요.",
                "Unregister the pool before releasing a member.",
            )
            .into_owned());
        }

        let root = Path::new(&v.volume_guid);
        let source = reset_assignment_source(root, &pool_id, member_id)?;
        let path = normalized_storage_path(&source);
        if storage_paths(&config)
            .iter()
            .any(|configured| contains_storage_path(&path, &normalized_storage_path(configured)))
        {
            return Err(t(
                "이 볼륨의 풀 저장소에 앱 저장 경로가 있어요.",
                "An application storage path is inside this member's storage.",
            )
            .into_owned());
        }
        let archive_name = format!("usbpool-reset-{}", Uuid::new_v4());
        let archive = if source == root.join(".usbpool") {
            root.join(archive_name)
        } else {
            root.join(format!("{archive_name}.bin"))
        };
        fallible(fs::rename(&source, &archive))?;
        let guid = v.volume_guid.to_ascii_lowercase();
        if config.volume_record(&guid).is_some_and(|record| {
            record.last_pool_id.as_deref() == Some(&pool_id)
                && record.last_member_id == Some(member_id)
        }) {
            if let Err(error) = state.update_config(|cfg| {
                if let Some(record) = cfg.volume_registry.get_mut(&guid) {
                    record.last_pool_id = None;
                    record.last_member_id = None;
                }
            }) {
                let rollback = fs::rename(&archive, &source);
                changed(&app);
                return match rollback {
                    Ok(()) => Err(error),
                    Err(rollback) => Err(format!("{error} / {}: {rollback}", archive.display())),
                };
            }
        }
        changed(&app);
        Ok(())
    })
    .await
}

pub(super) fn volume_assignment_changed() -> String {
    t(
        "볼륨의 풀 할당이 바뀌었어요. 목록을 새로 고친 뒤 다시 시도해 주세요.",
        "The volume's pool assignment changed. Refresh the list and try again.",
    )
    .into_owned()
}

pub(super) fn reset_assignment_source(
    root: &Path,
    pool_id: &str,
    member_id: u32,
) -> Result<PathBuf> {
    const FILE_SHARE_READ: u32 = 1;
    let mut source = None;
    let container = root.join(".usbpool");
    match fs::symlink_metadata(&container) {
        Ok(meta) if !real_directory(&meta) => return Err(volume_assignment_changed()),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.to_string()),
    }
    for directory in [&container, root] {
        let marker = directory.join(SUPERBLOCK_FILE);
        match fs::symlink_metadata(&marker) {
            Ok(meta) if !meta.is_file() || is_reparse_point(&meta) => {
                return Err(volume_assignment_changed());
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.to_string()),
        }
        let block = fallible(SuperblockV6::decode(&fallible(fs::read(&marker))?))?;
        if source.is_some() || block.pool_id_string() != pool_id || block.member_id != member_id {
            return Err(volume_assignment_changed());
        }
        let mut file = fallible(
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(FILE_SHARE_READ)
                .open(&marker),
        )?;
        let mut bytes = Vec::new();
        fallible(std::io::Read::read_to_end(&mut file, &mut bytes))?;
        if fallible(SuperblockV6::decode(&bytes))? != block {
            return Err(volume_assignment_changed());
        }
        source = Some(if directory == root {
            marker
        } else {
            container.clone()
        });
    }
    source.ok_or_else(volume_assignment_changed)
}

#[tauri::command]
pub async fn inspect_volume_data(
    app: AppHandle,
    volume_guid: String,
    job_id: Option<String>,
) -> Result<ExistingDataReport> {
    let start = if is_ko() {
        format!("볼륨 검사 시작 · {volume_guid}")
    } else {
        format!("Volume inspection started · {volume_guid}")
    };
    background_logged(
        app.clone(),
        "inspect_volume_data",
        [
            start.into(),
            t("볼륨 검사를 완료했어요.", "Volume inspection completed."),
            t("볼륨 검사 실패", "Volume inspection failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let job = job_id.map(|id| state.job(id)).transpose()?;
            if let Some(job) = &job {
                job.progress(
                    &app,
                    &t("기존 데이터 검사", "Checking existing data"),
                    0,
                    0,
                    true,
                );
            }
            let v = volume(&volume_guid)?;
            fallible(v.ensure_formattable())?;
            let no_cancel = AtomicBool::new(false);
            let show_progress = |p: &InspectProgress| {
                if let Some(job) = &job {
                    let phase = if is_ko() {
                        format!("기존 데이터 검사 · {}개 파일", p.files)
                    } else {
                        format!("Checking existing data · {} files", p.files)
                    };
                    job.progress_step(&app, "inspect_volumes", &phase, p.bytes, 0, true);
                }
            };
            let mut last = Instant::now();
            let report = fallible(inspect_quick_reviewed_data_with_progress(
                Path::new(&v.volume_guid),
                job.as_ref().map_or(&no_cancel, |job| job.cancel.as_ref()),
                |p| {
                    if inspection_tick(&mut last) {
                        show_progress(p);
                    }
                },
            ))?;
            show_progress(&InspectProgress {
                files: report.user_file_count,
                dirs: report.user_dir_count,
                bytes: report.user_total_bytes,
            });
            log_volume_inspection(&app, "inspect_volume_data", &v, Some(&report));
            Ok(report)
        },
    )
    .await
}

#[derive(Serialize)]
pub struct DiskVolumeDataReport {
    volume_guid: String,
    label: String,
    readable: bool,
    report: Option<ExistingDataReport>,
}

#[derive(Serialize)]
pub struct DiskDataReport {
    disk_number: u32,
    disk_total_bytes: u64,
    disk_partition_count: u32,
    product_name: String,
    volumes: Vec<DiskVolumeDataReport>,
    has_usbpool_dir: bool,
    has_pool_manifest: bool,
    orphan_usbpool_volume_guids: Vec<String>,
    total_user_file_count: u64,
    total_user_dir_count: u64,
    total_user_bytes: u64,
}

#[tauri::command]
pub async fn cleanup_orphan_usbpool_dir(app: AppHandle, volume_guid: String) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "cleanup_orphan_usbpool_dir",
        [
            t(
                "불완전한 .usbpool 폴더 정리를 시작했어요.",
                "Started cleaning up incomplete .usbpool folder.",
            ),
            t(
                "불완전한 .usbpool 폴더를 정리했어요.",
                "Cleaned up incomplete .usbpool folder.",
            ),
            t(
                "불완전한 .usbpool 폴더 정리 실패",
                "Failed to clean up incomplete .usbpool folder",
            ),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let config = state.config();
            let v = volume(&volume_guid)?;
            if v.disk_only || v.is_system_protected || !usb(&v) {
                return Err(t(
                    "정리할 수 없는 볼륨이에요.",
                    "This volume cannot be cleaned up.",
                )
                .into_owned());
            }
            let root = Path::new(&v.volume_guid);
            // An older pool marker still protects its data from orphan cleanup.
            if fallible(root.join(".usbpool").join("pool.json").try_exists())?
                || fallible(root.join("pool.json").try_exists())?
            {
                return Err(t(
                    "기존 풀 저장소가 있어 정리할 수 없어요.",
                    "Existing pool storage prevents cleanup.",
                )
                .into_owned());
            }
            let usbpool_path = normalized_storage_path(&root.join(".usbpool"));
            let app_paths: Vec<PathBuf> = storage_paths(&config)
                .into_iter()
                .map(|p| normalized_storage_path(&p))
                .collect();
            if app_paths
                .iter()
                .any(|configured| contains_storage_path(&usbpool_path, configured))
            {
                return Err(t(
                    "앱 저장소 경로와 겹치는 폴더는 정리할 수 없어요.",
                    "Cannot clean up a folder that overlaps app storage paths.",
                )
                .into_owned());
            }
            fallible(usbpool_win::backup::remove_orphan_usbpool_dir(root))?;
            changed(&app);
            Ok(())
        },
    )
    .await
}

#[tauri::command]
pub async fn delete_volume_usbpool_dir(app: AppHandle, volume_guid: String) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "delete_volume_usbpool_dir",
        [
            t(".usbpool 삭제를 시작했어요.", "Started deleting .usbpool."),
            t(".usbpool을 삭제했어요.", "Deleted .usbpool."),
            t(".usbpool 삭제 실패", "Failed to delete .usbpool"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let v = volume(&volume_guid)?;
            if v.disk_only || v.is_system_protected || !usb(&v) {
                return Err(t(
                    "이 볼륨의 .usbpool은 삭제할 수 없어요.",
                    "Cannot delete .usbpool on this volume.",
                )
                .into_owned());
            }
            let config = state.config();
            let registered = |id: &str| config.pools.iter().any(|pool| pool.pool_id == id);
            let registered_error = || {
                t(
                    "등록된 풀에 속한 볼륨의 .usbpool은 삭제할 수 없어요. 먼저 풀을 등록 해제해 주세요.",
                    "Cannot delete .usbpool on a registered pool member. Unregister the pool first.",
                )
                .into_owned()
            };
            if v.pool_membership
                .as_ref()
                .is_some_and(|membership| registered(&membership.pool_id))
            {
                return Err(registered_error());
            }

            let root = Path::new(&v.volume_guid);
            let container = root.join(".usbpool");
            let direct_marker = root.join(SUPERBLOCK_FILE);
            let has_container = match fs::symlink_metadata(&container) {
                Ok(meta) if real_directory(&meta) => true,
                Ok(_) => {
                    return Err(t(
                        ".usbpool이 실제 폴더가 아니어서 삭제할 수 없어요.",
                        "Cannot delete .usbpool because it is not a real directory.",
                    )
                    .into_owned());
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => false,
                Err(error) => return Err(error.to_string()),
            };
            let has_direct_marker = match fs::symlink_metadata(&direct_marker) {
                Ok(meta) if meta.is_file() && !is_reparse_point(&meta) => true,
                Ok(_) => {
                    return Err(t(
                        "볼륨 루트의 superblock.bin이 일반 파일이 아니어서 삭제할 수 없어요.",
                        "Cannot delete superblock.bin at the volume root because it is not a regular file.",
                    )
                    .into_owned());
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => false,
                Err(error) => return Err(error.to_string()),
            };
            if has_container {
                let path = normalized_storage_path(&container);
                if storage_paths(&config).iter().any(|configured| {
                    let configured = normalized_storage_path(configured);
                    contains_storage_path(&path, &configured)
                }) {
                    return Err(t(
                        "앱 저장소 경로와 겹치는 .usbpool 폴더는 삭제할 수 없어요.",
                        "Cannot delete a .usbpool folder that overlaps app storage paths.",
                    )
                    .into_owned());
                }
            }
            let read_assignment = |marker: &Path| -> Result<Option<(String, u32)>> {
                let bytes = match fs::read(marker) {
                    Ok(bytes) => bytes,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(error) => return Err(error.to_string()),
                };
                let Ok(block) = SuperblockV6::decode(&bytes) else {
                    return Ok(None);
                };
                let pool_id = block.pool_id_string();
                if registered(&pool_id) {
                    return Err(registered_error());
                }
                Ok(Some((pool_id, block.member_id)))
            };
            let nested = if has_container {
                read_assignment(&container.join(SUPERBLOCK_FILE))?
            } else {
                None
            };
            let direct = if has_direct_marker {
                read_assignment(&direct_marker)?
            } else {
                None
            };

            let mut deleted = Vec::new();
            let deletion = (|| -> Result<()> {
                if has_container {
                    fallible(fs::remove_dir_all(&container))?;
                    deleted.extend(nested);
                }
                if has_direct_marker {
                    fallible(fs::remove_file(&direct_marker))?;
                    deleted.extend(direct);
                }
                Ok(())
            })();
            let guid = v.volume_guid.to_ascii_lowercase();
            let matches_deleted = |record: &crate::config::ManagedVolumeRecord| {
                deleted.iter().any(|(id, member)| {
                    record.last_pool_id.as_deref() == Some(id.as_str())
                        && record.last_member_id == Some(*member)
                })
            };
            let registry = if config.volume_record(&guid).is_some_and(matches_deleted) {
                state
                    .update_config(|cfg| {
                        if let Some(record) = cfg.volume_registry.get_mut(&guid) {
                            if matches_deleted(record) {
                                record.last_pool_id = None;
                                record.last_member_id = None;
                            }
                        }
                    })
                    .map(|_| ())
            } else {
                Ok(())
            };
            changed(&app);
            deletion.and(registry)
        },
    )
    .await
}

#[tauri::command]
pub async fn inspect_disk_data(
    app: AppHandle,
    disk_number: u32,
    job_id: Option<String>,
) -> Result<DiskDataReport> {
    let start = if is_ko() {
        format!("디스크 {disk_number} 검사 시작")
    } else {
        format!("Disk {disk_number} inspection started")
    };
    background_logged(
        app.clone(),
        "inspect_disk_data",
        [
            start.into(),
            t("디스크 검사를 완료했어요.", "Disk inspection completed."),
            t("디스크 검사 실패", "Disk inspection failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let job = job_id.map(|id| state.job(id)).transpose()?;
            if let Some(job) = &job {
                job.progress_step(
                    &app,
                    "check_target",
                    &t("대상 디스크 확인", "Checking target disk"),
                    0,
                    0,
                    true,
                );
            }
            let cfg = state.config();
            let volumes = fallible(volumes::ensure_disk_mergeable(
                disk_number,
                &storage_paths(&cfg),
            ))?;
            let mut disk = DiskDataReport {
                disk_number,
                disk_total_bytes: volumes[0].disk_total_bytes,
                disk_partition_count: volumes[0].disk_partition_count,
                product_name: volumes
                    .iter()
                    .find(|v| !v.product_name.is_empty())
                    .map(|v| v.product_name.clone())
                    .unwrap_or_default(),
                volumes: Vec::with_capacity(volumes.len()),
                has_usbpool_dir: false,
                has_pool_manifest: false,
                orphan_usbpool_volume_guids: Vec::new(),
                total_user_file_count: 0,
                total_user_dir_count: 0,
                total_user_bytes: 0,
            };
            let no_cancel = AtomicBool::new(false);
            let cancel = job.as_ref().map_or(&no_cancel, |job| job.cancel.as_ref());
            let total = volumes.len();
            for (index, volume) in volumes.into_iter().enumerate() {
                let root = Path::new(&volume.volume_guid);
                let label = if volume.label.is_empty() {
                    &volume.volume_guid
                } else {
                    &volume.label
                };
                let number = index + 1;
                let show_progress = |p: &InspectProgress| {
                    if let Some(job) = &job {
                        let phase = if is_ko() {
                            format!("볼륨 {number}/{total} ({label}) 검사 · {}개 파일", p.files)
                        } else {
                            format!(
                                "Checking volume {number}/{total} ({label}) · {} files",
                                p.files
                            )
                        };
                        job.progress_step(&app, "inspect_volumes", &phase, p.bytes, 0, true);
                    }
                };
                show_progress(&InspectProgress::default());
                let mut last = Instant::now();
                let report = if volume.disk_only {
                    None
                } else {
                    fallible(inspect_quick_reviewed_disk_volume_with_progress(
                        root,
                        cancel,
                        |p| {
                            if inspection_tick(&mut last) {
                                show_progress(p);
                            }
                        },
                    ))?
                };
                log_volume_inspection(&app, "inspect_disk_data", &volume, report.as_ref());
                if let Some(report) = &report {
                    show_progress(&InspectProgress {
                        files: report.user_file_count,
                        dirs: report.user_dir_count,
                        bytes: report.user_total_bytes,
                    });
                    disk.has_usbpool_dir |= report.has_usbpool_dir;
                    disk.has_pool_manifest |= report.has_pool_manifest;
                    if report.has_usbpool_dir && !report.has_pool_manifest {
                        disk.orphan_usbpool_volume_guids
                            .push(volume.volume_guid.clone());
                    }
                    disk.total_user_file_count += report.user_file_count;
                    disk.total_user_dir_count += report.user_dir_count;
                    disk.total_user_bytes += report.user_total_bytes;
                } else if !volume.disk_only {
                    let usbpool_dir = root.join(".usbpool");
                    let has_dir = usbpool_dir.is_dir();
                    let has_manifest = has_dir && usbpool_dir.join(SUPERBLOCK_FILE).is_file();
                    disk.has_usbpool_dir |= has_dir;
                    disk.has_pool_manifest |= has_manifest;
                    if has_dir && !has_manifest {
                        disk.orphan_usbpool_volume_guids
                            .push(volume.volume_guid.clone());
                    }
                }
                disk.volumes.push(DiskVolumeDataReport {
                    volume_guid: volume.volume_guid,
                    label: volume.label,
                    readable: report.is_some(),
                    report,
                });
            }
            if let Some(job) = &job {
                job.check()?;
            }
            Ok(disk)
        },
    )
    .await
}

pub(super) fn inspection_tick(last: &mut Instant) -> bool {
    let now = Instant::now();
    if now.duration_since(*last) < Duration::from_millis(150) {
        return false;
    }
    *last = now;
    true
}

fn log_volume_inspection(
    app: &AppHandle,
    command: &str,
    volume: &VolumeInfo,
    report: Option<&ExistingDataReport>,
) {
    let identity = format!("{} ({})", volume.volume_guid, volume.label);
    let (level, message) = match report {
        Some(report) => {
            let counts = report.user_data_counts();
            (
                Level::Info,
                if is_ko() {
                    format!(
                        "{identity} · 파일 {}개 · 폴더 {}개 · {}바이트",
                        counts.files, counts.dirs, counts.bytes
                    )
                } else {
                    format!(
                        "{identity} · {} files · {} folders · {} bytes",
                        counts.files, counts.dirs, counts.bytes
                    )
                },
            )
        }
        None => (
            Level::Warn,
            if is_ko() {
                format!("{identity} · 접근 불가")
            } else {
                format!("{identity} · Inaccessible")
            },
        ),
    };
    diagnostics::log(command, format_args!("{message}"));
    log(app, level, message);
}
