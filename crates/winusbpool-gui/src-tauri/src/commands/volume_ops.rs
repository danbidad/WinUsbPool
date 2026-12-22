use super::config::mount_root;
use super::errors::describe_member;
use super::pools::dos_path;
use super::volumes::{inspection_tick, usb, volume};
use super::{background, background_logged, changed, require_unexpired};
use crate::{
    config::GuiConfig, fallible, i18n::is_ko, i18n::t, log::log, log::Level, state::AppState,
    state::Job, state::RecoverLock, Result,
};
use serde::Deserialize;
use std::{
    borrow::Cow, collections::BTreeSet, fs, path::Path, path::PathBuf, sync::atomic::AtomicBool,
    time::Duration, time::Instant,
};
use tauri::{AppHandle, Manager};
use usbpool_win::{
    admin::run_admin_batch_with_progress, admin::AdminBatchRequest, admin::AdminOp,
    admin::AdminOpResult, admin::ReviewedDisk, admin::ReviewedDiskVolume, admin::ReviewedVolume,
    backup::backup_reviewed_volume_data, backup::inspect_data_for_fingerprint_with_progress,
    backup::inspect_quick_reviewed_disk_volume_with_progress,
    backup::inspect_reviewed_disk_volume_with_progress, backup::ExistingDataReport,
    backup::InspectProgress, mount_ops::validate_ntfs_format, volumes, volumes::VolumeInfo,
};
use uuid::Uuid;

fn needs_autoplay_suppression(op: &AdminOp) -> bool {
    matches!(
        op,
        AdminOp::MergeDiskNtfs { .. }
            | AdminOp::FormatNtfs { .. }
            | AdminOp::FormatReviewed { .. }
            | AdminOp::FormatPoolMemberNtfs { .. }
            | AdminOp::RestoreDriveLetter { .. }
            | AdminOp::MountToFolder { .. }
    )
}

pub(super) fn admin(state: &AppState, operations: Vec<AdminOp>) -> Result<Vec<AdminOpResult>> {
    let count = operations.len();
    let results = admin_with_partial_results(state, operations)?;
    if results.len() != count {
        return Err(t(
            "관리자 헬퍼의 응답 수가 올바르지 않아요.",
            "Unexpected number of responses from the admin helper.",
        )
        .into_owned());
    }
    Ok(results)
}

pub(super) fn admin_with_partial_results(
    state: &AppState,
    operations: Vec<AdminOp>,
) -> Result<Vec<AdminOpResult>> {
    admin_with_partial_results_and_progress(state, operations, &mut |_| {})
}

pub(super) fn admin_with_partial_results_and_progress(
    state: &AppState,
    operations: Vec<AdminOp>,
    on_progress: &mut dyn FnMut(&str),
) -> Result<Vec<AdminOpResult>> {
    let _autoplay = operations
        .iter()
        .any(needs_autoplay_suppression)
        .then(|| state.suppress_autoplay());
    let response = fallible(run_admin_batch_with_progress(
        &fallible(std::env::current_exe())?,
        &AdminBatchRequest { operations },
        on_progress,
    ))?;
    Ok(response.results)
}

fn admin_one(state: &AppState, op: AdminOp) -> Result<AdminOpResult> {
    match admin(state, vec![op])?.remove(0) {
        AdminOpResult::Error(error) | AdminOpResult::Skipped(error) => Err(error),
        result => Ok(result),
    }
}

fn admin_one_with_progress(
    state: &AppState,
    op: AdminOp,
    on_progress: &mut dyn FnMut(&str),
) -> Result<AdminOpResult> {
    let _autoplay = needs_autoplay_suppression(&op).then(|| state.suppress_autoplay());
    let response = fallible(run_admin_batch_with_progress(
        &fallible(std::env::current_exe())?,
        &AdminBatchRequest {
            operations: vec![op],
        },
        on_progress,
    ))?;
    match response.results.as_slice() {
        [AdminOpResult::Error(error) | AdminOpResult::Skipped(error)] => Err(error.clone()),
        [_] => Ok(response
            .results
            .into_iter()
            .next()
            .expect("one admin response")),
        _ => Err(t(
            "관리자 헬퍼의 응답 수가 올바르지 않아요.",
            "Unexpected number of responses from the admin helper.",
        )
        .into_owned()),
    }
}

pub(super) fn folder_name(value: &str) -> Result<&str> {
    let name = value.trim();
    let device = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    let numbered = ["COM", "LPT"].iter().any(|prefix| {
        device.strip_prefix(prefix).is_some_and(|s| {
            matches!(
                s,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    });
    if name.is_empty()
        || name.encode_utf16().count() > 80
        || name.ends_with('.')
        || name
            .chars()
            .any(|ch| ch.is_control() || r#"\/:*?"<>|%"#.contains(ch))
        || matches!(
            device.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        )
        || numbered
    {
        return Err(t(
            "Windows 폴더 이름으로 사용할 수 있는 이름을 입력해 주세요.",
            "Enter a valid Windows folder name.",
        )
        .into_owned());
    }
    Ok(name)
}

fn ensure_mount_switchable(state: &AppState, v: &VolumeInfo) -> Result<()> {
    fallible(v.ensure_mutable())?;
    if !usb(v) {
        return Err(t(
            "USB 또는 이동식 볼륨을 선택해 주세요.",
            "Select a USB or removable volume.",
        )
        .into_owned());
    }
    if let Some(membership) = &v.pool_membership {
        if state
            .mounts
            .lock_recover()
            .contains_key(&membership.pool_id)
            || state.mounting.lock_recover().contains(&membership.pool_id)
            || state.draining.lock_recover().contains(&membership.pool_id)
        {
            let message = t(
                "풀이 마운트된 상태에서는 마운트 경로를 바꿀 수 없어요. 먼저 안전 언마운트해 주세요.",
                "Safely unmount the pool before changing the mount path.",
            );
            return Err(message.into_owned());
        }
    }
    Ok(())
}

pub(super) fn managed_mount_path_key(path: &Path) -> String {
    let path = PathBuf::from(path.to_string_lossy().replace('/', "\\"));
    dos_path(&path)
        .components()
        .collect::<PathBuf>()
        .to_string_lossy()
        .to_lowercase()
}

pub(super) fn folder_mount_available_with(
    cfg: &GuiConfig,
    folder: &Path,
    current_guid: &str,
    requested_guid: &str,
    volume_exists: impl FnOnce(&str) -> Result<bool>,
) -> Result<bool> {
    if current_guid.eq_ignore_ascii_case(requested_guid) {
        return Ok(true);
    }
    if volume_exists(current_guid)? {
        return Ok(false);
    }
    let folder_key = managed_mount_path_key(folder);
    let registered = cfg.volume_registry.iter().any(|(guid, record)| {
        record
            .last_pool_id
            .as_ref()
            .is_some_and(|id| cfg.pools.iter().any(|pool| &pool.pool_id == id))
            && (guid.eq_ignore_ascii_case(current_guid)
                || record
                    .managed_mount_path
                    .as_deref()
                    .is_some_and(|path| managed_mount_path_key(path) == folder_key))
    });
    Ok(!registered)
}

pub(super) fn record_managed_mount(
    cfg: &mut GuiConfig,
    guid: &str,
    letter: Option<char>,
    label: &str,
    folder: &Path,
) {
    let folder_key = managed_mount_path_key(folder);
    for record in cfg.volume_registry.values_mut() {
        if record
            .managed_mount_path
            .as_deref()
            .is_some_and(|path| managed_mount_path_key(path) == folder_key)
        {
            record.managed_mount_path = None;
        }
    }
    cfg.record(guid, letter, label).managed_mount_path = Some(folder.to_path_buf());
}

fn folder_target_with(
    cfg: &GuiConfig,
    root: &Path,
    name: &str,
    v: &VolumeInfo,
    mount_guid: impl Fn(&Path) -> Option<String>,
    volume_exists: impl Fn(&str) -> Result<bool>,
) -> Result<std::result::Result<PathBuf, String>> {
    let folder = root.join(folder_name(name)?);
    if let Some(guid) = mount_guid(&folder) {
        return if folder_mount_available_with(cfg, &folder, &guid, &v.volume_guid, volume_exists)? {
            Ok(Ok(folder))
        } else {
            let path = folder.display();
            Ok(Err(if is_ko() {
                format!("다른 볼륨이 사용 중인 폴더예요. {path}")
            } else {
                format!("Another volume is using this folder. {path}")
            }))
        };
    }
    match fs::symlink_metadata(&folder) {
        Ok(meta)
            if meta.is_dir()
                && !meta.is_symlink()
                && fallible(fs::read_dir(&folder))?.next().is_none() =>
        {
            Ok(Ok(folder))
        }
        Ok(_) => {
            let path = folder.display();
            Ok(Err(if is_ko() {
                format!("비어 있는 일반 폴더가 필요해요. {path}")
            } else {
                format!("An empty regular folder is required. {path}")
            }))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Ok(folder)),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) fn folder_target(
    cfg: &GuiConfig,
    root: &Path,
    name: &str,
    v: &VolumeInfo,
) -> Result<PathBuf> {
    match folder_target_with(
        cfg,
        root,
        name,
        v,
        |folder| volumes::mount_point_volume_guid(folder).ok(),
        |guid| fallible(volumes::volume_guid_exists(guid)),
    )? {
        Ok(folder) => Ok(folder),
        Err(reason) => Err(reason),
    }
}

/// Picks a pool-managed mount folder for a new member, falling back to a unique suffix when the
/// preferred `<pool>_m<n>` path is still mounted to another volume or holds existing files.
pub(super) fn allocate_member_folder_with(
    cfg: &GuiConfig,
    root: &Path,
    preferred_name: &str,
    v: &VolumeInfo,
    reserved: &mut BTreeSet<String>,
    mount_guid: impl Fn(&Path) -> Option<String>,
    volume_exists: impl Fn(&str) -> Result<bool>,
) -> Result<PathBuf> {
    let base_prefix: String = preferred_name.chars().take(60).collect();
    let base_prefix = base_prefix.trim_end_matches([' ', '.']);
    for attempt in 0..16 {
        let candidate = if attempt == 0 {
            preferred_name.to_owned()
        } else {
            let suffix = Uuid::new_v4().simple().to_string();
            format!("{base_prefix}_{}", &suffix[..8])
        };
        let path = root.join(folder_name(&candidate)?);
        let key = managed_mount_path_key(&path);
        if reserved.contains(&key) {
            continue;
        }
        if let Ok(folder) =
            folder_target_with(cfg, root, &candidate, v, &mount_guid, &volume_exists)?
        {
            reserved.insert(key);
            return Ok(folder);
        }
    }
    folder_target_with(cfg, root, preferred_name, v, &mount_guid, &volume_exists)?
        .map_err(std::convert::identity)
}

pub(super) fn allocate_member_folder(
    cfg: &GuiConfig,
    root: &Path,
    preferred_name: &str,
    v: &VolumeInfo,
    reserved: &mut BTreeSet<String>,
) -> Result<PathBuf> {
    allocate_member_folder_with(
        cfg,
        root,
        preferred_name,
        v,
        reserved,
        |folder| volumes::mount_point_volume_guid(folder).ok(),
        |guid| fallible(volumes::volume_guid_exists(guid)),
    )
}

#[tauri::command]
pub async fn switch_volume_to_folder(
    app: AppHandle,
    volume_guid: String,
    folder_name: Option<String>,
) -> Result<PathBuf> {
    require_unexpired()?;
    background("switch_volume_to_folder", move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let v = volume(&volume_guid)?;
        ensure_mount_switchable(&state, &v)?;
        let fallback = format!("usb-{}", &Uuid::new_v4().simple().to_string()[..8]);
        let cfg = state.config();
        let folder = folder_target(
            &cfg,
            &mount_root(&cfg.mount_root)?,
            folder_name.as_deref().unwrap_or(&fallback),
            &v,
        )?;
        state.update_config(|cfg| {
            cfg.record(&v.volume_guid, v.drive_letter, &v.label);
        })?;
        let AdminOpResult::MountToFolder(switched) = admin_one(
            &state,
            AdminOp::MountToFolder {
                volume_guid,
                folder,
            },
        )?
        else {
            return Err(t(
                "폴더 마운트 응답을 확인할 수 없어요.",
                "Unexpected folder mount response.",
            )
            .into_owned());
        };
        state.update_config(|cfg| {
            record_managed_mount(
                cfg,
                &switched.volume_guid,
                switched.previous_drive_letter,
                &v.label,
                &switched.mount_folder,
            );
        })?;
        Ok(switched.mount_folder)
    })
    .await
}

pub(super) fn restore(state: &AppState, v: &VolumeInfo, preferred: Option<char>) -> Result<char> {
    ensure_mount_switchable(state, v)?;
    let config = state.config();
    let prior = config.volume_record(&v.volume_guid);
    let root = prior
        .and_then(|r| r.managed_mount_path.as_deref())
        .and_then(Path::parent)
        .or_else(|| {
            v.mount_folders
                .first()
                .and_then(|folder| folder.parent())
                .filter(|parent| parent.parent().is_some())
        })
        .unwrap_or(&config.mount_root)
        .to_owned();
    let AdminOpResult::RestoreDriveLetter(letter) = admin_one(
        state,
        AdminOp::RestoreDriveLetter {
            volume_guid: v.volume_guid.clone(),
            preferred_letter: preferred.or_else(|| prior.and_then(|r| r.original_drive_letter)),
            managed_mount_root: root,
        },
    )?
    else {
        return Err(t(
            "드라이브 문자 복원 응답을 확인할 수 없어요.",
            "Unexpected drive letter restoration response.",
        )
        .into_owned());
    };
    state.update_config(|cfg| {
        cfg.record(&v.volume_guid, v.drive_letter, &v.label)
            .managed_mount_path = None;
    })?;
    Ok(letter)
}

#[tauri::command]
pub async fn restore_volume_to_letter(
    app: AppHandle,
    volume_guid: String,
    preferred_letter: Option<char>,
) -> Result<char> {
    require_unexpired()?;
    background("restore_volume_to_letter", move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        restore(&state, &volume(&volume_guid)?, preferred_letter)
    })
    .await
}

#[derive(Deserialize)]
pub struct MemberInput {
    pub(super) volume_guid: String,
    backup: bool,
    allow_data_loss: bool,
    fingerprint: String,
}

#[derive(Deserialize)]
pub struct FormatVolume {
    #[serde(flatten)]
    member: MemberInput,
    label: String,
    #[serde(default = "default_cluster_bytes")]
    cluster_bytes: u32,
    job_id: String,
}

#[derive(Deserialize)]
pub struct MergeDiskVolumeInput {
    pub(super) volume_guid: String,
    pub(super) readable: bool,
    pub(super) fingerprint: Option<String>,
}

#[derive(Deserialize)]
pub struct MergeDiskRequest {
    job_id: String,
    disk_number: u32,
    label: String,
    #[serde(default = "default_cluster_bytes")]
    cluster_bytes: u32,
    backup: bool,
    allow_data_loss: bool,
    volumes: Vec<MergeDiskVolumeInput>,
}

fn verify_disk_data_review(
    input: &MergeDiskVolumeInput,
    report: Option<&ExistingDataReport>,
) -> Result<()> {
    if input.readable != report.is_some()
        || report.is_some_and(|report| {
            !input
                .fingerprint
                .as_deref()
                .is_some_and(|fingerprint| report.matches_fingerprint(fingerprint))
                || report.has_usbpool_dir
        })
    {
        return Err(t(
            "디스크의 데이터나 접근 상태가 바뀌었거나 풀 저장소가 있어요. 디스크를 다시 확인해 주세요.",
            "Disk data or accessibility changed, or a volume contains pool storage. Inspect the disk again.",
        ).into_owned());
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn reinspect_disk_volume(
    source: &Path,
    cancel: &AtomicBool,
    input: &MergeDiskVolumeInput,
) -> Result<Option<ExistingDataReport>> {
    reinspect_disk_volume_with_progress(source, cancel, input, |_| {})
}

fn reinspect_disk_volume_with_progress(
    source: &Path,
    cancel: &AtomicBool,
    input: &MergeDiskVolumeInput,
    on_progress: impl FnMut(&InspectProgress),
) -> Result<Option<ExistingDataReport>> {
    let legacy = input
        .fingerprint
        .as_deref()
        .is_some_and(|fingerprint| !fingerprint.starts_with("quick:"));
    let report = if input.readable && legacy {
        fallible(inspect_reviewed_disk_volume_with_progress(
            source,
            cancel,
            on_progress,
        ))?
    } else {
        fallible(inspect_quick_reviewed_disk_volume_with_progress(
            source,
            cancel,
            on_progress,
        ))?
    };
    verify_disk_data_review(input, report.as_ref())?;
    Ok(report)
}

fn report_admin_step(app: &AppHandle, job: &Job<'_>, step: &str) {
    let phase = match step {
        "uac_wait" => t(
            "UAC 관리자 승인을 기다리고 있어요",
            "Waiting for administrator approval",
        ),
        "verify_target" => t(
            "관리자 권한으로 대상 확인",
            "Verifying target as administrator",
        ),
        "verify_disk" => t("디스크 및 파티션 확인", "Verifying disk and partitions"),
        "clear_disk" => t("기존 파티션 삭제", "Clearing existing partitions"),
        "init_disk" => t("디스크 초기화", "Initializing disk"),
        "new_partition" => t("새 파티션 생성", "Creating partition"),
        "wait_volume" => t("새 볼륨 인식 대기", "Waiting for new volume"),
        "format_ntfs" => t("NTFS 포맷", "Formatting as NTFS"),
        "clear_volume" => t("볼륨 데이터 삭제", "Clearing volume data"),
        "progress_unavailable" => {
            log(
                app,
                Level::Warn,
                t(
                    "관리자 헬퍼의 진행 기록을 읽을 수 없어요.",
                    "Could not read admin helper progress.",
                ),
            );
            return;
        }
        _ => Cow::Borrowed(step),
    };
    job.progress_step(app, step, &phase, 0, 0, false);
}

#[tauri::command]
pub async fn merge_disk_to_single_ntfs(app: AppHandle, req: MergeDiskRequest) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "merge_disk_to_single_ntfs",
        [
            t(
                "디스크 병합 포맷을 시작했어요.",
                "Disk merge and format started.",
            ),
            t(
                "디스크를 단일 NTFS 볼륨으로 포맷했어요.",
                "Disk formatted as a single NTFS volume.",
            ),
            t("디스크 병합 포맷 실패", "Disk merge and format failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let job = state.job(req.job_id)?;
            fallible(validate_ntfs_format(&req.label, req.cluster_bytes))?;
            let cfg = state.config();
            let paths = storage_paths(&cfg);
            job.progress_step(
                &app,
                "check_target",
                &t("대상 디스크 확인", "Checking target disk"),
                0,
                0,
                true,
            );
            let volumes = fallible(volumes::ensure_disk_mergeable(req.disk_number, &paths))?;
            fallible(volumes::verify_disk_volume_guids(
                &volumes,
                req.volumes.iter().map(|v| v.volume_guid.as_str()),
            ))?;
            let total = volumes.len();
            let mut reports = Vec::with_capacity(total);
            for (index, volume) in volumes.iter().enumerate() {
                job.check()?;
                let input = req
                    .volumes
                    .iter()
                    .find(|v| v.volume_guid.eq_ignore_ascii_case(&volume.volume_guid))
                    .expect("the reviewed volume set was verified");
                let source = Path::new(&volume.volume_guid);
                let number = index + 1;
                let phase = if is_ko() {
                    format!("볼륨 {number}/{total} 재확인")
                } else {
                    format!("Rechecking volume {number}/{total}")
                };
                job.progress_step(&app, "reinspect", &phase, 0, 0, true);
                let mut last = Instant::now();
                let report = if volume.disk_only {
                    None
                } else {
                    reinspect_disk_volume_with_progress(source, &job.cancel, input, |p| {
                        if inspection_tick(&mut last) {
                            job.progress_step(&app, "reinspect", &phase, p.bytes, 0, true);
                        }
                    })?
                };
                if !volume.disk_only && report.is_none() && source.join(".usbpool").is_dir() {
                    return Err(t(
                        "볼륨에 풀 저장소가 있어요.",
                        "The volume contains pool storage.",
                    )
                    .into_owned());
                }
                if report.as_ref().is_some_and(|r| r.has_user_data)
                    && !req.backup
                    && !req.allow_data_loss
                {
                    return Err(t(
                        "디스크에 데이터가 있어요. 백업하거나 데이터 삭제를 확인해 주세요.",
                        "The disk contains data. Back it up or confirm data deletion.",
                    )
                    .into_owned());
                }
                reports.push(report);
            }
            let disk_path = volumes.iter().find_map(|v| v.disk_path.clone());
            let mut reviewed = Vec::with_capacity(volumes.len());
            for (volume, mut report) in volumes.into_iter().zip(reports) {
                if let Some(report) = report.as_mut().filter(|r| req.backup && r.has_user_data) {
                    report.fingerprint =
                        backup_reviewed_volume(&app, &job, &volume, &cfg.backup_root, report)?;
                }
                reviewed.push(ReviewedDiskVolume {
                    volume_guid: volume.volume_guid,
                    readable: report.is_some(),
                    expected_data: report.as_ref().map(ExistingDataReport::user_data_counts),
                    expected_fingerprint: report.map(|r| r.fingerprint),
                });
            }
            job.check()?;
            job.progress(
                &app,
                &t(
                    "관리자 승인 및 디스크 포맷",
                    "Admin approval and disk format",
                ),
                0,
                0,
                false,
            );
            job.check()?;
            let result = admin_one_with_progress(
                &state,
                AdminOp::MergeDiskNtfs {
                    target: ReviewedDisk {
                        disk_number: req.disk_number,
                        disk_path,
                        volumes: reviewed,
                        storage_paths: paths,
                    },
                    label: req.label,
                    cluster_bytes: req.cluster_bytes,
                },
                &mut |step| report_admin_step(&app, &job, step),
            )?;
            if !matches!(result, AdminOpResult::MergeDiskNtfs) {
                return Err(t(
                    "디스크 포맷 응답을 확인할 수 없어요.",
                    "Unexpected disk format response.",
                )
                .into_owned());
            }
            changed(&app);
            Ok(())
        },
    )
    .await
}

pub(super) fn prepare_format(
    app: &AppHandle,
    job: &Job<'_>,
    v: &VolumeInfo,
    root: &Path,
    input: &MemberInput,
) -> Result<String> {
    fallible(v.ensure_formattable())?;
    job.check()?;
    let source = Path::new(&v.volume_guid);
    let phase = t("기존 데이터 검사", "Checking existing data");
    job.progress_step(app, "inspect_volumes", &phase, 0, 0, true);
    let mut last = Instant::now();
    let report = fallible(inspect_data_for_fingerprint_with_progress(
        source,
        &job.cancel,
        &input.fingerprint,
        |p| {
            if inspection_tick(&mut last) {
                job.progress_step(app, "inspect_volumes", &phase, p.bytes, 0, true);
            }
        },
    ))?;
    if !report.matches_fingerprint(&input.fingerprint) || report.has_usbpool_dir {
        return Err(t(
            "검사 후 데이터가 바뀌었거나 풀 저장소가 있어요. 대상을 다시 확인해 주세요.",
            "Data changed after inspection or the volume contains pool storage. Review the target again.",
        ).into_owned());
    }
    if !report.has_user_data || !input.backup && input.allow_data_loss {
        return Ok(report.fingerprint);
    }
    if !input.backup {
        return Err(t(
            "기존 데이터가 있어요. 백업하거나 데이터 삭제를 승인해 주세요.",
            "The volume contains data. Back it up or confirm data deletion.",
        )
        .into_owned());
    }
    backup_reviewed_volume(app, job, v, root, &report)
}

fn backup_reviewed_volume(
    app: &AppHandle,
    job: &Job<'_>,
    v: &VolumeInfo,
    root: &Path,
    report: &ExistingDataReport,
) -> Result<String> {
    job.check()?;
    let mut last = Instant::now() - Duration::from_secs(1);
    let label = if v.label.is_empty() {
        &v.volume_guid
    } else {
        &v.label
    };
    let phase = if is_ko() {
        format!("{label} 백업")
    } else {
        format!("Backing up {label}")
    };
    job.progress_step(app, "backup", &phase, 0, report.user_total_bytes, true);
    let backup = fallible(backup_reviewed_volume_data(
        Path::new(&v.volume_guid),
        &v.volume_guid,
        &v.label,
        root,
        &job.cancel,
        &report.fingerprint,
        |p| {
            if last.elapsed() >= Duration::from_millis(150)
                || p.copied_bytes == p.total_bytes && p.copied_files == p.total_files
            {
                job.progress_step(app, "backup", &phase, p.copied_bytes, p.total_bytes, true);
                last = Instant::now();
            }
        },
    ))?;
    let fingerprint = backup.source_fingerprint.ok_or_else(|| {
        t(
            "백업 원본 지문이 없어요.",
            "The backup source fingerprint is missing.",
        )
        .into_owned()
    })?;
    let path = backup.backup_dir.display();
    log(
        app,
        Level::Info,
        if is_ko() {
            format!("백업 완료 · {path}")
        } else {
            format!("Backup completed · {path}")
        },
    );
    Ok(fingerprint)
}

pub(super) fn storage_paths(cfg: &GuiConfig) -> Vec<PathBuf> {
    [&cfg.mount_root, &cfg.backup_root, &cfg.pool_root]
        .into_iter()
        .chain(cfg.pools.iter().map(|pool| &pool.meta_dir))
        .cloned()
        .collect()
}

pub(super) fn reviewed_volume(
    v: &VolumeInfo,
    fingerprint: String,
    paths: &[PathBuf],
) -> ReviewedVolume {
    ReviewedVolume {
        volume_guid: v.volume_guid.clone(),
        fingerprint,
        storage_paths: paths.to_vec(),
    }
}

#[tauri::command]
pub async fn format_volume_with_backup(app: AppHandle, req: FormatVolume) -> Result<()> {
    require_unexpired()?;
    change_volume_data(
        app,
        req.job_id,
        req.member,
        Some((req.label, req.cluster_bytes)),
    )
    .await
}

#[tauri::command]
pub async fn clear_volume_data(app: AppHandle, job_id: String, req: MemberInput) -> Result<()> {
    require_unexpired()?;
    change_volume_data(app, job_id, req, None).await
}

async fn change_volume_data(
    app: AppHandle,
    job_id: String,
    member: MemberInput,
    format: Option<(String, u32)>,
) -> Result<()> {
    let messages = if format.is_some() {
        [
            t("볼륨 포맷을 시작했어요.", "Volume formatting started."),
            t("볼륨 포맷을 완료했어요.", "Volume formatting completed."),
            t("볼륨 포맷 실패", "Volume formatting failed"),
        ]
    } else {
        [
            t(
                "볼륨 데이터 지우기를 시작했어요.",
                "Volume data deletion started.",
            ),
            t("볼륨 데이터를 지웠어요.", "Volume data deleted."),
            t("볼륨 데이터 삭제 실패", "Volume data deletion failed"),
        ]
    };
    background_logged(app.clone(), "change_volume_data", messages, move || {
        let state = app.state::<AppState>();
        let job = state.job(job_id)?;
        let _guard = state.begin_operation()?;
        let v = volume(&member.volume_guid)?;
        let cfg = state.config();
        let paths = storage_paths(&cfg);
        fallible(volumes::ensure_storage_paths_outside(
            std::slice::from_ref(&v),
            &paths,
        ))?;
        if let Some((label, cluster_bytes)) = &format {
            fallible(validate_ntfs_format(label, *cluster_bytes))?;
        }
        let fingerprint = prepare_format(&app, &job, &v, &cfg.backup_root, &member)?;
        let target = reviewed_volume(&v, fingerprint, &paths);
        let op = if let Some((label, cluster_bytes)) = format {
            format_reviewed_ntfs(target, label, cluster_bytes)
        } else {
            AdminOp::ClearVolume { target }
        };
        job.check()?;
        job.progress(
            &app,
            &t(
                "관리자 승인 및 볼륨 작업",
                "Admin approval and volume operation",
            ),
            0,
            0,
            false,
        );
        match admin_one_with_progress(&state, op, &mut |step| report_admin_step(&app, &job, step))?
        {
            AdminOpResult::FormatNtfs | AdminOpResult::ClearVolume => Ok(()),
            _ => Err(t(
                "포맷 응답을 확인할 수 없어요.",
                "Unexpected format response.",
            )
            .into_owned()),
        }
    })
    .await
}

fn format_reviewed_ntfs(target: ReviewedVolume, label: String, cluster_bytes: u32) -> AdminOp {
    AdminOp::FormatNtfs {
        volume_guid: target.volume_guid,
        label,
        cluster_bytes,
        expected_data: None,
        expected_fingerprint: Some(target.fingerprint),
        storage_paths: target.storage_paths,
    }
}

pub(super) fn default_cluster_bytes() -> u32 {
    usbpool_win::mount_ops::DEFAULT_NTFS_CLUSTER_BYTES
}

pub(super) struct NewMember {
    pub(super) member_id: Option<u32>,
    pub(super) volume: VolumeInfo,
    pub(super) folder: PathBuf,
    pub(super) label: String,
    pub(super) target: ReviewedVolume,
}

pub(super) fn member_batch(
    members: &[NewMember],
    backend_paths: Vec<PathBuf>,
    cluster_bytes: u32,
) -> Vec<AdminOp> {
    let mut ops = Vec::with_capacity(members.len() * 2 + 1);
    for m in members {
        ops.push(format_reviewed_ntfs(
            m.target.clone(),
            m.label.clone(),
            cluster_bytes,
        ));
        ops.push(AdminOp::MountToFolder {
            volume_guid: m.volume.volume_guid.clone(),
            folder: m.folder.clone(),
        });
    }
    ops.push(AdminOp::ApplyProtection { backend_paths });
    ops
}

pub(super) fn execute_members(
    app: &AppHandle,
    state: &AppState,
    job: &Job<'_>,
    members: &[NewMember],
    protection: Vec<PathBuf>,
    cluster_bytes: u32,
) -> Result<Option<String>> {
    job.check()?;
    state.update_config(|cfg| {
        for m in members {
            let v = &m.volume;
            cfg.record(&v.volume_guid, v.drive_letter, &v.label);
        }
    })?;
    job.check()?;
    job.progress(
        app,
        &t(
            "관리자 승인 · 포맷 · 폴더 마운트 · 보호",
            "Admin approval, formatting, folder mounts, and protection",
        ),
        0,
        0,
        false,
    );
    let results = admin(state, member_batch(members, protection, cluster_bytes))?;
    let (member_results, _) = results.as_chunks::<2>();
    let mut formatted = 0;
    let mut mounted = 0;
    for (member, pair) in members.iter().zip(member_results) {
        let device = describe_member(
            member.member_id,
            Some(&member.volume),
            &member.label,
            Some(&member.folder),
            Some(&member.volume.volume_guid),
        );
        for (step, result) in [
            (t("NTFS 포맷", "NTFS format"), &pair[0]),
            (t("폴더 마운트", "Folder mount"), &pair[1]),
        ] {
            let (level, outcome) = match result {
                AdminOpResult::FormatNtfs => {
                    formatted += 1;
                    (Level::Info, t("완료", "Completed"))
                }
                AdminOpResult::MountToFolder(_) => {
                    mounted += 1;
                    (Level::Info, t("완료", "Completed"))
                }
                AdminOpResult::Skipped(_) => (Level::Warn, t("실행되지 않음", "Skipped")),
                _ => (Level::Error, t("실패", "Failed")),
            };
            log(app, level, format!("{step} · {device} · {outcome}"));
        }
    }
    let protection_warning = match results.last() {
        Some(AdminOpResult::ApplyProtection(report)) => {
            let warnings: Vec<_> = [
                report.search_error.as_deref(),
                report.compression_error.as_deref(),
            ]
            .into_iter()
            .flatten()
            .collect();
            (!warnings.is_empty()).then(|| warnings.join(" / "))
        }
        Some(AdminOpResult::Error(error) | AdminOpResult::Skipped(error)) => Some(error.clone()),
        _ => Some(
            t(
                "보호 규칙 적용 결과를 확인할 수 없어요.",
                "Unexpected response when applying protection rules.",
            )
            .into_owned(),
        ),
    };
    if let Some(error) = &protection_warning {
        let message = t("보호 규칙 적용 경고", "Protection rule warning");
        log(app, Level::Warn, format!("{message}: {error}"));
    } else {
        log(
            app,
            Level::Info,
            t("보호 규칙을 적용했어요.", "Protection rules applied."),
        );
    }
    // Persist every successful mount so later recovery can restore its letter.
    state.update_config(|cfg| {
        for (m, pair) in members.iter().zip(member_results) {
            if let AdminOpResult::MountToFolder(switched) = &pair[1] {
                record_managed_mount(
                    cfg,
                    &switched.volume_guid,
                    switched.previous_drive_letter,
                    &m.label,
                    &switched.mount_folder,
                );
            }
        }
    })?;
    for (m, pair) in members.iter().zip(member_results) {
        let device = describe_member(
            m.member_id,
            Some(&m.volume),
            &m.label,
            Some(&m.folder),
            Some(&m.volume.volume_guid),
        );
        if !matches!(
            pair,
            [AdminOpResult::FormatNtfs, AdminOpResult::MountToFolder(_)]
        ) {
            let errors = pair
                .iter()
                .filter_map(|r| match r {
                    AdminOpResult::Error(error) | AdminOpResult::Skipped(error) => {
                        Some(error.as_str())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(" / ");
            let total = members.len();
            return Err(if is_ko() {
                format!("포맷 {formatted}/{total}대, 폴더 마운트 {mounted}/{total}대 완료. {device}의 결과와 백업을 확인해 주세요. {errors}")
            } else {
                format!(
                    "Formatted {formatted}/{total} and mounted {mounted}/{total} volumes. Check the results and backup for {device}. {errors}"
                )
            });
        }
        match volumes::mount_point_volume_guid(&m.folder) {
            Ok(guid) if guid.eq_ignore_ascii_case(&m.volume.volume_guid) => {}
            Ok(guid) => {
                let error = t(
                    "폴더에 다른 볼륨이 연결되어 있어요.",
                    "A different volume is mounted at this folder.",
                );
                return Err(format!("{device} · {error} ({guid})"));
            }
            Err(error) => return Err(format!("{device} · {error}")),
        }
    }
    Ok(protection_warning)
}
