use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs,
    io,
    os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    },
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Component, Path, PathBuf, Prefix},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tauri::{AppHandle, Emitter, Manager, State};
use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, NodeKind, PoolEngine,
    PoolFaultInfo, PoolInitOptions, PoolManifest, PoolOpenOptions, RaidMode, ScannedPool,
    TransferProgress,
};
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::{
    admin::{
        run_admin_batch, run_admin_batch_with_progress, AdminBatchRequest, AdminOp, AdminOpResult, ReviewedDisk,
        ReviewedDiskVolume, ReviewedVolume,
    },
    backup::{
        backup_reviewed_volume_data, inspect_data_for_fingerprint_with_progress,
        inspect_quick_reviewed_data_with_progress,
        inspect_quick_reviewed_disk_volume_with_progress, inspect_reviewed_disk_volume_with_progress,
        ExistingDataReport, InspectProgress,
    },
    chkdsk::{inspect_volume_health, normalize_volume_guid},
    mount_ops::validate_exfat_format,
    protection::ProtectionStatus,
    startup,
    volumes::{self, BusKind, DriveKind, VolumeInfo},
};
use uuid::Uuid;

#[cfg(test)]
use usbpool_win::backup::{inspect_quick_reviewed_disk_volume, inspect_reviewed_disk_volume};

use crate::{
    benchmark::{self, BenchmarkError, VolumeBenchmarkProgress, VolumeBenchmarkResult},
    clock::{format_ymd, local_datetime},
    config::{default_ram_cache_mb, GuiConfig, MountMode, RegisteredPool, MIB},
    diagnostics, fallible,
    i18n::{current_language, is_ko, is_supported_language, resolved_language, set_language, t},
    log::{log, Level, LogEntry},
    mount_stderr,
    state::{ActiveMount, AppState, Job, RecoverLock, SpaceSnapshot},
    tray, Result,
};

async fn background<T: Send + 'static>(
    command: &str,
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let result = match tauri::async_runtime::spawn_blocking(task).await {
        Ok(result) => result,
        Err(tauri::Error::JoinError(error)) if error.is_panic() => {
            let payload = error.into_panic();
            let message = diagnostics::panic_message(&*payload);
            Err(if is_ko() {
                format!("작업이 예기치 않게 중단됐어요. {message}")
            } else {
                format!("Task stopped unexpectedly. {message}")
            })
        }
        Err(tauri::Error::JoinError(error)) if error.is_cancelled() => {
            Err(t("백그라운드 작업이 취소됐어요.", "Background task canceled.").into_owned())
        }
        Err(error) => Err(error.to_string()),
    };
    diagnostics::command(command, result)
}

async fn background_logged<T: Send + 'static>(
    app: AppHandle,
    command: &str,
    [start, success, failure]: [Cow<'_, str>; 3],
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    diagnostics::log(command, format_args!("{start}"));
    log(&app, Level::Info, start);
    let result = background(command, task).await;
    if result.is_ok() {
        diagnostics::log(command, format_args!("{success}"));
    }
    log_result(&app, &result, success, failure);
    result
}

fn log_result<T>(
    app: &AppHandle,
    result: &Result<T>,
    success: Cow<'_, str>,
    failure: Cow<'_, str>,
) {
    match result {
        Ok(_) => log(app, Level::Info, success),
        Err(error) if is_canceled_error(error) => log(app, Level::Canceled, error),
        Err(error) => log(app, Level::Error, format!("{failure}: {error}")),
    }
}

fn is_canceled_error(error: &str) -> bool {
    matches!(
        error,
        "operation cancelled"
            | "UAC elevation was cancelled"
            | "Job canceled."
            | "작업을 취소했어요."
            | "Background task canceled."
            | "백그라운드 작업이 취소됐어요."
    )
}

fn member_error(label: &str, error: String) -> String {
    if is_canceled_error(&error) {
        error
    } else {
        format!("{label} · {error}")
    }
}

fn changed(app: &AppHandle) {
    let _ = app.emit("pool://changed", ());
    queue_tray_refresh(app);
}

pub(crate) fn queue_tray_refresh(app: &AppHandle) {
    // An OS shutdown on the main thread can wait for the operation lock.
    let handle = app.clone();
    let _ = app.run_on_main_thread(move || {
        if let Err(error) = tray::refresh_tray_menu(&handle) {
            tray::notify_error(&handle, error.to_string());
        }
    });
}

#[tauri::command]
pub fn get_config(state: State<'_, AppState>) -> GuiConfig {
    state.config()
}

const VALID_UNTIL: &str = env!("WINUSBPOOL_VALID_UNTIL");

fn local_today_ymd() -> String {
    let (year, month, day, ..) = local_datetime();
    format_ymd(year, month, day)
}

fn is_expired_on(today_ymd: &str, valid_until_ymd: &str) -> bool {
    today_ymd > valid_until_ymd
}

pub(crate) fn is_usage_expired() -> bool {
    is_expired_on(&local_today_ymd(), VALID_UNTIL)
}

fn require_unexpired() -> Result<()> {
    if is_usage_expired() {
        return Err(t(
            &format!("사용 기한({VALID_UNTIL})이 종료되었습니다. 업데이트 버튼을 눌러 새 버전을 확인해 주세요."),
            &format!("The usage period ({VALID_UNTIL}) has expired. Click Updates to check for a new version."),
        )
        .into_owned());
    }
    Ok(())
}

#[tauri::command]
pub fn get_app_info(app: AppHandle) -> Value {
    json!({
        "version": app.package_info().version.to_string(),
        "build_time": env!("WINUSBPOOL_BUILD_TIME"),
        "valid_until": VALID_UNTIL,
        "expired": is_usage_expired(),
        "system_language": resolved_language("auto"),
        "winfsp_error": usbpool_fs::check_winfsp().err().map(|error| format!("{error:?}"))
    })
}

#[derive(Deserialize)]
pub struct Settings {
    pool_root: PathBuf,
    mount_root: PathBuf,
    backup_root: PathBuf,
    theme: String,
    language: String,
    close_action: String,
    launch_on_startup: bool,
}

fn directory(path: &Path) -> Result<PathBuf> {
    let mut parts = path.components();
    if !matches!(parts.next(), Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_)))
        || parts.next() != Some(Component::RootDir)
        || parts.clone().next().is_none()
        || !parts.all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(t(
            "로컬 드라이브의 하위 폴더를 입력해 주세요.",
            "Enter a subfolder on a local drive.",
        )
        .into_owned());
    }
    fallible(std::path::absolute(path))
}

fn mount_root(path: &Path) -> Result<PathBuf> {
    let path = directory(path)?;
    fallible(volumes::verify_ntfs_mount_root(&path))?;
    Ok(path)
}

#[tauri::command]
pub async fn validate_mount_root(path: PathBuf) -> Result<()> {
    background("validate_mount_root", move || mount_root(&path).map(drop)).await
}

#[tauri::command]
pub async fn save_config(app: AppHandle, settings: Settings) -> Result<GuiConfig> {
    require_unexpired()?;
    background("save_config", move || {
        let state = app.state::<AppState>();
        let previous_language = state.config().language;
        let saved = save_config_inner(&state, settings)?;
        let language = resolved_language(&saved.language);
        let language_changed =
            saved.language != previous_language || current_language() != language;
        set_language(language);
        log(
            &app,
            Level::Info,
            t("설정을 저장했어요.", "Settings saved."),
        );
        if language_changed {
            log(
                &app,
                Level::Info,
                t("언어를 변경했어요.", "Language changed."),
            );
        }
        queue_tray_refresh(&app);
        Ok(saved)
    })
    .await
}

#[tauri::command]
pub async fn set_hub_external_power(
    app: AppHandle,
    state: State<'_, AppState>,
    hub_id: String,
    powered: bool,
) -> Result<GuiConfig> {
    require_unexpired()?;
    let hub_id = hub_id.trim().to_ascii_uppercase();
    if hub_id.is_empty() {
        return diagnostics::command(
            "set_hub_external_power",
            Err(t("USB 허브 ID가 필요해요.", "A USB hub ID is required.").into_owned()),
        );
    }
    state.ensure_not_exiting()?;
    background("set_hub_external_power", move || {
        let state = app.state::<AppState>();
        update_hub_config(&state, |config| {
            if config.hub_external_power.contains_key(&hub_id)
                && config.hub_has_external_power(&hub_id) == powered
            {
                return false;
            }
            config.set_hub_external_power(&hub_id, powered);
            true
        })
    })
    .await
}

#[tauri::command]
pub async fn set_volume_hub_override(
    app: AppHandle,
    state: State<'_, AppState>,
    volume_guid: String,
    hub_id: Option<String>,
) -> Result<GuiConfig> {
    update_volume_hub_overrides(app, state, vec![volume_guid], hub_id, "set_volume_hub_override")
        .await
}

#[tauri::command]
pub async fn set_volume_hub_overrides(
    app: AppHandle,
    state: State<'_, AppState>,
    volume_guids: Vec<String>,
    hub_id: Option<String>,
) -> Result<GuiConfig> {
    update_volume_hub_overrides(app, state, volume_guids, hub_id, "set_volume_hub_overrides").await
}

async fn update_volume_hub_overrides(
    app: AppHandle,
    state: State<'_, AppState>,
    volume_guids: Vec<String>,
    hub_id: Option<String>,
    command: &'static str,
) -> Result<GuiConfig> {
    require_unexpired()?;
    let volume_guids: Vec<_> = volume_guids
        .iter()
        .map(|guid| guid.trim().to_ascii_lowercase())
        .collect();
    if volume_guids.is_empty() || volume_guids.iter().any(String::is_empty) {
        return diagnostics::command(
            command,
            Err(t("볼륨 GUID가 필요해요.", "A volume GUID is required.").into_owned()),
        );
    }
    state.ensure_not_exiting()?;
    background(command, move || {
        let state = app.state::<AppState>();
        let hub_id = hub_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_ascii_uppercase);
        update_hub_config(&state, |config| {
            let mut changed = false;
            for guid in &volume_guids {
                if config.volume_hub_overrides.get(guid) != hub_id.as_ref() {
                    config.set_volume_hub_override(guid, hub_id.as_deref());
                    changed = true;
                }
            }
            changed
        })
    })
    .await
}

fn update_hub_config(
    state: &AppState,
    update: impl FnOnce(&mut GuiConfig) -> bool,
) -> Result<GuiConfig> {
    // Serialize with mount registration and other hub settings updates.
    let _guard = state.operation.lock_recover();
    state.ensure_not_exiting()?;
    let engines: Vec<_> = state
        .mounts
        .lock_recover()
        .values()
        .map(|mount| Arc::clone(&mount.engine))
        .collect();
    let inventory = if engines.is_empty() {
        Vec::new()
    } else {
        // Keep the existing configuration and limits if enumeration fails.
        fallible(volumes::list_volumes(true))?
    };
    let config = state.update_config_if_changed(update)?;
    for engine in engines {
        apply_hub_topology_to_engine(
            &engine,
            &config.hub_external_power,
            &config.volume_hub_overrides,
            &inventory,
        );
    }
    Ok(config)
}

fn save_config_inner(state: &AppState, settings: Settings) -> Result<GuiConfig> {
    if !matches!(settings.theme.as_str(), "system" | "dark" | "light") {
        return Err(t("지원하지 않는 테마예요.", "Unsupported theme.").into_owned());
    }
    if !is_supported_language(&settings.language) {
        return Err(t("지원하지 않는 언어예요.", "Unsupported language.").into_owned());
    }
    if !matches!(settings.close_action.as_str(), "ask" | "tray" | "exit") {
        return Err(t(
            "지원하지 않는 닫기 동작이에요.",
            "Unsupported close action.",
        )
        .into_owned());
    }
    let previous = state.config();
    if settings.pool_root == previous.pool_root
        && settings.mount_root == previous.mount_root
        && settings.backup_root == previous.backup_root
        && settings.launch_on_startup == previous.launch_on_startup
    {
        state.ensure_not_exiting()?;
        return state.update_config(|config| {
            config.theme = settings.theme;
            config.language = settings.language;
            config.close_action = settings.close_action;
        });
    }

    let _guard = state.begin_operation()?;
    let mount_root = mount_root(&settings.mount_root)?;
    let pool_root = self::mount_root(&settings.pool_root)?;
    let backup_root = directory(&settings.backup_root)?;
    let previous = state.config();
    let startup_changed = previous.launch_on_startup != settings.launch_on_startup;
    let set_startup = |enabled| -> Result<()> {
        if enabled {
            fallible(startup::set_startup(&fallible(std::env::current_exe())?))
        } else {
            fallible(startup::remove_startup())
        }
    };
    if startup_changed {
        set_startup(settings.launch_on_startup)?;
    }
    let saved = state.update_config(|config| {
        config.pool_root = pool_root;
        config.mount_root = mount_root;
        config.backup_root = backup_root;
        config.theme = settings.theme;
        config.language = settings.language;
        config.close_action = settings.close_action;
        config.launch_on_startup = settings.launch_on_startup;
    });
    if startup_changed && saved.is_err() {
        set_startup(previous.launch_on_startup)?;
    }
    saved
}

fn available_letters(config: &GuiConfig) -> Vec<char> {
    volumes::available_drive_letters()
        .into_iter()
        .filter(|letter| {
            !config
                .pools
                .iter()
                .any(|pool| pool.mount_point.eq_ignore_ascii_case(&format!("{letter}:")))
        })
        .collect()
}

#[tauri::command]
pub fn get_available_drive_letters(state: State<'_, AppState>) -> Vec<char> {
    available_letters(&state.config())
}

fn drive_point(config: &GuiConfig, letter: char) -> Result<String> {
    let letter = letter.to_ascii_uppercase();
    available_letters(config)
        .contains(&letter)
        .then(|| format!("{letter}:"))
        .ok_or_else(|| {
            t(
                "사용 가능한 드라이브 문자를 선택해 주세요.",
                "Choose an available drive letter.",
            )
            .into_owned()
        })
}

pub fn explorer(mount_point: &str) -> Result<()> {
    fallible(
        std::process::Command::new("explorer.exe")
            .arg(format!("{mount_point}\\"))
            .spawn(),
    )?;
    Ok(())
}

#[tauri::command]
pub fn open_in_explorer(state: State<'_, AppState>, pool_id: String) -> Result<()> {
    require_unexpired()?;
    let point = state
        .mounts
        .lock_recover()
        .get(&pool_id)
        .map(|mount| mount.mount_point.clone());
    let result = point
        .ok_or_else(|| t("풀을 먼저 마운트해 주세요.", "Mount the pool first.").into_owned())
        .and_then(|point| explorer(&point));
    diagnostics::command("open_in_explorer", result)
}

fn usb(v: &VolumeInfo) -> bool {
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
                            t("연결된 USB 볼륨을 찾을 수 없어요.", "No connected USB volume was found.")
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

fn volume(guid: &str) -> Result<VolumeInfo> {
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
                "Evacuate the member to release it from a registered pool.",
            )
            .into_owned());
        }

        let root = Path::new(&v.volume_guid);
        let source = reset_assignment_source(root, &pool_id, member_id)?;
        let path = normalized_storage_path(&source);
        if storage_paths(&config).iter().any(|configured| {
            contains_storage_path(&path, &normalized_storage_path(configured))
        }) {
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
            root.join(format!("{archive_name}.json"))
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

fn volume_assignment_changed() -> String {
    t(
        "볼륨의 풀 할당이 바뀌었어요. 목록을 새로 고친 뒤 다시 시도해 주세요.",
        "The volume's pool assignment changed. Refresh the list and try again.",
    )
    .into_owned()
}

fn reset_assignment_source(root: &Path, pool_id: &str, member_id: u32) -> Result<PathBuf> {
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
        let marker = directory.join("pool.json");
        match fs::symlink_metadata(&marker) {
            Ok(meta) if !meta.is_file() || is_reparse_point(&meta) => {
                return Err(volume_assignment_changed());
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.to_string()),
        }
        let file = fallible(fs::File::open(&marker))?;
        let Ok(manifest) = serde_json::from_reader::<_, PoolManifest>(file) else {
            continue;
        };
        if source.is_some() || manifest.pool_id != pool_id || manifest.member_id != member_id {
            return Err(volume_assignment_changed());
        }
        // Match the pool engine's sharing mode to reject a manifest in use by another process.
        let file = fallible(
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(FILE_SHARE_READ)
                .open(&marker),
        )?;
        let locked_manifest: PoolManifest = fallible(serde_json::from_reader(file))?;
        if locked_manifest != manifest {
            return Err(volume_assignment_changed());
        }
        source = Some(if directory == root { marker } else { container.clone() });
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
            let usbpool_path = normalized_storage_path(&root.join(".usbpool"));
            if fallible(usbpool_path.join(usbpool_core::commit_v5::MAINTENANCE_MARKER).try_exists())? {
                return Err(pending_maintenance_message());
            }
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
                    let has_manifest = has_dir && usbpool_dir.join("pool.json").is_file();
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

fn inspection_tick(last: &mut Instant) -> bool {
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

fn needs_autoplay_suppression(op: &AdminOp) -> bool {
    matches!(
        op,
        AdminOp::MergeDiskExfat { .. }
            | AdminOp::FormatExfat { .. }
            | AdminOp::FormatReviewed { .. }
            | AdminOp::RestoreDriveLetter { .. }
            | AdminOp::MountToFolder { .. }
    )
}

fn admin(state: &AppState, operations: Vec<AdminOp>) -> Result<Vec<AdminOpResult>> {
    let _autoplay = operations
        .iter()
        .any(needs_autoplay_suppression)
        .then(|| state.suppress_autoplay());
    let count = operations.len();
    let response = fallible(run_admin_batch(
        &fallible(std::env::current_exe())?,
        &AdminBatchRequest { operations },
    ))?;
    if response.results.len() != count {
        return Err(t(
            "관리자 헬퍼의 응답 수가 올바르지 않아요.",
            "Unexpected number of responses from the admin helper.",
        )
        .into_owned());
    }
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

fn folder_name(value: &str) -> Result<&str> {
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

fn managed_mount_path_key(path: &Path) -> String {
    let path = PathBuf::from(path.to_string_lossy().replace('/', "\\"));
    dos_path(&path)
        .components()
        .collect::<PathBuf>()
        .to_string_lossy()
        .to_lowercase()
}

fn folder_mount_available_with(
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

fn record_managed_mount(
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

fn folder_target(cfg: &GuiConfig, root: &Path, name: &str, v: &VolumeInfo) -> Result<PathBuf> {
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
fn allocate_member_folder_with(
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
        if let Ok(folder) = folder_target_with(cfg, root, &candidate, v, &mount_guid, &volume_exists)?
        {
            reserved.insert(key);
            return Ok(folder);
        }
    }
    folder_target_with(cfg, root, preferred_name, v, &mount_guid, &volume_exists)?
        .map_err(std::convert::identity)
}

fn allocate_member_folder(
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

fn restore(state: &AppState, v: &VolumeInfo, preferred: Option<char>) -> Result<char> {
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
    volume_guid: String,
    backup: bool,
    allow_data_loss: bool,
    fingerprint: String,
}

#[derive(Deserialize)]
pub struct FormatVolume {
    #[serde(flatten)]
    member: MemberInput,
    label: String,
    cluster_bytes: u32,
    job_id: String,
}

#[derive(Deserialize)]
pub struct MergeDiskVolumeInput {
    volume_guid: String,
    readable: bool,
    fingerprint: Option<String>,
}

#[derive(Deserialize)]
pub struct MergeDiskRequest {
    job_id: String,
    disk_number: u32,
    label: String,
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
fn reinspect_disk_volume(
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
        "format_exfat" => t("exFAT 포맷", "Formatting as exFAT"),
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
pub async fn merge_disk_to_single_exfat(app: AppHandle, req: MergeDiskRequest) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "merge_disk_to_single_exfat",
        [
            t(
                "디스크 병합 포맷을 시작했어요.",
                "Disk merge and format started.",
            ),
            t(
                "디스크를 단일 exFAT 볼륨으로 포맷했어요.",
                "Disk formatted as a single exFAT volume.",
            ),
            t("디스크 병합 포맷 실패", "Disk merge and format failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let job = state.job(req.job_id)?;
            fallible(validate_exfat_format(&req.label, req.cluster_bytes))?;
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
                AdminOp::MergeDiskExfat {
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
            if !matches!(result, AdminOpResult::MergeDiskExfat) {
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

fn prepare_format(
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

fn storage_paths(cfg: &GuiConfig) -> Vec<PathBuf> {
    [&cfg.mount_root, &cfg.backup_root, &cfg.pool_root]
        .into_iter()
        .chain(cfg.pools.iter().map(|pool| &pool.meta_dir))
        .cloned()
        .collect()
}

fn reviewed_volume(v: &VolumeInfo, fingerprint: String, paths: &[PathBuf]) -> ReviewedVolume {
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
pub async fn clear_exfat_data(app: AppHandle, job_id: String, req: MemberInput) -> Result<()> {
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
            fallible(validate_exfat_format(label, *cluster_bytes))?;
        } else if !v.filesystem.eq_ignore_ascii_case("exfat") {
            return Err(t("exFAT 볼륨을 선택해 주세요.", "Select an exFAT volume.").into_owned());
        }
        let fingerprint = prepare_format(&app, &job, &v, &cfg.backup_root, &member)?;
        let target = reviewed_volume(&v, fingerprint, &paths);
        let op = if let Some((label, cluster_bytes)) = format {
            AdminOp::FormatReviewed {
                target,
                label,
                cluster_bytes,
            }
        } else {
            AdminOp::ClearExfat { target }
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
            AdminOpResult::FormatExfat | AdminOpResult::ClearExfat => Ok(()),
            _ => Err(t(
                "포맷 응답을 확인할 수 없어요.",
                "Unexpected format response.",
            )
            .into_owned()),
        }
    })
    .await
}

fn roots(p: &RegisteredPool) -> Result<Vec<PathBuf>> {
    if p.meta_dir.join("meta.db").is_file() && !p.meta_dir.join("commit-v5.db").exists() {
        return Err(legacy_pool_message());
    }
    let roots = fallible(usbpool_core::resolve_pool_members(&p.meta_dir, &[], &[]))?;
    require_v5_members(&roots)?;
    Ok(roots)
}

fn legacy_pool_message() -> String {
    t(
        "이 앱에서는 v5 풀만 사용할 수 있어요. 기존 풀의 데이터를 사용하려면 별도의 v5 풀로 이관해 주세요.",
        "This app uses v5 pools. Migrate the existing data to a separate v5 pool to use it here.",
    ).into_owned()
}

fn require_v5_members(roots: &[PathBuf]) -> Result<()> {
    require_v5_format(fallible(PoolEngine::member_format(roots))? as u32)
}

fn require_v5_format(version: u32) -> Result<()> {
    if version != usbpool_core::config::FORMAT_VERSION_V5 {
        return Err(legacy_pool_message());
    }
    Ok(())
}

fn pending_maintenance_message() -> String {
    t(
        "중단된 풀 유지보수를 먼저 재개해 주세요.",
        "Resume the interrupted pool maintenance first.",
    ).into_owned()
}

#[tauri::command]
pub async fn scan_pools(app: AppHandle) -> Result<Vec<Value>> {
    background("scan_pools", move || {
        let config = app.state::<AppState>().config();
        scan_pool_storage(&config, fallible(usbpool_core::scan_pools(&[]))?)
    })
    .await
}

struct ScanCandidate {
    pool_id: String,
    format_version: Option<u32>,
    name: String,
    meta_dir: PathBuf,
    found_count: usize,
    expected_count: Option<usize>,
    missing_ids: Vec<u32>,
}

fn scan_pool_storage(config: &GuiConfig, scanned: Vec<ScannedPool>) -> Result<Vec<Value>> {
    let mut candidates: Vec<_> = scanned
        .into_iter()
        .map(|p| ScanCandidate {
            pool_id: p.pool_id,
            format_version: Some(p.format_version),
            name: p.pool_name,
            meta_dir: p.meta_dir,
            found_count: p.found_members.len(),
            expected_count: p.expected_member_ids.as_ref().map(Vec::len),
            missing_ids: p.missing_member_ids,
        })
        .collect();
    let usb_candidates = candidates.len();
    let entries = match fs::read_dir(&config.pool_root) {
        Ok(entries) => Some(entries),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.to_string()),
    };
    for entry in entries.into_iter().flatten() {
        let entry = fallible(entry)?;
        let meta_dir = entry.path();
        if !fs::symlink_metadata(&meta_dir).is_ok_and(|meta| real_directory(&meta)) {
            continue;
        }
        let path = normalized_storage_path(&meta_dir);
        if candidates[..usb_candidates]
            .iter()
            .any(|p| same_storage_path(&path, &normalized_storage_path(&p.meta_dir)))
        {
            continue;
        }
        let inspected = usbpool_core::inspect_meta_dir(&meta_dir).ok();
        let (pool_id, mut name, missing_ids, expected_count) = match inspected {
            Some(meta) => {
                if candidates[..usb_candidates]
                    .iter()
                    .any(|p| p.pool_id == meta.pool_id)
                {
                    continue;
                }
                let count = meta.expected_member_ids.len();
                (
                    meta.pool_id,
                    meta.pool_name,
                    meta.expected_member_ids,
                    Some(count),
                )
            }
            None => (String::new(), String::new(), Vec::new(), None),
        };
        if name.is_empty() {
            name = entry.file_name().to_string_lossy().into_owned();
        }
        candidates.push(ScanCandidate {
            pool_id,
            format_version: None,
            name,
            meta_dir,
            found_count: 0,
            expected_count,
            missing_ids,
        });
    }

    let mut rows: Vec<_> = candidates
        .into_iter()
        .map(|p| {
            let path = normalized_storage_path(&p.meta_dir);
            let registered = config.pools.iter().any(|r| {
                r.pool_id == p.pool_id
                    || same_storage_path(&path, &normalized_storage_path(&r.meta_dir))
            });
            let metadata_available = p.expected_count.is_some();
            let rank = if p.found_count == 0 {
                2
            } else if !registered && metadata_available && p.missing_ids.is_empty() {
                0
            } else {
                1
            };
            let meta_dir_exists = p.meta_dir.is_dir();
            let storage_bytes = directory_bytes(&p.meta_dir).unwrap_or(0);
            let deletable = !registered
                && meta_dir_exists
                && validate_deletable_meta_dir(config, &p.meta_dir, None).is_ok();
            (
                (rank, p.name.to_lowercase(), p.meta_dir.clone()),
                json!({
                    "pool_id": p.pool_id, "name": p.name, "meta_dir": p.meta_dir, "format_version": p.format_version,
                    "found_count": p.found_count, "expected_count": p.expected_count,
                    "missing_ids": p.missing_ids, "metadata_available": metadata_available,
                    "meta_dir_exists": meta_dir_exists, "storage_bytes": storage_bytes,
                    "registered": registered, "deletable": deletable,
                }),
            )
        })
        .collect();
    rows.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}

fn directory_bytes(dir: &Path) -> io::Result<u64> {
    if !real_directory(&fs::symlink_metadata(dir)?) {
        return Ok(0);
    }
    let mut dirs = vec![dir.to_path_buf()];
    let mut bytes = 0u64;
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let meta = fs::symlink_metadata(entry.path())?;
            if is_reparse_point(&meta) {
                continue;
            }
            if meta.is_dir() {
                dirs.push(entry.path());
            } else if meta.is_file() {
                bytes = bytes.saturating_add(meta.len());
            }
        }
    }
    Ok(bytes)
}

fn registration(
    m: &PoolManifest,
    mount_point: String,
    auto_mount: bool,
    mount_mode: MountMode,
) -> RegisteredPool {
    let ram_cache_mb = if m.ram_cache_bytes == 0 {
        default_ram_cache_mb()
    } else {
        (m.ram_cache_bytes / MIB).max(1)
    };
    let cache_mb = m.max_cache_bytes / MIB;
    RegisteredPool {
        pool_id: m.pool_id.clone(),
        name: m.pool_name.clone(),
        meta_dir: m.meta_dir.clone(),
        mount_point,
        mount_mode,
        auto_mount,
        raid_mode: Some(m.raid_mode),
        cache_mode: m.cache_mode,
        ram_cache_mb,
        cache_mb,
        compression: m.compression,
        usb_speed_limit_percent: m.usb_speed_limit_percent,
        auto_tier_enabled: m.auto_tier.enabled && cache_mb > 0,
        batch_file_deletes: false,
        group_delete_sync: false,
    }
}

#[tauri::command]
pub async fn register_scanned_pool(
    app: AppHandle,
    pool_id: String,
    drive_letter: char,
    auto_mount: bool,
) -> Result<RegisteredPool> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "register_scanned_pool",
        [
            t("풀 등록을 시작했어요.", "Pool registration started."),
            t("풀을 등록했어요.", "Pool registered."),
            t("풀 등록 실패", "Pool registration failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let config = state.config();
            ensure_new_registration(&config, &pool_id, None)?;
            let scanned = fallible(usbpool_core::scan_pools(&[]))?
                .into_iter()
                .find(|p| p.pool_id == pool_id)
                .ok_or_else(|| {
                    t("스캔된 풀을 찾을 수 없어요.", "Scanned pool not found.").into_owned()
                })?;
            let first = scanned.found_members.first().ok_or_else(|| {
                t(
                    "연결된 멤버를 찾을 수 없어요.",
                    "No connected member found.",
                )
                .into_owned()
            })?;
            let manifest: PoolManifest = fallible(serde_json::from_reader(fallible(
                fs::File::open(first.root.join("pool.json")),
            )?))?;
            if manifest.pool_id != pool_id {
                return Err(t(
                    "풀 정보가 스캔 이후에 변경됐어요.",
                    "Pool details changed since the scan.",
                )
                .into_owned());
            }
            require_v5_format(manifest.format_version)?;
            ensure_new_registration(&config, &manifest.pool_id, Some(&manifest.meta_dir))?;
            let mount_point = drive_point(&config, drive_letter)?;
            let pool = registration(&manifest, mount_point, auto_mount, MountMode::Disk);
            state.update_config(|cfg| {
                for member in scanned.found_members {
                    if let Some(guid) = member.volume_name {
                        let record = cfg
                            .volume_registry
                            .entry(guid.to_ascii_lowercase())
                            .or_default();
                        record.last_pool_id = Some(pool_id.clone());
                        record.last_member_id = Some(member.member_id);
                    }
                }
                cfg.pools.push(pool.clone());
            })?;
            changed(&app);
            Ok(pool)
        },
    )
    .await
}

fn offline(state: &AppState, id: &str) -> Result<RegisteredPool> {
    if state.mounting.lock_recover().contains(id) {
        return Err(t(
            "풀을 마운트하고 있어요. 완료된 뒤 다시 시도해 주세요.",
            "The pool is currently mounting. Try again when it finishes.",
        )
        .into_owned());
    }
    if state.mounts.lock_recover().contains_key(id) || state.draining.lock_recover().contains(id) {
        return Err(t(
            "풀을 안전하게 언마운트한 뒤 다시 실행해 주세요.",
            "Safely unmount the pool and try again.",
        )
        .into_owned());
    }
    state.pool(id)
}

#[tauri::command]
pub async fn format_pool(app: AppHandle, pool_id: String, confirmation: String) -> Result<()> {
    require_unexpired()?;
    background("format_pool", move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let pool = offline(&state, &pool_id)?;
        if confirmation.trim().is_empty() || confirmation != pool.name {
            return Err(t("풀 이름이 일치하지 않습니다.", "Pool name does not match.").into_owned());
        }
        let members = roots(&pool)?;
        let result = fallible(PoolEngine::format_contents(
            &members,
            &pool_id,
            PoolOpenOptions {
                meta_dir_override: Some(pool.meta_dir),
                cache_mode_override: Some(pool.cache_mode),
                ..PoolOpenOptions::default()
            },
        ));
        changed(&app);
        result
    })
    .await
}

#[tauri::command]
pub async fn rebuild_pool_metadata(
    app: AppHandle,
    pool_id: String,
) -> Result<usbpool_core::RebuildReport> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "rebuild_pool_metadata",
        [
            t("풀 메타데이터 재구성을 시작했어요.", "Pool metadata rebuild started."),
            t("풀 메타데이터 재구성이 끝났어요.", "Pool metadata rebuild finished."),
            t("풀 메타데이터 재구성 실패", "Pool metadata rebuild failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &pool_id)?;
            let config = state.config();
            let safe_path_error = || {
                t(
                    "풀 저장소 바로 아래의 일반 폴더에서만 메타데이터를 재구성할 수 있어요.",
                    "Metadata can only be rebuilt in a regular folder directly under the pool storage root.",
                )
                .into_owned()
            };
            if pool
                .meta_dir
                .components()
                .any(|part| part == Component::ParentDir)
            {
                return Err(safe_path_error());
            }
            match fs::symlink_metadata(&pool.meta_dir) {
                Ok(meta) if real_directory(&meta) => {}
                Ok(_) => return Err(safe_path_error()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
            let target = normalized_storage_path(&pool.meta_dir);
            let root = normalized_storage_path(&config.pool_root);
            if !target
                .parent()
                .is_some_and(|parent| same_storage_path(parent, &root))
            {
                return Err(safe_path_error());
            }
            match fs::symlink_metadata(target.join("commit-v5.db")) {
                Ok(_) => {
                    return Err(t(
                        "메타데이터 파일이 이미 있어요.",
                        "The metadata file already exists.",
                    )
                    .into_owned());
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
            let scanned = fallible(usbpool_core::scan_pools(&[]))?
                .into_iter()
                .find(|candidate| candidate.pool_id == pool_id)
                .ok_or_else(|| {
                    t("연결된 멤버를 찾을 수 없어요.", "No connected member found.").into_owned()
                })?;
            let roots: Vec<_> = scanned
                .found_members
                .into_iter()
                .map(|member| member.root)
                .collect();
            require_v5_members(&roots)?;
            let report = fallible(usbpool_core::rebuild_meta_from_members(&roots, &target, false))?;
            changed(&app);
            Ok(report)
        },
    )
    .await
}

fn ensure_new_registration(config: &GuiConfig, pool_id: &str, meta_dir: Option<&Path>) -> Result<()> {
    let meta_dir = meta_dir.map(normalized_storage_path);
    if config.pools.iter().any(|pool| {
        pool.pool_id == pool_id
            || meta_dir.as_ref().is_some_and(|path| {
                same_storage_path(path, &normalized_storage_path(&pool.meta_dir))
            })
    }) {
        return Err(t("이미 등록된 풀이에요.", "This pool is already registered.").into_owned());
    }
    Ok(())
}

#[tauri::command]
pub async fn unregister_pool(
    app: AppHandle,
    pool_id: String,
    delete_local_storage: Option<bool>,
) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "unregister_pool",
        [
            t("풀 등록 해제를 시작했어요.", "Pool unregistration started."),
            t("풀 등록을 해제했어요.", "Pool unregistered."),
            t("풀 등록 해제 실패", "Pool unregistration failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let storage = unregister_offline_pool(&state, &pool_id, delete_local_storage)?;
            let message = match storage {
                LocalStorageOutcome::Kept => {
                    t("로컬 풀 저장소를 유지했어요.", "Local pool storage was kept.")
                }
                LocalStorageOutcome::Absent => t(
                    "삭제할 로컬 풀 저장소가 없어요.",
                    "Local pool storage was already absent.",
                ),
                LocalStorageOutcome::Deleted => {
                    t("로컬 풀 저장소를 삭제했어요.", "Local pool storage was deleted.")
                }
            };
            log(&app, Level::Info, message);
            if delete_local_storage.unwrap_or(false) {
                release_connected_pool_volumes(&app, &state, &pool_id);
            }
            changed(&app);
            Ok(())
        },
    )
    .await
}

#[derive(Debug, PartialEq, Eq)]
enum LocalStorageOutcome {
    Kept,
    Absent,
    Deleted,
}

fn unregister_offline_pool(
    state: &AppState,
    pool_id: &str,
    delete_local_storage: Option<bool>,
) -> Result<LocalStorageOutcome> {
    let pool = offline(state, pool_id)?;
    if fallible(pool.meta_dir.join(usbpool_core::commit_v5::MAINTENANCE_JOURNAL).try_exists())? {
        return Err(pending_maintenance_message());
    }
    let delete = delete_local_storage.unwrap_or(false);
    let storage = if delete {
        match fs::symlink_metadata(&pool.meta_dir) {
            Ok(_) => {
                let path =
                    validate_deletable_meta_dir(&state.config(), &pool.meta_dir, Some(pool_id))?;
                fallible(fs::remove_dir_all(path))?;
                LocalStorageOutcome::Deleted
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => LocalStorageOutcome::Absent,
            Err(error) => return Err(error.to_string()),
        }
    } else {
        LocalStorageOutcome::Kept
    };
    state.update_config(|cfg| {
        cfg.pools.retain(|p| p.pool_id != pool_id);
        if delete {
            clear_volume_pool_references(cfg, pool_id);
        }
    })?;
    Ok(storage)
}

#[tauri::command]
pub async fn delete_unregistered_pool_storage(app: AppHandle, meta_dir: PathBuf) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "delete_unregistered_pool_storage",
        [
            t("로컬 풀 저장소 삭제를 시작했어요.", "Local pool storage deletion started."),
            t("로컬 풀 저장소를 삭제했어요.", "Local pool storage was deleted."),
            t("로컬 풀 저장소 삭제 실패", "Local pool storage deletion failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let cfg = state.config();
            let path = validate_deletable_meta_dir(&cfg, &meta_dir, None)?;
            let inspected = usbpool_core::inspect_meta_dir(&path).ok();
            if inspected.as_ref().is_some_and(|meta| {
                cfg.pools.iter().any(|pool| pool.pool_id == meta.pool_id)
            }) {
                return Err(t(
                    "등록된 풀의 로컬 저장소예요.",
                    "This local storage belongs to a registered pool.",
                )
                .into_owned());
            }
            fallible(fs::remove_dir_all(&path))?;
            if let Some(meta) = inspected.filter(|meta| !meta.pool_id.is_empty()) {
                state.update_config(|cfg| clear_volume_pool_references(cfg, &meta.pool_id))?;
                release_connected_pool_volumes(&app, &state, &meta.pool_id);
            }
            changed(&app);
            Ok(())
        },
    )
    .await
}

fn clear_volume_pool_references(cfg: &mut GuiConfig, pool_id: &str) {
    for record in cfg.volume_registry.values_mut() {
        if record.last_pool_id.as_deref() == Some(pool_id) {
            record.last_pool_id = None;
            record.last_member_id = None;
        }
    }
}

fn release_connected_pool_volumes(app: &AppHandle, state: &AppState, pool_id: &str) {
    let config = state.config();
    let app_paths: Vec<PathBuf> = storage_paths(&config)
        .into_iter()
        .map(|p| normalized_storage_path(&p))
        .collect();
    let Ok(volumes) = volumes::list_volumes(false) else {
        return;
    };
    let mut released = 0usize;
    let mut failed = 0usize;
    for v in volumes {
        if v.disk_only || v.is_system_protected || !usb(&v) {
            continue;
        }
        let Some(membership) = &v.pool_membership else {
            continue;
        };
        if membership.pool_id != pool_id {
            continue;
        }
        let root = Path::new(&v.volume_guid);
        let Ok(source) = reset_assignment_source(root, pool_id, membership.member_id) else {
            failed += 1;
            continue;
        };
        let path = normalized_storage_path(&source);
        if app_paths
            .iter()
            .any(|configured| contains_storage_path(&path, configured))
        {
            failed += 1;
            continue;
        }
        let archive_name = format!("usbpool-reset-{}", Uuid::new_v4());
        let archive = if source == root.join(".usbpool") {
            root.join(archive_name)
        } else {
            root.join(format!("{archive_name}.json"))
        };
        match fs::rename(&source, &archive) {
            Ok(()) => released += 1,
            Err(error) => {
                failed += 1;
                log(
                    app,
                    Level::Warn,
                    format!("{}: {error}", v.volume_guid),
                );
            }
        }
    }
    if released > 0 {
        let message = if is_ko() {
            format!("연결된 USB 볼륨 {released}개의 풀 할당을 해제했어요.")
        } else {
            format!("Released pool assignment from {released} connected USB volume(s).")
        };
        log(app, Level::Info, message);
    }
    if failed > 0 {
        let message = if is_ko() {
            format!("USB 볼륨 {failed}개의 풀 할당을 자동 해제하지 못했어요. 볼륨 목록에서 수동으로 해제해 주세요.")
        } else {
            format!("Could not automatically release {failed} USB volume(s). Release them manually from the volume list.")
        };
        log(app, Level::Warn, message);
    }
}

fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    metadata.file_type().is_symlink()
        || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

fn real_directory(metadata: &fs::Metadata) -> bool {
    metadata.is_dir() && !is_reparse_point(metadata)
}

fn normalized_storage_path(path: &Path) -> PathBuf {
    if let Ok(path) = fs::canonicalize(path) {
        return path;
    }
    let Ok(absolute) = std::path::absolute(path) else {
        return path.to_path_buf();
    };
    // Keep the canonical drive prefix for configured paths that do not exist yet.
    for ancestor in absolute.ancestors().skip(1) {
        if let (Ok(parent), Ok(suffix)) =
            (fs::canonicalize(ancestor), absolute.strip_prefix(ancestor))
        {
            return parent.join(suffix);
        }
    }
    absolute
}

fn same_storage_path(left: &Path, right: &Path) -> bool {
    use windows::Win32::Globalization::{CompareStringOrdinal, CSTR_EQUAL};
    if left == right {
        return true;
    }
    let left: Vec<_> = left.as_os_str().encode_wide().collect();
    let right: Vec<_> = right.as_os_str().encode_wide().collect();
    // Windows compares path casing without locale-specific rules.
    unsafe { CompareStringOrdinal(&left, &right, true) == CSTR_EQUAL }
}

fn contains_storage_path(dir: &Path, path: &Path) -> bool {
    path.ancestors()
        .any(|ancestor| same_storage_path(dir, ancestor))
}

fn validate_deletable_meta_dir(
    cfg: &GuiConfig,
    meta_dir: &Path,
    allow_registered_pool_id: Option<&str>,
) -> Result<PathBuf> {
    let unsafe_path = || {
        t(
            "이 경로의 로컬 풀 저장소를 안전하게 삭제할 수 없어요.",
            "Local pool storage cannot be safely deleted at this path.",
        )
        .into_owned()
    };
    if meta_dir
        .components()
        .any(|part| part == Component::ParentDir)
    {
        return Err(unsafe_path());
    }
    // Normalize trailing separators and dot components before checking the final entry.
    let entry: PathBuf = meta_dir.components().collect();
    if !real_directory(&fallible(fs::symlink_metadata(&entry))?) {
        return Err(unsafe_path());
    }
    let path = fallible(fs::canonicalize(&entry))?;
    if fallible(path.join(usbpool_core::commit_v5::MAINTENANCE_JOURNAL).try_exists())? {
        return Err(pending_maintenance_message());
    }
    let root = normalized_storage_path(&cfg.pool_root);
    let parent = path.parent().ok_or_else(&unsafe_path)?;
    if contains_storage_path(&path, &root) {
        return Err(unsafe_path());
    }
    let mut allowed_registration = false;
    for pool in &cfg.pools {
        let registered_path = normalized_storage_path(&pool.meta_dir);
        if Some(pool.pool_id.as_str()) == allow_registered_pool_id {
            allowed_registration |= same_storage_path(&path, &registered_path);
        } else if contains_storage_path(&path, &registered_path)
            || contains_storage_path(&registered_path, &path)
        {
            return Err(t(
                "등록된 풀의 로컬 저장소가 이 경로에 있어요.",
                "A registered pool uses local storage at this path.",
            )
            .into_owned());
        }
    }
    let legacy_storage = || {
        allowed_registration
            && fs::symlink_metadata(path.join("meta.db"))
                .is_ok_and(|meta| meta.is_file() && !is_reparse_point(&meta))
    };
    if !same_storage_path(parent, &root) && !legacy_storage() {
        return Err(unsafe_path());
    }
    Ok(path)
}

fn dos_path(path: &Path) -> PathBuf {
    let path = path.to_string_lossy();
    PathBuf::from(path.strip_prefix(r"\\?\").unwrap_or(&path))
}

fn normalize_protection_key(path: &Path) -> String {
    dos_path(path)
        .to_string_lossy()
        .trim_end_matches(['\\', '/'])
        .to_lowercase()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DirtyMemberVolume {
    pub volume_guid: String,
    pub label: String,
    pub pool_id: String,
    pub pool_name: String,
    pub member_id: u32,
    pub drive_letter: Option<char>,
    pub filesystem: String,
    pub is_pool_mounted: bool,
    pub is_pool_faulted: bool,
    pub reason_code: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ChkdskVolumeOutcome {
    pub volume_guid: String,
    pub label: String,
    pub pool_name: String,
    pub member_id: u32,
    pub succeeded: bool,
    pub repaired: bool,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    pub output_summary: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ChkdskBatchSummary {
    pub outcomes: Vec<ChkdskVolumeOutcome>,
    pub remounted_pools: Vec<String>,
    pub remount_errors: Vec<String>,
    pub left_unmounted_pools: Vec<String>,
    pub protection: GuiProtectionStatus,
}

#[derive(Clone, Debug, Serialize)]
pub struct GuiProtectionStatus {
    #[serde(flatten)]
    pub status: ProtectionStatus,
    pub verified_defender_paths: Vec<String>,
    pub volume_health_checked: bool,
    pub volume_health_error: Option<String>,
    pub dirty_volumes: Vec<DirtyMemberVolume>,
}

fn collect_dirty_member_volumes(state: &AppState) -> (bool, Option<String>, Vec<DirtyMemberVolume>) {
    let config = state.config();
    let registered: HashMap<&str, &RegisteredPool> = config.pools.iter()
        .map(|pool| (pool.pool_id.as_str(), pool))
        .collect();
    let registry: HashMap<_, _> = config.volume_registry.iter()
        .map(|(guid, record)| (normalize_volume_guid(guid), record))
        .collect();
    let volumes = match volumes::list_volumes(false) {
        Ok(volumes) => volumes,
        Err(error) => return (false, Some(error.to_string()), Vec::new()),
    };
    let candidates: Vec<_> = volumes.into_iter()
        .filter(|volume| volume.has_media && !volume.disk_only && !volume.is_system_protected)
        .filter_map(|volume| {
            let live = volume.pool_membership.as_ref().and_then(|member| {
                let pool = registered.get(member.pool_id.as_str())?;
                Some((*pool, member.member_id))
            });
            let (pool, member_id, label) = if let Some((pool, member_id)) = live {
                (pool, member_id, volume.label.clone())
            } else {
                let record = registry.get(&normalize_volume_guid(&volume.volume_guid))?;
                let pool = registered.get(record.last_pool_id.as_deref()?)?;
                let label = if record.last_label.is_empty() { &volume.label } else { &record.last_label };
                (*pool, record.last_member_id?, label.clone())
            };
            Some((volume, pool, member_id, label))
        })
        .collect();
    if candidates.is_empty() {
        return (true, None, Vec::new());
    }
    let guids: Vec<_> = candidates.iter().map(|(volume, ..)| volume.volume_guid.clone()).collect();
    let health = match inspect_volume_health(&guids) {
        Ok(health) => health,
        Err(error) => return (false, Some(error.to_string()), Vec::new()),
    };
    let mounts = state.mounts.lock_recover();
    let mut dirty: Vec<_> = candidates.into_iter().zip(health)
        .filter_map(|((volume, pool, member_id, label), health)| {
            if !health.needs_chkdsk {
                return None;
            }
            let mount = mounts.get(&pool.pool_id);
            Some(DirtyMemberVolume {
                volume_guid: volume.volume_guid,
                label,
                pool_id: pool.pool_id.clone(),
                pool_name: pool.name.clone(),
                member_id,
                drive_letter: volume.drive_letter,
                filesystem: volume.filesystem,
                is_pool_mounted: mount.is_some(),
                is_pool_faulted: mount.is_some_and(|mount| mount.engine.is_faulted()),
                reason_code: health.reason_code?,
            })
        })
        .collect();
    dirty.sort_by(|a, b| (&a.pool_name, a.member_id).cmp(&(&b.pool_name, b.member_id)));
    (true, None, dirty)
}

fn gui_protection_status(state: &AppState, status: ProtectionStatus) -> Result<GuiProtectionStatus> {
    let config = if status.defender_exclusions_readable {
        state.update_config_if_changed(|config| {
            let mut changed = false;
            for entry in &status.backend_paths {
                if let Some(excluded) = entry.defender_excluded {
                    let key = normalize_protection_key(&entry.path);
                    changed |= if excluded {
                        config.verified_defender_paths.insert(key)
                    } else {
                        config.verified_defender_paths.remove(&key)
                    };
                }
            }
            changed
        })?
    } else {
        state.config()
    };
    let (volume_health_checked, volume_health_error, dirty_volumes) = collect_dirty_member_volumes(state);
    Ok(GuiProtectionStatus {
        status,
        verified_defender_paths: config.verified_defender_paths.into_iter().collect(),
        volume_health_checked,
        volume_health_error,
        dirty_volumes,
    })
}

fn protection_paths(cfg: &GuiConfig) -> Vec<PathBuf> {
    let mut candidates = BTreeSet::from([dos_path(&cfg.mount_root), dos_path(&cfg.pool_root)]);
    candidates.extend(cfg.pools.iter().map(|p| dos_path(&p.meta_dir)));
    candidates.extend(cfg.volume_registry.values().filter_map(|r| {
        r.managed_mount_path
            .as_deref()
            .and_then(Path::parent)
            .map(dos_path)
    }));
    // Keep only top-most directories; Defender and Search exclusions apply recursively to subfolders.
    let mut sorted: Vec<_> = candidates.into_iter().collect();
    sorted.sort_by_key(|p| normalize_protection_key(p));
    let mut roots: Vec<PathBuf> = Vec::new();
    for path in sorted {
        let key = normalize_protection_key(&path);
        if roots.iter().any(|existing| {
            let parent = normalize_protection_key(existing);
            key == parent
                || key
                    .strip_prefix(&parent)
                    .is_some_and(|rest| rest.starts_with('\\'))
        }) {
            continue;
        }
        roots.push(path);
    }
    roots
}

#[tauri::command]
pub async fn inspect_protection(app: AppHandle) -> Result<GuiProtectionStatus> {
    background("inspect_protection", move || {
        let state = app.state::<AppState>();
        refresh_gui_protection(&state)
    })
    .await
}

#[tauri::command]
pub async fn apply_protection(app: AppHandle) -> Result<GuiProtectionStatus> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "apply_protection",
        [
            t("보호 규칙 적용을 시작했어요.", "Applying protection rules."),
            t("보호 규칙을 적용했어요.", "Protection rules applied."),
            t("보호 규칙 적용 실패", "Unable to apply protection rules"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let backend_paths = protection_paths(&state.config());
            let results = admin(
                &state,
                vec![
                    AdminOp::ApplyProtection {
                        backend_paths: backend_paths.clone(),
                    },
                    AdminOp::InspectProtection { backend_paths },
                ],
            )?;
            if let Some(AdminOpResult::ApplyProtection(report)) = results.first() {
                if let Some(error) = &report.compression_error {
                    let message = t("NTFS 압축 해제 경고", "NTFS compression warning");
                    log(&app, Level::Warn, format!("{message} · {error}"));
                }
            }
            match results.as_slice() {
                [AdminOpResult::ApplyProtection(_), AdminOpResult::InspectProtection(status)] => {
                    gui_protection_status(&state, status.clone())
                }
                [AdminOpResult::Error(error), _] | [_, AdminOpResult::Error(error)] => {
                    Err(error.clone())
                }
                _ => Err(t(
                    "보호 상태를 확인할 수 없어요.",
                    "Unable to confirm protection status.",
                )
                .into_owned()),
            }
        },
    )
    .await
}

fn refresh_gui_protection(state: &AppState) -> Result<GuiProtectionStatus> {
    let paths = protection_paths(&state.config());
    let status = fallible(usbpool_win::protection::inspect_protection(&paths))?;
    gui_protection_status(state, status)
}

#[tauri::command]
pub async fn repair_dirty_volumes(app: AppHandle) -> Result<ChkdskBatchSummary> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "repair_dirty_volumes",
        [
            t("USB 파일시스템 검사·복구를 시작했어요.", "Starting USB filesystem repair."),
            t("USB 파일시스템 검사·복구 작업이 끝났어요.", "USB filesystem repair batch finished."),
            t("USB 파일시스템 검사·복구 작업 실패", "USB filesystem repair batch failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation_named(t(
                "USB 파일시스템 검사·복구 (chkdsk)",
                "Checking and repairing USB filesystems (chkdsk)",
            ))?;
            let (_, _, dirty) = collect_dirty_member_volumes(&state);
            let mut outcomes = Vec::new();
            let mut remounted_pools = Vec::new();
            let mut remount_errors = Vec::new();
            let mut left_unmounted_pools = Vec::new();
            if !dirty.is_empty() {
                let mounted: BTreeMap<_, _> = dirty.iter()
                    .filter(|volume| volume.is_pool_mounted)
                    .map(|volume| (&volume.pool_id, (&volume.pool_name, volume.is_pool_faulted)))
                    .collect();
                for (pool_id, (pool_name, _)) in &mounted {
                    drain_mount(&app, &state, pool_id, false)
                        .map_err(|error| format!("{pool_name} · {error}"))?;
                }
                if !mounted.is_empty() {
                    thread::sleep(Duration::from_millis(300));
                    changed(&app);
                }
                let ops = dirty.iter().map(|volume| AdminOp::RepairVolumeChkdsk {
                    volume_guid: volume.volume_guid.clone(),
                }).collect();
                let results = admin(&state, ops).map_err(|error| {
                    changed(&app);
                    if mounted.is_empty() {
                        return error;
                    }
                    let names = mounted.values().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(", ");
                    let message = t("언마운트 상태로 남은 풀", "Pools left unmounted");
                    format!("{error} · {message} · {names}")
                })?;
                outcomes = dirty.iter().zip(results).map(|(volume, result)| {
                    let (succeeded, repaired, exit_code, error, output_summary) = match result {
                        AdminOpResult::RepairVolumeChkdsk(report) => (
                            report.succeeded, report.repaired, Some(report.exit_code), None,
                            Some(report.output_summary),
                        ),
                        AdminOpResult::Error(error) | AdminOpResult::Skipped(error) => {
                            (false, false, None, Some(error), None)
                        }
                        _ => (false, false, None, Some(t(
                            "관리자 헬퍼의 복구 응답을 확인할 수 없어요.",
                            "Unexpected repair response from the admin helper.",
                        ).into_owned()), None),
                    };
                    let member = t("멤버", "Member");
                    let result = if succeeded {
                        if repaired { t("복구됨", "Repaired") } else { t("오류 없음", "No errors") }
                            .into_owned()
                    } else {
                        error.clone().unwrap_or_else(|| format!(
                            "{} (chkdsk {})", t("복구 실패", "Repair failed"), exit_code.unwrap_or(-1),
                        ))
                    };
                    let level = if succeeded { Level::Info } else { Level::Error };
                    log(&app, level, format!("{} · {member} #{} · {result}", volume.label, u64::from(volume.member_id) + 1));
                    ChkdskVolumeOutcome {
                        volume_guid: volume.volume_guid.clone(),
                        label: volume.label.clone(),
                        pool_name: volume.pool_name.clone(),
                        member_id: volume.member_id,
                        succeeded, repaired, exit_code, error, output_summary,
                    }
                }).collect();
                thread::sleep(Duration::from_millis(300));
                for (pool_id, (pool_name, was_faulted)) in mounted {
                    let all_succeeded = dirty.iter().zip(&outcomes)
                        .filter(|(volume, _)| &volume.pool_id == pool_id)
                        .all(|(_, outcome)| outcome.succeeded);
                    if was_faulted || !all_succeeded {
                        left_unmounted_pools.push(pool_name.clone());
                    } else {
                        match mount_locked_with_notify(&state, pool_id, &[], || changed(&app)) {
                            Ok(()) => remounted_pools.push(pool_name.clone()),
                            Err(error) => remount_errors.push(format!("{pool_name} · {error}")),
                        }
                    }
                }
                changed(&app);
            }
            Ok(ChkdskBatchSummary {
                outcomes,
                remounted_pools,
                remount_errors,
                left_unmounted_pools,
                protection: refresh_gui_protection(&state)?,
            })
        },
    )
    .await
}

const CLUSTER_BYTES: u32 = 131_072;

struct NewMember {
    member_id: Option<u32>,
    volume: VolumeInfo,
    folder: PathBuf,
    label: String,
    target: ReviewedVolume,
}

fn member_batch(members: &[NewMember], backend_paths: Vec<PathBuf>) -> Vec<AdminOp> {
    let mut ops = Vec::with_capacity(members.len() * 2 + 1);
    for m in members {
        ops.push(AdminOp::FormatReviewed {
            target: m.target.clone(),
            label: m.label.clone(),
            cluster_bytes: CLUSTER_BYTES,
        });
        ops.push(AdminOp::MountToFolder {
            volume_guid: m.volume.volume_guid.clone(),
            folder: m.folder.clone(),
        });
    }
    ops.push(AdminOp::ApplyProtection { backend_paths });
    ops
}

fn execute_members(
    app: &AppHandle,
    state: &AppState,
    job: &Job<'_>,
    members: &[NewMember],
    protection: Vec<PathBuf>,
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
    let results = admin(state, member_batch(members, protection))?;
    let (member_results, _) = results.as_chunks::<2>();
    let mut formatted = 0;
    let mut mounted = 0;
    for (member, pair) in members.iter().zip(member_results) {
        let label = &member.volume.label;
        let guid = &member.volume.volume_guid;
        for (step, result) in [
            (t("exFAT 포맷", "exFAT format"), &pair[0]),
            (t("폴더 마운트", "Folder mount"), &pair[1]),
        ] {
            let (level, outcome) = match result {
                AdminOpResult::FormatExfat => {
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
            log(app, level, format!("{step} · {label} ({guid}) · {outcome}"));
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
            [AdminOpResult::FormatExfat, AdminOpResult::MountToFolder(_)]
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

#[derive(Deserialize)]
pub struct CreatePool {
    #[serde(default)]
    format_version: Option<u32>,
    job_id: String,
    members: Vec<MemberInput>,
    name: String,
    drive_letter: char,
    #[serde(default)]
    mount_mode: MountMode,
    #[serde(default = "default_raid_mode")]
    raid_mode: RaidMode,
    compression: CompressionCodec,
    cache_mode: CacheMode,
    #[serde(default = "crate::config::default_ram_cache_mb")]
    ram_cache_mb: u64,
    #[serde(default = "crate::config::default_cache_mb")]
    cache_mb: u64,
    reserve_percent: u8,
    #[serde(default = "crate::config::default_usb_speed_limit_percent")]
    usb_speed_limit_percent: u8,
    auto_tier_enabled: bool,
    auto_mount: bool,
    mount_now: bool,
}

fn default_raid_mode() -> RaidMode {
    RaidMode::Raid5
}

fn validate_create_pool_request(
    members_len: usize,
    reserve_percent: u8,
    raid_mode: RaidMode,
) -> Result<()> {
    if raid_mode == RaidMode::Raid5 && members_len < 2 {
        return Err(t(
            "RAID 5 풀은 USB를 2대 이상 선택해야 만들 수 있어요.",
            "RAID 5 pools require at least 2 USB volumes.",
        )
        .into_owned());
    }
    if members_len == 0 || reserve_percent > 50 {
        return Err(t(
            "멤버 선택, 풀 이름과 OP 비율(0–50%)을 확인해 주세요.",
            "Check the selected members, pool name, and OP percentage (0–50%).",
        )
        .into_owned());
    }
    Ok(())
}

fn cache_mb_to_bytes(cache_mb: u64) -> Result<u64> {
    cache_mb
        .checked_mul(MIB)
        .ok_or_else(|| t("캐시 용량이 너무 커요.", "The cache size is too large.").into_owned())
}

fn pool_cache_bytes(ram_cache_mb: u64, cache_mb: u64) -> Result<(u64, u64)> {
    if ram_cache_mb == 0 {
        return Err(t(
            "RAM 캐시 용량은 0보다 커야 해요.",
            "RAM cache size must be greater than zero.",
        )
        .into_owned());
    }
    Ok((cache_mb_to_bytes(ram_cache_mb)?, cache_mb_to_bytes(cache_mb)?))
}

fn validate_usb_speed_limit_percent(pct: u8) -> Result<()> {
    if !(1..=100).contains(&pct) {
        return Err(t(
            "USB 속도 제한은 1%에서 100% 사이여야 해요.",
            "USB speed limit must be between 1% and 100%.",
        )
        .into_owned());
    }
    Ok(())
}

fn save_pool_cache(
    state: &AppState,
    id: &str,
    ram_cache_mb: u64,
    cache_mb: u64,
    auto_tier_enabled: bool,
    auto_mount: Option<bool>,
    compression: Option<CompressionCodec>,
    cache_mode: Option<CacheMode>,
    usb_speed_limit_percent: Option<u8>,
    drive_letter: Option<char>,
    delete_options: Option<(bool, bool)>,
    mount_mode: Option<MountMode>,
) -> Result<()> {
    pool_cache_bytes(ram_cache_mb, cache_mb)?;
    if let Some(pct) = usb_speed_limit_percent {
        validate_usb_speed_limit_percent(pct)?;
    }
    let drive_locked = drive_letter.is_some()
        && (state.mounts.lock_recover().contains_key(id)
            || state.mounting.lock_recover().contains(id)
            || state.draining.lock_recover().contains(id));
    state.try_update_config_if_changed(|config| {
        let index = config.pools.iter().position(|pool| pool.pool_id == id).ok_or_else(|| {
            t("등록된 풀을 찾을 수 없어요.", "Registered pool not found.").into_owned()
        })?;
        if let Some(letter) = drive_letter.map(|letter| letter.to_ascii_uppercase()) {
            let point = format!("{letter}:");
            if !config.pools[index].mount_point.eq_ignore_ascii_case(&point) {
                if drive_locked {
                    return Err(t(
                        "드라이브 문자를 바꾸려면 먼저 풀을 안전 언마운트해 주세요.",
                        "Safely unmount the pool before changing its drive letter.",
                    ).into_owned());
                }
                config.pools[index].mount_point = drive_point(config, letter)?;
            }
        }
        let pool = &mut config.pools[index];
        pool.ram_cache_mb = ram_cache_mb;
        pool.cache_mb = cache_mb;
        if let Some((batch, group_sync)) = delete_options {
            pool.batch_file_deletes = batch;
            pool.group_delete_sync = batch && group_sync;
        }
        pool.auto_tier_enabled = auto_tier_enabled && cache_mb > 0;
        pool.auto_mount = auto_mount.unwrap_or(pool.auto_mount);
        pool.mount_mode = mount_mode.unwrap_or(pool.mount_mode);
        pool.compression = compression.unwrap_or(pool.compression);
        pool.cache_mode = cache_mode.unwrap_or(pool.cache_mode);
        pool.usb_speed_limit_percent =
            usb_speed_limit_percent.unwrap_or(pool.usb_speed_limit_percent);
        Ok(true)
    })?;
    Ok(())
}

#[tauri::command]
pub async fn update_pool_cache(
    app: AppHandle,
    pool_id: String,
    ram_cache_mb: u64,
    cache_mb: u64,
    auto_tier_enabled: bool,
    auto_mount: Option<bool>,
    compression: Option<CompressionCodec>,
    cache_mode: Option<CacheMode>,
    usb_speed_limit_percent: Option<u8>,
    drive_letter: Option<char>,
    batch_file_deletes: Option<bool>,
    group_delete_sync: Option<bool>,
    mount_mode: Option<MountMode>,
) -> Result<bool> {
    require_unexpired()?;
    background("update_pool_cache", move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        save_pool_cache(
            &state,
            &pool_id,
            ram_cache_mb,
            cache_mb,
            auto_tier_enabled,
            auto_mount,
            compression,
            cache_mode,
            usb_speed_limit_percent,
            drive_letter,
            batch_file_deletes.map(|batch| (batch, group_delete_sync.unwrap_or(false))),
            mount_mode,
        )?;
        let mounted = state.mounts.lock_recover().contains_key(&pool_id);
        changed(&app);
        Ok(mounted)
    })
    .await
}

fn validate_member_disks(
    raid_mode: RaidMode,
    disk_numbers: impl IntoIterator<Item = Option<u32>>,
) -> Result<()> {
    if raid_mode != RaidMode::Raid5 {
        return Ok(());
    }
    let mut seen = BTreeSet::new();
    for number in disk_numbers.into_iter().flatten() {
        if !seen.insert(number) {
            return Err(t(
                "같은 물리 디스크의 볼륨을 여러 개 선택했어요.",
                "Select only one volume per physical disk.",
            )
            .into_owned());
        }
    }
    Ok(())
}

fn new_pool_name<'a>(config: &GuiConfig, name: &'a str) -> Result<&'a str> {
    let name = folder_name(name)?;
    if config
        .pools
        .iter()
        .any(|pool| pool.name.eq_ignore_ascii_case(name))
    {
        return Err(t(
            "같은 이름의 풀이 이미 있어요. 다른 이름을 입력해 주세요.",
            "A pool with this name already exists. Choose a different name.",
        )
        .into_owned());
    }
    Ok(name)
}

fn ensure_unassigned_members(selected: &[VolumeInfo]) -> Result<()> {
    if selected
        .iter()
        .any(|volume| volume.pool_membership.is_some())
    {
        return Err(t(
            "이미 다른 풀에 속한 USB 볼륨이 포함되어 있어요.",
            "One of the selected USB volumes already belongs to another pool.",
        )
        .into_owned());
    }
    Ok(())
}

fn creation_format(
    version: Option<u32>,
    raid: RaidMode,
    members: usize,
    _tier: bool,
) -> Result<usbpool_core::PoolFormat> {
    require_v5_format(version.unwrap_or(usbpool_core::config::FORMAT_VERSION_V5))?;
    match raid {
        RaidMode::Raid5 if !(2..=256).contains(&members) => {
            return Err(t(
                "v5 RAID 5에는 USB가 2~256대 필요해요.",
                "v5 RAID 5 requires 2–256 USB volumes.",
            )
            .into_owned());
        }
        RaidMode::Raid0 if !(1..=256).contains(&members) => {
            return Err(t(
                "v5 RAID 0에는 USB가 1~256대 필요해요.",
                "v5 RAID 0 requires 1–256 USB volumes.",
            )
            .into_owned());
        }
        _ => {}
    }
    Ok(usbpool_core::PoolFormat::V5)
}

#[tauri::command]
pub async fn create_pool_wizard(app: AppHandle, req: CreatePool) -> Result<Value> {
    require_unexpired()?;
    validate_create_pool_request(req.members.len(), req.reserve_percent, req.raid_mode)?;
    // Reject unsupported combinations before any backup, format or mount changes.
    let format = creation_format(req.format_version, req.raid_mode, req.members.len(), req.auto_tier_enabled)?;
    validate_usb_speed_limit_percent(req.usb_speed_limit_percent)?;
    background_logged(
        app.clone(),
        "create_pool_wizard",
        [
            t("풀 생성을 시작했어요.", "Pool creation started."),
            t("풀을 만들었어요.", "Pool created."),
            t("풀 생성 실패", "Pool creation failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let cfg = state.config();
            let name = new_pool_name(&cfg, &req.name)?;
            let (ram_cache_bytes, max_cache_bytes) = pool_cache_bytes(req.ram_cache_mb, req.cache_mb)?;
            // Pool initialization needs two stripes per member in each enabled cache.
            // Check before preparing or formatting any volume.
            let minimum = 2 * req.members.len() as u64 * usbpool_core::config::DEFAULT_STRIPE_SIZE as u64;
            if ram_cache_bytes < minimum || (max_cache_bytes != 0 && max_cache_bytes < minimum) {
                let mib = minimum.div_ceil(1024 * 1024);
                return Err(if is_ko() {
                    format!("선택한 USB 수에 맞춰 RAM 캐시와 사용 중인 디스크 캐시를 각각 {mib} MiB 이상으로 설정해 주세요.")
                } else {
                    format!("Set RAM and each enabled disk cache to at least {mib} MiB for the selected volumes.")
                });
            }
            let job = state.job(req.job_id)?;
            let mount_point = drive_point(&cfg, req.drive_letter)?;
            let root = mount_root(&cfg.mount_root)?;
            let meta = mount_root(&cfg.pool_root)?;
            let paths = storage_paths(&cfg);
            let selected: Vec<_> = req
                .members
                .iter()
                .enumerate()
                .map(|(index, m)| {
                    volume(&m.volume_guid).map_err(|error| {
                        let label = describe_member(Some(index as u32), None, "", None, Some(&m.volume_guid));
                        member_error(&label, error)
                    })
                })
                .collect::<Result<_>>()?;
            ensure_unassigned_members(&selected)?;
            if selected
                .iter()
                .map(|v| v.volume_guid.to_ascii_lowercase())
                .collect::<BTreeSet<_>>()
                .len()
                != selected.len()
            {
                return Err(t(
                    "같은 볼륨을 두 번 선택했어요.",
                    "The same volume was selected twice.",
                )
                .into_owned());
            }
            validate_member_disks(req.raid_mode, selected.iter().map(|v| v.disk_number))?;
            fallible(volumes::ensure_storage_paths_outside(&selected, &paths))?;
            let mut members = Vec::new();
            let mut reserved_folders = BTreeSet::new();
            for (index, (v, input)) in selected.into_iter().zip(req.members).enumerate() {
                let label = describe_member(Some(index as u32), Some(&v), "", None, Some(&v.volume_guid));
                let folder = allocate_member_folder(
                    &cfg,
                    &root,
                    &format!("{name}_m{}", index + 1),
                    &v,
                    &mut reserved_folders,
                ).map_err(|error| member_error(&label, error))?;
                let fingerprint = prepare_format(&app, &job, &v, &cfg.backup_root, &input)
                    .map_err(|error| member_error(&label, error))?;
                let target = reviewed_volume(&v, fingerprint, &paths);
                members.push(NewMember {
                    member_id: Some(index as u32),
                    volume: v,
                    folder,
                    label: format!("WUP{}", index + 1),
                    target,
                });
            }
            let mut warning =
                execute_members(&app, &state, &job, &members, vec![root, meta.clone()])?;
            job.progress(
                &app,
                &t("풀 메타데이터 초기화", "Initializing pool metadata"),
                0,
                0,
                false,
            );
            let roots: Vec<_> = members.iter().map(|m| m.folder.join(".usbpool")).collect();
            let manifest = fallible(PoolEngine::init(
                &roots,
                PoolInitOptions {
                    format,
                    pool_name: name.to_owned(),
                    meta_dir: Some(meta.join(Uuid::new_v4().to_string())),
                    raid_mode: req.raid_mode,
                    cache_mode: req.cache_mode,
                    ram_cache_bytes,
                    max_cache_bytes,
                    compression: req.compression,
                    reserve_percent: req.reserve_percent,
                    usb_speed_limit_percent: req.usb_speed_limit_percent,
                    auto_tier: AutoTierConfig {
                        enabled: req.auto_tier_enabled && req.cache_mb > 0,
                        ..AutoTierConfig::default()
                    },
                    ..PoolInitOptions::default()
                },
            )).map_err(|error| {
                let labels = members.iter().enumerate().map(|(index, member)| {
                    let id = index as u32;
                    (id, describe_member(
                        Some(id), Some(&member.volume), &member.label, Some(&member.folder),
                        Some(&member.volume.volume_guid),
                    ))
                }).collect();
                enrich_pool_error(error, &labels)
            })?;
            let pool = registration(&manifest, mount_point, req.auto_mount, req.mount_mode);
            state.update_config(|cfg| {
                for (index, m) in members.iter().enumerate() {
                    let record = cfg.record(&m.volume.volume_guid, m.volume.drive_letter, &m.label);
                    record.last_pool_id = Some(pool.pool_id.clone());
                    record.last_member_id = Some(index as u32);
                }
                cfg.pools.push(pool.clone());
            })?;
            if req.mount_now {
                if let Err(error) =
                    mount_with_log(&app, || mount_locked(&state, &pool.pool_id, &roots))
                {
                    let prefix = warning.map_or(String::new(), |w| format!("{w} / "));
                    warning = Some(if is_ko() {
                        format!("{prefix}마운트 실패: {error}")
                    } else {
                        format!("{prefix}Mount failed: {error}")
                    });
                }
            }
            changed(&app);
            Ok(json!({ "pool": pool, "warning": warning }))
        },
    )
    .await
}

struct MountTimings {
    resolve_ms: u128,
    usb3_ms: u128,
    open_ms: u128,
    winfsp_ms: u128,
}

fn member_label(id: u32) -> String {
    let number = u64::from(id) + 1;
    t(&format!("멤버 {number}"), &format!("Member {number}")).into_owned()
}

fn describe_member(
    id: Option<u32>,
    volume: Option<&VolumeInfo>,
    saved_label: &str,
    path: Option<&Path>,
    guid: Option<&str>,
) -> String {
    let mut parts = Vec::new();
    if let Some(volume) = volume {
        if !volume.product_name.trim().is_empty() {
            parts.push(volume.product_name.clone());
        }
    }
    let label = volume
        .map(|volume| volume.label.as_str())
        .filter(|label| !label.trim().is_empty())
        .unwrap_or(saved_label);
    if !label.trim().is_empty() && !parts.iter().any(|part| part == label) {
        parts.push(label.to_owned());
    }
    if let Some(disk) = volume.and_then(|volume| volume.disk_number) {
        parts.push(t(&format!("디스크 {disk}"), &format!("Disk {disk}")).into_owned());
    }
    if let Some(path) = path {
        parts.push(path.display().to_string());
    } else if let Some(path) = volume.and_then(|volume| volume.access_paths.first()) {
        parts.push(path.clone());
    }
    if parts.is_empty() {
        parts.extend(guid.map(str::to_owned));
    }
    match id {
        Some(id) if parts.is_empty() => member_label(id),
        Some(id) => format!("{} ({})", member_label(id), parts.join(" / ")),
        None => parts.join(" / "),
    }
}

fn pool_member_labels(
    pool: &RegisteredPool,
    config: &GuiConfig,
    inventory: &[VolumeInfo],
    roots: &[(u32, PathBuf)],
) -> BTreeMap<u32, String> {
    let mut live = BTreeMap::new();
    for volume in inventory {
        if let Some(member) = volume.pool_membership.as_ref().filter(|m| m.pool_id == pool.pool_id) {
            // Duplicate manifests do not establish which connected device belongs to this ID.
            live.entry(member.member_id)
                .and_modify(|entry| *entry = None)
                .or_insert(Some(volume));
        }
    }
    let records: Vec<_> = config
        .volume_registry
        .iter()
        .filter_map(|(guid, record)| {
            let id = record.last_member_id?;
            (record.last_pool_id.as_deref() == Some(pool.pool_id.as_str()))
                .then_some((id, guid, record))
        })
        .collect();
    let ids: BTreeSet<_> = live
        .keys()
        .copied()
        .chain(roots.iter().map(|(id, _)| *id))
        .chain(records.iter().map(|(id, _, _)| *id))
        .collect();
    ids.into_iter().map(|id| {
        let volume = live.get(&id).copied().flatten();
        let mut saved = records.iter().filter(|(member, guid, _)| {
            *member == id && volume.is_none_or(|volume| volume.volume_guid.eq_ignore_ascii_case(guid))
        });
        let record = saved.next().filter(|_| saved.next().is_none());
        let volume = volume.or_else(|| {
            let (_, guid, _) = record?;
            inventory.iter().find(|volume| {
                volume.volume_guid.eq_ignore_ascii_case(guid) && volume.pool_membership.is_none()
            })
        });
        let root = roots.iter().find(|(member, _)| *member == id).map(|(_, path)| path.as_path());
        let path = root.or_else(|| record.and_then(|(_, _, record)| record.managed_mount_path.as_deref()));
        let label = describe_member(
            Some(id),
            volume,
            record.map_or("", |(_, _, record)| record.last_label.as_str()),
            path,
            volume.map(|v| v.volume_guid.as_str()).or_else(|| record.map(|(_, guid, _)| guid.as_str())),
        );
        (id, label)
    }).collect()
}

fn error_member_ids(error: &str) -> BTreeSet<u32> {
    let mut ids_found = BTreeSet::new();
    let words = error.split(|ch: char| !(ch.is_alphanumeric() || ch == '_'));
    let mut previous_was_member = false;
    for word in words.filter(|word| !word.is_empty()) {
        if previous_was_member {
            ids_found.extend(word.parse::<u32>());
        }
        previous_was_member = word.eq_ignore_ascii_case("member");
    }
    if let Some((_, rest)) = error.split_once("missing member IDs [") {
        if let Some((list, _)) = rest.split_once(']') {
            ids_found.extend(list.split(',').filter_map(|id| id.trim().parse::<u32>().ok()));
        }
    }
    ids_found
}

fn enrich_pool_error(error: String, members: &BTreeMap<u32, String>) -> String {
    let ids_found = error_member_ids(&error);
    if ids_found.is_empty() {
        error
    } else {
        let labels: Vec<_> = ids_found.into_iter()
            .map(|id| members.get(&id).cloned().unwrap_or_else(|| member_label(id)))
            .collect();
        format!("{} · {error}", labels.join(", "))
    }
}

pub(crate) fn pool_fault_message(
    fault: Option<PoolFaultInfo>,
    fallback: String,
    members: &BTreeMap<u32, String>,
) -> String {
    match fault {
        Some(PoolFaultInfo { member_id: Some(id), reason }) => {
            let label = members.get(&id).cloned().unwrap_or_else(|| member_label(id));
            format!("{label} · {reason}")
        }
        Some(PoolFaultInfo { reason, .. }) => enrich_pool_error(reason, members),
        None => enrich_pool_error(fallback, members),
    }
}

pub(crate) fn generic_pool_fault() -> String {
    t("풀 I/O 오류가 발생했어요.", "Pool I/O error.").into_owned()
}

fn pool_op_name(state: &AppState, id: &str, ko: &str, en: &str) -> String {
    let name = state
        .pool(id)
        .map(|pool| pool.name)
        .unwrap_or_else(|_| id.to_owned());
    if is_ko() {
        format!("{name} {ko}")
    } else {
        format!("{en} ({name})")
    }
}

fn apply_hub_topology_to_engine(
    engine: &PoolEngine,
    hub_external_power: &BTreeMap<String, bool>,
    volume_hub_overrides: &BTreeMap<String, String>,
    volumes: &[VolumeInfo],
) {
    let members = engine.member_roots_with_ids();
    let topology =
        volumes::inspect_member_usb_topology_with_overrides(&members, volumes, volume_hub_overrides);
    let (member_hubs, hub_limits) = topology.unpowered_hub_write_limits(
        hub_external_power,
        usbpool_core::UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
    );
    engine.set_member_hub_groups(topology.member_hub_groups);
    engine.set_hub_write_limits(member_hubs, hub_limits);
}

fn open_with_roots(
    p: &RegisteredPool,
    member_roots: &[PathBuf],
    config: &GuiConfig,
) -> Result<PoolEngine> {
    let inventory = volumes::list_volumes(true).unwrap_or_default();
    open_with_roots_timed(p, member_roots, config, &inventory).map(|(engine, _, _)| engine)
}

fn open_with_roots_timed(
    p: &RegisteredPool,
    member_roots: &[PathBuf],
    config: &GuiConfig,
    inventory: &[VolumeInfo],
) -> Result<(PoolEngine, u128, u128)> {
    let usb3_started = Instant::now();
    let usb3_member_roots = volumes::usb3_member_roots_with_volumes(member_roots, inventory);
    let usb3_ms = usb3_started.elapsed().as_millis();
    let open_started = Instant::now();
    require_v5_members(member_roots)?;
    let engine = fallible(PoolEngine::open_with_options(
        member_roots,
        PoolOpenOptions {
            meta_dir_override: Some(p.meta_dir.clone()),
            compression_override: Some(p.compression),
            cache_mode_override: Some(p.cache_mode),
            batch_file_deletes: p.batch_file_deletes,
            group_delete_sync: p.group_delete_sync,
            ram_cache_bytes_override: (p.ram_cache_mb > 0)
                .then(|| cache_mb_to_bytes(p.ram_cache_mb))
                .transpose()?,
            max_cache_bytes_override: Some(cache_mb_to_bytes(p.cache_mb)?),
            auto_tier_enabled_override: Some(p.auto_tier_enabled),
            usb_speed_limit_percent_override: Some(p.usb_speed_limit_percent),
            destage_limit_mbps_override: Some(0),
            usb3_member_roots,
            ..PoolOpenOptions::default()
        },
    ))?;
    apply_hub_topology_to_engine(
        &engine,
        &config.hub_external_power,
        &config.volume_hub_overrides,
        inventory,
    );
    let open_ms = open_started.elapsed().as_millis();
    Ok((engine, usb3_ms, open_ms))
}

fn start_mount_timed(
    pool: RegisteredPool,
    member_roots: &[PathBuf],
    config: &GuiConfig,
    mount: impl FnOnce(Arc<PoolEngine>, MountOptions) -> Result<MountedPool>,
) -> Result<(ActiveMount, MountTimings)> {
    let mut pending_engine = None;
    let mut labels = Arc::new(pool_member_labels(&pool, config, &[], &[]));
    let result = catch_unwind(AssertUnwindSafe(|| {
        let (resolved_roots, resolve_ms) = if member_roots.is_empty() {
            let started = Instant::now();
            let found = roots(&pool)?;
            (found, started.elapsed().as_millis())
        } else {
            (member_roots.to_vec(), 0)
        };
        let inventory_started = Instant::now();
        let inventory = volumes::list_volumes(true).unwrap_or_default();
        let inventory_ms = inventory_started.elapsed().as_millis();
        let (engine, usb3_ms, open_ms) = open_with_roots_timed(
            &pool, &resolved_roots, config, &inventory,
        ).map_err(|error| {
            // The resolver and the creation wizard supply roots in member ID order.
            let roots = usbpool_core::inspect_meta_dir(&pool.meta_dir)
                .ok()
                .filter(|meta| meta.pool_id == pool.pool_id && meta.expected_member_ids.len() == resolved_roots.len())
                .map(|meta| meta.expected_member_ids.into_iter().zip(resolved_roots.iter().cloned()).collect::<Vec<_>>())
                .unwrap_or_default();
            labels = Arc::new(pool_member_labels(&pool, config, &inventory, &roots));
            let error_path = error.trim_start_matches(r"\\?\").to_lowercase();
            let member = roots.iter().find_map(|(id, root)| {
                let key = normalize_protection_key(root);
                error_path.strip_prefix(&key)
                    .filter(|rest| rest.starts_with(['\\', '/', ':']))
                    .and_then(|_| labels.get(id))
            });
            match member {
                Some(label) => format!("{label} · {error}"),
                None => error,
            }
        })?;
        labels = Arc::new(pool_member_labels(&pool, config, &inventory, &engine.member_roots_with_ids()));
        engine.set_io_flight_member_labels((*labels).clone());
        let engine = Arc::new(engine);
        pending_engine = Some(Arc::clone(&engine));
        let previous = engine.stats();
        let winfsp_started = Instant::now();
        let host = mount(
            Arc::clone(&engine),
            MountOptions {
                mount_point: pool.mount_point.clone(),
                volume_label: Some(pool.name),
                debug: false,
                network_mode: pool.mount_mode == MountMode::Network,
            },
        )?;
        let winfsp_ms = winfsp_started.elapsed().as_millis();
        Ok((
            ActiveMount {
                host,
                previous,
                engine,
                mount_point: pool.mount_point,
                member_labels: Arc::clone(&labels),
                sampled_at: Instant::now(),
                fault_reported: false,
                core_fault_dumped: false,
            },
            MountTimings {
                resolve_ms,
                usb3_ms: inventory_ms + usb3_ms,
                open_ms,
                winfsp_ms,
            },
        ))
    }))
    .unwrap_or_else(|payload| {
        let message = diagnostics::panic_message(&*payload);
        Err(if is_ko() {
            format!("마운트 작업이 예기치 않게 중단됐어요. {message}")
        } else {
            format!("Mount stopped unexpectedly. {message}")
        })
    });
    let result = match (result, pending_engine) {
        // A failed mount can leave recovered writes on the SSD. Close without draining to USB.
        (Err(error), Some(engine)) => {
            let error = match engine.shutdown_with_mode(false) {
                Ok(()) => error,
                Err(cleanup) => {
                    let message = t("풀 엔진 종료 실패", "Pool engine shutdown failed");
                    format!("{error} / {message}: {cleanup}")
                }
            };
            return Err(describe_engine_error(error, &engine, &labels));
        }
        (result, _) => result,
    };
    result.map_err(|error| enrich_pool_error(error, &labels))
}

fn describe_engine_error(
    error: String,
    engine: &PoolEngine,
    members: &BTreeMap<u32, String>,
) -> String {
    let ids = error_member_ids(&error);
    let fault = engine.last_fault().filter(|fault| {
        fault.reason != "pool faulted"
            && (!error.contains(&fault.reason) || fault.member_id.is_some_and(|id| !ids.contains(&id)))
    });
    if fault.as_ref().is_some_and(|fault| fault.reason == error) {
        return pool_fault_message(fault, error, members);
    }
    let error = enrich_pool_error(error, members);
    if let Some(fault) = fault {
        let cause = pool_fault_message(Some(fault), String::new(), members);
        format!("{error} / {cause}")
    } else {
        error
    }
}

fn mount_host(engine: Arc<PoolEngine>, options: MountOptions) -> Result<MountedPool> {
    mount_stderr::ensure().map_err(|error| {
        if is_ko() {
            format!("WinFsp 표준 오류 핸들을 준비할 수 없어요. {error}")
        } else {
            format!("Unable to prepare the WinFsp standard error handle. {error}")
        }
    })?;
    MountedPool::mount(engine, options).map_err(|error| format!("WinFsp: {error:?}"))
}

fn mount_locked(state: &AppState, id: &str, member_roots: &[PathBuf]) -> Result<()> {
    mount_locked_with_notify(state, id, member_roots, || {})
}

fn mount_locked_with_notify(
    state: &AppState,
    id: &str,
    member_roots: &[PathBuf],
    notify: impl Fn(),
) -> Result<()> {
    if state.mounts.lock_recover().contains_key(id) {
        return Ok(());
    }
    let started = Instant::now();
    let pool = match offline(state, id) {
        Ok(pool) => pool,
        Err(error) => {
            diagnostics::log("mount", format_args!("pool={id} failed: {error}"));
            return Err(error);
        }
    };
    let mounting_guard = state.begin_mounting(id);
    notify();
    let config = state.config();
    let name = pool.name.clone();
    let result = start_mount_timed(pool, member_roots, &config, mount_host);
    match result {
        Ok((active, timings)) => {
            let point = active.mount_point.clone();
            state.mounts.lock_recover().insert(id.into(), active);
            drop(mounting_guard);
            notify();
            diagnostics::log(
                "mount",
                format_args!(
                    "pool={id} point={point} success (resolve={}ms usb3={}ms open={}ms winfsp={}ms total={}ms)",
                    timings.resolve_ms,
                    timings.usb3_ms,
                    timings.open_ms,
                    timings.winfsp_ms,
                    started.elapsed().as_millis(),
                ),
            );
            Ok(())
        }
        Err(error) => {
            drop(mounting_guard);
            notify();
            let error = format!("{name} · {error}");
            diagnostics::log(
                "mount",
                format_args!(
                    "pool={id} failed (total={}ms): {error}",
                    started.elapsed().as_millis()
                ),
            );
            Err(error)
        }
    }
}

pub fn mount_registered(app: &AppHandle, id: &str) -> Result<()> {
    mount_with_log(app, || {
        let state = app.state::<AppState>();
        let op_name = pool_op_name(&state, id, "마운트", "Mounting pool");
        let _guard = state.begin_operation_named(op_name).inspect_err(|error| {
            diagnostics::log("mount", format_args!("pool={id} failed: {error}"));
        })?;
        mount_locked_with_notify(&state, id, &[], || changed(app))?;
        Ok(())
    })
}

pub fn try_auto_mount_registered(app: &AppHandle) {
    if is_usage_expired() {
        return;
    }
    let state = app.state::<AppState>();
    let mounted = auto_mount_ready(&state, roots, |id, member_roots| {
        mount_locked_with_notify(&state, id, member_roots, || changed(app))
            .inspect_err(|error| log(app, Level::Error, error))
    });
    if mounted.is_empty() || state.exiting.load(Ordering::Acquire) {
        return;
    }
    for pool in mounted {
        let message = if is_ko() {
            format!("{} 풀을 자동으로 마운트했어요.", pool.name)
        } else {
            format!("Automatically mounted pool {}.", pool.name)
        };
        log(app, Level::Info, message);
        let _ = app.emit("pool://auto-mounted", &pool.pool_id);
    }
    // The existing UI listens for this event to refresh its pool list.
    let _ = app.emit("pool://changed", ());
    if let Err(error) = tray::refresh_tray_menu(app) {
        log(app, Level::Warn, error.to_string());
    }
}

fn auto_mount_ready(
    state: &AppState,
    resolve: impl Fn(&RegisteredPool) -> Result<Vec<PathBuf>>,
    mut mount: impl FnMut(&str, &[PathBuf]) -> Result<()>,
) -> Vec<RegisteredPool> {
    if state.exiting.load(Ordering::Acquire) {
        return Vec::new();
    }
    if state.is_operation_busy() {
        diagnostics::log(
            "auto_mount",
            format_args!("skipped: another operation is busy"),
        );
        return Vec::new();
    }
    let mut mounted = Vec::new();
    for pool in state.config().pools {
        if state.exiting.load(Ordering::Acquire) {
            break;
        }
        if !pool.auto_mount
            || state.mounts.lock_recover().contains_key(&pool.pool_id)
            || state.mounting.lock_recover().contains(&pool.pool_id)
            || state.draining.lock_recover().contains(&pool.pool_id)
        {
            continue;
        }
        let resolve_started = Instant::now();
        let member_roots = match resolve(&pool) {
            Ok(roots) => roots,
            Err(error) => {
                let labels = pool_member_labels(&pool, &state.config(), &[], &[]);
                let error = enrich_pool_error(error, &labels);
                diagnostics::log(
                    "auto_mount",
                    format_args!(
                        "pool={} resolve skipped ({}ms): {error}",
                        pool.pool_id,
                        resolve_started.elapsed().as_millis()
                    ),
                );
                continue;
            }
        };
        let resolve_ms = resolve_started.elapsed().as_millis();
        if state.exiting.load(Ordering::Acquire) || member_roots.is_empty() {
            continue;
        }
        let op_name = if is_ko() {
            format!("{} 자동 마운트", pool.name)
        } else {
            format!("Auto-mounting {}", pool.name)
        };
        let _guard = match state.begin_operation_named(op_name) {
            Ok(guard) => guard,
            Err(error) => {
                diagnostics::log(
                    "auto_mount",
                    format_args!("pool={} skipped: {error}", pool.pool_id),
                );
                break;
            }
        };
        if state.mounts.lock_recover().contains_key(&pool.pool_id)
            || state.mounting.lock_recover().contains(&pool.pool_id)
            || state.draining.lock_recover().contains(&pool.pool_id)
        {
            continue;
        }
        diagnostics::log(
            "auto_mount",
            format_args!(
                "pool={} resolved {} members in {}ms",
                pool.pool_id,
                member_roots.len(),
                resolve_ms
            ),
        );
        if mount(&pool.pool_id, &member_roots).is_ok() {
            mounted.push(pool);
        }
    }
    mounted
}

fn mount_with_log(app: &AppHandle, mount: impl FnOnce() -> Result<()>) -> Result<()> {
    log(
        app,
        Level::Info,
        t("풀 마운트를 시작했어요.", "Mounting pool."),
    );
    let result = mount();
    log_result(
        app,
        &result,
        t("풀을 마운트했어요.", "Pool mounted."),
        t("풀 마운트 실패", "Unable to mount pool"),
    );
    result
}

#[tauri::command]
pub async fn mount_pool(app: AppHandle, pool_id: String) -> Result<()> {
    require_unexpired()?;
    background("mount_pool", move || mount_registered(&app, &pool_id)).await
}

pub fn unmount_registered(app: &AppHandle, id: &str, fast: bool) -> Result<()> {
    let state = app.state::<AppState>();
    unmount_with_log(app, &state, id, || {
        let op_name = pool_op_name(&state, id, "안전 언마운트", "Safely unmounting pool");
        let _guard = state.begin_operation_named(op_name)?;
        drain_mount(app, &state, id, fast)
    })
}

pub fn unmount_locked(app: &AppHandle, state: &AppState, id: &str, drain: bool) -> Result<()> {
    if drain {
        return unmount_with_log(app, state, id, || drain_mount(app, state, id, false));
    }
    let mount = take_mount(state, id)?;
    fallible(mount.host.unmount_with_mode(false))
        .map_err(|error| describe_engine_error(error, &mount.engine, &mount.member_labels))
}

fn take_mount(state: &AppState, id: &str) -> Result<ActiveMount> {
    state
        .mounts
        .lock_recover()
        .remove(id)
        .ok_or_else(|| t("마운트된 풀을 찾을 수 없어요.", "Mounted pool not found.").into_owned())
}

fn unmount_with_log(
    app: &AppHandle,
    state: &AppState,
    id: &str,
    unmount: impl FnOnce() -> Result<()>,
) -> Result<()> {
    log(
        app,
        Level::Info,
        t("풀 언마운트를 시작했어요.", "Unmounting pool."),
    );
    let result = unmount();
    log_result(
        app,
        &result,
        t("풀을 언마운트했어요.", "Pool unmounted."),
        Cow::Owned(pool_op_name(state, id, "언마운트 실패", "Unable to unmount pool")),
    );
    result
}

fn drain_mount(app: &AppHandle, state: &AppState, id: &str, fast: bool) -> Result<()> {
    let faulted = state
        .mounts
        .lock_recover()
        .get(id)
        .is_some_and(|mount| mount.engine.is_faulted());
    let effective_fast = fast || faulted;
    let job = if effective_fast || state.exiting.load(Ordering::Acquire) {
        None
    } else {
        Some(state.job(format!("drain:{id}"))?)
    };
    let mount = take_mount(state, id)?;
    if faulted {
        log(
            app,
            Level::Warn,
            t(
                "장애가 발생한 풀이라 USB 기록을 건너뛰고 로컬에 저장한 뒤 언마운트해요.",
                "Pool is faulted; skipping USB drain and saving locally before unmount.",
            ),
        );
    }
    state.draining.lock_recover().insert(id.to_owned());
    changed(app);
    let engine = mount.host.detach_host();
    let mut total = engine.stats().pending_drain_bytes;
    let mut last_phase = String::new();
    let mut emit = |remaining, done, phase: &str, cancellable| {
        total = total.max(remaining);
        if last_phase != phase {
            phase.clone_into(&mut last_phase);
            log(app, Level::Info, phase);
        }
        let _ = app.emit("pool://drain-progress", json!({
            "pool_id": id, "total_bytes": total, "remaining_bytes": remaining, "done": done, "phase": phase,
            "job_id": job.as_ref().map(|job| &job.id), "cancellable": cancellable,
        }));
    };
    let interactive = job.is_some();
    let saving_locally = t("로컬에 비상 저장 중", "Saving locally for recovery");
    let draining_to_usb = t("캐시에서 USB로 쓰는 중", "Writing cached data to USB");
    let close_engine = |drain| {
        let report = engine.shutdown_with_options(usbpool_core::ShutdownOptions {
            drain,
            require_usb_backup: false,
        })?;
        if let Some(pending) = report.v5_pending_stripes.filter(|&n| n > 0) {
            let message = if is_ko() {
                format!("v5 조각 {pending}개가 로컬 저장소에 남아 있어요.")
            } else {
                format!("{pending} v5 stripes remain in local WriteBack storage.")
            };
            log(app, Level::Info, &message);
        }
        Ok(())
    };
    let result = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            if interactive {
                engine.drain_cache()
            } else {
                close_engine(!effective_fast)
            }
        });
        while !worker.is_finished() {
            if job
                .as_ref()
                .is_some_and(|job| job.cancel.load(Ordering::Acquire))
            {
                emit(
                    engine.stats().pending_drain_bytes,
                    false,
                    &saving_locally,
                    false,
                );
                // Fast shutdown wakes drain_cache before acquiring the mutation lock.
                let close = fallible(close_engine(false));
                let drained = worker.join().map_err(|_| {
                    t("드레인 작업이 중단됐어요.", "Drain interrupted.").into_owned()
                })?;
                if !matches!(&drained, Err(usbpool_core::PoolError::InvalidPoolState(message))
                    if message == "pool has been shut down")
                {
                    fallible(drained)?;
                }
                return close;
            }
            emit(
                engine.stats().pending_drain_bytes,
                false,
                if effective_fast {
                    &saving_locally
                } else {
                    &draining_to_usb
                },
                interactive,
            );
            thread::sleep(Duration::from_millis(500));
        }
        let drained = worker
            .join()
            .map_err(|_| t("종료 작업이 중단됐어요.", "Shutdown interrupted.").into_owned())
            .and_then(fallible);
        if interactive {
            emit(
                engine.stats().pending_drain_bytes,
                false,
                &t("마무리 중", "Finishing up"),
                false,
            );
            let close = fallible(close_engine(drained.is_ok()));
            drained.and(close)
        } else {
            drained
        }
    });
    state.draining.lock_recover().remove(id);
    emit(
        engine.stats().pending_drain_bytes,
        true,
        &t("종료", "Finished"),
        false,
    );
    changed(app);
    result.map_err(|error| describe_engine_error(error, &engine, &mount.member_labels))
}

#[tauri::command]
pub async fn unmount_pool(app: AppHandle, pool_id: String, fast_mode: bool) -> Result<()> {
    require_unexpired()?;
    background("unmount_pool", move || {
        unmount_registered(&app, &pool_id, fast_mode)
    })
    .await
}

pub fn unmount_all_locked(
    state: &AppState,
    mut unmount: impl FnMut(&str) -> Result<()>,
) -> Vec<String> {
    let ids: Vec<_> = state.mounts.lock_recover().keys().cloned().collect();
    ids.into_iter()
        .filter_map(|id| {
            unmount(&id).err().map(|error| {
                let name = state.pool(&id).map_or(id, |pool| pool.name);
                format!("{name} · {error}")
            })
        })
        .collect()
}

pub fn unmount_all_registered(app: &AppHandle, fast: bool) -> Result<()> {
    log(
        app,
        Level::Info,
        t("모든 풀의 언마운트를 시작했어요.", "Unmounting all pools."),
    );
    let state = app.state::<AppState>();
    let result = state
        .begin_operation_named(t("전체 풀 안전 언마운트", "Safely unmounting all pools"))
        .and_then(|guard| {
        let errors = unmount_all_locked(&state, |id| drain_mount(app, &state, id, fast));
        drop(guard);
        changed(app);
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join(" / "))
        }
    });
    log_result(
        app,
        &result,
        t("모든 풀을 언마운트했어요.", "All pools unmounted."),
        t("일괄 언마운트 실패", "Unable to unmount all pools"),
    );
    result
}

#[tauri::command]
pub async fn unmount_all_pools(app: AppHandle, fast_mode: bool) -> Result<()> {
    require_unexpired()?;
    background("unmount_all_pools", move || {
        unmount_all_registered(&app, fast_mode)
    })
    .await
}

#[tauri::command]
pub async fn get_pool_detail(app: AppHandle, pool_id: String) -> Result<Value> {
    background("get_pool_detail", move || {
        let state = app.state::<AppState>();
        pool_detail_for_state(&state, &pool_id)
    })
    .await
}

fn pool_detail_for_state(state: &AppState, pool_id: &str) -> Result<Value> {
    let pool = state.pool(pool_id)?;
    let active = state
        .mounts
        .lock_recover()
        .get(pool_id)
        .map(|m| (Arc::clone(&m.engine), Arc::clone(&m.member_labels)));
    let draining = state.draining.lock_recover().contains(pool_id);
    let mounting = state.mounting.lock_recover().contains(pool_id);
    let status = if draining {
        "draining"
    } else if mounting {
        "mounting"
    } else if active.is_some() {
        "mounted"
    } else {
        "offline"
    };
    let mut detail = json!({ "pool": pool, "status": status, "space": null, "masking": null });
    let raid_mode = active.as_ref().map(|(engine, _)| engine.manifest().raid_mode)
        .or(pool.raid_mode)
        .or_else(|| {
            let metadata = usbpool_core::inspect_meta_dir(&pool.meta_dir).ok()?;
            if metadata.pool_id == pool.pool_id {
                metadata.raid_mode
            } else {
                None
            }
        });
    if let Some(mode) = raid_mode {
        detail["raid_mode"] = json!(mode);
    }
    if let Some((engine, labels)) = active {
        detail["format_version"] = json!(engine.manifest().format_version);
        detail["member_ids"] = json!(engine.manifest().member_ids);
        detail["reserve_percent"] = json!(engine.manifest().reserve_percent);
        detail["masking"] = json!(engine.manifest().payload_mask_key.is_some());
        let mut fallback = None;
        if !engine.is_faulted() {
            match engine.volume_space() {
                Ok(space) => detail["space"] = json!(SpaceSnapshot::from(space)),
                Err(error) => fallback = Some(error.to_string()),
            }
        }
        let faulted = engine.is_faulted();
        detail["faulted"] = json!(faulted);
        if faulted {
            detail["error"] = json!(pool_fault_message(
                engine.last_fault(),
                fallback.unwrap_or_else(generic_pool_fault),
                &labels,
            ));
        } else if let Some(error) = fallback {
            detail["error"] = json!(enrich_pool_error(error, &labels));
        }
    } else if !draining && !mounting {
        if pool.meta_dir.join(usbpool_core::commit_v5::MAINTENANCE_JOURNAL).is_file() {
            detail["format_version"] = json!(5);
            detail["maintenance_pending"] = json!(true);
            return Ok(detail);
        }
        let v5_index = pool.meta_dir.join("commit-v5.db");
        let db = if v5_index.is_file() {
            detail["format_version"] = json!(5);
            v5_index
        } else if pool.meta_dir.join("meta.db").is_file() {
            detail["format_version"] = json!(4);
            return Ok(detail);
        } else {
            v5_index
        };
        let metadata_missing = matches!(
            fs::symlink_metadata(&db),
            Err(ref error) if error.kind() == io::ErrorKind::NotFound
        );
        detail["metadata_missing"] = json!(metadata_missing);
        if state.is_operation_busy() {
            return Ok(detail);
        }
        if metadata_missing {
            detail["error"] = json!(format!(
                "{} {}",
                t(
                    "로컬 풀 메타데이터 파일이 없어요.",
                    "The local pool metadata file is missing.",
                ),
                db.display()
            ));
            return Ok(detail);
        }
        let inspection = roots(&pool)
            .and_then(|r| fallible(PoolEngine::inspect_with_meta(&r, Some(&pool.meta_dir))));
        match inspection {
            Ok(info) => {
                detail["format_version"] = json!(info.manifest.format_version);
                detail["member_ids"] = json!(info.manifest.member_ids);
                detail["raid_mode"] = json!(info.manifest.raid_mode);
                detail["reserve_percent"] = json!(info.manifest.reserve_percent);
                detail["masking"] = json!(info.manifest.payload_mask_key.is_some());
                detail["space"] = json!(SpaceSnapshot::from(usbpool_core::VolumeSpace {
                    effective_total_bytes: info.effective_total_bytes,
                    effective_free_bytes: info.effective_free_bytes,
                    theoretical_free_bytes: info.effective_free_bytes,
                    reserved_write_bytes: 0,
                    conservative_writable_bytes: info.effective_free_bytes,
                    physical_usable_total_bytes: info.physical_usable_total_bytes,
                    physical_usable_free_bytes: info.physical_usable_free_bytes,
                    reserved_total_bytes: info.reserved_usb_bytes,
                    members: info.members,
                }));
            }
            Err(error) => {
                if !state.is_operation_busy()
                    && !state.mounts.lock_recover().contains_key(pool_id)
                    && !state.mounting.lock_recover().contains(pool_id)
                {
                    let labels = pool_member_labels(&pool, &state.config(), &[], &[]);
                    detail["error"] = json!(enrich_pool_error(error, &labels));
                }
            }
        }
    }
    Ok(detail)
}

#[derive(Deserialize)]
pub struct AddMember {
    #[serde(default)]
    replace_id: Option<u32>,
    job_id: String,
    pool_id: String,
    member: MemberInput,
}

#[tauri::command]
pub async fn add_pool_member(app: AppHandle, req: AddMember) -> Result<Value> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "add_pool_member",
        [
            t("멤버 구성 변경을 시작했어요.", "Updating pool members."),
            t("멤버 구성을 변경했어요.", "Pool members updated."),
            t("멤버 구성 변경 실패", "Unable to update pool members"),
        ],
        move || {
            let state = app.state::<AppState>();
            let job = state.job(req.job_id)?;
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &req.pool_id)?;
            let roots = roots(&pool)?;
            let info = fallible(PoolEngine::inspect_with_meta(&roots, Some(&pool.meta_dir)))?;
            if info.manifest.pool_id != pool.pool_id {
                return Err(t("대상 풀 또는 저장 형식이 바뀌었습니다.", "The selected pool or format changed.").into_owned());
            }
            let cfg = state.config();
            let root = mount_root(&cfg.mount_root)?;
            let v = volume(&req.member.volume_guid)?;
            ensure_unassigned_members(std::slice::from_ref(&v))?;
            // Check capacity and physical device identity before formatting.
            let candidate = PathBuf::from(&v.volume_guid).join(".usbpool");
            let report = match req.replace_id {
                Some(id) => fallible(PoolEngine::preflight_replace_member(
                    &pool.meta_dir, &roots, usbpool_core::MemberTarget::Id(id), &candidate,
                ))?,
                None => fallible(PoolEngine::preflight_v5_add(&pool.meta_dir, &roots, &candidate))?,
            };
            if !report.movable {
                return Err(report.reasons.join(" / "));
            }
            job.check()?;
            let paths = storage_paths(&cfg);
            fallible(volumes::ensure_storage_paths_outside(
                std::slice::from_ref(&v),
                &paths,
            ))?;
            let suffix = Uuid::new_v4().simple().to_string();
            let prefix = folder_name(&pool.name)
                .ok()
                .filter(|s| s.encode_utf16().count() < 65)
                .unwrap_or("pool");
            let folder = folder_target(&cfg, &root, &format!("{prefix}_m{}", &suffix[..8]), &v)?;
            let fingerprint = prepare_format(&app, &job, &v, &cfg.backup_root, &req.member)?;
            let target = reviewed_volume(&v, fingerprint, &paths);
            let m = NewMember {
                member_id: None,
                volume: v,
                folder,
                label: "WUPMEMBER".into(),
                target,
            };
            let warning = execute_members(
                &app,
                &state,
                &job,
                std::slice::from_ref(&m),
                vec![root, dos_path(&pool.meta_dir)],
            )?;
            let new_root = m.folder.join(".usbpool");
            let progress = |p| transfer(&app, &job, &t("새 멤버 구성으로 다시 쓰는 중", "Rewriting the pool for the new members"), p);
            let id = if let Some(id) = req.replace_id {
                fallible(PoolEngine::replace_member_cancellable(
                    &pool.meta_dir, &roots, usbpool_core::MemberTarget::Id(id),
                    &new_root, false, &job.cancel, progress,
                ))?;
                id
            } else {
                fallible(PoolEngine::add_v5_member_cancellable(
                    &pool.meta_dir, &roots, &new_root, false, &job.cancel, progress,
                ))?
            };
            state.update_config(|cfg| {
                if req.replace_id.is_some() {
                    for prior in cfg.volume_registry.values_mut() {
                        if prior.last_pool_id.as_ref() == Some(&req.pool_id) && prior.last_member_id == Some(id) {
                            prior.last_pool_id = None;
                            prior.last_member_id = None;
                        }
                    }
                }
                let r = cfg.record(&m.volume.volume_guid, m.volume.drive_letter, &m.label);
                r.last_pool_id = Some(req.pool_id);
                r.last_member_id = Some(id);
            })?;
            changed(&app);
            Ok(json!({ "member_id": id, "warning": warning }))
        },
    )
    .await
}

#[derive(Deserialize)]
pub struct RemoveMember {
    job_id: String,
    pool_id: String,
    member_id: u32,
    restore_letter: bool,
    expected_volume_guid: Option<String>,
}

fn transfer(app: &AppHandle, job: &Job<'_>, phase: &str, progress: TransferProgress) {
    job.progress(app, phase, progress.moved_bytes, progress.total_bytes, true);
}

#[tauri::command]
pub async fn remove_pool_member(app: AppHandle, req: RemoveMember) -> Result<Value> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "remove_pool_member",
        [
            t("멤버 제거를 시작했어요.", "Removing pool member."),
            t("멤버를 제거했어요.", "Pool member removed."),
            t("멤버 제거 실패", "Unable to remove pool member"),
        ],
        move || {
            let state = app.state::<AppState>();
            let job = state.job(req.job_id)?;
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &req.pool_id)?;
            let roots = roots(&pool)?;
            require_v5_members(&roots)?;
            let info = fallible(PoolEngine::inspect_with_meta(&roots, Some(&pool.meta_dir)))?;
            let m = info
                .members
                .iter()
                .find(|m| m.member_id == req.member_id)
                .ok_or_else(|| t("멤버를 찾을 수 없어요.", "Member not found.").into_owned())?;
            let container = m
                .root
                .file_name()
                .is_some_and(|name| name.eq_ignore_ascii_case(".usbpool"));
            let path = if container {
                m.root.parent().unwrap_or(&m.root)
            } else {
                &m.root
            };
            let guid = volumes::mount_point_volume_guid(path)
                .ok()
                .or_else(|| volumes::mount_point_volume_guid(&dos_path(path)).ok());
            if let Some(expected) = &req.expected_volume_guid {
                if !guid
                    .as_ref()
                    .is_some_and(|guid| guid.eq_ignore_ascii_case(expected))
                {
                    return Err(volume_assignment_changed());
                }
                fallible(volume(expected)?.ensure_mutable())?;
            }
            if req.restore_letter && guid.is_none() {
                let message = t(
                    "이 멤버의 Windows 볼륨을 확인할 수 없어요. 문자 복원을 끄고 다시 실행해 주세요.",
                    "Windows volume unknown. Turn off letter restoration and try again.",
                );
                return Err(message.into_owned());
            }
            let report = fallible(usbpool_core::remove_member_cancellable(
                &pool.meta_dir,
                &roots,
                usbpool_core::MemberTarget::Id(req.member_id),
                &job.cancel,
                |p| {
                    transfer(
                        &app,
                        &job,
                        &t("멤버 데이터 대피", "Moving data off the member"),
                        p,
                    )
                },
            ))?;
            // v5 re-indexes surviving members above req.member_id down by 1.
            let _ = state.update_config(|cfg| {
                for rec in cfg.volume_registry.values_mut() {
                    if rec.last_pool_id.as_deref() == Some(req.pool_id.as_str()) {
                        if let Some(id) = rec.last_member_id {
                            if id > req.member_id {
                                rec.last_member_id = Some(id - 1);
                            }
                        }
                    }
                }
            });
            let finish = || -> Result<Option<char>> {
                let Some(guid) = guid else {
                    return Ok(None);
                };
                let v = volume(&guid)?;
                if v.pool_membership.is_some() {
                    return Err(t(
                        "볼륨에 풀 멤버십이 남아 있어요.",
                        "The volume is still a pool member.",
                    )
                    .into_owned());
                }
                if container {
                    match fs::remove_dir(Path::new(&guid).join(".usbpool")) {
                        Ok(()) => {}
                        Err(err)
                            if matches!(
                                err.kind(),
                                std::io::ErrorKind::NotFound
                                    | std::io::ErrorKind::DirectoryNotEmpty
                            ) => {}
                        Err(err) => return Err(err.to_string()),
                    }
                }
                state.update_config(|cfg| {
                    let r = cfg.record(&guid, v.drive_letter, &v.label);
                    r.last_pool_id = None;
                    r.last_member_id = None;
                })?;
                if req.restore_letter {
                    job.progress(
                        &app,
                        &t("드라이브 문자 복원", "Restoring drive letter"),
                        0,
                        0,
                        false,
                    );
                    return restore(&state, &v, None).map(Some);
                }
                Ok(None)
            };
            let (letter, warning) = match finish() {
                Ok(letter) => (letter, None),
                Err(err) => {
                    let warning = if is_ko() {
                        format!("멤버 대피는 완료했어요. 볼륨 정리 오류: {err}")
                    } else {
                        format!("Member data moved. Volume cleanup failed: {err}")
                    };
                    log(&app, Level::Warn, warning.clone());
                    (None, Some(warning))
                }
            };
            changed(&app);
            Ok(json!({ "moved_bytes": report.moved_bytes, "letter": letter, "warning": warning }))
        },
    )
    .await
}

#[tauri::command]
pub async fn rebalance_pool(app: AppHandle, pool_id: String, job_id: String) -> Result<Value> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "rebalance_pool",
        [
            t("리밸런스를 시작했어요.", "Rebalancing pool."),
            t("리밸런스를 완료했어요.", "Pool rebalanced."),
            t("리밸런스 실패", "Pool rebalance failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let job = state.job(job_id)?;
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &pool_id)?;
            let r = fallible(usbpool_core::rebalance_cancellable(
                &pool.meta_dir,
                &roots(&pool)?,
                &job.cancel,
                |p| {
                    transfer(
                        &app,
                        &job,
                        &t("멤버 간 데이터 재배치", "Rebalancing data across members"),
                        p,
                    )
                },
            ))?;
            Ok(json!({ "moved_bytes": r.moved_bytes, "compacted_shards": r.compacted_shards }))
        },
    )
    .await
}

#[tauri::command]
pub async fn v5_maintenance_participants(app: AppHandle, pool_id: String) -> Result<Vec<PathBuf>> {
    background("v5_maintenance_participants", move || {
        let pool = offline(&app.state::<AppState>(), &pool_id)?;
        fallible(PoolEngine::v5_maintenance_participants(&pool.meta_dir, &pool_id))
    }).await
}

#[tauri::command]
pub async fn resume_pool_maintenance(app: AppHandle, pool_id: String, roots: Vec<PathBuf>) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "resume_pool_maintenance",
        [
            t("유지보수를 재개했어요.", "Resuming maintenance."),
            t("유지보수를 완료했어요.", "Maintenance completed."),
            t("유지보수 재개 실패", "Unable to resume maintenance"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &pool_id)?;
            let current = fallible(PoolEngine::v5_maintenance_participants(&pool.meta_dir, &pool_id))?;
            if roots != current {
                return Err(t("유지보수 대상이 변경됐어요. 목록을 다시 확인해 주세요.",
                    "The maintenance participants changed. Review the list again.").into_owned());
            }
            fallible(PoolEngine::resume_v5_maintenance(&pool.meta_dir, &roots))?;
            changed(&app);
            Ok(())
        },
    ).await
}

#[derive(Debug, Serialize)]
struct PoolVerificationReport {
    files: u64,
    bytes: u64,
    read_ok: bool,
    read_error: Option<String>,
    stripes_checked: u64,
    stripes_corrupt: u64,
    stripes_repaired: u64,
    parity_checked: u64,
    parity_corrupt: u64,
    parity_repaired: u64,
    packs_checked: u64,
    packs_corrupt: u64,
    packs_repaired: u64,
    errors: Vec<String>,
    repair_requested: bool,
    unrepaired_errors: u64,
}

#[cfg(test)]
fn run_pool_verification(
    engine: &PoolEngine,
    repair: bool,
    mut on_progress: impl FnMut(&str, u64),
) -> std::result::Result<PoolVerificationReport, String> {
    run_pool_verification_with_job(
        engine,
        repair,
        |phase, bytes, _| on_progress(phase, bytes),
        || Ok(()),
    )
}

fn run_pool_verification_with_job(
    engine: &PoolEngine,
    repair: bool,
    mut on_progress: impl FnMut(&str, u64, bool),
    check_cancelled: impl Fn() -> Result<()>,
) -> Result<PoolVerificationReport> {
    let read_phase = t("파일 읽기 검사", "Checking file readability");
    on_progress(&read_phase, 0, true);
    let mut dirs = VecDeque::new();
    let mut read_errors = Vec::new();
    match engine.stat_path("/") {
        Ok(root) => dirs.push_back(root.id),
        Err(error) => read_errors.push(error.to_string()),
    }
    let mut buffer = vec![0; 1024 * 1024];
    let (mut files, mut bytes) = (0_u64, 0_u64);
    let mut last = Instant::now();
    while let Some(id) = dirs.pop_front() {
        check_cancelled()?;
        let entries = match engine.list_dir_by_id(id) {
            Ok(entries) => entries,
            Err(error) => {
                read_errors.push(format!("ID {id} · {error}"));
                continue;
            }
        };
        for entry in entries {
            check_cancelled()?;
            if entry.kind == NodeKind::Directory {
                dirs.push_back(entry.id);
                continue;
            }
            let mut offset = 0;
            while offset < entry.size {
                check_cancelled()?;
                let error = match engine.read_at(entry.id, offset, &mut buffer) {
                    Ok(0) => t("파일을 끝까지 읽을 수 없어요.", "Unexpected end of file."),
                    Ok(read) => {
                        offset += read as u64;
                        bytes += read as u64;
                        if last.elapsed() >= Duration::from_millis(200) {
                            on_progress(&read_phase, bytes, true);
                            last = Instant::now();
                        }
                        continue;
                    }
                    Err(error) => Cow::Owned(error.to_string()),
                };
                read_errors.push(format!("{} (ID {}) · {error}", entry.name, entry.id));
                break;
            }
            files += u64::from(offset == entry.size);
        }
    }
    let read_ok = read_errors.is_empty();
    let read_error = (!read_ok).then(|| read_errors.join(" / "));
    let readability_summary = || {
        let status = if read_ok {
            t("읽기 정상", "Read OK")
        } else {
            t("읽기 실패", "Read failed")
        };
        let mut summary = if is_ko() {
            format!("{status} · {files}개 · {bytes}바이트")
        } else {
            format!("{status} · {files} files · {bytes} bytes")
        };
        if let Some(error) = &read_error {
            summary.push_str(&format!(" · {error}"));
        }
        summary
    };

    check_cancelled()?;
    on_progress(
        &t(
            "프레임·패리티·팩 체크섬 검사",
            "Checking frame, parity, and pack checksums",
        ),
        0,
        false,
    );
    let scrub = engine.scrub_with_repair(repair).map_err(|error| {
        let status = t("체크섬 검사 실패", "Checksum check failed");
        format!("{}\n{status} · {error}", readability_summary())
    })?;
    let stripes_unrepaired = scrub.stripes_corrupt - scrub.stripes_repaired;
    let parity_unrepaired = scrub.parity_corrupt - scrub.parity_repaired;
    let packs_unrepaired = scrub.packs_corrupt - scrub.packs_repaired;
    let unrepaired_errors = (scrub.errors.len() as u64)
        .max(stripes_unrepaired + parity_unrepaired + packs_unrepaired)
        .max(scrub.v5.as_ref().map_or(0, |v5| u64::from(
            v5.status != usbpool_core::commit_v5::RecoveryStatus::Complete,
        )))
        + u64::from(!read_ok);
    if unrepaired_errors > 0 {
        let (stripes, parity, packs) = (
            (scrub.stripes_corrupt, scrub.stripes_repaired),
            (scrub.parity_corrupt, scrub.parity_repaired),
            (scrub.packs_corrupt, scrub.packs_repaired),
        );
        let checksum_summary = if is_ko() {
            format!(
                "체크섬 · 프레임 손상 {}건 (수리 {}건) · 패리티 손상 {}건 (수리 {}건) · 팩 손상 {}건 (수리 {}건)",
                stripes.0, stripes.1, parity.0, parity.1, packs.0, packs.1,
            )
        } else {
            format!(
                "Checksums · frames corrupt {} (repaired {}) · parity corrupt {} (repaired {}) · packs corrupt {} (repaired {})",
                stripes.0, stripes.1, parity.0, parity.1, packs.0, packs.1,
            )
        };
        let mut summary = format!("{}\n{checksum_summary}", readability_summary());
        if !scrub.errors.is_empty() {
            summary.push('\n');
            summary.push_str(&scrub.errors.join(" / "));
        }
        return Err(summary);
    }

    Ok(PoolVerificationReport {
        files,
        bytes,
        read_ok,
        read_error,
        stripes_checked: scrub.stripes_checked,
        stripes_corrupt: scrub.stripes_corrupt,
        stripes_repaired: scrub.stripes_repaired,
        parity_checked: scrub.parity_checked,
        parity_corrupt: scrub.parity_corrupt,
        parity_repaired: scrub.parity_repaired,
        packs_checked: scrub.packs_checked,
        packs_corrupt: scrub.packs_corrupt,
        packs_repaired: scrub.packs_repaired,
        errors: scrub.errors,
        repair_requested: repair,
        unrepaired_errors,
    })
}

#[tauri::command]
pub async fn verify_pool(
    app: AppHandle,
    pool_id: String,
    job_id: String,
    repair: Option<bool>,
) -> Result<Value> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "verify_pool",
        [
            t("풀 검사를 시작했어요.", "Checking pool."),
            t("풀 검사를 완료했어요.", "Pool check completed."),
            t("풀 검사 실패", "Pool check failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let job = state.job(job_id)?;
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &pool_id)?;
            job.progress(
                &app,
                &t("풀 구조 검사", "Checking pool structure"),
                0,
                0,
                true,
            );
            job.check()?;
            let member_roots = roots(&pool)?;
            let repair = repair.unwrap_or(false);
            let engine = if !repair {
                fallible(PoolEngine::open_with_options(&member_roots, PoolOpenOptions {
                    meta_dir_override: Some(pool.meta_dir.clone()), ..Default::default()
                }.with_read_only(true)))?
            } else {
                open_with_roots(&pool, &member_roots, &state.config())?
            };
            let result = run_pool_verification_with_job(
                &engine,
                repair,
                |phase, bytes, cancellable| job.progress(&app, phase, bytes, 0, cancellable),
                || job.check(),
            );
            let close = fallible(engine.shutdown_with_mode(false));
            result.and_then(|report| close.map(|()| json!(report)))
        },
    )
    .await
}

#[tauri::command]
pub fn cancel_job(app: AppHandle, state: State<'_, AppState>, job_id: String) -> Result<()> {
    diagnostics::command("cancel_job", state.cancel(&job_id))?;
    log(
        &app,
        Level::Info,
        t("작업 취소를 요청했어요.", "Job cancellation requested."),
    );
    Ok(())
}

#[tauri::command]
pub fn get_logs(state: State<'_, AppState>) -> Vec<LogEntry> {
    state.logs.lock_recover().iter().cloned().collect()
}

#[tauri::command]
pub fn clear_logs(state: State<'_, AppState>) -> Result<()> {
    require_unexpired()?;
    state.logs.lock_recover().clear();
    Ok(())
}

#[tauri::command]
pub fn close_choice(
    app: AppHandle,
    state: State<'_, AppState>,
    choice: String,
    remember: bool,
) -> Result<()> {
    if !matches!(choice.as_str(), "tray" | "exit") {
        return Err(t("잘못된 닫기 선택이에요.", "Invalid close choice.").into_owned());
    }
    if remember {
        state.update_config(|config| config.close_action.clone_from(&choice))?;
        log(
            &app,
            Level::Info,
            t("닫기 동작을 저장했어요.", "Close preference saved."),
        );
    }
    if choice == "tray" {
        tray::hide_window(&app)?;
    } else {
        tray::request_exit(&app);
    }
    Ok(())
}

#[tauri::command]
pub fn exit_app(app: AppHandle) {
    tray::request_exit(&app);
}

#[cfg(test)]
mod tests {
    use super::*;
    use usbpool_win::protection::BackendProtectionStatus;

    #[test]
    fn defender_verification_survives_unreadable_refresh_until_a_readable_result_revokes_it() {
        let temp = tempfile::tempdir().unwrap();
        let config_path = temp.path().join("gui-config.json");
        let state = AppState::new(GuiConfig::default(), config_path.clone());
        let status = |readable, excluded| ProtectionStatus {
            antivirus_products: Vec::new(),
            third_party_antivirus_active: None,
            antivirus_error: None,
            defender_enabled: Some(true),
            defender_realtime_enabled: Some(true),
            defender_mode: None,
            defender_exclusions_readable: readable,
            defender_error: None,
            backend_paths: vec![BackendProtectionStatus {
                path: PathBuf::from(r"\\?\C:\Storage\Pools\/"),
                not_content_indexed: Some(true),
                defender_excluded: excluded,
                search_excluded: Some(true),
                ntfs_compressed: Some(false),
            }],
            search_enabled: Some(true),
            search_error: None,
        };

        // A readable result for an untracked path leaves the config untouched.
        gui_protection_status(&state, status(true, Some(false))).unwrap();
        assert!(!config_path.exists());

        let key = r"c:\storage\pools";
        let verified = gui_protection_status(&state, status(true, Some(true))).unwrap();
        assert_eq!(verified.verified_defender_paths, [key]);
        let saved = GuiConfig::load(&config_path).unwrap();
        assert!(saved.verified_defender_paths.contains(key));

        // A non-elevated refresh after restarting can use the saved verification.
        let state = AppState::new(saved, config_path.clone());
        let hidden = gui_protection_status(&state, status(false, None)).unwrap();
        let json = serde_json::to_value(hidden).unwrap();
        assert_eq!(json["verified_defender_paths"], json!([key]));
        assert_eq!(json["defender_exclusions_readable"], false);
        assert!(json["backend_paths"][0]["defender_excluded"].is_null());

        let revoked = gui_protection_status(&state, status(true, Some(false))).unwrap();
        assert!(revoked.verified_defender_paths.is_empty());
        assert!(GuiConfig::load(&config_path)
            .unwrap()
            .verified_defender_paths
            .is_empty());
    }

    #[test]
    fn usage_expiry_includes_the_valid_until_date() {
        let valid_until = "2027-06-06";
        assert!(!is_expired_on("2027-06-05", valid_until));
        assert!(!is_expired_on("2027-06-06", valid_until));
        assert!(is_expired_on("2027-06-07", valid_until));
    }

    fn create_pool_request_json() -> Value {
        json!({
            "job_id": "test-job",
            "members": [{
                "volume_guid": "test-volume",
                "backup": false,
                "allow_data_loss": false,
                "fingerprint": "test-fingerprint"
            }],
            "name": "Test pool",
            "drive_letter": "M",
            "compression": "none",
            "cache_mode": "write-through",
            "reserve_percent": 0,
            "auto_tier_enabled": false,
            "auto_mount": false,
            "mount_now": false
        })
    }

    #[test]
    fn gui_creation_defaults_to_raid5_v5_and_rejects_v4() {
        let request = serde_json::from_value::<CreatePool>(create_pool_request_json()).unwrap();
        assert_eq!(request.raid_mode, RaidMode::Raid5);
        assert_eq!(request.format_version, None);
        assert_eq!(
            creation_format(request.format_version, request.raid_mode, 2, false).unwrap(),
            usbpool_core::PoolFormat::V5
        );
        assert!(creation_format(Some(4), RaidMode::Raid5, 2, false).is_err());
    }

    #[test]
    fn creation_format_allows_v5_for_supported_raid0_raid5_and_tiering() {
        for members in [2, 256] {
            for tier in [false, true] {
                assert_eq!(
                    creation_format(Some(5), RaidMode::Raid5, members, tier).unwrap(),
                    usbpool_core::PoolFormat::V5
                );
            }
        }
        for members in [1, 2, 256] {
            for tier in [false, true] {
                assert_eq!(
                    creation_format(Some(5), RaidMode::Raid0, members, tier).unwrap(),
                    usbpool_core::PoolFormat::V5
                );
            }
        }

        for members in [0, 1, 257] {
            assert!(creation_format(Some(5), RaidMode::Raid5, members, false).is_err());
        }
        for members in [0, 257] {
            assert!(creation_format(Some(5), RaidMode::Raid0, members, false).is_err());
        }
    }

    #[test]
    fn creation_format_rejects_unknown_versions() {
        for version in [3, 6] {
            assert!(creation_format(Some(version), RaidMode::Raid5, 2, false).is_err());
        }
    }

    #[test]
    fn create_pool_mount_mode_defaults_to_disk_and_accepts_network() {
        let mut request = create_pool_request_json();
        let defaulted: CreatePool = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(defaulted.mount_mode, MountMode::Disk);

        request["mount_mode"] = json!("network");
        let explicit: CreatePool = serde_json::from_value(request).unwrap();
        assert_eq!(explicit.mount_mode, MountMode::Network);
    }

    #[test]
    fn create_pool_validation_enforces_raid5_minimum_and_existing_limits() {
        // RAID 5 with fewer than two members must be rejected by request validation, before the
        // wizard reaches its pool initialization and formatting path.
        assert!(validate_create_pool_request(0, 10, RaidMode::Raid5).is_err());
        assert!(validate_create_pool_request(1, 10, RaidMode::Raid5).is_err());
        assert!(validate_create_pool_request(2, 10, RaidMode::Raid5).is_ok());

        // Preserve the existing rule that every mode needs a member, while RAID 0 still permits one.
        assert!(validate_create_pool_request(0, 10, RaidMode::Raid0).is_err());
        assert!(validate_create_pool_request(1, 10, RaidMode::Raid0).is_ok());

        // The existing reserve range remains inclusive at 0 and 50 percent for both RAID modes.
        assert!(validate_create_pool_request(1, 0, RaidMode::Raid0).is_ok());
        assert!(validate_create_pool_request(1, 50, RaidMode::Raid0).is_ok());
        assert!(validate_create_pool_request(1, 51, RaidMode::Raid0).is_err());
        assert!(validate_create_pool_request(2, 50, RaidMode::Raid5).is_ok());
        assert!(validate_create_pool_request(2, 51, RaidMode::Raid5).is_err());
    }

    use usbpool_core::io::shard_path;

    const VERIFICATION_FILE_SIZE: usize = 1024 * 1024;

    fn verification_pool(temp: &Path, raid_mode: RaidMode) -> (Vec<PathBuf>, u64, Vec<u8>) {
        let roots: Vec<_> = (0..3)
            .map(|index| temp.join(format!("member{index}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.join("meta")),
                stripe_size: 4096,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                raid_mode,
                payload_mask: false,
                allow_shared_device_for_test: raid_mode == RaidMode::Raid5,
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..AutoTierConfig::default()
                },
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let engine = PoolEngine::open(&roots).unwrap();
        let file = engine.create_file("/verify.bin", 0).unwrap();
        let data = vec![0x5a; VERIFICATION_FILE_SIZE];
        assert_eq!(engine.write_at(file.id, 0, &data).unwrap(), data.len());
        engine.drain_cache().unwrap();
        engine.shutdown_with_mode(false).unwrap();
        (roots, file.id, data)
    }

    fn flip_verification_shard_bit(roots: &[PathBuf], file_id: u64) -> (PathBuf, Vec<u8>) {
        let (path, mut bytes) = roots
            .iter()
            .map(|root| shard_path(root, file_id))
            .find_map(|path| fs::read(&path).ok().map(|bytes| (path, bytes)))
            .expect("file has a committed data shard");
        // The final byte of the shard belongs to its last uncompressed frame.
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, &bytes).unwrap();
        (path, bytes)
    }

    #[test]
    fn verification_accepts_clean_committed_data() {
        let temp = tempfile::tempdir().unwrap();
        let (roots, _, _) = verification_pool(temp.path(), RaidMode::Raid0);
        let engine = PoolEngine::open(&roots).unwrap();
        let report = run_pool_verification(&engine, false, |_, _| {}).unwrap();

        // A clean pool is both readable and checksum-verified (Issue 7).
        assert!(report.read_ok);
        assert_eq!(report.files, 1);
        assert_eq!(report.bytes, VERIFICATION_FILE_SIZE as u64);
        assert!(report.stripes_checked > 0);
        assert_eq!(report.unrepaired_errors, 0);
        assert!(!report.repair_requested);
        engine.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn verification_rejects_raid0_data_with_a_bad_checksum() {
        let temp = tempfile::tempdir().unwrap();
        let (roots, file_id, _original) = verification_pool(temp.path(), RaidMode::Raid0);
        flip_verification_shard_bit(&roots, file_id);
        let engine = PoolEngine::open(&roots).unwrap();

        // Since PLAN2 Item 27, normal RAID 0 reads also verify the frame CRC32 immediately.
        let mut actual = vec![0; VERIFICATION_FILE_SIZE];
        let read_err = engine.read_at(file_id, 0, &mut actual).unwrap_err();
        assert!(read_err.to_string().contains("CRC32 mismatch"), "{read_err}");
        let error = run_pool_verification(&engine, false, |_, _| {}).unwrap_err();
        let (readability, checksum) = error.split_once('\n').unwrap();
        assert!(
            (readability.contains("읽기 실패") || readability.contains("Read failed"))
                && readability.contains("CRC32 mismatch"),
            "{error}"
        );
        assert!(
            checksum.contains("프레임 손상 1건 (수리 0건)")
                || checksum.contains("frames corrupt 1 (repaired 0)"),
            "{error}"
        );
        assert!(checksum.contains("stripe"), "{error}");
        engine.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn verification_repairs_raid5_damage_only_when_requested() {
        let temp = tempfile::tempdir().unwrap();
        let (roots, file_id, _) = verification_pool(temp.path(), RaidMode::Raid5);
        let (shard, damaged) = flip_verification_shard_bit(&roots, file_id);
        let engine = PoolEngine::open(&roots).unwrap();

        // A reconstructible frame stays damaged in check-only mode (Issue 7).
        assert!(run_pool_verification(&engine, false, |_, _| {}).is_err());
        assert_eq!(fs::read(shard).unwrap(), damaged);
        let repaired = run_pool_verification(&engine, true, |_, _| {}).unwrap();
        assert!(repaired.read_ok);
        assert!(repaired.repair_requested);
        assert_eq!(repaired.stripes_repaired, 1);
        assert_eq!(repaired.unrepaired_errors, 0);
        let checked = run_pool_verification(&engine, false, |_, _| {}).unwrap();
        assert_eq!(checked.stripes_corrupt, 0);
        engine.shutdown_with_mode(false).unwrap();
    }

    fn auto_mount_pool(pool_id: &str, auto_mount: bool) -> RegisteredPool {
        RegisteredPool {
            pool_id: pool_id.into(),
            name: format!("Pool {pool_id}"),
            meta_dir: PathBuf::from(format!("unused-{pool_id}")),
            mount_point: "Z:".into(),
            mount_mode: MountMode::Disk,
            auto_mount,
            raid_mode: None,
            cache_mode: CacheMode::WriteBack,
            compression: CompressionCodec::Zstd,
            usb_speed_limit_percent: crate::config::default_usb_speed_limit_percent(),
            auto_tier_enabled: false,
            batch_file_deletes: false,
            group_delete_sync: false,
            ram_cache_mb: crate::config::default_ram_cache_mb(),
            cache_mb: crate::config::default_cache_mb(),
        }
    }

    fn auto_mount_state(temp: &Path, pools: Vec<RegisteredPool>) -> AppState {
        let mut config = GuiConfig::default();
        config.pools = pools;
        AppState::new(config, temp.join("gui-config.json"))
    }

    #[test]
    fn v5_fault_messages_include_usb_labels_and_reasons() {
        let members = BTreeMap::from([(3, "WUP4".into()), (7, "WUP8".into())]);
        let reason = "USB completion outcome is unknown: v5 log sync failed";
        assert_eq!(
            pool_fault_message(
                Some(PoolFaultInfo { member_id: Some(7), reason: reason.into() }),
                String::new(),
                &members,
            ),
            format!("WUP8 · {reason}")
        );
        let reason = "v5 data and parity: timed out (member 3, (member 7), member 3: data)";
        assert_eq!(error_member_ids(reason), BTreeSet::from([3, 7]));
        assert_eq!(
            pool_fault_message(
                Some(PoolFaultInfo { member_id: None, reason: reason.into() }),
                String::new(),
                &members,
            ),
            format!("WUP4, WUP8 · {reason}")
        );
    }

    #[test]
    fn pool_errors_identify_the_member_from_live_or_saved_volume_details() {
        let pool = auto_mount_pool("archive", false);
        let mut config = GuiConfig::default();
        let record = config.record("member-guid", None, "Saved USB label");
        record.last_pool_id = Some(pool.pool_id.clone());
        record.last_member_id = Some(7);
        record.managed_mount_path = Some(PathBuf::from("managed-member"));
        let unrelated = config.record("other-guid", None, "Unrelated USB");
        unrelated.last_pool_id = Some("different-pool".into());
        unrelated.last_member_id = Some(0);
        let volume = serde_json::from_value(json!({
            "volume_guid": "MEMBER-GUID", "disk_number": 4,
            "mount_folders": [], "access_paths": [], "label": "Live USB label",
            "filesystem": "exFAT", "drive_type": "Removable", "bus_type": "Usb",
            "product_name": "USB product", "total_bytes": 100, "free_bytes": 90,
            "has_media": true, "is_system_protected": false
        })).unwrap();
        let member_labels = pool_member_labels(&pool, &config, &[volume], &[]);
        let detail = pool_fault_message(
            Some(PoolFaultInfo { member_id: Some(7), reason: "member I/O timed out".into() }),
            String::new(),
            &member_labels,
        );
        for expected in [" 8 (", "USB product", "Live USB label", " 4", "managed-member", "member I/O timed out"] {
            assert!(detail.contains(expected), "{detail}");
        }
        assert!(!detail.contains("Saved USB label"));

        let saved_labels = pool_member_labels(&pool, &config, &[], &[]);
        let detail = enrich_pool_error(
            "member 7 disconnected: disk worker shutdown timed out".into(),
            &saved_labels,
        );
        assert!(detail.contains("Saved USB label") && detail.contains("disk worker shutdown timed out"));
        assert!(!saved_labels.contains_key(&0));
        let missing = enrich_pool_error("missing member IDs [7], unknown member IDs []".into(), &saved_labels);
        assert!(missing.contains("Saved USB label"));
    }

    fn init_test_raid5_pool(temp: &Path) -> PoolManifest {
        let roots = (0..2)
            .map(|index| temp.join(format!("raid5-member-{index}/.usbpool")))
            .collect::<Vec<_>>();
        let manifest = PoolEngine::init(
            &roots,
            PoolInitOptions {
                pool_name: "RAID 5 GUI test".into(),
                meta_dir: Some(temp.join("raid5-metadata")),
                raid_mode: RaidMode::Raid5,
                allow_shared_device_for_test: true,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        manifest
    }

    #[test]
    fn creating_more_pools_allows_distinct_names_and_rejects_duplicate_names() {
        // Every registered name reserves the same Windows folder name regardless of ASCII case.
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(
            temp.path(),
            vec![auto_mount_pool("archive", false), auto_mount_pool("media", false)],
        );
        let config = state.config();
        assert_eq!(new_pool_name(&config, "  Photos  ").unwrap(), "Photos");
        let error = new_pool_name(&config, "  pOOL MEDIA  ").unwrap_err();
        assert!(matches!(
            error.as_str(),
            "같은 이름의 풀이 이미 있어요. 다른 이름을 입력해 주세요."
                | "A pool with this name already exists. Choose a different name."
        ));
    }

    #[test]
    fn registering_more_pools_requires_unique_ids_and_metadata_paths() {
        // Two scanned pools can be registered alongside one another. Neither an existing ID
        // nor an alternate spelling of a registered metadata path may create another entry.
        let temp = tempfile::tempdir().unwrap();
        let archive = temp.path().join("Archive");
        let media = temp.path().join("Media");
        let photos = temp.path().join("Photos");
        fs::create_dir(&archive).unwrap();
        fs::create_dir(&media).unwrap();
        let state = auto_mount_state(temp.path(), vec![registered_pool_at("archive", &archive)]);
        ensure_new_registration(&state.config(), "media", Some(&media)).unwrap();
        state
            .update_config(|cfg| cfg.pools.push(registered_pool_at("media", &media)))
            .unwrap();
        let config = state.config();
        ensure_new_registration(&config, "photos", Some(&photos)).unwrap();

        for (id, path) in [
            ("media", None),
            ("media", Some(photos.as_path())),
            ("photos", Some(temp.path().join("MEDIA").join(".").as_path())),
        ] {
            let error = ensure_new_registration(&config, id, path).unwrap_err();
            assert!(matches!(
                error.as_str(),
                "이미 등록된 풀이에요." | "This pool is already registered."
            ));
        }
    }

    #[test]
    fn registration_captures_raid_mode_from_manifest() {
        // Registration persists the inspected manifest's RAID mode so offline pools keep a
        // useful mode fallback after GUI restart.
        let temp = tempfile::tempdir().unwrap();
        let manifest = init_test_raid5_pool(temp.path());

        let registered = registration(&manifest, "M:".into(), false, MountMode::Network);
        assert_eq!(registered.raid_mode, Some(RaidMode::Raid5));
        assert_eq!(registered.mount_mode, MountMode::Network);
    }

    #[test]
    fn drive_letter_reserved_by_later_pool_is_rejected() {
        // Both wizard and scan registration use drive_point to reserve offline pool letters.
        let temp = tempfile::tempdir().unwrap();
        let mut media = auto_mount_pool("media", false);
        media.mount_point = "y:".into();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("archive", false), media]);
        let error = drive_point(&state.config(), 'Y').unwrap_err();
        assert!(matches!(
            error.as_str(),
            "사용 가능한 드라이브 문자를 선택해 주세요." | "Choose an available drive letter."
        ));
    }

    #[test]
    fn create_rejects_members_of_another_pool_before_format_preparation() {
        // The wizard can use an unassigned USB volume, but must reject a selection
        // that would include a volume initialized by another pool.
        let mut volume = VolumeInfo {
            volume_guid: "usb-member".into(),
            disk_number: Some(1),
            partition_number: Some(1),
            disk_partition_count: 1,
            disk_total_bytes: 1024,
            can_merge_disk_format: false,
            merge_block_reason: None,
            drive_letter: None,
            mount_folders: Vec::new(),
            access_paths: Vec::new(),
            label: String::new(),
            filesystem: "exFAT".into(),
            drive_type: DriveKind::Removable,
            bus_type: BusKind::Usb,
            usb_hub_id: None,
            usb_hub_name: None,
            usb_hub_is_external: false,
            usb_speed: Default::default(),
            usb_speed_warning: None,
            product_name: String::new(),
            total_bytes: 1024,
            free_bytes: 1024,
            has_media: true,
            is_system_protected: false,
            protection_reason: None,
            disk_only: false,
            disk_path: None,
            pool_membership: None,
        };
        ensure_unassigned_members(std::slice::from_ref(&volume)).unwrap();
        let unassigned = volume.clone();
        volume.pool_membership = Some(volumes::VolumePoolMembership {
            pool_id: "archive".into(),
            pool_name: "Archive".into(),
            member_id: 1,
            meta_dir: PathBuf::from("archive"),
        });
        let error = ensure_unassigned_members(&[unassigned, volume]).unwrap_err();
        assert!(matches!(
            error.as_str(),
            "이미 다른 풀에 속한 USB 볼륨이 포함되어 있어요."
                | "One of the selected USB volumes already belongs to another pool."
        ));
    }

    fn settings_for(config: &GuiConfig, theme: &str, language: &str, close_action: &str) -> Settings {
        Settings {
            pool_root: config.pool_root.clone(),
            mount_root: config.mount_root.clone(),
            backup_root: config.backup_root.clone(),
            theme: theme.into(),
            language: language.into(),
            close_action: close_action.into(),
            launch_on_startup: config.launch_on_startup,
        }
    }

    #[test]
    fn save_config_updates_preferences_while_busy_and_rejects_path_changes() {
        // G-03 contract: theme, language, and close-action preferences can be persisted while a
        // storage operation owns the lock, while changing any configured root remains rejected.
        let temp = tempfile::tempdir().unwrap();
        let config_path = temp.path().join("gui-config.json");
        let config = GuiConfig::default();
        let original_paths = (
            config.pool_root.clone(),
            config.mount_root.clone(),
            config.backup_root.clone(),
        );
        let state = AppState::new(config.clone(), config_path.clone());
        let _operation = state.begin_operation().unwrap();

        let saved = save_config_inner(&state, settings_for(&config, "dark", "ko", "tray"))
            .expect("preference-only config updates must not need the operation lock");
        assert_eq!(saved.theme, "dark");
        assert_eq!(saved.language, "ko");
        assert_eq!(saved.close_action, "tray");
        let persisted = GuiConfig::load(&config_path).unwrap();
        assert_eq!(persisted.theme, "dark");
        assert_eq!(persisted.language, "ko");
        assert_eq!(persisted.close_action, "tray");

        let mut changed_paths = settings_for(&saved, "light", "en", "exit");
        changed_paths.pool_root = temp.path().join("changed-pools");
        changed_paths.mount_root = temp.path().join("changed-mounts");
        changed_paths.backup_root = temp.path().join("changed-backups");
        let error = save_config_inner(&state, changed_paths).unwrap_err();
        assert!(
            matches!(
                error.as_str(),
                "다른 저장소 작업이 진행 중이에요." | "Another storage operation is in progress."
            ),
            "{error}"
        );

        let current = state.config();
        assert_eq!(current.pool_root, original_paths.0);
        assert_eq!(current.mount_root, original_paths.1);
        assert_eq!(current.backup_root, original_paths.2);
        assert_eq!(current.theme, "dark");
        assert_eq!(current.language, "ko");
        assert_eq!(current.close_action, "tray");
        let persisted_after_rejection = GuiConfig::load(&config_path).unwrap();
        assert_eq!(persisted_after_rejection.pool_root, original_paths.0);
        assert_eq!(persisted_after_rejection.mount_root, original_paths.1);
        assert_eq!(persisted_after_rejection.backup_root, original_paths.2);
        assert_eq!(persisted_after_rejection.theme, "dark");
        assert_eq!(persisted_after_rejection.language, "ko");
        assert_eq!(persisted_after_rejection.close_action, "tray");
    }

    #[test]
    fn busy_offline_pool_detail_skips_failing_inspection() {
        // G-04 contract: when another storage operation holds the lock, an offline pool detail
        // must return its offline snapshot without inspecting unavailable metadata or adding an
        // inspection error to the response.
        let temp = tempfile::tempdir().unwrap();
        let mut pool = auto_mount_pool("offline", false);
        pool.meta_dir = temp.path().join("missing-metadata");
        assert!(roots(&pool).is_err(), "the offline fixture must fail unlocked inspection");
        let state = auto_mount_state(temp.path(), vec![pool]);
        let _operation = state.begin_operation().unwrap();

        let detail = pool_detail_for_state(&state, "offline").unwrap();

        assert_eq!(detail["status"], "offline");
        assert_eq!(detail["metadata_missing"], true);
        assert!(detail["space"].is_null());
        assert!(detail["masking"].is_null());
        // Neither the legacy registration nor the missing metadata can supply a mode.
        assert!(detail.get("raid_mode").is_none());
        assert!(detail.get("error").is_none(), "{detail}");
    }

    #[test]
    fn pool_detail_reads_legacy_raid_mode_from_local_metadata_while_busy() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = init_test_raid5_pool(temp.path());
        let mut pool = auto_mount_pool(&manifest.pool_id, false);
        pool.meta_dir = manifest.meta_dir;
        assert_eq!(roots(&pool).unwrap_err(), legacy_pool_message());
        let state = auto_mount_state(temp.path(), vec![pool]);
        let _operation = state.begin_operation().unwrap();

        let detail = pool_detail_for_state(&state, &manifest.pool_id).unwrap();

        assert_eq!(detail["status"], "offline");
        assert!(detail["space"].is_null());
        assert_eq!(detail["raid_mode"], "raid5");
        assert_eq!(detail["format_version"], 4);
    }

    #[test]
    fn pool_detail_uses_registered_raid_mode_for_offline_and_draining_pools() {
        // An older registration may have no readable manifest yet; offline and draining details
        // must still report the saved RAID mode instead of dropping that useful fallback.
        let temp = tempfile::tempdir().unwrap();
        let mut pool = auto_mount_pool("offline", false);
        pool.meta_dir = temp.path().join("missing-metadata");
        pool.raid_mode = Some(RaidMode::Raid5);

        let offline_state = auto_mount_state(temp.path(), vec![pool.clone()]);
        let offline = pool_detail_for_state(&offline_state, "offline").unwrap();
        assert_eq!(offline["status"], "offline");
        assert_eq!(offline["metadata_missing"], true);
        assert_eq!(offline["raid_mode"], "raid5");

        let draining_state = auto_mount_state(temp.path(), vec![pool]);
        draining_state.draining.lock_recover().insert("offline".into());
        let draining = pool_detail_for_state(&draining_state, "offline").unwrap();
        assert_eq!(draining["status"], "draining");
        assert_eq!(draining["raid_mode"], "raid5");
        assert!(draining.get("error").is_none(), "{draining}");
    }

    #[test]
    fn saving_ram_only_cache_disables_auto_tier_and_persists_zero_spillover() {
        // The pool settings path must accept zero local spillover for RAM-only caching and
        // force auto-tier off, so saved settings cannot request tiering without a local cache.
        // Reopening the temporary pool must apply its nondefault RAM limit and zero stage-cache
        // cap, because the engine consumes these persisted settings on the normal open path.
        let temp = tempfile::tempdir().unwrap();
        let (mut pool, roots) = temp_pool(temp.path());
        let pool_id = pool.pool_id.clone();
        pool.auto_tier_enabled = true;
        let state = auto_mount_state(temp.path(), vec![pool]);

        save_pool_cache(
            &state, &pool_id, 256, 0, true, None, None, None, None, None, None, None,
        )
        .unwrap();

        let in_memory = state.pool(&pool_id).unwrap();
        assert_eq!(in_memory.ram_cache_mb, 256);
        assert_eq!(in_memory.cache_mb, 0);
        assert!(!in_memory.auto_tier_enabled);

        let reloaded = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
        assert_eq!(reloaded.pools[0].cache_mb, 0);
        assert!(!reloaded.pools[0].auto_tier_enabled);

        let engine =
            open_with_roots(&reloaded.pools[0], &roots, &reloaded).unwrap();
        let stats = engine.stats();
        assert_eq!(stats.ram_cache_cap_bytes, 256 * MIB);
        assert_eq!(stats.stage_cache_cap_bytes, 0);
        engine.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn saving_cache_updates_auto_mount_only_when_requested_for_the_target_pool() {
        // Older IPC callers omit autoMount. Saving their cache settings must retain the flag.
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(
            temp.path(),
            vec![auto_mount_pool("archive", true), auto_mount_pool("media", false)],
        );

        for (requested, expected) in [(Some(true), true), (None, true), (Some(false), false)] {
            save_pool_cache(
                &state, "media", 256, 512, true, requested, None, None, None, None, None, None,
            )
            .unwrap();
            assert_eq!(state.pool("media").unwrap().auto_mount, expected);
            let reloaded = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
            assert_eq!(reloaded.pools[1].auto_mount, expected);
            assert!(reloaded.pools[0].auto_mount);
        }
    }

    #[test]
    fn saving_pool_options_persists_codec_cache_mode_usb_speed_limit_and_mount_mode() {
        // Optional settings supplied by the Settings form must survive reopening the config.
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
        save_pool_cache(
            &state,
            "media",
            256,
            512,
            true,
            None,
            Some(CompressionCodec::Lz4),
            Some(CacheMode::WriteThrough),
            Some(64),
            None, None,
            Some(MountMode::Network),
        )
        .unwrap();
        save_pool_cache(
            &state, "media", 256, 512, true, None, None, None, None, None, None, None,
        )
        .unwrap();

        let saved = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
        let pool = &saved.pools[0];
        assert_eq!(pool.compression, CompressionCodec::Lz4);
        assert_eq!(pool.cache_mode, CacheMode::WriteThrough);
        assert_eq!(pool.usb_speed_limit_percent, 64);
        assert_eq!(pool.mount_mode, MountMode::Network);
    }

    #[test]
    fn saving_delete_options_persists_group_sync_only_with_batch_deletes() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
        let config_path = temp.path().join("gui-config.json");
        for batch in [true, false] {
            save_pool_cache(
                &state, "media", 256, 512, true, None, None, None, None, None,
                Some((batch, true)), None,
            )
            .unwrap();
            let saved = GuiConfig::load(&config_path).unwrap();
            assert_eq!(saved.pools[0].batch_file_deletes, batch);
            assert_eq!(saved.pools[0].group_delete_sync, batch);
        }
    }

    #[test]
    fn saving_pool_options_rejects_usb_speed_limits_outside_one_to_one_hundred() {
        // The settings contract allows 1% through 100%; both outside boundary values must be
        // rejected before any other requested option can change the registered pool.
        let temp = tempfile::tempdir().unwrap();
        let mut pool = auto_mount_pool("media", false);
        pool.usb_speed_limit_percent = 73;
        let state = auto_mount_state(temp.path(), vec![pool]);

        for invalid in [0, 101] {
            let error = save_pool_cache(
                &state,
                "media",
                256,
                512,
                true,
                None,
                Some(CompressionCodec::Lz4),
                Some(CacheMode::WriteThrough),
                Some(invalid),
                None, None,
                None,
            )
            .unwrap_err();

            assert!(matches!(
                error.as_str(),
                "USB 속도 제한은 1%에서 100% 사이여야 해요."
                    | "USB speed limit must be between 1% and 100%."
            ));
            let unchanged = state.pool("media").unwrap();
            assert_eq!(unchanged.usb_speed_limit_percent, 73);
            assert_eq!(unchanged.compression, CompressionCodec::Zstd);
            assert_eq!(unchanged.cache_mode, CacheMode::WriteBack);
        }
    }

    #[test]
    fn saving_pool_options_changes_an_offline_drive_letter() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
        let letter = available_letters(&state.config())
            .into_iter()
            .next()
            .expect("test needs a free drive letter");
        let expected = format!("{letter}:");
        save_pool_cache(
            &state, "media", 256, 512, true, None, None, None, None,
            Some(letter.to_ascii_lowercase()), None, None,
        )
        .unwrap();

        assert_eq!(state.pool("media").unwrap().mount_point, expected);
        let saved = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
        assert_eq!(saved.pools[0].mount_point, expected);
        assert!(!available_letters(&saved).contains(&letter));
    }

    #[test]
    fn saving_pool_options_rejects_a_duplicate_or_reserved_drive_letter() {
        let temp = tempfile::tempdir().unwrap();
        let archive = auto_mount_pool("archive", false);
        let mut media = auto_mount_pool("media", false);
        media.mount_point = "M:".into();
        let state = auto_mount_state(temp.path(), vec![archive, media]);
        for letter in ['Z', 'A'] {
            let before = state.pool("media").unwrap();
            let error = save_pool_cache(
                &state, "media", 256, 512, true, None, Some(CompressionCodec::Lz4), None, None,
                Some(letter), None, None,
            )
            .unwrap_err();
            assert!(matches!(error.as_str(),
                "사용 가능한 드라이브 문자를 선택해 주세요." | "Choose an available drive letter."));
            let after = state.pool("media").unwrap();
            assert_eq!(after.mount_point, before.mount_point);
            assert_eq!(after.compression, before.compression);
        }
    }

    #[test]
    fn saving_pool_options_rejects_a_drive_letter_change_while_draining() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
        state.draining.lock_recover().insert("media".into());
        let error = save_pool_cache(
            &state, "media", 256, 512, true, None, None, None, None, Some('M'), None, None,
        )
        .unwrap_err();
        assert!(matches!(error.as_str(),
            "드라이브 문자를 바꾸려면 먼저 풀을 안전 언마운트해 주세요."
                | "Safely unmount the pool before changing its drive letter."));
        assert_eq!(state.pool("media").unwrap().mount_point, "Z:");
        save_pool_cache(
            &state, "media", 256, 512, true, None, None, None, None, Some('z'), None, None,
        )
        .unwrap();
    }

    fn temp_pool(temp: &Path) -> (RegisteredPool, Vec<PathBuf>) {
        let roots = (1..=3)
            .map(|index| temp.join(format!("member{index}/.usbpool")))
            .collect::<Vec<_>>();
        let manifest = PoolEngine::init(
            &roots,
            PoolInitOptions {
                pool_name: "Mount test".into(),
                format: usbpool_core::PoolFormat::V5,
                raid_mode: RaidMode::Raid5,
                allow_shared_device_for_test: true,
                meta_dir: Some(temp.join("meta")),
                cache_mode: CacheMode::WriteBack,
                compression: CompressionCodec::Zstd,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        (
            registration(
                &manifest,
                temp.join("mount").to_str().unwrap().into(),
                true,
                MountMode::Disk,
            ),
            roots,
        )
    }

    fn assert_metadata_closed(pool: &RegisteredPool) {
        assert!(!pool.meta_dir.join("commit-v5.db-wal").exists());
        assert!(!pool.meta_dir.join("commit-v5.db-shm").exists());
    }

    #[test]
    fn failed_or_panicking_mount_closes_metadata_and_allows_reopen() {
        let temp = tempfile::tempdir().unwrap();
        let (pool, roots) = temp_pool(temp.path());
        let config = GuiConfig::default();
        let mount_failure =
            start_mount_timed(pool.clone(), &roots, &config, |_, opts| {
                assert!(open_with_roots(&pool, &roots, &config).is_err());
                assert!(!opts.network_mode);
                Err("injected mount error".into())
            });
        assert_eq!(mount_failure.err().unwrap(), "injected mount error");
        assert_metadata_closed(&pool);
        open_with_roots(&pool, &roots, &config).unwrap().shutdown().unwrap();

        let network_pool = RegisteredPool {
            mount_mode: MountMode::Network,
            ..pool.clone()
        };
        let mount_panic =
            start_mount_timed(network_pool, &roots, &config, |_, opts| {
                assert!(open_with_roots(&pool, &roots, &config).is_err());
                assert!(opts.network_mode);
                panic!("injected mount panic");
            });
        assert!(mount_panic.err().unwrap().contains("injected mount panic"));
        assert_metadata_closed(&pool);

        open_with_roots(&pool, &roots, &config)
            .unwrap()
            .shutdown_with_mode(false)
            .unwrap();
        assert_metadata_closed(&pool);
    }

    #[test]
    fn auto_mount_skips_all_pools_when_exiting() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("eligible", true)]);
        state.exiting.store(true, Ordering::Release);
        let resolved = std::cell::Cell::new(false);
        let mounted = std::cell::Cell::new(false);

        let result = auto_mount_ready(
            &state,
            |_| {
                resolved.set(true);
                Ok(vec![PathBuf::from("member")])
            },
            |_, _| {
                mounted.set(true);
                Ok(())
            },
        );

        assert!(result.is_empty());
        assert!(!resolved.get());
        assert!(!mounted.get());
    }

    #[test]
    fn auto_mount_skips_pools_with_the_preference_disabled() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("disabled", false)]);

        let result = auto_mount_ready(
            &state,
            |_| panic!("disabled auto-mount pool must not resolve members"),
            |_, _| panic!("disabled auto-mount pool must not mount"),
        );

        assert!(result.is_empty());
    }

    #[test]
    fn auto_mount_skips_pools_with_missing_members() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("incomplete", true)]);
        let mount_attempts = std::cell::Cell::new(0);

        let result = auto_mount_ready(
            &state,
            |_| Err("missing member IDs [2]".into()),
            |_, _| {
                mount_attempts.set(mount_attempts.get() + 1);
                Ok(())
            },
        );

        assert!(result.is_empty());
        assert_eq!(mount_attempts.get(), 0);
    }

    #[test]
    fn auto_mount_returns_only_successful_mounts_for_notification() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(
            temp.path(),
            vec![
                auto_mount_pool("failed", true),
                auto_mount_pool("succeeded", true),
            ],
        );
        let mut mount_attempts = Vec::new();

        let mounted = auto_mount_ready(
            &state,
            |_| Ok(vec![PathBuf::from("member")]),
            |pool_id, _| {
                mount_attempts.push(pool_id.to_owned());
                if pool_id == "succeeded" {
                    Ok(())
                } else {
                    Err("injected mount failure".into())
                }
            },
        );

        assert_eq!(mount_attempts, ["failed", "succeeded"]);
        assert_eq!(
            mounted
                .iter()
                .map(|pool| pool.pool_id.as_str())
                .collect::<Vec<_>>(),
            ["succeeded"]
        );
    }

    #[test]
    fn auto_mount_skips_when_another_storage_operation_is_busy() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("eligible", true)]);
        let _operation = state.begin_operation().unwrap();

        let result = auto_mount_ready(
            &state,
            |_| panic!("busy auto-mount must not resolve members"),
            |_, _| panic!("busy auto-mount must not mount"),
        );

        assert!(result.is_empty());
    }

    #[test]
    fn auto_mount_resolves_without_holding_operation_lock_and_locks_on_mount() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("eligible", true)]);

        let mounted = auto_mount_ready(
            &state,
            |_| {
                assert!(
                    !state.is_operation_busy(),
                    "auto-mount must not hold the operation lock while scanning USB members"
                );
                Ok(vec![PathBuf::from("member")])
            },
            |_, _| {
                assert!(
                    state.is_operation_busy(),
                    "auto-mount must hold the operation lock while mounting"
                );
                let err = state.begin_operation().unwrap_err();
                assert!(err.contains("eligible"), "{err}");
                Ok(())
            },
        );

        assert_eq!(mounted.len(), 1);
        assert!(!state.is_operation_busy());
    }

    #[test]
    fn pool_detail_reports_mounting_status() {
        let temp = tempfile::tempdir().unwrap();
        let state = auto_mount_state(temp.path(), vec![auto_mount_pool("mounting-pool", true)]);
        let _mounting = state.begin_mounting("mounting-pool");

        let detail = pool_detail_for_state(&state, "mounting-pool").unwrap();
        assert_eq!(detail["status"], "mounting");
        assert!(detail.get("error").is_none(), "{detail}");
    }

    #[test]
    fn reinspect_disk_volume_uses_quick_metadata_and_legacy_content_reviews() {
        // Quick fingerprints must remain metadata-only, while legacy fingerprints still detect
        // same-size content changes even when the original modification time is restored.
        use std::io::Write;
        use std::os::windows::fs::OpenOptionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("source");
        fs::create_dir(&root).unwrap();
        let file = root.join("large.bin");
        let original_contents = vec![0x5a; 8 * MIB as usize];
        fs::write(&file, &original_contents).unwrap();
        let cancel = AtomicBool::new(false);

        let quick = inspect_quick_reviewed_disk_volume(&root, &cancel)
            .unwrap()
            .unwrap();
        let legacy = inspect_reviewed_disk_volume(&root, &cancel)
            .unwrap()
            .unwrap();
        assert!(quick.fingerprint.starts_with("quick:"));
        assert!(!legacy.fingerprint.starts_with("quick:"));

        let quick_input = MergeDiskVolumeInput {
            volume_guid: "test-guid".into(),
            readable: true,
            fingerprint: Some(quick.fingerprint.clone()),
        };
        let legacy_input = MergeDiskVolumeInput {
            volume_guid: "test-guid".into(),
            readable: true,
            fingerprint: Some(legacy.fingerprint.clone()),
        };
        let legacy_rechecked = reinspect_disk_volume(&root, &cancel, &legacy_input)
            .unwrap()
            .unwrap();
        assert_eq!(legacy_rechecked.fingerprint, legacy.fingerprint);

        let exclusive = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&file)
            .unwrap();
        let quick_rechecked = reinspect_disk_volume(&root, &cancel, &quick_input)
            .unwrap()
            .unwrap();
        assert_eq!(quick_rechecked.fingerprint, quick.fingerprint);
        assert!(reinspect_disk_volume(&root, &cancel, &legacy_input).is_err());
        drop(exclusive);

        let modified = fs::metadata(&file).unwrap().modified().unwrap();
        fs::write(&file, vec![0xa5; original_contents.len()]).unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
        let quick_after_content_change = reinspect_disk_volume(&root, &cancel, &quick_input)
            .unwrap()
            .unwrap();
        assert_eq!(quick_after_content_change.fingerprint, quick.fingerprint);
        assert!(reinspect_disk_volume(&root, &cancel, &legacy_input).is_err());

        fs::OpenOptions::new()
            .append(true)
            .open(&file)
            .unwrap()
            .write_all(b"x")
            .unwrap();
        assert!(reinspect_disk_volume(&root, &cancel, &quick_input).is_err());
    }

    #[test]
    #[ignore = "requires installed WinFsp"]
    fn consoleless_mount_uses_temp_pool() {
        const CHILD: &str = "WINUSBPOOL_CONSOLELESS_MOUNT_TEST";
        if std::env::var_os(CHILD).is_none() {
            let temp = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "commands::tests::consoleless_mount_uses_temp_pool",
                ])
                .env(CHILD, temp.path())
                .env("LOCALAPPDATA", temp.path())
                .output()
                .unwrap();
            let log = fs::read_to_string(temp.path().join("winusbpool/gui.log")).unwrap_or_default();
            assert!(
                output.status.success(),
                "{}\n{}\n{log}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(log.contains("success"));
            assert!(log.contains("background_panic_test: 작업이 예기치 않게 중단됐어요."));
            assert!(log.contains("panic: thread="));
            assert!(log.contains("injected background panic"));
            return;
        }

        let temp = PathBuf::from(std::env::var_os(CHILD).unwrap());
        diagnostics::install_panic_hook();
        mount_stderr::clear_for_subprocess();
        let (pool, roots) = temp_pool(&temp);
        let state = AppState::new(GuiConfig::default(), GuiConfig::path().unwrap());
        state
            .update_config(|config| config.pools.push(pool.clone()))
            .unwrap();
        let _guard = state.begin_operation().unwrap();
        mount_locked(&state, &pool.pool_id, &roots).unwrap();
        let error = save_pool_cache(
            &state, &pool.pool_id, 256, 512, true, None, None, None, None, Some('M'), None, None,
        )
        .unwrap_err();
        assert!(matches!(error.as_str(),
            "드라이브 문자를 바꾸려면 먼저 풀을 안전 언마운트해 주세요."
                | "Safely unmount the pool before changing its drive letter."));
        assert_eq!(state.pool(&pool.pool_id).unwrap().mount_point, pool.mount_point);
        let active = state.mounts.lock_recover().remove(&pool.pool_id).unwrap();
        active.host.unmount_with_mode(false).unwrap();
        assert_metadata_closed(&pool);

        set_language("ko");
        let result =
            tauri::async_runtime::block_on(background::<()>("background_panic_test", || {
                panic!("injected background panic");
            }));
        assert!(result.unwrap_err().contains("injected background panic"));
    }

    #[test]
    fn member_batch_formats_mounts_and_protects() {
        let volume = serde_json::from_value(json!({
            "volume_guid": "test-guid", "mount_folders": [], "access_paths": [], "label": "USB",
            "filesystem": "NTFS", "drive_type": "Removable", "bus_type": "Usb", "product_name": "",
            "total_bytes": 100, "free_bytes": 90, "has_media": true, "is_system_protected": false
        }))
        .unwrap();
        let member = NewMember {
            member_id: Some(0),
            volume,
            folder: "member".into(),
            label: "WUP1".into(),
            target: ReviewedVolume {
                volume_guid: "test-guid".into(),
                fingerprint: "reviewed".into(),
                storage_paths: vec!["backups".into()],
            },
        };
        let ops = member_batch(&[member], vec!["mounts".into(), "pools".into()]);
        assert!(matches!(&ops[..], [
            AdminOp::FormatReviewed { target, .. },
            AdminOp::MountToFolder { folder, .. },
            AdminOp::ApplyProtection { backend_paths }
        ] if target.volume_guid == "test-guid" && folder == Path::new("member") && backend_paths.len() == 2));
    }

    #[test]
    fn rejects_windows_device_names_and_path_traversal() {
        for name in ["..", "COM1.log", "lpt²", "a/b", "x:", "x."] {
            assert!(folder_name(name).is_err(), "{name}");
        }
        assert_eq!(folder_name("Work Pool").unwrap(), "Work Pool");
    }

    #[test]
    fn folder_mount_availability_keeps_the_same_volume_and_rejects_connected_others() {
        // User-requested GUI contract: an already matching GUID is reusable without probing;
        // another GUID that still belongs to a connected volume must remain unavailable.
        const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
        const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
        let cfg = GuiConfig::default();
        let folder = Path::new(r"C:\UsbPool\member");
        let requested = TARGET.to_ascii_lowercase();

        assert!(folder_mount_available_with(&cfg, folder, TARGET, &requested, |_| {
            panic!("a matching volume must not be queried")
        })
        .unwrap());

        assert!(!folder_mount_available_with(&cfg, folder, CURRENT, TARGET, |guid| {
            assert_eq!(guid, CURRENT);
            Ok(true)
        })
        .unwrap());
    }

    #[test]
    fn folder_mount_availability_rejects_stale_guids_and_normalized_registered_paths() {
        // User-requested GUI contract: an absent volume is still reserved when an active pool
        // registry record owns its GUID or the same mount path after slash/case normalization.
        const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
        const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
        let folder = Path::new(r"C:\UsbPool\member");

        let mut guid_cfg = GuiConfig::default();
        guid_cfg.pools.push(auto_mount_pool("active-pool", false));
        let guid_record = guid_cfg.record(CURRENT, None, "USB");
        guid_record.last_pool_id = Some("active-pool".into());
        assert!(!folder_mount_available_with(
            &guid_cfg,
            folder,
            CURRENT,
            TARGET,
            |_| Ok(false)
        )
        .unwrap());

        let mut path_cfg = GuiConfig::default();
        path_cfg.pools.push(auto_mount_pool("active-pool", false));
        let path_record = path_cfg.record(
            r"\\?\Volume{CCCCCCCC-CCCC-CCCC-CCCC-CCCCCCCCCCCC}\",
            None,
            "USB",
        );
        path_record.last_pool_id = Some("active-pool".into());
        path_record.managed_mount_path = Some(PathBuf::from("c:/usbpool/member/"));
        assert!(!folder_mount_available_with(
            &path_cfg,
            folder,
            CURRENT,
            TARGET,
            |_| Ok(false)
        )
        .unwrap());
    }

    #[test]
    fn folder_mount_availability_allows_unregistered_and_orphaned_records() {
        // User-requested GUI contract: only records linked to a currently registered pool reserve
        // a stale mount; an unregistered GUID or orphaned historical record may be reused.
        const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
        const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
        let folder = Path::new(r"C:\UsbPool\member");

        assert!(folder_mount_available_with(
            &GuiConfig::default(),
            folder,
            CURRENT,
            TARGET,
            |_| Ok(false)
        )
        .unwrap());

        let mut cfg = GuiConfig::default();
        let orphan = cfg.record(CURRENT, None, "Old USB");
        orphan.last_pool_id = Some("deleted-pool".into());
        orphan.managed_mount_path = Some(PathBuf::from("c:/usbpool/member/"));
        assert!(
            folder_mount_available_with(&cfg, folder, CURRENT, TARGET, |_| Ok(false)).unwrap()
        );
    }

    #[test]
    fn allocate_member_folder_falls_back_when_preferred_folder_is_occupied() {
        const OTHER: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
        const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
        let temp = tempfile::tempdir().unwrap();
        let cfg = GuiConfig::default();
        let volume = VolumeInfo {
            volume_guid: TARGET.into(),
            disk_number: Some(2),
            partition_number: Some(1),
            disk_partition_count: 1,
            disk_total_bytes: 1024,
            can_merge_disk_format: false,
            merge_block_reason: None,
            drive_letter: None,
            mount_folders: Vec::new(),
            access_paths: Vec::new(),
            label: "USB".into(),
            filesystem: "exFAT".into(),
            drive_type: volumes::DriveKind::Removable,
            bus_type: volumes::BusKind::Usb,
            usb_hub_id: None,
            usb_hub_name: None,
            usb_hub_is_external: false,
            usb_speed: Default::default(),
            usb_speed_warning: None,
            product_name: String::new(),
            total_bytes: 1024,
            free_bytes: 1024,
            has_media: true,
            is_system_protected: false,
            protection_reason: None,
            disk_only: false,
            disk_path: None,
            pool_membership: None,
        };
        let occupied = temp.path().join("USBPOOL_m2");
        let mut reserved = BTreeSet::new();

        let allocated = allocate_member_folder_with(
            &cfg,
            temp.path(),
            "USBPOOL_m2",
            &volume,
            &mut reserved,
            |folder| {
                (managed_mount_path_key(folder) == managed_mount_path_key(&occupied))
                    .then(|| OTHER.to_owned())
            },
            |_| Ok(true),
        )
        .unwrap();

        assert_ne!(allocated, occupied);
        let name = allocated.file_name().unwrap().to_string_lossy();
        assert!(name.starts_with("USBPOOL_m2_"), "unexpected name: {name}");
        assert!(reserved.contains(&managed_mount_path_key(&allocated)));
    }

    #[test]
    fn allocate_member_folder_propagates_volume_lookup_errors() {
        const OTHER: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
        const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
        let temp = tempfile::tempdir().unwrap();
        let cfg = GuiConfig::default();
        let volume = VolumeInfo {
            volume_guid: TARGET.into(),
            disk_number: Some(2),
            partition_number: Some(1),
            disk_partition_count: 1,
            disk_total_bytes: 1024,
            can_merge_disk_format: false,
            merge_block_reason: None,
            drive_letter: None,
            mount_folders: Vec::new(),
            access_paths: Vec::new(),
            label: "USB".into(),
            filesystem: "exFAT".into(),
            drive_type: volumes::DriveKind::Removable,
            bus_type: volumes::BusKind::Usb,
            usb_hub_id: None,
            usb_hub_name: None,
            usb_hub_is_external: false,
            usb_speed: Default::default(),
            usb_speed_warning: None,
            product_name: String::new(),
            total_bytes: 1024,
            free_bytes: 1024,
            has_media: true,
            is_system_protected: false,
            protection_reason: None,
            disk_only: false,
            disk_path: None,
            pool_membership: None,
        };
        let mut reserved = BTreeSet::new();
        let error = allocate_member_folder_with(
            &cfg,
            temp.path(),
            "USBPOOL_m2",
            &volume,
            &mut reserved,
            |_| Some(OTHER.to_owned()),
            |_| Err("volume enumeration failed".into()),
        )
        .unwrap_err();
        assert_eq!(error, "volume enumeration failed");
    }

    #[test]
    fn folder_mount_availability_propagates_volume_lookup_errors() {
        // User-requested failure contract: if Windows cannot establish whether another GUID is
        // still present, the GUI must stop rather than make the stale-mount availability guess.
        const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
        const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
        let error = folder_mount_available_with(
            &GuiConfig::default(),
            Path::new(r"C:\UsbPool\member"),
            CURRENT,
            TARGET,
            |_| Err("volume enumeration failed".into()),
        )
        .unwrap_err();

        assert_eq!(error, "volume enumeration failed");
    }

    #[test]
    fn recording_a_mount_clears_only_the_previous_matching_path() {
        // User-requested persistence contract: reusing a folder removes its normalized path only
        // from the previous record, preserves unrelated paths/metadata, and records the new owner.
        const PREVIOUS: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
        const UNRELATED: &str = r"\\?\Volume{CCCCCCCC-CCCC-CCCC-CCCC-CCCCCCCCCCCC}\";
        const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
        let folder = PathBuf::from(r"C:\UsbPool\member");
        let mut cfg = GuiConfig::default();

        let previous = cfg.record(PREVIOUS, Some('R'), "Previous");
        previous.last_pool_id = Some("previous-pool".into());
        previous.last_member_id = Some(7);
        previous.managed_mount_path = Some(PathBuf::from("c:/usbpool/member/"));
        let unrelated = cfg.record(UNRELATED, Some('S'), "Unrelated");
        unrelated.managed_mount_path = Some(PathBuf::from(r"C:\UsbPool\other"));

        record_managed_mount(&mut cfg, TARGET, Some('T'), "New", &folder);

        let previous = cfg.volume_record(PREVIOUS).unwrap();
        assert_eq!(previous.managed_mount_path, None);
        assert_eq!(previous.original_drive_letter, Some('R'));
        assert_eq!(previous.last_pool_id.as_deref(), Some("previous-pool"));
        assert_eq!(previous.last_member_id, Some(7));
        assert_eq!(
            cfg.volume_record(UNRELATED).unwrap().managed_mount_path.as_deref(),
            Some(Path::new(r"C:\UsbPool\other"))
        );
        assert_eq!(
            cfg.volume_record(TARGET).unwrap().managed_mount_path.as_deref(),
            Some(folder.as_path())
        );
    }

    #[test]
    fn raid0_allows_members_on_the_same_disk() {
        assert!(validate_member_disks(RaidMode::Raid0, [Some(3), Some(3)]).is_ok());
    }

    #[test]
    fn raid5_rejects_members_on_the_same_disk() {
        assert!(validate_member_disks(RaidMode::Raid5, [Some(3), Some(8), None]).is_ok());
        assert!(validate_member_disks(RaidMode::Raid5, [Some(3), None, Some(3)]).is_err());
    }

    fn make_local_metadata(temp: &Path, meta_dir: &Path, name: &str, members: usize) -> PoolManifest {
        let roots: Vec<_> = (0..members)
            .map(|index| {
                temp.join(format!(
                    "{}-member-{index}",
                    meta_dir.file_name().unwrap().to_string_lossy()
                ))
            })
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                pool_name: name.into(),
                meta_dir: Some(meta_dir.to_path_buf()),
                payload_mask: false,
                ..PoolInitOptions::default()
            },
        )
        .unwrap()
    }

    fn synthetic_scanned_pool(
        pool_id: &str,
        name: &str,
        meta_dir: PathBuf,
        expected_member_ids: Option<Vec<u32>>,
        missing_member_ids: Vec<u32>,
        found_member: bool,
    ) -> ScannedPool {
        ScannedPool {
            format_version: usbpool_core::config::FORMAT_VERSION,
            pool_id: pool_id.into(),
            pool_name: name.into(),
            meta_dir,
            found_members: if found_member {
                vec![usbpool_core::ScannedMember {
                    member_id: 0,
                    root: PathBuf::from("synthetic-member-root"),
                    volume_name: Some("synthetic-volume".into()),
                    total_bytes: 100,
                    free_bytes: 50,
                }]
            } else {
                Vec::new()
            },
            expected_member_ids,
            missing_member_ids,
            removing_member_ids: Vec::new(),
        }
    }

    fn registered_pool_at(pool_id: &str, meta_dir: &Path) -> RegisteredPool {
        let mut pool = auto_mount_pool(pool_id, false);
        pool.meta_dir = meta_dir.to_path_buf();
        pool
    }

    fn scan_row<'a>(rows: &'a [Value], name: &str) -> &'a Value {
        rows.iter()
            .find(|row| row["name"] == name)
            .unwrap_or_else(|| panic!("scan result {name:?} not found: {rows:?}"))
    }

    #[test]
    fn scan_pool_storage_merges_orphans_and_damaged_dirs_and_deduplicates_usb_results() {
        // GUI scans combine synthetic USB discoveries with real direct-child storage candidates.
        // Every path below lives in this test's temporary directory; this never enumerates USB.
        let temp = tempfile::tempdir().unwrap();
        let pool_root = temp.path().join("pool-root");
        fs::create_dir_all(&pool_root).unwrap();

        let same_path = pool_root.join("same-path");
        fs::create_dir_all(&same_path).unwrap();
        let offline_path = pool_root.join("offline");
        let offline = make_local_metadata(temp.path(), &offline_path, "Offline pool", 2);
        let registered_path = pool_root.join("registered-offline");
        let registered = make_local_metadata(temp.path(), &registered_path, "Registered pool", 1);
        let duplicate_id_path = pool_root.join("duplicate-id");
        let duplicate_id = make_local_metadata(temp.path(), &duplicate_id_path, "Duplicate ID", 1);
        let damaged_path = pool_root.join("damaged");
        fs::create_dir_all(&damaged_path).unwrap();
        fs::write(damaged_path.join("meta.db"), b"not a metadata database").unwrap();

        let mut config = GuiConfig::default();
        config.pool_root = pool_root.clone();
        config.pools.push(registered_pool_at("usb-path-id", &same_path));
        config.pools.push(registered_pool_at(&registered.pool_id, &registered_path));

        let usb_path_result = synthetic_scanned_pool(
            "usb-path-id",
            "USB path result",
            same_path.join("."),
            Some(vec![0]),
            Vec::new(),
            true,
        );
        let usb_id_result = synthetic_scanned_pool(
            &duplicate_id.pool_id,
            "USB ID result",
            temp.path().join("usb-meta-for-duplicate-id"),
            Some(vec![0]),
            Vec::new(),
            true,
        );

        let rows = scan_pool_storage(&config, vec![usb_path_result, usb_id_result]).unwrap();

        assert_eq!(rows.len(), 5);
        let usb_row = scan_row(&rows, "USB path result");
        assert_eq!(usb_row["registered"], true);
        assert_eq!(usb_row["deletable"], false);
        assert_eq!(usb_row["found_count"], 1);

        let offline_row = scan_row(&rows, "Offline pool");
        assert_eq!(offline_row["pool_id"], offline.pool_id);
        assert_eq!(offline_row["metadata_available"], true);
        assert_eq!(offline_row["expected_count"], 2);
        assert_eq!(offline_row["missing_ids"], json!([0, 1]));
        assert_eq!(offline_row["registered"], false);
        assert_eq!(offline_row["deletable"], true);
        assert_eq!(offline_row["meta_dir_exists"], true);
        assert!(offline_row["storage_bytes"].as_u64().unwrap() > 0);

        let registered_row = scan_row(&rows, "Registered pool");
        assert_eq!(registered_row["registered"], true);
        assert_eq!(registered_row["deletable"], false);

        let damaged_row = scan_row(&rows, "damaged");
        assert_eq!(damaged_row["metadata_available"], false);
        assert_eq!(damaged_row["expected_count"], Value::Null);
        assert_eq!(damaged_row["meta_dir_exists"], true);
        assert_eq!(damaged_row["deletable"], true);

        assert!(!rows.iter().any(|row| row["meta_dir"] == json!(duplicate_id_path)));
        assert!(!rows.iter().any(|row| row["meta_dir"] == json!(same_path)));
    }

    #[test]
    fn validate_deletable_meta_dir_requires_a_direct_child_and_protects_registered_storage() {
        // Deletion is limited to real immediate children of the configured root, except for a
        // matching registered legacy location that has an actual meta.db file.
        let temp = tempfile::tempdir().unwrap();
        let pool_root = temp.path().join("pool-root");
        fs::create_dir_all(&pool_root).unwrap();
        let direct = pool_root.join("direct");
        fs::create_dir_all(&direct).unwrap();
        let nested = pool_root.join("nested").join("child");
        fs::create_dir_all(&nested).unwrap();
        let outside = temp.path().join("outside");
        fs::create_dir_all(&outside).unwrap();

        let mut config = GuiConfig::default();
        config.pool_root = pool_root.clone();
        assert!(validate_deletable_meta_dir(&config, &pool_root, None).is_err());
        assert!(validate_deletable_meta_dir(&config, &direct, None).is_ok());
        assert!(validate_deletable_meta_dir(&config, &nested, None).is_err());
        assert!(validate_deletable_meta_dir(&config, &outside, None).is_err());

        let registered_path = pool_root.join("registered");
        let registered = make_local_metadata(temp.path(), &registered_path, "Registered", 1);
        config
            .pools
            .push(registered_pool_at(&registered.pool_id, &registered_path));
        assert!(validate_deletable_meta_dir(&config, &registered_path, None).is_err());
        assert_eq!(
            validate_deletable_meta_dir(&config, &registered_path, Some(&registered.pool_id))
                .unwrap(),
            fs::canonicalize(&registered_path).unwrap()
        );

        let overlap = pool_root.join("overlap");
        let overlapping_registration = overlap.join("registered-child");
        fs::create_dir_all(&overlapping_registration).unwrap();
        config.pools.push(registered_pool_at("nested-registration", &overlapping_registration));
        assert!(validate_deletable_meta_dir(&config, &overlap, None).is_err());

        let legacy_path = temp.path().join("previous-pool-root").join("legacy-meta");
        let legacy = make_local_metadata(temp.path(), &legacy_path, "Legacy", 1);
        config
            .pools
            .push(registered_pool_at(&legacy.pool_id, &legacy_path));
        assert!(validate_deletable_meta_dir(&config, &legacy_path, None).is_err());
        assert!(validate_deletable_meta_dir(
            &config,
            &legacy_path,
            Some(&legacy.pool_id)
        )
        .is_ok());
    }

    #[test]
    fn scan_and_delete_validation_ignore_directory_junctions() {
        // A Windows junction is a reparse point even though metadata reports it as a directory.
        // mklink /J needs no symlink privilege and both endpoints are private to this tempdir.
        let temp = tempfile::tempdir().unwrap();
        let pool_root = temp.path().join("pool-root");
        let target = temp.path().join("target");
        fs::create_dir_all(&pool_root).unwrap();
        fs::create_dir_all(&target).unwrap();
        let junction = pool_root.join("junction");
        let status = std::process::Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$ErrorActionPreference = 'Stop'; New-Item -ItemType Junction -Path $env:WINUSBPOOL_TEST_JUNCTION_PATH -Target $env:WINUSBPOOL_TEST_JUNCTION_TARGET | Out-Null",
            ])
            .env("WINUSBPOOL_TEST_JUNCTION_PATH", &junction)
            .env("WINUSBPOOL_TEST_JUNCTION_TARGET", &target)
            .status()
            .unwrap();
        assert!(status.success(), "failed to create a temporary test junction");

        let mut config = GuiConfig::default();
        config.pool_root = pool_root;
        let rows = scan_pool_storage(&config, Vec::new()).unwrap();

        assert!(rows.is_empty());
        assert!(validate_deletable_meta_dir(&config, &junction, None).is_err());
    }

    fn state_for_registered_pool(
        temp: &Path,
        pool_root: &Path,
        pool: RegisteredPool,
    ) -> AppState {
        let mut config = GuiConfig::default();
        config.pool_root = pool_root.to_path_buf();
        let pool_id = pool.pool_id.clone();
        config.pools.push(pool);
        let matching = config.record("volume-matching", None, "Matching USB");
        matching.last_pool_id = Some(pool_id);
        matching.last_member_id = Some(4);
        let unrelated = config.record("volume-unrelated", None, "Other USB");
        unrelated.last_pool_id = Some("other-pool".into());
        unrelated.last_member_id = Some(9);
        AppState::new(config, temp.join("state").join("gui-config.json"))
    }

    #[test]
    fn unregister_offline_pool_keeps_storage_and_volume_references_by_default() {
        // Omitted/false deletion options remove only the registration; local metadata and volume
        // history stay available for a later re-registration.
        for delete_local_storage in [None, Some(false)] {
            let temp = tempfile::tempdir().unwrap();
            let pool_root = temp.path().join("pool-root");
            fs::create_dir_all(&pool_root).unwrap();
            let meta_dir = pool_root.join("registered");
            let manifest = make_local_metadata(temp.path(), &meta_dir, "Registered", 1);
            let state = state_for_registered_pool(
                temp.path(),
                &pool_root,
                registered_pool_at(&manifest.pool_id, &meta_dir),
            );

            let outcome =
                unregister_offline_pool(&state, &manifest.pool_id, delete_local_storage).unwrap();

            assert_eq!(outcome, LocalStorageOutcome::Kept);
            assert!(meta_dir.is_dir());
            let config = state.config();
            assert!(config.pools.is_empty());
            let matching = config.volume_record("volume-matching").unwrap();
            assert_eq!(matching.last_pool_id.as_deref(), Some(manifest.pool_id.as_str()));
            assert_eq!(matching.last_member_id, Some(4));
        }
    }

    #[test]
    fn unregister_offline_pool_deletes_storage_and_only_matching_volume_references() {
        // Explicit deletion removes this pool's local directory and clears only references to its
        // ID, preserving unrelated volume registry data.
        let temp = tempfile::tempdir().unwrap();
        let pool_root = temp.path().join("pool-root");
        fs::create_dir_all(&pool_root).unwrap();
        let meta_dir = pool_root.join("registered");
        let manifest = make_local_metadata(temp.path(), &meta_dir, "Registered", 1);
        let state = state_for_registered_pool(
            temp.path(),
            &pool_root,
            registered_pool_at(&manifest.pool_id, &meta_dir),
        );

        let outcome = unregister_offline_pool(&state, &manifest.pool_id, Some(true)).unwrap();

        assert_eq!(outcome, LocalStorageOutcome::Deleted);
        assert!(!meta_dir.exists());
        let config = state.config();
        assert!(config.pools.is_empty());
        let matching = config.volume_record("volume-matching").unwrap();
        assert_eq!(matching.last_pool_id, None);
        assert_eq!(matching.last_member_id, None);
        let unrelated = config.volume_record("volume-unrelated").unwrap();
        assert_eq!(unrelated.last_pool_id.as_deref(), Some("other-pool"));
        assert_eq!(unrelated.last_member_id, Some(9));
    }

    #[test]
    fn unregister_offline_pool_allows_already_absent_storage() {
        // A missing local directory is an ordinary cleanup state and still completes unregister.
        let temp = tempfile::tempdir().unwrap();
        let pool_root = temp.path().join("pool-root");
        fs::create_dir_all(&pool_root).unwrap();
        let meta_dir = pool_root.join("already-absent");
        let manifest = make_local_metadata(temp.path(), &meta_dir, "Absent", 1);
        fs::remove_dir_all(&meta_dir).unwrap();
        let state = state_for_registered_pool(
            temp.path(),
            &pool_root,
            registered_pool_at(&manifest.pool_id, &meta_dir),
        );

        let outcome = unregister_offline_pool(&state, &manifest.pool_id, Some(true)).unwrap();

        assert_eq!(outcome, LocalStorageOutcome::Absent);
        assert!(state.config().pools.is_empty());
        let matching = state.config().volume_record("volume-matching").unwrap().clone();
        assert_eq!(matching.last_pool_id, None);
        assert_eq!(matching.last_member_id, None);
    }
}
