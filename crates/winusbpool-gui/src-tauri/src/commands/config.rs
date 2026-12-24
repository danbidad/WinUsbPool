use super::{background, is_usage_expired, queue_tray_refresh, require_unexpired, VALID_UNTIL};
use crate::{
    config::GuiConfig, diagnostics, fallible, i18n::current_language, i18n::is_supported_language,
    i18n::resolved_language, i18n::set_language, i18n::t, log::log, log::Level, log::LogEntry,
    state::AppState, state::RecoverLock, tray, Result,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Component, Path, PathBuf, Prefix},
    sync::Arc,
};
use tauri::{AppHandle, Manager, State};
use usbpool_core::PoolEngine;
use usbpool_win::{startup, volumes};

#[tauri::command]
pub fn get_config(state: State<'_, AppState>) -> GuiConfig {
    state.config()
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

#[tauri::command]
pub async fn dump_io_flight(app: AppHandle) -> Result<Vec<crate::state::IoFlightDumpResult>> {
    background("dump_io_flight", move || crate::state::dump_io_flight(&app)).await
}

#[derive(Deserialize)]
pub struct Settings {
    pub(super) pool_root: PathBuf,
    pub(super) mount_root: PathBuf,
    pub(super) backup_root: PathBuf,
    pub(super) theme: String,
    pub(super) language: String,
    pub(super) close_action: String,
    pub(super) launch_on_startup: bool,
    #[serde(default)]
    pub(super) backup_metadata_on_unmount: bool,
    #[serde(default)]
    pub(super) auto_backup_metadata_while_mounted: bool,
    #[serde(default)]
    pub(super) trace_fs_timing: bool,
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

pub(super) fn mount_root(path: &Path) -> Result<PathBuf> {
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
        let engines: Vec<_> = state
            .mounts
            .lock_recover()
            .values()
            .map(|mount| Arc::clone(&mount.engine))
            .collect();
        for engine in engines {
            if let Err(error) =
                engine.set_auto_backup_snapshot(saved.auto_backup_metadata_while_mounted)
            {
                log(&app, Level::Warn, error.to_string());
            }
        }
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
pub async fn set_hub_write_limit(
    app: AppHandle,
    state: State<'_, AppState>,
    hub_id: String,
    max_concurrent: usize,
) -> Result<GuiConfig> {
    require_unexpired()?;
    let hub_id = hub_id.trim().to_ascii_uppercase();
    let error = if hub_id.is_empty() {
        Some(t("USB 허브 ID가 필요해요.", "A USB hub ID is required."))
    } else if !(1..=volumes::HUB_WRITE_LIMIT_MAX).contains(&max_concurrent) {
        Some(t(
            "동시 쓰기 제한은 1~16개 사이로 설정해 주세요.",
            "Concurrent write limit must be between 1 and 16.",
        ))
    } else {
        None
    };
    if let Some(error) = error {
        return diagnostics::command("set_hub_write_limit", Err(error.into_owned()));
    }
    state.ensure_not_exiting()?;
    background("set_hub_write_limit", move || {
        let state = app.state::<AppState>();
        update_hub_config(&state, |config| {
            if config.hub_write_limits.contains_key(&hub_id)
                && config.hub_write_limit(&hub_id) == max_concurrent
            {
                return false;
            }
            config.set_hub_write_limit(&hub_id, Some(max_concurrent));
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
    update_volume_hub_overrides(
        app,
        state,
        vec![volume_guid],
        hub_id,
        "set_volume_hub_override",
    )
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
        .iter()
        .map(|(id, mount)| (id.clone(), Arc::clone(&mount.engine)))
        .collect();
    let inventory = if engines.is_empty() {
        Vec::new()
    } else {
        // Keep the existing configuration and limits if enumeration fails.
        fallible(volumes::list_volumes(true))?
    };
    save_and_apply_hub_config(state, engines, &inventory, update)
}

fn save_and_apply_hub_config(
    state: &AppState,
    engines: Vec<(String, Arc<PoolEngine>)>,
    inventory: &[volumes::VolumeInfo],
    update: impl FnOnce(&mut GuiConfig) -> bool,
) -> Result<GuiConfig> {
    let config = state.update_config_if_changed(update)?;
    let settings = config.hub_settings();
    let mut failures = Vec::new();
    for (id, engine) in engines {
        // Snapshot pending roots before reading engine roots: resync can publish and clear them.
        let pending = state
            .pending_recovery_roots
            .lock_recover()
            .get(&id)
            .cloned();
        let mut roots: BTreeMap<_, _> = engine.member_roots_with_ids().into_iter().collect();
        roots.extend(pending.into_iter().flatten());
        let merged_roots: Vec<_> = roots.into_iter().collect();
        if let Err(error) = usbpool_app::open::apply_hub_topology_for_roots(
            &engine,
            &merged_roots,
            &settings,
            inventory,
        ) {
            let name = config
                .pools
                .iter()
                .find(|pool| pool.pool_id == id)
                .map_or(id.as_str(), |pool| pool.name.as_str());
            failures.push(format!("{name} · Hub policy update failed: {error}"));
        }
    }
    if !failures.is_empty() {
        return Err(failures.join(" / "));
    }
    Ok(config)
}

pub(super) fn save_config_inner(state: &AppState, settings: Settings) -> Result<GuiConfig> {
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
            config.backup_metadata_on_unmount = settings.backup_metadata_on_unmount;
            config.auto_backup_metadata_while_mounted = settings.auto_backup_metadata_while_mounted;
        config.trace_fs_timing = settings.trace_fs_timing;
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
        config.backup_metadata_on_unmount = settings.backup_metadata_on_unmount;
        config.auto_backup_metadata_while_mounted = settings.auto_backup_metadata_while_mounted;
        config.trace_fs_timing = settings.trace_fs_timing;
        config.launch_on_startup = settings.launch_on_startup;
    });
    if startup_changed && saved.is_err() {
        set_startup(previous.launch_on_startup)?;
    }
    saved
}

pub(super) fn available_letters(config: &GuiConfig) -> Vec<char> {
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

pub(super) fn drive_point(config: &GuiConfig, letter: char) -> Result<String> {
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

#[tauri::command]
pub async fn inspect_companion_hubs() -> Result<volumes::CompanionHubDiagnostics> {
    background("inspect_companion_hubs", || {
        Ok(volumes::inspect_companion_hubs())
    })
    .await
}

#[tauri::command]
pub async fn set_recovery_and_hub_settings(
    app: AppHandle,
    hub_power_protection_enabled: bool,
    hub_switch_cooldown_ms: std::collections::BTreeMap<String, u64>,
    hub_flush_on_switch: bool,
    auto_recover_on_reconnect: bool,
) -> Result<GuiConfig> {
    require_unexpired()?;
    background("set_recovery_and_hub_settings", move || {
        let state = app.state::<AppState>();
        let saved = update_hub_config(&state, |config| {
            config.hub_power_protection_enabled = hub_power_protection_enabled;
            config.hub_switch_cooldown_ms = hub_switch_cooldown_ms;
            config.hub_switch_cooldown_ms = config.hub_settings().hub_switch_cooldown_ms;
            config.hub_flush_on_switch = hub_flush_on_switch;
            config.auto_recover_on_reconnect = auto_recover_on_reconnect;
            true
        });
        if let Err(error) = &saved {
            log(&app, Level::Warn, error);
        }
        super::changed(&app);
        saved
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use usbpool_core::{config::InitialHubTopology, CacheMode, PoolInitOptions, PoolOpenOptions};

    #[test]
    fn saved_hub_settings_update_an_open_mount_engine_immediately() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                cache_mode: CacheMode::WriteThrough,
                ..Default::default()
            },
        )
        .unwrap();
        let engine = Arc::new(
            PoolEngine::open_with_options(
                &roots,
                PoolOpenOptions {
                    initial_hub_topology: Some(InitialHubTopology {
                        member_hub_groups: [(0, "OLD-HUB".into())].into(),
                        hub_limits: [("OLD-HUB".into(), 1)].into(),
                        protection_enabled: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let state = AppState::new(GuiConfig::default(), temp.path().join("config.json"));
        let write = |name| {
            let file = engine.create_file(name, 0).unwrap();
            engine
                .write_at(file.id, 0, &vec![0x42; 512 * 1024])
                .unwrap();
            engine.flush_all().unwrap();
            engine.io_flight_snapshot().events
        };
        let before = write("before.bin");
        assert!(before.iter().any(|event| event.hub_id.is_some()));
        let _operation = state.operation.lock_recover();
        let saved = save_and_apply_hub_config(
            &state,
            vec![(engine.metadata().pool_id.clone(), Arc::clone(&engine))],
            &[],
            |config| {
                config.hub_power_protection_enabled = false;
                true
            },
        )
        .unwrap();
        assert!(!saved.hub_power_protection_enabled);
        let last_seq = engine.io_flight_snapshot().events.last().unwrap().seq;
        let after = write("after.bin");
        let mut new_events = after.iter().filter(|event| event.seq > last_seq);
        assert!(new_events.clone().next().is_some());
        assert!(new_events.all(|event| event.hub_id.is_none()));
        engine.shutdown().unwrap();
    }

    #[test]
    fn saved_hub_settings_keep_the_group_for_a_pending_recovery_member() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("present"), temp.path().join("returning")];
        let meta = temp.path().join("meta");
        let identities: BTreeMap<_, _> = roots
            .iter()
            .enumerate()
            .map(|(id, root)| {
                (
                    root.clone(),
                    usbpool_core::MemberDeviceIdentity {
                        volume_id: Some(format!("test-volume-{id}")),
                        physical_disk_id: Some(id as u32),
                        transport: usbpool_core::device_id::StorageTransport::NonUsb,
                    },
                )
            })
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                raid_mode: usbpool_core::RaidMode::Raid5,
                cache_mode: CacheMode::WriteThrough,
                device_identity_overrides: identities.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        let engine = Arc::new(
            PoolEngine::open_degraded(
                &roots[..1],
                PoolOpenOptions {
                    meta_dir_override: Some(meta),
                    device_identity_overrides: identities,
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let returning_id = 1;
        assert!(engine.missing_members().contains(&returning_id));
        assert!(engine
            .member_roots_with_ids()
            .iter()
            .all(|(id, _)| *id != returning_id));

        let volume_guid = roots[1]
            .canonicalize()
            .unwrap()
            .ancestors()
            .find_map(|path| volumes::mount_point_volume_guid(path).ok())
            .unwrap();
        let inventory: [volumes::VolumeInfo; 1] = serde_json::from_value(json!([{
            "volume_guid": volume_guid,
            "mount_folders": [],
            "access_paths": [],
            "label": "test USB volume",
            "filesystem": "NTFS",
            "drive_type": volumes::DriveKind::Removable,
            "bus_type": volumes::BusKind::Usb,
            "product_name": "",
            "total_bytes": 0,
            "free_bytes": 0,
            "has_media": true,
            "is_system_protected": false
        }]))
        .unwrap();
        let state = AppState::new(GuiConfig::default(), temp.path().join("config.json"));
        let id = engine.metadata().pool_id.clone();
        let returning = vec![(returning_id, roots[1].clone())];
        {
            let _operation = state.operation.lock_recover();
            state
                .pending_recovery_roots
                .lock_recover()
                .insert(id.clone(), returning.clone());
            usbpool_app::open::apply_hub_topology_for_roots(
                &engine,
                &returning,
                &state.config().hub_settings(),
                &inventory,
            )
            .unwrap();
        }
        {
            let _operation = state.operation.lock_recover();
            let saved = save_and_apply_hub_config(
                &state,
                vec![(id, Arc::clone(&engine))],
                &inventory,
                |config| {
                    config.hub_flush_on_switch = true;
                    true
                },
            )
            .unwrap();
            assert!(saved.hub_flush_on_switch);
        }
        let report = engine
            .resync_members_incremental(&roots[1..], 64, &AtomicBool::new(false))
            .unwrap();
        assert!(report.complete, "{report:?}");
        let last_seq = engine
            .io_flight_snapshot()
            .events
            .last()
            .map(|event| event.seq);
        let file = engine.create_file("after-recovery.bin", 0).unwrap();
        engine
            .write_at(file.id, 0, &vec![0x42; 512 * 1024])
            .unwrap();
        engine.flush_all().unwrap();
        let snapshot = engine.io_flight_snapshot();
        let mut returning_events = snapshot.events.iter().filter(|event| {
            last_seq.is_none_or(|seq| event.seq > seq) && event.member_id == returning_id as usize
        });
        assert!(returning_events.clone().next().is_some());
        assert!(returning_events.all(|event| event.hub_id.is_some()));
        engine.shutdown().unwrap();
    }
}
