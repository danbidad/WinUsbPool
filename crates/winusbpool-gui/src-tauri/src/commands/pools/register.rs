use super::super::config::drive_point;
use super::super::errors::{describe_member, format_pool_error};
use super::super::volume_ops::storage_paths;
use super::super::volumes::{reset_assignment_source, usb};
use super::super::{background_logged, changed, member_error, require_unexpired};
use super::storage::{
    contains_storage_path, normalized_storage_path, same_storage_path, validate_deletable_meta_dir,
};
use super::{offline, require_v6_format};
use crate::config::{default_ram_cache_mb, GuiConfig, MountMode, RegisteredPool, MIB};
use crate::i18n::{is_ko, t};
use crate::log::{log, Level};
use crate::state::AppState;
use crate::{fallible, Result};
use std::path::{Path, PathBuf};
use std::{fs, io};
use tauri::{AppHandle, Manager};
use usbpool_core::{PoolEngine, PoolMetadata};
use usbpool_win::volumes;
use uuid::Uuid;

pub(in crate::commands) fn registration(
    m: &PoolMetadata,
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
        reserve_percent: Some(m.reserve_percent),
        cache_mode: m.cache_mode,
        ram_cache_mb,
        cache_mb,
        compression: m.compression,
        pending_compression: None,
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
            require_v6_format(scanned.format_version)?;
            let member_roots: Vec<_> = scanned
                .found_members
                .iter()
                .map(|member| member.root.clone())
                .collect();
            let inventory = volumes::list_volumes(true).unwrap_or_default();
            let metadata = PoolEngine::inspect_with_meta(&member_roots, Some(&scanned.meta_dir))
                .map_err(|error| {
                    let labels = scanned
                        .found_members
                        .iter()
                        .map(|member| {
                            let guid = member.volume_name.as_deref();
                            let volume = guid.and_then(|guid| {
                                inventory
                                    .iter()
                                    .find(|v| v.volume_guid.eq_ignore_ascii_case(guid))
                            });
                            (
                                member.member_id,
                                describe_member(
                                    Some(member.member_id),
                                    volume,
                                    "",
                                    Some(&member.root),
                                    guid,
                                ),
                            )
                        })
                        .collect();
                    format_pool_error(&error, &labels)
                })?
                .metadata;
            if metadata.pool_id != pool_id {
                return Err(t(
                    "풀 정보가 스캔 이후에 변경됐어요.",
                    "Pool details changed since the scan.",
                )
                .into_owned());
            }
            require_v6_format(metadata.format_version)?;
            ensure_new_registration(&config, &metadata.pool_id, Some(&metadata.meta_dir))?;
            let mount_point = drive_point(&config, drive_letter)?;
            let pool = registration(&metadata, mount_point, auto_mount, MountMode::Disk);
            state.update_config(|cfg| {
                for member in scanned.found_members {
                    if let Some(guid) = member.volume_name {
                        let record = cfg
                            .volume_registry
                            .entry(guid.to_ascii_lowercase())
                            .or_default();
                        if let Some(volume) = inventory.iter().find(|v| {
                            v.volume_guid.eq_ignore_ascii_case(&guid) && !v.label.trim().is_empty()
                        }) {
                            record.last_label = volume.label.clone();
                        }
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

pub(in crate::commands) fn ensure_new_registration(
    config: &GuiConfig,
    pool_id: &str,
    meta_dir: Option<&Path>,
) -> Result<()> {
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
                LocalStorageOutcome::Kept => t(
                    "로컬 풀 저장소를 유지했어요.",
                    "Local pool storage was kept.",
                ),
                LocalStorageOutcome::Absent => t(
                    "삭제할 로컬 풀 저장소가 없어요.",
                    "Local pool storage was already absent.",
                ),
                LocalStorageOutcome::Deleted => t(
                    "로컬 풀 저장소를 삭제했어요.",
                    "Local pool storage was deleted.",
                ),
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
pub(in crate::commands) enum LocalStorageOutcome {
    Kept,
    Absent,
    Deleted,
}

pub(in crate::commands) fn unregister_offline_pool(
    state: &AppState,
    pool_id: &str,
    delete_local_storage: Option<bool>,
) -> Result<LocalStorageOutcome> {
    let pool = offline(state, pool_id)?;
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

pub(super) fn clear_volume_pool_references(cfg: &mut GuiConfig, pool_id: &str) {
    for record in cfg.volume_registry.values_mut() {
        if record.last_pool_id.as_deref() == Some(pool_id) {
            record.last_pool_id = None;
            record.last_member_id = None;
        }
    }
}

pub(super) fn release_connected_pool_volumes(app: &AppHandle, state: &AppState, pool_id: &str) {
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
            root.join(format!("{archive_name}.bin"))
        };
        match fs::rename(&source, &archive) {
            Ok(()) => released += 1,
            Err(error) => {
                failed += 1;
                let device = describe_member(
                    Some(membership.member_id),
                    Some(&v),
                    "",
                    Some(&path),
                    Some(&v.volume_guid),
                );
                log(app, Level::Warn, member_error(&device, error.to_string()));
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
