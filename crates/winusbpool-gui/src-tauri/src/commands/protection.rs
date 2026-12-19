use super::mount::{drain_mount, mount_locked_with_notify};
use super::pools::dos_path;
use super::volume_ops::admin;
use super::{background, background_logged, changed, require_unexpired};
use crate::{
    config::GuiConfig, config::RegisteredPool, fallible, i18n::t, log::log, log::Level,
    state::AppState, state::RecoverLock, Result,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap, collections::BTreeSet, collections::HashMap, path::Path, path::PathBuf,
    thread, time::Duration,
};
use tauri::{AppHandle, Manager};
use usbpool_win::{
    admin::AdminOp, admin::AdminOpResult, chkdsk::inspect_volume_health,
    chkdsk::normalize_volume_guid, protection::ProtectionStatus, volumes,
};

pub(super) fn normalize_protection_key(path: &Path) -> String {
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

fn collect_dirty_member_volumes(
    state: &AppState,
) -> (bool, Option<String>, Vec<DirtyMemberVolume>) {
    let config = state.config();
    let registered: HashMap<&str, &RegisteredPool> = config
        .pools
        .iter()
        .map(|pool| (pool.pool_id.as_str(), pool))
        .collect();
    let registry: HashMap<_, _> = config
        .volume_registry
        .iter()
        .map(|(guid, record)| (normalize_volume_guid(guid), record))
        .collect();
    let volumes = match volumes::list_volumes(false) {
        Ok(volumes) => volumes,
        Err(error) => return (false, Some(error.to_string()), Vec::new()),
    };
    let candidates: Vec<_> = volumes
        .into_iter()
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
                let label = if record.last_label.is_empty() {
                    &volume.label
                } else {
                    &record.last_label
                };
                (*pool, record.last_member_id?, label.clone())
            };
            Some((volume, pool, member_id, label))
        })
        .collect();
    if candidates.is_empty() {
        return (true, None, Vec::new());
    }
    let guids: Vec<_> = candidates
        .iter()
        .map(|(volume, ..)| volume.volume_guid.clone())
        .collect();
    let health = match inspect_volume_health(&guids) {
        Ok(health) => health,
        Err(error) => return (false, Some(error.to_string()), Vec::new()),
    };
    let mounts = state.mounts.lock_recover();
    let mut dirty: Vec<_> = candidates
        .into_iter()
        .zip(health)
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

pub(super) fn gui_protection_status(
    state: &AppState,
    status: ProtectionStatus,
) -> Result<GuiProtectionStatus> {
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
    let (volume_health_checked, volume_health_error, dirty_volumes) =
        collect_dirty_member_volumes(state);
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
            t(
                "USB 파일시스템 검사·복구를 시작했어요.",
                "Starting USB filesystem repair.",
            ),
            t(
                "USB 파일시스템 검사·복구 작업이 끝났어요.",
                "USB filesystem repair batch finished.",
            ),
            t(
                "USB 파일시스템 검사·복구 작업 실패",
                "USB filesystem repair batch failed",
            ),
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
                let mounted: BTreeMap<_, _> = dirty
                    .iter()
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
                let ops = dirty
                    .iter()
                    .map(|volume| AdminOp::RepairVolumeChkdsk {
                        volume_guid: volume.volume_guid.clone(),
                    })
                    .collect();
                let results = admin(&state, ops).map_err(|error| {
                    changed(&app);
                    if mounted.is_empty() {
                        return error;
                    }
                    let names = mounted
                        .values()
                        .map(|(name, _)| name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    let message = t("언마운트 상태로 남은 풀", "Pools left unmounted");
                    format!("{error} · {message} · {names}")
                })?;
                outcomes = dirty
                    .iter()
                    .zip(results)
                    .map(|(volume, result)| {
                        let (succeeded, repaired, exit_code, error, output_summary) = match result {
                            AdminOpResult::RepairVolumeChkdsk(report) => (
                                report.succeeded,
                                report.repaired,
                                Some(report.exit_code),
                                None,
                                Some(report.output_summary),
                            ),
                            AdminOpResult::Error(error) | AdminOpResult::Skipped(error) => {
                                (false, false, None, Some(error), None)
                            }
                            _ => (
                                false,
                                false,
                                None,
                                Some(
                                    t(
                                        "관리자 헬퍼의 복구 응답을 확인할 수 없어요.",
                                        "Unexpected repair response from the admin helper.",
                                    )
                                    .into_owned(),
                                ),
                                None,
                            ),
                        };
                        let member = t("멤버", "Member");
                        let result = if succeeded {
                            if repaired {
                                t("복구됨", "Repaired")
                            } else {
                                t("오류 없음", "No errors")
                            }
                            .into_owned()
                        } else {
                            error.clone().unwrap_or_else(|| {
                                format!(
                                    "{} (chkdsk {})",
                                    t("복구 실패", "Repair failed"),
                                    exit_code.unwrap_or(-1),
                                )
                            })
                        };
                        let level = if succeeded { Level::Info } else { Level::Error };
                        log(
                            &app,
                            level,
                            format!(
                                "{} · {member} #{} · {result}",
                                volume.label,
                                u64::from(volume.member_id) + 1
                            ),
                        );
                        ChkdskVolumeOutcome {
                            volume_guid: volume.volume_guid.clone(),
                            label: volume.label.clone(),
                            pool_name: volume.pool_name.clone(),
                            member_id: volume.member_id,
                            succeeded,
                            repaired,
                            exit_code,
                            error,
                            output_summary,
                        }
                    })
                    .collect();
                thread::sleep(Duration::from_millis(300));
                for (pool_id, (pool_name, was_faulted)) in mounted {
                    let all_succeeded = dirty
                        .iter()
                        .zip(&outcomes)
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
