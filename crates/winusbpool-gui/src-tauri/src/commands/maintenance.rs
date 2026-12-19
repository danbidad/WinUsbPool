use super::config::mount_root;
use super::errors::{format_pool_error, pool_fault_message, pool_member_labels};
use super::generic_pool_fault;
use super::pools::{dos_path, ensure_unassigned_members, offline, roots};
use super::volume_ops::{
    execute_members, folder_name, folder_target, prepare_format, restore, reviewed_volume,
    storage_paths, MemberInput, NewMember,
};
use super::volumes::{volume, volume_assignment_changed};
use super::{background, background_logged, changed, require_unexpired};
use crate::{
    fallible, i18n::is_ko, i18n::t, log::log, log::Level, state::AppState, state::Job,
    state::RecoverLock, state::SpaceSnapshot, Result,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{fs, io, path::Path, path::PathBuf, sync::Arc};
use tauri::{AppHandle, Manager};
use usbpool_core::{PoolEngine, TransferProgress};
use usbpool_win::volumes;
use uuid::Uuid;

#[tauri::command]
pub async fn get_pool_detail(app: AppHandle, pool_id: String) -> Result<Value> {
    background("get_pool_detail", move || {
        let state = app.state::<AppState>();
        pool_detail_for_state(&state, &pool_id)
    })
    .await
}

pub(super) fn pool_detail_for_state(state: &AppState, pool_id: &str) -> Result<Value> {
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
    let raid_mode = active
        .as_ref()
        .map(|(engine, _)| engine.manifest().raid_mode)
        .or(pool.raid_mode);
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
                Err(error) => fallback = Some(error),
            }
        }
        let faulted = engine.is_faulted();
        detail["faulted"] = json!(faulted);
        if faulted {
            detail["error"] = json!(pool_fault_message(
                engine.last_fault().as_ref(),
                fallback.as_ref(),
                &generic_pool_fault(),
                &labels,
            ));
        } else if let Some(error) = fallback {
            detail["error"] = json!(format_pool_error(&error, &labels));
        }
    } else if !draining && !mounting {
        if pool
            .meta_dir
            .join(usbpool_core::v5::MAINTENANCE_JOURNAL)
            .is_file()
        {
            detail["format_version"] = json!(5);
            detail["maintenance_pending"] = json!(true);
            return Ok(detail);
        }
        let db = pool.meta_dir.join("commit-v5.db");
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
        let inspection =
            roots(&pool).and_then(|r| PoolEngine::inspect_with_meta(&r, Some(&pool.meta_dir)));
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
                    detail["error"] = json!(format_pool_error(&error, &labels));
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
            let roots = fallible(roots(&pool))?;
            let info = fallible(PoolEngine::inspect_with_meta(&roots, Some(&pool.meta_dir)))?;
            if info.manifest.pool_id != pool.pool_id {
                return Err(t(
                    "대상 풀 또는 저장 형식이 바뀌었습니다.",
                    "The selected pool or format changed.",
                )
                .into_owned());
            }
            let cfg = state.config();
            let root = mount_root(&cfg.mount_root)?;
            let v = volume(&req.member.volume_guid)?;
            ensure_unassigned_members(std::slice::from_ref(&v))?;
            // Check capacity and physical device identity before formatting.
            let candidate = PathBuf::from(&v.volume_guid).join(".usbpool");
            let report = match req.replace_id {
                Some(id) => fallible(PoolEngine::preflight_replace_member(
                    &pool.meta_dir,
                    &roots,
                    usbpool_core::MemberTarget::Id(id),
                    &candidate,
                ))?,
                None => fallible(PoolEngine::preflight_v5_add(
                    &pool.meta_dir,
                    &roots,
                    &candidate,
                ))?,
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
            let progress = |p| {
                transfer(
                    &app,
                    &job,
                    &t(
                        "새 멤버 구성으로 다시 쓰는 중",
                        "Rewriting the pool for the new members",
                    ),
                    p,
                )
            };
            let id = if let Some(id) = req.replace_id {
                fallible(PoolEngine::replace_member_cancellable(
                    &pool.meta_dir,
                    &roots,
                    usbpool_core::MemberTarget::Id(id),
                    &new_root,
                    false,
                    &job.cancel,
                    progress,
                ))?;
                id
            } else {
                fallible(PoolEngine::add_v5_member_cancellable(
                    &pool.meta_dir,
                    &roots,
                    &new_root,
                    false,
                    &job.cancel,
                    progress,
                ))?
            };
            state.update_config(|cfg| {
                if req.replace_id.is_some() {
                    for prior in cfg.volume_registry.values_mut() {
                        if prior.last_pool_id.as_ref() == Some(&req.pool_id)
                            && prior.last_member_id == Some(id)
                        {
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
            let roots = fallible(roots(&pool))?;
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
                &fallible(roots(&pool))?,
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
        fallible(PoolEngine::v5_maintenance_participants(
            &pool.meta_dir,
            &pool_id,
        ))
    })
    .await
}

#[tauri::command]
pub async fn resume_pool_maintenance(
    app: AppHandle,
    pool_id: String,
    roots: Vec<PathBuf>,
) -> Result<()> {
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
            let current = fallible(PoolEngine::v5_maintenance_participants(
                &pool.meta_dir,
                &pool_id,
            ))?;
            if roots != current {
                return Err(t(
                    "유지보수 대상이 변경됐어요. 목록을 다시 확인해 주세요.",
                    "The maintenance participants changed. Review the list again.",
                )
                .into_owned());
            }
            fallible(PoolEngine::resume_v5_maintenance(&pool.meta_dir, &roots))?;
            changed(&app);
            Ok(())
        },
    )
    .await
}
