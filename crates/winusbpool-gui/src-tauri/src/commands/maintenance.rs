use super::errors::{
    describe_engine_error, describe_member, format_pool_error, pool_fault_message,
    pool_member_labels,
};
use super::mount::open_registered_engine;
use super::pools::{ensure_unassigned_members, offline, roots, validate_member_disks};
use super::volume_ops::storage_paths;
use super::volumes::{usb, volume};
use super::{
    background, background_logged, changed, generic_pool_fault, member_error, require_unexpired,
};
use crate::{
    fallible,
    i18n::t,
    state::{AppState, RecoverLock, SpaceSnapshot},
    Result,
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, sync::Arc};
use tauri::{AppHandle, Manager};
use usbpool_core::{
    PoolEngine, PoolError, PoolOpenOptions, RaidMode, ResyncReport, FORMAT_VERSION_V6,
};
use usbpool_win::volumes::{self, VolumeInfo};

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
    let active = state.mounts.lock_recover().get(pool_id).map(|m| {
        (
            Arc::clone(&m.engine),
            Arc::clone(&m.member_labels),
            m.cache_mode,
        )
    });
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
    let mut detail = json!({ "pool": pool, "status": status, "space": null, "format_version": FORMAT_VERSION_V6 });
    let raid_mode = active
        .as_ref()
        .map(|(engine, _, _)| engine.metadata().raid_mode)
        .or(pool.raid_mode);
    if let Some(mode) = raid_mode {
        detail["raid_mode"] = json!(mode);
    }
    if let Some((engine, labels, cache_mode)) = active {
        detail["active_cache_mode"] = json!(cache_mode);
        update_engine_detail(&mut detail, &engine);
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
        if let Some(percent) = pool.reserve_percent {
            detail["reserve_percent"] = json!(percent);
        }
        let db = pool.meta_dir.join(usbpool_core::v6::meta_db::META_DB_FILE);
        let metadata_missing = !db.is_file();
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
        let inspection = roots(&pool).and_then(|roots| {
            PoolEngine::open_degraded(
                &roots,
                PoolOpenOptions {
                    meta_dir_override: Some(pool.meta_dir.clone()),
                    reserve_percent_override: pool.reserve_percent,
                    ..Default::default()
                }
                .with_read_only(true),
            )
        });
        match inspection {
            Ok(engine) => {
                update_engine_detail(&mut detail, &engine);
                let space = engine.volume_space();
                let close = engine.shutdown_with_mode(false);
                match space.and_then(|space| close.map(|()| space)) {
                    Ok(space) => detail["space"] = json!(SpaceSnapshot::from(space)),
                    Err(error) => {
                        let labels = pool_member_labels(
                            &pool,
                            &state.config(),
                            &[],
                            &engine.member_roots_with_ids(),
                        );
                        detail["error"] = json!(format_pool_error(&error, &labels));
                    }
                }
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

fn update_engine_detail(detail: &mut Value, engine: &PoolEngine) {
    let metadata = engine.metadata();
    let stats = engine.stats();
    detail["member_ids"] = json!(metadata.member_ids);
    detail["missing_member_ids"] = json!(engine.missing_members());
    let member_statuses = engine.member_statuses();
    let stale_member_ids: Vec<u32> = member_statuses
        .iter()
        .filter(|s| s.connected && s.stale)
        .map(|s| s.member_id)
        .collect();
    let offline_member_ids: Vec<u32> = member_statuses
        .iter()
        .filter(|s| !s.connected)
        .map(|s| s.member_id)
        .collect();
    detail["member_statuses"] = json!(member_statuses);
    detail["stale_member_ids"] = json!(stale_member_ids);
    detail["offline_member_ids"] = json!(offline_member_ids);
    detail["raid_mode"] = json!(metadata.raid_mode);
    detail["reserve_percent"] = json!(engine.reserve_percent());
    if let Ok(live_metadata) = engine.live_metadata() {
        detail["pool_gen"] = json!(live_metadata.pool_gen);
    }
    detail["slabs_large"] = json!(stats.slabs_large);
    detail["slabs_small"] = json!(stats.slabs_small);
    detail["large_used_bytes"] = json!(stats.large_used_bytes);
    detail["small_used_bytes"] = json!(stats.small_used_bytes);
    detail["dirty_write_intent_rows"] = json!(stats.dirty_write_intent_rows);
}

async fn maintain<T: Send + 'static>(
    app: AppHandle,
    pool_id: String,
    job_id: String,
    command: &'static str,
    phase: std::borrow::Cow<'static, str>,
    operation: impl FnOnce(&AppState, &PoolEngine, &[VolumeInfo], &mut BTreeMap<u32, String>) -> Result<T>
        + Send
        + 'static,
) -> Result<T> {
    require_unexpired()?;
    let success = match command {
        "resync_pool_members" | "replace_pool_member" => {
            t("복구 결과를 받았어요.", "Recovery result received.")
        }
        _ => t("풀 유지보수를 완료했어요.", "Pool maintenance completed."),
    };
    background_logged(
        app.clone(),
        command,
        [
            phase.clone(),
            success,
            t("풀 유지보수 실패", "Pool maintenance failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &pool_id)?;
            let job = state.job(job_id)?;
            let config = state.config();
            let inventory = volumes::list_volumes(true).unwrap_or_default();
            let mut labels = pool_member_labels(&pool, &config, &inventory, &[]);
            let member_roots = roots(&pool).map_err(|error| format_pool_error(&error, &labels))?;
            let engine =
                open_registered_engine(&pool, &member_roots, &config, &inventory, true, false)
                    .map_err(|error| match error {
                        usbpool_app::AppError::Pool(error) => format_pool_error(&error, &labels),
                        error => error.to_string(),
                    })?
                    .0;
            if engine.metadata().pool_id != pool_id {
                return Err(format_pool_error(
                    &PoolError::MemberMismatch(pool_id),
                    &labels,
                ));
            }
            labels =
                pool_member_labels(&pool, &config, &inventory, &engine.member_roots_with_ids());
            engine.set_io_flight_member_labels(labels.clone());
            job.check()?;
            job.progress(&app, &phase, 0, 0, false);
            let result = operation(&state, &engine, &inventory, &mut labels);
            let close = engine
                .shutdown_with_mode(false)
                .map_err(|error| describe_engine_error(&error, &engine, &labels));
            changed(&app);
            result.and_then(|value| close.map(|()| value))
        },
    )
    .await
}

#[tauri::command]
pub async fn compact_pool_slabs(
    app: AppHandle,
    pool_id: String,
    job_id: String,
    threshold_pct: Option<u8>,
) -> Result<u64> {
    let threshold = threshold_pct.unwrap_or(30);
    if threshold > 100 {
        return Err(t(
            "점유율은 0~100%여야 해요.",
            "Occupancy must be between 0% and 100%.",
        )
        .into_owned());
    }
    maintain(
        app,
        pool_id,
        job_id,
        "compact_pool_slabs",
        t("슬랩 공간 회수", "Reclaiming slab space"),
        move |_, engine, _, labels| {
            engine
                .compact_slabs(threshold)
                .map_err(|error| describe_engine_error(&error, engine, labels))
        },
    )
    .await
}

#[tauri::command]
pub async fn resync_pool_members(
    app: AppHandle,
    pool_id: String,
    job_id: String,
) -> Result<ResyncReport> {
    maintain(
        app,
        pool_id,
        job_id,
        "resync_pool_members",
        t("멤버 재동기화", "Resyncing members"),
        |state, engine, _, labels| {
            let pool = state.pool(&engine.metadata().pool_id)?;
            let attached = roots(&pool).map_err(|error| format_pool_error(&error, labels))?;
            engine
                .resync_members_report(&attached)
                .map_err(|error| describe_engine_error(&error, engine, labels))
        },
    )
    .await
}

#[tauri::command]
pub async fn replace_pool_member(
    app: AppHandle,
    pool_id: String,
    job_id: String,
    member_id: u32,
    volume_guid: String,
) -> Result<ResyncReport> {
    maintain(
        app,
        pool_id,
        job_id,
        "replace_pool_member",
        t("멤버 복구", "Rebuilding member"),
        move |state, engine, inventory, labels| {
            let replacement = volume(&volume_guid).map_err(|error| {
                let label = describe_member(Some(member_id), None, "", None, Some(&volume_guid));
                member_error(&label, error)
            })?;
            let root = Path::new(&replacement.volume_guid).join(".usbpool");
            let label = describe_member(
                Some(member_id),
                Some(&replacement),
                "",
                Some(&root),
                Some(&volume_guid),
            );
            let mut replace = || -> Result<ResyncReport> {
                if engine.metadata().raid_mode != RaidMode::Raid5
                    || !engine.missing_members().contains(&member_id)
                {
                    return Err(t(
                        "누락된 RAID 5 멤버만 교체할 수 있어요.",
                        "Select a missing RAID 5 member.",
                    )
                    .into_owned());
                }
                fallible(replacement.ensure_mutable())?;
                ensure_unassigned_members(std::slice::from_ref(&replacement))?;
                if !usb(&replacement)
                    || !replacement.filesystem.eq_ignore_ascii_case("NTFS")
                    || fallible(root.try_exists())?
                {
                    return Err(t(
                        "풀 저장소가 없는 NTFS USB 볼륨을 선택해 주세요.",
                        "Select an NTFS USB volume without pool storage.",
                    )
                    .into_owned());
                }
                let pool_id = &engine.metadata().pool_id;
                let peers = inventory
                    .iter()
                    .filter(|volume| {
                        volume
                            .pool_membership
                            .as_ref()
                            .is_some_and(|member| member.pool_id == *pool_id)
                    })
                    .collect::<Vec<_>>();
                if peers.len() != engine.metadata().member_ids.len() - 1 {
                    return Err(t(
                        "현재 멤버의 물리 디스크를 확인할 수 없어요.",
                        "Could not verify the physical disks of the current members.",
                    )
                    .into_owned());
                }
                validate_member_disks(
                    RaidMode::Raid5,
                    peers
                        .iter()
                        .map(|v| v.disk_number)
                        .chain([replacement.disk_number]),
                )?;
                fallible(volumes::ensure_storage_paths_outside(
                    std::slice::from_ref(&replacement),
                    &storage_paths(&state.config()),
                ))?;
                labels.insert(member_id, label.clone());
                engine.set_io_flight_member_labels(labels.clone());
                let report = engine
                    .rebuild_replaced_member_report(member_id, &root)
                    .map_err(|error| describe_engine_error(&error, engine, labels))?;
                if !report.complete {
                    return Ok(report);
                }
                state.update_config(|cfg| {
                    for record in cfg.volume_registry.values_mut().filter(|record| {
                        record.last_pool_id.as_deref() == Some(pool_id.as_str())
                            && record.last_member_id == Some(member_id)
                    }) {
                        record.last_pool_id = None;
                        record.last_member_id = None;
                    }
                    let record = cfg.record(
                        &replacement.volume_guid,
                        replacement.drive_letter,
                        &replacement.label,
                    );
                    record.last_pool_id = Some(pool_id.clone());
                    record.last_member_id = Some(member_id);
                })?;
                Ok(report)
            };
            replace().map_err(|error| {
                if error.contains(&label) {
                    error
                } else {
                    member_error(&label, error)
                }
            })
        },
    )
    .await
}

#[tauri::command]
pub async fn backup_pool_metadata(app: AppHandle, pool_id: String, job_id: String) -> Result<()> {
    maintain(
        app,
        pool_id,
        job_id,
        "backup_pool_metadata",
        t("메타데이터 스냅샷 저장", "Saving metadata snapshot"),
        |_, engine, _, labels| {
            engine
                .backup_metadata_snapshot()
                .map_err(|error| describe_engine_error(&error, engine, labels))
        },
    )
    .await
}
