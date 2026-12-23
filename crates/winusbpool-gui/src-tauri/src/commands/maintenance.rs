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
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};
use tauri::{AppHandle, Emitter, Manager};
use usbpool_app::open::apply_hub_topology_for_roots;
use usbpool_core::{
    PoolEngine, PoolError, PoolOpenOptions, RaidMode, ResyncReport, FORMAT_VERSION_V6,
};
use usbpool_win::volumes::{self, VolumeInfo};

struct DetailFlight {
    cache: Arc<std::sync::Mutex<BTreeMap<String, crate::state::DetailEntry>>>,
    id: String,
}

const OFFLINE_DETAIL_TIMEOUT: Duration = Duration::from_secs(3);

impl Drop for DetailFlight {
    fn drop(&mut self) {
        if let Some(entry) = self.cache.lock_recover().get_mut(&self.id) {
            entry.running = false;
        }
    }
}

fn begin_detail(state: &AppState, id: &str) -> std::result::Result<DetailFlight, Option<Value>> {
    let mut cache = state.detail_cache.lock_recover();
    let entry = cache.entry(id.to_owned()).or_default();
    if entry.running {
        entry.refresh_pending = true;
        return Err(entry.cached.clone());
    }
    entry.running = true;
    entry.refresh_pending = false;
    entry.ready = false;
    Ok(DetailFlight {
        cache: Arc::clone(&state.detail_cache),
        id: id.to_owned(),
    })
}

fn wait_for_offline_detail(
    receive: mpsc::Receiver<Result<Value>>,
    deadline: Instant,
    partial: impl FnOnce() -> Value,
) -> Result<Value> {
    match receive.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => Ok(partial()),
        Err(error) => Err(format!("Offline detail worker: {error}")),
    }
}

fn cached_detail(base: Value, cached: Option<Value>, inspecting: bool) -> Value {
    let mut detail =
        if let Some(mut cached) = cached.filter(|cached| cached["status"] == base["status"]) {
            let space = cached["space"].clone();
            cached
                .as_object_mut()
                .unwrap()
                .extend(base.as_object().unwrap().clone());
            if base["faulted"] == false && base["host_lost"] == false && base["tainted"] == false {
                cached["space"] = space;
            }
            cached
        } else {
            base
        };
    if detail["status"] == "offline" {
        detail["inspecting"] = json!(inspecting);
    }
    detail
}

#[tauri::command]
pub async fn get_pool_detail(app: AppHandle, pool_id: String) -> Result<Value> {
    let state = app.state::<AppState>();
    let pool = state.pool(&pool_id)?;
    let base = {
        let mounts = state.mounts.lock_recover();
        detail_base(
            &state,
            &pool,
            mounts.get(&pool_id).map(|m| (&*m.engine, m.host_lost)),
        )
    };
    let offline = base["status"] == "offline";
    if offline
        && (base["tainted"] == true || base["recovering"] == true || state.is_operation_busy())
    {
        return Ok(base);
    }
    if offline {
        let mut cache = state.detail_cache.lock_recover();
        if let Some(entry) = cache.get_mut(&pool_id) {
            if std::mem::take(&mut entry.ready) {
                return Ok(cached_detail(base, entry.cached.clone(), false));
            }
        }
    }
    let flight = match begin_detail(&state, &pool_id) {
        Ok(flight) => flight,
        Err(cached) => return Ok(cached_detail(base, cached, offline)),
    };
    if offline {
        let deadline = Instant::now() + OFFLINE_DETAIL_TIMEOUT;
        let cache = Arc::clone(&flight.cache);
        let (send, receive) = mpsc::sync_channel(0);
        let worker_id = pool_id.clone();
        thread::Builder::new()
            .name("winusbpool-offline-detail".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pool_detail_for_state(&app.state::<AppState>(), &worker_id)
                }))
                .unwrap_or_else(|payload| {
                    Err(crate::diagnostics::panic_message(&*payload).into_owned())
                });
                let cached = result.as_ref().ok().cloned();
                let deferred = send.send(result).is_err();
                let notify = {
                    let mut cache = flight.cache.lock_recover();
                    let entry = cache.get_mut(&worker_id).expect("detail flight entry");
                    let refresh_pending = std::mem::take(&mut entry.refresh_pending);
                    let notify = (deferred || refresh_pending) && cached.is_some();
                    entry.cached = cached;
                    // The refresh triggered below consumes this result without probing again.
                    entry.ready = notify
                        && entry
                            .cached
                            .as_ref()
                            .is_some_and(|detail| detail["status"] == "offline");
                    notify
                };
                drop(flight);
                if notify {
                    let _ = app.emit("pool://changed", ());
                }
            })
            .map_err(|error| format!("Offline detail worker: {error}"))?;
        return background("get_pool_detail", move || {
            wait_for_offline_detail(receive, deadline, || {
                let cached = cache
                    .lock_recover()
                    .get(&pool_id)
                    .and_then(|entry| entry.cached.clone());
                cached_detail(base, cached, true)
            })
        })
        .await;
    }
    background("get_pool_detail", move || {
        let state = app.state::<AppState>();
        let result = pool_detail_for_state(&state, &pool_id);
        if let Ok(detail) = &result {
            if let Some(entry) = flight.cache.lock_recover().get_mut(&pool_id) {
                entry.cached = Some(detail.clone());
            }
        }
        drop(flight);
        result
    })
    .await
}

fn detail_base(
    state: &AppState,
    pool: &crate::config::RegisteredPool,
    active: Option<(&PoolEngine, bool)>,
) -> Value {
    let pool_id = &pool.pool_id;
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
    let safety = state.pool_safety(pool_id, active);
    let mut detail = json!({
        "compression": pool.compression, "pending_compression": pool.pending_compression,
        "compressed_logical_bytes": null, "compressed_stored_bytes": null,
        "compressed_payload_bytes": null, "data_slot_savings_bytes": null,
        "pool": pool, "status": status, "space": null, "format_version": FORMAT_VERSION_V6,
        "degraded_resync_needed": safety.degraded_resync_needed, "host_lost": safety.host_lost,
        "tainted": safety.tainted, "tainted_reason": safety.tainted_reason, "recovering": safety.recovering,
        "faulted": active.is_some_and(|(engine, _)| engine.is_faulted_nonblocking()),
    });
    if active.is_none() {
        if let Some(mode) = pool.raid_mode {
            detail["raid_mode"] = json!(mode);
        }
        if let Some(percent) = pool.reserve_percent {
            detail["reserve_percent"] = json!(percent);
        }
    }
    detail
}

pub(super) fn pool_detail_for_state(state: &AppState, pool_id: &str) -> Result<Value> {
    let pool = state.pool(pool_id)?;
    let active = state.mounts.lock_recover().get(pool_id).map(|m| {
        (
            Arc::clone(&m.engine),
            Arc::clone(&m.member_labels),
            m.cache_mode,
            m.host_lost,
            Arc::clone(&m.space_probe),
        )
    });
    let mut detail = detail_base(
        state,
        &pool,
        active
            .as_ref()
            .map(|(engine, _, _, lost, _)| (&**engine, *lost)),
    );
    let raid_mode = active
        .as_ref()
        .map(|(engine, _, _, _, _)| engine.metadata().raid_mode)
        .or(pool.raid_mode);
    if let Some(mode) = raid_mode {
        detail["raid_mode"] = json!(mode);
    }
    if let Some((engine, labels, cache_mode, host_lost, probe)) = active {
        detail["active_cache_mode"] = json!(cache_mode);
        update_engine_detail(&mut detail, &engine, pool.reserve_percent);
        let mut fallback = None;
        if !host_lost {
            match crate::state::probe_space(&engine, &probe) {
                Some(Ok(space)) => detail["space"] = json!(SpaceSnapshot::from(space)),
                Some(Err(error)) => fallback = Some(error),
                None => {}
            }
        }
        let faulted = engine.is_faulted_nonblocking();
        if faulted {
            detail["space"] = Value::Null;
        }
        detail["faulted"] = json!(faulted);
        if faulted {
            detail["error"] = json!(pool_fault_message(
                engine.last_fault_nonblocking().as_ref(),
                fallback.as_ref(),
                &generic_pool_fault(),
                &labels,
            ));
        } else if let Some(error) = fallback {
            detail["error"] = json!(format_pool_error(&error, &labels));
        }
    } else if detail["status"] == "offline"
        && detail["tainted"] == false
        && detail["recovering"] == false
    {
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
                update_engine_detail(&mut detail, &engine, pool.reserve_percent);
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

pub(super) fn update_engine_detail(detail: &mut Value, engine: &PoolEngine, reserve_override: Option<u8>) {
    let metadata = engine.metadata();
    let stats = engine.stats_nonblocking();
    let compression = stats.compression;
    detail["compression"] = json!(metadata.compression);
    detail["compressed_logical_bytes"] = json!(compression.compressed_logical_bytes);
    detail["compressed_stored_bytes"] = json!(compression.compressed_stored_bytes);
    detail["compressed_payload_bytes"] = json!(compression.compressed_payload_bytes);
    detail["data_slot_savings_bytes"] = json!(compression.compressed_logical_bytes
        .saturating_sub(compression.compressed_stored_bytes));
    detail["member_ids"] = json!(metadata.member_ids);
    detail["missing_member_ids"] = json!(engine.missing_members_nonblocking());
    let member_statuses = engine.member_statuses_nonblocking();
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
    let live_metadata = engine.live_metadata_nonblocking();
    detail["reserve_percent"] = json!(live_metadata.as_ref().map_or_else(
        || reserve_override.unwrap_or(metadata.reserve_percent),
        |metadata| metadata.reserve_percent,
    ));
    if let Some(live_metadata) = live_metadata {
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
            let inventory = match volumes::list_volumes(true) {
                Ok(inventory) => inventory,
                Err(error) if command == "resync_pool_members" => return Err(error.to_string()),
                Err(_) => Vec::new(),
            };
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
        |state, engine, inventory, labels| {
            let pool = state.pool(&engine.metadata().pool_id)?;
            let attached = roots(&pool).map_err(|error| format_pool_error(&error, labels))?;
            let returning = attached
                .iter()
                .map(|root| {
                    let block = usbpool_core::SuperblockV6::read_member_root(root)
                        .map_err(|error| describe_engine_error(&error, engine, labels))?;
                    if block.pool_id_string() != pool.pool_id {
                        return Err(format_pool_error(
                            &PoolError::MemberMismatch(root.display().to_string()),
                            labels,
                        ));
                    }
                    Ok((block.member_id, root.clone()))
                })
                .collect::<Result<Vec<_>>>()?;
            apply_hub_topology_for_roots(
                engine,
                &returning,
                &state.config().hub_settings(),
                inventory,
            )
            .map_err(|error| describe_engine_error(&error, engine, labels))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_detail_returns_partial_after_three_seconds_while_inspection_is_pending() {
        let (send, receive) = mpsc::sync_channel(0);
        let start = std::time::Instant::now();
        let detail = wait_for_offline_detail(receive, start + OFFLINE_DETAIL_TIMEOUT, || {
            cached_detail(json!({"status": "offline", "space": null}), None, true)
        })
        .unwrap();
        assert!(start.elapsed() >= OFFLINE_DETAIL_TIMEOUT);
        assert!(start.elapsed() < OFFLINE_DETAIL_TIMEOUT + Duration::from_secs(2));
        assert_eq!(detail["inspecting"], true);
        assert!(detail["space"].is_null());
        drop(send);
    }

    #[test]
    fn detail_single_flight_is_per_pool_and_releases_on_drop() {
        let state = AppState::new(crate::config::GuiConfig::default(), Default::default());
        let flight = begin_detail(&state, "a").ok().unwrap();
        assert!(matches!(begin_detail(&state, "a"), Err(None)));
        assert!(begin_detail(&state, "b").is_ok());
        state
            .detail_cache
            .lock_recover()
            .get_mut("a")
            .unwrap()
            .cached = Some(json!({"status":"mounted"}));
        assert!(matches!(begin_detail(&state, "a"), Err(Some(_))));
        drop(flight);
        assert!(begin_detail(&state, "a").is_ok());
    }
}
