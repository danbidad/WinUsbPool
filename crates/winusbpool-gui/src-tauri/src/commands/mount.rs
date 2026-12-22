use super::errors::{
    describe_engine_error, describe_engine_message, format_pool_error, pool_member_labels,
};
use super::pools::{offline, pool_op_name, roots};
use super::protection::normalize_protection_key;
use super::{background, changed, is_usage_expired, log_result, require_unexpired};
use crate::{
    config::GuiConfig, config::MountMode, config::RegisteredPool, diagnostics, i18n::is_ko,
    i18n::t, log::log, log::Level, mount_stderr, state::ActiveMount, state::AppState,
    state::RecoverLock, tray, Result,
};
use serde_json::json;
use std::{
    borrow::Cow, panic::catch_unwind, panic::AssertUnwindSafe, path::PathBuf,
    sync::atomic::Ordering, sync::Arc, time::Duration, time::Instant,
};
use tauri::{AppHandle, Emitter, Manager};
use usbpool_app::{
    drain::{drain_and_shutdown, DrainEvent, DrainOptions},
    open::{open_options_for_registered_pool, open_pool_with_volumes},
    AppError,
};
use usbpool_core::PoolEngine;
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::{volumes, volumes::VolumeInfo};

pub(super) struct MountTimings {
    resolve_ms: u128,
    inventory_ms: u128,
    open_ms: u128,
    winfsp_ms: u128,
}

#[cfg(test)]
pub(super) fn open_with_roots(
    p: &RegisteredPool,
    member_roots: &[PathBuf],
    config: &GuiConfig,
) -> Result<PoolEngine> {
    let inventory = volumes::list_volumes(true).unwrap_or_default();
    open_registered_engine(p, member_roots, config, &inventory, false, false)
        .map(|(engine, _)| engine)
        .map_err(|error| match error {
            AppError::Pool(error) => {
                let labels = pool_member_labels(p, config, &inventory, &[]);
                format_pool_error(&error, &labels)
            }
            error => error.to_string(),
        })
}

pub(super) fn open_registered_engine(
    p: &RegisteredPool,
    member_roots: &[PathBuf],
    config: &GuiConfig,
    inventory: &[VolumeInfo],
    degraded: bool,
    read_only: bool,
) -> usbpool_app::Result<(PoolEngine, u128)> {
    let mut options = open_options_for_registered_pool(p).map_err(|_| {
        AppError::Message(t("캐시 용량이 너무 커요.", "The cache size is too large.").into_owned())
    })?;
    options.auto_backup_snapshot = config.auto_backup_metadata_while_mounted;
    let (engine, timings) = open_pool_with_volumes(
        member_roots,
        options,
        degraded,
        read_only,
        &config.hub_settings(),
        inventory,
    )?;
    Ok((engine, timings.open_ms))
}

pub(super) fn start_mount_timed(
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
            let found = roots(&pool).map_err(|error| format_pool_error(&error, &labels))?;
            (found, started.elapsed().as_millis())
        } else {
            (member_roots.to_vec(), 0)
        };
        let inventory_started = Instant::now();
        let inventory = volumes::list_volumes(true).unwrap_or_default();
        let inventory_ms = inventory_started.elapsed().as_millis();
        let (engine, open_ms) =
            open_registered_engine(&pool, &resolved_roots, config, &inventory, false, false)
                .map_err(|error| {
                    let AppError::Pool(error) = error else {
                        return error.to_string();
                    };
                    // The resolver and the creation wizard supply roots in member ID order.
                    let roots = usbpool_core::inspect_meta_dir(&pool.meta_dir)
                        .ok()
                        .filter(|meta| {
                            meta.pool_id == pool.pool_id
                                && meta.expected_member_ids.len() == resolved_roots.len()
                        })
                        .map(|meta| {
                            meta.expected_member_ids
                                .into_iter()
                                .zip(resolved_roots.iter().cloned())
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    labels = Arc::new(pool_member_labels(&pool, config, &inventory, &roots));
                    if !error.member_ids().is_empty() {
                        return format_pool_error(&error, &labels);
                    }
                    let error = error.to_string();
                    let error_path = error.trim_start_matches(r"\\?\").to_lowercase();
                    let member = roots.iter().find_map(|(id, root)| {
                        let key = normalize_protection_key(root);
                        error_path
                            .strip_prefix(&key)
                            .filter(|rest| rest.starts_with(['\\', '/', ':']))
                            .and_then(|_| labels.get(id))
                    });
                    match member {
                        Some(label) => format!("{label} · {error}"),
                        None => error,
                    }
                })?;
        labels = Arc::new(pool_member_labels(
            &pool,
            config,
            &inventory,
            &engine.member_roots_with_ids(),
        ));
        engine.set_io_flight_member_labels((*labels).clone());
        let engine = Arc::new(engine);
        pending_engine = Some(Arc::clone(&engine));
        let throughput_sample = (Instant::now(), engine.io_counters());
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
                throughput_sample,
                engine,
                mount_point: pool.mount_point,
                cache_mode: pool.cache_mode,
                member_labels: Arc::clone(&labels),
                fault_reported: false,
                core_fault_dumped: false,
            },
            MountTimings {
                resolve_ms,
                inventory_ms,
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
                    format!(
                        "{error} / {message}: {}",
                        format_pool_error(&cleanup, &labels)
                    )
                }
            };
            return Err(describe_engine_message(&error, &engine, &labels));
        }
        (result, _) => result,
    };
    result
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

pub(super) fn mount_locked(state: &AppState, id: &str, member_roots: &[PathBuf]) -> Result<()> {
    mount_locked_with_notify(state, id, member_roots, || {})
}

pub(super) fn mount_locked_with_notify(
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
                    "pool={id} point={point} success (resolve={}ms inventory={}ms open={}ms winfsp={}ms total={}ms)",
                    timings.resolve_ms,
                    timings.inventory_ms,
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

pub(super) fn auto_mount_ready(
    state: &AppState,
    resolve: impl Fn(&RegisteredPool) -> usbpool_core::Result<Vec<PathBuf>>,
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
                let error = format_pool_error(&error, &labels);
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

pub(super) fn mount_with_log(app: &AppHandle, mount: impl FnOnce() -> Result<()>) -> Result<()> {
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
    let engine = mount.host.detach_host();
    engine
        .shutdown_with_mode(false)
        .map_err(|error| describe_engine_error(&error, &engine, &mount.member_labels))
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
        Cow::Owned(pool_op_name(
            state,
            id,
            "언마운트 실패",
            "Unable to unmount pool",
        )),
    );
    result
}

pub(super) fn drain_mount(app: &AppHandle, state: &AppState, id: &str, fast: bool) -> Result<()> {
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
    let mut total = engine.stats().staged_bytes;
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
    let should_fast_shutdown = || {
        job.as_ref()
            .is_some_and(|job| job.cancel.load(Ordering::Acquire))
    };
    if !effective_fast && !engine.is_read_only() && !should_fast_shutdown() {
        emit(
            engine.stats().staged_bytes,
            false,
            &draining_to_usb,
            interactive,
        );
    }
    let backup_snapshot = state.config().backup_metadata_on_unmount;
    let result = drain_and_shutdown(
        &engine,
        DrainOptions {
            drain: !effective_fast,
            backup_snapshot,
            poll_interval: Duration::from_millis(500),
        },
        should_fast_shutdown,
        |event| match event {
            DrainEvent::Draining(stats) => {
                emit(stats.staged_bytes, false, &draining_to_usb, interactive);
            }
            DrainEvent::FastFallback(stats) => {
                emit(stats.staged_bytes, false, &saving_locally, false);
            }
            DrainEvent::Finishing(stats) if interactive => {
                emit(
                    stats.staged_bytes,
                    false,
                    &t("마무리 중", "Finishing up"),
                    false,
                );
            }
            DrainEvent::Finishing(_) => {}
        },
    );
    if let Ok(report) = &result {
        log(
            app,
            Level::Info,
            format!(
                "{} · {} · {}",
                t(
                    &format!(
                        "로컬에 남은 스테이징 데이터 {}바이트",
                        report.pending_stage_bytes
                    ),
                    &format!("{} staged bytes remain locally", report.pending_stage_bytes)
                ),
                if report.local_synced {
                    t("로컬 동기화 완료", "Local storage synced")
                } else {
                    t("로컬 동기화 기록 없음", "Local sync unreported")
                },
                if report.snapshot_backed_up {
                    t("메타데이터 백업 완료", "Metadata snapshot saved")
                } else if !backup_snapshot {
                    t("메타데이터 백업 꺼짐", "Metadata snapshot disabled")
                } else {
                    t("메타데이터 백업 건너뜀", "Metadata snapshot skipped")
                },
            ),
        );
    }
    state.draining.lock_recover().remove(id);
    emit(
        engine.stats().staged_bytes,
        true,
        &t("종료", "Finished"),
        false,
    );
    changed(app);
    result
        .map(|_| ())
        .map_err(|error| describe_engine_error(&error, &engine, &mount.member_labels))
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
