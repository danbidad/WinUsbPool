use super::errors::{
    describe_engine_error, describe_engine_message, format_pool_error, format_resync_incomplete,
    pool_member_labels, with_pool_members,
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
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    panic::catch_unwind,
    panic::AssertUnwindSafe,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant, SystemTime},
};
use tauri::{AppHandle, Emitter, Manager};
use usbpool_app::{
    drain::{drain_and_shutdown_arc, DrainEvent},
    open::{
        apply_hub_topology_for_roots, open_options_for_registered_pool, open_pool_with_volumes,
    },
    AppError,
};
use usbpool_core::{PoolEngine, RaidMode, ShutdownOptions, ShutdownReport};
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
        let winfsp_started = Instant::now();
        let active = mount_opened_engine(&pool, engine, Arc::clone(&labels), mount)?;
        let winfsp_ms = winfsp_started.elapsed().as_millis();
        Ok((
            active,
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

fn mount_opened_engine(
    pool: &RegisteredPool,
    engine: Arc<PoolEngine>,
    member_labels: Arc<BTreeMap<u32, String>>,
    mount: impl FnOnce(Arc<PoolEngine>, MountOptions) -> Result<MountedPool>,
) -> Result<ActiveMount> {
    let now = Instant::now();
    let throughput_sample = (now, engine.io_counters());
    let network_mode = pool.mount_mode == MountMode::Network;
    let host = mount(
        Arc::clone(&engine),
        MountOptions {
            mount_point: pool.mount_point.clone(),
            volume_label: Some(pool.name.clone()),
            debug: false,
            network_mode,
        },
    )?;
    Ok(ActiveMount {
        host,
        engine,
        throughput_sample,
        member_labels,
        mount_point: pool.mount_point.clone(),
        cache_mode: pool.cache_mode,
        fault_reported: false,
        core_fault_dumped: false,
        network_mode,
        host_lost_streak: 0,
        host_lost: false,
        last_sample_wall: SystemTime::now(),
        resume_grace_until: now,
        space_probe: Arc::default(),
    })
}

fn mount_blocked(state: &AppState, pool: &RegisteredPool) -> Result<()> {
    let reason = state
        .tainted_pools
        .lock_recover()
        .get(&pool.pool_id)
        .cloned();
    let zombies = PoolEngine::zombie_worker_count(&pool.meta_dir);
    if reason.is_none() && zombies == 0 {
        return Ok(());
    }
    let labels = pool_member_labels(pool, &state.config(), &[], &[]);
    let cause = reason.unwrap_or_else(|| format!("USB I/O workers still running: {zombies}"));
    Err(with_pool_members(
        &labels,
        &format!("{} · {cause}", t(
        "이전 USB I/O 정리 대기 중이에요. USB를 분리하거나 앱을 다시 시작해 주세요.",
        "Previous USB I/O is still being cleaned up. Disconnect the USB device or restart the app.",
    )),
    ))
}

fn reject_transition(state: &AppState, id: &str, unmount: bool) -> Result<()> {
    if unmount {
        if let Some(cancel) = state.online_resync_cancel.lock_recover().get(id) {
            cancel.store(true, Ordering::Release);
        }
    }
    if state.mounting.lock_recover().contains(id)
        || state.draining.lock_recover().contains(id)
        || state.recovering.lock_recover().contains(id)
        || (!unmount && state.online_resync_cancel.lock_recover().contains_key(id))
    {
        let labels = state.pool(id).map_or_else(
            |_| BTreeMap::new(),
            |pool| pool_member_labels(&pool, &state.config(), &[], &[]),
        );
        return Err(with_pool_members(
            &labels,
            &t(
                "마운트, 언마운트 또는 자동 복구가 이미 진행 중이에요.",
                "Mount, unmount, or automatic recovery is already in progress.",
            ),
        ));
    }
    Ok(())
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
    let mounted = state.mounts.lock_recover().get(id).map(|active| Arc::clone(&active.engine));
    if let Some(engine) = mounted {
        return persist_mounted_compression(state, id, &engine);
    }
    let started = Instant::now();
    let pool = match offline(state, id) {
        Ok(pool) => pool,
        Err(error) => {
            diagnostics::log("mount", format_args!("pool={id} failed: {error}"));
            return Err(error);
        }
    };
    mount_blocked(state, &pool)?;
    let mounting_guard = state.begin_mounting(id);
    notify();
    let config = state.config();
    let name = pool.name.clone();
    let result = start_mount_timed(pool, member_roots, &config, mount_host);
    match result {
        Ok((active, timings)) => {
            let point = active.mount_point.clone();
            let saved = persist_mounted_compression(state, id, &active.engine);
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
            saved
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

pub(super) fn persist_mounted_compression(state: &AppState, id: &str, engine: &PoolEngine) -> Result<()> {
    if engine.is_read_only_nonblocking() {
        return Ok(());
    }
    let codec = engine.metadata().compression;
    state.try_update_config_if_changed(|config| {
        let Some(pool) = config.pools.iter_mut().find(|pool| pool.pool_id == id) else {
            return Ok(false);
        };
        let changed = pool.compression != codec || pool.pending_compression.is_some();
        pool.compression = codec;
        pool.pending_compression = None;
        Ok(changed)
    })?;
    Ok(())
}

pub fn mount_registered(app: &AppHandle, id: &str) -> Result<()> {
    mount_with_log(app, || {
        let state = app.state::<AppState>();
        state.recovery_history.lock_recover().remove(id);
        let transition = state.pool_transition.lock_recover();
        reject_transition(&state, id, false)?;
        mount_blocked(&state, &state.pool(id)?)?;
        let op_name = pool_op_name(&state, id, "마운트", "Mounting pool");
        let _guard = state.begin_operation_named(op_name).inspect_err(|error| {
            diagnostics::log("mount", format_args!("pool={id} failed: {error}"));
        })?;
        drop(transition);
        mount_locked_with_notify(&state, id, &[], || changed(app))?;
        state.recovery_retry.lock_recover().remove(id);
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
            || state.recovery_retry.lock_recover().contains(&pool.pool_id)
            || state.mounts.lock_recover().contains_key(&pool.pool_id)
            || state.mounting.lock_recover().contains(&pool.pool_id)
            || state.draining.lock_recover().contains(&pool.pool_id)
        {
            continue;
        }
        if mount_blocked(state, &pool).is_err()
            || reject_transition(state, &pool.pool_id, false).is_err()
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
        let transition = state.pool_transition.lock_recover();
        if mount_blocked(state, &pool).is_err()
            || reject_transition(state, &pool.pool_id, false).is_err()
        {
            continue;
        }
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
        drop(transition);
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
        state.recovery_history.lock_recover().remove(id);
        let transition = state.pool_transition.lock_recover();
        reject_transition(&state, id, true)?;
        let op_name = pool_op_name(&state, id, "안전 언마운트", "Safely unmounting pool");
        let _guard = state.begin_operation_named(op_name)?;
        drop(transition);
        state.recovery_retry.lock_recover().remove(id);
        drain_mount(app, &state, id, fast)
    })
}

pub fn unmount_locked(app: &AppHandle, state: &AppState, id: &str, drain: bool) -> Result<()> {
    if drain {
        return unmount_with_log(app, state, id, || drain_mount(app, state, id, false));
    }
    drain_mount(app, state, id, true)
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

struct DrainingGuard<'a, F: FnOnce()> {
    draining: &'a std::sync::Mutex<BTreeSet<String>>,
    id: &'a str,
    done: Option<F>,
}

impl<F: FnOnce()> Drop for DrainingGuard<'_, F> {
    fn drop(&mut self) {
        self.draining.lock_recover().remove(self.id);
        if let Some(done) = self.done.take() {
            done();
        }
    }
}

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

fn watched_drain(
    engine: &Arc<PoolEngine>,
    backup_snapshot: bool,
    cancel: Option<Arc<AtomicBool>>,
    mut on_event: impl FnMut(DrainEvent),
) -> Result<usbpool_core::Result<ShutdownReport>> {
    enum Update {
        Progress(DrainEvent),
        Done(usbpool_core::Result<ShutdownReport>),
    }
    let (send, receive) = mpsc::channel();
    let worker_engine = Arc::clone(engine);
    let worker_cancel = cancel.clone();
    thread::Builder::new()
        .name("winusbpool-drain".into())
        .spawn(move || {
            let result = drain_and_shutdown_arc(
                Arc::clone(&worker_engine),
                backup_snapshot,
                DRAIN_CANCEL_TIMEOUT,
                |event| {
                    let _ = send.send(Update::Progress(event));
                },
                || {
                    worker_engine.is_faulted_nonblocking()
                        || worker_cancel
                            .as_ref()
                            .is_some_and(|flag| flag.load(Ordering::Acquire))
                },
            );
            let _ = send.send(Update::Done(result));
        })
        .map_err(|error| format!("Drain worker: {error}"))?;
    let mut deadline = None;
    loop {
        let now = Instant::now();
        if engine.is_faulted_nonblocking()
            || cancel
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            deadline.get_or_insert(now + SHUTDOWN_TIMEOUT + DRAIN_CANCEL_TIMEOUT);
        }
        if deadline.is_some_and(|deadline| now >= deadline) {
            return Err("Drain shutdown watchdog timed out".into());
        }
        match receive.recv_timeout(Duration::from_millis(100)) {
            Ok(Update::Progress(event)) => {
                match event {
                    DrainEvent::FastFallback(_) => {
                        deadline.get_or_insert(
                            Instant::now() + SHUTDOWN_TIMEOUT + DRAIN_CANCEL_TIMEOUT,
                        );
                    }
                    DrainEvent::Finishing(_) => {
                        deadline.get_or_insert(Instant::now() + SHUTDOWN_TIMEOUT);
                    }
                    DrainEvent::Draining(_) => {}
                }
                on_event(event);
            }
            Ok(Update::Done(result)) => return Ok(result),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(error) => return Err(format!("Drain worker: {error}")),
        }
    }
}

fn local_sync_failure(pool_name: &str, report: &ShutdownReport) -> Option<String> {
    (!report.local_synced).then(|| {
        let cause = report
            .local_sync_error
            .as_deref()
            .unwrap_or("No error details reported");
        format!("{pool_name} · Local storage sync failed: {cause}")
    })
}

fn watched_shutdown(
    engine: &Arc<PoolEngine>,
    options: ShutdownOptions,
) -> std::result::Result<usbpool_core::Result<ShutdownReport>, String> {
    let (send, receive) = mpsc::sync_channel(1);
    let engine = Arc::clone(engine);
    thread::Builder::new()
        .name("winusbpool-shutdown".into())
        .spawn(move || {
            let _ = send.send(engine.shutdown_with_options(options));
        })
        .map_err(|error| format!("Shutdown worker: {error}"))?;
    receive
        .recv_timeout(SHUTDOWN_TIMEOUT)
        .map_err(|error| format!("Shutdown watchdog (10 s): {error}"))
}

fn taint(state: &AppState, id: &str, labels: &BTreeMap<u32, String>, reason: &str) -> String {
    let reason = with_pool_members(labels, reason);
    state
        .tainted_pools
        .lock_recover()
        .insert(id.to_owned(), reason.clone());
    format!("{reason} · {}", t(
        "이전 USB I/O 정리 대기 중이에요. USB를 분리하거나 앱을 다시 시작해 주세요.",
        "Previous USB I/O is still being cleaned up. Disconnect the USB device or restart the app.",
    ))
}

pub(super) fn drain_mount(app: &AppHandle, state: &AppState, id: &str, fast: bool) -> Result<()> {
    let online = state.online_resync_cancel.lock_recover().get(id).cloned();
    if let Some(cancel) = &online {
        cancel.store(true, Ordering::Release);
    }
    let effective_fast = fast
        || online.is_some()
        || state
            .mounts
            .lock_recover()
            .get(id)
            .is_some_and(|m| m.host_lost || m.engine.is_faulted_nonblocking());
    let job = if effective_fast || state.exiting.load(Ordering::Acquire) {
        None
    } else {
        Some(state.job(format!("drain:{id}"))?)
    };
    let mount = take_mount(state, id)?;
    state.draining.lock_recover().insert(id.to_owned());
    let total = std::cell::Cell::new(mount.engine.stats_nonblocking().staged_bytes);
    let progress_engine = Arc::clone(&mount.engine);
    let _draining = DrainingGuard {
        draining: &state.draining,
        id,
        done: Some(|| {
            let remaining = progress_engine.stats_nonblocking().staged_bytes;
            let _ = app.emit(
                "pool://drain-progress",
                json!({
                    "pool_id": id, "total_bytes": total.get().max(remaining),
                    "remaining_bytes": remaining, "done": true, "phase": t("종료", "Finished"),
                    "job_id": job.as_ref().map(|job| &job.id), "cancellable": false,
                }),
            );
            changed(app);
        }),
    };
    changed(app);
    let (engine, host_clean) = mount.host.detach_host_timeout(SHUTDOWN_TIMEOUT);
    let mut last_phase = String::new();
    let mut emit = |remaining, done, phase: &str, cancellable| {
        total.set(total.get().max(remaining));
        if last_phase != phase {
            phase.clone_into(&mut last_phase);
            log(
                app,
                Level::Info,
                with_pool_members(&mount.member_labels, phase),
            );
        }
        let _ = app.emit("pool://drain-progress", json!({
            "pool_id": id, "total_bytes": total.get(), "remaining_bytes": remaining, "done": done, "phase": phase,
            "job_id": job.as_ref().map(|job| &job.id), "cancellable": cancellable,
        }));
    };
    let interactive = job.is_some();
    let saving_locally = t("로컬에 비상 저장 중", "Saving locally for recovery");
    let draining_to_usb = t("캐시에서 USB로 쓰는 중", "Writing cached data to USB");
    let should_fast_shutdown = || {
        engine.is_faulted_nonblocking()
            || job
                .as_ref()
                .is_some_and(|job| job.cancel.load(Ordering::Acquire))
    };
    if !effective_fast && !engine.is_read_only_nonblocking() && !should_fast_shutdown() {
        emit(
            engine.stats_nonblocking().staged_bytes,
            false,
            &draining_to_usb,
            interactive,
        );
    }
    let backup_snapshot =
        !effective_fast && host_clean && state.config().backup_metadata_on_unmount;
    let pool_name = state
        .pool(id)
        .map_or_else(|_| id.to_owned(), |pool| pool.name);
    let result = if effective_fast || !host_clean {
        emit(
            engine.stats_nonblocking().staged_bytes,
            false,
            &saving_locally,
            false,
        );
        let result = watched_shutdown(
            &engine,
            ShutdownOptions {
                drain: false,
                backup_snapshot: false,
            },
        );
        if !host_clean {
            let mut reason = "WinFSP detach timed out (10 s)".to_owned();
            match &result {
                Ok(Ok(report)) => {
                    if let Some(sync) = local_sync_failure(&pool_name, report) {
                        reason = format!("{reason} / {sync}");
                    }
                }
                Ok(Err(error)) => reason = format!("{reason} / {error}"),
                Err(error) => reason = format!("{reason} / {error}"),
            }
            return Err(taint(state, id, &mount.member_labels, &reason));
        }
        result
    } else {
        watched_drain(
            &engine,
            backup_snapshot,
            job.as_ref().map(|job| Arc::clone(&job.cancel)),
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
        )
    }
    .map_err(|reason| taint(state, id, &mount.member_labels, &reason))?;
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
    if let Ok(report) = &result {
        let sync_failure = local_sync_failure(&pool_name, report);
        if report.detached_workers > 0 {
            let mut reason = format!(
                "Shutdown detached {} USB I/O workers",
                report.detached_workers
            );
            if let Some(sync) = sync_failure {
                reason = format!("{reason} / {sync}");
            }
            return Err(taint(state, id, &mount.member_labels, &reason));
        }
        if let Some(reason) = sync_failure {
            let reason = with_pool_members(&mount.member_labels, &reason);
            state
                .tainted_pools
                .lock_recover()
                .insert(id.to_owned(), reason.clone());
            return Err(reason);
        }
    }
    if result.is_err()
        && state
            .pool(id)
            .is_ok_and(|pool| PoolEngine::zombie_worker_count(&pool.meta_dir) > 0)
    {
        let reason = result.as_ref().unwrap_err();
        return Err(taint(
            state,
            id,
            &mount.member_labels,
            &format!("Shutdown failed with USB I/O workers still running: {reason}"),
        ));
    }
    result
        .map(|_| ())
        .map_err(|error| describe_engine_error(&error, &engine, &mount.member_labels))
}

#[tauri::command]
pub async fn unmount_pool(app: AppHandle, pool_id: String, fast_mode: bool) -> Result<()> {
    require_unexpired()?;
    if let Some(cancel) = app
        .state::<AppState>()
        .online_resync_cancel
        .lock_recover()
        .get(&pool_id)
    {
        cancel.store(true, Ordering::Release);
    }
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

fn health_failure(
    filesystem: &str,
    health: Option<&usbpool_win::chkdsk::VolumeHealthStatus>,
) -> Option<String> {
    if !filesystem.eq_ignore_ascii_case("NTFS") {
        return Some(format!("NTFS required, detected {filesystem:?}"));
    }
    match health {
        Some(status) if status.needs_chkdsk || status.dirty_bit == Some(true) => Some(
            status
                .reason_code
                .clone()
                .unwrap_or_else(|| "NTFS volume requires repair".into()),
        ),
        Some(status) if status.dirty_bit == Some(false) => None,
        _ => Some("NTFS dirty bit could not be verified as clean".into()),
    }
}

fn check_returning_members(
    pool: &RegisteredPool,
    config: &GuiConfig,
    expected: &[u32],
    health_ids: &[u32],
) -> Result<
    Option<(
        Vec<(u32, PathBuf)>,
        Vec<VolumeInfo>,
        Arc<BTreeMap<u32, String>>,
    )>,
> {
    use usbpool_win::chkdsk::{inspect_volume_health, normalize_volume_guid};
    let labels = pool_member_labels(pool, config, &[], &[]);
    let inventory = volumes::list_volumes(false)
        .map_err(|error| with_pool_members(&labels, &error.to_string()))?;
    let attached = match roots(pool) {
        Ok(attached) => attached,
        Err(usbpool_core::PoolError::MissingMembers { .. }) => return Ok(None),
        Err(error) => {
            return Err(with_pool_members(
                &labels,
                &format_pool_error(&error, &labels),
            ))
        }
    };
    let mut members = Vec::new();
    for root in &attached {
        let block = usbpool_core::SuperblockV6::read_member_root(root).map_err(|error| {
            with_pool_members(&labels, &format!("{} · {error}", root.display()))
        })?;
        if block.pool_id_string() != pool.pool_id {
            return Err(with_pool_members(
                &labels,
                &format!("{} · pool ID mismatch", root.display()),
            ));
        }
        members.push((block.member_id, root.clone()));
    }
    if expected
        .iter()
        .any(|id| !members.iter().any(|(member, _)| member == id))
    {
        return Ok(None);
    }
    let labels = Arc::new(pool_member_labels(pool, config, &inventory, &members));
    let mut checked = Vec::new();
    for (id, root) in members.iter().filter(|(id, _)| health_ids.contains(id)) {
        let guid = usbpool_core::device_id::probe_member_identity(root)
            .volume_id
            .ok_or_else(|| {
                with_pool_members(
                    &labels,
                    &format!(
                        "{} · Windows volume GUID unavailable · Check with chkdsk",
                        root.display()
                    ),
                )
            })?;
        let key = normalize_volume_guid(&guid);
        let volume = inventory
            .iter()
            .find(|volume| normalize_volume_guid(&volume.volume_guid) == key);
        let filesystem = volume.map_or("", |volume| volume.filesystem.as_str());
        checked.push((*id, guid, filesystem));
    }
    if checked.is_empty() {
        return Ok(None);
    }
    let guids: Vec<_> = checked.iter().map(|(_, guid, _)| guid.clone()).collect();
    let health = inspect_volume_health(&guids).map_err(|error| {
        with_pool_members(
            &labels,
            &format!("NTFS health check failed: {error} · Check with chkdsk"),
        )
    })?;
    let mut errors = Vec::new();
    for (id, guid, filesystem) in checked {
        let status = health.iter().find(|status| {
            normalize_volume_guid(&status.volume_guid) == normalize_volume_guid(&guid)
        });
        if let Some(reason) = health_failure(filesystem, status) {
            let label = labels
                .get(&id)
                .cloned()
                .unwrap_or_else(|| format!("{guid} (member {id})"));
            errors.push(format!("{label} · {reason}"));
        }
    }
    if !errors.is_empty() {
        return Err(format!(
            "{} · {}",
            errors.join(" / "),
            t(
                "자동 복구를 중단했어요. chkdsk로 대상 USB를 점검해 주세요.",
                "Automatic recovery stopped. Check the affected USB drives with chkdsk.",
            )
        ));
    }
    Ok(Some((members, inventory, labels)))
}

struct RecoveryGuard<'a> {
    app: &'a AppHandle,
    state: &'a AppState,
    id: &'a str,
}

impl Drop for RecoveryGuard<'_> {
    fn drop(&mut self) {
        self.state.recovering.lock_recover().remove(self.id);
        changed(self.app);
    }
}

struct OnlineResyncGuard<'a>(&'a AppState, &'a str);

impl Drop for OnlineResyncGuard<'_> {
    fn drop(&mut self) {
        self.0.pending_recovery_roots.lock_recover().remove(self.1);
        self.0.online_resync_cancel.lock_recover().remove(self.1);
    }
}

fn recover_opened(
    state: &AppState,
    pool: &RegisteredPool,
    attached: &[PathBuf],
    inventory: &[VolumeInfo],
    config: &GuiConfig,
    labels: Arc<BTreeMap<u32, String>>,
) -> Result<ActiveMount> {
    let (engine, _) = open_registered_engine(pool, attached, config, inventory, true, false)
        .map_err(|error| match error {
            AppError::Pool(error) => format_pool_error(&error, &labels),
            error => with_pool_members(&labels, &error.to_string()),
        })?;
    let engine = Arc::new(engine);
    engine.set_io_flight_member_labels((*labels).clone());
    let result = catch_unwind(AssertUnwindSafe(|| {
        if engine.stats_nonblocking().dirty_write_intent_rows > 0
            || !engine.missing_members_nonblocking().is_empty()
        {
            let report = engine
                .resync_members_report(attached)
                .map_err(|error| describe_engine_error(&error, &engine, &labels))?;
            if !report.complete {
                return Err(format_resync_incomplete(&report, &labels));
            }
        }
        if engine.is_faulted_nonblocking() {
            return Err(super::pool_fault_message(
                engine.last_fault_nonblocking().as_ref(),
                None,
                "Pool remained faulted after resync",
                &labels,
            ));
        }
        mount_opened_engine(pool, Arc::clone(&engine), Arc::clone(&labels), mount_host)
    }))
    .unwrap_or_else(|payload| Err(diagnostics::panic_message(&*payload).into_owned()));
    if let Err(original) = result {
        let original = with_pool_members(&labels, &original);
        let result = match watched_shutdown(
            &engine,
            ShutdownOptions {
                drain: false,
                backup_snapshot: false,
            },
        ) {
            Ok(Ok(report)) => {
                let sync_failure = local_sync_failure(&pool.name, &report);
                let reason = match &sync_failure {
                    Some(sync) => format!("{original} / {sync}"),
                    None => original,
                };
                if report.detached_workers > 0 {
                    taint(
                        state,
                        &pool.pool_id,
                        &labels,
                        &format!(
                            "{reason} / Shutdown detached {} USB I/O workers",
                            report.detached_workers
                        ),
                    )
                } else {
                    if sync_failure.is_some() {
                        state
                            .tainted_pools
                            .lock_recover()
                            .insert(pool.pool_id.clone(), reason.clone());
                    }
                    reason
                }
            }
            Ok(Err(error)) => {
                let reason = format!("{original} / Shutdown: {error}");
                if PoolEngine::zombie_worker_count(&pool.meta_dir) > 0 {
                    taint(state, &pool.pool_id, &labels, &reason)
                } else {
                    reason
                }
            }
            Err(error) => taint(
                state,
                &pool.pool_id,
                &labels,
                &format!("{original} / {error}"),
            ),
        };
        return Err(result);
    }
    result
}

fn reopen_after_shutdown<T>(
    shutdown: impl FnOnce() -> Result<()>,
    reopen: impl FnOnce() -> Result<T>,
) -> Result<T> {
    shutdown()?;
    reopen()
}

pub(crate) fn recover_on_reconnect(app: &AppHandle, id: &str) {
    let state = app.state::<AppState>();
    let publish = |event, message: String| {
        let _ = app.emit(
            event,
            json!({ "pool_id": id, "message": message, "reason": message }),
        );
    };
    let result = (|| -> Result<()> {
        if is_usage_expired() || state.exiting.load(Ordering::Acquire) {
            return Ok(());
        }
        let config = state.config();
        if !config.auto_recover_on_reconnect {
            return Ok(());
        }
        let pool = state.pool(id)?;
        if mount_blocked(&state, &pool).is_err() {
            return Ok(());
        }
        let engine = state
            .mounts
            .lock_recover()
            .get(id)
            .map(|active| Arc::clone(&active.engine));
        let offline_retry = engine.is_none() && state.recovery_retry.lock_recover().contains(id);
        let case_one = offline_retry
            || engine
                .as_ref()
                .is_some_and(|engine| engine.is_faulted_nonblocking());
        if case_one && !pool.auto_mount {
            return Ok(());
        }
        let (expected, health_ids) = if case_one {
            let expected = match &engine {
                Some(engine) => engine.metadata().member_ids.clone(),
                None => {
                    usbpool_core::inspect_meta_dir(&pool.meta_dir)
                        .map_err(|error| error.to_string())?
                        .expected_member_ids
                }
            };
            (expected.clone(), expected)
        } else if let Some(engine) = &engine {
            if engine.metadata().raid_mode != RaidMode::Raid5
                || !engine.degraded_resync_needed_nonblocking()
            {
                return Ok(());
            }
            let ids = engine
                .member_statuses_nonblocking()
                .into_iter()
                .filter(|member| !member.connected || member.stale)
                .map(|member| member.member_id)
                .collect();
            (engine.metadata().member_ids.clone(), ids)
        } else {
            return Ok(());
        };
        let blocked = state
            .recovery_history
            .lock_recover()
            .entry(id.to_owned())
            .or_default()
            .blocked(Instant::now());
        if blocked {
            let labels = pool_member_labels(&pool, &config, &[], &[]);
            return Err(with_pool_members(&labels, &t(
                "10분 안에 자동 복구를 3회 시도해 30분간 차단했어요. USB 허브 전원을 점검해 주세요.",
                "Three automatic recovery attempts within 10 minutes triggered a 30-minute block. Check USB hub power.",
            )));
        }
        let Some((members, inventory, labels)) =
            check_returning_members(&pool, &config, &expected, &health_ids)?
        else {
            return Ok(());
        };
        let attached: Vec<_> = members.iter().map(|(_, root)| root.clone()).collect();
        let transition = state.pool_transition.lock_recover();
        reject_transition(&state, id, false)?;
        let operation = match state.begin_operation_named(format!(
            "{} · {}",
            pool.name,
            t("자동 복구", "Automatic recovery")
        )) {
            Ok(operation) => operation,
            Err(_) => {
                if !state.exiting.load(Ordering::Acquire) {
                    state.defer_recovery(id);
                }
                return Ok(());
            }
        };
        let same_mount = match (&engine, state.mounts.lock_recover().get(id)) {
            (Some(expected), Some(active)) => {
                Arc::ptr_eq(expected, &active.engine)
                    && active.engine.is_faulted_nonblocking() == case_one
            }
            (None, None) => offline_retry && state.recovery_retry.lock_recover().contains(id),
            _ => false,
        };
        if !same_mount
            || !state.config().auto_recover_on_reconnect
            || mount_blocked(&state, &pool).is_err()
            || state.online_resync_cancel.lock_recover().contains_key(id)
        {
            return Ok(());
        }
        state
            .recovery_history
            .lock_recover()
            .entry(id.to_owned())
            .or_default()
            .record(Instant::now());
        if case_one {
            state.recovering.lock_recover().insert(id.to_owned());
            let _recovering = RecoveryGuard {
                app,
                state: &state,
                id,
            };
            drop(transition);
            changed(app);
            let active = reopen_after_shutdown(
                || {
                    if engine.is_some() {
                        drain_mount(app, &state, id, true)?;
                    }
                    Ok(())
                },
                || {
                    state.recovery_retry.lock_recover().insert(id.to_owned());
                    recover_opened(
                        &state,
                        &pool,
                        &attached,
                        &inventory,
                        &state.config(),
                        Arc::clone(&labels),
                    )
                },
            )?;
            let saved = persist_mounted_compression(&state, id, &active.engine);
            state.mounts.lock_recover().insert(id.to_owned(), active);
            state.recovery_retry.lock_recover().remove(id);
            saved?;
            let message = with_pool_members(
                &labels,
                &t(
                    &format!("{} · 자동 복구를 완료했어요.", pool.name),
                    &format!("{} · Automatic recovery completed.", pool.name),
                ),
            );
            log(app, Level::Info, &message);
            publish("pool://auto-recovered", message);
            return Ok(());
        }

        let engine = engine.expect("online recovery requires a mount");
        let job = state.job(format!("online-resync:{id}"))?;
        let _online = OnlineResyncGuard(&state, id);
        state
            .pending_recovery_roots
            .lock_recover()
            .insert(id.to_owned(), members.clone());
        apply_hub_topology_for_roots(
            &engine,
            &members,
            &state.config().hub_settings(),
            &inventory,
        )
        .map_err(|error| describe_engine_error(&error, &engine, &labels))?;
        state
            .online_resync_cancel
            .lock_recover()
            .insert(id.to_owned(), Arc::clone(&job.cancel));
        drop(operation);
        drop(transition);
        let phase = with_pool_members(
            &labels,
            &t("온라인 재동기화 중", "Online resync in progress"),
        );
        let initial = engine.stats_nonblocking().dirty_write_intent_rows;
        let report = thread::scope(|scope| {
            let (done, wait) = mpsc::channel();
            let job = &job;
            let phase = &phase;
            let engine = &engine;
            let progress = scope.spawn(move || {
                job.progress(app, phase, 0, initial, true);
                while wait.recv_timeout(Duration::from_millis(500))
                    == Err(mpsc::RecvTimeoutError::Timeout)
                {
                    let remaining = engine.stats_nonblocking().dirty_write_intent_rows;
                    job.progress(app, phase, initial.saturating_sub(remaining), initial, true);
                }
            });
            let report = engine.resync_members_incremental(&attached, 64, &job.cancel);
            let _ = done.send(());
            let _ = progress.join();
            report
        });
        let canceled = job.cancel.load(Ordering::Acquire);
        if canceled {
            let message = with_pool_members(
                &labels,
                &t("온라인 재동기화를 취소했어요.", "Online resync canceled."),
            );
            log(app, Level::Canceled, &message);
            job.progress(
                app,
                &message,
                initial.saturating_sub(engine.stats_nonblocking().dirty_write_intent_rows),
                initial,
                false,
            );
            changed(app);
            return Ok(());
        }
        let report = report.map_err(|error| describe_engine_error(&error, &engine, &labels))?;
        let phase = if report.complete {
            t("온라인 재동기화 완료", "Online resync completed")
        } else {
            t("온라인 재동기화 미완료", "Online resync incomplete")
        };
        job.progress(
            app,
            &with_pool_members(&labels, &phase),
            report.completed_rows,
            initial.max(report.completed_rows),
            false,
        );
        changed(app);
        if !report.complete {
            return Err(format_resync_incomplete(&report, &labels));
        }
        Ok(())
    })();
    if let Err(message) = result {
        log(app, Level::Warn, &message);
        publish("pool://auto-recovery-blocked", message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ManagedVolumeRecord;

    #[test]
    fn case_one_does_not_reopen_after_local_sync_failure() {
        let report = ShutdownReport {
            local_synced: false,
            local_sync_error: Some("local database flush failed".into()),
            ..Default::default()
        };
        let error = reopen_after_shutdown(
            || Err(local_sync_failure("Backup pool", &report).unwrap()),
            || -> Result<()> { panic!("must not reopen after failed local sync") },
        )
        .unwrap_err();
        assert!(error.contains("Backup pool"));
        assert!(error.contains("local database flush failed"));
    }

    #[test]
    fn tainted_pool_is_rejected_before_auto_mount_resolves_members() {
        let mut config = GuiConfig::default();
        let pool = RegisteredPool {
            pool_id: "tainted".into(),
            name: "Pool".into(),
            meta_dir: PathBuf::from("tainted-meta"),
            mount_point: "Z:".into(),
            auto_mount: true,
            mount_mode: MountMode::Disk,
            raid_mode: None,
            reserve_percent: None,
            cache_mode: usbpool_core::CacheMode::WriteBack,
            ram_cache_mb: 64,
            cache_mb: 64,
            compression: usbpool_core::CompressionCodec::None,
            pending_compression: None,
        };
        config.pools.push(pool.clone());
        config.volume_registry.insert(
            "test-guid".into(),
            ManagedVolumeRecord {
                last_pool_id: Some(pool.pool_id.clone()),
                last_member_id: Some(2),
                last_label: "USB-TEST".into(),
                ..Default::default()
            },
        );
        let state = AppState::new(config, PathBuf::new());
        taint(&state, &pool.pool_id, &BTreeMap::new(), "WinFSP timed out");
        let denied = mount_blocked(&state, &pool).unwrap_err();
        assert!(
            denied.contains("USB-TEST")
                && denied.contains("3")
                && denied.contains("WinFSP timed out")
        );
        let mounted = auto_mount_ready(
            &state,
            |_| panic!("must reject before resolve"),
            |_, _| panic!("must reject before mount"),
        );
        assert!(mounted.is_empty());
    }

    #[test]
    fn drain_completion_runs_during_unwind_after_removing_state() {
        let draining = std::sync::Mutex::new(BTreeSet::from(["pool".into()]));
        let called = std::cell::Cell::new(false);
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _guard = DrainingGuard {
                draining: &draining,
                id: "pool",
                done: Some(|| {
                    assert!(!draining.lock_recover().contains("pool"));
                    called.set(true);
                }),
            };
            panic!("drain failed");
        }));
        assert!(result.is_err() && called.get());
    }

    #[test]
    fn dirty_and_unknown_health_block_recovery() {
        let mut health = usbpool_win::chkdsk::VolumeHealthStatus {
            volume_guid: "test".into(),
            dirty_bit: Some(true),
            health_status: Some(0),
            operational_status: vec![],
            needs_chkdsk: true,
            reason_code: Some("dirty_bit".into()),
        };
        assert_eq!(
            health_failure("NTFS", Some(&health)).as_deref(),
            Some("dirty_bit")
        );
        health.dirty_bit = Some(false);
        assert!(health_failure("NTFS", Some(&health)).is_some());
        health.needs_chkdsk = false;
        assert!(health_failure("NTFS", Some(&health)).is_none());
        assert!(health_failure("NTFS", None).is_some());
    }
}
