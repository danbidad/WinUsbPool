use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    os::windows::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Mutex, MutexGuard, PoisonError, TryLockError,
    },
    thread,
    time::{Duration, Instant},
};

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager};
use usbpool_core::{MemberSpace, PoolEngine, PoolStatsSnapshot, VolumeSpace};
use usbpool_fs::MountedPool;
use usbpool_win::hotplug::{HotplugEvent, HotplugWatcher};

use crate::{
    autoplay::{AutoPlayGuard, AutoPlaySuppressor},
    benchmark::VolumeBenchmarkResult,
    commands,
    config::{GuiConfig, RegisteredPool},
    fallible,
    i18n::t,
    log::{dump_io_flight_log, log, Level, LogEntry},
    tray, Result,
};

pub trait RecoverLock<T> {
    fn lock_recover(&self) -> MutexGuard<'_, T>;
}

impl<T> RecoverLock<T> for Mutex<T> {
    fn lock_recover(&self) -> MutexGuard<'_, T> {
        self.lock()
            .unwrap_or_else(|error| recover_poison(self, error))
    }
}

pub(crate) fn recover_poison<'a, T>(
    mutex: &Mutex<T>,
    error: PoisonError<MutexGuard<'a, T>>,
) -> MutexGuard<'a, T> {
    let guard = error.into_inner();
    mutex.clear_poison();
    guard
}

pub struct ActiveMount {
    pub host: MountedPool,
    pub engine: Arc<PoolEngine>,
    pub mount_point: String,
    pub member_labels: Arc<BTreeMap<u32, String>>,
    pub previous: PoolStatsSnapshot,
    pub sampled_at: Instant,
    pub fault_reported: bool,
    pub core_fault_dumped: bool,
}

pub fn request_io_flight_dump(app: &AppHandle) {
    let app = app.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let state = app.state::<AppState>();
        let mounts: Vec<_> = state.mounts.lock_recover().iter()
            .map(|(id, active)| (id.clone(), Arc::clone(&active.engine)))
            .collect();
        if mounts.is_empty() {
            crate::diagnostics::log("io_flight_dump", format_args!("manual dump skipped: no mounted pools"));
            log(&app, Level::Info, t("마운트된 풀이 없어 I/O 상세 로그를 덤프하지 않았어요.", "No mounted pools to dump I/O flight logs."));
            return;
        }
        for (pool_id, engine) in mounts {
            let name = state.pool(&pool_id).map_or_else(|_| pool_id.clone(), |p| p.name);
            let snapshot = engine.io_flight_snapshot().format_text();
            if let Some(path) = dump_io_flight_log(&app, &name, &snapshot) {
                crate::diagnostics::log("io_flight_dump", format_args!("pool={pool_id} path={}", path.display()));
                log(&app, Level::Info, format!("{name} · I/O 상세 로그 수동 저장: {}", path.display()));
            } else {
                crate::diagnostics::log("io_flight_dump", format_args!("pool={pool_id} failed to write io-flight log"));
            }
        }
    });
}

pub struct AppState {
    config: Mutex<GuiConfig>,
    config_path: PathBuf,
    pub mounts: Mutex<BTreeMap<String, ActiveMount>>,
    pub mounting: Mutex<BTreeSet<String>>,
    pub draining: Mutex<BTreeSet<String>>,
    pub operation: Mutex<()>,
    active_operation: Mutex<Option<String>>,
    pub exiting: AtomicBool,
    pub exit_ready: AtomicBool,
    pub watcher: Mutex<Option<HotplugWatcher>>,
    pub autoplay: AutoPlaySuppressor,
    pub logs: Mutex<VecDeque<LogEntry>>,
    jobs: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    benchmark_run: Arc<Mutex<Option<Arc<AtomicBool>>>>,
    pub(crate) benchmark_results: Mutex<BTreeMap<String, VolumeBenchmarkResult>>,
}

pub(crate) struct BenchmarkRun {
    slot: Arc<Mutex<Option<Arc<AtomicBool>>>>,
    cancel: Arc<AtomicBool>,
}

impl BenchmarkRun {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Acquire)
    }
}

impl Drop for BenchmarkRun {
    fn drop(&mut self) {
        *self.slot.lock_recover() = None;
    }
}

pub struct OperationGuard<'a> {
    state: &'a AppState,
    _guard: MutexGuard<'a, ()>,
}

impl std::fmt::Debug for OperationGuard<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OperationGuard").finish_non_exhaustive()
    }
}

impl Drop for OperationGuard<'_> {
    fn drop(&mut self) {
        *self.state.active_operation.lock_recover() = None;
    }
}

pub struct MountingGuard<'a> {
    state: &'a AppState,
    pool_id: String,
}

impl Drop for MountingGuard<'_> {
    fn drop(&mut self) {
        self.state.mounting.lock_recover().remove(&self.pool_id);
    }
}

impl AppState {
    pub fn load() -> Result<Self> {
        let config_path = GuiConfig::path()?;
        let mut config = GuiConfig::load(&config_path)?;
        config.launch_on_startup = fallible(usbpool_win::startup::read_startup())?.is_some();
        Ok(Self::new(config, config_path))
    }

    pub(crate) fn new(config: GuiConfig, config_path: PathBuf) -> Self {
        Self {
            config: Mutex::new(config),
            config_path,
            mounts: Mutex::default(),
            mounting: Mutex::default(),
            draining: Mutex::default(),
            operation: Mutex::default(),
            active_operation: Mutex::default(),
            exiting: AtomicBool::default(),
            exit_ready: AtomicBool::default(),
            watcher: Mutex::default(),
            autoplay: AutoPlaySuppressor::new(),
            logs: Mutex::default(),
            jobs: Mutex::default(),
            benchmark_run: Arc::default(),
            benchmark_results: Mutex::default(),
        }
    }

    pub fn config(&self) -> GuiConfig {
        self.config.lock_recover().clone()
    }

    pub(crate) fn begin_benchmark(&self) -> Result<BenchmarkRun> {
        let mut slot = self.benchmark_run.lock_recover();
        self.ensure_not_exiting()?;
        if slot.is_some() {
            return Err(t("벤치마크가 이미 실행 중이에요.", "A benchmark is already running.")
                .into_owned());
        }
        let cancel = Arc::new(AtomicBool::new(false));
        *slot = Some(Arc::clone(&cancel));
        Ok(BenchmarkRun {
            slot: Arc::clone(&self.benchmark_run),
            cancel,
        })
    }

    pub(crate) fn cancel_benchmark(&self) {
        if let Some(cancel) = self.benchmark_run.lock_recover().as_ref() {
            cancel.store(true, Ordering::Release);
        }
    }

    pub(crate) fn mounted_benchmark_volumes(&self) -> BTreeSet<String> {
        let roots: Vec<_> = self
            .mounts
            .lock_recover()
            .values()
            .flat_map(|mount| mount.engine.member_roots_with_ids())
            .map(|(_, root)| root)
            .collect();
        roots
            .into_iter()
            .filter_map(|root| usbpool_core::device_id::probe_member_identity(&root).volume_id)
            .collect()
    }

    pub fn update_config(&self, update: impl FnOnce(&mut GuiConfig)) -> Result<GuiConfig> {
        self.update_config_if_changed(|config| {
            update(config);
            true
        })
    }

    pub(crate) fn update_config_if_changed(
        &self,
        update: impl FnOnce(&mut GuiConfig) -> bool,
    ) -> Result<GuiConfig> {
        self.try_update_config_if_changed(|config| Ok(update(config)))
    }

    pub(crate) fn try_update_config_if_changed(
        &self,
        update: impl FnOnce(&mut GuiConfig) -> Result<bool>,
    ) -> Result<GuiConfig> {
        let mut config = self.config.lock_recover();
        let mut updated = config.clone();
        if update(&mut updated)? {
            updated.save(&self.config_path)?;
            *config = updated;
        }
        Ok(config.clone())
    }

    pub fn pool(&self, id: &str) -> Result<RegisteredPool> {
        self.config
            .lock_recover()
            .pools
            .iter()
            .find(|pool| pool.pool_id == id)
            .cloned()
            .ok_or_else(|| {
                t("등록된 풀을 찾을 수 없어요.", "Registered pool not found.").into_owned()
            })
    }

    pub fn suppress_autoplay(&self) -> AutoPlayGuard {
        self.autoplay.hold()
    }

    pub fn begin_operation(&self) -> Result<OperationGuard<'_>> {
        self.begin_operation_inner(None)
    }

    pub fn begin_operation_named(&self, label: impl Into<String>) -> Result<OperationGuard<'_>> {
        self.begin_operation_inner(Some(label.into()))
    }

    fn begin_operation_inner(&self, label: Option<String>) -> Result<OperationGuard<'_>> {
        let guard = match self.operation.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(error)) => recover_poison(&self.operation, error),
            Err(TryLockError::WouldBlock) => {
                if let Some(active) = self.active_operation.lock_recover().clone() {
                    return Err(if crate::i18n::is_ko() {
                        format!("현재 {active} 작업이 진행 중이에요.")
                    } else {
                        format!("{active} is currently in progress.")
                    });
                }
                return Err(t(
                    "다른 저장소 작업이 진행 중이에요.",
                    "Another storage operation is in progress.",
                )
                .into_owned());
            }
        };
        self.ensure_not_exiting()?;
        *self.active_operation.lock_recover() = label;
        Ok(OperationGuard {
            state: self,
            _guard: guard,
        })
    }

    pub fn is_operation_busy(&self) -> bool {
        matches!(self.operation.try_lock(), Err(TryLockError::WouldBlock))
    }

    pub fn begin_mounting(&self, pool_id: &str) -> MountingGuard<'_> {
        self.mounting.lock_recover().insert(pool_id.to_owned());
        MountingGuard {
            state: self,
            pool_id: pool_id.to_owned(),
        }
    }

    pub(crate) fn ensure_not_exiting(&self) -> Result<()> {
        if self.exiting.load(Ordering::Acquire) {
            return Err(t(
                "WinUsbPool을 종료하고 있어요.",
                "WinUsbPool is shutting down.",
            )
            .into_owned());
        }
        Ok(())
    }

    pub fn job(&self, id: String) -> Result<Job<'_>> {
        let mut jobs = self.jobs.lock_recover();
        if id.is_empty() || jobs.contains_key(&id) {
            return Err(t(
                "잘못되었거나 이미 사용 중인 작업 ID예요.",
                "The job ID is invalid or already in use.",
            )
            .into_owned());
        }
        let cancel = Arc::new(AtomicBool::new(false));
        jobs.insert(id.clone(), Arc::clone(&cancel));
        Ok(Job {
            state: self,
            id,
            cancel,
            last_phase: Mutex::default(),
        })
    }

    pub fn cancel(&self, id: &str) -> Result<()> {
        if let Some(cancel) = self.jobs.lock_recover().get(id) {
            cancel.store(true, Ordering::Release);
            Ok(())
        } else {
            Err(t("진행 중인 작업을 찾을 수 없어요.", "No active job found.").into_owned())
        }
    }
}

pub struct Job<'a> {
    state: &'a AppState,
    pub id: String,
    pub cancel: Arc<AtomicBool>,
    last_phase: Mutex<String>,
}

impl Job<'_> {
    pub fn check(&self) -> Result<()> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(t("작업을 취소했어요.", "Job canceled.").into_owned());
        }
        Ok(())
    }

    pub fn progress(
        &self,
        app: &AppHandle,
        phase: &str,
        completed: u64,
        total: u64,
        cancellable: bool,
    ) {
        self.report_progress(app, None, phase, completed, total, cancellable);
    }

    pub fn progress_step(
        &self,
        app: &AppHandle,
        step: &str,
        phase: &str,
        completed: u64,
        total: u64,
        cancellable: bool,
    ) {
        self.report_progress(app, Some(step), phase, completed, total, cancellable);
    }

    fn report_progress(
        &self,
        app: &AppHandle,
        step: Option<&str>,
        phase: &str,
        completed: u64,
        total: u64,
        cancellable: bool,
    ) {
        let phase_changed = {
            let mut last = self.last_phase.lock_recover();
            if last.as_str() == phase {
                false
            } else {
                phase.clone_into(&mut last);
                true
            }
        };
        if phase_changed {
            log(app, Level::Info, phase);
            if step.is_some() {
                crate::diagnostics::log("job_progress", format_args!("job={} {phase}", self.id));
            }
        }
        let _ = app.emit(
            "job://progress",
            serde_json::json!({
                "job_id": self.id, "phase": phase, "completed": completed,
                "total": total, "cancellable": cancellable, "step": step,
            }),
        );
    }
}

impl Drop for Job<'_> {
    fn drop(&mut self) {
        self.state.jobs.lock_recover().remove(&self.id);
    }
}

#[derive(Clone, Serialize)]
pub struct MemberSnapshot {
    pub member_id: u32,
    pub state: &'static str,
    pub root: PathBuf,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub reserved_bytes: u64,
    pub usable_free_bytes: u64,
    pub not_content_indexed: Option<bool>,
    pub hidden: Option<bool>,
}

fn member_root_attributes_with_timeout(
    root: &Path,
    timeout: Duration,
    read_attributes: impl FnOnce(&Path) -> Option<u32> + Send + 'static,
) -> Option<u32> {
    static PENDING: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

    struct PendingRoot(PathBuf);
    impl Drop for PendingRoot {
        fn drop(&mut self) {
            PENDING.lock_recover().remove(&self.0);
        }
    }

    // A timed-out filesystem call may still be running. Repeated samples must
    // not start more workers for the same root until that call returns.
    if !PENDING.lock_recover().insert(root.to_owned()) {
        return None;
    }
    let pending = PendingRoot(root.to_owned());
    let (sender, receiver) = mpsc::channel();
    thread::Builder::new()
        .name("winusbpool-member-attributes".into())
        .spawn(move || {
            let attributes = read_attributes(&pending.0);
            drop(pending);
            let _ = sender.send(attributes);
        })
        .ok()?;
    receiver.recv_timeout(timeout).ok().flatten()
}

impl From<MemberSpace> for MemberSnapshot {
    fn from(member: MemberSpace) -> Self {
        let attrs =
            member_root_attributes_with_timeout(&member.root, Duration::from_secs(2), |root| {
                std::fs::metadata(root)
                    .ok()
                    .map(|meta| meta.file_attributes())
            });
        Self {
            member_id: member.member_id,
            state: match member.state {
                usbpool_core::MemberState::Active => "active",
                usbpool_core::MemberState::Removing => "removing",
            },
            root: member.root,
            total_bytes: member.total_bytes,
            free_bytes: member.free_bytes,
            reserved_bytes: member.reserved_bytes,
            usable_free_bytes: member.usable_free_bytes,
            not_content_indexed: attrs.map(|bits| bits & 0x2000 != 0),
            hidden: attrs.map(|bits| bits & 0x2 != 0),
        }
    }
}

#[derive(Clone, Default, Serialize)]
pub struct SpaceSnapshot {
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub physical_total_bytes: u64,
    pub physical_free_bytes: u64,
    pub reserved_bytes: u64,
    pub members: Vec<MemberSnapshot>,
}

impl From<VolumeSpace> for SpaceSnapshot {
    fn from(space: VolumeSpace) -> Self {
        Self {
            total_bytes: space.effective_total_bytes,
            free_bytes: space.effective_free_bytes,
            physical_total_bytes: space.physical_usable_total_bytes,
            physical_free_bytes: space.physical_usable_free_bytes,
            reserved_bytes: space.reserved_total_bytes,
            members: space
                .members
                .into_iter()
                .map(MemberSnapshot::from)
                .collect(),
        }
    }
}

#[derive(Clone, Serialize)]
struct Telemetry {
    pool_id: String,
    read_mbps: f64,
    write_mbps: f64,
    destage_mbps: f64,
    pub ram_cache_cap_bytes: u64,
    pub ram_dirty_bytes: u64,
    pub ram_clean_bytes: u64,
    pub ram_tail_bytes: u64,
    pub ram_clean_hits: u64,
    pub stage_cache_cap_bytes: u64,
    pending_stage_bytes: u64,
    pub pending_tail_bytes: u64,
    pub pending_drain_bytes: u64,
    pub clean_cache_hits: u64,
    pending_dirty_stripes: u64,
    hot_tier_bytes: u64,
    hot_files_count: u64,
    compression_saved_bytes: u64,
    compressed_original_bytes: u64,
    faulted: bool,
    space: Option<SpaceSnapshot>,
}

fn telemetry_rates(
    previous: &PoolStatsSnapshot,
    current: &PoolStatsSnapshot,
    elapsed_secs: f64,
) -> (f64, f64, f64) {
    let elapsed = elapsed_secs.max(0.001);
    let rate = |delta| delta as f64 / elapsed / 1_000_000.0;
    let usb_write = current
        .disks
        .iter()
        .zip(&previous.disks)
        .fold(0_u64, |write, (new, old)| {
            write.saturating_add(new.bytes_written.saturating_sub(old.bytes_written))
        });
    (
        rate(
            current
                .client_bytes_read
                .saturating_sub(previous.client_bytes_read),
        ),
        rate(
            current
                .client_bytes_written
                .saturating_sub(previous.client_bytes_written),
        ),
        rate(usb_write),
    )
}

fn sample_space(
    is_faulted: impl Fn() -> bool,
    volume_space: impl FnOnce() -> usbpool_core::Result<VolumeSpace>,
) -> (Option<SpaceSnapshot>, bool, Option<String>) {
    if is_faulted() {
        return (None, true, None);
    }
    match volume_space() {
        Ok(space) => (Some(SpaceSnapshot::from(space)), is_faulted(), None),
        Err(error) => (None, true, Some(error.to_string())),
    }
}

fn sample(app: &AppHandle) {
    let state = app.state::<AppState>();
    let engines: Vec<_> = state
        .mounts
        .lock_recover()
        .iter()
        .map(|(id, mount)| (id.clone(), Arc::clone(&mount.engine)))
        .collect();
    for (pool_id, engine) in engines {
        let now = Instant::now();
        let stats = engine.stats_snapshot(std::time::Duration::from_secs(10));
        let (space, faulted, space_error) = sample_space(
            || engine.is_faulted(),
            || engine.volume_space_snapshot(std::time::Duration::from_secs(5)),
        );
        let mut mounts = state.mounts.lock_recover();
        let Some(active) = mounts
            .get_mut(&pool_id)
            .filter(|active| Arc::ptr_eq(&active.engine, &engine))
        else {
            continue;
        };
        let previous = &active.previous;
        let elapsed = now.duration_since(active.sampled_at).as_secs_f64();
        let (read_mbps, write_mbps, destage_mbps) = telemetry_rates(previous, &stats, elapsed);
        let data = Telemetry {
            pool_id: pool_id.clone(),
            read_mbps,
            write_mbps,
            destage_mbps,
            ram_cache_cap_bytes: stats.ram_cache_cap_bytes,
            ram_dirty_bytes: stats.ram_dirty_bytes,
            ram_clean_bytes: stats.ram_clean_bytes,
            ram_tail_bytes: stats.ram_tail_bytes,
            ram_clean_hits: stats.ram_clean_hits,
            stage_cache_cap_bytes: stats.stage_cache_cap_bytes,
            pending_stage_bytes: stats.pending_stage_bytes,
            pending_tail_bytes: stats.pending_tail_bytes,
            pending_drain_bytes: stats.pending_drain_bytes,
            clean_cache_hits: stats.clean_cache_hits,
            pending_dirty_stripes: stats.pending_dirty_stripes,
            hot_tier_bytes: stats.hot_tier_bytes,
            hot_files_count: stats.hot_files_count,
            compression_saved_bytes: stats
                .compressed_original_bytes
                .saturating_sub(stats.compressed_physical_bytes),
            compressed_original_bytes: stats.compressed_original_bytes,
            faulted,
            space,
        };
        let core_faulted = engine.is_faulted();
        let notify = faulted && !active.fault_reported;
        let dump_flight = notify || (core_faulted && !active.core_fault_dumped);
        let member_labels = notify.then(|| Arc::clone(&active.member_labels));
        active.fault_reported = faulted;
        if core_faulted && dump_flight {
            active.core_fault_dumped = true;
        }
        active.previous = stats;
        active.sampled_at = now;
        drop(mounts);
        if member_labels.is_some() || dump_flight {
            let name = state.pool(&pool_id).map_or_else(|_| pool_id.clone(), |pool| pool.name);
            if let Some(member_labels) = member_labels {
                let fault = core_faulted.then(|| engine.last_fault()).flatten();
                let cause = commands::pool_fault_message(
                    fault,
                    space_error.unwrap_or_else(commands::generic_pool_fault),
                    &member_labels,
                );
                let message = format!("{name} · {cause}");
                log(app, Level::Error, &message);
                let _ = app.emit("pool://fault", serde_json::json!({ "pool_id": pool_id, "message": message }));
            }
            if dump_flight {
                let snapshot = engine.io_flight_snapshot().format_text();
                if let Some(path) = dump_io_flight_log(app, &name, &snapshot) {
                    log(app, Level::Info, format!("{name} · I/O 상세 로그 저장: {}", path.display()));
                }
            }
        }
        let _ = app.emit("pool://telemetry", data);
    }
}

pub fn start_hotplug_watcher(app: &AppHandle) -> Result<()> {
    let hotplug = app.clone();
    let watcher = fallible(HotplugWatcher::start(move |event| {
        let message = match event {
            HotplugEvent::Arrival => t("USB 장치가 연결됐어요.", "USB device connected."),
            HotplugEvent::Removed => t("USB 장치가 분리됐어요.", "USB device disconnected."),
            HotplugEvent::Changed => {
                t("USB 장치 변경을 감지했어요.", "USB device change detected.")
            }
            HotplugEvent::SystemShutdown => {
                tray::request_fast_shutdown(&hotplug);
                return;
            }
        };
        log(&hotplug, Level::Info, message);
        let _ = hotplug.emit("usb://devices-changed", format!("{event:?}"));
        if matches!(event, HotplugEvent::Arrival | HotplugEvent::Changed) {
            let hotplug = hotplug.clone();
            tauri::async_runtime::spawn_blocking(move || {
                commands::try_auto_mount_registered(&hotplug);
            });
        }
    }))?;
    *app.state::<AppState>().watcher.lock_recover() = Some(watcher);
    Ok(())
}

pub fn start_monitoring(app: &AppHandle) -> Result<()> {
    start_hotplug_watcher(app)?;
    let telemetry = app.clone();
    fallible(
        thread::Builder::new()
            .name("winusbpool-telemetry".into())
            .spawn(move || {
                let mut expired = commands::is_usage_expired();
                while !telemetry
                    .state::<AppState>()
                    .exit_ready
                    .load(Ordering::Acquire)
                {
                    thread::sleep(Duration::from_secs(1));
                    let now_expired = commands::is_usage_expired();
                    if now_expired != expired {
                        expired = now_expired;
                        commands::queue_tray_refresh(&telemetry);
                    }
                    sample(&telemetry);
                }
            }),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_root_attributes_times_out_without_starting_duplicate_lookup() {
        let temp = tempfile::tempdir().unwrap();
        let (release, wait_for_release) = mpsc::channel::<()>();
        let (started, wait_for_start) = mpsc::channel();
        let attrs = member_root_attributes_with_timeout(
            temp.path(),
            Duration::from_millis(20),
            move |_| {
                started.send(()).unwrap();
                let _ = wait_for_release.recv();
                Some(0x2002)
            },
        );
        assert_eq!(attrs, None);
        wait_for_start.recv_timeout(Duration::from_secs(2)).unwrap();

        let duplicate = Arc::new(AtomicBool::new(false));
        let worker_started = Arc::clone(&duplicate);
        let attrs =
            member_root_attributes_with_timeout(temp.path(), Duration::from_secs(2), move |_| {
                worker_started.store(true, Ordering::Release);
                Some(0x2002)
            });
        assert_eq!(attrs, None);
        assert!(!duplicate.load(Ordering::Acquire));
        drop(release);
    }

    #[test]
    fn telemetry_skips_space_probe_for_already_faulted_pool() {
        let (space, faulted, error) = sample_space(|| true, || panic!("faulted pool was probed"));
        assert!(space.is_none());
        assert!(faulted);
        assert!(error.is_none());
    }

    #[test]
    fn load_preserves_legacy_pool_registrations() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let pool = RegisteredPool {
            pool_id: "first".into(),
            name: "Test pool".into(),
            meta_dir: temp.path().join("meta"),
            mount_point: "Z:".into(),
            mount_mode: crate::config::MountMode::Disk,
            auto_mount: false,
            raid_mode: None,
            cache_mode: usbpool_core::CacheMode::WriteBack,
            ram_cache_mb: crate::config::default_ram_cache_mb(),
            cache_mb: crate::config::default_cache_mb(),
            compression: usbpool_core::CompressionCodec::Zstd,
            usb_speed_limit_percent: crate::config::default_usb_speed_limit_percent(),
            auto_tier_enabled: false,
            batch_file_deletes: false,
            group_delete_sync: false,
        };
        let mut config = GuiConfig::default();
        config.pools.push(pool.clone());
        config.pools.push(RegisteredPool {
            pool_id: "second".into(),
            mount_point: "Y:".into(),
            ..pool
        });
        config.save(&path).unwrap();
        let loaded = GuiConfig::load(&path).unwrap();
        assert_eq!(loaded.pools.len(), 2);
        assert_eq!(loaded.pools[0].pool_id, "first");
        assert_eq!(loaded.pools[1].pool_id, "second");
        assert_eq!(loaded.pools[1].meta_dir, temp.path().join("meta"));
    }

    #[test]
    fn operation_recovers_after_panic_and_still_rejects_busy_or_exiting() {
        let temp = tempfile::tempdir().unwrap();
        let state = AppState::new(GuiConfig::default(), temp.path().join("gui-config.json"));
        let panicked = thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _operation = state.begin_operation().unwrap();
                    panic!("test operation panic");
                })
                .join()
        });
        assert!(panicked.is_err());
        assert!(state.operation.is_poisoned());

        let recovered = state.begin_operation().unwrap();
        assert!(!state.operation.is_poisoned());
        assert!(matches!(
            state.begin_operation().unwrap_err().as_str(),
            "다른 저장소 작업이 진행 중이에요." | "Another storage operation is in progress."
        ));
        drop(recovered);
        assert!(state.begin_operation().is_ok());

        state.exiting.store(true, Ordering::Release);
        assert!(matches!(
            state.begin_operation().unwrap_err().as_str(),
            "WinUsbPool을 종료하고 있어요." | "WinUsbPool is shutting down."
        ));
    }

    #[test]
    fn named_operation_reports_active_name_and_mounting_guard_cleans_up() {
        let temp = tempfile::tempdir().unwrap();
        let state = AppState::new(GuiConfig::default(), temp.path().join("gui-config.json"));

        let guard = state.begin_operation_named("UsbPool 자동 마운트").unwrap();
        assert!(state.is_operation_busy());
        let busy = state.begin_operation().unwrap_err();
        assert!(busy.contains("UsbPool 자동 마운트"), "{busy}");
        drop(guard);
        assert!(!state.is_operation_busy());
        assert!(state.begin_operation().is_ok());

        {
            let _mounting = state.begin_mounting("pool-1");
            assert!(state.mounting.lock_recover().contains("pool-1"));
        }
        assert!(!state.mounting.lock_recover().contains("pool-1"));
    }

    #[test]
    fn telemetry_rates_separate_client_io_from_internal_destage_io() {
        let previous = PoolStatsSnapshot {
            disks: vec![
                usbpool_core::DiskStatsSnapshot {
                    bytes_read: 1_000_000,
                    bytes_written: 2_000_000,
                    ..Default::default()
                },
                usbpool_core::DiskStatsSnapshot {
                    bytes_read: 500_000,
                    bytes_written: 1_000_000,
                    ..Default::default()
                },
            ],
            stage_bytes_read: 10_000_000,
            stage_bytes_written: 10_000_000,
            tail_bytes_read: 1_000_000,
            tail_bytes_written: 1_000_000,
            client_bytes_read: 5_000_000,
            client_bytes_written: 20_000_000,
            ..Default::default()
        };
        let current = PoolStatsSnapshot {
            disks: vec![
                usbpool_core::DiskStatsSnapshot {
                    bytes_read: 4_000_000,
                    bytes_written: 12_000_000,
                    ..Default::default()
                },
                usbpool_core::DiskStatsSnapshot {
                    bytes_read: 2_500_000,
                    bytes_written: 6_000_000,
                    ..Default::default()
                },
            ],
            // Internal stage destaging reads and writes must not show up as client reads
            // or double-count client writes.
            stage_bytes_read: 25_000_000,
            stage_bytes_written: 30_000_000,
            tail_bytes_read: 2_000_000,
            tail_bytes_written: 3_000_000,
            client_bytes_read: 5_000_000,
            client_bytes_written: 40_000_000,
            ..Default::default()
        };

        let (read_mbps, write_mbps, destage_mbps) = telemetry_rates(&previous, &current, 2.0);
        assert_eq!(read_mbps, 0.0);
        assert_eq!(write_mbps, 10.0);
        assert_eq!(destage_mbps, 7.5);
    }
}
