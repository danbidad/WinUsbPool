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
use usbpool_core::v6::pool::{diagnostic_snapshot, diagnostics};
use usbpool_core::{
    CacheMode, MemberSpace, PoolEngine, PoolIoCounters, PoolStatsSnapshot, VolumeSpace,
};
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
    pub cache_mode: CacheMode,
    pub member_labels: Arc<BTreeMap<u32, String>>,
    pub throughput_sample: (Instant, PoolIoCounters),
    pub fault_reported: bool,
    pub core_fault_dumped: bool,
}

pub fn request_io_flight_dump(app: &AppHandle) {
    let app = app.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let Some(state) = app.try_state::<AppState>() else {
            return;
        };
        let mounts: Vec<_> = state
            .mounts
            .lock_recover()
            .iter()
            .map(|(id, active)| {
                (
                    id.clone(),
                    Arc::clone(&active.engine),
                    active.host.timing_snapshot(),
                )
            })
            .collect();
        if mounts.is_empty() {
            crate::diagnostics::log(
                "io_flight_dump",
                format_args!("manual dump skipped: no mounted pools"),
            );
            log(
                &app,
                Level::Info,
                t(
                    "마운트된 풀이 없어 I/O 상세 로그를 덤프하지 않았어요.",
                    "No mounted pools to dump I/O flight logs.",
                ),
            );
            return;
        }
        for (pool_id, engine, fs_timings) in mounts {
            let name = state
                .pool(&pool_id)
                .map_or_else(|_| pool_id.clone(), |p| p.name);
            let flight = engine.io_flight_snapshot();
            let mut snapshot = flight.format_text();
            if diagnostics::enabled() {
                let metadata = engine.metadata();
                let (mut core, error) =
                    match diagnostic_snapshot(&metadata.pool_id, &metadata.meta_dir) {
                        Ok(Some(core)) => (Some(core), None),
                        Ok(None) => (None, Some("pool diagnostics unavailable".into())),
                        Err(error) => (None, Some(error.to_string())),
                    };
                let mut operations = core
                    .as_mut()
                    .map_or_else(Vec::new, |core| std::mem::take(&mut core.operations));
                let core = core.as_ref();
                operations.extend(fs_timings);
                let diagnostics = serde_json::json!({
                    "capture_unix_ms": diagnostics::capture_unix_ms(),
                    "pool_id": metadata.pool_id,
                    "cache_mode": core.map_or(metadata.cache_mode, |core| core.cache_mode),
                    "file_written_bytes": engine.io_counters().file_written_bytes,
                    "staged_bytes": core.map(|core| core.staged_bytes),
                    "dirty_write_intent_rows": core.map(|core| core.dirty_write_intent_rows),
                    "unflushed_rows": core.map(|core| core.unflushed_rows),
                    "inflight_rows": core.map(|core| core.inflight_rows),
                    "flushing_files": core.map(|core| core.flushing_files),
                    "draining_files": core.map(|core| core.draining_files),
                    "redo_in_flight": core.map(|core| core.redo_in_flight),
                    "pending": core.map(|core| core.pending),
                    "operations": operations,
                    "error": error,
                });
                snapshot.push_str(concat!(
                    "\n# Cumulative I/O diagnostics. Subtract bucket counts for interval percentiles.\n",
                    "# Inclusive timings may contain USB waits and SQLite commits. ",
                    "Drain lock wait precedes the drain body. File gate waits can overlap ",
                    "USB waits and commits on the drain thread.\n",
                ));
                snapshot.push_str(&diagnostics.to_string());
                snapshot.push('\n');
            }
            if let Some(path) = dump_io_flight_log(&app, &name, &snapshot) {
                crate::diagnostics::log(
                    "io_flight_dump",
                    format_args!("pool={pool_id} path={}", path.display()),
                );
                log(
                    &app,
                    Level::Info,
                    format!("{name} · I/O 상세 로그 수동 저장: {}", path.display()),
                );
            } else {
                crate::diagnostics::log(
                    "io_flight_dump",
                    format_args!("pool={pool_id} failed to write io-flight log"),
                );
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
    pub started_in_tray: AtomicBool,
    pub suppress_auto_show: AtomicBool,
    no_auto_mount: bool,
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
    pub fn load(start_in_tray: bool, no_auto_mount: bool) -> Result<Self> {
        let config_path = fallible(GuiConfig::path())?;
        let mut config = fallible(GuiConfig::load(&config_path))?;
        config.launch_on_startup = fallible(usbpool_win::startup::read_startup())?.is_some();
        let mut state = Self::new(config, config_path);
        state.started_in_tray = AtomicBool::new(start_in_tray);
        state.suppress_auto_show = AtomicBool::new(start_in_tray);
        state.no_auto_mount = no_auto_mount;
        Ok(state)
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
            started_in_tray: AtomicBool::default(),
            suppress_auto_show: AtomicBool::default(),
            no_auto_mount: false,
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
            return Err(t(
                "벤치마크가 이미 실행 중이에요.",
                "A benchmark is already running.",
            )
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
            fallible(updated.save(&self.config_path))?;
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
    pub theoretical_free_bytes: u64,
    pub reserved_write_bytes: u64,
    pub conservative_writable_bytes: u64,
    pub small_writable_bytes: u64,
    pub large_writable_bytes: u64,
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
            theoretical_free_bytes: space.theoretical_free_bytes,
            reserved_write_bytes: space.reserved_write_bytes,
            conservative_writable_bytes: space.conservative_writable_bytes,
            small_writable_bytes: space.small_writable_bytes,
            large_writable_bytes: space.large_writable_bytes,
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
    #[serde(flatten)]
    stats: PoolStatsSnapshot,
    faulted: bool,
    space: Option<SpaceSnapshot>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
struct Throughput {
    file_read_mbps: f64,
    file_write_mbps: f64,
    usb_read_mbps: f64,
    usb_write_mbps: f64,
}

fn throughput_rates(
    previous: PoolIoCounters,
    current: PoolIoCounters,
    elapsed: Duration,
) -> Throughput {
    let mbps = |old: u64, new: u64| {
        new.saturating_sub(old) as f64 / elapsed.as_secs_f64().max(0.001) / 1_000_000.0
    };
    Throughput {
        file_read_mbps: mbps(previous.file_read_bytes, current.file_read_bytes),
        file_write_mbps: mbps(previous.file_written_bytes, current.file_written_bytes),
        usb_read_mbps: mbps(previous.usb_read_bytes, current.usb_read_bytes),
        usb_write_mbps: mbps(previous.usb_written_bytes, current.usb_written_bytes),
    }
}

fn sample_throughput(app: &AppHandle) {
    #[derive(Clone, Serialize)]
    struct Event {
        pool_id: String,
        #[serde(flatten)]
        rates: Throughput,
    }

    let state = app.state::<AppState>();
    let events: Vec<_> = state
        .mounts
        .lock_recover()
        .iter_mut()
        .map(|(id, active)| {
            let current = (Instant::now(), active.engine.io_counters());
            let (at, previous) = std::mem::replace(&mut active.throughput_sample, current);
            Event {
                pool_id: id.clone(),
                rates: throughput_rates(previous, current.1, current.0.duration_since(at)),
            }
        })
        .collect();
    for event in events {
        let _ = app.emit("pool://throughput", event);
    }
}

fn sample_space(
    is_faulted: impl Fn() -> bool,
    volume_space: impl FnOnce() -> usbpool_core::Result<VolumeSpace>,
) -> (Option<SpaceSnapshot>, bool, Option<usbpool_core::PoolError>) {
    if is_faulted() {
        return (None, true, None);
    }
    match volume_space() {
        Ok(space) => (Some(SpaceSnapshot::from(space)), is_faulted(), None),
        Err(error) => (None, true, Some(error)),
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
        let data = Telemetry {
            pool_id: pool_id.clone(),
            stats,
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
        drop(mounts);
        if member_labels.is_some() || dump_flight {
            let name = state
                .pool(&pool_id)
                .map_or_else(|_| pool_id.clone(), |pool| pool.name);
            if let Some(member_labels) = member_labels {
                let fault = core_faulted.then(|| engine.last_fault()).flatten();
                let cause = commands::pool_fault_message(
                    fault.as_ref(),
                    space_error.as_ref(),
                    &commands::generic_pool_fault(),
                    &member_labels,
                );
                let message = format!("{name} · {cause}");
                log(app, Level::Error, &message);
                let _ = app.emit(
                    "pool://fault",
                    serde_json::json!({ "pool_id": pool_id, "message": message }),
                );
            }
            if dump_flight {
                let snapshot = engine.io_flight_snapshot().format_text();
                if let Some(path) = dump_io_flight_log(app, &name, &snapshot) {
                    log(
                        app,
                        Level::Info,
                        format!("{name} · I/O 상세 로그 저장: {}", path.display()),
                    );
                }
            }
        }
        let _ = app.emit("pool://telemetry", data);
    }
}

fn should_auto_mount_on_hotplug(no_auto_mount: bool, event: HotplugEvent) -> bool {
    !no_auto_mount && matches!(event, HotplugEvent::Arrival | HotplugEvent::Changed)
}

pub fn start_hotplug_watcher(app: &AppHandle) -> Result<()> {
    let hotplug = app.clone();
    let no_auto_mount = app.state::<AppState>().no_auto_mount;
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
        if should_auto_mount_on_hotplug(no_auto_mount, event) {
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
    // Capacity and fault checks can wait on storage. Keep graph sampling independent.
    let throughput = app.clone();
    fallible(
        thread::Builder::new()
            .name("winusbpool-throughput".into())
            .spawn(move || {
                let state = throughput.state::<AppState>();
                while !state.exit_ready.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_secs(1));
                    sample_throughput(&throughput);
                }
            }),
    )?;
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
    fn no_auto_mount_disables_hotplug_mounts_on_arrival_and_change() {
        for event in [HotplugEvent::Arrival, HotplugEvent::Changed] {
            assert!(should_auto_mount_on_hotplug(false, event));
            assert!(!should_auto_mount_on_hotplug(true, event));
        }
        for event in [HotplugEvent::Removed, HotplugEvent::SystemShutdown] {
            assert!(!should_auto_mount_on_hotplug(false, event));
            assert!(!should_auto_mount_on_hotplug(true, event));
        }
    }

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
            reserve_percent: None,
            cache_mode: usbpool_core::CacheMode::WriteBack,
            ram_cache_mb: crate::config::default_ram_cache_mb(),
            cache_mb: crate::config::default_cache_mb(),
            compression: usbpool_core::CompressionCodec::None,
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
    fn throughput_rates_show_cached_file_io_separately_from_usb_io() {
        let previous = PoolIoCounters {
            file_read_bytes: 1_000_000,
            file_written_bytes: 2_000_000,
            usb_read_bytes: 1_000_000,
            usb_written_bytes: 4_000_000,
        };
        let current = PoolIoCounters {
            file_read_bytes: 6_000_000,
            file_written_bytes: 14_000_000,
            usb_read_bytes: 1_000_000,
            usb_written_bytes: 7_000_000,
        };
        assert_eq!(
            throughput_rates(previous, current, Duration::from_secs(2)),
            Throughput {
                file_read_mbps: 2.5,
                file_write_mbps: 6.0,
                usb_read_mbps: 0.0,
                usb_write_mbps: 1.5,
            }
        );
    }
}
