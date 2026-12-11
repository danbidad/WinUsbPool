use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    os::windows::fs::MetadataExt,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard, PoisonError, TryLockError,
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
    commands,
    config::{GuiConfig, RegisteredPool},
    fallible,
    i18n::t,
    log::{log, Level, LogEntry},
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
    pub previous: PoolStatsSnapshot,
    pub sampled_at: Instant,
    pub fault_reported: bool,
}

pub struct AppState {
    config: Mutex<GuiConfig>,
    config_path: PathBuf,
    pub mounts: Mutex<BTreeMap<String, ActiveMount>>,
    pub draining: Mutex<BTreeSet<String>>,
    pub operation: Mutex<()>,
    pub exiting: AtomicBool,
    pub exit_ready: AtomicBool,
    pub watcher: Mutex<Option<HotplugWatcher>>,
    pub logs: Mutex<VecDeque<LogEntry>>,
    jobs: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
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
            draining: Mutex::default(),
            operation: Mutex::default(),
            exiting: AtomicBool::default(),
            exit_ready: AtomicBool::default(),
            watcher: Mutex::default(),
            logs: Mutex::default(),
            jobs: Mutex::default(),
        }
    }

    pub fn config(&self) -> GuiConfig {
        self.config.lock_recover().clone()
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

    pub fn begin_operation(&self) -> Result<MutexGuard<'_, ()>> {
        let guard = match self.operation.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(error)) => recover_poison(&self.operation, error),
            Err(TryLockError::WouldBlock) => {
                return Err(t(
                    "다른 저장소 작업이 진행 중이에요.",
                    "Another storage operation is in progress.",
                )
                .into_owned())
            }
        };
        self.ensure_not_exiting()?;
        Ok(guard)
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

impl From<MemberSpace> for MemberSnapshot {
    fn from(member: MemberSpace) -> Self {
        let attrs = std::fs::metadata(&member.root)
            .ok()
            .map(|meta| meta.file_attributes());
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
    faulted: bool,
    space: Option<SpaceSnapshot>,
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
        let stats = engine.stats();
        let space = engine.volume_space().ok().map(SpaceSnapshot::from);
        let faulted = engine.is_faulted() || space.is_none();
        let mut mounts = state.mounts.lock_recover();
        let Some(active) = mounts
            .get_mut(&pool_id)
            .filter(|active| Arc::ptr_eq(&active.engine, &engine))
        else {
            continue;
        };
        let previous = &active.previous;
        let elapsed = now
            .duration_since(active.sampled_at)
            .as_secs_f64()
            .max(0.001);
        let rate = |delta| delta as f64 / elapsed / 1_000_000.0;
        let (usb_read, usb_write) = stats.disks.iter().zip(&previous.disks).fold(
            (0_u64, 0_u64),
            |(read, write), (new, old)| {
                (
                    read.saturating_add(new.bytes_read.saturating_sub(old.bytes_read)),
                    write.saturating_add(new.bytes_written.saturating_sub(old.bytes_written)),
                )
            },
        );
        let data = Telemetry {
            pool_id: pool_id.clone(),
            read_mbps: rate(
                usb_read
                    .saturating_add(
                        stats
                            .tail_bytes_read
                            .saturating_sub(previous.tail_bytes_read),
                    )
                    .saturating_add(
                        stats
                            .stage_bytes_read
                            .saturating_sub(previous.stage_bytes_read),
                    ),
            ),
            write_mbps: rate(
                usb_write
                    .saturating_add(
                        stats
                            .tail_bytes_written
                            .saturating_sub(previous.tail_bytes_written),
                    )
                    .saturating_add(
                        stats
                            .stage_bytes_written
                            .saturating_sub(previous.stage_bytes_written),
                    ),
            ),
            destage_mbps: rate(usb_write),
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
                .logical_usb_bytes
                .saturating_sub(stats.physical_usb_bytes),
            faulted,
            space,
        };
        let notify = faulted && !active.fault_reported;
        active.fault_reported = faulted;
        active.previous = stats;
        active.sampled_at = now;
        drop(mounts);
        if notify {
            log(
                app,
                Level::Error,
                t("풀 I/O 오류가 발생했어요.", "Pool I/O error."),
            );
            let _ = app.emit("pool://fault", &pool_id);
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
}
