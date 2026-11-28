use std::{
    collections::{BTreeMap, BTreeSet},
    os::windows::fs::MetadataExt,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
    thread,
    time::{Duration, Instant},
};

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager};
use usbpool_core::{MemberSpace, PoolEngine, PoolStatsSnapshot, VolumeSpace};
use usbpool_fs::MountedPool;
use usbpool_win::hotplug::HotplugWatcher;

use crate::{
    config::{GuiConfig, RegisteredPool},
    fallible, Result,
};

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
    jobs: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
}

impl AppState {
    pub fn load() -> Result<Self> {
        let config_path = GuiConfig::path()?;
        let mut config = GuiConfig::load(&config_path)?;
        config.launch_on_startup = fallible(usbpool_win::startup::read_startup())?.is_some();
        Ok(Self {
            config: Mutex::new(config),
            config_path,
            mounts: Mutex::default(),
            draining: Mutex::default(),
            operation: Mutex::default(),
            exiting: AtomicBool::default(),
            exit_ready: AtomicBool::default(),
            watcher: Mutex::default(),
            jobs: Mutex::default(),
        })
    }

    pub fn config(&self) -> GuiConfig {
        self.config.lock().unwrap().clone()
    }

    pub fn update_config(&self, update: impl FnOnce(&mut GuiConfig)) -> Result<GuiConfig> {
        let mut config = self.config.lock().unwrap();
        let mut updated = config.clone();
        update(&mut updated);
        updated.save(&self.config_path)?;
        *config = updated.clone();
        Ok(updated)
    }

    pub fn pool(&self, id: &str) -> Result<RegisteredPool> {
        self.config
            .lock()
            .unwrap()
            .pools
            .iter()
            .find(|pool| pool.pool_id == id)
            .cloned()
            .ok_or_else(|| "등록된 풀을 찾을 수 없어요.".into())
    }

    pub fn begin_operation(&self) -> Result<MutexGuard<'_, ()>> {
        let guard = self
            .operation
            .try_lock()
            .map_err(|_| "다른 저장소 작업이 진행 중이에요.")?;
        if self.exiting.load(Ordering::Acquire) {
            return Err("WinUsbPool을 종료하고 있어요.".into());
        }
        Ok(guard)
    }

    pub fn job(&self, id: String) -> Result<Job<'_>> {
        let mut jobs = self.jobs.lock().unwrap();
        if id.is_empty() || jobs.contains_key(&id) {
            return Err("잘못되었거나 이미 사용 중인 작업 ID예요.".into());
        }
        let cancel = Arc::new(AtomicBool::new(false));
        jobs.insert(id.clone(), Arc::clone(&cancel));
        Ok(Job {
            state: self,
            id,
            cancel,
        })
    }

    pub fn cancel(&self, id: &str) -> Result<()> {
        if let Some(cancel) = self.jobs.lock().unwrap().get(id) {
            cancel.store(true, Ordering::Release);
            Ok(())
        } else {
            Err("진행 중인 작업을 찾을 수 없어요.".into())
        }
    }
}

pub struct Job<'a> {
    state: &'a AppState,
    pub id: String,
    pub cancel: Arc<AtomicBool>,
}

impl Job<'_> {
    pub fn check(&self) -> Result<()> {
        if self.cancel.load(Ordering::Acquire) {
            return Err("작업을 취소했어요.".into());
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
        let _ = app.emit(
            "job://progress",
            serde_json::json!({
                "job_id": self.id, "phase": phase, "completed": completed,
                "total": total, "cancellable": cancellable,
            }),
        );
    }
}

impl Drop for Job<'_> {
    fn drop(&mut self) {
        self.state.jobs.lock().unwrap().remove(&self.id);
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
    pub reserved_bytes: u64,
    pub members: Vec<MemberSnapshot>,
}

impl From<VolumeSpace> for SpaceSnapshot {
    fn from(space: VolumeSpace) -> Self {
        Self {
            total_bytes: space.effective_total_bytes,
            free_bytes: space.effective_free_bytes,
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
    pending_stage_bytes: u64,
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
        .lock()
        .unwrap()
        .iter()
        .map(|(id, mount)| (id.clone(), Arc::clone(&mount.engine)))
        .collect();
    for (pool_id, engine) in engines {
        let now = Instant::now();
        let stats = engine.stats();
        let space = engine.volume_space().ok().map(SpaceSnapshot::from);
        let faulted = engine.is_faulted() || space.is_none();
        let mut mounts = state.mounts.lock().unwrap();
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
            destage_mbps: rate(stats.destaged_bytes.saturating_sub(previous.destaged_bytes)),
            pending_stage_bytes: stats.pending_stage_bytes,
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
            let _ = app.emit("pool://fault", &pool_id);
        }
        let _ = app.emit("pool://telemetry", data);
    }
}

pub fn start_monitoring(app: &AppHandle) -> Result<()> {
    let hotplug = app.clone();
    let watcher = fallible(HotplugWatcher::start(move |event| {
        let _ = hotplug.emit("usb://devices-changed", format!("{event:?}"));
    }))?;
    *app.state::<AppState>().watcher.lock().unwrap() = Some(watcher);
    let telemetry = app.clone();
    fallible(
        thread::Builder::new()
            .name("winusbpool-telemetry".into())
            .spawn(move || {
                while !telemetry
                    .state::<AppState>()
                    .exit_ready
                    .load(Ordering::Acquire)
                {
                    thread::sleep(Duration::from_secs(1));
                    sample(&telemetry);
                }
            }),
    )?;
    Ok(())
}
