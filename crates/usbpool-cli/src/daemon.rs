use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::ops::Bound::{Excluded, Unbounded};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_core::{scan_pools, PoolEngine, PoolManifest, PoolOpenOptions, ShutdownOptions};
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::hotplug::{HotplugEvent, HotplugWatcher};
use usbpool_win::ipc::{
    DaemonJobInfo, DaemonJobKind, DaemonJobState, DaemonMountInfo, DaemonRequest, DaemonResponse,
    IpcClient, IpcServer, ListJobsPageRequest, MAX_JOB_LIST_BYTES,
};
use windows_sys::Win32::System::Console::{
    SetConsoleCtrlHandler, CTRL_BREAK_EVENT, CTRL_CLOSE_EVENT, CTRL_C_EVENT, CTRL_SHUTDOWN_EVENT,
};

use crate::{mount, print_stats, Result};

const SHUTDOWN_POLL: Duration = Duration::from_millis(20);
// Retain completed jobs for ten minutes, subject to the history capacity.
const COMPLETED_JOB_TTL: Duration = Duration::from_secs(600);
const MAX_COMPLETED_JOBS: usize = 512;
const MAX_JOB_ALIAS_BYTES: usize = 64 * 1024;
const MAX_JOB_METADATA_BYTES: usize = 128 * 1024;
// Even with six-byte JSON escapes, a job's metadata and message must fit on one page.
const MAX_JOB_MESSAGE_BYTES: usize = 64 * 1024;
static FAST_SHUTDOWN: AtomicBool = AtomicBool::new(false);
static SHUTDOWN_COMPLETE: (Mutex<bool>, Condvar) = (Mutex::new(false), Condvar::new());

struct ActiveMount {
    mount_point: String,
    pool: Arc<PoolEngine>,
    mounted: MountedPool,
    require_usb_backup: bool,
}

impl ActiveMount {
    fn open(pool: Arc<PoolEngine>, options: MountOptions) -> Result<Self> {
        let mount_point = options.mount_point.clone();
        let mounted = MountedPool::mount(Arc::clone(&pool), options)
            .map_err(|error| io::Error::other(format!("mount {mount_point}: {error:?}")))?;
        Ok(Self {
            mount_point,
            pool,
            mounted,
            require_usb_backup: false,
        })
    }

    fn close(self, drain: bool, drain_hot: bool) -> Result<Option<String>> {
        self.close_with_fast_shutdown(drain, drain_hot, fast_shutdown)
    }

    fn close_with_fast_shutdown(
        self,
        drain: bool,
        drain_hot: bool,
        fast_shutdown: impl Fn() -> bool,
    ) -> Result<Option<String>> {
        let pool = self.mounted.detach_host();
        let shutdown = |drain| {
            let report = pool.shutdown_with_options(ShutdownOptions {
                drain,
                require_usb_backup: self.require_usb_backup,
            })?;
            Ok(report.backup_warning())
        };
        if !drain || fast_shutdown() || pool.is_read_only() {
            return shutdown(false);
        }
        thread::scope(|scope| {
            let (send, receive) = mpsc::channel();
            let engine = &pool;
            scope.spawn(move || {
                let result = if drain_hot {
                    engine.drain_all()
                } else {
                    engine.drain_cache()
                };
                let _ = send.send(result);
            });
            loop {
                if fast_shutdown() {
                    return shutdown(false);
                }
                match receive.recv_timeout(SHUTDOWN_POLL) {
                    Ok(result) => {
                        if fast_shutdown() {
                            return shutdown(false);
                        }
                        let outcome = shutdown(result.is_ok());
                        result?;
                        return outcome;
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(error) => {
                        shutdown(false)?;
                        return Err(error.into());
                    }
                }
            }
        })
    }
}

trait ManagedMount: Send + 'static {
    fn status(&self) -> (bool, bool);
    fn close(self, drain: bool, cancelled: impl Fn() -> bool) -> Result<Option<String>>;
}

impl ManagedMount for ActiveMount {
    fn status(&self) -> (bool, bool) {
        (self.pool.is_degraded(), self.pool.is_faulted())
    }

    fn close(self, drain: bool, cancelled: impl Fn() -> bool) -> Result<Option<String>> {
        self.close_with_fast_shutdown(drain, false, cancelled)
    }
}

struct MountRequest {
    pool_id: String,
    mount_point: String,
    members: Vec<PathBuf>,
    meta_dir: PathBuf,
    degraded: bool,
    read_only: bool,
    network_mode: bool,
}

impl ActiveMount {
    fn from_request(request: MountRequest) -> Result<Self> {
        let MountRequest {
            pool_id,
            mount_point,
            members,
            meta_dir,
            degraded,
            read_only,
            network_mode,
        } = request;
        let members = if degraded {
            degraded_members(Some(&meta_dir), &members)?
        } else {
            crate::member_paths(Some(&meta_dir), &members, &[])?
        };
        let options = PoolOpenOptions {
            meta_dir_override: Some(meta_dir),
            ..PoolOpenOptions::default()
        };
        let pool = mount::open_pool(&members, options, degraded, read_only)?;
        if pool.manifest().pool_id != pool_id {
            pool.shutdown_with_mode(false)?;
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "pool ID does not match member metadata",
            )
            .into());
        }
        if fast_shutdown() {
            pool.shutdown_with_mode(false)?;
            return Err(io::Error::from(io::ErrorKind::ConnectionAborted).into());
        }
        let pool = Arc::new(pool);
        Self::open(
            Arc::clone(&pool),
            MountOptions {
                mount_point,
                volume_label: None,
                debug: false,
                network_mode,
            },
        )
        .inspect_err(|_| {
            let _ = pool.shutdown_with_mode(false);
        })
    }
}

struct MountSlot<M> {
    mount_point: String,
    phase: MountPhase<M>,
}

enum MountPhase<M> {
    Opening,
    Active(M),
    Draining {
        job_id: u64,
        status: (bool, bool),
        // The worker takes ownership after it is spawned. A spawn failure can
        // restore the active mount while the controller still holds the lock.
        mount: Option<M>,
    },
}

struct JobRecord {
    info: DaemonJobInfo,
    cancel: Arc<AtomicBool>,
    drain: bool,
    finished_at: Option<Instant>,
    sync_waiters: usize,
    alias_bytes: usize,
}

struct RequestRecord {
    job_id: u64,
    pool_id: String,
    drain: bool,
    created_at: Instant,
}

struct ShutdownState {
    drain: bool,
    jobs: Vec<u64>,
}

struct DaemonState<M> {
    mounts: BTreeMap<String, MountSlot<M>>,
    jobs: BTreeMap<u64, JobRecord>,
    request_index: BTreeMap<String, RequestRecord>,
    next_job: u64,
    shutdown: Option<ShutdownState>,
}

impl<M> DaemonState<M> {
    fn prune_completed_jobs(&mut self, now: Instant) {
        let mut retained = Vec::new();
        let previous_len = self.jobs.len();
        self.jobs.retain(|job_id, job| {
            let Some(finished_at) = job.finished_at else {
                return true;
            };
            if job.sync_waiters != 0
                || self
                    .shutdown
                    .as_ref()
                    .is_some_and(|shutdown| shutdown.jobs.contains(job_id))
            {
                return true;
            }
            if now.duration_since(finished_at) >= COMPLETED_JOB_TTL {
                return false;
            }
            retained.push((finished_at, *job_id));
            true
        });
        let excess = retained.len().saturating_sub(MAX_COMPLETED_JOBS);
        if excess != 0 {
            retained.sort_unstable();
            for (_, job_id) in retained.into_iter().take(excess) {
                self.jobs.remove(&job_id);
            }
        }
        if self.jobs.len() != previous_len {
            self.request_index
                .retain(|_, request| self.jobs.contains_key(&request.job_id));
        }
    }
}

struct DaemonController<M> {
    state: Mutex<DaemonState<M>>,
    changed: Condvar,
    fast_shutdown: Box<dyn Fn() -> bool + Send + Sync>,
}

impl<M: ManagedMount> DaemonController<M> {
    fn new(fast_shutdown: impl Fn() -> bool + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(DaemonState {
                mounts: BTreeMap::new(),
                jobs: BTreeMap::new(),
                request_index: BTreeMap::new(),
                next_job: 0,
                shutdown: None,
            }),
            changed: Condvar::new(),
            fast_shutdown: Box::new(fast_shutdown),
        })
    }

    fn handle(
        self: &Arc<Self>,
        request: DaemonRequest,
        open: impl FnOnce(MountRequest) -> Result<M>,
    ) -> ControlFlow<DaemonResponse, DaemonResponse> {
        ControlFlow::Continue(match request {
            DaemonRequest::Ping => DaemonResponse::Pong {
                pid: std::process::id(),
            },
            DaemonRequest::ListMounts => self.list_mounts(),
            DaemonRequest::Mount {
                pool_id,
                mount_point,
                members,
                meta_dir,
                degraded,
                read_only,
                network_mode,
            } => response(self.mount(
                MountRequest {
                    pool_id,
                    mount_point,
                    members,
                    meta_dir,
                    degraded,
                    read_only,
                    network_mode,
                },
                open,
            )),
            DaemonRequest::Unmount { pool_id, drain } => response((|| {
                let mut state = self.state.lock().unwrap();
                let (job_id, _) = self.start_unmount(&mut state, &pool_id, drain, None)?;
                state.jobs.get_mut(&job_id).unwrap().sync_waiters += 1;
                let mut state = self
                    .changed
                    .wait_while(state, |state| state.jobs[&job_id].finished_at.is_none())
                    .unwrap();
                let job = state.jobs.get_mut(&job_id).unwrap();
                let result = job_result(&job.info).map(|()| job.info.message.clone());
                job.sync_waiters -= 1;
                state.prune_completed_jobs(Instant::now());
                Ok(result?)
            })()),
            DaemonRequest::StartUnmount {
                pool_id,
                drain,
                request_id,
            } => {
                let mut state = self.state.lock().unwrap();
                match self.start_unmount(&mut state, &pool_id, drain, request_id) {
                    Ok((job_id, joined_existing)) => {
                        let job = &state.jobs[&job_id];
                        DaemonResponse::JobAccepted {
                            job: job.info.clone(),
                            effective_drain: job.drain,
                            joined_existing,
                        }
                    }
                    Err(error) => error_response(error),
                }
            }
            DaemonRequest::JobStatus { job_id } => self.job_status(&job_id, false),
            DaemonRequest::ListJobs => self.list_jobs(None, None),
            DaemonRequest::ListJobsPage(ListJobsPageRequest::ListJobs {
                after_job_id,
                limit,
            }) => self.list_jobs(after_job_id, limit),
            DaemonRequest::CancelJob { job_id } => self.job_status(&job_id, true),
            DaemonRequest::Shutdown { drain } => {
                return ControlFlow::Break(response(
                    self.shutdown(drain).map(|()| "Daemon stopped".into()),
                ));
            }
        })
    }

    fn list_mounts(&self) -> DaemonResponse {
        DaemonResponse::Mounts {
            mounts: self
                .state
                .lock()
                .unwrap()
                .mounts
                .iter()
                .filter_map(|(pool_id, slot)| {
                    let (degraded, faulted) = match &slot.phase {
                        MountPhase::Opening => return None,
                        MountPhase::Active(mount) => mount.status(),
                        MountPhase::Draining { status, .. } => *status,
                    };
                    Some(DaemonMountInfo {
                        pool_id: pool_id.clone(),
                        mount_point: slot.mount_point.clone(),
                        degraded,
                        faulted,
                    })
                })
                .collect(),
        }
    }

    fn mount(
        &self,
        mut request: MountRequest,
        open: impl FnOnce(MountRequest) -> Result<M>,
    ) -> Result<String> {
        let pool_id = request.pool_id.clone();
        let mount_point = mount::drive_letter(request.mount_point.trim_end_matches('\\'))
            .unwrap_or(request.mount_point);
        request.mount_point = mount_point.clone();
        {
            let mut state = self.state.lock().unwrap();
            if state.shutdown.is_some() || (self.fast_shutdown)() {
                return Err(io::Error::from(io::ErrorKind::ConnectionAborted).into());
            }
            if let Some(slot) = state.mounts.get(&pool_id) {
                let message = match slot.phase {
                    MountPhase::Active(_) => "pool is already mounted",
                    _ => "pool has a mount operation in progress",
                };
                return Err(io::Error::new(io::ErrorKind::AlreadyExists, message).into());
            }
            if state
                .mounts
                .values()
                .any(|slot| slot.mount_point.eq_ignore_ascii_case(&mount_point))
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("mount point {mount_point} is already in use"),
                )
                .into());
            }
            state.mounts.insert(
                pool_id.clone(),
                MountSlot {
                    mount_point: mount_point.clone(),
                    phase: MountPhase::Opening,
                },
            );
        }
        let opened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(request)))
            .unwrap_or_else(|_| Err(io::Error::other("mount request panicked").into()));
        let mut state = self.state.lock().unwrap();
        let result = match opened {
            Ok(mount) => {
                state.mounts.get_mut(&pool_id).unwrap().phase = MountPhase::Active(mount);
                Ok(format!("Mounted {pool_id} at {mount_point}"))
            }
            Err(error) => {
                state.mounts.remove(&pool_id);
                Err(error)
            }
        };
        self.changed.notify_all();
        result
    }

    fn start_unmount(
        self: &Arc<Self>,
        state: &mut DaemonState<M>,
        pool_id: &str,
        drain: bool,
        request_id: Option<String>,
    ) -> io::Result<(u64, bool)> {
        let now = Instant::now();
        state.prune_completed_jobs(now);
        if let Some(request) = request_id
            .as_ref()
            .and_then(|id| state.request_index.get(id))
        {
            if request.pool_id != pool_id || request.drain != drain {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "Conflict: request_id was already used with a different pool_id or drain option",
                ));
            }
            let job = &state.jobs[&request.job_id];
            debug_assert!(job.finished_at.is_none_or(|at| at >= request.created_at));
            return Ok((request.job_id, job.info.request_id != request_id));
        }
        let alias_bytes = request_id.as_ref().map_or(0, |id| {
            id.len() + pool_id.len() + size_of::<String>() + size_of::<RequestRecord>()
        });
        let (job_id, joined_existing) = match state.mounts.get(pool_id).map(|slot| &slot.phase) {
            Some(MountPhase::Active(_)) if state.shutdown.is_some() || (self.fast_shutdown)() => {
                return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
            }
            Some(MountPhase::Active(_)) => {
                check_alias_capacity(alias_bytes)?;
                (
                    self.launch_job(
                        state,
                        pool_id,
                        drain,
                        DaemonJobKind::Unmount,
                        request_id.clone(),
                    )?,
                    false,
                )
            }
            Some(MountPhase::Draining { job_id, .. }) => {
                check_alias_capacity(state.jobs[job_id].alias_bytes + alias_bytes)?;
                (*job_id, true)
            }
            Some(MountPhase::Opening) => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "mount is in progress",
                ));
            }
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "pool is not mounted",
                ))
            }
        };
        if let Some(request_id) = request_id {
            state.jobs.get_mut(&job_id).unwrap().alias_bytes += alias_bytes;
            state.request_index.insert(
                request_id,
                RequestRecord {
                    job_id,
                    pool_id: pool_id.into(),
                    drain,
                    created_at: now,
                },
            );
        }
        Ok((job_id, joined_existing))
    }

    // Call with the controller locked and an active slot reserved for this pool.
    fn launch_job(
        self: &Arc<Self>,
        state: &mut DaemonState<M>,
        pool_id: &str,
        drain: bool,
        kind: DaemonJobKind,
        request_id: Option<String>,
    ) -> io::Result<u64> {
        let job_id = state.next_job + 1;
        let info = DaemonJobInfo {
            job_id: job_id.to_string(),
            request_id,
            pool_id: pool_id.into(),
            kind,
            state: DaemonJobState::Pending,
            message: String::new(),
        };
        if serde_json::to_vec(&info)
            .expect("serializing job metadata")
            .len()
            > MAX_JOB_METADATA_BYTES
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "job metadata is too large",
            ));
        }
        state.next_job = job_id;
        let slot = state.mounts.get_mut(pool_id).unwrap();
        let MountPhase::Active(mount) = std::mem::replace(&mut slot.phase, MountPhase::Opening)
        else {
            unreachable!("launch_job requires an active mount");
        };
        slot.phase = MountPhase::Draining {
            job_id,
            status: mount.status(),
            mount: Some(mount),
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let controller = Arc::clone(self);
        let worker_pool = pool_id.to_owned();
        let worker_cancel = Arc::clone(&cancel);
        if let Err(error) = thread::Builder::new()
            .name("usbpool-drain".into())
            .spawn(move || controller.run_job(&worker_pool, job_id, drain, &worker_cancel))
        {
            let MountPhase::Draining { mount, .. } = &mut slot.phase else {
                unreachable!();
            };
            slot.phase = MountPhase::Active(mount.take().unwrap());
            return Err(error);
        }
        state.jobs.insert(
            job_id,
            JobRecord {
                info,
                cancel,
                drain,
                finished_at: None,
                sync_waiters: 0,
                alias_bytes: 0,
            },
        );
        Ok(job_id)
    }

    fn run_job(&self, pool_id: &str, job_id: u64, drain: bool, cancel: &AtomicBool) {
        let mount = {
            let mut state = self.state.lock().unwrap();
            let job = &mut state.jobs.get_mut(&job_id).unwrap().info;
            if job.state == DaemonJobState::Pending {
                job.state = DaemonJobState::Running;
            }
            let MountPhase::Draining { mount, .. } =
                &mut state.mounts.get_mut(pool_id).unwrap().phase
            else {
                unreachable!("worker lost the draining slot");
            };
            mount.take().unwrap()
        };
        let cancelled = Cell::new(false);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            mount.close(drain, || {
                let should_cancel = cancel.load(Ordering::Acquire) || (self.fast_shutdown)();
                cancelled.set(cancelled.get() || should_cancel);
                should_cancel
            })
        }));
        let result =
            outcome.unwrap_or_else(|_| Err(io::Error::other("unmount worker panicked").into()));
        let mut state = self.state.lock().unwrap();
        let job = state.jobs.get_mut(&job_id).unwrap();
        (job.info.state, job.info.message) = match result {
            Err(error) => (DaemonJobState::Failed, error.to_string()),
            Ok(warning) => {
                let (state, mut message) = if cancelled.get() {
                    (
                        DaemonJobState::Cancelled,
                        "Unmounted with fast shutdown".into(),
                    )
                } else {
                    (DaemonJobState::Succeeded, format!("Unmounted {pool_id}"))
                };
                if let Some(warning) = warning {
                    eprintln!("usbpool: {warning}");
                    message.push_str(&format!(". {warning}"));
                }
                (state, message)
            }
        };
        if job.info.message.len() > MAX_JOB_MESSAGE_BYTES {
            let end = job
                .info
                .message
                .floor_char_boundary(MAX_JOB_MESSAGE_BYTES - "…".len());
            job.info.message.truncate(end);
            job.info.message.push('…');
            job.info.message.shrink_to_fit();
        }
        let now = Instant::now();
        job.finished_at = Some(now);
        state.mounts.remove(pool_id);
        state.prune_completed_jobs(now);
        self.changed.notify_all();
    }

    fn job_status(&self, job_id: &str, cancel: bool) -> DaemonResponse {
        let mut state = self.state.lock().unwrap();
        state.prune_completed_jobs(Instant::now());
        let Some(job) = job_id
            .parse::<u64>()
            .ok()
            .and_then(|id| state.jobs.get_mut(&id))
            .filter(|job| job.info.job_id == job_id)
        else {
            return error_response(io::Error::new(io::ErrorKind::NotFound, "job not found"));
        };
        if cancel {
            cancel_job(job);
        }
        DaemonResponse::Job {
            job: job.info.clone(),
        }
    }

    fn list_jobs(&self, after_job_id: Option<u64>, limit: Option<usize>) -> DaemonResponse {
        if limit == Some(0) {
            return error_response("ListJobs limit must be greater than zero");
        }
        let mut state = self.state.lock().unwrap();
        state.prune_completed_jobs(Instant::now());
        // Reserve the largest possible envelope, including the wire newline.
        let mut bytes = 1 + serde_json::to_vec(&DaemonResponse::Jobs {
            jobs: Vec::new(),
            next_after_job_id: Some(u64::MAX),
            has_more: true,
        })
        .expect("serializing an empty job page")
        .len();
        let mut jobs = Vec::new();
        let mut cursor = None;
        let mut has_more = false;
        for (job_id, job) in state
            .jobs
            .range((Excluded(after_job_id.unwrap_or(0)), Unbounded))
        {
            if jobs.len() == limit.unwrap_or(usize::MAX) {
                has_more = true;
                break;
            }
            let row_bytes = serde_json::to_vec(&job.info)
                .expect("serializing job metadata")
                .len()
                + usize::from(!jobs.is_empty());
            if bytes + row_bytes > MAX_JOB_LIST_BYTES {
                debug_assert!(!jobs.is_empty(), "one job must fit on a page");
                has_more = true;
                break;
            }
            bytes += row_bytes;
            jobs.push(job.info.clone());
            cursor = Some(*job_id);
        }
        DaemonResponse::Jobs {
            jobs,
            next_after_job_id: cursor.filter(|_| has_more),
            has_more,
        }
    }

    fn shutdown(self: &Arc<Self>, drain: bool) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.shutdown.is_none() {
            let jobs = state
                .mounts
                .values()
                .filter_map(|slot| match &slot.phase {
                    MountPhase::Draining { job_id, .. } => Some(*job_id),
                    _ => None,
                })
                .collect();
            state.shutdown = Some(ShutdownState { drain, jobs });
        }
        state.shutdown.as_mut().unwrap().drain &= drain;
        loop {
            let drain = state.shutdown.as_ref().unwrap().drain && !(self.fast_shutdown)();
            if !drain {
                let DaemonState { mounts, jobs, .. } = &mut *state;
                for slot in mounts.values() {
                    if let MountPhase::Draining { job_id, .. } = &slot.phase {
                        let job = jobs.get_mut(job_id).unwrap();
                        if job.drain {
                            cancel_job(job);
                        }
                    }
                }
            }
            let active: Vec<_> = state
                .mounts
                .iter()
                .filter(|(_, slot)| matches!(slot.phase, MountPhase::Active(_)))
                .map(|(pool_id, _)| pool_id.clone())
                .collect();
            for pool_id in active {
                let job_id =
                    self.launch_job(&mut state, &pool_id, drain, DaemonJobKind::Shutdown, None)?;
                state.shutdown.as_mut().unwrap().jobs.push(job_id);
            }
            if state.mounts.is_empty() {
                break;
            }
            (state, _) = self.changed.wait_timeout(state, SHUTDOWN_POLL).unwrap();
        }
        let errors: Vec<_> = state
            .shutdown
            .as_ref()
            .unwrap()
            .jobs
            .iter()
            .map(|job_id| &state.jobs[job_id].info)
            .filter(|job| job.state == DaemonJobState::Failed)
            .map(|job| format!("unmount {}: {}", job.pool_id, job.message))
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(io::Error::other(errors.join("\n")).into())
        }
    }
}

fn check_alias_capacity(bytes: usize) -> io::Result<()> {
    if bytes > MAX_JOB_ALIAS_BYTES {
        return Err(io::Error::other(
            "request_id storage limit reached for this job",
        ));
    }
    Ok(())
}

fn cancel_job(job: &mut JobRecord) {
    if !job_finished(job.info.state) {
        job.cancel.store(true, Ordering::Release);
        job.info.state = DaemonJobState::Cancelling;
    }
}

fn job_finished(state: DaemonJobState) -> bool {
    matches!(
        state,
        DaemonJobState::Succeeded | DaemonJobState::Failed | DaemonJobState::Cancelled
    )
}

fn job_result(job: &DaemonJobInfo) -> io::Result<()> {
    if job.state == DaemonJobState::Failed {
        return Err(io::Error::other(job.message.clone()));
    }
    Ok(())
}

pub(crate) fn run(pipe: &str, require_usb_backup: bool) -> Result<()> {
    let mut server = IpcServer::bind(pipe)?;
    let _notifications = ShutdownNotifications::register()?;
    let controller = DaemonController::new(fast_shutdown);
    let serving = server.serve_concurrent(fast_shutdown, |request| {
        controller.handle(request, |request| {
            let mut active = ActiveMount::from_request(request)?;
            active.require_usb_backup = require_usb_backup;
            Ok(active)
        })
    });
    drop(server);
    let cleanup = controller.shutdown(false);
    serving?;
    cleanup
}

fn response(result: Result<String>) -> DaemonResponse {
    match result {
        Ok(message) => DaemonResponse::Ok { message },
        Err(error) => error_response(error),
    }
}

fn error_response(error: impl std::fmt::Display) -> DaemonResponse {
    DaemonResponse::Error {
        message: error.to_string(),
    }
}

pub(crate) fn client(pipe: &str, request: DaemonRequest) -> Result<()> {
    let client = IpcClient::new(pipe)?;
    let send = |request: &DaemonRequest| {
        client.request(request).map_err(|error| {
        let detail = if error.kind() == io::ErrorKind::PermissionDenied {
            "access denied (if the daemon is running as Administrator, run this command as Administrator)".into()
        } else {
            error.to_string()
        };
        io::Error::new(
            error.kind(),
            format!("connect or send request to {pipe}: {detail}"),
        )
    })
    };
    let mut request = request;
    loop {
        let response = send(&request)?;
        match (request, response) {
            (DaemonRequest::Ping, DaemonResponse::Pong { pid }) => println!("Pong (PID {pid})"),
            (DaemonRequest::ListMounts, DaemonResponse::Mounts { mounts }) => {
                if mounts.is_empty() {
                    println!("No mounted pools");
                }
                for mount in mounts {
                    println!(
                        "{} {} (degraded: {}, faulted: {})",
                        mount.pool_id, mount.mount_point, mount.degraded, mount.faulted
                    );
                }
            }
            (DaemonRequest::Shutdown { .. }, DaemonResponse::Ok { message }) => {
                println!("{message}")
            }
            (
                DaemonRequest::StartUnmount { .. },
                DaemonResponse::JobAccepted {
                    job,
                    effective_drain,
                    joined_existing,
                },
            ) => {
                print_job(&job);
                if joined_existing {
                    println!("Joined existing job (drain: {effective_drain})");
                }
            }
            (
                DaemonRequest::JobStatus { .. } | DaemonRequest::CancelJob { .. },
                DaemonResponse::Job { job },
            ) => {
                print_job(&job);
            }
            (
                previous @ (DaemonRequest::ListJobs | DaemonRequest::ListJobsPage(_)),
                DaemonResponse::Jobs {
                    jobs,
                    next_after_job_id,
                    has_more,
                },
            ) => {
                for job in &jobs {
                    print_job(job);
                }
                if has_more {
                    let (previous_cursor, limit) = match previous {
                        DaemonRequest::ListJobsPage(ListJobsPageRequest::ListJobs {
                            after_job_id,
                            limit,
                        }) => (after_job_id.unwrap_or(0), limit),
                        _ => (0, None),
                    };
                    let cursor = next_after_job_id
                        .filter(|id| *id > previous_cursor)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "daemon job page cursor did not advance",
                            )
                        })?;
                    request = DaemonRequest::ListJobsPage(ListJobsPageRequest::ListJobs {
                        after_job_id: Some(cursor),
                        limit,
                    });
                    continue;
                }
            }
            (_, DaemonResponse::Error { message }) => return Err(io::Error::other(message).into()),
            (_, response) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected daemon response: {response:?}"),
                )
                .into())
            }
        }
        return Ok(());
    }
}

fn print_job(job: &DaemonJobInfo) {
    print!(
        "{} {} {:?} {:?}",
        job.job_id, job.pool_id, job.kind, job.state
    );
    if let Some(request_id) = &job.request_id {
        print!(" (request {request_id})");
    }
    if !job.message.is_empty() {
        print!(" {}", job.message);
    }
    println!();
}

pub(crate) fn run_degraded(
    disks: &[PathBuf],
    mount_options: MountOptions,
    mut open_options: PoolOpenOptions,
    read_only: bool,
    interval: u64,
    fast_unmount: bool,
    drain_hot: bool,
    require_usb_backup: bool,
) -> Result<()> {
    let disks = degraded_members(open_options.meta_dir_override.as_deref(), disks)?;
    if require_usb_backup && PoolEngine::member_format(&disks)? == usbpool_core::PoolFormat::V5 {
        return Err(usbpool_core::PoolError::UnsupportedV5Operation("USB metadata backup").into());
    }
    if open_options.meta_dir_override.is_none() {
        // Read a surviving manifest to supply the metadata override even if the disk
        // disappears between discovery and opening the pool.
        let manifest = disks
            .iter()
            .find_map(|disk| {
                let file = File::open(disk.join("pool.json")).ok()?;
                serde_json::from_reader::<_, PoolManifest>(io::BufReader::new(file)).ok()
            })
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "no surviving member manifest")
            })?;
        open_options.meta_dir_override = Some(manifest.meta_dir);
    }
    let (send, receive) = mpsc::sync_channel(1);
    let mut interrupted = false;
    ctrlc::set_handler(move || {
        if interrupted {
            FAST_SHUTDOWN.store(true, Ordering::Release);
        } else {
            interrupted = true;
            let _ = send.try_send(());
        }
    })?;
    let pool = Arc::new(mount::open_pool(&disks, open_options, true, read_only)?);
    let mut active = ActiveMount::open(Arc::clone(&pool), mount_options)?;
    active.require_usb_backup = require_usb_backup;
    let drive = active.mount_point.clone();
    let started = Instant::now();
    let initial = pool.stats();
    let missing = pool.missing_members();
    if !missing.is_empty() {
        println!("Missing members: {missing:?}. The pool is read-only.");
    }
    println!(
        "Mounted {} at {drive}\\. Press Ctrl+C to unmount.",
        pool.manifest().pool_name
    );
    if interval == 0 {
        let _ = receive.recv();
    } else {
        let mut previous = initial.clone();
        let mut last = started;
        while let Err(mpsc::RecvTimeoutError::Timeout) =
            receive.recv_timeout(Duration::from_secs(interval))
        {
            let now = Instant::now();
            let current = pool.stats();
            print_stats(&pool, &current, Some((&previous, now.duration_since(last))));
            previous = current;
            last = now;
        }
    }
    drop(receive);
    if let Some(warning) = active.close(!fast_unmount, drain_hot)? {
        eprintln!("usbpool: {warning}");
    }
    println!("Total I/O");
    print_stats(&pool, &pool.stats(), Some((&initial, started.elapsed())));
    println!("Unmounted {drive}");
    Ok(())
}

fn degraded_members(meta: Option<&Path>, disks: &[PathBuf]) -> Result<Vec<PathBuf>> {
    if !disks.is_empty() {
        return Ok(disks.to_vec());
    }
    let meta = meta
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "--meta <DIR> is required for automatic discovery when --disks is omitted",
            )
        })?
        .canonicalize()?;
    let mut pools = scan_pools(&[])?
        .into_iter()
        .filter(|pool| pool.meta_dir.canonicalize().is_ok_and(|path| path == meta));
    let pool = pools.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "no surviving members found for this metadata directory",
        )
    })?;
    if pools.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "multiple pools found for this metadata directory; pass --disks",
        )
        .into());
    }
    Ok(pool
        .found_members
        .into_iter()
        .map(|member| member.root)
        .collect())
}

fn fast_shutdown() -> bool {
    FAST_SHUTDOWN.load(Ordering::Acquire)
}

fn wait_for_fast_shutdown() {
    FAST_SHUTDOWN.store(true, Ordering::Release);
    let (lock, complete) = &SHUTDOWN_COMPLETE;
    let finished = lock.lock().unwrap_or_else(|error| error.into_inner());
    drop(
        complete
            .wait_while(finished, |finished| !*finished)
            .unwrap_or_else(|error| error.into_inner()),
    );
}

unsafe extern "system" fn console_control(event: u32) -> i32 {
    match event {
        CTRL_C_EVENT | CTRL_BREAK_EVENT | CTRL_CLOSE_EVENT | CTRL_SHUTDOWN_EVENT => {
            wait_for_fast_shutdown();
            1
        }
        _ => 0,
    }
}

struct ShutdownNotifications {
    _session_watcher: Option<HotplugWatcher>,
}

impl ShutdownNotifications {
    fn register() -> Result<Self> {
        if unsafe { SetConsoleCtrlHandler(Some(console_control), 1) } == 0 {
            return Err(io::Error::last_os_error().into());
        }
        let mut notifications = Self {
            _session_watcher: None,
        };
        // Windows can deliver shutdown to the session window after WinFsp loads User32.
        notifications._session_watcher = Some(HotplugWatcher::start(|event| {
            if event == HotplugEvent::SystemShutdown {
                wait_for_fast_shutdown();
            }
        })?);
        Ok(notifications)
    }
}

impl Drop for ShutdownNotifications {
    fn drop(&mut self) {
        let (lock, complete) = &SHUTDOWN_COMPLETE;
        *lock.lock().unwrap_or_else(|error| error.into_inner()) = true;
        complete.notify_all();
        unsafe { SetConsoleCtrlHandler(Some(console_control), 0) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::AtomicUsize;

    use tempfile::tempdir;
    use usbpool_core::{PoolInitOptions, PoolOpenOptions};
    use windows_sys::Win32::Storage::FileSystem::GetLogicalDrives;

    const RESPONSIVE: Duration = Duration::from_millis(500);
    const TEST_WAIT: Duration = Duration::from_secs(3);
    static NEXT_PIPE: AtomicUsize = AtomicUsize::new(0);

    #[derive(Default)]
    struct FakeDrain {
        calls: AtomicUsize,
        released: AtomicBool,
        cancelled: AtomicBool,
        hold_fast: bool,
    }

    struct FakeMount(Arc<FakeDrain>);

    impl ManagedMount for FakeMount {
        fn status(&self) -> (bool, bool) {
            (false, false)
        }

        fn close(self, drain: bool, cancelled: impl Fn() -> bool) -> Result<Option<String>> {
            self.0.calls.fetch_add(1, Ordering::AcqRel);
            if drain || self.0.hold_fast {
                wait_for(|| {
                    if cancelled() {
                        self.0.cancelled.store(true, Ordering::Release);
                    }
                    self.0.released.load(Ordering::Acquire).then_some(())
                });
            }
            Ok(None)
        }
    }

    struct TestDaemon {
        client: IpcClient,
        controller: Arc<DaemonController<FakeMount>>,
        fast: Arc<AtomicBool>,
        drains: BTreeMap<String, Arc<FakeDrain>>,
        thread: Option<thread::JoinHandle<io::Result<()>>>,
    }

    impl TestDaemon {
        fn start(
            pools: &[(&str, Arc<FakeDrain>)],
            delay_response: impl Fn(&DaemonRequest) + Send + Sync + 'static,
        ) -> Self {
            let name = format!(
                "WinUsbPoolDaemonTest-{}-{}",
                std::process::id(),
                NEXT_PIPE.fetch_add(1, Ordering::Relaxed)
            );
            let mut server = IpcServer::bind(&name).unwrap();
            let fast = Arc::new(AtomicBool::new(false));
            let controller = DaemonController::new({
                let fast = Arc::clone(&fast);
                move || fast.load(Ordering::Acquire)
            });
            let drains: BTreeMap<_, _> = pools
                .iter()
                .map(|(id, drain)| (id.to_string(), Arc::clone(drain)))
                .collect();
            let thread = thread::spawn({
                let fast = Arc::clone(&fast);
                let controller = Arc::clone(&controller);
                let drains = drains.clone();
                move || -> io::Result<()> {
                    server.serve_concurrent(
                        || fast.load(Ordering::Acquire),
                        |request| {
                            let result = controller.handle(request.clone(), |mount| {
                                Ok(FakeMount(Arc::clone(&drains[&mount.pool_id])))
                            });
                            delay_response(&request);
                            result
                        },
                    )?;
                    controller
                        .shutdown(false)
                        .map_err(|error| io::Error::other(error.to_string()))
                }
            });
            Self {
                client: IpcClient::new(&name).unwrap(),
                controller,
                fast,
                drains,
                thread: Some(thread),
            }
        }

        fn request(&self, request: DaemonRequest) -> DaemonResponse {
            let start = Instant::now();
            let result = self
                .client
                .request_with_timeout(&request, RESPONSIVE)
                .unwrap();
            assert!(
                start.elapsed() < RESPONSIVE,
                "{request:?} took {:?}",
                start.elapsed()
            );
            result
        }

        fn join(&mut self) {
            self.thread.take().unwrap().join().unwrap().unwrap();
        }
    }

    impl Drop for TestDaemon {
        fn drop(&mut self) {
            self.fast.store(true, Ordering::Release);
            for drain in self.drains.values() {
                drain.released.store(true, Ordering::Release);
            }
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn wait_for<T>(mut check: impl FnMut() -> Option<T>) -> T {
        let started = Instant::now();
        loop {
            if let Some(value) = check() {
                return value;
            }
            assert!(
                started.elapsed() < TEST_WAIT,
                "expected transition did not occur"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn mount_request(pool_id: &str, mount_point: &str) -> DaemonRequest {
        DaemonRequest::Mount {
            pool_id: pool_id.into(),
            mount_point: mount_point.into(),
            members: Vec::new(),
            meta_dir: PathBuf::new(),
            degraded: false,
            read_only: false,
            network_mode: false,
        }
    }

    fn start_request(pool_id: &str, request_id: Option<&str>) -> DaemonRequest {
        DaemonRequest::StartUnmount {
            pool_id: pool_id.into(),
            drain: true,
            request_id: request_id.map(str::to_owned),
        }
    }

    fn response_job(response: DaemonResponse) -> DaemonJobInfo {
        match response {
            DaemonResponse::JobAccepted { job, .. } | DaemonResponse::Job { job } => job,
            other => panic!("expected job, got {other:?}"),
        }
    }

    fn get_job(daemon: &TestDaemon, job_id: &str) -> DaemonJobInfo {
        response_job(daemon.request(DaemonRequest::JobStatus {
            job_id: job_id.into(),
        }))
    }

    fn insert_completed_job(
        state: &mut DaemonState<FakeMount>,
        finished_at: Instant,
        message: &str,
    ) -> u64 {
        state.next_job += 1;
        let job_id = state.next_job;
        let request_id = format!("history-{job_id}");
        for id in [request_id.clone(), format!("{request_id}-alias")] {
            state.request_index.insert(
                id,
                RequestRecord {
                    job_id,
                    pool_id: "history".into(),
                    drain: true,
                    created_at: finished_at,
                },
            );
        }
        state.jobs.insert(
            job_id,
            JobRecord {
                info: DaemonJobInfo {
                    job_id: job_id.to_string(),
                    request_id: Some(request_id),
                    pool_id: "history".into(),
                    kind: DaemonJobKind::Unmount,
                    state: DaemonJobState::Succeeded,
                    message: message.into(),
                },
                cancel: Arc::new(AtomicBool::new(false)),
                drain: true,
                finished_at: Some(finished_at),
                sync_waiters: 0,
                alias_bytes: 0,
            },
        );
        job_id
    }

    fn jobs_page(after_job_id: Option<u64>, limit: Option<usize>) -> DaemonRequest {
        DaemonRequest::ListJobsPage(ListJobsPageRequest::ListJobs {
            after_job_id,
            limit,
        })
    }

    #[test]
    fn request_ids_reject_parameter_conflicts_and_join_reports_the_original_drain() {
        let fast_mount = Arc::new(FakeDrain {
            hold_fast: true,
            ..FakeDrain::default()
        });
        let daemon = TestDaemon::start(&[("A", Arc::clone(&fast_mount))], |_| {});
        assert!(matches!(
            daemon.request(mount_request("A", "T:")),
            DaemonResponse::Ok { .. }
        ));
        let original = DaemonRequest::StartUnmount {
            pool_id: "A".into(),
            drain: false,
            request_id: Some("original".into()),
        };
        let DaemonResponse::JobAccepted {
            job,
            effective_drain: false,
            joined_existing: false,
        } = daemon.request(original.clone())
        else {
            panic!("expected a new fast unmount");
        };
        wait_for(|| (fast_mount.calls.load(Ordering::Acquire) == 1).then_some(()));
        for conflict in [
            DaemonRequest::StartUnmount {
                pool_id: "B".into(),
                drain: false,
                request_id: Some("original".into()),
            },
            start_request("A", Some("original")),
        ] {
            assert!(
                matches!(daemon.request(conflict), DaemonResponse::Error { message }
                if message.contains("Conflict"))
            );
        }
        let alias = start_request("A", Some("alias"));
        for request in [alias.clone(), alias] {
            assert!(matches!(
                daemon.request(request),
                DaemonResponse::JobAccepted { job: joined, effective_drain: false, joined_existing: true }
                    if joined.job_id == job.job_id
            ));
        }
        assert!(matches!(
            daemon.request(DaemonRequest::StartUnmount {
                pool_id: "A".into(), drain: false, request_id: Some("alias".into())
            }),
            DaemonResponse::Error { message } if message.contains("Conflict")
        ));
        assert!(matches!(
            daemon.request(original),
            DaemonResponse::JobAccepted { job: replay, effective_drain: false, joined_existing: false }
                if replay.job_id == job.job_id
        ));
        assert_eq!(fast_mount.calls.load(Ordering::Acquire), 1);
    }

    #[test]
    fn job_pages_stay_within_the_wire_budget_and_prune_history_and_aliases() {
        let drain = Arc::new(FakeDrain::default());
        let daemon = TestDaemon::start(&[("live", Arc::clone(&drain))], |_| {});
        assert!(matches!(
            daemon.request(mount_request("live", "T:")),
            DaemonResponse::Ok { .. }
        ));
        let live_request = start_request("live", Some("live"));
        let live_job = response_job(daemon.request(live_request.clone()));
        wait_for(|| (drain.calls.load(Ordering::Acquire) == 1).then_some(()));
        let now = Instant::now();
        {
            let mut state = daemon.controller.state.lock().unwrap();
            let old = now - COMPLETED_JOB_TTL;
            state.request_index.get_mut("live").unwrap().created_at = old;
            insert_completed_job(&mut state, old, "");
            let escaped_message = "\0".repeat(1024);
            for _ in 0..MAX_COMPLETED_JOBS + 3 {
                insert_completed_job(&mut state, now, &escaped_message);
            }
        }
        // A running job can have several retry IDs, but a caller cannot grow
        // its index indefinitely by repeatedly joining with a fresh ID.
        for character in ['a', 'b', 'c'] {
            let alias = character.to_string().repeat(MAX_JOB_ALIAS_BYTES / 4);
            assert!(matches!(
                daemon.request(start_request("live", Some(&alias))),
                DaemonResponse::JobAccepted {
                    joined_existing: true,
                    ..
                }
            ));
        }
        let overflow = "d".repeat(MAX_JOB_ALIAS_BYTES / 4);
        assert!(
            matches!(daemon.request(start_request("live", Some(&overflow))),
            DaemonResponse::Error { message } if message.contains("storage limit"))
        );

        let DaemonResponse::Jobs {
            jobs,
            next_after_job_id,
            has_more,
        } = daemon.request(jobs_page(Some(9), Some(3)))
        else {
            panic!("expected a job page");
        };
        assert_eq!(
            jobs.iter()
                .map(|job| job.job_id.as_str())
                .collect::<Vec<_>>(),
            ["10", "11", "12"]
        );
        assert_eq!(next_after_job_id, Some(12));
        assert!(has_more);
        assert!(matches!(
            daemon.request(jobs_page(None, Some(0))),
            DaemonResponse::Error { .. }
        ));

        let mut pages = 0;
        let mut total_bytes = 0;
        let mut seen = Vec::new();
        let mut request = DaemonRequest::ListJobs;
        loop {
            let page = daemon.client.request(&request).unwrap();
            let wire_bytes = serde_json::to_vec(&page).unwrap().len() + 1;
            assert!(wire_bytes <= MAX_JOB_LIST_BYTES);
            total_bytes += wire_bytes;
            pages += 1;
            let DaemonResponse::Jobs {
                jobs,
                next_after_job_id,
                has_more,
            } = page
            else {
                panic!("expected a job page");
            };
            assert!(!jobs.is_empty());
            seen.extend(jobs.iter().map(|job| job.job_id.parse::<u64>().unwrap()));
            if !has_more {
                assert_eq!(next_after_job_id, None);
                break;
            }
            assert_eq!(next_after_job_id, seen.last().copied());
            assert!(pages < 10);
            request = jobs_page(next_after_job_id, None);
        }
        assert_eq!(
            seen,
            [1].into_iter()
                .chain(6..6 + MAX_COMPLETED_JOBS as u64)
                .collect::<Vec<_>>()
        );
        assert!(total_bytes > 1024 * 1024);
        {
            let mut state = daemon.controller.state.lock().unwrap();
            assert_eq!(state.jobs.len(), MAX_COMPLETED_JOBS + 1);
            assert_eq!(state.request_index.len(), MAX_COMPLETED_JOBS * 2 + 4);
            assert!(!state.request_index.contains_key("history-2-alias"));
            assert!(!state.request_index.contains_key("history-5-alias"));
            state.prune_completed_jobs(now + COMPLETED_JOB_TTL - Duration::from_secs(1));
            assert_eq!(state.jobs.len(), MAX_COMPLETED_JOBS + 1);
        }
        assert!(matches!(
            daemon.request(start_request("history", Some("history-6-alias"))),
            DaemonResponse::JobAccepted { job, joined_existing: true, .. }
                if job.job_id == "6" && job.state == DaemonJobState::Succeeded
        ));
        {
            let mut state = daemon.controller.state.lock().unwrap();
            state.prune_completed_jobs(now + COMPLETED_JOB_TTL);
            assert_eq!(state.jobs.len(), 1);
            assert_eq!(state.request_index.len(), 4);
        }
        assert_eq!(
            get_job(&daemon, &live_job.job_id).state,
            DaemonJobState::Running
        );
        assert_eq!(
            response_job(daemon.request(live_request)).job_id,
            live_job.job_id
        );
        assert!(matches!(
            daemon.request(start_request("history", Some("history-6-alias"))),
            DaemonResponse::Error { .. }
        ));
    }

    #[test]
    fn completed_job_survives_history_pressure_until_synchronous_waiter_reads_it() {
        let drain = Arc::new(FakeDrain::default());
        let daemon = TestDaemon::start(&[("live", Arc::clone(&drain))], |_| {});
        assert!(matches!(
            daemon.request(mount_request("live", "T:")),
            DaemonResponse::Ok { .. }
        ));
        // Give the fixture newer timestamps so the real job is the first
        // eviction candidate as soon as its synchronous waiter releases it.
        let newer = Instant::now() + Duration::from_secs(60);
        {
            let mut state = daemon.controller.state.lock().unwrap();
            for _ in 0..MAX_COMPLETED_JOBS {
                insert_completed_job(&mut state, newer, "");
            }
        }
        thread::scope(|scope| {
            let client = &daemon.client;
            let waiter = scope.spawn(move || {
                client.request_with_timeout(
                    &DaemonRequest::Unmount {
                        pool_id: "live".into(),
                        drain: true,
                    },
                    TEST_WAIT,
                )
            });
            let job_id = MAX_COMPLETED_JOBS as u64 + 1;
            wait_for(|| {
                let state = daemon.controller.state.lock().unwrap();
                state
                    .jobs
                    .get(&job_id)
                    .filter(|job| job.sync_waiters == 1)
                    .map(|_| ())
            });
            drain.released.store(true, Ordering::Release);
            assert!(
                matches!(waiter.join().unwrap().unwrap(), DaemonResponse::Ok { message }
                if message == "Unmounted live")
            );
            assert!(matches!(
                daemon.request(DaemonRequest::JobStatus {
                    job_id: job_id.to_string()
                }),
                DaemonResponse::Error { .. }
            ));
        });
    }

    #[test]
    fn other_pools_remain_responsive_and_timed_out_requests_reuse_the_job() {
        let a = Arc::new(FakeDrain::default());
        let b = Arc::new(FakeDrain::default());
        let c = Arc::new(FakeDrain::default());
        b.released.store(true, Ordering::Release);
        c.released.store(true, Ordering::Release);
        let reply_delayed = Arc::new(AtomicBool::new(false));
        let resume_reply = Arc::new(AtomicBool::new(false));
        let daemon = TestDaemon::start(
            &[
                ("A", Arc::clone(&a)),
                ("B", Arc::clone(&b)),
                ("C", Arc::clone(&c)),
            ],
            {
                let reply_delayed = Arc::clone(&reply_delayed);
                let resume_reply = Arc::clone(&resume_reply);
                move |request| {
                    if matches!(request, DaemonRequest::StartUnmount { request_id: Some(id), .. } if id == "original")
                        && !reply_delayed.swap(true, Ordering::AcqRel)
                    {
                        wait_for(|| resume_reply.load(Ordering::Acquire).then_some(()));
                    }
                }
            },
        );
        assert!(matches!(
            daemon.request(mount_request("A", "T:")),
            DaemonResponse::Ok { .. }
        ));
        let original = start_request("A", Some("original"));
        let result = daemon
            .client
            .request_with_timeout(&original, Duration::from_millis(150));
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        wait_for(|| reply_delayed.load(Ordering::Acquire).then_some(()));
        wait_for(|| (a.calls.load(Ordering::Acquire) == 1).then_some(()));

        let job = response_job(daemon.request(original.clone()));
        let alias = start_request("A", Some("alias"));
        assert_eq!(
            response_job(daemon.request(alias.clone())).job_id,
            job.job_id
        );
        assert_eq!(
            response_job(daemon.request(start_request("A", None))).job_id,
            job.job_id
        );
        resume_reply.store(true, Ordering::Release);
        assert_eq!(job.state, DaemonJobState::Running);
        assert_eq!(get_job(&daemon, &job.job_id), job);
        assert_eq!(
            daemon.request(DaemonRequest::ListJobs),
            DaemonResponse::Jobs {
                jobs: vec![job.clone()],
                next_after_job_id: None,
                has_more: false,
            }
        );
        assert!(matches!(
            daemon.request(DaemonRequest::Ping),
            DaemonResponse::Pong { .. }
        ));
        assert!(matches!(
            daemon.request(mount_request("A", "W:")),
            DaemonResponse::Error { .. }
        ));
        assert!(matches!(
            daemon.request(mount_request("B", "t:\\")),
            DaemonResponse::Error { .. }
        ));
        assert!(matches!(
            daemon.request(mount_request("B", "U:")),
            DaemonResponse::Ok { .. }
        ));
        assert!(matches!(
            daemon.request(mount_request("C", "V:")),
            DaemonResponse::Ok { .. }
        ));
        let DaemonResponse::Mounts { mounts } = daemon.request(DaemonRequest::ListMounts) else {
            panic!("expected mount list");
        };
        assert_eq!(
            mounts
                .iter()
                .map(|mount| mount.pool_id.as_str())
                .collect::<Vec<_>>(),
            ["A", "B", "C"]
        );

        thread::scope(|scope| {
            let client = &daemon.client;
            let synchronous_a = scope.spawn(move || {
                client.request_with_timeout(
                    &DaemonRequest::Unmount {
                        pool_id: "A".into(),
                        drain: true,
                    },
                    RESPONSIVE,
                )
            });
            assert!(matches!(
                daemon.request(DaemonRequest::Unmount {
                    pool_id: "B".into(),
                    drain: true
                }),
                DaemonResponse::Ok { .. }
            ));
            let job_c = response_job(daemon.request(start_request("C", None)));
            wait_for(|| job_finished(get_job(&daemon, &job_c.job_id).state).then_some(()));
            assert_eq!(
                synchronous_a.join().unwrap().unwrap_err().kind(),
                io::ErrorKind::TimedOut,
            );
        });

        a.released.store(true, Ordering::Release);
        let completed = wait_for(|| {
            let info = get_job(&daemon, &job.job_id);
            job_finished(info.state).then_some(info)
        });
        assert_eq!(completed.state, DaemonJobState::Succeeded);
        assert_eq!(response_job(daemon.request(original)), completed);
        assert_eq!(response_job(daemon.request(alias)), completed);
        assert_eq!(a.calls.load(Ordering::Acquire), 1);
        assert_eq!(b.calls.load(Ordering::Acquire), 1);
        assert_eq!(c.calls.load(Ordering::Acquire), 1);
    }

    #[test]
    fn cancelling_a_job_while_shutdown_is_joining_it_closes_each_pool_once() {
        let a = Arc::new(FakeDrain::default());
        let b = Arc::new(FakeDrain::default());
        b.released.store(true, Ordering::Release);
        let mut daemon = TestDaemon::start(&[("A", Arc::clone(&a)), ("B", Arc::clone(&b))], |_| {});
        assert!(matches!(
            daemon.request(mount_request("A", "T:")),
            DaemonResponse::Ok { .. }
        ));
        assert!(matches!(
            daemon.request(mount_request("B", "U:")),
            DaemonResponse::Ok { .. }
        ));
        let a_job = response_job(daemon.request(start_request("A", None)));
        wait_for(|| (a.calls.load(Ordering::Acquire) == 1).then_some(()));

        thread::scope(|scope| {
            let client = &daemon.client;
            let stop = scope.spawn(move || {
                client.request_with_timeout(&DaemonRequest::Shutdown { drain: true }, TEST_WAIT)
            });
            let b_job = wait_for(|| {
                let DaemonResponse::Jobs { jobs, .. } = daemon.request(DaemonRequest::ListJobs)
                else {
                    panic!("expected job list");
                };
                jobs.into_iter().find(|job| job.pool_id == "B")
            });
            assert_eq!(b_job.kind, DaemonJobKind::Shutdown);
            wait_for(|| job_finished(get_job(&daemon, &b_job.job_id).state).then_some(()));
            {
                let mut state = daemon.controller.state.lock().unwrap();
                let job_id = b_job.job_id.parse::<u64>().unwrap();
                state.jobs.get_mut(&job_id).unwrap().finished_at =
                    Some(Instant::now() - COMPLETED_JOB_TTL);
            }
            assert_eq!(
                get_job(&daemon, &b_job.job_id).state,
                DaemonJobState::Succeeded
            );
            let cancelling = response_job(daemon.request(DaemonRequest::CancelJob {
                job_id: a_job.job_id.clone(),
            }));
            assert_eq!(cancelling.state, DaemonJobState::Cancelling);
            wait_for(|| a.cancelled.load(Ordering::Acquire).then_some(()));
            assert!(!stop.is_finished());
            a.released.store(true, Ordering::Release);
            assert_eq!(
                stop.join().unwrap().unwrap(),
                DaemonResponse::Ok {
                    message: "Daemon stopped".into()
                },
            );
        });
        daemon.join();
        assert_eq!(
            response_job(daemon.controller.job_status(&a_job.job_id, false)).state,
            DaemonJobState::Cancelled
        );
        assert_eq!(a.calls.load(Ordering::Acquire), 1);
        assert_eq!(b.calls.load(Ordering::Acquire), 1);
    }

    #[test]
    fn system_fast_shutdown_cancels_and_joins_an_existing_drain() {
        let a = Arc::new(FakeDrain::default());
        let b = Arc::new(FakeDrain::default());
        let mut daemon = TestDaemon::start(&[("A", Arc::clone(&a)), ("B", Arc::clone(&b))], |_| {});
        assert!(matches!(
            daemon.request(mount_request("A", "T:")),
            DaemonResponse::Ok { .. }
        ));
        assert!(matches!(
            daemon.request(mount_request("B", "U:")),
            DaemonResponse::Ok { .. }
        ));
        let a_job = response_job(daemon.request(start_request("A", None)));
        wait_for(|| (a.calls.load(Ordering::Acquire) == 1).then_some(()));
        daemon.fast.store(true, Ordering::Release);
        wait_for(|| a.cancelled.load(Ordering::Acquire).then_some(()));
        a.released.store(true, Ordering::Release);
        daemon.join();
        assert_eq!(
            response_job(daemon.controller.job_status(&a_job.job_id, false)).state,
            DaemonJobState::Cancelled
        );
        assert_eq!(a.calls.load(Ordering::Acquire), 1);
        assert_eq!(b.calls.load(Ordering::Acquire), 1);
    }

    #[test]
    fn duplicate_mount_point_is_rejected_before_metadata_open_and_close_detaches_host() {
        // ActiveMount must stop WinFsp before evaluating shutdown state, while the detached engine remains usable until close chooses and completes its shutdown mode.
        let temp = tempdir().unwrap();
        let member = temp.path().join("member");
        let members = [member];
        PoolEngine::init(
            &members,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                reserve_percent: 0,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let pool =
            Arc::new(PoolEngine::open_with_options(&members, PoolOpenOptions::default()).unwrap());
        let mounted_pool_id = pool.manifest().pool_id.clone();
        let entry = pool.create_file("shutdown-order.bin", 0).unwrap();
        pool.write_at(
            entry.id,
            0,
            b"pending data remains available while detached",
        )
        .unwrap();

        let drives = unsafe { GetLogicalDrives() };
        assert_ne!(drives, 0, "{}", io::Error::last_os_error());
        let letter = (b'H'..=b'Z')
            .rev()
            .find(|letter| drives & (1 << (letter - b'A')) == 0)
            .expect("no free drive letter from H: through Z:");
        let mount_point = format!("{}:", char::from(letter));
        let normalized_mount_point = mount_point.clone();
        let drive_bit = 1 << (letter - b'A');
        let active = ActiveMount::open(
            Arc::clone(&pool),
            MountOptions {
                mount_point,
                volume_label: Some("USBPOOL ORDER TEST".into()),
                debug: false,
                network_mode: false,
            },
        )
        .unwrap();
        assert_ne!(unsafe { GetLogicalDrives() } & drive_bit, 0);

        // F-04: reject a second Mount for the same normalized drive without regard to case before opening its member or metadata paths. This protects the active mount even when the duplicate request has unavailable metadata.
        let controller = DaemonController::new(|| false);
        assert_ne!(mounted_pool_id, "different-pool");
        controller.state.lock().unwrap().mounts.insert(
            mounted_pool_id.clone(),
            MountSlot {
                mount_point: normalized_mount_point.clone(),
                phase: MountPhase::Active(active),
            },
        );
        let duplicate = controller.handle(
            DaemonRequest::Mount {
                pool_id: "different-pool".into(),
                mount_point: format!("{}:\\", char::from(letter).to_ascii_lowercase()),
                members: vec![temp.path().join("missing-member")],
                meta_dir: temp.path().join("missing-meta"),
                degraded: false,
                read_only: false,
                network_mode: false,
            },
            ActiveMount::from_request,
        );
        match duplicate {
            ControlFlow::Continue(DaemonResponse::Error { message }) => assert!(
                message.contains(&format!(
                    "mount point {normalized_mount_point} is already in use"
                )),
                "duplicate mount was not rejected before opening invalid metadata: {message}"
            ),
            response => panic!("duplicate mount unexpectedly succeeded: {response:?}"),
        }
        let active = {
            let mut state = controller.state.lock().unwrap();
            assert_eq!(
                state.mounts.len(),
                1,
                "duplicate request changed active mounts"
            );
            let MountPhase::Active(active) = state.mounts.remove(&mounted_pool_id).unwrap().phase
            else {
                panic!("duplicate request changed the mount phase");
            };
            active
        };
        let predicate_called = AtomicBool::new(false);

        active
            .close_with_fast_shutdown(true, false, || {
                if !predicate_called.swap(true, Ordering::AcqRel) {
                    assert_eq!(
                        unsafe { GetLogicalDrives() } & drive_bit,
                        0,
                        "shutdown predicate ran while the WinFsp drive was still mounted"
                    );
                    assert_eq!(
                        pool.stat_id(entry.id).unwrap().id,
                        entry.id,
                        "detaching the WinFsp host also closed the pool engine"
                    );
                }
                true
            })
            .unwrap();

        assert!(predicate_called.load(Ordering::Acquire));
        assert_eq!(unsafe { GetLogicalDrives() } & drive_bit, 0);
        assert!(
            pool.stat_id(entry.id).is_err(),
            "pool engine remained open after close"
        );
    }
}
