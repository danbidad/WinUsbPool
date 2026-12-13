use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_core::{scan_pools, PoolEngine, PoolManifest, PoolOpenOptions};
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::hotplug::{HotplugEvent, HotplugWatcher};
use usbpool_win::ipc::{
    DaemonJobInfo, DaemonJobKind, DaemonJobState, DaemonMountInfo, DaemonRequest, DaemonResponse,
    IpcClient, IpcServer,
};
use windows_sys::Win32::System::Console::{
    SetConsoleCtrlHandler, CTRL_BREAK_EVENT, CTRL_CLOSE_EVENT, CTRL_C_EVENT, CTRL_SHUTDOWN_EVENT,
};

use crate::{mount, print_stats, Result};

const SHUTDOWN_POLL: Duration = Duration::from_millis(20);
static FAST_SHUTDOWN: AtomicBool = AtomicBool::new(false);
static SHUTDOWN_COMPLETE: (Mutex<bool>, Condvar) = (Mutex::new(false), Condvar::new());

struct ActiveMount {
    mount_point: String,
    pool: Arc<PoolEngine>,
    mounted: MountedPool,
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
        })
    }

    fn close(self, drain: bool, drain_hot: bool) -> Result<()> {
        self.close_with_fast_shutdown(drain, drain_hot, fast_shutdown)
    }

    fn close_with_fast_shutdown(
        self,
        drain: bool,
        drain_hot: bool,
        fast_shutdown: impl Fn() -> bool,
    ) -> Result<()> {
        let pool = self.mounted.detach_host();
        if !drain || fast_shutdown() {
            return Ok(pool.shutdown_with_mode(false)?);
        }
        if pool.is_degraded() {
            return Ok(pool.shutdown_with_mode(false)?);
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
                    return Ok(pool.shutdown_with_mode(false)?);
                }
                match receive.recv_timeout(SHUTDOWN_POLL) {
                    Ok(result) => {
                        if fast_shutdown() {
                            return Ok(pool.shutdown_with_mode(false)?);
                        }
                        let shutdown = pool.shutdown_with_mode(result.is_ok());
                        result?;
                        return Ok(shutdown?);
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(error) => {
                        pool.shutdown_with_mode(false)?;
                        return Err(error.into());
                    }
                }
            }
        })
    }
}

trait ManagedMount: Send + 'static {
    fn status(&self) -> (bool, bool);
    fn close(self, drain: bool, cancelled: impl Fn() -> bool) -> Result<()>;
}

impl ManagedMount for ActiveMount {
    fn status(&self) -> (bool, bool) {
        (self.pool.is_degraded(), self.pool.is_faulted())
    }

    fn close(self, drain: bool, cancelled: impl Fn() -> bool) -> Result<()> {
        self.close_with_fast_shutdown(drain, false, cancelled)
    }
}

struct MountRequest {
    pool_id: String,
    mount_point: String,
    members: Vec<PathBuf>,
    meta_dir: PathBuf,
    degraded: bool,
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
        let pool = mount::open_pool(&members, options, degraded)?;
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
        job_id: String,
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
}

struct ShutdownState {
    drain: bool,
    jobs: Vec<String>,
}

struct DaemonState<M> {
    mounts: BTreeMap<String, MountSlot<M>>,
    jobs: BTreeMap<String, JobRecord>,
    request_index: BTreeMap<String, String>,
    next_job: u64,
    shutdown: Option<ShutdownState>,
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
                network_mode,
            } => response(self.mount(
                MountRequest {
                    pool_id,
                    mount_point,
                    members,
                    meta_dir,
                    degraded,
                    network_mode,
                },
                open,
            )),
            DaemonRequest::Unmount { pool_id, drain } => response((|| {
                let job = self.start_unmount(&pool_id, drain, None)?;
                let state = self.state.lock().unwrap();
                let state = self
                    .changed
                    .wait_while(state, |state| {
                        !job_finished(state.jobs[&job.job_id].info.state)
                    })
                    .unwrap();
                let info = &state.jobs[&job.job_id].info;
                job_result(info)?;
                Ok(format!("Unmounted {pool_id}"))
            })()),
            DaemonRequest::StartUnmount {
                pool_id,
                drain,
                request_id,
            } => match self.start_unmount(&pool_id, drain, request_id) {
                Ok(job) => DaemonResponse::JobAccepted { job },
                Err(error) => error_response(error),
            },
            DaemonRequest::JobStatus { job_id } => self.job_status(&job_id, false),
            DaemonRequest::ListJobs => DaemonResponse::Jobs {
                jobs: self
                    .state
                    .lock()
                    .unwrap()
                    .jobs
                    .values()
                    .map(|job| job.info.clone())
                    .collect(),
            },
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
        pool_id: &str,
        drain: bool,
        request_id: Option<String>,
    ) -> io::Result<DaemonJobInfo> {
        let mut state = self.state.lock().unwrap();
        if let Some(job_id) = request_id
            .as_ref()
            .and_then(|id| state.request_index.get(id))
        {
            return Ok(state.jobs[job_id].info.clone());
        }
        let job_id = match state.mounts.get(pool_id).map(|slot| &slot.phase) {
            Some(MountPhase::Active(_)) if state.shutdown.is_some() || (self.fast_shutdown)() => {
                return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
            }
            Some(MountPhase::Active(_)) => self.launch_job(
                &mut state,
                pool_id,
                drain,
                DaemonJobKind::Unmount,
                request_id.clone(),
            )?,
            Some(MountPhase::Draining { job_id, .. }) => job_id.clone(),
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
            state.request_index.insert(request_id, job_id.clone());
        }
        Ok(state.jobs[&job_id].info.clone())
    }

    // Call with the controller locked and an active slot reserved for this pool.
    fn launch_job(
        self: &Arc<Self>,
        state: &mut DaemonState<M>,
        pool_id: &str,
        drain: bool,
        kind: DaemonJobKind,
        request_id: Option<String>,
    ) -> io::Result<String> {
        state.next_job += 1;
        let job_id = state.next_job.to_string();
        let slot = state.mounts.get_mut(pool_id).unwrap();
        let MountPhase::Active(mount) = std::mem::replace(&mut slot.phase, MountPhase::Opening)
        else {
            unreachable!("launch_job requires an active mount");
        };
        slot.phase = MountPhase::Draining {
            job_id: job_id.clone(),
            status: mount.status(),
            mount: Some(mount),
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let controller = Arc::clone(self);
        let worker_pool = pool_id.to_owned();
        let worker_job = job_id.clone();
        let worker_cancel = Arc::clone(&cancel);
        if let Err(error) = thread::Builder::new()
            .name("usbpool-drain".into())
            .spawn(move || controller.run_job(&worker_pool, &worker_job, drain, &worker_cancel))
        {
            let MountPhase::Draining { mount, .. } = &mut slot.phase else {
                unreachable!();
            };
            slot.phase = MountPhase::Active(mount.take().unwrap());
            return Err(error);
        }
        state.jobs.insert(
            job_id.clone(),
            JobRecord {
                info: DaemonJobInfo {
                    job_id: job_id.clone(),
                    request_id,
                    pool_id: pool_id.into(),
                    kind,
                    state: DaemonJobState::Pending,
                    message: String::new(),
                },
                cancel,
                drain,
            },
        );
        Ok(job_id)
    }

    fn run_job(&self, pool_id: &str, job_id: &str, drain: bool, cancel: &AtomicBool) {
        let mount = {
            let mut state = self.state.lock().unwrap();
            let job = &mut state.jobs.get_mut(job_id).unwrap().info;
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
        let job = &mut state.jobs.get_mut(job_id).unwrap().info;
        (job.state, job.message) = match result {
            Err(error) => (DaemonJobState::Failed, error.to_string()),
            Ok(()) if cancelled.get() => (
                DaemonJobState::Cancelled,
                "Unmounted with fast shutdown".into(),
            ),
            Ok(()) => (DaemonJobState::Succeeded, format!("Unmounted {pool_id}")),
        };
        state.mounts.remove(pool_id);
        self.changed.notify_all();
    }

    fn job_status(&self, job_id: &str, cancel: bool) -> DaemonResponse {
        let mut state = self.state.lock().unwrap();
        let Some(job) = state.jobs.get_mut(job_id) else {
            return error_response(io::Error::new(io::ErrorKind::NotFound, "job not found"));
        };
        if cancel {
            cancel_job(job);
        }
        DaemonResponse::Job {
            job: job.info.clone(),
        }
    }

    fn shutdown(self: &Arc<Self>, drain: bool) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.shutdown.is_none() {
            let jobs = state
                .mounts
                .values()
                .filter_map(|slot| match &slot.phase {
                    MountPhase::Draining { job_id, .. } => Some(job_id.clone()),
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

pub(crate) fn run(pipe: &str) -> Result<()> {
    let mut server = IpcServer::bind(pipe)?;
    let _notifications = ShutdownNotifications::register()?;
    let controller = DaemonController::new(fast_shutdown);
    let serving = server.serve_concurrent(fast_shutdown, |request| {
        controller.handle(request, ActiveMount::from_request)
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
    let response = IpcClient::new(pipe)?.request(&request).map_err(|error| {
        let detail = if error.kind() == io::ErrorKind::PermissionDenied {
            "access denied (if the daemon is running as Administrator, run this command as Administrator)".into()
        } else {
            error.to_string()
        };
        io::Error::new(
            error.kind(),
            format!("connect or send request to {pipe}: {detail}"),
        )
    })?;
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
        (DaemonRequest::Shutdown { .. }, DaemonResponse::Ok { message }) => println!("{message}"),
        (DaemonRequest::StartUnmount { .. }, DaemonResponse::JobAccepted { job })
        | (
            DaemonRequest::JobStatus { .. } | DaemonRequest::CancelJob { .. },
            DaemonResponse::Job { job },
        ) => {
            print_job(&job);
        }
        (DaemonRequest::ListJobs, DaemonResponse::Jobs { jobs }) => {
            for job in &jobs {
                print_job(job);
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
    Ok(())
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
    interval: u64,
    fast_unmount: bool,
    drain_hot: bool,
) -> Result<()> {
    let disks = degraded_members(open_options.meta_dir_override.as_deref(), disks)?;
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
    let pool = Arc::new(mount::open_pool(&disks, open_options, true)?);
    let active = ActiveMount::open(Arc::clone(&pool), mount_options)?;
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
    active.close(!fast_unmount, drain_hot)?;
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
    }

    struct FakeMount(Arc<FakeDrain>);

    impl ManagedMount for FakeMount {
        fn status(&self) -> (bool, bool) {
            (false, false)
        }

        fn close(self, drain: bool, cancelled: impl Fn() -> bool) -> Result<()> {
            self.0.calls.fetch_add(1, Ordering::AcqRel);
            if drain {
                wait_for(|| {
                    if cancelled() {
                        self.0.cancelled.store(true, Ordering::Release);
                    }
                    self.0.released.load(Ordering::Acquire).then_some(())
                });
            }
            Ok(())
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
            DaemonResponse::JobAccepted { job } | DaemonResponse::Job { job } => job,
            other => panic!("expected job, got {other:?}"),
        }
    }

    fn get_job(daemon: &TestDaemon, job_id: &str) -> DaemonJobInfo {
        response_job(daemon.request(DaemonRequest::JobStatus {
            job_id: job_id.into(),
        }))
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
                jobs: vec![job.clone()]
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
                let DaemonResponse::Jobs { jobs } = daemon.request(DaemonRequest::ListJobs) else {
                    panic!("expected job list");
                };
                jobs.into_iter().find(|job| job.pool_id == "B")
            });
            assert_eq!(b_job.kind, DaemonJobKind::Shutdown);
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
