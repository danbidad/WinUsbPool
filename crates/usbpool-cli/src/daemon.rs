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
use usbpool_win::ipc::{DaemonMountInfo, DaemonRequest, DaemonResponse, IpcClient, IpcServer};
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
                        let shutdown = pool.shutdown_with_mode(result.is_ok() && !fast_shutdown());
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

pub(crate) fn run(pipe: &str) -> Result<()> {
    let mut server = IpcServer::bind(pipe)?;
    let _notifications = ShutdownNotifications::register()?;
    let mut mounts = BTreeMap::new();
    let mut shutdown = Ok(());
    let serving = server.serve(fast_shutdown, |request| match request {
        DaemonRequest::Shutdown { drain } => {
            shutdown = close_mounts(&mut mounts, drain);
            ControlFlow::Break(match &shutdown {
                Ok(()) => DaemonResponse::Ok {
                    message: "Daemon stopped".into(),
                },
                Err(error) => DaemonResponse::Error {
                    message: error.to_string(),
                },
            })
        }
        request => ControlFlow::Continue(handle_request(&mut mounts, request)),
    });
    drop(server);
    let cleanup = close_mounts(&mut mounts, false);
    serving?;
    shutdown?;
    cleanup
}

fn close_mounts(mounts: &mut BTreeMap<String, ActiveMount>, drain: bool) -> Result<()> {
    let mut errors = Vec::new();
    for (pool_id, active) in std::mem::take(mounts) {
        if let Err(error) = active.close(drain, false) {
            errors.push(format!("unmount {pool_id}: {error}"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(io::Error::other(errors.join("\n")).into())
    }
}

fn handle_request(
    mounts: &mut BTreeMap<String, ActiveMount>,
    request: DaemonRequest,
) -> DaemonResponse {
    match request {
        DaemonRequest::Ping => DaemonResponse::Pong {
            pid: std::process::id(),
        },
        DaemonRequest::ListMounts => DaemonResponse::Mounts {
            mounts: mounts
                .iter()
                .map(|(pool_id, active)| DaemonMountInfo {
                    pool_id: pool_id.clone(),
                    mount_point: active.mount_point.clone(),
                    degraded: active.pool.is_degraded(),
                    faulted: active.pool.is_faulted(),
                })
                .collect(),
        },
        DaemonRequest::Mount {
            pool_id,
            mount_point,
            members,
            meta_dir,
            degraded,
            network_mode,
        } => response((|| {
            if mounts.contains_key(&pool_id) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "pool is already mounted",
                )
                .into());
            }
            let mount_point =
                mount::drive_letter(mount_point.trim_end_matches('\\')).unwrap_or(mount_point);
            if mounts
                .values()
                .any(|active| active.mount_point.eq_ignore_ascii_case(&mount_point))
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("mount point {mount_point} is already in use"),
                )
                .into());
            }
            let members = if degraded {
                degraded_members(Some(&meta_dir), &members)?
            } else {
                crate::member_paths(Some(&meta_dir), &members, &[])?
            };
            let options = PoolOpenOptions {
                meta_dir_override: Some(meta_dir),
                usb3_member_roots: usbpool_win::volumes::usb3_member_roots(&members),
                ..PoolOpenOptions::default()
            };
            let pool = if degraded {
                PoolEngine::open_degraded(&members, options)?
            } else {
                PoolEngine::open_with_options(&members, options)?
            };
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
            let active = ActiveMount::open(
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
            })?;
            let message = format!("Mounted {pool_id} at {}", active.mount_point);
            mounts.insert(pool_id, active);
            Ok(message)
        })()),
        DaemonRequest::Unmount { pool_id, drain } => response((|| {
            let active = mounts
                .remove(&pool_id)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "pool is not mounted"))?;
            active.close(drain, false)?;
            Ok(format!("Unmounted {pool_id}"))
        })()),
        DaemonRequest::Shutdown { .. } => unreachable!("shutdown is handled by the server loop"),
    }
}

fn response(result: Result<String>) -> DaemonResponse {
    match result {
        Ok(message) => DaemonResponse::Ok { message },
        Err(error) => DaemonResponse::Error {
            message: error.to_string(),
        },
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
    open_options.usb3_member_roots = usbpool_win::volumes::usb3_member_roots(&disks);
    let pool = Arc::new(PoolEngine::open_degraded(&disks, open_options)?);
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

    use std::sync::atomic::AtomicBool;

    use tempfile::tempdir;
    use usbpool_core::{PoolInitOptions, PoolOpenOptions};
    use windows_sys::Win32::Storage::FileSystem::GetLogicalDrives;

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
        let pool = Arc::new(PoolEngine::open_with_options(&members, PoolOpenOptions::default()).unwrap());
        let mounted_pool_id = pool.manifest().pool_id.clone();
        let entry = pool.create_file("shutdown-order.bin", 0).unwrap();
        pool.write_at(entry.id, 0, b"pending data remains available while detached")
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
        let mut mounts = BTreeMap::new();
        assert_ne!(mounted_pool_id, "different-pool");
        mounts.insert(mounted_pool_id.clone(), active);
        let duplicate = handle_request(
            &mut mounts,
            DaemonRequest::Mount {
                pool_id: "different-pool".into(),
                mount_point: format!("{}:\\", char::from(letter).to_ascii_lowercase()),
                members: vec![temp.path().join("missing-member")],
                meta_dir: temp.path().join("missing-meta"),
                degraded: false,
                network_mode: false,
            },
        );
        match duplicate {
            DaemonResponse::Error { message } => assert!(
                message.contains(&format!("mount point {normalized_mount_point} is already in use")),
                "duplicate mount was not rejected before opening invalid metadata: {message}"
            ),
            response => panic!("duplicate mount unexpectedly succeeded: {response:?}"),
        }
        assert_eq!(mounts.len(), 1, "duplicate request changed active mounts");
        let active = mounts.remove(&mounted_pool_id).unwrap();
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
        assert!(pool.stat_id(entry.id).is_err(), "pool engine remained open after close");
    }
}
