use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use usbpool_app::drain::{drain_and_shutdown, DrainOptions};
use usbpool_core::{PoolEngine, PoolOpenOptions, ShutdownReport};
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::hotplug::{HotplugEvent, HotplugWatcher};
use usbpool_win::ipc::IpcServer;
use windows_sys::Win32::System::Console::{
    SetConsoleCtrlHandler, CTRL_BREAK_EVENT, CTRL_CLOSE_EVENT, CTRL_C_EVENT, CTRL_SHUTDOWN_EVENT,
};

use super::SHUTDOWN_POLL;
use crate::commands::{member_paths, open_engine, test_device_identity_overrides};
use crate::format::{
    engine_error, engine_labels, print_missing_members, print_shutdown, print_stats,
};
use crate::Result;

use super::jobs::{DaemonController, ManagedMount, MountRequest};
static FAST_SHUTDOWN: AtomicBool = AtomicBool::new(false);
static SHUTDOWN_COMPLETE: (Mutex<bool>, Condvar) = (Mutex::new(false), Condvar::new());

pub(super) struct ActiveMount {
    mount_point: String,
    pool: Arc<PoolEngine>,
    mounted: MountedPool,
}

impl ActiveMount {
    pub(super) fn open(pool: Arc<PoolEngine>, options: MountOptions) -> Result<Self> {
        let mount_point = options.mount_point.clone();
        let mounted = MountedPool::mount(Arc::clone(&pool), options)
            .map_err(|error| io::Error::other(format!("mount {mount_point}: {error:?}")))?;
        Ok(Self {
            mount_point,
            pool,
            mounted,
        })
    }

    pub(super) fn close_with_fast_shutdown(
        self,
        drain: bool,
        backup_snapshot: bool,
        fast_shutdown: impl Fn() -> bool,
    ) -> Result<ShutdownReport> {
        let pool = self.mounted.detach_host();
        drain_and_shutdown(
            &pool,
            DrainOptions {
                drain,
                backup_snapshot,
                poll_interval: SHUTDOWN_POLL,
            },
            fast_shutdown,
            |_| {},
        )
        .map_err(|error| engine_error(&pool, &error).into())
    }
}

impl ManagedMount for ActiveMount {
    fn status(&self) -> (bool, bool) {
        (self.pool.is_degraded(), self.pool.is_faulted())
    }

    fn close(self, drain: bool, cancelled: impl Fn() -> bool) -> Result<()> {
        self.close_with_fast_shutdown(drain, false, cancelled)
            .map(|_| ())
    }
}

impl ActiveMount {
    pub(super) fn from_request(
        request: MountRequest,
        allow_shared_device_for_test: bool,
    ) -> Result<Self> {
        let MountRequest {
            pool_id,
            mount_point,
            members,
            meta_dir,
            degraded,
            read_only,
            network_mode,
        } = request;
        let members = member_paths(Some(&meta_dir), &members, &[])?;
        let options = PoolOpenOptions {
            meta_dir_override: Some(meta_dir),
            device_identity_overrides: test_device_identity_overrides(
                &members,
                allow_shared_device_for_test,
            ),
            ..PoolOpenOptions::default()
        };
        let pool = open_engine(&members, options, degraded, read_only)?;
        if pool.metadata().pool_id != pool_id {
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

pub(crate) fn run(pipe: &str, allow_shared_device_for_test: bool) -> Result<()> {
    let mut server = IpcServer::bind(pipe)?;
    let _notifications = ShutdownNotifications::register()?;
    let controller = DaemonController::new(fast_shutdown);
    let serving = server.serve_concurrent(fast_shutdown, |request| {
        controller.handle(request, |request| {
            ActiveMount::from_request(request, allow_shared_device_for_test)
        })
    });
    drop(server);
    let cleanup = controller.shutdown(false);
    serving?;
    cleanup
}

pub(crate) fn run_degraded(
    disks: &[PathBuf],
    mount_options: MountOptions,
    open_options: PoolOpenOptions,
    read_only: bool,
    interval: u64,
    fast_unmount: bool,
    backup_on_unmount: bool,
) -> Result<()> {
    let disks = member_paths(open_options.meta_dir_override.as_deref(), disks, &[])?;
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
    let pool = Arc::new(open_engine(&disks, open_options, true, read_only)?);
    let active = ActiveMount::open(Arc::clone(&pool), mount_options)?;
    let drive = active.mount_point.clone();
    let started = Instant::now();
    let initial = pool.stats();
    let missing = pool.missing_members();
    if !missing.is_empty() {
        print_missing_members(&missing, &engine_labels(&pool));
        println!(
            "Degraded access: {}",
            if pool.is_read_only() {
                "read-only"
            } else {
                "writable"
            }
        );
    }
    println!(
        "Mounted {} at {drive}\\. Press Ctrl+C to unmount.",
        pool.metadata().pool_name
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
    print_shutdown(&active.close_with_fast_shutdown(
        !fast_unmount,
        backup_on_unmount,
        fast_shutdown,
    )?);
    println!("Total I/O");
    print_stats(&pool, &pool.stats(), Some((&initial, started.elapsed())));
    println!("Unmounted {drive}");
    Ok(())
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
