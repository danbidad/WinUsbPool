use std::sync::{Arc, OnceLock};

use usbpool_core::PoolEngine;
use winfsp::host::{DebugMode, FileSystemHost, FileSystemParams, VolumeParams};
use winfsp::{FspError, Result};

use crate::context::{UsbPoolFs, ALLOCATION_UNIT, SECTOR_SIZE};
use crate::error::pool_error;
use crate::time::to_filetime;

pub struct MountOptions {
    pub mount_point: String,
    pub volume_label: Option<String>,
    pub debug: bool,
}

/// Owns the WinFsp host and shuts down the pool after the mount is removed.
pub struct MountedPool {
    host: Option<FileSystemHost<UsbPoolFs>>,
    pool: Arc<PoolEngine>,
}

pub fn check_winfsp() -> Result<()> {
    static WINFSP_INIT: OnceLock<Result<winfsp::FspInit>> = OnceLock::new();
    match WINFSP_INIT.get_or_init(winfsp::winfsp_init) {
        Ok(_) => Ok(()),
        Err(FspError::WIN32(code)) => Err(FspError::WIN32(*code)),
        Err(_) => Err(FspError::WIN32(
            windows_sys::Win32::Foundation::ERROR_DELAY_LOAD_FAILED,
        )),
    }
}

impl MountedPool {
    pub fn mount(pool: Arc<PoolEngine>, opts: MountOptions) -> Result<Self> {
        check_winfsp()?;
        let manifest = pool.manifest();
        let serial = manifest
            .pool_id
            .bytes()
            .fold(0x811c_9dc5_u32, |hash, byte| {
                (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
            });
        let mut volume = VolumeParams::new();
        volume
            .sector_size(SECTOR_SIZE)
            .sectors_per_allocation_unit((ALLOCATION_UNIT / u64::from(SECTOR_SIZE)) as u16)
            .volume_serial_number(serial.max(1))
            .volume_creation_time(to_filetime(
                manifest.created_at_unix_ms.saturating_mul(1_000_000),
            ))
            .file_info_timeout(1000)
            .volume_info_timeout(1000)
            .security_timeout(1000)
            .case_sensitive_search(false)
            .case_preserved_names(true)
            .unicode_on_disk(true)
            .persistent_acls(false)
            .pass_query_directory_pattern(true)
            .device_control(true)
            // The core removes file data on unlink, even when other handles are open.
            .supports_posix_unlink_rename(false)
            .post_cleanup_when_modified_only(true)
            .max_component_length(255)
            .filesystem_name("USBPOOL");
        if pool.is_degraded() {
            volume.read_only_volume(true);
        }
        let debug = if opts.debug {
            DebugMode::all()
        } else {
            DebugMode::none()
        };
        let context = UsbPoolFs::new(Arc::clone(&pool), opts.volume_label)?;
        let mut host: FileSystemHost<UsbPoolFs> = FileSystemHost::new_with_options(
            FileSystemParams::default_params_debug(volume, debug),
            context,
        )?;
        host.mount(opts.mount_point)?;
        host.start()?;
        Ok(Self {
            host: Some(host),
            pool,
        })
    }

    pub fn unmount(self) -> Result<()> {
        self.unmount_with_mode(true)
    }

    pub fn unmount_with_mode(self, drain: bool) -> Result<()> {
        self.detach_host()
            .shutdown_with_mode(drain)
            .map_err(pool_error)
    }

    /// Remove the WinFsp mount and hand pool shutdown over to the caller.
    pub fn detach_host(mut self) -> Arc<PoolEngine> {
        self.stop_host();
        Arc::clone(&self.pool)
    }

    fn stop_host(&mut self) -> bool {
        if let Some(mut host) = self.host.take() {
            host.stop();
            host.unmount();
            drop(host);
            true
        } else {
            false
        }
    }
}

impl Drop for MountedPool {
    fn drop(&mut self) {
        if self.stop_host() {
            let _ = self.pool.shutdown_with_mode(true);
        }
    }
}
