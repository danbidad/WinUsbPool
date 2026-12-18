use std::sync::{Arc, OnceLock};

use usbpool_core::{PoolEngine, ShutdownOptions, ShutdownReport};
use winfsp::host::{DebugMode, FileSystemHost, FileSystemParams, VolumeParams};
use winfsp::{FspError, Result};

use crate::context::{FsTiming, UsbPoolFs, ALLOCATION_UNIT, SECTOR_SIZE};
use crate::error::pool_error;
use crate::time::to_filetime;

pub struct MountOptions {
    pub mount_point: String,
    pub volume_label: Option<String>,
    pub debug: bool,
    pub network_mode: bool,
}

/// Build a WinFsp network volume prefix from the display label or pool ID.
pub fn network_volume_prefix(volume_label: &str, pool_id: &str) -> String {
    const SERVER_PREFIX: &str = r"\winusbpool\";
    // WinFsp stores the prefix in 192 UTF-16 code units, including its terminator.
    const MAX_SHARE_UNITS: usize = 191 - SERVER_PREFIX.len();

    fn sanitize(name: &str) -> String {
        name.chars()
            .filter(|&c| {
                !c.is_control()
                    && !matches!(c, '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|')
            })
            .collect()
    }
    fn trim_share(name: &str) -> &str {
        name.trim_matches(|c: char| c == '.' || c.is_whitespace())
    }

    let label = sanitize(volume_label);
    let mut units = 0;
    let share: String = trim_share(&label)
        .chars()
        .take_while(|c| {
            units += c.len_utf16();
            units <= MAX_SHARE_UNITS
        })
        .collect();
    let share = trim_share(&share);
    if !share.is_empty() {
        return format!("{SERVER_PREFIX}{share}");
    }

    let id = sanitize(pool_id);
    let short_id: String = trim_share(&id).chars().take(16).collect();
    let fallback = trim_share(&short_id);
    let fallback = if fallback.is_empty() {
        "pool"
    } else {
        fallback
    };
    format!("{SERVER_PREFIX}{fallback}")
}

/// Owns the WinFsp host and shuts down the pool after the mount is removed.
pub struct MountedPool {
    host: Option<FileSystemHost<UsbPoolFs>>,
    pool: Arc<PoolEngine>,
    timing: Option<Arc<FsTiming>>,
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
            .pass_query_directory_filename(true)
            .allow_open_in_kernel_mode(true)
            .device_control(true)
            // The core removes file data on unlink, even when other handles are open.
            .supports_posix_unlink_rename(false)
            .post_cleanup_when_modified_only(true)
            .max_component_length(255)
            .filesystem_name("USBPOOL");
        if opts.network_mode {
            let label = opts.volume_label.as_deref().unwrap_or(&manifest.pool_name);
            let prefix = network_volume_prefix(label, &manifest.pool_id);
            volume.prefix(&prefix);
        }
        volume.read_only_volume(pool.is_read_only());
        let debug = if opts.debug {
            DebugMode::all()
        } else {
            DebugMode::none()
        };
        let context = UsbPoolFs::new(Arc::clone(&pool), opts.volume_label)?;
        let timing = context.timing.clone();
        let mut host: FileSystemHost<UsbPoolFs> = FileSystemHost::new_with_options(
            FileSystemParams {
                use_dir_info_by_name: true,
                volume_params: volume,
                debug_mode: debug,
            },
            context,
        )?;
        host.mount(opts.mount_point)?;
        host.start()?;
        Ok(Self {
            host: Some(host),
            pool,
            timing,
        })
    }

    pub fn unmount(self) -> Result<()> {
        self.unmount_with_mode(true)
    }

    pub fn unmount_with_mode(self, drain: bool) -> Result<()> {
        self.unmount_with_options(ShutdownOptions {
            drain,
            ..Default::default()
        })
        .map(|_| ())
    }

    pub fn unmount_with_options(self, options: ShutdownOptions) -> Result<ShutdownReport> {
        shutdown_and_warn(&self.detach_host(), options).map_err(pool_error)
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
            if let Some(timing) = self.timing.take() {
                timing.report();
            }
            true
        } else {
            false
        }
    }
}

impl Drop for MountedPool {
    fn drop(&mut self) {
        if self.stop_host() {
            if let Err(error) = shutdown_and_warn(&self.pool, ShutdownOptions::default()) {
                eprintln!("usbpool: shutdown after unmount: {error}");
            }
        }
    }
}

fn shutdown_and_warn(
    pool: &PoolEngine,
    options: ShutdownOptions,
) -> usbpool_core::Result<ShutdownReport> {
    let report = pool.shutdown_with_options(options)?;
    if let Some(warning) = report.backup_warning() {
        eprintln!("usbpool: {warning}");
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::network_volume_prefix;

    #[test]
    fn network_prefix_cleans_share_label() {
        assert_eq!(
            network_volume_prefix(" .. Archive \\/:*?\"<>|\0\t2026 . ", "unused"),
            r"\winusbpool\Archive 2026"
        );
    }

    #[test]
    fn network_prefix_falls_back_to_sanitized_short_pool_id() {
        assert_eq!(
            network_volume_prefix(" .\\/\t. ", " 12345678:90abcdef-not-used"),
            r"\winusbpool\1234567890abcdef"
        );
        assert_eq!(network_volume_prefix("", " \0. "), r"\winusbpool\pool");
    }

    #[test]
    fn network_prefix_fits_winfsp_without_splitting_unicode() {
        let prefix = network_volume_prefix(&"💾".repeat(200), "unused");
        assert_eq!(prefix, format!(r"\winusbpool\{}", "💾".repeat(89)));
        assert!(prefix.encode_utf16().count() < 192);
    }
}
