#[cfg(windows)]
use std::path::Path;
use std::path::PathBuf;

use crate::format::{init_member_labels, member_error, print_device_topology, print_metadata, MIB};
use crate::{checked_units, mib, mib_allow_zero, CacheModeArg, CompressionOptions, Mode, Result};
use usbpool_core::{PoolEngine, PoolInitOptions};

pub(crate) struct InitOptions {
    pub(crate) disks: Vec<PathBuf>,
    pub(crate) name: String,
    pub(crate) meta: Option<PathBuf>,
    pub(crate) stripe_kb: u32,
    pub(crate) mode: Option<Mode>,
    pub(crate) cache_mode: CacheModeArg,
    pub(crate) ram_cache_mb: u64,
    pub(crate) cache_mb: u64,
    pub(crate) compression: CompressionOptions,
    pub(crate) reserve_pct: u8,
    pub(crate) member_quota_mb: Option<u64>,
    pub(crate) force: bool,
    pub(crate) allow_shared_device_for_test: bool,
}

pub(crate) fn init(options: InitOptions) -> Result<()> {
    let InitOptions {
        disks,
        name,
        meta,
        stripe_kb,
        mode,
        cache_mode,
        ram_cache_mb,
        cache_mb,
        compression,
        reserve_pct,
        member_quota_mb,
        force,
        allow_shared_device_for_test,
    } = options;
    if force {
        return Err("force-initialize is unsupported for format version 6".into());
    }
    let mode = mode.unwrap_or(Mode::Raid5);
    let max_cache_bytes = mib_allow_zero(cache_mb)?;
    let member_quota_bytes = member_quota_mb
        .map(|mb| checked_units(mb, MIB, "--member-quota-mb"))
        .transpose()?;
    #[cfg(windows)]
    warn_about_metadata_storage(meta.as_deref());
    let metadata = PoolEngine::init(
        &disks,
        PoolInitOptions {
            pool_name: name,
            stripe_size: stripe_kb as usize * 1024,
            raid_mode: mode.into(),
            meta_dir: meta,
            cache_mode: cache_mode.into(),
            ram_cache_bytes: mib(ram_cache_mb)?,
            max_cache_bytes,
            compression: compression.compression.into(),
            reserve_percent: reserve_pct,
            member_quota_bytes,
            allow_shared_device_for_test,
            ..PoolInitOptions::default()
        },
    )
    .map_err(|error| member_error(&error, &init_member_labels(&disks)))?;
    println!("Initialized pool");
    print_metadata(&metadata);
    println!("Members: {}", disks.len());
    println!("Meta dir: {}", metadata.meta_dir.display());
    print_device_topology(&PoolEngine::inspect_member_devices(&disks));
    Ok(())
}

#[cfg(windows)]
fn warn_about_metadata_storage(meta: Option<&Path>) {
    let default_parent = usbpool_win::protection::default_meta_root();
    let path = meta.unwrap_or(&default_parent);
    match usbpool_win::inspect_local_storage(path) {
        Ok(storage) => {
            for warning in storage.warnings {
                eprintln!(
                    "Warning for metadata directory {}: {warning}",
                    path.display()
                );
            }
        }
        Err(error) => eprintln!(
            "Warning: could not inspect metadata storage at {}: {error}",
            path.display()
        ),
    }
}
