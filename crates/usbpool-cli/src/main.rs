use std::collections::BTreeMap;
use std::error::Error;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;

use clap::{Args, Parser, Subcommand, ValueEnum};
#[cfg(windows)]
use usbpool_core::ShutdownReport;
use usbpool_core::{
    resolve_pool_members, scan_pools, CacheMode, CompressionCodec, FileRecoveryStatus,
    LostRangeKind, MemberState, PoolEngine, PoolError, PoolInitOptions, PoolMetadata,
    PoolOpenOptions, RaidMode, RebuildReport, ScrubOptions, ShutdownOptions, SuperblockV6,
    DEFAULT_RAM_CACHE_BYTES, DEFAULT_RESERVE_PERCENT, DEFAULT_STRIPE_SIZE, FORMAT_VERSION_V6,
};

mod bench;
#[cfg(windows)]
mod daemon;
#[cfg(windows)]
mod mount;
#[cfg(windows)]
mod windows_commands;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Parser)]
#[command(version, about = "Manage a striped USB storage pool")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Initialize a pool in the member directories.
    Init {
        /// Pool format version (6).
        #[arg(long, default_value_t = FORMAT_VERSION_V6, value_parser = clap::value_parser!(u32).range(FORMAT_VERSION_V6 as i64..=FORMAT_VERSION_V6 as i64))]
        format_version: u32,
        #[arg(long, required = true, value_delimiter = ',', num_args = 1.., value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, default_value = "usbpool")]
        name: String,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
        #[arg(long, default_value_t = (DEFAULT_STRIPE_SIZE / 1024) as u32, value_parser = clap::value_parser!(u32).range(256..=256))]
        stripe_kb: u32,
        #[arg(long, value_enum)]
        mode: Option<Mode>,
        #[arg(long, value_enum, default_value = "write-back")]
        cache_mode: CacheModeArg,
        /// RAM L1 cache capacity in MiB.
        #[arg(long, default_value_t = DEFAULT_RAM_CACHE_BYTES / MIB)]
        ram_cache_mb: u64,
        /// Local L2 cache capacity in MiB. 0 disables local spillover.
        #[arg(long, default_value_t = 4096)]
        cache_mb: u64,
        #[command(flatten)]
        compression: CompressionOptions,
        #[arg(long, default_value_t = DEFAULT_RESERVE_PERCENT, value_parser = clap::value_parser!(u8).range(0..=50))]
        reserve_pct: u8,
        /// Limit usable capacity per member in MiB.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        member_quota_mb: Option<u64>,
        #[arg(long)]
        force: bool,
        /// Allow a protected pool on shared or unidentified devices in tests.
        #[arg(long)]
        allow_shared_device_for_test: bool,
    },
    /// Rebuild lost metadata from the member directories.
    Rebuild {
        #[arg(long, required = true, value_delimiter = ',', num_args = 1.., value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR")]
        meta: PathBuf,
        #[arg(long)]
        force: bool,
        /// Preview the rebuild without modifying the pool.
        #[arg(long)]
        dry_run: bool,
        /// Return success even if some data could not be recovered.
        #[arg(long)]
        allow_partial: bool,
        /// Print the rebuild report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Show pool metadata and capacity.
    Info {
        /// Member paths. Omit to scan Windows volumes using --meta.
        #[arg(long, value_delimiter = ',', num_args = 1.., value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
    },
    /// Discover pools on Windows volumes and in additional directories.
    Scan {
        #[arg(long, value_delimiter = ',', num_args = 1.., value_name = "PATH")]
        extra_dirs: Vec<PathBuf>,
    },
    /// Compact sparsely used slabs and reclaim empty slabs.
    Compact {
        #[command(flatten)]
        pool: MaintenancePool,
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u8).range(0..=100))]
        threshold_pct: u8,
    },
    /// Synchronize dirty rows to reconnected pool members.
    Resync {
        #[command(flatten)]
        pool: MaintenancePool,
    },
    /// Save a metadata snapshot to the members.
    SnapshotMeta {
        #[command(flatten)]
        pool: MaintenancePool,
    },
    /// Rebuild a missing member on a fresh disk.
    ReplaceMember {
        #[command(flatten)]
        pool: MaintenancePool,
        /// Zero-based ID of the missing member.
        #[arg(long)]
        member_id: u32,
        #[arg(long, value_name = "PATH")]
        new_disk: PathBuf,
    },
    /// Verify stored data and repair damage when a redundant copy is available.
    Scrub {
        #[command(flatten)]
        pool: MaintenancePool,
        #[arg(long)]
        verify_only: bool,
    },
    /// Inspect and manage Windows volumes.
    #[cfg(windows)]
    Volume {
        #[command(subcommand)]
        command: windows_commands::VolumeCommand,
    },
    /// Inspect or apply Windows protection for usbpool backend folders.
    #[cfg(windows)]
    Protect {
        #[command(subcommand)]
        command: windows_commands::ProtectCommand,
    },
    #[cfg(windows)]
    #[command(name = "__admin-helper", hide = true)]
    AdminHelper {
        #[arg(long)]
        request: PathBuf,
        #[arg(long)]
        response: PathBuf,
    },
    /// Mount a pool on a Windows drive letter until Ctrl+C.
    #[cfg(windows)]
    Mount {
        /// Member paths. Omit to scan Windows volumes using --meta.
        #[arg(long, value_delimiter = ',', num_args = 1.., value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, value_parser = mount::drive_letter)]
        drive: String,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
        #[arg(long, value_name = "NAME")]
        label: Option<String>,
        /// Mount as a WinFsp network drive.
        #[arg(long)]
        network_mode: bool,
        #[arg(long, value_enum)]
        cache_mode: Option<CacheModeArg>,
        /// Override the RAM L1 cache capacity in MiB.
        #[arg(long)]
        ram_cache_mb: Option<u64>,
        /// Override the local L2 cache capacity in MiB. 0 disables local spillover.
        #[arg(long)]
        cache_mb: Option<u64>,
        #[arg(long)]
        fast_unmount: bool,
        /// Back up the metadata DB to USB after a safe unmount.
        #[arg(long)]
        backup_metadata_on_unmount: bool,
        /// Automatically back up changed metadata to USB while the pool is idle.
        #[arg(long)]
        auto_backup_metadata: bool,
        /// Allow a RAID 5 pool to mount with one missing member.
        #[arg(long)]
        degraded: bool,
        /// Open for recovery with no changes to the members or metadata.
        #[arg(long)]
        read_only: bool,
        #[arg(long, default_value_t = 0)]
        stats_interval: u64,
        #[arg(long)]
        debug: bool,
    },
    /// Serve mount requests and own the mounted pools.
    #[cfg(windows)]
    Daemon {
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
    },
    /// Check whether the daemon responds.
    #[cfg(windows)]
    DaemonPing {
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
    },
    /// List pools mounted by the daemon.
    #[cfg(windows)]
    DaemonList {
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
    },
    /// Start unmounting a daemon pool and print its job ID.
    #[cfg(windows)]
    DaemonUnmount {
        pool_id: String,
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
        /// Sync pending data to SSD without draining it to USB first.
        #[arg(long)]
        fast: bool,
        /// Reuse this ID to retrieve the same job after a retry.
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Show the state of a daemon job.
    #[cfg(windows)]
    DaemonJobStatus {
        job_id: String,
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
    },
    /// List the daemon's jobs.
    #[cfg(windows)]
    DaemonJobs {
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
    },
    /// Request a fast unmount for a running daemon job.
    #[cfg(windows)]
    DaemonCancelJob {
        job_id: String,
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
    },
    /// Unmount the daemon's pools and stop it.
    #[cfg(windows)]
    DaemonStop {
        #[arg(long, default_value = usbpool_win::ipc::DEFAULT_PIPE_NAME)]
        pipe: String,
        /// Sync pending data to SSD without draining it to USB first.
        #[arg(long)]
        fast: bool,
    },
    /// Compare pool modes or run workloads on a mounted drive.
    Bench {
        #[arg(
            long,
            required_unless_present = "dir",
            conflicts_with = "dir",
            value_delimiter = ',',
            value_name = "PATH"
        )]
        disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR", conflicts_with = "meta")]
        dir: Option<PathBuf>,
        #[arg(long, value_enum, default_value = "all", requires = "dir")]
        suite: bench::Suite,
        #[arg(long, default_value_t = 2000, requires = "dir")]
        small_files: usize,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
        #[arg(long, default_value_t = 64)]
        size_mb: u64,
        #[arg(long, default_value_t = (DEFAULT_STRIPE_SIZE / 1024) as u32, value_parser = clap::value_parser!(u32).range(256..=256))]
        stripe_kb: u32,
        #[arg(long, default_value_t = 1024)]
        block_kb: usize,
        /// RAM L1 cache capacity in MiB for the pool benchmark.
        #[arg(long)]
        ram_cache_mb: Option<u64>,
        /// Local L2 capacity in MiB for the pool benchmark. 0 disables local spillover.
        #[arg(long, default_value_t = 4096)]
        cache_mb: u64,
        #[command(flatten)]
        compression: CompressionOptions,
    },
}

#[derive(Args)]
struct MaintenancePool {
    #[arg(long, value_name = "DIR")]
    meta: PathBuf,
    /// Member paths. Omit to scan Windows volumes and --extra-dirs.
    #[arg(long, value_delimiter = ',', num_args = 1.., value_name = "PATH")]
    disks: Vec<PathBuf>,
    #[arg(long, value_delimiter = ',', num_args = 1.., value_name = "PATH")]
    extra_dirs: Vec<PathBuf>,
}

impl MaintenancePool {
    fn open_options(&self) -> PoolOpenOptions {
        PoolOpenOptions {
            meta_dir_override: Some(self.meta.clone()),
            ..PoolOpenOptions::default()
        }
    }

    fn member_paths(&self) -> Result<Vec<PathBuf>> {
        member_paths(Some(&self.meta), &self.disks, &self.extra_dirs)
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Raid0,
    Raid5,
}

impl From<Mode> for RaidMode {
    fn from(mode: Mode) -> Self {
        match mode {
            Mode::Raid0 => Self::Raid0,
            Mode::Raid5 => Self::Raid5,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum CacheModeArg {
    WriteBack,
    WriteThrough,
}

impl From<CacheModeArg> for CacheMode {
    fn from(mode: CacheModeArg) -> Self {
        match mode {
            CacheModeArg::WriteBack => Self::WriteBack,
            CacheModeArg::WriteThrough => Self::WriteThrough,
        }
    }
}

#[derive(Args)]
struct CompressionOptions {
    #[arg(long, value_enum, default_value = "none")]
    compression: CompressionArg,
}

#[derive(Clone, Copy, ValueEnum)]
enum CompressionArg {
    None,
}

impl From<CompressionArg> for CompressionCodec {
    fn from(CompressionArg::None: CompressionArg) -> Self {
        Self::None
    }
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("usbpool: {error}");
            ExitCode::FAILURE
        }
    }
}

fn print_rebuild_report(report: &RebuildReport, labels: &BTreeMap<u32, String>) {
    if report.dry_run {
        println!("Dry run: true (no rebuilt metadata written)");
    }
    println!("Estimated meta bytes: {}", report.estimated_meta_bytes);
    println!("Recovered files: {}", report.recovered_files);
    println!("Partial files: {}", report.partial_files);
    println!("Lost bytes: {}", report.lost_bytes);
    if !report.missing_members.is_empty() {
        print_missing_members(&report.missing_members, labels);
    }
    if report.unrecoverable_files > 0 {
        println!(
            "Unrecoverable SSD-only files dropped: {}",
            report.unrecoverable_files
        );
    }
    println!("Recovered stripes: {}", report.recovered_stripes);
    if report.unprotected_stripes > 0 {
        println!("Unprotected stripes: {}", report.unprotected_stripes);
    }
    for warning in &report.warnings {
        println!("{warning}");
    }
    for file in &report.file_reports {
        if file.status == FileRecoveryStatus::Recovered {
            continue;
        }
        let evidence = file
            .evidence_gen
            .map_or_else(|| "unknown".into(), |gen| gen.to_string());
        let lost = file
            .lost_bytes
            .map_or_else(|| "unknown".into(), |bytes| bytes.to_string());
        println!(
            "File {} {:?}: {:?}, evidence generation: {evidence}, lost bytes: {lost}",
            file.file_id, file.path, file.status
        );
        for range in &file.lost_ranges {
            let kind = match range.kind {
                LostRangeKind::Missing => "missing",
            };
            println!("  {}..{} {kind}", range.offset, range.offset + range.len);
        }
    }
}

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Init {
            format_version: _,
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
        } => {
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
        }
        Command::Rebuild {
            disks,
            meta,
            force,
            dry_run,
            allow_partial,
            json,
        } => {
            let labels = root_member_labels(&disks);
            let report = usbpool_core::rebuild_meta_with_options(
                &disks,
                &meta,
                usbpool_core::RebuildOptions { force, dry_run },
            )
            .map_err(|error| member_error(&error, &labels))?;
            if json {
                report.write_json(io::stdout().lock())?;
                println!();
            } else {
                print_rebuild_report(&report, &labels);
            }
            if !allow_partial
                && (report.partial_files > 0
                    || report.lost_bytes > 0
                    || report.unrecoverable_files > 0)
            {
                return Err("rebuild did not fully recover the pool".into());
            }
        }
        Command::Info { disks, meta } => {
            let disks = member_paths(meta.as_deref(), &disks, &[])?;
            let info = PoolEngine::inspect_with_meta(&disks, meta.as_deref())
                .map_err(|error| member_error(&error, &root_member_labels(&disks)))?;
            print_metadata(&info.metadata);
            println!("Members: {}", info.members.len());
            println!("SSD meta dir: {}", info.meta_dir.display());
            println!(
                "SSD usage: {} meta / {} staged ({} dirty write-intent rows)",
                human_size(info.ssd_meta_bytes),
                human_size(info.ssd_stage_bytes),
                info.dirty_write_intent_rows
            );
            print_usb_storage(
                "USB stored",
                info.physical_usb_bytes,
                info.logical_usb_bytes,
            );
            for member in &info.members {
                if member.root.as_os_str().is_empty() {
                    println!("{}: missing", unknown_member(member.member_id));
                    continue;
                }
                let state = match member.state {
                    MemberState::Active => "active",
                };
                println!(
                    "{} {} ({state}): {} total / {} free / {} reserved",
                    labeled_member(member.member_id, &root_label(&member.root)),
                    member.root.display(),
                    human_size(member.total_bytes),
                    human_size(member.free_bytes),
                    human_size(member.reserved_bytes)
                );
            }
            print_device_topology(&info.device_topology);
            println!(
                "Effective usable capacity: {} total, {} free",
                human_size(info.effective_total_bytes),
                human_size(info.effective_free_bytes)
            );
            println!(
                "Estimated writable capacity (shared space): {} small files / {} large sequential files",
                human_size(info.small_writable_bytes),
                human_size(info.large_writable_bytes)
            );
            if info.physical_usable_total_bytes != info.effective_total_bytes
                || info.physical_usable_free_bytes != info.effective_free_bytes
            {
                println!(
                    "Physical usable capacity: {} total, {} free",
                    human_size(info.physical_usable_total_bytes),
                    human_size(info.physical_usable_free_bytes)
                );
            }
            println!(
                "Reserved for USB longevity: {}",
                human_size(info.reserved_usb_bytes)
            );
        }
        Command::Scan { extra_dirs } => scan(&extra_dirs)?,
        Command::Compact {
            pool,
            threshold_pct,
        } => {
            let roots = pool.member_paths()?;
            let engine = open_engine(&roots, pool.open_options(), false, false)?;
            let reclaimed = finish_operation(&engine, engine.compact_slabs(threshold_pct))?;
            println!("Reclaimed slabs: {reclaimed}");
        }
        Command::Resync { pool } => {
            let roots = pool.member_paths()?;
            let engine = open_engine(&roots, pool.open_options(), false, false)?;
            let report = finish_operation(&engine, engine.resync_members_report(&roots))?;
            print_resync_report(&report)?;
            println!("Resynchronized rows: {}", report.completed_rows);
        }
        Command::SnapshotMeta { pool } => {
            let roots = pool.member_paths()?;
            let engine = open_engine(&roots, pool.open_options(), false, false)?;
            finish_operation(&engine, engine.backup_metadata_snapshot())?;
            println!("Saved metadata snapshot");
        }
        Command::ReplaceMember {
            pool,
            member_id,
            new_disk,
        } => {
            let roots = pool.member_paths()?;
            run_replace_member(&roots, pool.open_options(), member_id, &new_disk)?;
        }
        #[cfg(windows)]
        Command::Volume { command } => windows_commands::volume(command)?,
        #[cfg(windows)]
        Command::Protect { command } => windows_commands::protect(command)?,
        #[cfg(windows)]
        Command::AdminHelper { request, response } => {
            usbpool_win::admin::execute_admin_helper(&request, &response)?;
        }
        #[cfg(windows)]
        Command::Daemon { pipe } => daemon::run(&pipe)?,
        #[cfg(windows)]
        Command::DaemonPing { pipe } => {
            daemon::client(&pipe, usbpool_win::ipc::DaemonRequest::Ping)?
        }
        #[cfg(windows)]
        Command::DaemonList { pipe } => {
            daemon::client(&pipe, usbpool_win::ipc::DaemonRequest::ListMounts)?
        }
        #[cfg(windows)]
        Command::DaemonUnmount {
            pool_id,
            pipe,
            fast,
            request_id,
        } => daemon::client(
            &pipe,
            usbpool_win::ipc::DaemonRequest::StartUnmount {
                pool_id,
                drain: !fast,
                request_id,
            },
        )?,
        #[cfg(windows)]
        Command::DaemonJobStatus { job_id, pipe } => {
            daemon::client(&pipe, usbpool_win::ipc::DaemonRequest::JobStatus { job_id })?
        }
        #[cfg(windows)]
        Command::DaemonJobs { pipe } => {
            daemon::client(&pipe, usbpool_win::ipc::DaemonRequest::ListJobs)?
        }
        #[cfg(windows)]
        Command::DaemonCancelJob { job_id, pipe } => {
            daemon::client(&pipe, usbpool_win::ipc::DaemonRequest::CancelJob { job_id })?
        }
        #[cfg(windows)]
        Command::DaemonStop { pipe, fast } => {
            daemon::client(
                &pipe,
                usbpool_win::ipc::DaemonRequest::Shutdown { drain: !fast },
            )?;
        }
        Command::Scrub { pool, verify_only } => {
            let cancel = std::sync::Arc::new(AtomicBool::new(false));
            #[cfg(windows)]
            {
                let cancel = cancel.clone();
                ctrlc::set_handler(move || {
                    cancel.store(true, std::sync::atomic::Ordering::Release)
                })?;
            }
            let members = pool.member_paths()?;
            let engine = open_engine(&members, pool.open_options(), false, verify_only)?;
            let report = engine.scrub_cancellable(
                ScrubOptions {
                    repair: !verify_only,
                },
                &cancel,
            );
            let report = finish_operation(&engine, report)?;
            if report.cancelled {
                println!("Cancelled: true");
            }
            println!(
                "Stripes checked: {}, corrupt: {}, repaired: {}",
                report.stripes_checked, report.stripes_corrupt, report.stripes_repaired
            );
            println!(
                "Parity checked: {}, corrupt: {}, repaired: {}",
                report.parity_checked, report.parity_corrupt, report.parity_repaired
            );
            println!("Degraded parity rows: {}", report.parity_degraded);
            if engine.metadata().raid_mode == RaidMode::Raid5 {
                println!(
                    "Mirror checked: {}, corrupt: {}, repaired: {}, degraded: {}, unrecoverable: {}",
                    report.mirror_checked, report.mirror_corrupt, report.mirror_repaired,
                    report.mirror_degraded, report.mirror_unrecoverable
                );
            }
            if !report.errors.is_empty() {
                for label in engine_labels(&engine).values() {
                    println!("{label}");
                }
            }
            for error in &report.errors {
                println!("{error}");
            }
            if report.cancelled
                || !report.errors.is_empty()
                || report.stripes_corrupt > report.stripes_repaired
                || report.parity_corrupt > report.parity_repaired
                || report.mirror_unrecoverable > 0
            {
                return Err("scrub found unrecovered corruption or errors".into());
            }
        }
        #[cfg(windows)]
        Command::Mount {
            disks,
            drive,
            meta,
            label,
            network_mode,
            cache_mode,
            ram_cache_mb,
            cache_mb,
            fast_unmount,
            backup_metadata_on_unmount,
            auto_backup_metadata,
            degraded,
            read_only,
            stats_interval,
            debug,
        } => {
            let mount_options = usbpool_fs::MountOptions {
                mount_point: drive,
                volume_label: label,
                debug,
                network_mode,
            };
            let open_options = PoolOpenOptions {
                auto_backup_snapshot: auto_backup_metadata,
                meta_dir_override: meta,
                cache_mode_override: cache_mode.map(Into::into),
                ram_cache_bytes_override: ram_cache_mb.map(mib).transpose()?,
                max_cache_bytes_override: cache_mb.map(mib_allow_zero).transpose()?,
                ..PoolOpenOptions::default()
            };
            if degraded {
                daemon::run_degraded(
                    &disks,
                    mount_options,
                    open_options,
                    read_only,
                    stats_interval,
                    fast_unmount,
                    backup_metadata_on_unmount,
                )?;
            } else {
                let disks = member_paths(open_options.meta_dir_override.as_deref(), &disks, &[])?;
                mount::run(
                    &disks,
                    mount_options,
                    open_options,
                    read_only,
                    stats_interval,
                    fast_unmount,
                    backup_metadata_on_unmount,
                )?;
            }
        }
        Command::Bench {
            disks,
            dir,
            suite,
            small_files,
            meta,
            size_mb,
            stripe_kb,
            block_kb,
            ram_cache_mb,
            cache_mb,
            compression,
        } => {
            if let Some(dir) = dir {
                bench::run_suite(&dir, suite, size_mb, kib(block_kb)?, small_files)?;
            } else {
                bench::run(
                    &disks,
                    meta.as_deref(),
                    size_mb,
                    kib(block_kb)?,
                    PoolInitOptions {
                        stripe_size: stripe_kb as usize * 1024,
                        ram_cache_bytes: ram_cache_mb
                            .map(mib)
                            .transpose()?
                            .unwrap_or(DEFAULT_RAM_CACHE_BYTES),
                        max_cache_bytes: mib_allow_zero(cache_mb)?,
                        compression: compression.compression.into(),
                        reserve_percent: 0,
                        ..PoolInitOptions::default()
                    },
                )?;
            }
        }
    }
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

fn member_paths(
    meta: Option<&Path>,
    disks: &[PathBuf],
    extra_dirs: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    match meta {
        Some(meta) => resolve_pool_members(meta, disks, extra_dirs)
            .map_err(|error| member_error(&error, &root_member_labels(disks)).into()),
        None if !disks.is_empty() => Ok(disks.to_vec()),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--meta <DIR> is required for automatic discovery when --disks is omitted",
        )
        .into()),
    }
}

fn labeled_member(id: u32, label: &str) -> String {
    format!("Member {} (ID {id}, label: {label})", u64::from(id) + 1)
}

fn unknown_member(id: u32) -> String {
    labeled_member(id, "unavailable")
}

fn label_or_unknown(labels: &BTreeMap<u32, String>, id: u32) -> String {
    labels
        .get(&id)
        .cloned()
        .unwrap_or_else(|| unknown_member(id))
}

fn root_label(root: &Path) -> String {
    #[cfg(windows)]
    {
        use usbpool_win::volumes::mount_point_volume_guid;
        use windows_sys::Win32::Storage::FileSystem::GetVolumeInformationW;

        let absolute = std::path::absolute(root).unwrap_or_else(|_| root.to_owned());
        if let Some(guid) = absolute
            .ancestors()
            .find_map(|path| mount_point_volume_guid(path).ok())
        {
            let guid: Vec<u16> = guid.encode_utf16().chain(std::iter::once(0)).collect();
            let mut label = [0u16; 256];
            // The GUID is null-terminated and Windows receives the writable buffer length.
            let ok = unsafe {
                GetVolumeInformationW(
                    guid.as_ptr(),
                    label.as_mut_ptr(),
                    label.len() as u32,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    0,
                )
            };
            if ok != 0 {
                let end = label
                    .iter()
                    .position(|&unit| unit == 0)
                    .unwrap_or(label.len());
                let label = String::from_utf16_lossy(&label[..end]);
                if !label.trim().is_empty() {
                    return label;
                }
            }
        }
    }
    root.display().to_string()
}

fn root_member_labels(roots: &[PathBuf]) -> BTreeMap<u32, String> {
    roots
        .iter()
        .filter_map(|root| {
            let block = SuperblockV6::read_member_root(root).ok()?;
            Some((
                block.member_id,
                labeled_member(block.member_id, &root_label(root)),
            ))
        })
        .collect()
}

fn init_member_labels(roots: &[PathBuf]) -> BTreeMap<u32, String> {
    roots
        .iter()
        .enumerate()
        .filter_map(|(index, root)| {
            let id = u32::try_from(index).ok()?;
            Some((id, labeled_member(id, &root_label(root))))
        })
        .collect()
}

fn engine_labels(engine: &PoolEngine) -> BTreeMap<u32, String> {
    engine
        .io_flight_snapshot()
        .member_labels
        .into_iter()
        .map(|(id, label)| (id, labeled_member(id, &label)))
        .collect()
}

fn member_error(error: &PoolError, labels: &BTreeMap<u32, String>) -> String {
    #[cfg(windows)]
    return usbpool_app::error::format_pool_error(error, labels, unknown_member);
    #[cfg(not(windows))]
    {
        let members: Vec<_> = error
            .member_ids()
            .into_iter()
            .map(|id| label_or_unknown(labels, id))
            .collect();
        if members.is_empty() {
            error.to_string()
        } else {
            format!("{}: {error}", members.join(", "))
        }
    }
}

fn engine_error(engine: &PoolEngine, error: &PoolError) -> String {
    let labels = engine_labels(engine);
    #[cfg(windows)]
    return usbpool_app::error::describe_engine_error(error, engine, &labels, unknown_member);
    #[cfg(not(windows))]
    member_error(error, &labels)
}

fn open_engine(
    roots: &[PathBuf],
    options: PoolOpenOptions,
    degraded: bool,
    read_only: bool,
) -> Result<PoolEngine> {
    #[cfg(windows)]
    let result = usbpool_app::open::open_pool(roots, options, degraded, read_only);
    #[cfg(not(windows))]
    let result = if degraded {
        PoolEngine::open_degraded(roots, options.with_read_only(read_only))
    } else {
        PoolEngine::open_with_options(roots, options.with_read_only(read_only))
    };
    let engine = result.map_err(|error| member_error(&error, &root_member_labels(roots)))?;
    #[cfg(windows)]
    engine.set_io_flight_member_labels(
        engine
            .member_roots_with_ids()
            .into_iter()
            .map(|(id, root)| (id, root_label(&root)))
            .collect(),
    );
    Ok(engine)
}

fn run_replace_member(
    roots: &[PathBuf],
    open_options: PoolOpenOptions,
    member_id: u32,
    new_disk: &Path,
) -> Result<()> {
    let engine = open_engine(roots, open_options, true, false)?;
    let mut labels = engine_labels(&engine);
    labels.insert(member_id, labeled_member(member_id, &root_label(new_disk)));
    let rebuilt = engine
        .rebuild_replaced_member_report(member_id, new_disk)
        .map_err(|error| format!("{}: {}", labels[&member_id], member_error(&error, &labels)));
    let shutdown = engine.shutdown_with_options(ShutdownOptions {
        drain: rebuilt.as_ref().is_ok_and(|report| report.complete),
        backup_snapshot: false,
    });
    let report = rebuilt?;
    let outcome = print_resync_report(&report);
    shutdown.map_err(|error| engine_error(&engine, &error))?;
    outcome?;
    println!(
        "Replaced member ID {member_id}, rebuilt {} rows",
        report.completed_rows
    );
    Ok(())
}

fn finish_operation<T>(engine: &PoolEngine, operation: usbpool_core::Result<T>) -> Result<T> {
    let operation = operation.map_err(|error| engine_error(engine, &error));
    let shutdown = engine.shutdown_with_options(ShutdownOptions {
        drain: false,
        backup_snapshot: false,
    });
    let result = operation?;
    shutdown.map_err(|error| engine_error(engine, &error))?;
    Ok(result)
}

fn print_resync_report(report: &usbpool_core::ResyncReport) -> Result<()> {
    println!(
        "Recovery rows: {} completed, {} remaining dirty, {} failed",
        report.completed_rows, report.remaining_dirty_rows, report.failed_rows
    );
    for range in &report.lost_ranges {
        let path = if range.path.is_empty() {
            "unidentified path"
        } else {
            &range.path
        };
        println!(
            "Lost range: {path} (file ID {}), offset {}, length {} bytes",
            range.file_id, range.offset, range.len
        );
    }
    for fault in &report.faults {
        println!("Recovery fault: {fault}");
    }
    if report.complete {
        return Ok(());
    }
    if report.completed_rows > 0 {
        println!("Recovery partially completed");
    }
    if report.lost_ranges.is_empty() && report.failed_rows > 0 {
        println!("No file loss ranges could be identified");
    }
    Err("recovery incomplete".into())
}

fn print_missing_members(ids: &[u32], labels: &BTreeMap<u32, String>) {
    for &id in ids {
        println!("{}: missing", label_or_unknown(labels, id));
    }
}

#[cfg(windows)]
fn print_shutdown(report: &ShutdownReport) {
    println!(
        "Pending stage: {}, metadata snapshot backed up: {}, local metadata synced: {}",
        human_size(report.pending_stage_bytes),
        report.snapshot_backed_up,
        report.local_synced
    );
}

fn scan(extra_dirs: &[PathBuf]) -> Result<()> {
    let pools = scan_pools(extra_dirs)?;
    if pools.is_empty() {
        println!("No usbpool pools found.");
    }
    for pool in pools {
        let labels: BTreeMap<_, _> = pool
            .found_members
            .iter()
            .map(|member| {
                (
                    member.member_id,
                    labeled_member(member.member_id, &root_label(&member.root)),
                )
            })
            .collect();
        println!("Pool ID: {}", pool.pool_id);
        println!("Format version: {}", pool.format_version);
        println!(
            "Expected members: {}",
            pool.expected_member_ids
                .as_ref()
                .map_or(pool.found_members.len(), Vec::len)
        );
        println!("Name: {}", pool.pool_name);
        println!("Meta dir: {}", pool.meta_dir.display());
        for member in pool.found_members {
            println!(
                "{} ({} total / {} free)",
                labels[&member.member_id],
                human_size(member.total_bytes),
                human_size(member.free_bytes)
            );
        }
        if !pool.missing_member_ids.is_empty() {
            print_missing_members(&pool.missing_member_ids, &labels);
        }
    }
    Ok(())
}

fn print_device_topology(report: &usbpool_core::DeviceFaultDomainReport) {
    println!(
        "Independent physical devices: {}",
        report.independent_physical_devices
    );
    if !report.shared_volume_groups.is_empty() {
        println!(
            "Shared volume member indices: {:?}",
            report.shared_volume_groups
        );
    }
    if !report.shared_physical_disk_groups.is_empty() {
        println!(
            "Shared physical disk member indices: {:?}",
            report.shared_physical_disk_groups
        );
    }
    if !report.unidentifiable_members.is_empty() {
        println!(
            "Unidentifiable member indices: {:?}",
            report.unidentifiable_members
        );
    }
    println!(
        "Independent device protection available: {}",
        report.protection_fault_domain_satisfied
    );
}

fn print_metadata(metadata: &PoolMetadata) {
    println!("Pool ID: {}", metadata.pool_id);
    println!("Format version: {}", metadata.format_version);
    println!("Name: {}", metadata.pool_name);
    println!("Cluster size: {} KiB", metadata.cluster_size / 1024);
    println!("Stripe size: {} KiB", metadata.stripe_size / 1024);
    println!("Stripes per slab: {}", metadata.slab_stripes);
    println!("Pool generation: {}", metadata.pool_gen);
    println!("Member generation: {}", metadata.member_gen);
    let mode = match metadata.raid_mode {
        RaidMode::Raid0 => "raid0",
        RaidMode::Raid5 => "raid5",
    };
    println!("Mode: {mode}");
    if metadata.raid_mode == RaidMode::Raid5 {
        println!("Protection: large files RAID5 parity / small files two-copy RAID1 mirror");
    }
    let cache_mode = match metadata.cache_mode {
        CacheMode::WriteBack => "write-back",
        CacheMode::WriteThrough => "write-through",
    };
    println!("Cache mode: {cache_mode}");
    println!(
        "RAM L1 cache limit: {}",
        human_size(metadata.ram_cache_bytes)
    );
    println!(
        "Local disk L2 cache limit: {}",
        human_size(metadata.max_cache_bytes)
    );
    println!("Compression: {}", compression_label(metadata.compression));
    println!("USB reserve: {}%", metadata.reserve_percent);
    if let Some(bytes) = metadata.member_quota_bytes {
        println!("Member quota: {}", human_size(bytes));
    }
}

fn compression_label(codec: CompressionCodec) -> &'static str {
    match codec {
        CompressionCodec::None => "none",
    }
}

const MIB: u64 = 1024 * 1024;

fn print_stats(
    pool: &PoolEngine,
    current: &usbpool_core::PoolStatsSnapshot,
    previous: Option<(&usbpool_core::PoolStatsSnapshot, std::time::Duration)>,
) {
    for disk in &current.disks {
        let id = disk.member_id;
        let read = disk.bytes_read as f64 / MIB as f64;
        let written = disk.bytes_written as f64 / MIB as f64;
        if let Some((before, interval)) = previous {
            if let Some(before) = before.disks.iter().find(|disk| disk.member_id == id) {
                let denominator = interval.as_secs_f64().max(f64::EPSILON) * MIB as f64;
                let read_rate =
                    disk.bytes_read.saturating_sub(before.bytes_read) as f64 / denominator;
                let write_rate =
                    disk.bytes_written.saturating_sub(before.bytes_written) as f64 / denominator;
                println!("Member ID {id}: read {read:.2} MiB ({read_rate:.2} MiB/s), wrote {written:.2} MiB ({write_rate:.2} MiB/s)");
                continue;
            }
        }
        println!("Member ID {id}: read {read:.2} MiB, wrote {written:.2} MiB");
    }
    println!(
        "Staged: {}, slabs: {} large / {} small, compacted: {}, dirty write-intent rows: {}",
        human_size(current.staged_bytes),
        current.slabs_large,
        current.slabs_small,
        current.compacted_slabs,
        current.dirty_write_intent_rows
    );
    print_usb_storage(
        "USB stored",
        current.physical_usb_bytes,
        current.logical_usb_bytes,
    );
    if let Some(error) = &current.last_stats_error {
        eprintln!("Incomplete statistics: {error}");
    }
    if let Some(fault) = pool.last_fault() {
        let labels = engine_labels(pool);
        match fault.member_id {
            Some(id) => eprintln!("{}: {}", label_or_unknown(&labels, id), fault.reason),
            None => eprintln!("{}", fault.reason),
        }
    }
}

fn print_usb_storage(label: &str, physical: u64, logical: u64) {
    let ratio = match (physical, logical) {
        (_, 0) => "n/a".into(),
        (0, _) => "∞x".into(),
        _ => format!("{:.2}x", logical as f64 / physical as f64),
    };
    let saved = if logical == 0 {
        0.0
    } else {
        100.0 * (logical.saturating_sub(physical) as f64 / logical as f64)
    };
    println!(
        "{label}: {} physical / {} logical ({ratio}, saved {saved:.1}%)",
        human_size(physical),
        human_size(logical)
    );
}

fn checked_units(value: u64, multiplier: u64, option: &str) -> io::Result<u64> {
    value.checked_mul(multiplier).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{option} is too large"),
        )
    })
}

fn mib(value: u64) -> io::Result<u64> {
    value
        .checked_mul(MIB)
        .filter(|&bytes| bytes > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid size in MiB"))
}

fn mib_allow_zero(value: u64) -> io::Result<u64> {
    checked_units(value, MIB, "--cache-mb")
}

fn kib(value: usize) -> io::Result<usize> {
    value
        .checked_mul(1024)
        .filter(|&bytes| bytes > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid size in KiB"))
}

fn human_size(bytes: u64) -> String {
    let mut size = bytes as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB", "PiB"] {
        if size < 1024.0 || unit == "PiB" {
            return format!("{size:.2} {unit}");
        }
        size /= 1024.0;
    }
    unreachable!()
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    use usbpool_core::device_id::StorageTransport;
    use usbpool_core::v6::{
        meta_db::{extents, write_intents, MetaDb, META_DB_FILE},
        slab_bin_name, DATA_DIR_NAME, SLAB_DISK_BYTES, STRIPE_CLUSTERS,
    };
    use usbpool_core::{MemberDeviceIdentity, CLUSTER_SIZE};

    const REPLACED: u32 = 1;
    const CAPTURE_CHILD: &str = "USBPOOL_REPLACE_MEMBER_TEST_CAPTURE_CHILD";
    const DATA: [u8; CLUSTER_SIZE] = [0x67; CLUSTER_SIZE];

    struct ReplacementFixture {
        _dir: tempfile::TempDir,
        roots: [PathBuf; 2],
        replacement: PathBuf,
        meta: PathBuf,
        options: PoolOpenOptions,
    }

    impl ReplacementFixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let roots = [dir.path().join("member-0"), dir.path().join("member-1")];
            let meta = dir.path().join("meta");
            let replacement = dir.path().join("replacement");
            let identities: BTreeMap<_, _> = roots
                .iter()
                .chain(std::iter::once(&replacement))
                .enumerate()
                .map(|(id, root)| {
                    (
                        root.clone(),
                        MemberDeviceIdentity {
                            volume_id: Some(format!("volume-{id}")),
                            physical_disk_id: Some(id as u32),
                            transport: StorageTransport::Usb {
                                device_id: format!("device-{id}"),
                                hub_id: "test-hub".into(),
                            },
                        },
                    )
                })
                .collect();
            PoolEngine::init(
                &roots,
                PoolInitOptions {
                    raid_mode: RaidMode::Raid5,
                    meta_dir: Some(meta.clone()),
                    reserve_percent: 0,
                    member_quota_bytes: Some(24 * SLAB_DISK_BYTES),
                    ram_cache_bytes: 64 * MIB,
                    device_identity_overrides: identities.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
            let options = PoolOpenOptions {
                meta_dir_override: Some(meta.clone()),
                device_identity_overrides: identities,
                ..Default::default()
            };
            Self {
                _dir: dir,
                roots,
                replacement,
                meta,
                options,
            }
        }

        fn replace(&self) -> Result<()> {
            run_replace_member(
                &self.roots[..1],
                self.options.clone(),
                REPLACED,
                &self.replacement,
            )
        }
    }

    // The child exercises the same function with normal stdout printing.
    fn capture_stdout(test_name: &str) -> String {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test_name, "--nocapture"])
            .env(CAPTURE_CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout
    }

    #[test]
    fn replace_member_reopens_with_intact_data() {
        if std::env::var_os(CAPTURE_CHILD).is_none() {
            let stdout = capture_stdout("tests::replace_member_reopens_with_intact_data");
            assert!(
                stdout.contains("Replaced member ID 1, rebuilt 1 rows"),
                "{stdout}"
            );
            return;
        }

        let fixture = ReplacementFixture::new();
        let pool = PoolEngine::open_with_options(&fixture.roots, fixture.options.clone()).unwrap();
        let file = pool.create_file("keep.bin", 0).unwrap();
        assert_eq!(pool.write_at(file.id, 0, &DATA).unwrap(), DATA.len());
        pool.shutdown().unwrap();
        drop(pool);

        fixture.replace().unwrap();
        let reopened = PoolEngine::open_with_options(
            &[fixture.roots[0].clone(), fixture.replacement.clone()],
            fixture.options.clone(),
        )
        .unwrap();
        assert!(!reopened.is_degraded());
        let file = reopened.stat_path("keep.bin").unwrap();
        let mut actual = [0; CLUSTER_SIZE];
        assert_eq!(
            reopened.read_at(file.id, 0, &mut actual).unwrap(),
            DATA.len()
        );
        assert_eq!(actual, DATA);
        reopened.shutdown().unwrap();
    }

    #[test]
    fn replace_member_reports_partial_recovery() {
        if std::env::var_os(CAPTURE_CHILD).is_none() {
            let stdout = capture_stdout("tests::replace_member_reports_partial_recovery");
            assert!(
                stdout.contains("1 completed, 1 remaining dirty, 1 failed"),
                "{stdout}"
            );
            let lost = stdout
                .lines()
                .find(|line| line.starts_with("Lost range: part-0 "))
                .expect("missing loss range for part-0");
            assert!(
                lost.ends_with(&format!("offset 0, length {CLUSTER_SIZE} bytes")),
                "{lost}"
            );
            assert!(stdout.contains("Recovery partially completed"), "{stdout}");
            assert!(!stdout.contains("Replaced member ID"), "{stdout}");
            return;
        }

        let fixture = ReplacementFixture::new();
        let pool = PoolEngine::open_with_options(&fixture.roots, fixture.options.clone()).unwrap();
        // Seventeen clusters span two S rows, leaving one row recoverable.
        let files: Vec<_> = (0..=STRIPE_CLUSTERS)
            .map(|index| {
                let file = pool.create_file(&format!("part-{index}"), 0).unwrap();
                assert_eq!(pool.write_at(file.id, 0, &DATA).unwrap(), DATA.len());
                file.id
            })
            .collect();
        pool.shutdown().unwrap();
        drop(pool);

        let db_path = fixture.meta.join(META_DB_FILE);
        let (slab, slot) = {
            let db = MetaDb::open(&db_path).unwrap();
            let lost = &extents(db.connection(), files[0]).unwrap()[0];
            let kept = &extents(db.connection(), *files.last().unwrap()).unwrap()[0];
            assert_eq!(lost.slab_id, kept.slab_id);
            assert_ne!(
                lost.slab_slot_start as usize / STRIPE_CLUSTERS,
                kept.slab_slot_start as usize / STRIPE_CLUSTERS
            );
            (lost.slab_id, lost.slab_slot_start)
        };
        let mut survivor = OpenOptions::new()
            .write(true)
            .open(
                fixture.roots[0]
                    .join(DATA_DIR_NAME)
                    .join(slab_bin_name(slab)),
            )
            .unwrap();
        survivor
            .seek(SeekFrom::Start(u64::from(slot) * CLUSTER_SIZE as u64))
            .unwrap();
        survivor.write_all(&[0xff]).unwrap();
        survivor.sync_all().unwrap();
        drop(survivor);

        assert_eq!(
            fixture.replace().unwrap_err().to_string(),
            "recovery incomplete"
        );
        let block = SuperblockV6::read_member_root(&fixture.replacement).unwrap();
        assert_eq!(block.member_id, REPLACED);
        assert_eq!(block.member_gen, 0);
        let db = MetaDb::open(&db_path).unwrap();
        let row = u8::try_from(slot as usize / STRIPE_CLUSTERS).unwrap();
        assert_eq!(
            write_intents(db.connection(), REPLACED).unwrap(),
            vec![(slab, row)]
        );
    }
}
