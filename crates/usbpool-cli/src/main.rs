use std::error::Error;
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use usbpool_core::{
    resolve_pool_members, scan_pools, AutoTierConfig, CacheMode, CompressionCodec,
    FileRecoveryStatus, LostRangeKind, MemberState, MemberTarget, PoolEngine, PoolInitOptions,
    PoolFormat, PoolManifest, PoolOpenOptions, PoolStatsSnapshot, RaidMode, RebuildReport, ScrubMode,
    ScrubOptions, TransferProgress,
    DEFAULT_COMPRESSION_LEVEL, DEFAULT_DESTAGE_GRACE_SECS, DEFAULT_RAM_CACHE_BYTES,
    DEFAULT_RESERVE_PERCENT, DEFAULT_USB_SPEED_LIMIT_PERCENT,
};

mod bench;
mod format_v5;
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
        /// Pool format version. Specify 4 only for legacy workflows.
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(4..=5))]
        format_version: u32,
        #[arg(long, required = true, value_delimiter = ',', value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, default_value = "usbpool")]
        name: String,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
        #[arg(long, default_value_t = 256)]
        stripe_kb: usize,
        #[arg(long, value_enum)]
        mode: Option<Mode>,
        #[arg(long, value_enum, default_value = "write-back")]
        cache_mode: CacheModeArg,
        /// RAM L1 cache capacity in MiB.
        #[arg(long, default_value_t = DEFAULT_RAM_CACHE_BYTES / MIB)]
        ram_cache_mb: u64,
        /// Local L2 cache capacity in MiB. 0 = RAM-only (disables local spillover and auto-tier).
        #[arg(long, default_value_t = 4096)]
        cache_mb: u64,
        #[command(flatten)]
        compression: CompressionOptions,
        #[arg(long, default_value_t = DEFAULT_DESTAGE_GRACE_SECS)]
        grace_sec: u64,
        #[arg(long, default_value_t = DEFAULT_RESERVE_PERCENT, value_parser = clap::value_parser!(u8).range(0..=50))]
        reserve_pct: u8,
        /// Sustained read and write speed for USB 3.x members. 100 is unlimited.
        #[arg(long, default_value_t = DEFAULT_USB_SPEED_LIMIT_PERCENT, value_parser = clap::value_parser!(u8).range(1..=100))]
        usb_speed_limit_percent: u8,
        /// Legacy destage limit in MiB/s. Zero is unlimited.
        #[arg(long, default_value_t = 0)]
        destage_limit_mbps: u32,
        #[arg(long, default_value_t = 0)]
        destage_cooldown_ms: u64,
        #[arg(long, default_value_t = 4096)]
        hot_tier_mb: u64,
        #[arg(long, default_value_t = 512)]
        hot_max_file_mb: u64,
        #[arg(long, default_value_t = 60)]
        cold_after_min: u64,
        /// Replace the default Hot extensions. Accepts comma-separated or repeated values.
        #[arg(long, value_delimiter = ',', value_name = "EXT")]
        hot_ext: Vec<String>,
        #[arg(long)]
        no_auto_tier: bool,
        /// Store new pool payloads without masking.
        #[arg(long)]
        no_mask: bool,
        #[arg(long)]
        force: bool,
        /// Allow a protected pool on shared or unidentified devices in tests.
        #[arg(long)]
        allow_shared_device_for_test: bool,
    },
    /// Copy a stable source into a v5 pool, verify it from USB and publish its name.
    ImportVerified {
        #[command(flatten)]
        pool: MaintenancePool,
        #[arg(long, value_name = "FILE")]
        source: PathBuf,
        #[arg(long, value_name = "POOL_PATH")]
        target: String,
        #[arg(long)]
        replace: bool,
    },
    /// Copy an offline v4 pool into a separate, empty v5 pool and verify it from USB.
    MigrateV4 {
        #[arg(long, required = true, value_delimiter = ',', value_name = "PATH")]
        source_disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR")]
        source_meta: Option<PathBuf>,
        #[arg(long, required = true, value_delimiter = ',', value_name = "PATH")]
        target_disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR")]
        target_meta: Option<PathBuf>,
    },
    /// Rebuild lost metadata from the member directories.
    Rebuild {
        #[arg(long, required = true, value_delimiter = ',', value_name = "PATH")]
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
        #[arg(long, value_delimiter = ',', value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
    },
    /// Discover pools on Windows volumes and in additional directories.
    Scan {
        #[arg(long, value_delimiter = ',', value_name = "PATH")]
        extra_dirs: Vec<PathBuf>,
    },
    /// Register a new member while the pool is offline.
    AddMember {
        #[command(flatten)]
        pool: MaintenancePool,
        #[arg(long, value_name = "PATH")]
        new_disk: PathBuf,
        #[arg(long)]
        force: bool,
        /// Allow a protected pool on shared or unidentified devices in tests.
        #[arg(long)]
        allow_shared_device_for_test: bool,
    },
    /// Rebuild an offline member on a fresh disk, retaining its v5 member ID.
    ReplaceMember {
        #[command(flatten)]
        pool: MaintenancePool,
        #[arg(long)]
        member_id: u32,
        #[arg(long, value_name = "PATH")]
        new_disk: PathBuf,
        #[arg(long)]
        allow_shared_device_for_test: bool,
    },
    /// Complete an interrupted v5 switch, specifying all participating directories.
    ResumeV5 {
        #[arg(long)]
        meta: PathBuf,
        #[arg(long, value_delimiter = ',', required = true)]
        disks: Vec<PathBuf>,
    },
    /// Evacuate and remove a member while the pool is offline.
    RemoveMember {
        #[command(flatten)]
        pool: MaintenancePool,
        #[arg(long, value_name = "ID_OR_PATH")]
        remove: OsString,
        #[cfg(windows)]
        #[arg(long, conflicts_with = "restore_letter")]
        keep_folder_mount: bool,
        #[cfg(windows)]
        #[arg(long, value_parser = windows_commands::drive_letter)]
        restore_letter: Option<char>,
    },
    /// Redistribute stored data while the pool is offline.
    Rebalance {
        #[command(flatten)]
        pool: MaintenancePool,
    },
    /// Verify stored data and repair damage when a redundant copy is available.
    Scrub {
        #[command(flatten)]
        pool: MaintenancePool,
        #[arg(long)]
        incremental: bool,
        #[arg(long)]
        resume: bool,
        #[arg(long)]
        verify_only: bool,
        /// Include local SSD stage and tail data in the check.
        #[arg(long)]
        include_local_cache: bool,
        #[arg(long)]
        stale_after_secs: Option<u64>,
        #[arg(long)]
        full_interval_secs: Option<u64>,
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
        #[arg(long, value_delimiter = ',', value_name = "PATH")]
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
        /// Override the local L2 cache capacity in MiB. 0 = RAM-only (disables local spillover and auto-tier).
        #[arg(long)]
        cache_mb: Option<u64>,
        #[arg(long)]
        grace_sec: Option<u64>,
        /// Override the USB 3.x speed limit in percent. 100 is unlimited.
        #[arg(long, value_parser = clap::value_parser!(u8).range(1..=100))]
        usb_speed_limit_percent: Option<u8>,
        #[arg(long)]
        destage_limit_mbps: Option<u32>,
        #[arg(long)]
        destage_cooldown_ms: Option<u64>,
        #[arg(long)]
        cold_after_min: Option<u64>,
        #[arg(long)]
        no_auto_tier: bool,
        #[arg(long)]
        fast_unmount: bool,
        /// Fail unmount if the latest metadata generation is unavailable on USB.
        #[arg(long)]
        require_usb_backup: bool,
        /// Allow read-only access when active members are missing.
        #[arg(long)]
        degraded: bool,
        /// Open for recovery with no changes to the members or metadata.
        #[arg(long)]
        read_only: bool,
        /// Drain Hot files to USB as part of a normal unmount.
        #[arg(long)]
        drain_hot_on_unmount: bool,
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
        /// Require the latest USB metadata backup when closing daemon-managed mounts.
        #[arg(long)]
        require_usb_backup: bool,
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
        #[arg(long, default_value_t = 256)]
        stripe_kb: usize,
        #[arg(long, default_value_t = 1024)]
        block_kb: usize,
        /// RAM L1 cache capacity in MiB for the pool benchmark.
        #[arg(long)]
        ram_cache_mb: Option<u64>,
        /// Local L2 capacity in MiB for the pool benchmark. 0 = RAM-only (disables local spillover and auto-tier).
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
    #[arg(long, value_delimiter = ',', value_name = "PATH")]
    disks: Vec<PathBuf>,
    #[arg(long, value_delimiter = ',', value_name = "PATH")]
    extra_dirs: Vec<PathBuf>,
}

impl MaintenancePool {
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
    #[arg(long, value_enum, default_value = "zstd")]
    compression: CompressionArg,
    #[arg(long, default_value_t = DEFAULT_COMPRESSION_LEVEL, value_parser = clap::value_parser!(i32).range(1..=19))]
    compression_level: i32,
}

#[derive(Clone, Copy, ValueEnum)]
enum CompressionArg {
    Zstd,
    Lz4,
    None,
}

impl From<CompressionArg> for CompressionCodec {
    fn from(codec: CompressionArg) -> Self {
        match codec {
            CompressionArg::Zstd => Self::Zstd,
            CompressionArg::Lz4 => Self::Lz4,
            CompressionArg::None => Self::None,
        }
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

fn print_rebuild_report(report: &RebuildReport) {
    if report.dry_run {
        println!("Dry run: true (no files modified)");
    }
    if let Some(v5) = &report.v5 { format_v5::print_report(v5); }
    println!("Estimated meta bytes: {}", report.estimated_meta_bytes);
    if report.estimated_parity_bytes > 0 {
        println!("Estimated parity bytes: {}", report.estimated_parity_bytes);
    }
    if let Some(path) = &report.preserved_backup_dir {
        println!("Preserved original metadata: {}", path.display());
    }
    let backup = report
        .used_backup_gen
        .map_or_else(|| "none".into(), |gen| gen.to_string());
    println!("Backup generation: {backup}");
    println!("Recovered files: {}", report.recovered_files);
    println!("Partial files: {}", report.partial_files);
    println!("Lost bytes: {}", report.lost_bytes);
    if report.stale_only_files > 0 {
        println!("Stale-only files: {}", report.stale_only_files);
    }
    if report.unverifiable_files > 0 {
        println!("Unverifiable files: {}", report.unverifiable_files);
    }
    if report.loss_bytes_unknown {
        println!("Total loss includes an unknown number of bytes");
    }
    if !report.missing_members.is_empty() {
        println!("Missing members: {:?}", report.missing_members);
    }
    if report.unrecoverable_files > 0 {
        println!(
            "Unrecoverable SSD-only files dropped: {}",
            report.unrecoverable_files
        );
    }
    println!("Recovered packs: {}", report.recovered_packs);
    println!("Recovered stripes: {}", report.recovered_stripes);
    if report.unprotected_stripes > 0 {
        println!("Unprotected stripes: {}", report.unprotected_stripes);
    }
    if report.regenerated_parity_groups > 0 {
        println!(
            "Regenerated parity groups: {}",
            report.regenerated_parity_groups
        );
    }
    println!("Skipped corrupt: {}", report.skipped_corrupt);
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
                LostRangeKind::StaleUsbAvailable => "stale-usb-available",
            };
            println!("  {}..{} {kind}", range.offset, range.offset + range.len);
        }
    }
}

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Init {
            format_version,
            disks,
            name,
            meta,
            stripe_kb,
            mode,
            cache_mode,
            ram_cache_mb,
            cache_mb,
            compression,
            grace_sec,
            reserve_pct,
            usb_speed_limit_percent,
            destage_limit_mbps,
            destage_cooldown_ms,
            hot_tier_mb,
            hot_max_file_mb,
            cold_after_min,
            hot_ext,
            no_auto_tier,
            no_mask,
            force,
            allow_shared_device_for_test,
        } => {
            let format = PoolFormat::try_from(format_version)?;
            let mode = mode.unwrap_or(match format {
                PoolFormat::V4 => Mode::Raid0,
                PoolFormat::V5 => Mode::Raid5,
            });
            let max_cache_bytes = mib_allow_zero(cache_mb)?;
            let mut auto_tier = AutoTierConfig {
                enabled: !no_auto_tier && max_cache_bytes != 0,
                max_hot_tier_bytes: checked_units(hot_tier_mb, MIB, "--hot-tier-mb")?,
                max_hot_file_bytes: checked_units(hot_max_file_mb, MIB, "--hot-max-file-mb")?,
                cold_after_secs: checked_units(cold_after_min, 60, "--cold-after-min")?,
                ..AutoTierConfig::default()
            };
            if !hot_ext.is_empty() {
                auto_tier.hot_extensions = hot_ext
                    .iter()
                    .map(|ext| ext.trim().to_lowercase())
                    .collect();
            }
            #[cfg(windows)]
            warn_about_metadata_storage(meta.as_deref());
            let manifest = PoolEngine::init(
                &disks,
                PoolInitOptions {
                    format,
                    pool_name: name,
                    stripe_size: kib(stripe_kb)?,
                    raid_mode: mode.into(),
                    force,
                    meta_dir: meta,
                    cache_mode: cache_mode.into(),
                    ram_cache_bytes: mib(ram_cache_mb)?,
                    max_cache_bytes,
                    compression: compression.compression.into(),
                    compression_level: compression.compression_level,
                    destage_grace_secs: grace_sec,
                    reserve_percent: reserve_pct,
                    usb_speed_limit_percent,
                    destage_limit_mbps,
                    destage_cooldown_ms,
                    auto_tier,
                    payload_mask: !no_mask,
                    pack_replication: 1,
                    allow_shared_device_for_test,
                    ..PoolInitOptions::default()
                },
            )?;
            println!("Initialized pool");
            print_manifest(&manifest);
            println!("Members: {}", disks.len());
            println!("Meta dir: {}", manifest.meta_dir.display());
            print_device_topology(&PoolEngine::inspect_member_devices(&disks));
        }
        Command::ImportVerified { pool, source, target, replace } => {
            let members = pool.member_paths()?;
            format_v5::import_verified(&members, &pool.meta, &source, &target, replace)?;
        }
        Command::MigrateV4 { source_disks, source_meta, target_disks, target_meta } => {
            format_v5::migrate(&source_disks, source_meta, &target_disks, target_meta)?;
        }
        Command::Rebuild {
            disks,
            meta,
            force,
            dry_run,
            allow_partial,
            json,
        } => {
            let report = usbpool_core::rebuild_meta_with_options(
                &disks,
                &meta,
                usbpool_core::RebuildOptions { force, dry_run },
            )?;
            if json {
                report.write_json(io::stdout().lock())?;
                println!();
            } else {
                print_rebuild_report(&report);
            }
            if !allow_partial
                && (report.partial_files > 0
                    || report.stale_only_files > 0
                    || report.unverifiable_files > 0
                    || report.lost_bytes > 0
                    || report.loss_bytes_unknown
                    || report.unrecoverable_files > 0
                    || report.skipped_corrupt > 0)
            {
                return Err("rebuild did not fully recover the pool".into());
            }
        }
        Command::Info { disks, meta } => {
            let disks = member_paths(meta.as_deref(), &disks, &[])?;
            let info = PoolEngine::inspect_with_meta(&disks, meta.as_deref())?;
            print_manifest(&info.manifest);
            println!("Members: {}", info.members.len());
            println!("Format version: {}", info.manifest.format_version);
            println!("Created (Unix ms): {}", info.manifest.created_at_unix_ms);
            println!("SSD meta dir: {}", info.meta_dir.display());
            println!(
                "SSD usage: {} meta / {} tails / {} pending stage ({} dirty stripes)",
                human_size(info.ssd_meta_bytes),
                human_size(info.ssd_tail_bytes),
                human_size(info.ssd_stage_bytes),
                info.pending_dirty_stripes
            );
            print_usb_storage(
                "USB stored",
                info.physical_usb_bytes,
                info.logical_usb_bytes,
            );
            println!("Zero stripes skipped: {}", info.zero_stripes_skipped);
            print_hot_usage(info.hot_files_count, info.hot_tier_bytes);
            for member in &info.members {
                let state = match member.state {
                    MemberState::Active => "active",
                    MemberState::Removing => "removing",
                };
                println!(
                    "Member {} {} ({state}): {} total / {} free / {} reserved",
                    member.member_id,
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
        Command::AddMember {
            pool,
            new_disk,
            force,
            allow_shared_device_for_test,
        } => {
            let mut existing = pool.member_paths()?;
            let id = PoolEngine::add_member_with_options(
                &pool.meta,
                &existing,
                &new_disk,
                force,
                allow_shared_device_for_test,
            )?;
            println!("Added member {id} at {}", new_disk.display());
            existing.push(new_disk);
            print_device_topology(&PoolEngine::inspect_member_devices(&existing));
        }
        Command::ReplaceMember { pool, member_id, new_disk, allow_shared_device_for_test } => {
            let roots = pool.member_paths()?;
            let report = PoolEngine::replace_member_with_options(
                &pool.meta, &roots, usbpool_core::MemberTarget::Id(member_id), &new_disk,
                false, allow_shared_device_for_test, &std::sync::atomic::AtomicBool::new(false),
                |progress| print_transfer("Replacing member", progress),
            )?;
            println!("Replaced member {member_id}, moved {} stripes", report.moved_stripes);
        }
        Command::ResumeV5 { meta, disks } => {
            PoolEngine::resume_v5_maintenance(&meta, &disks)?;
            println!("Completed v5 maintenance");
        }
        Command::RemoveMember {
            pool,
            remove,
            #[cfg(windows)]
            keep_folder_mount,
            #[cfg(windows)]
            restore_letter,
        } => {
            let existing = pool.member_paths()?;
            let target = match remove.to_str().and_then(|value| value.parse::<u32>().ok()) {
                Some(id) => MemberTarget::Id(id),
                None => MemberTarget::Path(PathBuf::from(remove)),
            };
            #[cfg(windows)]
            let restore_volume = (!keep_folder_mount)
                .then(|| windows_commands::removed_member_volume(&target, &existing))
                .flatten();
            let summary = PoolEngine::remove_member(&pool.meta, &existing, target, |progress| {
                print_transfer("Evacuating", progress);
            })?;
            println!(
                "Removed member {} (moved {} stripes, {:.2} MiB)",
                summary.removed_member_id,
                summary.moved_stripes,
                to_mib(summary.moved_bytes)
            );
            #[cfg(windows)]
            if let Some(guid) = restore_volume {
                windows_commands::restore_removed_member(guid, restore_letter)?;
            }
        }
        Command::Rebalance { pool } => {
            let existing = pool.member_paths()?;
            let summary = PoolEngine::rebalance(&pool.meta, &existing, |progress| {
                print_transfer("Rebalancing", progress);
            })?;
            println!(
                "Rebalanced: moved {} stripes ({:.2} MiB), compacted {} shards",
                summary.moved_stripes,
                to_mib(summary.moved_bytes),
                summary.compacted_shards
            );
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
        Command::Daemon {
            pipe,
            require_usb_backup,
        } => daemon::run(&pipe, require_usb_backup)?,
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
        Command::Scrub { pool, incremental, resume, verify_only, include_local_cache, stale_after_secs, full_interval_secs } => {
            let cancel = std::sync::Arc::new(AtomicBool::new(false));
            #[cfg(windows)]
            {
                let cancel = cancel.clone();
                ctrlc::set_handler(move || cancel.store(true, std::sync::atomic::Ordering::Release))?;
            }
            let members = pool.member_paths()?;
            let v5 = PoolEngine::member_format(&members)? == PoolFormat::V5;
            if v5 && (incremental || resume || include_local_cache) {
                return Err(usbpool_core::PoolError::UnsupportedV5Operation(
                    "incremental scrub or local cache scrub",
                ).into());
            }
            let engine = PoolEngine::open_with_options(
                &members,
                PoolOpenOptions {
                    meta_dir_override: Some(pool.meta),
                    ..PoolOpenOptions::default()
                }.with_read_only(v5 && verify_only),
            )?;
            #[cfg(windows)]
            engine.set_member_hub_groups(usbpool_win::volumes::member_hub_groups_for_members(
                &engine.member_roots_with_ids(),
            ));
            let report = engine.scrub_cancellable(
                ScrubOptions {
                    include_local_cache,
                    repair: !verify_only,
                    mode: if incremental { ScrubMode::Incremental } else { ScrubMode::Full },
                    stale_after: stale_after_secs.map(Duration::from_secs),
                    full_scrub_interval: full_interval_secs.map(Duration::from_secs),
                    resume,
                    ..ScrubOptions::default()
                },
                &cancel,
            );
            let shutdown = engine.shutdown_with_mode(false);
            let report = report?;
            if let Some(v5) = &report.v5 { format_v5::print_report(v5); }
            println!("Scrub mode: {:?}", report.mode);
            if report.promoted_to_full {
                println!("Promoted to full: true");
            }
            if report.resumed {
                println!("Resumed: true");
            }
            if report.cancelled && report.checkpoint_saved {
                println!("Cancelled: true (checkpoint saved)");
            }
            if report.skipped_unchanged_stripes > 0 {
                println!("Skipped unchanged stripes: {}", report.skipped_unchanged_stripes);
            }
            println!(
                "Stripes checked: {}, corrupt: {}, repaired: {}",
                report.stripes_checked, report.stripes_corrupt, report.stripes_repaired
            );
            println!(
                "Parity checked: {}, corrupt: {}, repaired: {}",
                report.parity_checked, report.parity_corrupt, report.parity_repaired
            );
            println!(
                "Packs checked: {}, corrupt: {}, repaired: {}",
                report.packs_checked, report.packs_corrupt, report.packs_repaired
            );
            if include_local_cache {
                println!(
                    "Local SSD stage checked: {}, tails checked: {}, corrupt: {}, unverified: {}",
                    report.local_stage_checked, report.local_tail_checked,
                    report.local_corrupt, report.local_unverified,
                );
                if !report.local_corrupt_files.is_empty() {
                    println!("Local SSD corrupt file IDs: {:?}", report.local_corrupt_files);
                }
            }
            for error in &report.errors {
                println!("{error}");
            }
            shutdown?;
            if !report.errors.is_empty()
                || report.stripes_corrupt > report.stripes_repaired
                || report.parity_corrupt > report.parity_repaired
                || report.packs_corrupt > report.packs_repaired
                || report.v5.as_ref().is_some_and(|v5| v5.status != usbpool_core::commit_v5::RecoveryStatus::Complete)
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
            grace_sec,
            usb_speed_limit_percent,
            destage_limit_mbps,
            destage_cooldown_ms,
            cold_after_min,
            no_auto_tier,
            fast_unmount,
            require_usb_backup,
            degraded,
            read_only,
            drain_hot_on_unmount,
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
                meta_dir_override: meta,
                cache_mode_override: cache_mode.map(Into::into),
                ram_cache_bytes_override: ram_cache_mb.map(mib).transpose()?,
                max_cache_bytes_override: cache_mb.map(mib_allow_zero).transpose()?,
                destage_grace_ms: grace_sec
                    .map(|sec| checked_units(sec, 1000, "--grace-sec"))
                    .transpose()?,
                destage_limit_mbps_override: destage_limit_mbps,
                usb_speed_limit_percent_override: usb_speed_limit_percent,
                destage_cooldown_ms_override: destage_cooldown_ms,
                cold_after_secs_override: cold_after_min
                    .map(|min| checked_units(min, 60, "--cold-after-min"))
                    .transpose()?,
                auto_tier_enabled_override: no_auto_tier.then_some(false),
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
                    drain_hot_on_unmount,
                    require_usb_backup,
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
                    drain_hot_on_unmount,
                    require_usb_backup,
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
                        stripe_size: kib(stripe_kb)?,
                        ram_cache_bytes: ram_cache_mb
                            .map(mib)
                            .transpose()?
                            .unwrap_or(DEFAULT_RAM_CACHE_BYTES),
                        max_cache_bytes: mib_allow_zero(cache_mb)?,
                        compression: compression.compression.into(),
                        compression_level: compression.compression_level,
                        reserve_percent: 0,
                        auto_tier: AutoTierConfig {
                            enabled: false,
                            ..AutoTierConfig::default()
                        },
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
        Some(meta) => Ok(resolve_pool_members(meta, disks, extra_dirs)?),
        None if !disks.is_empty() => Ok(disks.to_vec()),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--meta <DIR> is required for automatic discovery when --disks is omitted",
        )
        .into()),
    }
}

fn scan(extra_dirs: &[PathBuf]) -> Result<()> {
    let pools = scan_pools(extra_dirs)?;
    if pools.is_empty() {
        println!("No usbpool pools found.");
    }
    for pool in pools {
        println!("Pool ID: {}", pool.pool_id);
        println!("Format version: {}", pool.format_version);
        println!("Name: {}", pool.pool_name);
        println!("Meta dir: {}", pool.meta_dir.display());
        for member in pool.found_members {
            println!(
                "Member {} {} ({} total / {} free)",
                member.member_id,
                member.root.display(),
                human_size(member.total_bytes),
                human_size(member.free_bytes)
            );
        }
        if !pool.missing_member_ids.is_empty() {
            println!("Missing member IDs: {:?}", pool.missing_member_ids);
        }
        if !pool.removing_member_ids.is_empty() {
            println!("Removing member IDs: {:?}", pool.removing_member_ids);
        }
    }
    Ok(())
}

fn print_transfer(action: &str, progress: TransferProgress) {
    println!(
        "{action}: {}/{} stripes ({:.2} / {:.2} MiB)",
        progress.moved_stripes,
        progress.total_stripes,
        to_mib(progress.moved_bytes),
        to_mib(progress.total_bytes)
    );
}

fn print_device_topology(report: &usbpool_core::DeviceFaultDomainReport) {
    println!(
        "Independent physical devices: {}",
        report.independent_physical_devices
    );
    if !report.shared_volume_groups.is_empty() {
        println!("Shared volume member indices: {:?}", report.shared_volume_groups);
    }
    if !report.shared_physical_disk_groups.is_empty() {
        println!(
            "Shared physical disk member indices: {:?}",
            report.shared_physical_disk_groups
        );
    }
    if !report.unidentifiable_members.is_empty() {
        println!("Unidentifiable member indices: {:?}", report.unidentifiable_members);
    }
    println!(
        "Independent device protection available: {}",
        report.protection_fault_domain_satisfied
    );
}

fn print_manifest(manifest: &PoolManifest) {
    println!("Pool ID: {}", manifest.pool_id);
    println!("Format version: {}", manifest.format_version);
    println!("Name: {}", manifest.pool_name);
    println!("Stripe size: {} KiB", manifest.stripe_size / 1024);
    println!(
        "Mode: {}",
        match manifest.raid_mode {
            RaidMode::Raid0 => "raid0",
            RaidMode::Raid5 => "raid5",
        }
    );
    let cache_mode = match manifest.cache_mode {
        CacheMode::WriteBack => "write-back",
        CacheMode::WriteThrough => "write-through",
    };
    println!("Cache mode: {cache_mode}");
    println!(
        "RAM L1 cache limit: {}",
        human_size(manifest.ram_cache_bytes)
    );
    let l2_limit = if manifest.max_cache_bytes == 0 {
        "0 MiB (RAM-only)".into()
    } else {
        human_size(manifest.max_cache_bytes)
    };
    println!("Local disk L2 cache limit: {l2_limit}");
    println!(
        "Compression: {}",
        compression_label(manifest.compression, manifest.compression_level)
    );
    println!("Destage grace: {} s", manifest.destage_grace_secs);
    println!("USB reserve: {}%", manifest.reserve_percent);
    println!("USB speed limit: {}%", manifest.usb_speed_limit_percent);
    let throttle = match manifest.destage_limit_mbps {
        0 => "unlimited".into(),
        limit => format!("{limit} MiB/s"),
    };
    println!(
        "Destage throttle: {throttle}, cooldown: {} ms",
        manifest.destage_cooldown_ms
    );
    let tier = &manifest.auto_tier;
    println!(
        "Auto tiering: {} (Hot limit {}, max file {}, Cold after {} s)",
        if tier.enabled { "enabled" } else { "disabled" },
        human_size(tier.max_hot_tier_bytes),
        human_size(tier.max_hot_file_bytes),
        tier.cold_after_secs
    );
    println!("Hot extensions: {}", tier.hot_extensions.join(", "));
}

fn compression_label(codec: CompressionCodec, level: i32) -> String {
    match codec {
        CompressionCodec::Zstd => format!("zstd (level {level})"),
        CompressionCodec::Lz4 => "lz4".into(),
        CompressionCodec::None => "none".into(),
    }
}

const MIB: u64 = 1024 * 1024;

fn to_mib(bytes: u64) -> f64 {
    bytes as f64 / MIB as f64
}

fn print_stats(
    pool: &PoolEngine,
    current: &PoolStatsSnapshot,
    previous: Option<(&PoolStatsSnapshot, Duration)>,
) {
    for (index, (id, disk)) in pool.member_ids().zip(&current.disks).enumerate() {
        let read = to_mib(disk.bytes_read);
        let written = to_mib(disk.bytes_written);
        if let Some((before, interval)) = previous {
            let before = &before.disks[index];
            let seconds = interval.as_secs_f64().max(f64::EPSILON);
            let read_rate = to_mib(disk.bytes_read.saturating_sub(before.bytes_read)) / seconds;
            let write_rate =
                to_mib(disk.bytes_written.saturating_sub(before.bytes_written)) / seconds;
            println!(
                "Member {id}: read {read:.2} MiB ({read_rate:.2} MiB/s), wrote {written:.2} MiB ({write_rate:.2} MiB/s)"
            );
        } else {
            println!("Member {id}: read {read:.2} MiB, wrote {written:.2} MiB");
        }
        if disk.shard_sync_count != 0 || disk.parity_sync_count != 0 {
            println!(
                "  Cumulative shard write/sync: {}/{} us ({} syncs), parity write/sync: {}/{} us ({} syncs)",
                disk.shard_write_us, disk.shard_sync_us, disk.shard_sync_count,
                disk.parity_write_us, disk.parity_sync_us, disk.parity_sync_count,
            );
        }
    }
    println!(
        "Destage batches: {} ({} during drain), committed: {:.2} MiB, superseded on transfer: {:.2} MiB",
        current.destage_batches,
        current.destage_drain_batches,
        to_mib(current.destage_committed_bytes),
        to_mib(current.destage_superseded_bytes),
    );
    let costs = &current.costs;
    let metadata = &costs.metadata;
    println!(
        "Cumulative metadata commits: {} in {} us (commit_full path: {} in {} us), save_undo input: {} bytes",
        metadata.commit.count,
        metadata.commit.total_us,
        metadata.commit_full_path.count,
        metadata.commit_full_path.total_us,
        metadata.save_undo_bytes,
    );
    println!(
        "Cumulative WAL checkpoint attempts: PASSIVE {} in {} us, TRUNCATE {} in {} us",
        metadata.checkpoint_passive.count,
        metadata.checkpoint_passive.total_us,
        metadata.checkpoint_truncate.count,
        metadata.checkpoint_truncate.total_us,
    );
    println!(
        "Cumulative state-lock acquisition: {} in {} us, destage compression: {} us, parity preparation: {} us",
        costs.state_lock.count,
        costs.state_lock.total_us,
        costs.destage_compression_us,
        costs.parity_prepare_us,
    );
    println!(
        "Cumulative recovery replication wait: {} us ({} input frames), destage wait requested: {} us rate limit, {} us cooldown",
        costs.recovery_replication_wait_us,
        costs.recovery_replication_input_frames,
        costs.destage_rate_wait_requested_us,
        costs.destage_cooldown_wait_requested_us,
    );
    let destaged_rate = previous.map_or_else(String::new, |(before, interval)| {
        let rate = to_mib(current.destaged_bytes.saturating_sub(before.destaged_bytes))
            / interval.as_secs_f64().max(f64::EPSILON);
        format!(" ({rate:.2} MiB/s)")
    });
    println!(
        "RAM L1 cache: {} limit, {} dirty stripes ({}), {} dirty tails, {} clean, {} clean hits",
        human_size(current.ram_cache_cap_bytes),
        current.ram_dirty_stripes,
        human_size(current.ram_dirty_bytes),
        human_size(current.ram_tail_bytes),
        human_size(current.ram_clean_bytes),
        current.ram_clean_hits,
    );
    let l2_limit = if current.stage_cache_cap_bytes == 0 {
        "disabled (RAM-only)".into()
    } else {
        human_size(current.stage_cache_cap_bytes)
    };
    println!(
        "Local disk L2 cache: {l2_limit}, {} pending stage",
        human_size(current.pending_stage_bytes),
    );
    println!(
        "Pending USB drain: {} ({} pending dirty stripes, {} pending tails), {} total clean cache hits",
        human_size(current.pending_drain_bytes),
        current.pending_dirty_stripes,
        human_size(current.pending_tail_bytes),
        current.clean_cache_hits,
    );
    println!(
        "Destaged: {:.2} MiB{destaged_rate}, Tail W/R: {:.2}/{:.2} MiB, Stage W/R: {:.2}/{:.2} MiB",
        to_mib(current.destaged_bytes),
        to_mib(current.tail_bytes_written),
        to_mib(current.tail_bytes_read),
        to_mib(current.stage_bytes_written),
        to_mib(current.stage_bytes_read),
    );
    println!(
        "USB compression: {} logical / {} payload ({:.2}x, saved {:.1}%)",
        human_size(current.logical_usb_bytes),
        human_size(current.payload_usb_bytes),
        current.compression_ratio(),
        current.compression_saved_percent(),
    );
    let physical_comparison = if current.logical_usb_bytes == 0 {
        "n/a".to_string()
    } else if current.active_protected_usb_bytes > current.logical_usb_bytes {
        format!("+{:.1}% overhead", current.storage_overhead_percent())
    } else {
        let saved = current.logical_usb_bytes - current.active_protected_usb_bytes;
        let percent = 100.0 * saved as f64 / current.logical_usb_bytes as f64;
        format!("saved {percent:.1}%")
    };
    println!(
        "USB physical/logical: {} active physical (incl. headers, parity and replicas) / {} logical ({physical_comparison})",
        human_size(current.active_protected_usb_bytes),
        human_size(current.logical_usb_bytes),
    );
    println!(
        "USB allocation: {} pending reclaim, {} allocated",
        human_size(current.pending_reclaim_usb_bytes),
        human_size(current.allocated_usb_bytes),
    );
    print_hot_usage(current.hot_files_count, current.hot_tier_bytes);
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

fn print_hot_usage(files: u64, bytes: u64) {
    println!("Hot tier: {files} files ({})", human_size(bytes));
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
