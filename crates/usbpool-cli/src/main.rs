use std::error::Error;
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
#[cfg(windows)]
use usbpool_core::PoolOpenOptions;
use usbpool_core::{
    resolve_pool_members, scan_pools, AutoTierConfig, CacheMode, CompressionCodec, MemberState,
    MemberTarget, PoolEngine, PoolInitOptions, PoolManifest, PoolStatsSnapshot, RaidMode,
    TransferProgress, DEFAULT_COMPRESSION_LEVEL, DEFAULT_DESTAGE_GRACE_SECS,
    DEFAULT_RESERVE_PERCENT,
};

mod bench;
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
        #[arg(long, required = true, value_delimiter = ',', value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, default_value = "usbpool")]
        name: String,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
        #[arg(long, default_value_t = 256)]
        stripe_kb: usize,
        #[arg(long, value_enum, default_value = "raid0")]
        mode: Mode,
        #[arg(long, value_enum, default_value = "write-back")]
        cache_mode: CacheModeArg,
        #[arg(long, default_value_t = 4096)]
        cache_mb: u64,
        #[command(flatten)]
        compression: CompressionOptions,
        #[arg(long, default_value_t = DEFAULT_DESTAGE_GRACE_SECS)]
        grace_sec: u64,
        #[arg(long, default_value_t = DEFAULT_RESERVE_PERCENT, value_parser = clap::value_parser!(u8).range(0..=50))]
        reserve_pct: u8,
        /// Limit USB destaging in MiB/s. Zero is unlimited.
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
    },
    /// Show pool metadata and capacity.
    Info {
        /// Member paths. Omit to scan Windows volumes using --meta.
        #[arg(long, value_delimiter = ',', value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
    },
    /// Discover v4 pools on Windows volumes and in additional directories.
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
        #[arg(long, value_enum)]
        cache_mode: Option<CacheModeArg>,
        #[arg(long)]
        cache_mb: Option<u64>,
        #[arg(long)]
        grace_sec: Option<u64>,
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
        /// Drain Hot files to USB as part of a normal unmount.
        #[arg(long)]
        drain_hot_on_unmount: bool,
        #[arg(long, default_value_t = 0)]
        stats_interval: u64,
        #[arg(long)]
        debug: bool,
    },
    /// Compare individual drives and RAID 0 write-through and write-back pools.
    Bench {
        #[arg(long, required = true, value_delimiter = ',', value_name = "PATH")]
        disks: Vec<PathBuf>,
        #[arg(long, value_name = "DIR")]
        meta: Option<PathBuf>,
        #[arg(long, default_value_t = 64)]
        size_mb: u64,
        #[arg(long, default_value_t = 256)]
        stripe_kb: usize,
        #[arg(long, default_value_t = 1024)]
        block_kb: usize,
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
}

impl From<Mode> for RaidMode {
    fn from(mode: Mode) -> Self {
        match mode {
            Mode::Raid0 => Self::Raid0,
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

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Init {
            disks,
            name,
            meta,
            stripe_kb,
            mode,
            cache_mode,
            cache_mb,
            compression,
            grace_sec,
            reserve_pct,
            destage_limit_mbps,
            destage_cooldown_ms,
            hot_tier_mb,
            hot_max_file_mb,
            cold_after_min,
            hot_ext,
            no_auto_tier,
            no_mask,
            force,
        } => {
            let mut auto_tier = AutoTierConfig {
                enabled: !no_auto_tier,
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
            let manifest = PoolEngine::init(
                &disks,
                PoolInitOptions {
                    pool_name: name,
                    stripe_size: kib(stripe_kb)?,
                    raid_mode: mode.into(),
                    force,
                    meta_dir: meta,
                    cache_mode: cache_mode.into(),
                    max_cache_bytes: mib(cache_mb)?,
                    compression: compression.compression.into(),
                    compression_level: compression.compression_level,
                    destage_grace_secs: grace_sec,
                    reserve_percent: reserve_pct,
                    destage_limit_mbps,
                    destage_cooldown_ms,
                    auto_tier,
                    payload_mask: !no_mask,
                },
            )?;
            println!("Initialized pool");
            print_manifest(&manifest);
            println!("Members: {}", disks.len());
            println!("Meta dir: {}", manifest.meta_dir.display());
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
            println!(
                "Effective usable capacity: {} total, {} free",
                human_size(info.effective_total_bytes),
                human_size(info.effective_free_bytes)
            );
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
        } => {
            let existing = pool.member_paths()?;
            let id = PoolEngine::add_member(&pool.meta, &existing, &new_disk, force)?;
            println!("Added member {id} at {}", new_disk.display());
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
        Command::Mount {
            disks,
            drive,
            meta,
            label,
            cache_mode,
            cache_mb,
            grace_sec,
            destage_limit_mbps,
            destage_cooldown_ms,
            cold_after_min,
            no_auto_tier,
            fast_unmount,
            drain_hot_on_unmount,
            stats_interval,
            debug,
        } => mount::run(
            &member_paths(meta.as_deref(), &disks, &[])?,
            usbpool_fs::MountOptions {
                mount_point: drive,
                volume_label: label,
                debug,
            },
            PoolOpenOptions {
                meta_dir_override: meta,
                cache_mode_override: cache_mode.map(Into::into),
                max_cache_bytes_override: cache_mb.map(mib).transpose()?,
                destage_grace_ms: grace_sec
                    .map(|sec| checked_units(sec, 1000, "--grace-sec"))
                    .transpose()?,
                destage_limit_mbps_override: destage_limit_mbps,
                destage_cooldown_ms_override: destage_cooldown_ms,
                cold_after_secs_override: cold_after_min
                    .map(|min| checked_units(min, 60, "--cold-after-min"))
                    .transpose()?,
                auto_tier_enabled_override: no_auto_tier.then_some(false),
            },
            stats_interval,
            fast_unmount,
            drain_hot_on_unmount,
        )?,
        Command::Bench {
            disks,
            meta,
            size_mb,
            stripe_kb,
            block_kb,
            cache_mb,
            compression,
        } => bench::run(
            &disks,
            meta.as_deref(),
            size_mb,
            kib(block_kb)?,
            PoolInitOptions {
                stripe_size: kib(stripe_kb)?,
                max_cache_bytes: mib(cache_mb)?,
                compression: compression.compression.into(),
                compression_level: compression.compression_level,
                reserve_percent: 0,
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..AutoTierConfig::default()
                },
                ..PoolInitOptions::default()
            },
        )?,
    }
    Ok(())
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
        println!("No usbpool v4 pools found.");
    }
    for pool in pools {
        println!("Pool ID: {}", pool.pool_id);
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

fn print_manifest(manifest: &PoolManifest) {
    println!("Pool ID: {}", manifest.pool_id);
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
    println!("Cache limit: {}", human_size(manifest.max_cache_bytes));
    println!(
        "Compression: {}",
        compression_label(manifest.compression, manifest.compression_level)
    );
    println!("Destage grace: {} s", manifest.destage_grace_secs);
    println!("USB reserve: {}%", manifest.reserve_percent);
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
    }
    let destaged_rate = previous.map_or_else(String::new, |(before, interval)| {
        let rate = to_mib(current.destaged_bytes.saturating_sub(before.destaged_bytes))
            / interval.as_secs_f64().max(f64::EPSILON);
        format!(" ({rate:.2} MiB/s)")
    });
    println!(
        "Pending stage: {:.2} MiB ({} stripes), Destaged: {:.2} MiB{destaged_rate}, Tail W/R: {:.2}/{:.2} MiB, Stage W/R: {:.2}/{:.2} MiB",
        to_mib(current.pending_stage_bytes),
        current.pending_dirty_stripes,
        to_mib(current.destaged_bytes),
        to_mib(current.tail_bytes_written),
        to_mib(current.tail_bytes_read),
        to_mib(current.stage_bytes_written),
        to_mib(current.stage_bytes_read),
    );
    print_usb_storage(
        "USB physical/logical",
        current.physical_usb_bytes,
        current.logical_usb_bytes,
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
