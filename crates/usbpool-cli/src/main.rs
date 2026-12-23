use std::error::Error;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand, ValueEnum};
use usbpool_core::{
    CacheMode, CompressionCodec, PoolInitOptions, PoolOpenOptions, RaidMode,
    DEFAULT_RAM_CACHE_BYTES, DEFAULT_RESERVE_PERCENT, DEFAULT_STRIPE_SIZE, FORMAT_VERSION_V6,
};

use commands::member_paths;
use format::MIB;

mod bench;
mod commands;
#[cfg(windows)]
mod daemon;
mod format;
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
        #[arg(long, hide = true)]
        allow_shared_device_for_test: bool,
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
        #[arg(long, hide = true)]
        allow_shared_device_for_test: bool,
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
        /// Set the pool compression policy on this writable mount.
        #[arg(long, value_enum)]
        compression: Option<CompressionArg>,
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
        #[arg(long, hide = true)]
        allow_shared_device_for_test: bool,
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
    Lz4,
    ZstdFast,
    Zstd,
}

impl From<CompressionArg> for CompressionCodec {
    fn from(value: CompressionArg) -> Self {
        match value {
            CompressionArg::None => Self::None,
            CompressionArg::Lz4 => Self::Lz4,
            CompressionArg::ZstdFast => Self::ZstdFast,
            CompressionArg::Zstd => Self::Zstd,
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
        } => commands::init(commands::InitOptions {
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
        })?,
        Command::Rebuild {
            disks,
            meta,
            force,
            dry_run,
            allow_partial,
            json,
        } => commands::rebuild(disks, meta, force, dry_run, allow_partial, json)?,
        Command::Info { disks, meta } => commands::info(disks, meta)?,
        Command::Scan { extra_dirs } => commands::scan(&extra_dirs)?,
        Command::Compact {
            pool,
            threshold_pct,
            allow_shared_device_for_test,
        } => commands::compact(pool, threshold_pct, allow_shared_device_for_test)?,
        Command::Resync { pool } => commands::resync(pool)?,
        Command::SnapshotMeta { pool } => commands::snapshot_meta(pool)?,
        Command::ReplaceMember {
            pool,
            member_id,
            new_disk,
            allow_shared_device_for_test,
        } => commands::replace_member(pool, member_id, new_disk, allow_shared_device_for_test)?,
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
            allow_shared_device_for_test,
        } => daemon::run(&pipe, allow_shared_device_for_test)?,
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
        Command::Scrub { pool, verify_only } => commands::scrub(pool, verify_only)?,
        #[cfg(windows)]
        Command::Mount {
            disks,
            drive,
            meta,
            label,
            network_mode,
            compression,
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
                compression_override: compression.map(Into::into),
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

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use crate::commands::run_replace_member;
    use std::collections::BTreeMap;
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    use usbpool_core::device_id::StorageTransport;
    use usbpool_core::v6::{
        meta_db::{extents, write_intents, MetaDb, META_DB_FILE},
        slab_bin_name, DATA_DIR_NAME, SLAB_DISK_BYTES, STRIPE_CLUSTERS,
    };
    use usbpool_core::{MemberDeviceIdentity, CLUSTER_SIZE};
    use usbpool_core::{PoolEngine, SuperblockV6};

    const REPLACED: u32 = 1;
    const CAPTURE_CHILD: &str = "USBPOOL_REPLACE_MEMBER_TEST_CAPTURE_CHILD";
    const DATA: [u8; CLUSTER_SIZE] = [0x67; CLUSTER_SIZE];

    #[test]
    fn compression_mount_distinguishes_omitted_off_and_codec() {
        use usbpool_core::CompressionCodec as Codec;
        for (argument, expected) in [
            (None, None),
            (Some("none"), Some(Codec::None)),
            (Some("zstd-fast"), Some(Codec::ZstdFast)),
        ] {
            let mut args = vec!["usbpool", "mount", "--drive", "Z:"];
            if let Some(argument) = argument {
                args.extend(["--compression", argument]);
            }
            let Command::Mount { compression, .. } = Cli::try_parse_from(args).unwrap().command else {
                panic!("expected mount command");
            };
            assert_eq!(compression.map(Codec::from), expected);
        }
    }

    #[test]
    fn daemon_shared_device_flag_is_opt_in() {
        for (args, expected) in [
            (vec!["usbpool", "daemon"], false),
            (
                vec!["usbpool", "daemon", "--allow-shared-device-for-test"],
                true,
            ),
        ] {
            let cli = Cli::try_parse_from(args).unwrap();
            let Command::Daemon {
                allow_shared_device_for_test,
                ..
            } = cli.command
            else {
                panic!("expected daemon command");
            };
            assert_eq!(allow_shared_device_for_test, expected);
        }
    }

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
