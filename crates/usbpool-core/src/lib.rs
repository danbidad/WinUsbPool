//! RAID 0 and RAID 5 storage engine for pools of member directories.

pub mod compress;
pub mod commit_v5;
pub mod config;
pub mod crypto;
pub mod device_id;
pub mod error;
pub mod io;
pub mod layout;
mod maintenance;
pub mod mask;
pub mod meta;
pub mod meta_backup;
pub mod pack;
mod parity;
pub mod placement;
pub mod pool;
mod rebuild;
mod recovery_log;
pub mod scan;
mod shard_frame;
mod stage;
pub mod stats;
mod tail;

pub use compress::StoredCodec;
pub use config::{
    AutoTierConfig, CacheMode, CompressionCodec, MemberRecord, MemberState, PoolInitOptions,
    PoolFormat, PoolManifest, PoolOpenOptions, RaidMode, DEFAULT_COMPRESSION_LEVEL, DEFAULT_DESTAGE_GRACE_MS,
    DEFAULT_DESTAGE_GRACE_SECS, DEFAULT_MAX_CACHE_BYTES, DEFAULT_MEMBER_IO_TIMEOUT_MS, DEFAULT_MEMBER_PROBE_TIMEOUT_MS, DEFAULT_RAM_CACHE_BYTES,
    DEFAULT_RESERVE_PERCENT, DEFAULT_USB_SPEED_LIMIT_PERCENT,
    MAX_PACK_REPLICATION, MIN_PACK_REPLICATION,
};
pub use crypto::{
    unwrap_key_dpapi, unwrap_key_with_password, wrap_key_dpapi, wrap_key_with_password, AeadCipher,
    KeyEnvelope, PasswordWrappedKey,
};
pub use device_id::{
    inspect_member_devices, DeviceFaultDomainReport, MemberDeviceIdentity, MemberDeviceReport,
};
pub use error::{PoolError, Result};
pub use io::{
    InFlightIoSnapshot, IoFlightSnapshot, IoTraceEvent, IoTracePhase, PoolFaultInfo,
    DEFAULT_IO_FLIGHT_CAPACITY, UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
};
pub use layout::{LayoutEngine, Raid0Layout};
pub use mask::PayloadMask;
pub use meta::{inspect_meta_dir, FileEntry, FileTier, InspectedMetaDir, NodeKind};
pub use meta_backup::MemberBackupError;
pub use pool::{
    MemberSpace, PackProtectionStatus, PackReReplicationReport, PoolEngine, PoolInfo, PoolOpenAccess,
    ScrubMode,
    ScrubOptions, ScrubReport, ShutdownOptions, ShutdownReport, SpaceReservationGuard, VolumeSpace,
};
pub use stats::{
    CodecCompressionStatsSnapshot, CompressionStatsSnapshot, DiskStatsSnapshot, PoolStatsSnapshot,
};

pub use maintenance::{
    rebalance_cancellable, remove_member_cancellable, MaintenancePreflightReport, MemberTarget, RebalanceSummary,
    RemoveSummary, TransferProgress, TransferReport,
};
pub use scan::{resolve_pool_members, scan_pools, ScannedMember, ScannedPool};

pub use rebuild::{
    rebuild_meta_from_members, rebuild_meta_with_options, restore_preserved_meta_backup,
    FileRecoveryReport, FileRecoveryStatus, LostRange, LostRangeKind, RebuildOptions,
    RebuildReport,
};
