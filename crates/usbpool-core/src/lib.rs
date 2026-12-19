//! RAID 0 and RAID 5 storage engine for pools of member directories.

mod backend;
pub mod v5;
mod common;
pub mod compress;
pub mod config;
pub mod device_id;
pub mod engine;
pub mod error;
pub mod mask;
pub mod scan;
pub mod stats;

pub use backend::FsBackend;
pub use common::flight::{
    InFlightIoSnapshot, IoFlightSnapshot, IoTraceEvent, IoTracePhase, PoolFaultInfo,
    DEFAULT_IO_FLIGHT_CAPACITY, UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
};
pub use common::manifest::{validate_manifests, PoolManifest};
pub use common::model::{
    inspect_meta_dir, FileEntry, FileTier, InspectedMetaDir, MemberRecord, MemberState, NodeKind,
    MAX_NAME_UTF16_UNITS,
};
pub use common::space::{MemberSpace, PoolInfo, SpaceReservationGuard, VolumeSpace};
pub use common::types::*;
pub use compress::StoredCodec;
pub use config::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolInitOptions, PoolOpenOptions, RaidMode,
    DEFAULT_COMPRESSION_LEVEL, DEFAULT_DESTAGE_GRACE_MS, DEFAULT_DESTAGE_GRACE_SECS,
    DEFAULT_MAX_CACHE_BYTES, DEFAULT_MEMBER_IO_TIMEOUT_MS, DEFAULT_MEMBER_PROBE_TIMEOUT_MS,
    DEFAULT_RAM_CACHE_BYTES, DEFAULT_RESERVE_PERCENT, DEFAULT_USB_SPEED_LIMIT_PERCENT,
};
pub use device_id::{
    inspect_member_devices, DeviceFaultDomainReport, MemberDeviceIdentity, MemberDeviceReport,
};
pub use engine::{
    rebalance_cancellable, rebuild_meta_from_members, rebuild_meta_with_options,
    remove_member_cancellable, PoolEngine,
};
pub use error::{MemberOp, PoolError, Result};
pub use mask::PayloadMask;
pub use stats::{
    CodecCompressionStatsSnapshot, CompressionStatsSnapshot, DiskStatsSnapshot, PoolStatsSnapshot,
};

pub use scan::{resolve_pool_members, scan_pools, ScannedMember, ScannedPool};
