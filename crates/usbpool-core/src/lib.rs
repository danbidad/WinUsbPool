//! RAID 0 and RAID 5 storage engine for pools of member directories.

mod backend;
mod common;
pub mod config;
pub mod device_id;
pub mod engine;
pub mod error;
pub mod scan;
pub mod stats;
pub mod v6;

pub use backend::FsBackend;
pub use common::flight::{
    InFlightIoSnapshot, IoFlightSnapshot, IoTraceEvent, IoTracePhase, PoolFaultInfo,
    DEFAULT_IO_FLIGHT_CAPACITY, UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
};
pub use common::model::{
    inspect_meta_dir, FileEntry, InspectedMetaDir, MemberState, NodeKind, PoolMetadata,
    MAX_NAME_UTF16_UNITS,
};
pub use common::space::{MemberSpace, PoolInfo, SpaceReservationGuard, VolumeSpace};
pub use common::types::*;
pub use config::{
    CacheMode, CompressionCodec, PoolInitOptions, PoolOpenOptions, RaidMode, CLUSTER_SIZE,
    DEFAULT_MAX_CACHE_BYTES, DEFAULT_RAM_CACHE_BYTES, DEFAULT_RESERVE_PERCENT, DEFAULT_STRIPE_SIZE,
    FORMAT_VERSION_V6,
};
pub use device_id::{
    inspect_member_devices, DeviceFaultDomainReport, MemberDeviceIdentity, MemberDeviceReport,
};
pub use engine::{rebuild_meta_from_members, rebuild_meta_with_options, PoolEngine};
pub use error::{MemberOp, PoolError, Result};
pub use stats::{DiskStatsSnapshot, PoolIoCounters, PoolStatsSnapshot};

pub use scan::{resolve_pool_members, scan_pools, ScannedMember, ScannedPool};
pub use v6::superblock::SuperblockV6;
