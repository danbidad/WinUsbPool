//! RAID 0 storage engine for pools of member directories.

pub mod compress;
pub mod config;
pub mod error;
pub mod io;
pub mod layout;
mod maintenance;
pub mod mask;
pub mod meta;
pub mod placement;
pub mod pool;
pub mod scan;
mod stage;
pub mod stats;
mod tail;

pub use compress::StoredCodec;
pub use config::{
    AutoTierConfig, CacheMode, CompressionCodec, MemberRecord, MemberState, PoolInitOptions,
    PoolManifest, PoolOpenOptions, RaidMode, DEFAULT_COMPRESSION_LEVEL, DEFAULT_DESTAGE_GRACE_MS,
    DEFAULT_DESTAGE_GRACE_SECS, DEFAULT_MAX_CACHE_BYTES, DEFAULT_RESERVE_PERCENT,
};
pub use error::{PoolError, Result};
pub use layout::{LayoutEngine, Raid0Layout};
pub use mask::PayloadMask;
pub use meta::{FileEntry, FileTier, NodeKind};
pub use pool::{MemberSpace, PoolEngine, PoolInfo, VolumeSpace};
pub use stats::{DiskStatsSnapshot, PoolStatsSnapshot};

pub use maintenance::{
    rebalance_cancellable, remove_member_cancellable, MemberTarget, RebalanceSummary,
    RemoveSummary, TransferProgress, TransferReport,
};
pub use scan::{resolve_pool_members, scan_pools, ScannedMember, ScannedPool};
