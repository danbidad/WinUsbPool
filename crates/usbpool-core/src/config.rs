use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::MemberDeviceIdentity;

pub const FORMAT_VERSION_V6: u32 = 6;

pub const APP_DATA_DIR: &str = "winusbpool";
pub const CLUSTER_SIZE: usize = 16_384;
pub const DEFAULT_STRIPE_SIZE: usize = 262_144;
pub const DEFAULT_RAM_CACHE_BYTES: u64 = 512 * 1024 * 1024;

pub const DEFAULT_MAX_CACHE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
pub const DEFAULT_RESERVE_PERCENT: u8 = 15;
/// Compression policy for units of up to 256 KiB.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionCodec {
    #[default]
    None,
    Lz4,
    #[serde(rename = "zstd_fast")]
    ZstdFast,
    Zstd,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CacheMode {
    #[default]
    WriteBack,
    WriteThrough,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RaidMode {
    Raid0,
    Raid5,
}

#[derive(Clone, Debug)]
pub struct PoolInitOptions {
    pub pool_id_override: Option<uuid::Uuid>,
    pub pool_name: String,
    pub stripe_size: usize,
    pub raid_mode: RaidMode,
    pub meta_dir: Option<PathBuf>,
    pub cache_mode: CacheMode,
    pub ram_cache_bytes: u64,
    /// Local spillover limit in bytes. Zero disables local spillover during normal operation.
    pub max_cache_bytes: u64,
    pub compression: CompressionCodec,
    pub reserve_percent: u8,
    pub member_quota_bytes: Option<u64>,
    /// Overrides the shared quota for the specified member IDs.
    pub member_quotas_bytes: BTreeMap<u32, u64>,
    /// Allow fixture creation on shared or unidentified devices. Applies only to init.
    pub allow_shared_device_for_test: bool,
    /// In-memory fixture identities used during creation and never persisted.
    pub device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
}

impl Default for PoolInitOptions {
    fn default() -> Self {
        Self {
            pool_id_override: None,
            pool_name: "usbpool".into(),
            stripe_size: DEFAULT_STRIPE_SIZE,
            raid_mode: RaidMode::Raid0,
            meta_dir: None,
            cache_mode: CacheMode::default(),
            ram_cache_bytes: DEFAULT_RAM_CACHE_BYTES,
            max_cache_bytes: DEFAULT_MAX_CACHE_BYTES,
            compression: CompressionCodec::default(),
            reserve_percent: DEFAULT_RESERVE_PERCENT,
            member_quota_bytes: None,
            member_quotas_bytes: BTreeMap::new(),
            allow_shared_device_for_test: false,
            device_identity_overrides: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct InitialHubTopology {
    pub member_hub_groups: BTreeMap<u32, String>,
    pub hub_limits: BTreeMap<String, usize>,
    pub hub_switch_cooldown_ms: BTreeMap<String, u64>,
    pub protection_enabled: bool,
    pub flush_on_switch: bool,
}

#[derive(Clone, Debug, Default)]
pub struct PoolOpenOptions {
    pub initial_hub_topology: Option<InitialHubTopology>,
    pub auto_backup_snapshot: bool,
    /// In-memory fixture identities for the open pool, including returning and replacement roots.
    pub device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
    pub meta_dir_override: Option<PathBuf>,
    pub compression_override: Option<CompressionCodec>,
    pub cache_mode_override: Option<CacheMode>,
    pub ram_cache_bytes_override: Option<u64>,
    pub max_cache_bytes_override: Option<u64>,
    pub reserve_percent_override: Option<u8>,
}
