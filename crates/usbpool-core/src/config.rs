use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{MemberDeviceIdentity, PoolError, Result};

pub const FORMAT_VERSION_V5: u32 = 5;

pub const APP_DATA_DIR: &str = "winusbpool";
pub const DEFAULT_STRIPE_SIZE: usize = 262_144;
pub const DEFAULT_RAM_CACHE_BYTES: u64 = 512 * 1024 * 1024;

pub(crate) fn default_ram_cache_bytes() -> u64 {
    DEFAULT_RAM_CACHE_BYTES
}

pub const DEFAULT_MAX_CACHE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 3;
pub const DEFAULT_DESTAGE_GRACE_SECS: u64 = 15;
pub const DEFAULT_DESTAGE_GRACE_MS: u64 = DEFAULT_DESTAGE_GRACE_SECS * 1000;
pub const DEFAULT_MEMBER_IO_TIMEOUT_MS: u64 = 15_000;
pub const DEFAULT_MEMBER_PROBE_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_RESERVE_PERCENT: u8 = 15;
pub const DEFAULT_USB_SPEED_LIMIT_PERCENT: u8 = 100;
pub const DEFAULT_USB_SPEED_FULL_GRACE_MS: u64 = 10_000;
pub const DEFAULT_USB_SPEED_RAMP_MS: u64 = 20_000;
pub const DEFAULT_USB_SPEED_COOL_DELAY_MS: u64 = 2_000;

pub(crate) fn default_usb_speed_limit_percent() -> u8 {
    DEFAULT_USB_SPEED_LIMIT_PERCENT
}

pub(crate) fn validate_speed_limit_percent(percent: u8) -> Result<()> {
    if !(1..=100).contains(&percent) {
        return Err(PoolError::InvalidConfig(
            "USB speed limit percent must be 1 through 100".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionCodec {
    None,
    Lz4,
    #[default]
    Zstd,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AutoTierConfig {
    pub enabled: bool,
    pub hot_extensions: Vec<String>,
    pub random_write_threshold: u32,
    pub max_hot_file_bytes: u64,
    pub max_hot_tier_bytes: u64,
    pub cold_after_secs: u64,
}

impl Default for AutoTierConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            hot_extensions: [
                "db",
                "sqlite",
                "sqlite3",
                "db-wal",
                "db-shm",
                "db-journal",
                "mdb",
                "accdb",
                "ldb",
                "sst",
                "idx",
                "log",
            ]
            .map(str::to_owned)
            .to_vec(),
            random_write_threshold: 3,
            max_hot_file_bytes: 512 * 1024 * 1024,
            max_hot_tier_bytes: 4 * 1024 * 1024 * 1024,
            cold_after_secs: 3600,
        }
    }
}

impl AutoTierConfig {
    pub(crate) fn normalize(&mut self) {
        for ext in &mut self.hot_extensions {
            *ext = ext.to_lowercase();
        }
    }

    pub(crate) fn matches(&self, name: &str) -> bool {
        self.enabled
            && extension(name).is_some_and(|ext| self.hot_extensions.contains(&ext.to_lowercase()))
    }
}

pub(crate) fn extension(name: &str) -> Option<&str> {
    name.rsplit_once('.').map(|(_, ext)| ext)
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
    pub pool_name: String,
    pub stripe_size: usize,
    pub raid_mode: RaidMode,
    pub meta_dir: Option<PathBuf>,
    pub cache_mode: CacheMode,
    pub ram_cache_bytes: u64,
    /// Local spillover limit in bytes. Zero disables local spillover during normal operation.
    pub max_cache_bytes: u64,
    pub compression: CompressionCodec,
    pub compression_level: i32,
    pub destage_grace_secs: u64,
    pub reserve_percent: u8,
    pub destage_limit_mbps: u32,
    pub usb_speed_limit_percent: u8,
    pub destage_cooldown_ms: u64,
    pub auto_tier: AutoTierConfig,
    pub payload_mask: bool,
    /// Allow a protected pool on shared or unidentified devices in tests.
    pub allow_shared_device_for_test: bool,
    /// Substitute device identities for test member roots.
    pub device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
}

impl Default for PoolInitOptions {
    fn default() -> Self {
        Self {
            pool_name: "usbpool".into(),
            stripe_size: DEFAULT_STRIPE_SIZE,
            raid_mode: RaidMode::Raid0,
            meta_dir: None,
            cache_mode: CacheMode::default(),
            ram_cache_bytes: DEFAULT_RAM_CACHE_BYTES,
            max_cache_bytes: DEFAULT_MAX_CACHE_BYTES,
            compression: CompressionCodec::default(),
            compression_level: DEFAULT_COMPRESSION_LEVEL,
            destage_grace_secs: DEFAULT_DESTAGE_GRACE_SECS,
            reserve_percent: DEFAULT_RESERVE_PERCENT,
            destage_limit_mbps: 0,
            usb_speed_limit_percent: DEFAULT_USB_SPEED_LIMIT_PERCENT,
            destage_cooldown_ms: 0,
            auto_tier: AutoTierConfig::default(),
            payload_mask: true,
            allow_shared_device_for_test: false,
            device_identity_overrides: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PoolOpenOptions {
    /// Substitute device identities for test member roots.
    pub device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
    pub meta_dir_override: Option<PathBuf>,
    pub compression_override: Option<CompressionCodec>,
    pub cache_mode_override: Option<CacheMode>,
    pub ram_cache_bytes_override: Option<u64>,
    pub max_cache_bytes_override: Option<u64>,
    pub destage_grace_ms: Option<u64>,
    pub destage_limit_mbps_override: Option<u32>,
    pub usb_speed_limit_percent_override: Option<u8>,
    /// Member roots confirmed to be connected at USB 3.x speeds for this open.
    pub usb3_member_roots: BTreeSet<PathBuf>,
    pub usb_speed_full_grace_ms_override: Option<u64>,
    pub usb_speed_ramp_ms_override: Option<u64>,
    pub usb_speed_cool_delay_ms_override: Option<u64>,
    pub destage_cooldown_ms_override: Option<u64>,
    pub cold_after_secs_override: Option<u64>,
    pub auto_tier_enabled_override: Option<bool>,
    /// Use measured write throughput for placement. Defaults to false.
    pub throughput_placement: Option<bool>,
    /// Acknowledge WriteBack deletions after local commit, before USB replication.
    pub batch_file_deletes: bool,
    #[doc(hidden)]
    pub member_io_timeout_override: Option<Duration>,
}

pub(crate) fn validate_ram_cache(disks: usize, stripe_size: usize, limit: u64) -> Result<()> {
    let minimum = disks as u64 * stripe_size as u64 * 2;
    if limit < minimum {
        return Err(PoolError::InvalidConfig(format!(
            "cache limit must be at least {minimum} bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_stage_cache(disks: usize, stripe_size: usize, limit: u64) -> Result<()> {
    if limit == 0 {
        return Ok(());
    }
    validate_ram_cache(disks, stripe_size, limit)
}

pub(crate) fn validate_geometry(disks: usize, stripe_size: usize, mode: RaidMode) -> Result<()> {
    if !matches!(mode, RaidMode::Raid0 | RaidMode::Raid5) {
        return Err(PoolError::UnsupportedRaidMode(mode));
    }
    let minimum_members = if mode == RaidMode::Raid5 { 2 } else { 1 };
    if disks < minimum_members
        || stripe_size < 4096
        || !stripe_size.is_multiple_of(4096)
        || stripe_size
            .checked_mul(disks)
            .is_none_or(|row| row > isize::MAX as usize)
    {
        return Err(PoolError::InvalidConfig(
            "invalid disk count or stripe size".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_options(
    codec: CompressionCodec,
    level: i32,
    reserve: u8,
    tier: &AutoTierConfig,
) -> Result<()> {
    if codec == CompressionCodec::Zstd && !(1..=19).contains(&level) {
        return Err(PoolError::InvalidConfig(
            "Zstd level must be 1 through 19".into(),
        ));
    }
    if reserve > 50 {
        return Err(PoolError::InvalidConfig(
            "reserve percent must be 0 through 50".into(),
        ));
    }
    if tier.random_write_threshold == 0
        || tier.hot_extensions.iter().any(|ext| {
            ext.is_empty()
                || ext.to_lowercase() != *ext
                || ext
                    .chars()
                    .any(|ch| ch.is_whitespace() || matches!(ch, '.' | '/' | '\\' | ':'))
        })
    {
        return Err(PoolError::InvalidConfig(
            "invalid automatic tier rules".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_v5_geometry(disks: usize, stripe_size: usize, mode: RaidMode) -> Result<()> {
    let min_disks = match mode {
        RaidMode::Raid5 => 2,
        RaidMode::Raid0 => 1,
    };
    if !(min_disks..=256).contains(&disks) || stripe_size > 16 * 1024 * 1024 {
        return Err(PoolError::InvalidConfig("invalid v5 geometry".into()));
    }
    validate_geometry(disks, stripe_size, mode)
}
