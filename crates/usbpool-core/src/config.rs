use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{MemberDeviceIdentity, PayloadMask, PoolError, Result};

pub const FORMAT_VERSION: u32 = 4;
pub const FORMAT_VERSION_V5: u32 = 5;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u32)]
pub enum PoolFormat {
    #[default]
    V4 = FORMAT_VERSION,
    V5 = FORMAT_VERSION_V5,
}

impl TryFrom<u32> for PoolFormat {
    type Error = PoolError;

    fn try_from(value: u32) -> Result<Self> {
        match value {
            FORMAT_VERSION => Ok(Self::V4),
            FORMAT_VERSION_V5 => Ok(Self::V5),
            0..FORMAT_VERSION => Err(PoolError::InvalidConfig(format!(
                "unsupported pool format version {value}, expected {FORMAT_VERSION}"
            ))),
            _ => Err(PoolError::UnsupportedFormat(format!("pool version {value}"))),
        }
    }
}
pub const APP_DATA_DIR: &str = "winusbpool";
pub const DEFAULT_STRIPE_SIZE: usize = 262_144;
pub const DEFAULT_RAM_CACHE_BYTES: u64 = 512 * 1024 * 1024;

fn default_ram_cache_bytes() -> u64 {
    DEFAULT_RAM_CACHE_BYTES
}

pub const DEFAULT_MAX_CACHE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 3;
pub const DEFAULT_DESTAGE_GRACE_SECS: u64 = 15;
pub const DEFAULT_DESTAGE_GRACE_MS: u64 = DEFAULT_DESTAGE_GRACE_SECS * 1000;
pub const DEFAULT_MEMBER_IO_TIMEOUT_MS: u64 = 15_000;
pub const DEFAULT_MEMBER_PROBE_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_RESERVE_PERCENT: u8 = 15;
pub const MIN_PACK_REPLICATION: u8 = 1;
pub const MAX_PACK_REPLICATION: u8 = 2;
pub const DEFAULT_USB_SPEED_LIMIT_PERCENT: u8 = 100;
pub const DEFAULT_USB_SPEED_FULL_GRACE_MS: u64 = 10_000;
pub const DEFAULT_USB_SPEED_RAMP_MS: u64 = 20_000;
pub const DEFAULT_USB_SPEED_COOL_DELAY_MS: u64 = 2_000;

fn default_usb_speed_limit_percent() -> u8 {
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum MemberState {
    Active = 0,
    Removing = 1,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemberRecord {
    pub member_id: u32,
    pub state: MemberState,
    pub added_at_unix_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PoolManifest {
    pub format_version: u32,
    pub pool_id: String,
    pub pool_name: String,
    pub member_id: u32,
    pub stripe_size: usize,
    pub raid_mode: RaidMode,
    pub created_at_unix_ms: i64,
    pub meta_dir: PathBuf,
    pub cache_mode: CacheMode,
    #[serde(default = "default_ram_cache_bytes")]
    pub ram_cache_bytes: u64,
    /// Local spillover limit in bytes. Zero disables local spillover during normal operation.
    pub max_cache_bytes: u64,
    pub compression: CompressionCodec,
    pub compression_level: i32,
    pub destage_grace_secs: u64,
    pub reserve_percent: u8,
    #[serde(default)]
    pub destage_limit_mbps: u32,
    /// Sustained read and write speed for USB 3.x members. 100 disables the limit.
    #[serde(default = "default_usb_speed_limit_percent")]
    pub usb_speed_limit_percent: u8,
    pub destage_cooldown_ms: u64,
    pub auto_tier: AutoTierConfig,
    #[serde(default = "default_pack_replication")]
    pub pack_replication: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_mask_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_schema: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_ids: Option<Vec<u32>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub genesis_sha256: Option<String>,
}

#[derive(Clone, Debug)]
pub struct PoolInitOptions {
    pub format: PoolFormat,
    pub pool_name: String,
    pub stripe_size: usize,
    pub raid_mode: RaidMode,
    pub force: bool,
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
    pub pack_replication: u8,
    /// Allow a protected pool on shared or unidentified devices in tests.
    pub allow_shared_device_for_test: bool,
    /// Substitute device identities for test member roots.
    pub device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
}

fn default_pack_replication() -> u8 {
    MIN_PACK_REPLICATION
}

impl Default for PoolInitOptions {
    fn default() -> Self {
        Self {
            format: PoolFormat::V4,
            pool_name: "usbpool".into(),
            stripe_size: DEFAULT_STRIPE_SIZE,
            raid_mode: RaidMode::Raid0,
            force: false,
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
            pack_replication: default_pack_replication(),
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
    /// Group local WAL synchronization for v4 batched WriteBack deletes.
    /// V5 WriteBack commits each intent immediately with WAL synchronous=NORMAL
    /// and synchronizes at explicit flush, drain, shutdown, or pending publication.
    pub group_delete_sync: bool,
    #[doc(hidden)]
    pub member_io_timeout_override: Option<Duration>,
}

pub(crate) fn default_retry_delays() -> Vec<Duration> {
    [200, 400, 800, 1600].map(Duration::from_millis).to_vec()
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

pub(crate) fn validate_v3(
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

pub fn validate_manifests(manifests: &[PoolManifest]) -> Result<()> {
    validate_manifest_set(manifests, false)
}

pub(crate) fn validate_manifest_set(manifests: &[PoolManifest], partial: bool) -> Result<()> {
    let first = manifests
        .first()
        .ok_or_else(|| PoolError::InvalidConfig("no members".into()))?;
    let format = PoolFormat::try_from(first.format_version)?;
    if Uuid::parse_str(&first.pool_id)
        .ok()
        .and_then(|id| id.get_version())
        != Some(uuid::Version::Random)
    {
        return Err(PoolError::InvalidConfig("pool ID is not a UUID v4".into()));
    }
    let count = if format == PoolFormat::V5 {
        let ids = first.member_ids.as_ref().ok_or_else(|| {
            PoolError::InvalidConfig("missing v5 member IDs".into())
        })?;
        validate_v5_geometry(ids.len(), first.stripe_size, first.raid_mode)?;
        if first.commit_schema != Some(1) {
            return Err(PoolError::UnsupportedFormat("v5 commit schema".into()));
        }
        if !ids.iter().copied().eq(0..ids.len() as u32)
            || first.genesis_sha256.as_deref().is_none_or(|hash| {
                hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            || first.created_at_unix_ms.checked_mul(1_000_000).is_none()
        {
            return Err(PoolError::InvalidConfig("invalid v5 manifest identity".into()));
        }
        let minimum = if partial { 1 } else { ids.len() };
        if !(minimum..=ids.len()).contains(&manifests.len()) {
            return Err(PoolError::MemberMismatch("unexpected number of v5 members".into()));
        }
        ids.len()
    } else if partial && first.raid_mode == RaidMode::Raid5 {
        manifests.len().max(2)
    } else {
        manifests.len()
    };
    validate_geometry(count, first.stripe_size, first.raid_mode)?;
    validate_ram_cache(1, first.stripe_size, first.ram_cache_bytes)?;
    validate_stage_cache(1, first.stripe_size, first.max_cache_bytes)?;
    validate_v3(
        first.compression,
        first.compression_level,
        first.reserve_percent,
        &first.auto_tier,
    )?;
    if first.meta_dir.as_os_str().is_empty() {
        return Err(PoolError::InvalidConfig(
            "metadata directory is empty".into(),
        ));
    }
    if let Some(key) = &first.payload_mask_key {
        PayloadMask::from_hex(key)?;
    }
    let mut seen = std::collections::BTreeSet::new();
    for member in manifests {
        if PoolFormat::try_from(member.format_version)? != format {
            return Err(PoolError::MemberMismatch("mixed pool format versions".into()));
        }
        validate_v3(
            member.compression,
            member.compression_level,
            member.reserve_percent,
            &member.auto_tier,
        )?;
        validate_speed_limit_percent(member.usb_speed_limit_percent)?;
        if member.pool_id != first.pool_id
            || member.stripe_size != first.stripe_size
            || member.raid_mode != first.raid_mode
            || member.pool_name != first.pool_name
            || member.created_at_unix_ms != first.created_at_unix_ms
            || member.meta_dir != first.meta_dir
            || member.cache_mode != first.cache_mode
            || member.ram_cache_bytes != first.ram_cache_bytes
            || member.max_cache_bytes != first.max_cache_bytes
            || member.compression != first.compression
            || member.compression_level != first.compression_level
            || member.destage_grace_secs != first.destage_grace_secs
            || member.reserve_percent != first.reserve_percent
            || member.destage_limit_mbps != first.destage_limit_mbps
            || member.usb_speed_limit_percent != first.usb_speed_limit_percent
            || member.destage_cooldown_ms != first.destage_cooldown_ms
            || member.auto_tier != first.auto_tier
            || member.pack_replication != first.pack_replication
            || member.payload_mask_key != first.payload_mask_key
            || (format == PoolFormat::V5
                && (member.commit_schema != first.commit_schema
                    || member.member_ids != first.member_ids
                    || member.genesis_sha256 != first.genesis_sha256
                    || member.member_id as usize >= count))
        {
            return Err(PoolError::MemberMismatch(
                "inconsistent member manifests".into(),
            ));
        }
        if !seen.insert(member.member_id) {
            return Err(PoolError::MemberMismatch("duplicate member ID".into()));
        }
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
