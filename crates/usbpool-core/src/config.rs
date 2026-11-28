use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{PayloadMask, PoolError, Result};

pub const FORMAT_VERSION: u32 = 4;
pub const DEFAULT_STRIPE_SIZE: usize = 262_144;
pub const DEFAULT_MAX_CACHE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 3;
pub const DEFAULT_DESTAGE_GRACE_SECS: u64 = 15;
pub const DEFAULT_DESTAGE_GRACE_MS: u64 = DEFAULT_DESTAGE_GRACE_SECS * 1000;
pub const DEFAULT_RESERVE_PERCENT: u8 = 15;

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
    pub max_cache_bytes: u64,
    pub compression: CompressionCodec,
    pub compression_level: i32,
    pub destage_grace_secs: u64,
    pub reserve_percent: u8,
    pub destage_limit_mbps: u32,
    pub destage_cooldown_ms: u64,
    pub auto_tier: AutoTierConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_mask_key: Option<String>,
}

#[derive(Clone, Debug)]
pub struct PoolInitOptions {
    pub pool_name: String,
    pub stripe_size: usize,
    pub raid_mode: RaidMode,
    pub force: bool,
    pub meta_dir: Option<PathBuf>,
    pub cache_mode: CacheMode,
    pub max_cache_bytes: u64,
    pub compression: CompressionCodec,
    pub compression_level: i32,
    pub destage_grace_secs: u64,
    pub reserve_percent: u8,
    pub destage_limit_mbps: u32,
    pub destage_cooldown_ms: u64,
    pub auto_tier: AutoTierConfig,
    pub payload_mask: bool,
}

impl Default for PoolInitOptions {
    fn default() -> Self {
        Self {
            pool_name: "usbpool".into(),
            stripe_size: DEFAULT_STRIPE_SIZE,
            raid_mode: RaidMode::Raid0,
            force: false,
            meta_dir: None,
            cache_mode: CacheMode::default(),
            max_cache_bytes: DEFAULT_MAX_CACHE_BYTES,
            compression: CompressionCodec::default(),
            compression_level: DEFAULT_COMPRESSION_LEVEL,
            destage_grace_secs: DEFAULT_DESTAGE_GRACE_SECS,
            reserve_percent: DEFAULT_RESERVE_PERCENT,
            destage_limit_mbps: 0,
            destage_cooldown_ms: 0,
            auto_tier: AutoTierConfig::default(),
            payload_mask: true,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PoolOpenOptions {
    pub meta_dir_override: Option<PathBuf>,
    pub cache_mode_override: Option<CacheMode>,
    pub max_cache_bytes_override: Option<u64>,
    pub destage_grace_ms: Option<u64>,
    pub destage_limit_mbps_override: Option<u32>,
    pub destage_cooldown_ms_override: Option<u64>,
    pub cold_after_secs_override: Option<u64>,
    pub auto_tier_enabled_override: Option<bool>,
}

pub(crate) fn validate_cache(disks: usize, stripe_size: usize, limit: u64) -> Result<()> {
    let minimum = disks as u64 * stripe_size as u64 * 2;
    if limit < minimum {
        return Err(PoolError::InvalidConfig(format!(
            "cache limit must be at least {minimum} bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_geometry(disks: usize, stripe_size: usize, mode: RaidMode) -> Result<()> {
    if mode != RaidMode::Raid0 {
        return Err(PoolError::UnsupportedRaidMode(mode));
    }
    if disks == 0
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
    let first = manifests
        .first()
        .ok_or_else(|| PoolError::InvalidConfig("no members".into()))?;
    if first.format_version != FORMAT_VERSION {
        return Err(PoolError::InvalidConfig(format!(
            "unsupported pool format version {}, expected {FORMAT_VERSION}",
            first.format_version
        )));
    }
    if Uuid::parse_str(&first.pool_id)
        .ok()
        .and_then(|id| id.get_version())
        != Some(uuid::Version::Random)
    {
        return Err(PoolError::InvalidConfig("pool ID is not a UUID v4".into()));
    }
    validate_geometry(manifests.len(), first.stripe_size, first.raid_mode)?;
    validate_cache(1, first.stripe_size, first.max_cache_bytes)?;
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
        if member.format_version != FORMAT_VERSION {
            return Err(PoolError::InvalidConfig(format!(
                "unsupported pool format version {}, expected {FORMAT_VERSION}",
                member.format_version
            )));
        }
        validate_v3(
            member.compression,
            member.compression_level,
            member.reserve_percent,
            &member.auto_tier,
        )?;
        if member.pool_id != first.pool_id
            || member.stripe_size != first.stripe_size
            || member.raid_mode != first.raid_mode
            || member.pool_name != first.pool_name
            || member.created_at_unix_ms != first.created_at_unix_ms
            || member.meta_dir != first.meta_dir
            || member.cache_mode != first.cache_mode
            || member.max_cache_bytes != first.max_cache_bytes
            || member.compression != first.compression
            || member.compression_level != first.compression_level
            || member.destage_grace_secs != first.destage_grace_secs
            || member.reserve_percent != first.reserve_percent
            || member.destage_limit_mbps != first.destage_limit_mbps
            || member.destage_cooldown_ms != first.destage_cooldown_ms
            || member.auto_tier != first.auto_tier
            || member.payload_mask_key != first.payload_mask_key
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
