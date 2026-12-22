use crate::{PoolError, RaidMode, Result};
use std::{
    fs,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeKind {
    File,
    Directory,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileEntry {
    pub id: u64,
    pub parent_id: u64,
    pub name: String,
    pub kind: NodeKind,
    pub size: u64,
    pub created_ns: i64,
    pub modified_ns: i64,
    pub accessed_ns: i64,
    pub attributes: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum MemberState {
    Active = 0,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InspectedMetaDir {
    pub pool_id: String,
    pub pool_name: String,
    pub raid_mode: Option<RaidMode>,
    pub expected_member_ids: Vec<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PoolMetadata {
    pub format_version: u32,
    pub pool_id: String,
    pub pool_name: String,
    pub raid_mode: RaidMode,
    pub cluster_size: usize,
    pub stripe_size: usize,
    pub slab_stripes: usize,
    pub member_id: u32,
    pub member_ids: Vec<u32>,
    pub pool_gen: u64,
    pub member_gen: u64,
    pub meta_dir: std::path::PathBuf,
    pub cache_mode: crate::CacheMode,
    pub ram_cache_bytes: u64,
    pub max_cache_bytes: u64,
    pub reserve_percent: u8,
    pub compression: crate::CompressionCodec,
    pub member_quota_bytes: Option<u64>,
}

/// Read the identity and membership from the local metadata database.
pub fn inspect_meta_dir(root: &Path) -> Result<InspectedMetaDir> {
    let path = root.join(crate::v6::meta_db::META_DB_FILE);
    if !path.try_exists()? {
        return Err(PoolError::NotFound);
    }
    let db = crate::v6::meta_db::open_read_only(&path)?;
    let (pool_id, pool_name, mode) = db.query_row(
        "SELECT pool_id,pool_name,raid_mode FROM pool_state WHERE id=1",
        [],
        |r| Ok((r.get::<_, [u8; 16]>(0)?, r.get(1)?, r.get::<_, u8>(2)?)),
    )?;
    let raid_mode = match mode {
        0 => RaidMode::Raid0,
        5 => RaidMode::Raid5,
        _ => {
            return Err(PoolError::InvalidPoolState(
                "invalid RAID mode in metadata".into(),
            ))
        }
    };
    let mut stmt = db.prepare("SELECT member_id FROM members ORDER BY member_id")?;
    let ids = stmt.query_map([], |r| r.get(0))?;
    Ok(InspectedMetaDir {
        pool_id: uuid::Uuid::from_bytes(pool_id).to_string(),
        pool_name,
        raid_mode: Some(raid_mode),
        expected_member_ids: ids.collect::<rusqlite::Result<_>>()?,
    })
}

pub const MAX_NAME_UTF16_UNITS: usize = 255;
pub(crate) fn usage_file_len(path: &Path) -> Result<u64> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error.into()),
    }
}
pub(crate) fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(crate) fn require_file(entry: &FileEntry) -> Result<()> {
    match entry.kind {
        NodeKind::File => Ok(()),
        NodeKind::Directory => Err(PoolError::IsADirectory),
    }
}

pub(crate) fn path_parts(path: &str) -> Result<Vec<&str>> {
    parse_path(path, valid_name_for_load)
}

fn parse_path(path: &str, valid_component: fn(&str) -> bool) -> Result<Vec<&str>> {
    let parts: Vec<_> = path
        .split(['/', '\\'])
        .filter(|part| !part.is_empty())
        .collect();
    if !parts.iter().all(|name| valid_component(name)) {
        return Err(PoolError::InvalidPath);
    }
    Ok(parts)
}

pub(crate) fn valid_name(name: &str) -> bool {
    valid_name_for_load(name) && name.encode_utf16().count() <= MAX_NAME_UTF16_UNITS
}

pub(crate) fn valid_name_for_load(name: &str) -> bool {
    !name.is_empty()
        && !name.ends_with(['.', ' '])
        && !name.chars().any(|ch| {
            ch < ' ' || matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')
        })
}

pub(crate) fn name_key(name: &str) -> String {
    name.chars()
        .map(|ch| {
            let mut upper = ch.to_uppercase();
            let first = upper.next().unwrap_or(ch);
            if upper.next().is_none() {
                first
            } else {
                ch
            }
        })
        .collect()
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}
