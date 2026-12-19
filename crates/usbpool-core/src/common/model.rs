use crate::{PoolError, RaidMode, Result, StoredCodec};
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum FileTier {
    #[default]
    Normal = 0,
    HotAuto = 1,
    HotRule = 2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StripeExtent {
    pub write_gen: u64,
    pub stored_len: usize,
    pub codec: StoredCodec,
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
    pub tier: FileTier,
    pub(crate) last_write_ns: i64,
    pub(crate) random_writes: u32,
    pub(crate) incompressible: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum MemberState {
    Active = 0,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemberRecord {
    pub member_id: u32,
    pub state: MemberState,
    pub added_at_unix_ms: i64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InspectedMetaDir {
    pub pool_id: String,
    pub pool_name: String,
    pub raid_mode: Option<RaidMode>,
    pub expected_member_ids: Vec<u32>,
}

/// Read the pool identity from the local v5 index.
/// Pool name, RAID mode and membership are stored on the members.
pub fn inspect_meta_dir(root: &Path) -> Result<InspectedMetaDir> {
    let pool_id = crate::v5::local_pool_id(root)?.ok_or(PoolError::NotFound)?;
    Ok(InspectedMetaDir {
        pool_id,
        pool_name: String::new(),
        raid_mode: None,
        expected_member_ids: Vec::new(),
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
