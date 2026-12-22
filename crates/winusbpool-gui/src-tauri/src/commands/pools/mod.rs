mod create;
mod format;
mod register;
mod scan;
mod storage;

pub use create::*;
pub(super) use create::{ensure_unassigned_members, validate_member_disks};
#[cfg(test)]
pub(super) use create::{
    new_pool_name, save_pool_cache, validate_create_pool_request, validate_creation_format,
};
pub use format::*;
pub use register::*;
#[cfg(test)]
pub(super) use register::{
    ensure_new_registration, registration, unregister_offline_pool, LocalStorageOutcome,
};
#[cfg(test)]
pub(super) use scan::scan_pool_storage;
pub use scan::*;
#[cfg(test)]
pub(super) use storage::validate_deletable_meta_dir;
pub use storage::*;
pub(super) use storage::{
    contains_storage_path, dos_path, is_reparse_point, normalized_storage_path, real_directory,
};

use super::volume_ops::{default_cluster_bytes, MemberInput};
use crate::config::{MountMode, RegisteredPool};
use crate::i18n::{is_ko, t};
use crate::state::{AppState, RecoverLock};
use crate::Result;
use serde::Deserialize;
use std::path::PathBuf;
use usbpool_core::{CacheMode, CompressionCodec, RaidMode};

pub(super) fn roots(p: &RegisteredPool) -> usbpool_core::Result<Vec<PathBuf>> {
    usbpool_core::resolve_pool_members(&p.meta_dir, &[], &[])
}

fn require_v6_format(version: u32) -> Result<()> {
    if version != usbpool_core::config::FORMAT_VERSION_V6 {
        return Err(t(
            &format!("지원하지 않는 풀 포맷 버전 {version}입니다."),
            &format!("Unsupported pool format version {version}."),
        )
        .into_owned());
    }
    Ok(())
}

pub(super) fn offline(state: &AppState, id: &str) -> Result<RegisteredPool> {
    if state.mounting.lock_recover().contains(id) {
        return Err(t(
            "풀을 마운트하고 있어요. 완료된 뒤 다시 시도해 주세요.",
            "The pool is currently mounting. Try again when it finishes.",
        )
        .into_owned());
    }
    if state.mounts.lock_recover().contains_key(id) || state.draining.lock_recover().contains(id) {
        return Err(t(
            "풀을 안전하게 언마운트한 뒤 다시 실행해 주세요.",
            "Safely unmount the pool and try again.",
        )
        .into_owned());
    }
    state.pool(id)
}

pub(super) fn pool_op_name(state: &AppState, id: &str, ko: &str, en: &str) -> String {
    let name = state
        .pool(id)
        .map(|pool| pool.name)
        .unwrap_or_else(|_| id.to_owned());
    if is_ko() {
        format!("{name} {ko}")
    } else {
        format!("{en} ({name})")
    }
}

#[derive(Deserialize)]
pub struct CreatePool {
    #[serde(default)]
    pub(super) format_version: Option<u32>,
    job_id: String,
    members: Vec<MemberInput>,
    name: String,
    drive_letter: char,
    #[serde(default)]
    pub(super) mount_mode: MountMode,
    #[serde(default = "default_raid_mode")]
    pub(super) raid_mode: RaidMode,
    compression: CompressionCodec,
    cache_mode: CacheMode,
    #[serde(default = "crate::config::default_ram_cache_mb")]
    ram_cache_mb: u64,
    #[serde(default = "crate::config::default_cache_mb")]
    cache_mb: u64,
    reserve_percent: u8,
    #[serde(default = "default_cluster_bytes")]
    cluster_bytes: u32,
    auto_mount: bool,
    mount_now: bool,
}

fn default_raid_mode() -> RaidMode {
    RaidMode::Raid5
}
