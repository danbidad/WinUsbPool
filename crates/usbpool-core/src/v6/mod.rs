//! Version 6 on-disk formats and storage primitives.
pub mod allocator;
pub mod compaction;
pub mod compression;
pub mod crc32c;
pub mod degraded;
pub(crate) mod member_spill;
pub mod meta_db;
pub mod pool;
pub mod redo;
pub mod seq_writer;
pub mod slab_io;
pub mod stage;
pub mod superblock;

pub use allocator::{
    choose_mirror_pair, layout, mirror_pair_capacity, slab_row_mask, validate_slab, SlabLayout,
};
pub use compaction::V6ScrubReport;
pub use pool::{V6OpenOptions, V6Pool, V6PoolConfig};

pub use crate::config::{CLUSTER_SIZE, FORMAT_VERSION_V6};
pub const STRIPE_CLUSTERS: usize = 16;
pub use crate::config::DEFAULT_STRIPE_SIZE as STRIPE_SIZE;
pub const SLAB_STRIPES: usize = 128;
pub const SLAB_BYTES: u64 = (STRIPE_SIZE * SLAB_STRIPES) as u64;
pub const SLAB_CRC_ROW_BYTES: usize = STRIPE_CLUSTERS * 4;
pub const SLAB_CRC_BYTES: u64 = (SLAB_STRIPES * SLAB_CRC_ROW_BYTES) as u64;
pub const SLAB_DISK_BYTES: u64 = SLAB_BYTES;
pub const K_MAX: usize = 8;
pub const SUPERBLOCK_BYTES: usize = 4096;
pub const SUPERBLOCK_FILE: &str = "superblock.bin";
pub const META_SNAPSHOT_FILE: &str = "meta_core.db.zst";
pub const CRC_DIR_NAME: &str = "crc";
pub const DATA_DIR_NAME: &str = "data";
pub const DEFAULT_NTFS_CLUSTER_BYTES: u32 = CLUSTER_SIZE as u32;

pub fn slab_bin_name(slab_id: u32) -> String {
    format!("s-{slab_id:04x}.bin")
}

pub fn slab_crc_name(slab_id: u32) -> String {
    format!("s-{slab_id:04x}.crc")
}

pub(crate) fn member_crc_dir(meta_dir: &std::path::Path, member_id: u32) -> std::path::PathBuf {
    meta_dir.join(CRC_DIR_NAME).join(format!("m-{member_id:04x}"))
}

pub fn local_slab_crc_path(meta_dir: &std::path::Path, member_id: u32, slab_id: u32) -> std::path::PathBuf {
    member_crc_dir(meta_dir, member_id).join(slab_crc_name(slab_id))
}

pub(crate) fn parse_slab_file_id(name: &str) -> Option<u32> {
    let name = name.strip_prefix("s-")?;
    let hex = name
        .strip_suffix(".bin")
        .or_else(|| name.strip_suffix(".crc"))?;
    if hex.is_empty() || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    u32::from_str_radix(hex, 16).ok()
}

fn invalid(message: impl Into<String>) -> crate::PoolError {
    crate::PoolError::InvalidPoolState(message.into())
}

fn le<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
    bytes[offset..offset + N].try_into().unwrap()
}
