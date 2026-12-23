use super::{
    crc32c::crc32c, invalid, le, CLUSTER_SIZE, FORMAT_VERSION_V6, SLAB_STRIPES, STRIPE_SIZE,
    SUPERBLOCK_BYTES, SUPERBLOCK_FILE,
};
use crate::{common::durable_fs::write_atomic, MemberOp, PoolError, RaidMode, Result};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 8] = b"WUP6M2SB";
const MAX_SUPERBLOCK_BYTES: u64 = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuperblockV6 {
    pub flags: u32,
    pub pool_id: [u8; 16],
    pub pool_name: String,
    pub raid_mode: RaidMode,
    pub member_id: u32,
    pub member_uuid: [u8; 16],
    pub member_count: u32,
    pub member_uuids_hash: [u8; 32],
    pub pool_gen: u64,
    pub member_gen: u64,
    pub meta_snapshot_gen: u64,
    pub meta_snapshot_sha256: [u8; 32],
    pub config_json: String,
}

#[derive(Clone, Debug)]
pub struct MemberRoot {
    pub member_id: u32,
    pub label: String,
    pub root: PathBuf,
}

#[derive(Debug, thiserror::Error)]
#[error("volume {label:?} at {}: {source}", root.display())]
struct VolumeIoError {
    label: String,
    root: PathBuf,
    #[source]
    source: io::Error,
}

impl MemberRoot {
    pub(crate) fn error(&self, op: MemberOp, source: io::Error) -> PoolError {
        let disconnected = crate::error::is_device_disconnect(&source);
        PoolError::MemberIo {
            member_id: self.member_id,
            op,
            disconnected,
            source: io::Error::new(
                source.kind(),
                VolumeIoError {
                    label: self.label.clone(),
                    root: self.root.clone(),
                    source,
                },
            ),
        }
    }

    pub(crate) fn format_error(&self, op: MemberOp, error: PoolError) -> PoolError {
        self.error(op, io::Error::new(io::ErrorKind::InvalidData, error))
    }
}

impl SuperblockV6 {
    pub fn read_member_root(root: &Path) -> Result<Self> {
        Self::read_member_location(root).map(|(block, _)| block)
    }

    pub(crate) fn read_member_location(root: &Path) -> Result<(Self, PathBuf)> {
        let nested = root.join(".usbpool");
        let (file, path) = match fs::File::open(nested.join(SUPERBLOCK_FILE)) {
            Ok(file) => (file, nested),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                (fs::File::open(root.join(SUPERBLOCK_FILE))?, root.to_path_buf())
            }
            Err(e) => return Err(e.into()),
        };
        let mut bytes = Vec::with_capacity(SUPERBLOCK_BYTES);
        file.take(MAX_SUPERBLOCK_BYTES + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_SUPERBLOCK_BYTES {
            return Err(
                io::Error::new(io::ErrorKind::InvalidData, "superblock exceeds 64 KiB").into(),
            );
        }
        Ok((Self::decode(&bytes)?, path))
    }

    pub fn pool_id_string(&self) -> String {
        uuid::Uuid::from_bytes(self.pool_id).to_string()
    }

    pub fn meta_dir(&self) -> Option<PathBuf> {
        #[derive(serde::Deserialize)]
        struct Location {
            meta_dir: Option<PathBuf>,
        }
        serde_json::from_str::<Location>(&self.config_json)
            .ok()?
            .meta_dir
    }

    pub fn member_ids(&self) -> Vec<u32> {
        (0..self.member_count).collect()
    }

    pub(crate) fn same_membership(&self, other: &Self) -> bool {
        self.pool_id == other.pool_id
            && self.raid_mode == other.raid_mode
            && self.member_count == other.member_count
            && self.member_uuids_hash == other.member_uuids_hash
    }

    pub fn encode(&self) -> Result<[u8; SUPERBLOCK_BYTES]> {
        let name = self.pool_name.as_bytes();
        let config = self.config_json.as_bytes();
        if name.len() > 64 || config.len() > 3860 {
            return Err(invalid(
                "superblock name or configuration exceeds its field",
            ));
        }
        serde_json::from_str::<serde_json::Value>(&self.config_json)?;
        let mut bytes = [0; SUPERBLOCK_BYTES];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..12].copy_from_slice(&FORMAT_VERSION_V6.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.flags.to_le_bytes());
        bytes[16..32].copy_from_slice(&self.pool_id);
        bytes[32..36].copy_from_slice(&(name.len() as u32).to_le_bytes());
        bytes[36..36 + name.len()].copy_from_slice(name);
        bytes[100] = match self.raid_mode {
            RaidMode::Raid0 => 0,
            RaidMode::Raid5 => 1,
        };
        bytes[104..108].copy_from_slice(&(CLUSTER_SIZE as u32).to_le_bytes());
        bytes[108..112].copy_from_slice(&(STRIPE_SIZE as u32).to_le_bytes());
        bytes[112..116].copy_from_slice(&(SLAB_STRIPES as u32).to_le_bytes());
        bytes[116..120].copy_from_slice(&self.member_id.to_le_bytes());
        bytes[120..136].copy_from_slice(&self.member_uuid);
        bytes[136..140].copy_from_slice(&self.member_count.to_le_bytes());
        bytes[140..172].copy_from_slice(&self.member_uuids_hash);
        bytes[172..180].copy_from_slice(&self.pool_gen.to_le_bytes());
        bytes[180..188].copy_from_slice(&self.member_gen.to_le_bytes());
        bytes[188..196].copy_from_slice(&self.meta_snapshot_gen.to_le_bytes());
        bytes[196..228].copy_from_slice(&self.meta_snapshot_sha256);
        bytes[228..232].copy_from_slice(&(config.len() as u32).to_le_bytes());
        bytes[232..232 + config.len()].copy_from_slice(config);
        let crc = crc32c(&bytes[..4092]);
        bytes[4092..].copy_from_slice(&crc.to_le_bytes());
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != SUPERBLOCK_BYTES
            || &bytes[..8] != MAGIC
            || u32::from_le_bytes(le(bytes, 8)) != FORMAT_VERSION_V6
        {
            return Err(PoolError::UnsupportedFormat(
                "invalid v6 superblock size, magic or version".into(),
            ));
        }
        if crc32c(&bytes[..4092]) != u32::from_le_bytes(le(bytes, 4092)) {
            return Err(PoolError::CorruptData {
                member_id: None,
                detail: "superblock CRC32C mismatch".into(),
            });
        }
        let word = |offset| u32::from_le_bytes(le(bytes, offset));
        if word(104) != CLUSTER_SIZE as u32
            || word(108) != STRIPE_SIZE as u32
            || word(112) != SLAB_STRIPES as u32
            || bytes[101..104] != [0; 3]
        {
            return Err(invalid("invalid superblock geometry or padding"));
        }
        let read_text = |start, len: usize, max| {
            if len > max {
                return Err(invalid("superblock text length exceeds field"));
            }
            String::from_utf8(bytes[start..start + len].to_vec())
                .map_err(|e| invalid(format!("invalid superblock UTF-8: {e}")))
        };
        let config_json = read_text(232, word(228) as usize, 3860)?;
        serde_json::from_str::<serde_json::Value>(&config_json)?;
        Ok(Self {
            flags: word(12),
            pool_id: le(bytes, 16),
            pool_name: read_text(36, word(32) as usize, 64)?,
            raid_mode: match bytes[100] {
                0 => RaidMode::Raid0,
                1 => RaidMode::Raid5,
                _ => return Err(invalid("invalid superblock RAID mode")),
            },
            member_id: word(116),
            member_uuid: le(bytes, 120),
            member_count: word(136),
            member_uuids_hash: le(bytes, 140),
            pool_gen: u64::from_le_bytes(le(bytes, 172)),
            member_gen: u64::from_le_bytes(le(bytes, 180)),
            meta_snapshot_gen: u64::from_le_bytes(le(bytes, 188)),
            meta_snapshot_sha256: le(bytes, 196),
            config_json,
        })
    }

    pub(super) fn snapshot_slot(&self) -> Option<u8> {
        let config: serde_json::Value = serde_json::from_str(&self.config_json).ok()?;
        match config["meta_snapshot_slot"].as_u64()? {
            0 => Some(0),
            1 => Some(1),
            _ => None,
        }
    }

    pub fn snapshot_file_name(&self) -> &'static str {
        match self.snapshot_slot() {
            Some(slot) => Self::snapshot_slot_file_name(slot),
            None => super::META_SNAPSHOT_FILE,
        }
    }

    pub(super) fn snapshot_slot_file_name(slot: u8) -> &'static str {
        ["meta_core.db.zst.0", "meta_core.db.zst.1"][usize::from(slot)]
    }

    pub fn write_atomic(&self, member: &MemberRoot) -> Result<()> {
        self.check_member(member)?;
        let bytes = self
            .encode()
            .map_err(|e| member.format_error(MemberOp::Manifest, e))?;
        write_atomic(&member.root.join(SUPERBLOCK_FILE), &bytes, true).map_err(|e| {
            if e.raw_os_error() == Some(32) {
                crate::PoolError::Busy
            } else {
                member.error(MemberOp::Manifest, e)
            }
        })
    }

    pub(crate) fn write_gated(
        &self,
        member: &super::slab_io::SlabMember,
        limiter: &super::slab_io::HubWriteLimiter,
        flight: &crate::common::flight::IoFlightRecorder,
        cancel: &std::sync::atomic::AtomicBool,
    ) -> Result<()> {
        self.check_member(&member.location)?;
        let bytes = self
            .encode()
            .map_err(|e| member.location.format_error(MemberOp::Manifest, e))?;
        super::slab_io::write_atomic_gated(
            limiter,
            flight,
            member,
            &member.location.root.join(SUPERBLOCK_FILE),
            &bytes,
            "superblock",
            cancel,
        )
        .map_err(|error| {
            if error
                .io_error()
                .is_some_and(|e| e.raw_os_error() == Some(32))
            {
                crate::PoolError::Busy
            } else {
                error
            }
        })
    }

    pub fn read_from_root(member: &MemberRoot) -> Result<Self> {
        let result = Self::decode(
            &fs::read(member.root.join(SUPERBLOCK_FILE))
                .map_err(|e| member.error(MemberOp::Manifest, e))?,
        )
        .map_err(|e| member.format_error(MemberOp::Manifest, e))?;
        result.check_member(member)?;
        Ok(result)
    }

    fn check_member(&self, member: &MemberRoot) -> Result<()> {
        if self.member_id != member.member_id {
            return Err(member.format_error(
                MemberOp::Manifest,
                invalid(format!("superblock member ID {}", self.member_id)),
            ));
        }
        Ok(())
    }
}

pub fn scan_members(members: &[MemberRoot]) -> Result<Vec<SuperblockV6>> {
    members.iter().map(SuperblockV6::read_from_root).collect()
}

pub fn member_uuids_hash(members: &[(u32, [u8; 16])]) -> [u8; 32] {
    let mut members = members.to_vec();
    members.sort_unstable();
    let mut hash = Sha256::new();
    for (id, uuid) in members {
        hash.update(id.to_le_bytes());
        hash.update(uuid);
    }
    hash.finalize().into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FencingDecision {
    Match,
    StaleLocal { max_usb_gen: u64 },
    PoolMismatch,
}

pub fn check_fencing(
    local_pool_id: [u8; 16],
    local_pool_gen: u64,
    usb_superblocks: &[SuperblockV6],
) -> FencingDecision {
    if usb_superblocks.iter().any(|sb| sb.pool_id != local_pool_id) {
        return FencingDecision::PoolMismatch;
    }
    match usb_superblocks.iter().map(|sb| sb.pool_gen).max() {
        Some(max_usb_gen) if max_usb_gen > local_pool_gen => {
            FencingDecision::StaleLocal { max_usb_gen }
        }
        _ => FencingDecision::Match,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_member_location_rejects_oversized_superblock() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join(".usbpool");
        fs::create_dir(&nested).unwrap();
        for root in [dir.path(), nested.as_path()] {
            let path = root.join(SUPERBLOCK_FILE);
            fs::File::create(&path)
                .unwrap()
                .set_len(MAX_SUPERBLOCK_BYTES + 1)
                .unwrap();
            assert!(matches!(
                SuperblockV6::read_member_location(dir.path()),
                Err(PoolError::Io(error)) if error.kind() == io::ErrorKind::InvalidData
            ));
            fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn roundtrip_and_fencing() {
        let sb = SuperblockV6 {
            flags: 0,
            pool_id: [1; 16],
            pool_name: "pool".into(),
            raid_mode: RaidMode::Raid5,
            member_id: 1,
            member_uuid: [2; 16],
            member_count: 3,
            member_uuids_hash: [3; 32],
            pool_gen: 4,
            member_gen: 5,
            meta_snapshot_gen: 6,
            meta_snapshot_sha256: [7; 32],
            config_json: "{}".into(),
        };
        let mut bytes = sb.encode().unwrap();
        assert_eq!(SuperblockV6::decode(&bytes).unwrap(), sb);
        let mut legacy = bytes;
        legacy[..8].copy_from_slice(b"WUP6SB\0\0");
        let legacy_crc = crc32c(&legacy[..4092]);
        legacy[4092..].copy_from_slice(&legacy_crc.to_le_bytes());
        assert!(matches!(
            SuperblockV6::decode(&legacy),
            Err(PoolError::UnsupportedFormat(_))
        ));
        bytes[40] ^= 1;
        assert!(SuperblockV6::decode(&bytes).is_err());
        let usb = [sb];
        assert_eq!(check_fencing([1; 16], 4, &usb), FencingDecision::Match);
        assert_eq!(
            check_fencing([1; 16], 3, &usb),
            FencingDecision::StaleLocal { max_usb_gen: 4 }
        );
        assert_eq!(
            check_fencing([0; 16], 4, &usb),
            FencingDecision::PoolMismatch
        );
    }
}
