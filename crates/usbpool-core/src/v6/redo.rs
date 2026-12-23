use super::{
    crc32c::{crc32c, decode_crc_row, encode_crc_row, verify_mirror_patch, CrcRow},
    invalid, le, CLUSTER_SIZE, K_MAX, SLAB_STRIPES,
};
use crate::{common::durable_fs::sync_parent, Result};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};

pub const REDO_HEADER_BYTES: usize = 52;
pub const REDO_FILE: &str = "redo_v6.log";
/// A mirror record for an explicit Scrub repair of one member.
pub const REDO_FLAG_MIRROR_SCRUB_REPAIR: u8 = 1 << 0;
pub const REDO_FLAG_BATCH_MEMBER: u8 = 1 << 1;
const SIGNATURE: &[u8; 10] = b"WUP6REDO\x01\x00";
const PREFIX_BYTES: usize = REDO_HEADER_BYTES + 4;
const MEMBER_BYTES: usize = 70;
const MAX_PAYLOAD: usize = K_MAX * (MEMBER_BYTES + 16 * CLUSTER_SIZE);

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedoKind {
    FullStripe,
    Rmw,
    Compaction,
    DegradedReconstruct,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedoMemberWrite {
    pub member_id: u32,
    pub cluster_mask: u16,
    pub row_crcs: CrcRow,
    pub data_bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedoRecord {
    pub kind: RedoKind,
    pub flags: u8,
    pub tx_seq: u64,
    pub pool_id: [u8; 16],
    pub pool_gen: u64,
    pub slab_id: u32,
    pub stripe_idx: u8,
    pub member_writes: Vec<RedoMemberWrite>,
}

impl RedoRecord {
    /// Validate before append or replay using the verified mirror layout for this slab.
    /// Only slots selected by the mask participate in CRC validation and comparison.
    pub fn validate_mirror_writes(&self, members: [u32; 2]) -> Result<()> {
        if members[0] == members[1] {
            return Err(invalid("mirror layout contains a duplicate member"));
        }
        let repair = self.flags & REDO_FLAG_MIRROR_SCRUB_REPAIR != 0;
        match self.member_writes.as_slice() {
            [write] if repair && members.contains(&write.member_id) => {}
            [first, second]
                if !repair
                    && first.member_id != second.member_id
                    && members.contains(&first.member_id)
                    && members.contains(&second.member_id) =>
            {
                let mask = first.cluster_mask;
                if mask != second.cluster_mask
                    || first.data_bytes != second.data_bytes
                    || first
                        .row_crcs
                        .iter()
                        .zip(&second.row_crcs)
                        .enumerate()
                        .any(|(slot, (a, b))| mask & (1 << slot) != 0 && a != b)
                {
                    return Err(invalid("mirror redo member patches differ"));
                }
            }
            _ => {
                return Err(invalid(
                    "invalid mirror redo member set or Scrub repair flag",
                ))
            }
        }

        for write in &self.member_writes {
            if !verify_mirror_patch(write.cluster_mask, &write.data_bytes, &write.row_crcs) {
                return Err(invalid(format!(
                    "invalid mirror redo patch for member {}",
                    write.member_id
                )));
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.member_writes.len() > K_MAX || self.stripe_idx as usize >= SLAB_STRIPES {
            return Err(invalid("redo count or row out of range"));
        }
        let mut len = PREFIX_BYTES + 8;
        for write in &self.member_writes {
            if write.data_bytes.len() != write.cluster_mask.count_ones() as usize * CLUSTER_SIZE {
                return Err(invalid(format!(
                    "redo data length does not match mask for member {}",
                    write.member_id
                )));
            }
            len += MEMBER_BYTES + write.data_bytes.len();
        }
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(SIGNATURE);
        bytes.extend_from_slice(&[self.kind as u8, self.flags]);
        bytes.extend_from_slice(&self.tx_seq.to_le_bytes());
        bytes.extend_from_slice(&self.pool_id);
        bytes.extend_from_slice(&self.pool_gen.to_le_bytes());
        bytes.extend_from_slice(&self.slab_id.to_le_bytes());
        bytes.extend_from_slice(&[self.stripe_idx, self.member_writes.len() as u8, 0, 0]);
        bytes.extend_from_slice(&[0; 4]);
        for write in &self.member_writes {
            bytes.extend_from_slice(&write.member_id.to_le_bytes());
            bytes.extend_from_slice(&write.cluster_mask.to_le_bytes());
            bytes.extend_from_slice(&encode_crc_row(&write.row_crcs));
            bytes.extend_from_slice(&write.data_bytes);
        }
        let len = (bytes.len() - PREFIX_BYTES) as u32;
        bytes[52..56].copy_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(&crc32c(&bytes).to_le_bytes());
        bytes.extend_from_slice(b"END6");
        Ok(bytes)
    }

    fn decode(prefix: &[u8; PREFIX_BYTES], mut payload: &[u8]) -> Result<Self> {
        let kind = match prefix[10] {
            0 => RedoKind::FullStripe,
            1 => RedoKind::Rmw,
            2 => RedoKind::Compaction,
            3 => RedoKind::DegradedReconstruct,
            _ => return Err(invalid("unknown redo kind")),
        };
        let mut member_writes = Vec::new();
        for _ in 0..prefix[49] {
            if payload.len() < MEMBER_BYTES {
                return Err(invalid("incomplete redo member header"));
            }
            let cluster_mask = u16::from_le_bytes(le(payload, 4));
            let end = MEMBER_BYTES + cluster_mask.count_ones() as usize * CLUSTER_SIZE;
            if payload.len() < end {
                return Err(invalid("incomplete redo member data"));
            }
            member_writes.push(RedoMemberWrite {
                member_id: u32::from_le_bytes(le(payload, 0)),
                cluster_mask,
                row_crcs: decode_crc_row(&le(payload, 6)),
                data_bytes: payload[MEMBER_BYTES..end].to_vec(),
            });
            payload = &payload[end..];
        }
        if !payload.is_empty() {
            return Err(invalid("extra redo payload bytes"));
        }
        Ok(Self {
            kind,
            flags: prefix[11],
            tx_seq: u64::from_le_bytes(le(prefix, 12)),
            pool_id: le(prefix, 20),
            pool_gen: u64::from_le_bytes(le(prefix, 36)),
            slab_id: u32::from_le_bytes(le(prefix, 44)),
            stripe_idx: prefix[48],
            member_writes,
        })
    }
}

pub struct RedoJournal {
    file: File,
    path: PathBuf,
    append_blocked: bool,
}

impl RedoJournal {
    pub fn open(meta_dir: &Path) -> Result<Self> {
        let path = meta_dir.join(REDO_FILE);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)?;
        sync_parent(&path)?;
        let append_blocked = file.metadata()?.len() != 0;
        Ok(Self {
            file,
            path,
            append_blocked,
        })
    }

    /// Recovered journals must be replayed and truncated before accepting new writes.
    pub fn append_and_sync(&mut self, record: &RedoRecord) -> Result<u64> {
        self.append_batch_and_sync(&[record])?;
        Ok(record.tx_seq)
    }

    pub(crate) fn append_batch_and_sync(&mut self, records: &[&RedoRecord]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        if self.append_blocked {
            return Err(invalid("redo journal requires recovery before append"));
        }
        self.append_blocked = true;
        self.file.seek(SeekFrom::End(0))?;
        for (index, record) in records.iter().enumerate() {
            let bytes = record.encode()?;
            #[cfg(test)]
            if index + 1 == records.len() && super::pool::mirror_crash_hooks::at("torn-before-sync")
            {
                self.file.write_all(&bytes[..bytes.len() - 6])?;
                super::pool::mirror_crash_hooks::crash("torn-before-sync");
            }
            let _ = index;
            self.file.write_all(&bytes)?;
        }
        #[cfg(test)]
        super::pool::mirror_crash_hooks::crash("before-sync");
        self.file.sync_all()?;
        #[cfg(test)]
        super::pool::mirror_crash_hooks::crash("after-sync");
        self.append_blocked = false;
        Ok(())
    }

    pub fn replay_pending(
        &self,
        expected_pool_id: [u8; 16],
        expected_pool_gen: u64,
    ) -> Result<Vec<RedoRecord>> {
        let mut file = File::open(&self.path)?;
        let mut remaining = file.metadata()?.len();
        let mut records = Vec::new();
        while remaining != 0 {
            let mut prefix = [0; PREFIX_BYTES];
            let prefix_len = remaining.min(PREFIX_BYTES as u64) as usize;
            file.read_exact(&mut prefix[..prefix_len])?;
            let signature_len = prefix_len.min(SIGNATURE.len());
            if prefix[..signature_len] != SIGNATURE[..signature_len] {
                return Err(invalid("invalid redo header magic or version"));
            }
            if prefix_len < PREFIX_BYTES {
                break;
            }
            if prefix[11] & !(REDO_FLAG_MIRROR_SCRUB_REPAIR | REDO_FLAG_BATCH_MEMBER) != 0 {
                return Err(invalid("unknown Redo flags"));
            }
            let count = usize::from(prefix[49]);
            if prefix[10] > RedoKind::DegradedReconstruct as u8
                || prefix[48] as usize >= SLAB_STRIPES
                || count > K_MAX
                || prefix[50..52] != [0; 2]
            {
                return Err(invalid(
                    "invalid redo kind, row, member count or reserved field",
                ));
            }
            let payload_len = u32::from_le_bytes(le(&prefix, 52)) as usize;
            let member_headers_len = count * MEMBER_BYTES;
            if payload_len > MAX_PAYLOAD
                || !(member_headers_len..=member_headers_len + count * 16 * CLUSTER_SIZE)
                    .contains(&payload_len)
                || (payload_len - member_headers_len) % CLUSTER_SIZE != 0
            {
                return Err(invalid("invalid redo payload length"));
            }
            let record_len = PREFIX_BYTES as u64 + payload_len as u64 + 8;
            if record_len > remaining {
                let available = (remaining as usize - PREFIX_BYTES).min(payload_len);
                let mut tail = vec![0; available];
                file.read_exact(&mut tail)?;
                validate_partial_payload(count, payload_len, &tail)?;
                break;
            }
            let mut bytes = prefix.to_vec();
            bytes.resize(record_len as usize, 0);
            file.read_exact(&mut bytes[PREFIX_BYTES..])?;
            let trailer = PREFIX_BYTES + payload_len;
            if &bytes[trailer + 4..] != b"END6"
                || crc32c(&bytes[..trailer]) != u32::from_le_bytes(le(&bytes, trailer))
            {
                return Err(invalid("redo record checksum or end marker mismatch"));
            }
            let record = RedoRecord::decode(&prefix, &bytes[PREFIX_BYTES..trailer])?;
            if record.pool_id != expected_pool_id || record.pool_gen != expected_pool_gen {
                return Err(invalid(format!(
                    "redo fencing failed for transaction {}: pool ID or generation differs",
                    record.tx_seq
                )));
            }
            records.push(record);
            remaining -= record_len;
        }
        records.sort_by_key(|record| record.tx_seq);
        Ok(records)
    }

    /// Call only after the metadata transaction has committed with synchronous=FULL.
    pub fn truncate_after_commit(&mut self) -> Result<()> {
        self.append_blocked = true;
        self.file.set_len(0)?;
        self.file.sync_all()?;
        self.append_blocked = false;
        Ok(())
    }
}

/// Check lengths from available member masks before treating a claimed long record as torn.
fn validate_partial_payload(count: usize, mut payload_len: usize, mut tail: &[u8]) -> Result<()> {
    for remaining_members in (0..count).rev() {
        if tail.len() < 6 {
            break;
        }
        let mask = u16::from_le_bytes(le(tail, 4));
        let span = MEMBER_BYTES + mask.count_ones() as usize * CLUSTER_SIZE;
        let min_tail = remaining_members * MEMBER_BYTES;
        let max_tail = min_tail + remaining_members * 16 * CLUSTER_SIZE;
        if !(span + min_tail..=span + max_tail).contains(&payload_len) {
            return Err(invalid("redo payload length disagrees with member masks"));
        }
        let Some(rest) = tail.get(span..) else {
            break;
        };
        tail = rest;
        payload_len -= span;
    }
    Ok(())
}

#[derive(Default)]
pub struct RowLocks {
    locks: Mutex<HashMap<(u32, u8), Weak<Mutex<()>>>>,
}

impl RowLocks {
    pub fn row(&self, slab_id: u32, stripe_idx: u8) -> Arc<Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        let key = (slab_id, stripe_idx);
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() != 0);
        let lock = Arc::new(Mutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        lock
    }
}

pub fn compose_parity(old: &[u8], sum_delta: &[u8]) -> Result<Vec<u8>> {
    if old.len() != sum_delta.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "parity and XOR delta lengths differ",
        )
        .into());
    }
    Ok(old.iter().zip(sum_delta).map(|(p, d)| p ^ d).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_replay_and_fencing() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = RedoJournal::open(dir.path()).unwrap();
        let record = RedoRecord {
            kind: RedoKind::Rmw,
            flags: 0,
            tx_seq: 9,
            pool_id: [2; 16],
            pool_gen: 4,
            slab_id: 8,
            stripe_idx: 3,
            member_writes: vec![RedoMemberWrite {
                member_id: 12,
                cluster_mask: 1,
                row_crcs: [9; 16],
                data_bytes: vec![5; CLUSTER_SIZE],
            }],
        };
        let bytes = record.encode().unwrap();
        assert_eq!(&bytes[..8], b"WUP6REDO");
        assert_eq!(
            u32::from_le_bytes(le(&bytes, 52)) as usize,
            CLUSTER_SIZE + 70
        );
        journal.append_and_sync(&record).unwrap();
        journal.file.write_all(&bytes[..bytes.len() - 4]).unwrap();
        assert_eq!(journal.replay_pending([2; 16], 4).unwrap(), [record]);
        assert!(journal.replay_pending([2; 16], 5).is_err());
        journal.truncate_after_commit().unwrap();
        assert!(journal.replay_pending([2; 16], 4).unwrap().is_empty());
        assert_eq!(compose_parity(&[1, 2], &[3, 4]).unwrap(), [2, 6]);
    }

    #[test]
    fn complete_corrupt_records_are_rejected_at_the_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = RedoJournal::open(dir.path()).unwrap();
        let record = RedoRecord {
            kind: RedoKind::Compaction,
            flags: 0,
            tx_seq: 1,
            pool_id: [0; 16],
            pool_gen: 1,
            slab_id: 0,
            stripe_idx: 0,
            member_writes: vec![RedoMemberWrite {
                member_id: 12,
                cluster_mask: 1,
                row_crcs: [0; 16],
                data_bytes: vec![0; CLUSTER_SIZE],
            }],
        };
        let bytes = record.encode().unwrap();
        for offset in [bytes.len() - 8, bytes.len() - 1] {
            let mut corrupted = bytes.clone();
            corrupted[offset] ^= 1;
            journal.truncate_after_commit().unwrap();
            journal.file.seek(SeekFrom::Start(0)).unwrap();
            journal.file.write_all(&corrupted).unwrap();
            assert!(journal.replay_pending([0; 16], 1).is_err());
        }

        let mut corrupted = bytes.clone();
        let wrong_length = (MEMBER_BYTES + 2 * CLUSTER_SIZE) as u32;
        corrupted[52..56].copy_from_slice(&wrong_length.to_le_bytes());
        journal.truncate_after_commit().unwrap();
        journal.file.seek(SeekFrom::Start(0)).unwrap();
        journal.file.write_all(&corrupted).unwrap();
        assert!(journal.replay_pending([0; 16], 1).is_err());

        for cut in [
            5,
            PREFIX_BYTES,
            PREFIX_BYTES + MEMBER_BYTES,
            bytes.len() - 1,
        ] {
            journal.truncate_after_commit().unwrap();
            journal.file.seek(SeekFrom::Start(0)).unwrap();
            journal.file.write_all(&bytes[..cut]).unwrap();
            assert!(journal.replay_pending([0; 16], 1).unwrap().is_empty());
        }
    }

    #[test]
    fn mirror_redo_requires_matching_patches_or_an_explicit_scrub_target() {
        let mut pair = [12, 34].map(|member_id| RedoMemberWrite {
            member_id,
            cluster_mask: 1 << 3,
            row_crcs: [0; 16],
            data_bytes: vec![0; CLUSTER_SIZE],
        });
        pair[1].row_crcs[0] = 1;
        let record = RedoRecord {
            kind: RedoKind::Rmw,
            flags: 0,
            tx_seq: 1,
            pool_id: [0; 16],
            pool_gen: 1,
            slab_id: 0,
            stripe_idx: 0,
            member_writes: pair.to_vec(),
        };
        assert!(record.validate_mirror_writes([34, 12]).is_ok());
        assert!(record.validate_mirror_writes([12, 12]).is_err());
        let reject = |modify: fn(&mut RedoMemberWrite)| {
            let mut invalid = record.clone();
            modify(&mut invalid.member_writes[1]);
            assert!(invalid.validate_mirror_writes([12, 34]).is_err());
        };
        reject(|w| w.member_id = 12);
        reject(|w| w.member_id = 56);
        reject(|w| w.cluster_mask = 1 << 2);
        reject(|w| w.data_bytes[0] = 1);
        reject(|w| w.row_crcs[3] = 1);

        let mut repair = record;
        repair.flags = REDO_FLAG_MIRROR_SCRUB_REPAIR;
        assert!(repair.validate_mirror_writes([12, 34]).is_err());
        repair.member_writes.pop();
        assert!(repair.validate_mirror_writes([12, 34]).is_ok());
        assert!(repair.validate_mirror_writes([34, 56]).is_err());
        repair.flags = 0;
        assert!(repair.validate_mirror_writes([12, 34]).is_err());
    }
}
