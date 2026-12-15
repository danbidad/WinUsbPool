use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::invalid;
use crate::mask::DOMAIN_COMMIT_V5;
use crate::meta::{valid_name, FileEntry, FileTier, NodeKind};
use crate::{PayloadMask, PoolError, RaidMode, Result, StoredCodec};

pub type Hash = [u8; 32];
pub const MAGIC: &[u8; 8] = b"WUP5DONE";
pub const HEADER_LEN: usize = 96;
pub const OVERHEAD: usize = HEADER_LEN + 32;
pub const MAX_RECORD_LEN: usize = 8 * 1024 * 1024;
pub const MAX_OPS: usize = 65_535;
pub(super) const MAX_SQL: u64 = i64::MAX as u64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Genesis {
    pub stripe_size: u32,
    pub member_ids: Vec<u32>,
    pub key_hash: Hash,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Stripe {
    pub stripe_idx: u64,
    pub write_gen: u64,
    pub member_id: u16,
    pub codec: StoredCodec,
    pub stored_len: u32,
    pub payload_offset: u64,
    pub frame_hash: Hash,
    pub plain_hash: Hash,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Group {
    pub file_id: u64,
    pub group_id: u64,
    pub parity_member: u32,
    pub parity_offset: u64,
    pub parity_frame_hash: Hash,
    pub stripes: Vec<Stripe>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    Node(FileEntry),
    Delete(u64),
    Group(Group),
    Zero {
        file_id: u64,
        first_stripe: u64,
        count: u64,
    },
}

impl Operation {
    pub(super) fn order_key(&self) -> (u8, u64, u64) {
        match self {
            Self::Delete(id) => (0, *id, 0),
            Self::Node(node) => (1, node.id, 0),
            Self::Group(group) => (2, group.group_id, 0),
            Self::Zero {
                file_id,
                first_stripe,
                ..
            } => (3, *file_id, *first_stripe),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Body {
    Genesis(Genesis),
    Commit(Vec<Operation>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
    pub pool_id: Uuid,
    pub seq: u64,
    pub tx_id: Uuid,
    pub prev_hash: Hash,
    pub total_len: usize,
    pub op_count: usize,
    kind: u8,
    flags: u8,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub header: Header,
    pub hash: Hash,
    pub body: Body,
}

pub fn digest(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}

fn unsupported(field: &str) -> PoolError {
    PoolError::UnsupportedFormat(format!("v5 {field}"))
}

fn sql(value: u64, minimum: u64) -> Result<u64> {
    if (minimum..=MAX_SQL).contains(&value) {
        Ok(value)
    } else {
        Err(invalid("integer out of range"))
    }
}

pub(super) fn end(start: u64, len: u64) -> Result<u64> {
    sql(
        start
            .checked_add(len)
            .ok_or_else(|| invalid("range overflow"))?,
        0,
    )
}

fn uuid_v4(id: Uuid) -> bool {
    id.get_version() == Some(uuid::Version::Random) && id.get_variant() == uuid::Variant::RFC4122
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| invalid("truncated field"))?;
        self.0 = rest;
        Ok(bytes)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.bytes(N)?.try_into().expect("exact field length"))
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }
    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    fn finish(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(invalid("trailing bytes"))
        }
    }
}

pub fn decode_header(bytes: &[u8]) -> Result<Header> {
    if bytes.len() != HEADER_LEN {
        return Err(invalid("incorrect header length"));
    }
    let mut r = Reader(bytes);
    if &r.array::<8>()? != MAGIC {
        return Err(invalid("incorrect magic"));
    }
    if r.u16()? != 1 {
        return Err(unsupported("schema"));
    }
    let kind = r.u8()?;
    let flags = r.u8()?;
    if kind > 1 || flags > kind {
        return Err(unsupported("record kind or flags"));
    }
    let total_len = r.u32()? as usize;
    let pool_id = Uuid::from_bytes(r.array()?);
    let seq = sql(r.u64()?, u64::from(kind))?;
    let tx_id = Uuid::from_bytes(r.array()?);
    let prev_hash = r.array()?;
    let op_count = r.u32()? as usize;
    let body_len = r.u32()? as usize;
    if !(OVERHEAD..=MAX_RECORD_LEN).contains(&total_len)
        || body_len != total_len - OVERHEAD
        || !uuid_v4(pool_id)
        || !uuid_v4(tx_id)
        || (kind == 0
            && (seq != 0
                || prev_hash != [0; 32]
                || op_count != 0
                || !(48..=1064).contains(&body_len)
                || body_len % 4 != 0))
        || (kind == 1 && (!(1..=MAX_OPS).contains(&op_count) || op_count > body_len / 16))
    {
        return Err(invalid("inconsistent header fields"));
    }
    Ok(Header {
        pool_id,
        seq,
        tx_id,
        prev_hash,
        total_len,
        op_count,
        kind,
        flags,
    })
}

pub(super) fn check_prefix(
    bytes: &[u8],
    pool_id: Uuid,
    seq: u64,
    prev: Hash,
    masked: bool,
) -> Result<()> {
    let kind = u8::from(seq != 0);
    let flags = u8::from(masked && seq != 0);
    let matches = |at: usize, expected: &[u8]| {
        let count = bytes.len().saturating_sub(at).min(expected.len());
        count == 0 || bytes[at..at + count] == expected[..count]
    };
    if !matches(0, MAGIC) {
        return Err(invalid("invalid partial record magic"));
    }
    if !matches(8, &[1, 0])
        || bytes.get(10).is_some_and(|byte| *byte > 1)
        || bytes.get(11).is_some_and(|byte| *byte > 1)
    {
        return Err(unsupported("partial record header"));
    }
    if !matches(10, &[kind, flags]) {
        return Err(invalid("record kind or mask does not match chain"));
    }
    if !matches(16, pool_id.as_bytes())
        || !matches(32, &seq.to_le_bytes())
        || !matches(56, &prev)
        || bytes.get(46).is_some_and(|byte| byte >> 4 != 4)
        || bytes.get(48).is_some_and(|byte| byte >> 6 != 2)
    {
        return Err(invalid("invalid partial record identity"));
    }
    let number = |at: usize| {
        let mut value = [0; 4];
        let count = bytes.len().saturating_sub(at).min(value.len());
        if count != 0 {
            value[..count].copy_from_slice(&bytes[at..at + count]);
        }
        u32::from_le_bytes(value) as usize
    };
    let total = number(12);
    let min_len = if kind == 0 {
        OVERHEAD + 48
    } else {
        OVERHEAD + 16
    };
    let max_len = if kind == 0 {
        OVERHEAD + 1064
    } else {
        MAX_RECORD_LEN
    };
    if total > max_len || (bytes.len() >= 16 && total < min_len) || (kind == 0 && total % 4 != 0) {
        return Err(invalid("invalid partial record length"));
    }
    if bytes.len() >= 16 {
        let body_len = total - OVERHEAD;
        let count = number(88);
        if (kind == 0 && count != 0)
            || (kind == 1
                && (count > MAX_OPS.min(body_len / 16) || (bytes.len() >= 92 && count == 0)))
            || !matches(92, &(body_len as u32).to_le_bytes())
        {
            return Err(invalid("invalid partial record body length or count"));
        }
    }
    Ok(())
}

pub fn decode(bytes: &[u8], mask: Option<PayloadMask>) -> Result<Record> {
    let header = decode_header(
        bytes
            .get(..HEADER_LEN)
            .ok_or_else(|| invalid("truncated header"))?,
    )?;
    if bytes.len() != header.total_len {
        return Err(invalid("incorrect record length"));
    }
    let (stored, hash) = bytes.split_at(bytes.len() - 32);
    let hash: Hash = hash.try_into().expect("exact hash length");
    if digest(stored) != hash {
        return Err(invalid("record hash mismatch"));
    }
    let stored_body = &stored[HEADER_LEN..];
    let body = if header.kind == 0 {
        let mut r = Reader(stored_body);
        let stripe_size = r.u32()?;
        let count = r.u32()?;
        crate::config::validate_v5_geometry(count as usize, stripe_size as usize, RaidMode::Raid5)?;
        let member_ids = (0..count).map(|_| r.u32()).collect::<Result<Vec<_>>>()?;
        let key_hash = r.array()?;
        r.finish()?;
        if !member_ids.iter().copied().eq(0..count)
            || key_hash != mask.map_or([0; 32], |mask| mask.key_hash())
        {
            return Err(invalid("GENESIS members or mask key mismatch"));
        }
        Body::Genesis(Genesis {
            stripe_size,
            member_ids,
            key_hash,
        })
    } else {
        if (header.flags == 1) != mask.is_some() {
            return Err(invalid("record mask does not match manifest"));
        }
        let mut body = stored_body.to_vec();
        if let Some(mask) = mask {
            mask_body(mask, header.seq, header.tx_id, &mut body);
        }
        let mut r = Reader(&body);
        let operations = (0..header.op_count)
            .map(|_| read_op(&mut r))
            .collect::<Result<Vec<_>>>()?;
        r.finish()?;
        if !operations
            .windows(2)
            .all(|ops| ops[0].order_key() < ops[1].order_key())
        {
            return Err(invalid("unsorted or duplicate operations"));
        }
        Body::Commit(operations)
    };
    Ok(Record { header, hash, body })
}

fn mask_body(mask: PayloadMask, seq: u64, tx: Uuid, body: &mut [u8]) {
    let secondary = u64::from_le_bytes(tx.as_bytes()[..8].try_into().expect("UUID length"));
    mask.apply(DOMAIN_COMMIT_V5, seq, secondary, 0, body);
}

fn read_op(r: &mut Reader<'_>) -> Result<Operation> {
    let tag = r.u8()?;
    if r.array::<3>()? != [0; 3] {
        return Err(invalid("operation reserved bytes"));
    }
    let len = r.u32()? as usize;
    let mut r = Reader(r.bytes(len)?);
    let op = match tag {
        1 => {
            let id = sql(r.u64()?, 2)?;
            let parent_id = sql(r.u64()?, 1)?;
            let size = sql(r.u64()?, 0)?;
            let created_ns = r.i64()?;
            let modified_ns = r.i64()?;
            let accessed_ns = r.i64()?;
            let attributes = r.u32()?;
            let kind = match r.u8()? {
                0 => NodeKind::File,
                1 => NodeKind::Directory,
                _ => return Err(unsupported("node kind")),
            };
            if r.u8()? != 0 {
                return Err(unsupported("file tier"));
            }
            let name_len = r.u16()? as usize;
            let name = std::str::from_utf8(r.bytes(name_len)?)
                .map_err(|_| invalid("invalid UTF-8 name"))?;
            if !valid_name(name) {
                return Err(PoolError::InvalidPath);
            }
            Operation::Node(FileEntry {
                id,
                parent_id,
                size,
                created_ns,
                modified_ns,
                accessed_ns,
                attributes,
                kind,
                name: name.to_owned(),
                tier: FileTier::Normal,
                last_write_ns: modified_ns,
                random_writes: 0,
                incompressible: false,
            })
        }
        2 => Operation::Delete(sql(r.u64()?, 2)?),
        3 => {
            let file_id = sql(r.u64()?, 2)?;
            let group_id = sql(r.u64()?, 1)?;
            let parity_member = r.u32()?;
            let count = r.u32()?;
            let parity_offset = sql(r.u64()?, 0)?;
            let parity_frame_hash = r.array()?;
            if !(1..=255).contains(&count) || r.0.len() != count as usize * 96 {
                return Err(invalid("invalid GROUP count or length"));
            }
            let stripes = (0..count)
                .map(|_| read_stripe(&mut r))
                .collect::<Result<Vec<_>>>()?;
            if !stripes
                .windows(2)
                .all(|s| s[0].stripe_idx < s[1].stripe_idx)
            {
                return Err(invalid("unsorted GROUP stripes"));
            }
            Operation::Group(Group {
                file_id,
                group_id,
                parity_member,
                parity_offset,
                parity_frame_hash,
                stripes,
            })
        }
        4 => {
            let file_id = sql(r.u64()?, 2)?;
            let first_stripe = sql(r.u64()?, 0)?;
            let count = sql(r.u64()?, 1)?;
            end(first_stripe, count)?;
            Operation::Zero {
                file_id,
                first_stripe,
                count,
            }
        }
        _ => return Err(unsupported("operation tag")),
    };
    r.finish()?;
    Ok(op)
}

fn read_stripe(r: &mut Reader<'_>) -> Result<Stripe> {
    let stripe_idx = sql(r.u64()?, 0)?;
    let write_gen = sql(r.u64()?, 1)?;
    let member_id = r.u16()?;
    let codec = match r.u8()? {
        0 => StoredCodec::Raw,
        1 => StoredCodec::Lz4,
        2 => StoredCodec::Zstd,
        _ => return Err(unsupported("stripe codec")),
    };
    if r.u8()? != 0 {
        return Err(invalid("stripe reserved byte"));
    }
    let stored_len = r.u32()?;
    let payload_offset = sql(r.u64()?, crate::shard_frame::STRIPE_HEADER_LEN as u64)?;
    if stored_len == 0 {
        return Err(invalid("empty stripe payload"));
    }
    end(payload_offset, u64::from(stored_len))?;
    Ok(Stripe {
        stripe_idx,
        write_gen,
        member_id,
        codec,
        stored_len,
        payload_offset,
        frame_hash: r.array()?,
        plain_hash: r.array()?,
    })
}

pub fn encode_genesis(
    pool: Uuid,
    tx: Uuid,
    stripe_size: u32,
    members: u32,
    mask: Option<PayloadMask>,
) -> Result<Vec<u8>> {
    crate::config::validate_v5_geometry(members as usize, stripe_size as usize, RaidMode::Raid5)?;
    let mut body = Vec::with_capacity(40 + members as usize * 4);
    body.extend(stripe_size.to_le_bytes());
    body.extend(members.to_le_bytes());
    for id in 0..members {
        body.extend(id.to_le_bytes());
    }
    body.extend(mask.map_or([0; 32], |key| key.key_hash()));
    encode(pool, 0, tx, [0; 32], 0, body, mask)
}

pub(super) fn commit_len(ops: &[Operation]) -> Result<usize> {
    if !(1..=MAX_OPS).contains(&ops.len()) {
        return Err(PoolError::BatchTooLarge);
    }
    let mut len = OVERHEAD;
    for op in ops {
        let payload = match op {
            Operation::Node(node) if node.name.len() <= u16::MAX as usize => 56 + node.name.len(),
            Operation::Node(_) => return Err(PoolError::InvalidPath),
            Operation::Delete(_) => 8,
            Operation::Group(group) if group.stripes.len() <= 255 => 64 + 96 * group.stripes.len(),
            Operation::Group(_) => return Err(PoolError::BatchTooLarge),
            Operation::Zero { .. } => 24,
        };
        len += 8 + payload;
        if len > MAX_RECORD_LEN {
            return Err(PoolError::BatchTooLarge);
        }
    }
    Ok(len)
}

pub fn encode_commit(
    pool: Uuid,
    seq: u64,
    tx: Uuid,
    prev: Hash,
    ops: &[Operation],
    mask: Option<PayloadMask>,
) -> Result<Vec<u8>> {
    sql(seq, 1)?;
    let mut body = Vec::with_capacity(commit_len(ops)? - OVERHEAD);
    for op in ops {
        write_op(&mut body, op);
    }
    encode(pool, seq, tx, prev, ops.len() as u32, body, mask)
}

fn encode(
    pool: Uuid,
    seq: u64,
    tx: Uuid,
    prev: Hash,
    count: u32,
    mut body: Vec<u8>,
    mask: Option<PayloadMask>,
) -> Result<Vec<u8>> {
    let kind = u8::from(seq != 0);
    let mut bytes = Vec::with_capacity(OVERHEAD + body.len());
    bytes.extend(MAGIC);
    bytes.extend(1u16.to_le_bytes());
    bytes.extend([kind, u8::from(kind == 1 && mask.is_some())]);
    bytes.extend(((OVERHEAD + body.len()) as u32).to_le_bytes());
    bytes.extend(pool.as_bytes());
    bytes.extend(seq.to_le_bytes());
    bytes.extend(tx.as_bytes());
    bytes.extend(prev);
    bytes.extend(count.to_le_bytes());
    bytes.extend((body.len() as u32).to_le_bytes());
    if let Some(mask) = mask.filter(|_| kind == 1) {
        mask_body(mask, seq, tx, &mut body);
    }
    bytes.extend(body);
    bytes.extend(digest(&bytes));
    decode(&bytes, mask)?;
    Ok(bytes)
}

fn write_op(out: &mut Vec<u8>, op: &Operation) {
    let tag = match op {
        Operation::Node(_) => 1,
        Operation::Delete(_) => 2,
        Operation::Group(_) => 3,
        Operation::Zero { .. } => 4,
    };
    out.extend([tag, 0, 0, 0]);
    let offset = out.len();
    out.extend([0; 4]);
    match op {
        Operation::Node(node) => {
            for value in [node.id, node.parent_id, node.size] {
                out.extend(value.to_le_bytes());
            }
            for value in [node.created_ns, node.modified_ns, node.accessed_ns] {
                out.extend(value.to_le_bytes());
            }
            out.extend(node.attributes.to_le_bytes());
            out.extend([u8::from(node.kind == NodeKind::Directory), node.tier as u8]);
            out.extend((node.name.len() as u16).to_le_bytes());
            out.extend(node.name.as_bytes());
        }
        Operation::Delete(id) => out.extend(id.to_le_bytes()),
        Operation::Group(group) => {
            out.extend(group.file_id.to_le_bytes());
            out.extend(group.group_id.to_le_bytes());
            out.extend(group.parity_member.to_le_bytes());
            out.extend((group.stripes.len() as u32).to_le_bytes());
            out.extend(group.parity_offset.to_le_bytes());
            out.extend(group.parity_frame_hash);
            for s in &group.stripes {
                out.extend(s.stripe_idx.to_le_bytes());
                out.extend(s.write_gen.to_le_bytes());
                out.extend(s.member_id.to_le_bytes());
                out.extend([s.codec as u8, 0]);
                out.extend(s.stored_len.to_le_bytes());
                out.extend(s.payload_offset.to_le_bytes());
                out.extend(s.frame_hash);
                out.extend(s.plain_hash);
            }
        }
        Operation::Zero {
            file_id,
            first_stripe,
            count,
        } => {
            for value in [file_id, first_stripe, count] {
                out.extend(value.to_le_bytes());
            }
        }
    }
    let len = (out.len() - offset - 4) as u32;
    out[offset..offset + 4].copy_from_slice(&len.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool() -> Uuid {
        Uuid::parse_str("00112233-4455-4677-8899-aabbccddeeff").unwrap()
    }
    fn tx() -> Uuid {
        Uuid::parse_str("11223344-5566-4788-99aa-bbccddeeff00").unwrap()
    }

    fn node() -> Operation {
        Operation::Node(FileEntry {
            id: 3,
            parent_id: 1,
            name: "a".into(),
            kind: NodeKind::File,
            size: 4096,
            created_ns: -10,
            modified_ns: -5,
            accessed_ns: 0,
            attributes: 0x20,
            tier: FileTier::Normal,
            last_write_ns: -5,
            random_writes: 0,
            incompressible: false,
        })
    }

    fn group() -> Operation {
        Operation::Group(Group {
            file_id: 3,
            group_id: 1,
            parity_member: 0,
            parity_offset: 0,
            parity_frame_hash: [1; 32],
            stripes: (0..2)
                .map(|idx| Stripe {
                    stripe_idx: idx,
                    write_gen: idx + 1,
                    member_id: idx as u16 + 1,
                    codec: StoredCodec::Raw,
                    stored_len: 4096,
                    payload_offset: 44,
                    frame_hash: [2; 32],
                    plain_hash: [3; 32],
                })
                .collect(),
        })
    }

    #[test]
    fn genesis_matches_independent_180_byte_vector() {
        let expected = concat!(
            "57555035444f4e4501000000b400000000112233445546778899aabbccddeeff",
            "0000000000000000112233445566478899aabbccddeeff00",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "00000000340000000010000003000000000000000100000002000000",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "c9334b3856419abdec4eb4e7d4143b426796c1f7ab2294e04d2923b0e79965cb",
        );
        let expected: Vec<_> = expected
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        assert_eq!(expected.len(), 180);
        assert_eq!(
            encode_genesis(pool(), tx(), 4096, 3, None).unwrap(),
            expected
        );
        let decoded = decode(&expected, None).unwrap();
        assert_eq!(decoded.header.pool_id, pool());
        assert_eq!(decoded.header.tx_id, tx());
        assert_eq!(decoded.header.seq, 0);
        assert_eq!(decoded.header.prev_hash, [0; 32]);
        assert_eq!(
            decoded.body,
            Body::Genesis(Genesis {
                stripe_size: 4096,
                member_ids: vec![0, 1, 2],
                key_hash: [0; 32],
            })
        );
    }

    #[test]
    fn all_operations_round_trip_and_reject_truncation_and_bit_flips() {
        let operations = [
            Operation::Delete(2),
            node(),
            group(),
            Operation::Zero {
                file_id: 3,
                first_stripe: 2,
                count: 90_000_000_000,
            },
        ];
        for (op, len) in operations.iter().zip([144, 193, 392, 160]) {
            assert_eq!(commit_len(std::slice::from_ref(op)).unwrap(), len);
        }
        for mask in [
            None,
            Some(PayloadMask::from_key(std::array::from_fn(|i| i as u8))),
        ] {
            let genesis = encode_genesis(pool(), tx(), 4096, 3, mask).unwrap();
            let commit = encode_commit(pool(), 1, tx(), [7; 32], &operations, mask).unwrap();
            assert_eq!(
                decode(&commit, mask).unwrap().body,
                Body::Commit(operations.to_vec())
            );
            assert!(decode(&genesis, Some(PayloadMask::from_key([31; 32]))).is_err());
            for record in [genesis, commit] {
                for end in 0..record.len() {
                    assert!(decode(&record[..end], mask).is_err());
                }
                let mut damaged = record.clone();
                for position in 0..damaged.len() {
                    for bit in 0..8 {
                        damaged[position] ^= 1 << bit;
                        assert!(decode(&damaged, mask).is_err(), "byte {position} bit {bit}");
                        damaged[position] ^= 1 << bit;
                    }
                }
            }
        }
    }

    #[test]
    fn rejects_rehashed_malformed_fields() {
        let operations = [node(), group()];
        let valid = encode_commit(pool(), 1, tx(), [7; 32], &operations, None).unwrap();
        for (offset, value) in [
            (12, 0),
            (88, 3),
            (HEADER_LEN + 1, 1),
            (HEADER_LEN + 8 + 56, 0xff),
        ] {
            let mut damaged = valid.clone();
            damaged[offset] = value;
            let end = damaged.len() - 32;
            let hash = digest(&damaged[..end]);
            damaged[end..].copy_from_slice(&hash);
            assert!(
                decode(&damaged, None).is_err(),
                "accepted corruption at {offset}"
            );
        }
        let Operation::Group(mut invalid_offset) = group() else {
            unreachable!()
        };
        invalid_offset.stripes[0].payload_offset = u64::MAX;
        assert!(encode_commit(
            pool(),
            1,
            tx(),
            [7; 32],
            &[Operation::Group(invalid_offset)],
            None
        )
        .is_err());
        assert!(encode_commit(pool(), 1, tx(), [7; 32], &[node(), node()], None).is_err());
        assert!(encode_commit(pool(), 1, tx(), [7; 32], &vec![node(); MAX_OPS + 1], None).is_err());
    }

    #[test]
    fn maximal_record_and_one_byte_over_limit() {
        let Operation::Group(mut full) = group() else {
            unreachable!()
        };
        full.stripes = (0..255)
            .map(|idx| Stripe {
                stripe_idx: idx,
                write_gen: idx + 1,
                member_id: idx as u16 + 1,
                codec: StoredCodec::Raw,
                stored_len: 4096,
                payload_offset: 44,
                frame_hash: [1; 32],
                plain_hash: [2; 32],
            })
            .collect();
        let full_len = 72 + 96 * full.stripes.len();
        let mut remaining = MAX_RECORD_LEN - OVERHEAD;
        let mut ops = vec![node()];
        while remaining > full_len + 65 {
            full.group_id = ops.len() as u64;
            ops.push(Operation::Group(full.clone()));
            remaining -= full_len;
        }
        full.group_id = ops.len() as u64;
        full.stripes.truncate((remaining - 72 - 65) / 96);
        remaining -= 72 + 96 * full.stripes.len();
        ops.push(Operation::Group(full));
        let Operation::Node(node) = &mut ops[0] else {
            unreachable!()
        };
        node.name = "a".repeat(remaining - 64);
        let record = encode_commit(pool(), 1, tx(), [1; 32], &ops, None).unwrap();
        assert_eq!(record.len(), MAX_RECORD_LEN);
        assert_eq!(
            decode(&record, None).unwrap().body,
            Body::Commit(ops.clone())
        );
        let Operation::Node(node) = &mut ops[0] else {
            unreachable!()
        };
        node.name.push('b');
        assert!(matches!(commit_len(&ops), Err(PoolError::BatchTooLarge)));
    }
}
