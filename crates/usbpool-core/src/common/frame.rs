use super::model::StripeExtent;
use crate::StoredCodec;
use sha2::{Digest, Sha256};
use std::io;

const POOL_STRIPE_MAGIC: &[u8; 2] = b"U3";

pub(crate) type PoolFingerprint = [u8; 6];

pub(crate) fn pool_fingerprint(pool_id: &str) -> PoolFingerprint {
    Sha256::digest(pool_id.as_bytes())[..6].try_into().unwrap()
}
pub(crate) fn has_stripe_prefix(bytes: &[u8]) -> bool {
    bytes.starts_with(POOL_STRIPE_MAGIC) && bytes.get(8) == Some(&3)
}

const HEADER_CRC16_POLY: u16 = 0x755b;
pub(crate) const STRIPE_HEADER_LEN: usize = 44;
pub(crate) fn encode_pool_stripe_header(
    pool: PoolFingerprint,
    id: u64,
    stripe_idx: u64,
    write_gen: u64,
    codec: StoredCodec,
    masked: bool,
    payload: &[u8],
) -> [u8; STRIPE_HEADER_LEN] {
    let mut bytes = [0; STRIPE_HEADER_LEN];
    bytes[..2].copy_from_slice(POOL_STRIPE_MAGIC);
    bytes[2..8].copy_from_slice(&pool);
    bytes[8] = 3;
    bytes[9] = (codec as u8 & 0x07) | (u8::from(masked) << 3);
    bytes[12..20].copy_from_slice(&id.to_le_bytes());
    bytes[20..28].copy_from_slice(&stripe_idx.to_le_bytes());
    bytes[28..36].copy_from_slice(&write_gen.to_le_bytes());
    bytes[36..40].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes[40..44].copy_from_slice(&crc32(payload).to_le_bytes());
    let checksum = header_crc16(&bytes);
    bytes[10..12].copy_from_slice(&checksum.to_le_bytes());
    bytes
}

fn header_crc16(header: &[u8]) -> u16 {
    // Koopman 0xBAAD in normal form. Omit the checksum field itself.
    let mut crc = 0xffff;
    for &byte in header[..10].iter().chain(&header[12..STRIPE_HEADER_LEN]) {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            let feedback = (crc >> 15).wrapping_neg() & HEADER_CRC16_POLY;
            crc = (crc << 1) ^ feedback;
        }
    }
    crc
}

struct ScannedStripe {
    stripe_idx: u64,
    write_gen: u64,
    stored_len: u32,
    codec: StoredCodec,
    masked: bool,
}

fn decode_stripe_header(bytes: &[u8; STRIPE_HEADER_LEN], id: u64) -> Option<ScannedStripe> {
    let flags = bytes[9];
    if !has_stripe_prefix(bytes)
        || flags & 0xf0 != 0
        || u16::from_le_bytes(field(bytes, 10)) != header_crc16(bytes)
    {
        return None;
    }
    let codec = StoredCodec::try_from(flags & 0x07).ok()?;
    let masked = flags & 0x08 != 0;
    let stored_len = u32::from_le_bytes(field(bytes, 36));
    if u64::from_le_bytes(field(bytes, 12)) != id || codec == StoredCodec::Zero || stored_len == 0 {
        return None;
    }
    Some(ScannedStripe {
        stripe_idx: u64::from_le_bytes(field(bytes, 20)),
        write_gen: u64::from_le_bytes(field(bytes, 28)),
        stored_len,
        codec,
        masked,
    })
}

pub(crate) fn verify_payload(header: &[u8], payload: &[u8]) -> io::Result<()> {
    let checksum = header.get(40..44).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "truncated stripe frame header")
    })?;
    if crc32(payload) != u32::from_le_bytes(checksum.try_into().unwrap()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "stripe CRC32 mismatch",
        ));
    }
    Ok(())
}

pub(crate) fn verify_extent_frame(
    frame: &[u8],
    id: u64,
    idx: u64,
    extent: StripeExtent,
    masked: bool,
) -> io::Result<()> {
    let (header, payload) = frame
        .split_at_checked(STRIPE_HEADER_LEN)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated stripe frame"))?;
    let header = header.try_into().unwrap();
    let decoded = decode_stripe_header(header, id).filter(|header| {
        header.stripe_idx == idx
            && header.codec == extent.codec
            && header.stored_len as usize == extent.stored_len
            && header.masked == masked
    });
    let decoded = decoded
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid stripe frame header"))?;
    check_generation(extent.write_gen, decoded.write_gen)?;
    verify_payload(header, payload)
}

fn check_generation(expected: u64, actual: u64) -> io::Result<()> {
    if actual == 0 || (expected != 0 && expected != actual) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("stripe write generation mismatch (expected {expected}, found {actual})"),
        ));
    }
    Ok(())
}

pub(crate) fn field<const N: usize>(bytes: &[u8], start: usize) -> [u8; N] {
    bytes[start..start + N].try_into().unwrap()
}

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let mut value = i as u32;
        let mut bit = 0;
        while bit < 8 {
            value = (value >> 1) ^ (0xEDB88320 & 0u32.wrapping_sub(value & 1));
            bit += 1;
        }
        table[i] = value;
        i += 1;
    }
    table
}

pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    !crc32_update(!0, bytes)
}

pub(crate) fn crc32_update(crc: u32, bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = crc_table();
    bytes.iter().fold(crc, |crc, &byte| {
        (crc >> 8) ^ TABLE[((crc as u8) ^ byte) as usize]
    })
}
