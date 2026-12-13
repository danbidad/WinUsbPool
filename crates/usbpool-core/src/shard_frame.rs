use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use crate::mask::{PayloadMask, DOMAIN_STRIPE};
use crate::meta::StripeExtent;
use crate::pack::{crc32, crc32_update, field};
use crate::{PoolError, Result, StoredCodec};

const HINT_MAGIC: &[u8; 8] = b"USBSHDR1";
const STRIPE_MAGIC: &[u8; 8] = b"USBSTRP1";
const POOL_STRIPE_MAGIC: &[u8; 2] = b"U3";

pub(crate) type PoolFingerprint = [u8; 6];

pub(crate) fn pool_fingerprint(pool_id: &str) -> PoolFingerprint {
    let mut hash = crate::rebuild::PreservationSha256::new();
    hash.update(pool_id.as_bytes());
    hash.finish()[..6].try_into().unwrap()
}

fn is_stripe_magic(bytes: &[u8]) -> bool {
    bytes.starts_with(STRIPE_MAGIC) || bytes.starts_with(POOL_STRIPE_MAGIC)
}

pub(crate) fn has_stripe_prefix(bytes: &[u8]) -> bool {
    bytes.starts_with(STRIPE_MAGIC)
        || (bytes.starts_with(POOL_STRIPE_MAGIC) && bytes.get(8) == Some(&3))
}

pub(crate) fn check_frame_pool(
    frame: &[u8],
    id: u64,
    expected: PoolFingerprint,
) -> io::Result<()> {
    if let Some(header) = frame.first_chunk::<STRIPE_HEADER_LEN>() {
        if header.starts_with(POOL_STRIPE_MAGIC)
            && header[2..8] != expected
            && decode_stripe_header(header, id, 0).is_some()
        {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "stripe belongs to a different pool"));
        }
    }
    Ok(())
}
const HINT_PREFIX: usize = 38;
pub(crate) const HINT_MIN: usize = HINT_PREFIX + 4;
const HEADER_CRC16_POLY: u16 = 0x755b;
pub(crate) const STRIPE_HEADER_LEN: usize = 44;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct FileHint {
    pub modified_ns: i64,
    pub stripe_size: u32,
    pub path: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ScannedStripe {
    pub stripe_idx: u64,
    pub write_gen: u64,
    pub payload_offset: u64,
    pub stored_len: u32,
    pub codec: StoredCodec,
    pub masked: bool,
    pub header_verified: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CorruptStripe {
    pub stripe_idx: u64,
    pub write_gen: u64,
    pub payload_offset: u64,
    pub stored_len: u32,
    pub truncated: bool,
    pub header_verified: bool,
}

#[derive(Default)]
pub(crate) struct ScannedShard {
    pub hint: Option<FileHint>,
    pub stripes: Vec<ScannedStripe>,
    pub skipped_corrupt: u64,
    pub corrupt_stripes: Vec<CorruptStripe>,
    pub had_unidentified_corrupt: bool,
    pub bytes_read: u64,
    pub read_calls: u64,
}

pub(crate) fn hint_encoded_len(file_id: u64, logical_path: &str) -> usize {
    HINT_MIN + if logical_path.len() > u16::MAX as usize {
        format!("recovered/{file_id:016x}.bin").len()
    } else {
        logical_path.len()
    }
}

pub(crate) fn encode_hint(file_id: u64, hint: &FileHint) -> Result<Vec<u8>> {
    let path_len = u16::try_from(hint.path.len()).map_err(|_| PoolError::InvalidPath)?;
    let len = hint_encoded_len(file_id, &hint.path);
    let mut bytes = Vec::with_capacity(len);
    bytes.extend_from_slice(HINT_MAGIC);
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&0u16.to_le_bytes());
    bytes.extend_from_slice(&(len as u32).to_le_bytes());
    bytes.extend_from_slice(&file_id.to_le_bytes());
    bytes.extend_from_slice(&hint.modified_ns.to_le_bytes());
    bytes.extend_from_slice(&hint.stripe_size.to_le_bytes());
    bytes.extend_from_slice(&path_len.to_le_bytes());
    bytes.extend_from_slice(hint.path.as_bytes());
    bytes.extend_from_slice(&crc32(&bytes).to_le_bytes());
    Ok(bytes)
}

fn decode_hint(bytes: &[u8], id: u64) -> Option<FileHint> {
    let len = bytes.len();
    if len < HINT_MIN
        || &bytes[..8] != HINT_MAGIC
        || u16::from_le_bytes(field(bytes, 8)) != 1
        || u16::from_le_bytes(field(bytes, 10)) != 0
        || u32::from_le_bytes(field(bytes, 12)) as usize != len
        || u64::from_le_bytes(field(bytes, 16)) != id
        || u16::from_le_bytes(field(bytes, 36)) as usize != len - HINT_MIN
        || u32::from_le_bytes(field(bytes, len - 4)) != crc32(&bytes[..len - 4])
    {
        return None;
    }
    Some(FileHint {
        modified_ns: i64::from_le_bytes(field(bytes, 24)),
        stripe_size: u32::from_le_bytes(field(bytes, 32)),
        path: std::str::from_utf8(&bytes[HINT_PREFIX..len - 4])
            .ok()?
            .into(),
    })
}

pub(crate) fn encode_stripe_header(
    id: u64,
    stripe_idx: u64,
    write_gen: u64,
    codec: StoredCodec,
    masked: bool,
    payload: &[u8],
) -> [u8; STRIPE_HEADER_LEN] {
    let mut bytes = [0; STRIPE_HEADER_LEN];
    bytes[..8].copy_from_slice(STRIPE_MAGIC);
    bytes[8] = 2;
    bytes[9] = (codec as u8 & 0x07) | (u8::from(masked) << 3);
    bytes[12..20].copy_from_slice(&id.to_le_bytes());
    bytes[20..28].copy_from_slice(&stripe_idx.to_le_bytes());
    bytes[36..40].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes[40..44].copy_from_slice(&crc32(payload).to_le_bytes());
    set_header_write_gen(&mut bytes, write_gen);
    bytes
}

pub(crate) fn encode_pool_stripe_header(
    pool: PoolFingerprint,
    id: u64,
    stripe_idx: u64,
    write_gen: u64,
    codec: StoredCodec,
    masked: bool,
    payload: &[u8],
) -> [u8; STRIPE_HEADER_LEN] {
    let mut bytes = encode_stripe_header(id, stripe_idx, write_gen, codec, masked, payload);
    bytes[..2].copy_from_slice(POOL_STRIPE_MAGIC);
    bytes[2..8].copy_from_slice(&pool);
    bytes[8] = 3;
    set_header_write_gen(&mut bytes, write_gen);
    bytes
}

#[cfg(test)]
pub(crate) fn encode_stripe_header_v1(
    id: u64,
    stripe_idx: u64,
    write_gen: u64,
    codec: StoredCodec,
    masked: bool,
    payload: &[u8],
) -> [u8; STRIPE_HEADER_LEN] {
    let mut bytes = encode_stripe_header(id, stripe_idx, write_gen, codec, masked, payload);
    bytes[8..12].copy_from_slice(&[1, 0, codec as u8, u8::from(masked)]);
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

pub(crate) fn set_header_write_gen(header: &mut [u8], write_gen: u64) {
    header[28..36].copy_from_slice(&write_gen.to_le_bytes());
    if header.len() >= STRIPE_HEADER_LEN && is_stripe_magic(header) && matches!(header[8], 2 | 3) {
        let checksum = header_crc16(header);
        header[10..12].copy_from_slice(&checksum.to_le_bytes());
    }
}

fn decode_stripe_header(
    bytes: &[u8; STRIPE_HEADER_LEN],
    id: u64,
    payload_offset: u64,
) -> Option<ScannedStripe> {
    let valid_magic = if bytes[8] == 3 {
        bytes.starts_with(POOL_STRIPE_MAGIC)
    } else {
        bytes.starts_with(STRIPE_MAGIC)
    };
    if !valid_magic {
        return None;
    }
    let (codec, masked, header_verified) = match (bytes[8], bytes[9]) {
        (1, 0) if bytes[11] <= 1 => (bytes[10], bytes[11] == 1, false),
        (2 | 3, flags)
            if flags & 0xf0 == 0 && u16::from_le_bytes(field(bytes, 10)) == header_crc16(bytes) =>
        {
            (flags & 0x07, flags & 0x08 != 0, true)
        }
        _ => return None,
    };
    let codec = StoredCodec::try_from(codec).ok()?;
    let stored_len = u32::from_le_bytes(field(bytes, 36));
    if u64::from_le_bytes(field(bytes, 12)) != id || codec == StoredCodec::Zero || stored_len == 0 {
        return None;
    }
    Some(ScannedStripe {
        stripe_idx: u64::from_le_bytes(field(bytes, 20)),
        write_gen: u64::from_le_bytes(field(bytes, 28)),
        payload_offset,
        stored_len,
        codec,
        masked,
        header_verified,
    })
}

fn read_hint_frame(
    reader: &mut impl Read,
    magic: [u8; 8],
    id: u64,
) -> io::Result<Option<(FileHint, Vec<u8>)>> {
    let mut prefix = [0; 16];
    prefix[..8].copy_from_slice(&magic);
    reader.read_exact(&mut prefix[8..])?;
    let len = u32::from_le_bytes(field(&prefix, 12)) as usize;
    if !(HINT_MIN..=HINT_MIN + u16::MAX as usize).contains(&len) {
        return Ok(None);
    }
    let mut bytes = vec![0; len];
    bytes[..16].copy_from_slice(&prefix);
    reader.read_exact(&mut bytes[16..])?;
    Ok(decode_hint(&bytes, id).map(|hint| (hint, bytes)))
}

pub(crate) fn read_hint(source: &mut File, id: u64) -> io::Result<Vec<u8>> {
    source.seek(SeekFrom::Start(0))?;
    let mut magic = [0; 8];
    let result = (|| -> io::Result<_> {
        source.read_exact(&mut magic)?;
        if &magic != HINT_MAGIC {
            return Ok(Vec::new());
        }
        Ok(read_hint_frame(source, magic, id)?.map_or_else(Vec::new, |(_, bytes)| bytes))
    })();
    match result {
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(Vec::new()),
        result => result,
    }
}

pub(crate) fn read_extent_header(
    source: &mut File,
    id: u64,
    idx: u64,
    extent: StripeExtent,
) -> io::Result<Option<[u8; STRIPE_HEADER_LEN]>> {
    let Some(start) = extent.disk_offset.checked_sub(STRIPE_HEADER_LEN as u64) else {
        return if extent.write_gen == 0 {
            Ok(None)
        } else {
            Err(io::Error::new(io::ErrorKind::InvalidData, "missing stripe frame header"))
        };
    };
    source.seek(SeekFrom::Start(start))?;
    let mut bytes = [0; STRIPE_HEADER_LEN];
    source.read_exact(&mut bytes)?;
    let header = decode_stripe_header(&bytes, id, extent.disk_offset)
        .filter(|header| {
            header.stripe_idx == idx
                && header.codec == extent.codec
                && header.stored_len as usize == extent.stored_len
        })
        .map(|header| check_generation(extent.write_gen, header.write_gen))
        .transpose()?;
    if header.is_none() && extent.write_gen != 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid stripe frame header"));
    }
    Ok(header.map(|()| bytes))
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
    let decoded = decode_stripe_header(header, id, extent.disk_offset).filter(|header| {
        header.stripe_idx == idx
            && header.codec == extent.codec
            && header.stored_len as usize == extent.stored_len
            && header.masked == masked
    });
    let decoded = decoded.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid stripe frame header"))?;
    check_generation(extent.write_gen, decoded.write_gen)?;
    verify_payload(header, payload)
}

pub(crate) fn header_write_gen(header: &[u8]) -> u64 {
    u64::from_le_bytes(field(header, 28))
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

#[derive(Default)]
pub(crate) struct CountedReader<T> {
    pub inner: T,
    pub bytes_read: u64,
    pub read_calls: u64,
}

impl<T: Read> Read for CountedReader<T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.read_calls += 1;
        let count = self.inner.read(buf)?;
        self.bytes_read += count as u64;
        Ok(count)
    }
}

impl<T: Seek> Seek for CountedReader<T> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.inner.seek(position)
    }
}

struct ScanReader {
    source: BufReader<CountedReader<File>>,
    position: u64,
}

impl Read for ScanReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let count = self.source.read(buf)?;
        self.position += count as u64;
        Ok(count)
    }
}

impl ScanReader {
    fn seek_to(&mut self, offset: u64) -> io::Result<()> {
        // Keep the existing buffered data when the next frame is in it.
        self.source
            .seek_relative(offset as i64 - self.position as i64)?;
        self.position = offset;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn scan_shard_file(path: &Path, expected_file_id: u64) -> Result<ScannedShard> {
    scan_shard_file_inner(path, expected_file_id, 4096, ScanValidation::CrcOnly, None)
}

pub(crate) fn scan_shard_file_with_config(
    path: &Path,
    expected_file_id: u64,
    stripe_size: usize,
    mask: Option<PayloadMask>,
    pool: Option<PoolFingerprint>,
) -> Result<ScannedShard> {
    scan_shard_file_inner(
        path,
        expected_file_id,
        stripe_size,
        ScanValidation::Full(mask),
        pool,
    )
}

enum ScanValidation {
    Full(Option<PayloadMask>),
    // Maintenance's test-only frame inventory does not have the pool mask.
    #[cfg(test)]
    CrcOnly,
}

fn scan_shard_file_inner(
    path: &Path,
    expected_file_id: u64,
    stripe_size: usize,
    validation: ScanValidation,
    pool: Option<PoolFingerprint>,
) -> Result<ScannedShard> {
    let (expected_masked, full_mask) = match validation {
        ScanValidation::Full(mask) => (Some(mask.is_some()), Some(mask)),
        #[cfg(test)]
        ScanValidation::CrcOnly => (None, None),
    };
    let file = File::open(path)?;
    let end = file.metadata()?.len();
    let mut reader = ScanReader {
        source: BufReader::with_capacity(
            64 * 1024,
            CountedReader {
                inner: file,
                bytes_read: 0,
                read_calls: 0,
            },
        ),
        position: 0,
    };
    let mut scanned = ScannedShard::default();
    let mut offset = 0;
    let mut raw = [0; 64 * 1024];
    let mut payload = Vec::new();
    let mut plain = Vec::new();
    if end >= 8 {
        let mut magic = [0; 8];
        reader.read_exact(&mut magic)?;
        if &magic == HINT_MAGIC {
            match read_hint_frame(&mut reader, magic, expected_file_id) {
                Ok(Some((hint, bytes))) if hint.stripe_size as usize == stripe_size => {
                    scanned.hint = Some(hint);
                    offset = bytes.len() as u64;
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    let mut foreign_frame = false;
    let mut read_candidate = |reader: &mut ScanReader, offset| -> io::Result<_> {
        let payload_offset = offset + STRIPE_HEADER_LEN as u64;
        if payload_offset > end {
            return Ok(None);
        }
        reader.seek_to(offset)?;
        let mut header = [0; STRIPE_HEADER_LEN];
        reader.read_exact(&mut header)?;
        let Some(mut stripe) =
            decode_stripe_header(&header, expected_file_id, payload_offset).filter(|stripe| {
                let len = stripe.stored_len as usize;
                let valid_len = if stripe.codec == StoredCodec::Raw {
                    len == stripe_size
                } else {
                    len < stripe_size
                };
                valid_len
                    && expected_masked.is_none_or(|masked| stripe.masked == masked)
                    && (1..i64::MAX as u64).contains(&stripe.write_gen)
                    && stripe.stripe_idx < i64::MAX as u64 / stripe_size as u64
            })
        else {
            return Ok(None);
        };
        let truncated = u64::from(stripe.stored_len) > end - payload_offset;
        if pool.is_some_and(|tag| check_frame_pool(&header, expected_file_id, tag).is_err()) {
            foreign_frame = true;
            stripe.header_verified = false;
            return Ok(Some((stripe, truncated, false)));
        }
        let mut matches = false;
        if !truncated && stripe.codec == StoredCodec::Raw {
            let mut remaining = stripe.stored_len as usize;
            let mut crc = !0;
            while remaining != 0 {
                let count = remaining.min(raw.len());
                reader.read_exact(&mut raw[..count])?;
                crc = crc32_update(crc, &raw[..count]);
                remaining -= count;
            }
            matches = !crc == u32::from_le_bytes(field(&header, 40));
        } else if !truncated {
            payload.resize(stripe.stored_len as usize, 0);
            reader.read_exact(&mut payload)?;
            matches = verify_payload(&header, &payload).is_ok();
            if let Some(mask) = full_mask.filter(|_| matches) {
                if let Some(mask) = mask {
                    mask.apply(
                        DOMAIN_STRIPE,
                        expected_file_id,
                        stripe.stripe_idx,
                        0,
                        &mut payload,
                    );
                }
                plain.resize(stripe_size, 0);
                matches = crate::compress::decompress_stripe(
                    stripe.codec,
                    &payload,
                    stripe_size,
                    &mut plain,
                )
                .is_ok();
            }
        }
        Ok(Some((stripe, truncated, matches)))
    };

    while offset < end {
        let mut identified = false;
        if let Some((stripe, truncated, valid)) = read_candidate(&mut reader, offset)? {
            if valid {
                scanned.stripes.push(stripe);
            } else {
                scanned.skipped_corrupt += 1;
                scanned.corrupt_stripes.push(CorruptStripe {
                    stripe_idx: stripe.stripe_idx,
                    write_gen: stripe.write_gen,
                    payload_offset: stripe.payload_offset,
                    stored_len: stripe.stored_len,
                    truncated,
                    header_verified: stripe.header_verified,
                });
            }
            if truncated {
                break;
            }
            let next_offset = stripe.payload_offset + u64::from(stripe.stored_len);
            if valid || next_offset == end {
                offset = next_offset;
                continue;
            }
            // A length bit flip can still leave a compressed length within bounds.
            // If the predicted boundary has no frame signature, search from the
            // damaged header so a slightly overlong length cannot skip the next frame.
            let mut magic = [0; 8];
            if end - next_offset >= magic.len() as u64 {
                reader.seek_to(next_offset)?;
                reader.read_exact(&mut magic)?;
            }
            if is_stripe_magic(&magic) {
                offset = next_offset;
                continue;
            }
            identified = true;
        }

        if !identified {
            scanned.skipped_corrupt += 1;
        }
        scanned.had_unidentified_corrupt = true;
        let limit = end.min(offset.saturating_add((4 * stripe_size as u64).max(4 * 1024 * 1024)));
        let mut start = offset + 1;
        let mut search = [0; 8192];
        let mut next = None;
        while limit.saturating_sub(start) >= STRIPE_MAGIC.len() as u64 {
            let count = (limit - start).min(search.len() as u64) as usize;
            reader.seek_to(start)?;
            reader.read_exact(&mut search[..count])?;
            for (idx, bytes) in search[..count].windows(STRIPE_MAGIC.len()).enumerate() {
                if is_stripe_magic(bytes) {
                    if let Some((stripe, false, true)) =
                        read_candidate(&mut reader, start + idx as u64)?
                    {
                        next = Some(stripe);
                        break;
                    }
                }
            }
            if next.is_some() {
                break;
            }
            start += (count + 1 - STRIPE_MAGIC.len()) as u64;
        }
        let Some(stripe) = next else { break };
        scanned.stripes.push(stripe);
        offset = stripe.payload_offset + u64::from(stripe.stored_len);
    }
    if foreign_frame && scanned.stripes.is_empty() {
        scanned.hint = None;
    }
    scanned.bytes_read = reader.source.get_ref().bytes_read;
    scanned.read_calls = reader.source.get_ref().read_calls;
    Ok(scanned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn frames_round_trip_with_payload_offsets_and_mask_flag() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.shd");
        let hint = FileHint {
            modified_ns: -5,
            stripe_size: 4096,
            path: "dir/?.bin".into(),
        };
        let mut bytes = encode_hint(42, &hint).unwrap();
        assert_eq!(&bytes[..8], b"USBSHDR1");
        assert_eq!(bytes.len(), HINT_MIN + hint.path.len());
        let offset = (bytes.len() + STRIPE_HEADER_LEN) as u64;
        let mask = PayloadMask::from_hex(&"01".repeat(32)).unwrap();
        let mut payload = lz4_flex::block::compress(&[0x9f; 4096]);
        mask.apply(DOMAIN_STRIPE, 42, 4, 0, &mut payload);
        let header = encode_stripe_header(42, 4, 13, StoredCodec::Lz4, true, &payload);
        assert_eq!(&header[..8], b"USBSTRP1");
        assert_eq!(header.len(), 44);
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&payload);
        fs::write(&path, &bytes).unwrap();
        let scan = scan_shard_file_with_config(&path, 42, 4096, Some(mask), None).unwrap();
        assert_eq!(scan.hint, Some(hint));
        assert_eq!(scan.skipped_corrupt, 0);
        assert_eq!(
            scan.stripes,
            [ScannedStripe {
                stripe_idx: 4,
                write_gen: 13,
                payload_offset: offset,
                stored_len: payload.len() as u32,
                codec: StoredCodec::Lz4,
                masked: true,
                header_verified: true,
            }]
        );
        assert_eq!(&bytes[offset as usize..], &payload);
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn rejects_every_single_bit_error_in_a_v2_header() {
        let payload = [0x52; 4096];
        let header = encode_stripe_header(7, 3, 1, StoredCodec::Raw, false, &payload);
        let extent = StripeExtent {
            write_gen: 0,
            disk_idx: 0,
            disk_offset: STRIPE_HEADER_LEN as u64,
            stored_len: payload.len(),
            codec: StoredCodec::Raw,
        };
        let mut frame = [&header[..], &payload].concat();
        verify_extent_frame(&frame, 7, 3, extent, false).unwrap();
        for byte in 0..STRIPE_HEADER_LEN {
            for bit in 0..8 {
                frame[byte] ^= 1 << bit;
                assert_eq!(
                    verify_extent_frame(&frame, 7, 3, extent, false)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidData,
                    "byte {byte}, bit {bit}"
                );
                frame[byte] ^= 1 << bit;
            }
        }
    }

    #[test]
    fn generation_update_preserves_v1_and_refreshes_v2_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.shd");
        let payload = [0x69; 4096];
        let extent = StripeExtent {
            write_gen: 0,
            disk_idx: 0,
            disk_offset: STRIPE_HEADER_LEN as u64,
            stored_len: payload.len(),
            codec: StoredCodec::Raw,
        };
        for (mut header, verified) in [
            (
                encode_stripe_header(7, 3, 1, StoredCodec::Raw, false, &payload),
                true,
            ),
            (
                encode_stripe_header_v1(7, 3, 1, StoredCodec::Raw, false, &payload),
                false,
            ),
        ] {
            let original_fields = [header[10], header[11]];
            set_header_write_gen(&mut header, 64);
            assert_eq!(header[10..12] != original_fields, verified);
            let frame = [&header[..], &payload].concat();
            verify_extent_frame(&frame, 7, 3, extent, false).unwrap();
            fs::write(&path, frame).unwrap();
            let scan = scan_shard_file(&path, 7).unwrap();
            assert_eq!(scan.skipped_corrupt, 0);
            assert_eq!(scan.stripes.len(), 1);
            assert_eq!(scan.stripes[0].write_gen, 64);
            assert_eq!(scan.stripes[0].header_verified, verified);
        }
    }

    #[test]
    fn resynchronizes_after_unidentified_damage_and_tracks_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.shd");
        let payload = zstd::bulk::compress(&[0x69; 4096], 1).unwrap();
        let mut valid = encode_stripe_header(7, 0, 1, StoredCodec::Zstd, false, &payload).to_vec();
        valid.extend_from_slice(&payload);
        let mut bad_hint = encode_hint(
            7,
            &FileHint {
                modified_ns: 0,
                stripe_size: 4096,
                path: "file".into(),
            },
        )
        .unwrap();
        bad_hint[HINT_PREFIX] ^= 1;
        let corrupt_payload = {
            let mut bytes = valid.clone();
            bytes[STRIPE_HEADER_LEN] ^= 1;
            bytes
        };
        for (bytes, recovered) in [
            ([vec![0; 4096], valid.clone()].concat(), 1),
            ([bad_hint, valid.clone()].concat(), 1),
            ([valid.clone(), corrupt_payload, valid.clone()].concat(), 2),
            (
                [valid.clone(), valid[..valid.len() - 1].to_vec()].concat(),
                1,
            ),
        ] {
            fs::write(&path, bytes).unwrap();
            let scan = scan_shard_file_with_config(&path, 7, 4096, None, None).unwrap();
            assert_eq!(scan.skipped_corrupt, 1);
            assert_eq!(scan.stripes.len(), recovered);
        }
        let scan = scan_shard_file_with_config(&path, 7, 4096, None, None).unwrap();
        assert_eq!(scan.corrupt_stripes.len(), 1);
        assert!(scan.corrupt_stripes[0].header_verified);
        assert!(scan.corrupt_stripes[0].truncated);
        assert!(!scan.had_unidentified_corrupt);
    }

    #[test]
    fn rejects_invalid_lengths_and_fake_signatures_during_resync() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.shd");
        let payload = [0x12; 4096];
        let mut bad = encode_stripe_header(7, 0, 1, StoredCodec::Raw, false, &payload);
        bad[36..40].copy_from_slice(&4097u32.to_le_bytes());
        let fake = encode_stripe_header(7, 9, 2, StoredCodec::Zstd, false, b"right");
        let valid = encode_stripe_header(7, 2, 3, StoredCodec::Raw, false, &payload);
        fs::write(
            &path,
            [&bad[..], &fake, b"wrong", &valid, &payload].concat(),
        )
        .unwrap();
        let scan = scan_shard_file_with_config(&path, 7, 4096, None, None).unwrap();
        assert_eq!(scan.skipped_corrupt, 1);
        assert!(scan.had_unidentified_corrupt);
        assert!(scan.corrupt_stripes.is_empty());
        assert_eq!(scan.stripes.len(), 1);
        assert_eq!(scan.stripes[0].stripe_idx, 2);
    }

    #[test]
    fn hint_encoded_len_uses_utf8_byte_length_and_recovery_path() {
        let id = 42;
        let max_path = "a".repeat(u16::MAX as usize);
        let oversized = format!("{max_path}a");
        let recovered = format!("recovered/{id:016x}.bin");
        for (logical, stored) in [
            ("dir/한글.bin", "dir/한글.bin"),
            (max_path.as_str(), max_path.as_str()),
            (oversized.as_str(), recovered.as_str()),
        ] {
            let hint = FileHint { modified_ns: 0, stripe_size: 4096, path: stored.into() };
            assert_eq!(hint_encoded_len(id, logical), encode_hint(id, &hint).unwrap().len());
        }
    }
}
