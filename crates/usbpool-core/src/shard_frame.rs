use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use crate::meta::StripeExtent;
use crate::pack::{crc32, crc32_update, field};
use crate::{PoolError, Result, StoredCodec};

const HINT_MAGIC: &[u8; 8] = b"USBSHDR1";
const STRIPE_MAGIC: &[u8; 8] = b"USBSTRP1";
const HINT_PREFIX: usize = 38;
const HINT_MIN: usize = HINT_PREFIX + 4;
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
}

#[derive(Default)]
pub(crate) struct ScannedShard {
    pub hint: Option<FileHint>,
    pub stripes: Vec<ScannedStripe>,
    pub skipped_corrupt: u64,
}

pub(crate) fn encode_hint(file_id: u64, hint: &FileHint) -> Result<Vec<u8>> {
    let path_len = u16::try_from(hint.path.len()).map_err(|_| PoolError::InvalidPath)?;
    let len = HINT_MIN + usize::from(path_len);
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
    bytes[8..10].copy_from_slice(&1u16.to_le_bytes());
    bytes[10] = codec as u8;
    bytes[11] = u8::from(masked);
    bytes[12..20].copy_from_slice(&id.to_le_bytes());
    bytes[20..28].copy_from_slice(&stripe_idx.to_le_bytes());
    set_header_write_gen(&mut bytes, write_gen);
    bytes[36..40].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes[40..44].copy_from_slice(&crc32(payload).to_le_bytes());
    bytes
}

pub(crate) fn set_header_write_gen(header: &mut [u8], write_gen: u64) {
    header[28..36].copy_from_slice(&write_gen.to_le_bytes());
}

fn decode_stripe_header(
    bytes: &[u8; STRIPE_HEADER_LEN],
    id: u64,
    payload_offset: u64,
) -> Option<ScannedStripe> {
    let codec = StoredCodec::try_from(bytes[10]).ok()?;
    let stored_len = u32::from_le_bytes(field(bytes, 36));
    if &bytes[..8] != STRIPE_MAGIC
        || u16::from_le_bytes(field(bytes, 8)) != 1
        || bytes[11] > 1
        || u64::from_le_bytes(field(bytes, 12)) != id
        || codec == StoredCodec::Zero
        || stored_len == 0
    {
        return None;
    }
    Some(ScannedStripe {
        stripe_idx: u64::from_le_bytes(field(bytes, 20)),
        write_gen: u64::from_le_bytes(field(bytes, 28)),
        payload_offset,
        stored_len,
        codec,
        masked: bytes[11] == 1,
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
        return Ok(None);
    };
    source.seek(SeekFrom::Start(start))?;
    let mut bytes = [0; STRIPE_HEADER_LEN];
    source.read_exact(&mut bytes)?;
    Ok(decode_stripe_header(&bytes, id, extent.disk_offset)
        .filter(|header| {
            header.stripe_idx == idx
                && header.codec == extent.codec
                && header.stored_len as usize == extent.stored_len
        })
        .map(|_| bytes))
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
    let (header, payload) = frame.split_at_checked(STRIPE_HEADER_LEN).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "truncated stripe frame")
    })?;
    let header = header.try_into().unwrap();
    let valid = decode_stripe_header(header, id, extent.disk_offset).is_some_and(|header| {
        header.stripe_idx == idx
            && header.codec == extent.codec
            && header.stored_len as usize == extent.stored_len
            && header.masked == masked
            && header.write_gen != 0
    });
    if !valid {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid stripe frame header"));
    }
    verify_payload(header, payload)
}

pub(crate) fn scan_shard_file(path: &Path, expected_file_id: u64) -> Result<ScannedShard> {
    let file = File::open(path)?;
    let end = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let mut scanned = ScannedShard::default();
    let mut offset = 0;
    let mut buffer = [0; 64 * 1024];
    while offset < end {
        let frame = (|| -> io::Result<bool> {
            let mut magic = [0; 8];
            reader.read_exact(&mut magic)?;
            if &magic == HINT_MAGIC && offset == 0 {
                let Some((hint, bytes)) = read_hint_frame(&mut reader, magic, expected_file_id)?
                else {
                    return Ok(false);
                };
                scanned.hint = Some(hint);
                offset += bytes.len() as u64;
                return Ok(true);
            }
            if &magic != STRIPE_MAGIC {
                return Ok(false);
            }
            let mut header = [0; STRIPE_HEADER_LEN];
            header[..8].copy_from_slice(&magic);
            reader.read_exact(&mut header[8..])?;
            let payload_offset = offset + STRIPE_HEADER_LEN as u64;
            let Some(stripe) = decode_stripe_header(&header, expected_file_id, payload_offset)
            else {
                return Ok(false);
            };
            let mut remaining = stripe.stored_len as usize;
            if remaining as u64 > end - payload_offset {
                return Ok(false);
            }
            let mut crc = !0;
            while remaining != 0 {
                let count = remaining.min(buffer.len());
                reader.read_exact(&mut buffer[..count])?;
                crc = crc32_update(crc, &buffer[..count]);
                remaining -= count;
            }
            if !crc != u32::from_le_bytes(field(&header, 40)) {
                return Ok(false);
            }
            scanned.stripes.push(stripe);
            offset = payload_offset + u64::from(stripe.stored_len);
            Ok(true)
        })();
        match frame {
            Ok(true) => {}
            Ok(false) => {
                scanned.skipped_corrupt += 1;
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                scanned.skipped_corrupt += 1;
                break;
            }
            Err(error) => return Err(error.into()),
        }
    }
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
        let payload = [0x9f; 25];
        let header = encode_stripe_header(42, 4, 13, StoredCodec::Lz4, true, &payload);
        assert_eq!(&header[..8], b"USBSTRP1");
        assert_eq!(header.len(), 44);
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&payload);
        fs::write(&path, &bytes).unwrap();
        let scan = scan_shard_file(&path, 42).unwrap();
        assert_eq!(scan.hint, Some(hint));
        assert_eq!(scan.skipped_corrupt, 0);
        assert_eq!(
            scan.stripes,
            [ScannedStripe {
                stripe_idx: 4,
                write_gen: 13,
                payload_offset: offset,
                stored_len: 25,
                codec: StoredCodec::Lz4,
                masked: true,
            }]
        );
        assert_eq!(&bytes[offset as usize..], &payload);
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn stops_on_legacy_corrupt_or_truncated_frames() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.shd");
        let payload = [0x69; 15];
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
            ([vec![0; 4096], valid.clone()].concat(), 0),
            ([bad_hint, valid.clone()].concat(), 0),
            ([valid.clone(), corrupt_payload, valid.clone()].concat(), 1),
            (
                [valid.clone(), valid[..valid.len() - 1].to_vec()].concat(),
                1,
            ),
        ] {
            fs::write(&path, bytes).unwrap();
            let scan = scan_shard_file(&path, 7).unwrap();
            assert_eq!(scan.skipped_corrupt, 1);
            assert_eq!(scan.stripes.len(), recovered);
        }
    }
}
