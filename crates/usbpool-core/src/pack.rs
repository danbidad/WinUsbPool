use std::path::{Path, PathBuf};
use std::sync::Arc;

use lru::LruCache;

use crate::compress::{self, StoredCodec};
use crate::mask::{PayloadMask, DOMAIN_PACK};
use crate::meta::{SmallPackEntry, SmallPackRecord};
use crate::{CompressionCodec, PoolError, Result};

const MAGIC: &[u8; 8] = b"USBPACK1";
// Includes the final four-byte reserved field.
pub(crate) const HEADER_LEN: usize = 36;
const V1_ENTRY_LEN: usize = 34;
const ENTRY_LEN: usize = 42;
pub(crate) const TOC_HEADER_LEN: usize = 10;
const SMALL_PACK_READ_CACHE_BYTES: usize = 64 * 1024 * 1024;

pub fn pack_path(root: &Path, pack_id: u64) -> PathBuf {
    root.join("packs")
        .join(format!("{:02x}", pack_id & 0xff))
        .join(format!("{pack_id:016x}.pak"))
}

#[derive(Debug, Eq, PartialEq)]
pub struct TocEntry<'a> {
    pub file_id: u64,
    pub write_gen: u64,
    pub modified_ns: i64,
    pub file_offset: u64,
    pub data_offset: usize,
    pub data_len: usize,
    pub path: &'a str,
}

#[derive(Debug)]
pub(crate) struct PackTocIndex {
    // parse_toc validates strictly increasing data offsets.
    entries: Vec<PackTocEntry>,
    has_file_offset: bool,
}

#[derive(Debug)]
pub(crate) struct PackTocEntry {
    file_id: u64,
    write_gen: u64,
    file_offset: u64,
    pub offset_in_pack: usize,
    pub len: usize,
    pub path: Box<str>,
}

impl PackTocIndex {
    pub fn totals(&self) -> (u64, u64) {
        (self.entries.len() as u64, self.entries.iter().map(|entry| entry.len as u64).sum())
    }
}

#[derive(Debug)]
pub(crate) struct DecodedPack {
    pub raw: Arc<Vec<u8>>,
    pub toc: PackTocIndex,
    cache_size: usize,
}

impl DecodedPack {
    pub fn new(raw: Arc<Vec<u8>>) -> Result<Self> {
        let toc = PackTocIndex {
            entries: parse_toc(&raw)?
                .into_iter()
                .map(|entry| PackTocEntry {
                    file_id: entry.file_id,
                    write_gen: entry.write_gen,
                    file_offset: entry.file_offset,
                    offset_in_pack: entry.data_offset,
                    len: entry.data_len,
                    path: entry.path.into(),
                })
                .collect(),
            has_file_offset: field::<4>(&raw, 0) == u32::MAX.to_le_bytes(),
        };
        let cache_size = raw.capacity()
            + toc.entries.capacity() * std::mem::size_of::<PackTocEntry>()
            + toc.entries.iter().map(|entry| entry.path.len()).sum::<usize>();
        Ok(Self { raw, toc, cache_size })
    }
}

pub(crate) fn verify_pack_entry(
    toc: &PackTocIndex,
    entry: SmallPackEntry,
) -> Result<&PackTocEntry> {
    toc.entries
        .binary_search_by_key(&entry.offset_in_pack, |item| item.offset_in_pack)
        .ok()
        .map(|index| &toc.entries[index])
        .filter(|item| {
            item.file_id == entry.file_id
                && item.write_gen == entry.write_gen
                && item.len == entry.len
                && (!toc.has_file_offset || item.file_offset == entry.file_offset)
        })
        .ok_or_else(|| invalid(&format!(
            "pack {} TOC does not match the active entry for file {}", entry.pack_id, entry.file_id
        )))
}

pub(crate) struct PackFile {
    pub file_id: u64,
    pub write_gen: u64,
    pub modified_ns: i64,
    pub file_offset: u64,
    pub path: String,
    pub data: Vec<u8>,
}

impl PackFile {
    pub fn raw_len(&self) -> usize {
        ENTRY_LEN + self.path.len() + self.data.len()
    }
}

pub(crate) struct EncodedPack {
    pub bytes: Vec<u8>,
    pub raw: Arc<Vec<u8>>,
    pub raw_len: usize,
    pub codec: StoredCodec,
    pub offsets: Vec<usize>,
}

pub(crate) fn encode(
    pack_id: u64,
    files: &[PackFile],
    codec: CompressionCodec,
    level: i32,
    mask: Option<&PayloadMask>,
) -> Result<EncodedPack> {
    let toc_len = files.iter().try_fold(TOC_HEADER_LEN, |len, file| {
        if file.path.len() > u16::MAX as usize || file.data.is_empty() {
            return Err(invalid("entry length"));
        }
        len.checked_add(ENTRY_LEN + file.path.len())
            .ok_or_else(|| invalid("TOC length"))
    })?;
    let to_u32 = |n: usize| u32::try_from(n).map_err(|_| invalid("length overflow"));
    let mut offsets = Vec::with_capacity(files.len());
    let mut raw_len = toc_len;
    for file in files {
        offsets.push(raw_len);
        raw_len = raw_len
            .checked_add(file.data.len())
            .ok_or_else(|| invalid("raw length"))?;
    }
    let raw_size = to_u32(raw_len)?;
    let mut raw = Vec::with_capacity(raw_len);
    raw.extend_from_slice(&u32::MAX.to_le_bytes());
    raw.extend_from_slice(&2u16.to_le_bytes());
    raw.extend_from_slice(&to_u32(files.len())?.to_le_bytes());
    for (file, &offset) in files.iter().zip(&offsets) {
        raw.extend_from_slice(&file.file_id.to_le_bytes());
        raw.extend_from_slice(&file.write_gen.to_le_bytes());
        raw.extend_from_slice(&file.modified_ns.to_le_bytes());
        raw.extend_from_slice(&file.file_offset.to_le_bytes());
        raw.extend_from_slice(&to_u32(offset)?.to_le_bytes());
        raw.extend_from_slice(&to_u32(file.data.len())?.to_le_bytes());
        raw.extend_from_slice(&(file.path.len() as u16).to_le_bytes());
        raw.extend_from_slice(file.path.as_bytes());
    }
    for file in files {
        raw.extend_from_slice(&file.data);
    }
    let (mut codec, payload) = compress::encode(&raw, codec, level, false, &mut 0)?;
    let payload = if codec == StoredCodec::Zero {
        codec = StoredCodec::Raw;
        raw.as_slice()
    } else {
        &payload
    };
    let mut bytes = Vec::with_capacity(HEADER_LEN + payload.len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&2u16.to_le_bytes());
    bytes.push(codec as u8);
    bytes.push(u8::from(mask.is_some()));
    bytes.extend_from_slice(&raw_size.to_le_bytes());
    bytes.extend_from_slice(&to_u32(payload.len())?.to_le_bytes());
    bytes.extend_from_slice(&crc32(payload).to_le_bytes());
    bytes.extend_from_slice(&pack_id.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(payload);
    if let Some(mask) = mask {
        mask.apply(DOMAIN_PACK, pack_id, 0, 0, &mut bytes[HEADER_LEN..]);
    }
    Ok(EncodedPack {
        bytes,
        raw: Arc::new(raw),
        raw_len,
        codec,
        offsets,
    })
}

pub fn decode(
    mut bytes: Vec<u8>,
    pack_id: u64,
    mask: Option<&PayloadMask>,
) -> Result<Arc<Vec<u8>>> {
    let header = bytes
        .get(..HEADER_LEN)
        .ok_or_else(|| invalid("short header"))?;
    if &header[..8] != MAGIC
        || !matches!(u16::from_le_bytes(field(header, 8)), 1 | 2)
        || u64::from_le_bytes(field(header, 24)) != pack_id
        || header[11] > 1
        || u32::from_le_bytes(field(header, 32)) != 0
    {
        return Err(invalid("header"));
    }
    let codec = StoredCodec::try_from(header[10]).map_err(|_| invalid("codec"))?;
    let masked = header[11] == 1;
    let raw_len = u32::from_le_bytes(field(header, 12)) as usize;
    let stored_len = u32::from_le_bytes(field(header, 16)) as usize;
    let expected_crc = u32::from_le_bytes(field(header, 20));
    if raw_len < 4
        || stored_len != bytes.len() - HEADER_LEN
        || match codec {
            StoredCodec::Raw => raw_len != stored_len,
            StoredCodec::Lz4 | StoredCodec::Zstd => stored_len == 0 || stored_len >= raw_len,
            StoredCodec::Zero => true,
        }
    {
        return Err(invalid("payload length or codec"));
    }
    let payload = &mut bytes[HEADER_LEN..];
    if masked {
        let mask = mask.ok_or_else(|| invalid("missing payload mask"))?;
        mask.apply(DOMAIN_PACK, pack_id, 0, 0, payload);
    }
    if crc32(payload) != expected_crc {
        return Err(invalid("CRC32 mismatch"));
    }
    // Bound speculative allocation even if a damaged header advertises a huge size.
    let raw = match codec {
        StoredCodec::Raw => bytes.split_off(HEADER_LEN),
        StoredCodec::Lz4 => {
            // An LZ4 length extension byte can contribute at most 255 decoded bytes.
            if raw_len > stored_len.saturating_mul(255) {
                return Err(invalid("invalid LZ4 length"));
            }
            lz4_flex::block::decompress(payload, raw_len).map_err(|_| invalid("LZ4 payload"))?
        }
        StoredCodec::Zstd => {
            use std::io::Read;
            let mut data = Vec::new();
            zstd::stream::read::Decoder::new(&payload[..])?
                .take(raw_len as u64 + 1)
                .read_to_end(&mut data)?;
            data
        }
        StoredCodec::Zero => unreachable!(),
    };
    if raw.len() != raw_len {
        return Err(invalid("decoded length"));
    }
    Ok(Arc::new(raw))
}

pub(crate) fn verify_pack_bytes(
    record: SmallPackRecord,
    bytes: Vec<u8>,
    mask: Option<&PayloadMask>,
) -> Result<DecodedPack> {
    if bytes.len() as u64 != record.physical_len() || bytes.get(10) != Some(&(record.codec as u8)) {
        return Err(invalid("indexed physical length or codec"));
    }
    let raw = decode(bytes, record.pack_id, mask)?;
    if raw.len() != record.raw_len {
        return Err(invalid("indexed raw length"));
    }
    DecodedPack::new(raw)
}

pub fn parse_toc(raw: &[u8]) -> Result<Vec<TocEntry<'_>>> {
    let first = u32::from_le_bytes(field(raw.get(..4).ok_or_else(|| invalid("short TOC"))?, 0));
    let v2 = first == u32::MAX;
    let (count, mut pos, entry_len) = if v2 {
        let header = raw.get(..TOC_HEADER_LEN).ok_or_else(|| invalid("short TOC"))?;
        if u16::from_le_bytes(field(header, 4)) != 2 {
            return Err(invalid("TOC version"));
        }
        (u32::from_le_bytes(field(header, 6)) as usize, TOC_HEADER_LEN, ENTRY_LEN)
    } else {
        (first as usize, 4, V1_ENTRY_LEN)
    };
    if count > (raw.len() - pos) / entry_len {
        return Err(invalid("TOC count"));
    }
    let mut entries = Vec::with_capacity(count);
    let fields = entry_len - 10;
    for _ in 0..count {
        let header = raw
            .get(pos..pos + entry_len)
            .ok_or_else(|| invalid("short entry"))?;
        pos += entry_len;
        let path_len = u16::from_le_bytes(field(header, fields + 8)) as usize;
        let path = raw
            .get(pos..pos + path_len)
            .ok_or_else(|| invalid("short path"))?;
        pos += path_len;
        entries.push(TocEntry {
            file_id: u64::from_le_bytes(field(header, 0)),
            write_gen: u64::from_le_bytes(field(header, 8)),
            modified_ns: i64::from_le_bytes(field(header, 16)),
            file_offset: if v2 { u64::from_le_bytes(field(header, 24)) } else { 0 },
            data_offset: u32::from_le_bytes(field(header, fields)) as usize,
            data_len: u32::from_le_bytes(field(header, fields + 4)) as usize,
            path: std::str::from_utf8(path).map_err(|_| invalid("path encoding"))?,
        });
    }
    for entry in &entries {
        if entry.data_offset != pos || entry.data_len == 0 || entry.data_len > raw.len() - pos {
            return Err(invalid("entry range"));
        }
        pos += entry.data_len;
    }
    if pos != raw.len() {
        return Err(invalid("trailing data"));
    }
    Ok(entries)
}

pub(crate) fn field<const N: usize>(bytes: &[u8], start: usize) -> [u8; N] {
    bytes[start..start + N].try_into().unwrap()
}

fn invalid(reason: &str) -> PoolError {
    PoolError::InvalidPoolState(format!("invalid pack ({reason})"))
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

pub(crate) struct PackReadCache {
    buffers: LruCache<u64, (Arc<DecodedPack>, usize)>,
    capacity: usize,
    bytes: usize,
}

impl PackReadCache {
    pub fn new(ram_cap: u64) -> Self {
        Self {
            buffers: LruCache::unbounded(),
            capacity: (ram_cap / 4).min(SMALL_PACK_READ_CACHE_BYTES as u64).max(4 * 1024 * 1024) as usize,
            bytes: 0,
        }
    }

    pub fn get(&mut self, id: u64) -> Option<Arc<DecodedPack>> {
        self.buffers.get(&id).map(|(data, _)| Arc::clone(data))
    }

    pub fn insert(&mut self, id: u64, data: Arc<DecodedPack>) {
        let size = data.cache_size;
        if size > self.capacity {
            return;
        }
        self.remove(id);
        while self.bytes > self.capacity - size {
            let (_, (_, old_size)) = self.buffers.pop_lru().unwrap();
            self.bytes -= old_size;
        }
        self.bytes += size;
        self.buffers.put(id, (data, size));
    }

    pub fn remove(&mut self, id: u64) {
        if let Some((_, size)) = self.buffers.pop(&id) {
            self.bytes -= size;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files() -> Vec<PackFile> {
        vec![
            PackFile {
                file_id: 7,
                write_gen: 10,
                modified_ns: -123,
                file_offset: 4096,
                path: "dir/한글".into(),
                data: vec![1; 4096],
            },
            PackFile {
                file_id: 8,
                write_gen: 11,
                modified_ns: 456,
                file_offset: 0,
                path: "dir/second".into(),
                data: vec![2; 128],
            },
        ]
    }

    #[test]
    fn decodes_v1_whole_file_entries_with_zero_file_offset() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&1u32.to_le_bytes());
        raw.extend_from_slice(&7u64.to_le_bytes());
        raw.extend_from_slice(&8u64.to_le_bytes());
        raw.extend_from_slice(&9i64.to_le_bytes());
        raw.extend_from_slice(&42u32.to_le_bytes());
        raw.extend_from_slice(&4u32.to_le_bytes());
        raw.extend_from_slice(&4u16.to_le_bytes());
        raw.extend_from_slice(b"namebody");

        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&[StoredCodec::Raw as u8, 0]);
        bytes.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&crc32(&raw).to_le_bytes());
        bytes.extend_from_slice(&17u64.to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&raw);

        let decoded = decode(bytes, 17, None).unwrap();
        let toc = parse_toc(&decoded).unwrap();
        assert_eq!(toc.len(), 1);
        assert_eq!(toc[0].file_offset, 0);
        assert_eq!(toc[0].path, "name");
        assert_eq!(&decoded[toc[0].data_offset..][..toc[0].data_len], b"body");
        let pack = DecodedPack::new(decoded).unwrap();
        let entry = SmallPackEntry {
            pack_id: 17,
            file_id: 7,
            write_gen: 8,
            offset_in_pack: 42,
            len: 4,
            file_offset: 256,
        };
        assert!(verify_pack_entry(&pack.toc, entry).is_ok());
    }

    #[test]
    fn v2_toc_requires_the_file_offset_to_match() {
        let files = files();
        let encoded = encode(1, &files, CompressionCodec::None, 0, None).unwrap();
        let decoded = DecodedPack::new(encoded.raw).unwrap();
        let mut entry = SmallPackEntry {
            pack_id: 1,
            file_id: files[0].file_id,
            write_gen: files[0].write_gen,
            offset_in_pack: encoded.offsets[0],
            len: files[0].data.len(),
            file_offset: files[0].file_offset,
        };
        assert!(verify_pack_entry(&decoded.toc, entry).is_ok());
        entry.file_offset += 1;
        assert!(verify_pack_entry(&decoded.toc, entry).is_err());
    }

    #[test]
    fn roundtrip_and_toc_for_all_codecs() {
        for (codec, expected) in [
            (CompressionCodec::None, StoredCodec::Raw),
            (CompressionCodec::Lz4, StoredCodec::Lz4),
            (CompressionCodec::Zstd, StoredCodec::Zstd),
        ] {
            let files = files();
            let encoded = encode(42, &files, codec, 3, None).unwrap();
            assert_eq!(encoded.codec, expected);
            let raw = decode(encoded.bytes, 42, None).unwrap();
            let toc = parse_toc(&raw).unwrap();
            assert_eq!(toc.len(), files.len());
            for (i, (entry, file)) in toc.iter().zip(files).enumerate() {
                assert_eq!(entry.file_id, file.file_id);
                assert_eq!(entry.file_offset, file.file_offset);
                assert_eq!(entry.write_gen, file.write_gen);
                assert_eq!(entry.modified_ns, file.modified_ns);
                assert_eq!(entry.path, file.path);
                assert_eq!(entry.data_offset, encoded.offsets[i]);
                assert_eq!(raw[entry.data_offset..][..entry.data_len], file.data);
            }
        }
    }

    #[test]
    fn masked_payload_and_crc_validation() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
        let mask = PayloadMask::from_hex(&"42".repeat(32)).unwrap();
        let wrong_key = PayloadMask::from_hex(&"43".repeat(32)).unwrap();
        let files = files();
        let mut masked = encode(9, &files, CompressionCodec::Zstd, 3, Some(&mask))
            .unwrap()
            .bytes;
        let clear = encode(9, &files, CompressionCodec::Zstd, 3, None)
            .unwrap()
            .bytes;
        assert_ne!(masked[HEADER_LEN..], clear[HEADER_LEN..]);
        assert_eq!(
            decode(masked.clone(), 9, Some(&mask)).unwrap(),
            decode(clear, 9, None).unwrap()
        );
        assert!(decode(masked.clone(), 9, None).is_err());
        assert!(decode(masked.clone(), 9, Some(&wrong_key)).is_err());
        assert!(decode(masked.clone(), 8, Some(&mask)).is_err());
        masked[HEADER_LEN + 1] ^= 1;
        assert!(decode(masked, 9, Some(&mask))
            .unwrap_err()
            .to_string()
            .contains("CRC32"));
    }

    #[test]
    fn compression_savings_below_eight_percent_fall_back_to_raw() {
        let mut seed = 4021u64;
        let mut files = files();
        files.truncate(1);
        for byte in &mut files[0].data {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            *byte = seed as u8;
        }
        files[0].data[..180].fill(0);
        for codec in [CompressionCodec::Zstd, CompressionCodec::Lz4] {
            let encoded = encode(3, &files, codec, 3, None).unwrap();
            assert_eq!(encoded.codec, StoredCodec::Raw);
            assert_eq!(encoded.bytes.len(), HEADER_LEN + encoded.raw_len);
            let raw = decode(encoded.bytes, 3, None).unwrap();
            let entry = &parse_toc(&raw).unwrap()[0];
            assert_eq!(raw[entry.data_offset..], files[0].data);
        }
    }

    #[test]
    fn cache_evicts_least_recently_used_buffer_by_bytes() {
        let buffer = |capacity| {
            let mut raw = Vec::with_capacity(capacity);
            raw.extend_from_slice(&0u32.to_le_bytes());
            Arc::new(DecodedPack::new(Arc::new(raw)).unwrap())
        };
        let mut cache = PackReadCache {
            capacity: 12,
            ..PackReadCache::new(16 * 1024 * 1024)
        };
        cache.insert(1, buffer(4));
        cache.insert(2, buffer(4));
        assert_eq!(cache.get(1).unwrap().raw.len(), 4);
        cache.insert(3, buffer(8));
        assert!(cache.get(1).is_some());
        assert!(cache.get(2).is_none());
        assert!(cache.get(3).is_some());
        cache.insert(4, buffer(16));
        assert!(cache.get(4).is_none());
    }
}
