//! Compressed unit framing. Callers verify physical slot CRCs before decoding.

use super::{crc32c::crc32c, le, CLUSTER_SIZE, STRIPE_CLUSTERS};
use crate::{CompressionCodec, PoolError, Result};
use std::{
    path::Path,
    sync::{Condvar, Mutex},
};
use zstd::zstd_safe::{CParameter, DParameter};

pub const CU_HEADER_BYTES: usize = 20;
pub const MAX_CU_BYTES: usize = CLUSTER_SIZE * STRIPE_CLUSTERS;
pub const CODEC_LZ4: u8 = 1;
pub const CODEC_ZSTD: u8 = 2;
const WINDOW_LOG_MAX: u32 = 18;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CuFrameMeta {
    pub cluster_len: u32,
    pub physical_len: u32,
    pub codec: u8,
    /// Header and compressed payload bytes, excluding zero padding.
    pub compressed_bytes: u32,
}

fn corrupt(detail: impl Into<String>) -> PoolError {
    PoolError::CorruptData {
        member_id: None,
        detail: detail.into(),
    }
}

pub fn validate_frame_lengths(meta: CuFrameMeta) -> Result<()> {
    if !matches!(meta.codec, CODEC_LZ4 | CODEC_ZSTD)
        || meta.cluster_len > STRIPE_CLUSTERS as u32
        || meta.physical_len == 0
        || meta.physical_len >= meta.cluster_len
        || meta.compressed_bytes <= CU_HEADER_BYTES as u32
        || meta.compressed_bytes.div_ceil(CLUSTER_SIZE as u32) != meta.physical_len
    {
        return Err(corrupt("invalid compressed unit lengths or codec"));
    }
    Ok(())
}

/// Returns the exclusive logical cluster end within the SQLite byte-offset limit.
pub fn checked_cu_end(logical_cluster: u64, meta: CuFrameMeta) -> Result<u64> {
    validate_frame_lengths(meta)?;
    let cluster = CLUSTER_SIZE as u64;
    logical_cluster
        .checked_add(u64::from(meta.cluster_len))
        .filter(|&end| end <= (i64::MAX as u64).div_ceil(cluster))
        .filter(|&end| end.checked_mul(cluster).is_some())
        .ok_or_else(|| corrupt("compressed unit logical range overflow"))
}

pub(crate) struct ZstdDecoderPool {
    state: Mutex<ZstdDecoderState>,
    available: Condvar,
}

struct ZstdDecoderState {
    max_slots: usize,
    active: usize,
    idle: Vec<zstd::bulk::Decompressor<'static>>,
}

struct ZstdDecoderGuard<'a> {
    pool: &'a ZstdDecoderPool,
    decoder: Option<zstd::bulk::Decompressor<'static>>,
}

impl ZstdDecoderPool {
    pub(crate) fn new(max_slots: usize) -> Self {
        Self {
            state: Mutex::new(ZstdDecoderState {
                max_slots: max_slots.max(1),
                active: 0,
                idle: Vec::new(),
            }),
            available: Condvar::new(),
        }
    }

    fn acquire(&self) -> Result<ZstdDecoderGuard<'_>> {
        self.acquire_with(|| {
            let mut decoder = zstd::bulk::Decompressor::new()?;
            decoder.set_parameter(DParameter::WindowLogMax(WINDOW_LOG_MAX))?;
            Ok(decoder)
        })
    }

    fn acquire_with(
        &self,
        create: impl FnOnce() -> Result<zstd::bulk::Decompressor<'static>>,
    ) -> Result<ZstdDecoderGuard<'_>> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut st = self
            .available
            .wait_while(st, |st| st.active >= st.max_slots)
            .unwrap_or_else(|e| e.into_inner());
        st.active += 1;
        let mut guard = ZstdDecoderGuard {
            pool: self,
            decoder: st.idle.pop(),
        };
        drop(st);
        if guard.decoder.is_none() {
            guard.decoder = Some(create()?);
        }
        Ok(guard)
    }

    pub(crate) fn resize(&self, new_slots: usize) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.max_slots = new_slots.max(1);
        let keep = st.max_slots.saturating_sub(st.active);
        st.idle.truncate(keep);
        self.available.notify_all();
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn active_slots(&self) -> usize {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).active
    }

    pub(crate) fn reserved_slots(&self) -> usize {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.max_slots.max(st.active)
    }
}

impl Drop for ZstdDecoderGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
        st.active -= 1;
        if !std::thread::panicking() && st.idle.len() + st.active < st.max_slots {
            if let Some(decoder) = self.decoder.take() {
                st.idle.push(decoder);
            }
        }
        drop(self.decoder.take());
        self.pool.available.notify_one();
    }
}

pub(crate) struct ReusableZstdEncoder {
    codec: CompressionCodec,
    context: zstd::bulk::Compressor<'static>,
}

/// Encodes cluster-aligned input when the frame saves at least one full slot.
pub fn encode_cu(codec: CompressionCodec, raw: &[u8]) -> Result<Option<(CuFrameMeta, Vec<u8>)>> {
    encode_cu_with(codec, raw, &mut None)
}

pub(crate) fn encode_cu_with(
    codec: CompressionCodec,
    raw: &[u8],
    reusable: &mut Option<ReusableZstdEncoder>,
) -> Result<Option<(CuFrameMeta, Vec<u8>)>> {
    if raw.is_empty() || raw.len() > MAX_CU_BYTES || raw.len() % CLUSTER_SIZE != 0 {
        return Err(super::invalid("invalid compression unit input length"));
    }
    let cluster_len = raw.len() / CLUSTER_SIZE;
    if codec == CompressionCodec::None || cluster_len == 1 {
        return Ok(None);
    }
    let (frame_codec, bound) = if codec == CompressionCodec::Lz4 {
        (
            CODEC_LZ4,
            lz4_flex::block::get_maximum_output_size(raw.len()),
        )
    } else {
        (CODEC_ZSTD, zstd::zstd_safe::compress_bound(raw.len()))
    };
    let mut slots = vec![0; CU_HEADER_BYTES + bound];
    let output = &mut slots[CU_HEADER_BYTES..];
    let payload_len = if frame_codec == CODEC_LZ4 {
        lz4_flex::block::compress_into(raw, output)
            .map_err(|err| super::invalid(format!("LZ4 encoding failed: {err}")))?
    } else {
        let level = if codec == CompressionCodec::ZstdFast {
            1
        } else {
            3
        };
        if reusable
            .as_ref()
            .is_none_or(|encoder| encoder.codec != codec)
        {
            *reusable = None;
            let mut context = zstd::bulk::Compressor::new(level)?;
            context.set_parameter(CParameter::WindowLog(WINDOW_LOG_MAX))?;
            *reusable = Some(ReusableZstdEncoder { codec, context });
        }
        reusable
            .as_mut()
            .unwrap()
            .context
            .compress_to_buffer(raw, output)?
    };
    let frame_len = CU_HEADER_BYTES
        .checked_add(payload_len)
        .ok_or_else(|| super::invalid("compressed unit length overflow"))?;
    let physical_len = frame_len.div_ceil(CLUSTER_SIZE);
    if physical_len >= cluster_len {
        return Ok(None);
    }
    let meta = CuFrameMeta {
        cluster_len: cluster_len as u32,
        physical_len: physical_len as u32,
        codec: frame_codec,
        compressed_bytes: frame_len as u32,
    };
    validate_frame_lengths(meta)?;
    slots[..4].copy_from_slice(b"WUC6");
    slots[4] = 1;
    slots[5] = frame_codec;
    slots[8..12].copy_from_slice(&(raw.len() as u32).to_le_bytes());
    slots[12..16].copy_from_slice(&(payload_len as u32).to_le_bytes());
    slots[16..20].copy_from_slice(&crc32c(raw).to_le_bytes());
    slots.truncate(frame_len);
    slots.resize(physical_len * CLUSTER_SIZE, 0);
    Ok(Some((meta, slots)))
}

pub fn decode_exact_cu(meta: CuFrameMeta, slot_bytes: &[u8]) -> Result<Vec<u8>> {
    decode_cu_pooled(&ZstdDecoderPool::new(1), meta, slot_bytes)
}

pub(crate) fn decode_cu_pooled(
    pool: &ZstdDecoderPool,
    meta: CuFrameMeta,
    slot_bytes: &[u8],
) -> Result<Vec<u8>> {
    validate_frame_lengths(meta)?;
    let raw_len = meta.cluster_len as usize * CLUSTER_SIZE;
    let frame_len = meta.compressed_bytes as usize;
    let payload_len = frame_len - CU_HEADER_BYTES;
    if slot_bytes.len() != meta.physical_len as usize * CLUSTER_SIZE
        || &slot_bytes[..4] != b"WUC6"
        || slot_bytes[4] != 1
        || slot_bytes[5] != meta.codec
        || u16::from_le_bytes(le(slot_bytes, 6)) != 0
        || u32::from_le_bytes(le(slot_bytes, 8)) as usize != raw_len
        || u32::from_le_bytes(le(slot_bytes, 12)) as usize != payload_len
        || slot_bytes[frame_len..].iter().any(|&byte| byte != 0)
    {
        return Err(corrupt("invalid WUC6 header, slot length, or padding"));
    }
    let payload = &slot_bytes[CU_HEADER_BYTES..frame_len];
    let mut out = vec![0; raw_len];
    let written = if meta.codec == CODEC_LZ4 {
        validate_lz4_raw_block_exact(payload, raw_len)?;
        lz4_flex::block::decompress_into(payload, &mut out)
            .map_err(|err| corrupt(format!("invalid LZ4 block: {err}")))?
    } else {
        validate_zstd_frame_header(payload, raw_len, MAX_CU_BYTES)?;
        if zstd::zstd_safe::find_frame_compressed_size(payload) != Ok(payload.len()) {
            return Err(corrupt("expected exactly one complete Zstd frame"));
        }
        let mut guard = pool.acquire()?;
        guard
            .decoder
            .as_mut()
            .unwrap()
            .decompress_to_buffer(payload, out.as_mut_slice())
            .map_err(|err| corrupt(format!("invalid Zstd frame: {err}")))?
    };
    if written != raw_len || crc32c(&out) != u32::from_le_bytes(le(slot_bytes, 16)) {
        return Err(corrupt("compressed unit output length or CRC32C mismatch"));
    }
    Ok(out)
}

fn lz4_length(input: &mut &[u8], mut len: usize) -> Option<usize> {
    if len == 15 {
        loop {
            let (&extra, rest) = input.split_first()?;
            *input = rest;
            len = len.checked_add(usize::from(extra))?;
            if extra != 255 {
                break;
            }
        }
    }
    Some(len)
}

fn lz4_block_is_exact(mut input: &[u8], raw_len: usize) -> Option<()> {
    let mut out_pos = 0usize;
    let mut last_match = None;
    loop {
        let (&token, rest) = input.split_first()?;
        input = rest;
        let literals = lz4_length(&mut input, usize::from(token >> 4))?;
        input = input.get(literals..)?;
        out_pos = out_pos.checked_add(literals)?;
        if input.is_empty() {
            let valid_end = last_match.is_none_or(|start| literals >= 5 && out_pos - start >= 12);
            return (out_pos == raw_len && valid_end).then_some(());
        }
        if out_pos >= raw_len {
            return None;
        }
        let offset = usize::from(u16::from_le_bytes(input.get(..2)?.try_into().ok()?));
        if offset == 0 || offset > out_pos {
            return None;
        }
        input = &input[2..];
        last_match = Some(out_pos);
        let matched = lz4_length(&mut input, usize::from(token & 15))?.checked_add(4)?;
        out_pos = out_pos.checked_add(matched)?;
        if out_pos >= raw_len {
            return None;
        }
    }
}

pub fn validate_lz4_raw_block_exact(payload: &[u8], raw_len: usize) -> Result<()> {
    lz4_block_is_exact(payload, raw_len).ok_or_else(|| corrupt("invalid LZ4 raw block"))
}

/// Validates the RFC 8878 frame descriptor, window and optional content size.
pub fn validate_zstd_frame_header(payload: &[u8], raw_len: usize, max_window: usize) -> Result<()> {
    if !payload.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        return Err(corrupt("invalid Zstd frame magic"));
    }
    let descriptor = *payload
        .get(4)
        .ok_or_else(|| corrupt("truncated Zstd descriptor"))?;
    if descriptor & 0b0000_1011 != 0 {
        return Err(corrupt("Zstd dictionary or reserved bit is set"));
    }
    let single_segment = descriptor & 0x20 != 0;
    let mut offset = 5;
    if !single_segment {
        let window = *payload
            .get(offset)
            .ok_or_else(|| corrupt("truncated Zstd window"))?;
        let base = 1u64 << (10 + (window >> 3));
        let size = base + (base / 8) * u64::from(window & 7);
        if size > max_window as u64 {
            return Err(corrupt("Zstd window exceeds limit"));
        }
        offset += 1;
    }
    let content_size_bytes = match descriptor >> 6 {
        0 => usize::from(single_segment),
        flag => 1 << flag,
    };
    if content_size_bytes != 0 {
        let field = payload
            .get(offset..offset + content_size_bytes)
            .ok_or_else(|| corrupt("truncated Zstd content size"))?;
        let mut bytes = [0; 8];
        bytes[..field.len()].copy_from_slice(field);
        let size = u64::from_le_bytes(bytes) + if field.len() == 2 { 256 } else { 0 };
        if size != raw_len as u64 || size > max_window as u64 {
            return Err(corrupt("invalid Zstd content size"));
        }
    }
    Ok(())
}

/// Persistent filter for file types that are usually already compressed.
pub fn skip_compression_for_path(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            [
                "7z", "avi", "bz2", "flac", "gif", "gz", "jpeg", "jpg", "m4a", "mkv", "mov", "mp3",
                "mp4", "ogg", "opus", "png", "rar", "webm", "webp", "xz", "zip", "zst",
            ]
            .iter()
            .any(|known| ext.eq_ignore_ascii_case(known))
        })
}

/// Call on the first CU to recognize common compressed formats without an extension.
pub fn skip_compression_for_magic(first_cu: &[u8]) -> bool {
    const SIGNATURES: &[&[u8]] = &[
        b"PK\x03\x04",
        b"PK\x05\x06",
        b"7z\xbc\xaf\x27\x1c",
        b"Rar!\x1a\x07",
        b"\x1f\x8b\x08",
        b"BZh",
        b"\xfd7zXZ\x00",
        b"\x28\xb5\x2f\xfd",
        b"\x89PNG\r\n\x1a\n",
        b"\xff\xd8\xff",
        b"GIF87a",
        b"GIF89a",
        b"fLaC",
        b"OggS",
    ];
    SIGNATURES.iter().any(|magic| first_cu.starts_with(magic))
        || first_cu.get(4..8) == Some(b"ftyp")
        || (first_cu.starts_with(b"RIFF") && first_cu.get(8..12) == Some(b"WEBP"))
}

#[cfg(test)]
pub(crate) static BENCH_DISABLE_PROBE_BACKOFF: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[derive(Clone, Copy, Debug, Default)]
pub struct CompressionProbe {
    failures: u8,
    skip_remaining: u8,
    backoff_shift: u8,
}

impl CompressionProbe {
    /// Call once per eligible CU. Record an outcome only after an actual attempt.
    pub fn should_attempt(&mut self) -> bool {
        if self.skip_remaining == 0 {
            return true;
        }
        self.skip_remaining -= 1;
        false
    }

    pub fn record_attempt(&mut self, adopted: bool) {
        if adopted {
            *self = Self::default();
        } else {
            self.failures = (self.failures + 1).min(4);
            if self.failures == 4 {
                #[cfg(test)]
                if BENCH_DISABLE_PROBE_BACKOFF.load(std::sync::atomic::Ordering::Relaxed) {
                    self.skip_remaining = 16;
                    return;
                }
                self.skip_remaining = 16 << self.backoff_shift;
                self.backoff_shift = (self.backoff_shift + 1).min(2);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RAW_LEN: usize = 2 * CLUSTER_SIZE;

    fn wrap(codec: u8, payload: &[u8], crc: u32) -> (CuFrameMeta, Vec<u8>) {
        let mut slots = vec![0; CLUSTER_SIZE];
        slots[..8].copy_from_slice(&[b'W', b'U', b'C', b'6', 1, codec, 0, 0]);
        slots[8..12].copy_from_slice(&(RAW_LEN as u32).to_le_bytes());
        slots[12..16].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        slots[16..20].copy_from_slice(&crc.to_le_bytes());
        let frame_len = CU_HEADER_BYTES + payload.len();
        slots[CU_HEADER_BYTES..frame_len].copy_from_slice(payload);
        (
            CuFrameMeta {
                cluster_len: 2,
                physical_len: 1,
                codec,
                compressed_bytes: frame_len as u32,
            },
            slots,
        )
    }

    fn reject_payload(codec: u8, payload: &[u8]) {
        let (meta, slots) = wrap(codec, payload, crc32c(&vec![0; RAW_LEN]));
        assert!(matches!(
            decode_exact_cu(meta, &slots),
            Err(PoolError::CorruptData { .. })
        ));
    }

    #[test]
    fn roundtrip_all_codecs_and_cu_sizes() {
        for (codec, tag) in [
            (CompressionCodec::Lz4, CODEC_LZ4),
            (CompressionCodec::ZstdFast, CODEC_ZSTD),
            (CompressionCodec::Zstd, CODEC_ZSTD),
        ] {
            for clusters in 2..=STRIPE_CLUSTERS {
                let raw: Vec<_> = (0..clusters * CLUSTER_SIZE)
                    .map(|i| (i % 251) as u8)
                    .collect();
                let (meta, slots) = encode_cu(codec, &raw).unwrap().unwrap();
                assert_eq!(meta.codec, tag);
                assert_eq!(meta.physical_len, 1);
                assert_eq!(decode_exact_cu(meta, &slots).unwrap(), raw);
            }
        }
    }

    #[test]
    fn declines_when_disabled_or_no_slot_is_saved() {
        let mut state = 1u32;
        let raw: Vec<_> = (0..RAW_LEN)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        for codec in [
            CompressionCodec::Lz4,
            CompressionCodec::ZstdFast,
            CompressionCodec::Zstd,
        ] {
            assert!(encode_cu(codec, &raw).unwrap().is_none());
            assert!(encode_cu(codec, &raw[..CLUSTER_SIZE]).unwrap().is_none());
        }
        assert!(encode_cu(CompressionCodec::None, &raw).unwrap().is_none());
        assert!(encode_cu(CompressionCodec::Lz4, &raw[1..]).is_err());
    }

    #[test]
    fn rejects_zero_payload() {
        reject_payload(CODEC_LZ4, &[]);
        reject_payload(CODEC_ZSTD, &[]);
    }

    #[test]
    fn rejects_invalid_physical_lengths_and_codec() {
        let (mut meta, slots) = wrap(CODEC_LZ4, &[0], 0);
        for physical_len in [0, 2, 16, u32::MAX] {
            meta.physical_len = physical_len;
            assert!(decode_exact_cu(meta, &slots).is_err());
        }
        meta.physical_len = 1;
        assert!(decode_exact_cu(meta, &slots[..slots.len() - 1]).is_err());
        meta.compressed_bytes = CLUSTER_SIZE as u32 + 1;
        assert!(validate_frame_lengths(meta).is_err());
        reject_payload(3, &[0]);
    }

    #[test]
    fn rejects_empty_or_size_prefixed_lz4() {
        reject_payload(CODEC_LZ4, &[0]);
        let prefixed = lz4_flex::block::compress_prepend_size(&vec![0; RAW_LEN]);
        reject_payload(CODEC_LZ4, &prefixed);
    }

    #[test]
    fn rejects_truncated_lz4_literal_and_extensions() {
        for block in [&[0x20, 1][..], &[0xf0, 255], &[0x1f, 0, 1, 0, 255]] {
            reject_payload(CODEC_LZ4, block);
        }
    }

    #[test]
    fn rejects_invalid_lz4_offsets() {
        for offset in [0, 2] {
            reject_payload(
                CODEC_LZ4,
                &[0x10, 0, offset, 0, 0x80, 0, 0, 0, 0, 0, 0, 0, 0],
            );
        }
    }

    #[test]
    fn rejects_invalid_lz4_end_sequences() {
        assert!(validate_lz4_raw_block_exact(&[0x10, 0, 1, 0], 5).is_err());
        assert!(validate_lz4_raw_block_exact(&[0x17, 0, 1, 0, 0x10, 0], 13).is_err());
        assert!(validate_lz4_raw_block_exact(&[0x10, 0, 1, 0, 0x50, 0, 0, 0, 0, 0], 10).is_err());
    }

    #[test]
    fn rejects_lz4_trailing_byte() {
        let mut payload = lz4_flex::block::compress(&vec![0; RAW_LEN]);
        payload.push(0);
        reject_payload(CODEC_LZ4, &payload);
    }

    #[test]
    fn rejects_all_truncated_zstd_header_lengths() {
        let header = [
            0x28, 0xb5, 0x2f, 0xfd, 0xc0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0,
        ];
        assert!(validate_zstd_frame_header(&header, RAW_LEN, MAX_CU_BYTES).is_ok());
        for len in 0..header.len() {
            assert!(validate_zstd_frame_header(&header[..len], RAW_LEN, MAX_CU_BYTES).is_err());
        }
    }

    #[test]
    fn rejects_wide_zstd_window_with_small_output() {
        let payload = [0x28, 0xb5, 0x2f, 0xfd, 0, 0x41, 0x09, 0, 0, 0];
        assert_eq!(zstd::bulk::decompress(&payload, 1).unwrap(), [0]);
        reject_payload(CODEC_ZSTD, &payload);
    }

    #[test]
    fn rejects_zstd_dictionary_and_reserved_bit() {
        for descriptor in [0x01, 0x02, 0x03, 0x08] {
            let header = [0x28, 0xb5, 0x2f, 0xfd, descriptor, 0, 0, 0, 0, 0];
            assert!(validate_zstd_frame_header(&header, RAW_LEN, MAX_CU_BYTES).is_err());
        }
    }

    #[test]
    fn rejects_multiple_zstd_frames_and_trailing_byte() {
        let frame = zstd::bulk::compress(&vec![0; RAW_LEN], 1).unwrap();
        let mut trailing = frame.clone();
        trailing.push(0);
        reject_payload(CODEC_ZSTD, &trailing);
        reject_payload(CODEC_ZSTD, &[frame.as_slice(), &frame].concat());
    }

    #[test]
    fn rejects_short_zstd_output_with_matching_buffer_crc() {
        let mut encoder = zstd::bulk::Compressor::new(1).unwrap();
        encoder
            .set_parameter(CParameter::ContentSizeFlag(false))
            .unwrap();
        let payload = encoder.compress(&[0; 256]).unwrap();
        validate_zstd_frame_header(&payload, RAW_LEN, MAX_CU_BYTES).unwrap();
        reject_payload(CODEC_ZSTD, &payload);
    }

    #[test]
    fn rejects_wrong_raw_crc_or_nonzero_padding() {
        let (meta, mut slots) = encode_cu(CompressionCodec::Lz4, &vec![0; RAW_LEN])
            .unwrap()
            .unwrap();
        slots[16] ^= 1;
        assert!(decode_exact_cu(meta, &slots).is_err());
        slots[16] ^= 1;
        slots[meta.compressed_bytes as usize] = 1;
        assert!(decode_exact_cu(meta, &slots).is_err());
    }

    #[test]
    fn rejects_mismatched_header_fields() {
        let (meta, slots) = encode_cu(CompressionCodec::Lz4, &vec![0; RAW_LEN])
            .unwrap()
            .unwrap();
        for position in [0, 4, 5, 6, 7, 8, 12] {
            let mut bad = slots.clone();
            bad[position] ^= 1;
            assert!(decode_exact_cu(meta, &bad).is_err());
        }
    }

    #[test]
    fn rejects_logical_range_overflow() {
        let (meta, _) = wrap(CODEC_LZ4, &[0], 0);
        let limit = (i64::MAX as u64).div_ceil(CLUSTER_SIZE as u64);
        assert_eq!(checked_cu_end(limit - 2, meta).unwrap(), limit);
        assert!(checked_cu_end(limit - 1, meta).is_err());
        assert!(checked_cu_end(u64::MAX, meta).is_err());
    }

    #[test]
    fn skips_known_compressed_files() {
        assert!(skip_compression_for_path(Path::new("backup.ZIP")));
        assert!(!skip_compression_for_path(Path::new("backup")));
        assert!(skip_compression_for_magic(b"PK\x03\x04contents"));
        assert!(!skip_compression_for_magic(b"PK\x03"));
    }

    #[test]
    fn zstd_pool_recovers_failed_and_panicking_leases() {
        let pool = ZstdDecoderPool::new(2);
        assert!(pool
            .acquire_with(|| Err(super::super::invalid("decoder creation failed")))
            .is_err());
        assert_eq!(pool.active_slots(), 0);
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = pool.acquire_with(|| panic!("decoder creation panicked"));
        }))
        .is_err());
        assert_eq!(pool.active_slots(), 0);
        std::thread::scope(|scope| {
            let panicking = scope.spawn(|| {
                let _guard = pool.acquire().unwrap();
                panic!("decoder user panicked");
            });
            assert!(panicking.join().is_err());
        });
        assert_eq!(pool.active_slots(), 0);
        assert!(pool.state.lock().unwrap().idle.is_empty());

        let raw = vec![31; MAX_CU_BYTES];
        let (meta, stored) = encode_cu(CompressionCodec::Zstd, &raw).unwrap().unwrap();
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..8 {
                        assert_eq!(decode_cu_pooled(&pool, meta, &stored).unwrap(), raw);
                        assert!(pool.active_slots() <= 2);
                    }
                });
            }
        });
        assert_eq!(pool.active_slots(), 0);
    }

    #[test]
    fn zstd_pool_shrinks_with_four_active_leases() {
        let pool = ZstdDecoderPool::new(4);
        let mut leases: Vec<_> = (0..4).map(|_| pool.acquire().unwrap()).collect();
        assert_eq!(pool.active_slots(), 4);
        assert!(pool.state.lock().unwrap().idle.is_empty());
        pool.resize(1);
        assert_eq!(pool.reserved_slots(), 4);
        while let Some(lease) = leases.pop() {
            drop(lease);
            assert_eq!(pool.reserved_slots(), leases.len().max(1));
        }
        assert_eq!(pool.active_slots(), 0);
        assert_eq!(pool.state.lock().unwrap().idle.len(), 1);
        pool.resize(4);
        let leases: Vec<_> = (0..4).map(|_| pool.acquire().unwrap()).collect();
        drop(leases);
        pool.resize(1);
        assert_eq!(pool.state.lock().unwrap().idle.len(), 1);
    }

    #[test]
    fn reusable_encoder_round_trips_after_codec_changes() {
        let mut encoder = None;
        let pool = ZstdDecoderPool::new(1);
        for codec in [
            CompressionCodec::ZstdFast,
            CompressionCodec::ZstdFast,
            CompressionCodec::Zstd,
            CompressionCodec::Zstd,
            CompressionCodec::Lz4,
            CompressionCodec::ZstdFast,
        ] {
            let raw = vec![codec as u8 + 1; MAX_CU_BYTES];
            let (meta, stored) = encode_cu_with(codec, &raw, &mut encoder).unwrap().unwrap();
            if meta.codec == CODEC_ZSTD {
                validate_zstd_frame_header(
                    &stored[CU_HEADER_BYTES..meta.compressed_bytes as usize],
                    raw.len(),
                    1 << WINDOW_LOG_MAX,
                )
                .unwrap();
            }
            assert_eq!(u32::from_le_bytes(le(&stored, 16)), crc32c(&raw));
            assert_eq!(decode_cu_pooled(&pool, meta, &stored).unwrap(), raw);
        }
    }

    #[test]
    fn reprobes_with_capped_backoff_and_resets_on_success() {
        let mut probe = CompressionProbe::default();
        for _ in 0..4 {
            assert!(probe.should_attempt());
            probe.record_attempt(false);
        }
        for (skips, adopted) in [(16, false), (32, false), (64, false), (64, true)] {
            for _ in 0..skips {
                assert!(!probe.should_attempt());
            }
            assert!(probe.should_attempt());
            probe.record_attempt(adopted);
        }
        assert_eq!(probe.skip_remaining, 0);
        assert_eq!(probe.failures, 0);
        assert_eq!(probe.backoff_shift, 0);
        assert!(probe.should_attempt());
    }
}
