use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use crate::io::{rename_durable, sync_parent};
use crate::mask::{PayloadMask, DOMAIN_RECOVERY_LOG};
use crate::pack::{crc32, field};
use crate::{PoolError, Result};

const MAGIC: &[u8; 8] = b"USBFREC1";
const HEADER_LEN: usize = 24;
const READER_CAPACITY: usize = 64 * 1024;
const MAX_PAYLOAD_BYTES: u32 = 16 * 1024 * 1024;
const CHUNK_HEADER_LEN: usize = 25;
const CHUNK_DATA_BYTES: usize = 4 * 1024 * 1024 - CHUNK_HEADER_LEN;
const SEGMENT_ROTATE_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct Record {
    pub file_id: u64,
    pub write_gen: u64,
    pub op: Operation,
}

#[derive(Clone, Debug)]
pub(crate) struct FileState {
    pub logical_size: u64,
    pub modified_ns: i64,
    pub path: String,
    pub zero_ranges: Vec<(u64, u64)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StateMetadata {
    pub attributes: u32,
    pub created_ns: i64,
    pub modified_ns: i64,
    pub accessed_ns: i64,
}

impl From<&crate::FileEntry> for StateMetadata {
    fn from(entry: &crate::FileEntry) -> Self {
        Self {
            attributes: entry.attributes,
            created_ns: entry.created_ns,
            modified_ns: entry.modified_ns,
            accessed_ns: entry.accessed_ns,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DirectoryState {
    pub parent_id: u64,
    pub name: String,
    pub metadata: StateMetadata,
}

impl DirectoryState {
    fn is_valid(&self, file_id: u64) -> bool {
        if file_id == 1 {
            return self.parent_id == 1 && self.name.is_empty();
        }
        (1..i64::MAX as u64).contains(&self.parent_id)
            && self.parent_id != file_id
            && crate::meta::path_parts(&self.name).ok().as_deref() == Some(&[self.name.as_str()])
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StateChunk {
    pub index: u32,
    pub total: u32,
    pub is_final: bool,
    data: Vec<u8>,
}

impl StateChunk {
    pub(crate) fn assemble(chunks: std::collections::BTreeMap<u32, Self>) -> Option<Operation> {
        let total = chunks.first_key_value()?.1.total;
        if total < 2 || chunks.len() != total as usize {
            return None;
        }
        let mut body = Vec::new();
        for (expected, chunk) in chunks.into_values().enumerate() {
            let is_last = expected == total as usize - 1;
            if chunk.index as usize != expected
                || chunk.total != total
                || chunk.is_final != is_last
                || (!is_last && chunk.data.len() != CHUNK_DATA_BYTES)
            {
                return None;
            }
            body.extend_from_slice(&chunk.data);
        }
        if body.len() + 16 <= MAX_PAYLOAD_BYTES as usize {
            return None;
        }
        decode_state_v2(&body)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RenameState {
    pub parent_id: u64,
    pub kind: u8,
    pub modified_ns: i64,
    pub name: String,
    pub replaced_id: Option<u64>,
}

impl RenameState {
    fn is_valid(&self, file_id: u64) -> bool {
        (1..i64::MAX as u64).contains(&self.parent_id)
            && self.kind <= 1
            && crate::meta::path_parts(&self.name).ok().as_deref() == Some(&[self.name.as_str()])
            && self
                .replaced_id
                .is_none_or(|id| (2..i64::MAX as u64).contains(&id) && id != file_id)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Operation {
    SetState(FileState),
    SetStateV2(FileState, StateMetadata),
    SetStateChunk(StateChunk),
    DirCreate(DirectoryState),
    DirDelete,
    Truncate(u64),
    Delete,
    Rename(RenameState),
}

impl Record {
    pub(crate) fn encode_frames(&self, mask: Option<PayloadMask>) -> io::Result<Vec<Vec<u8>>> {
        if let Operation::SetStateV2(state, metadata) = &self.op {
            // Include the ID, generation, and all fixed fields in the limit.
            let payload_len = state
                .zero_ranges
                .len()
                .checked_mul(16)
                .and_then(|len| len.checked_add(state.path.len()))
                .and_then(|len| len.checked_add(60))
                .ok_or_else(payload_too_large)?;
            let mut body = Vec::with_capacity(payload_len - 16);
            encode_state(&mut body, state)?;
            encode_metadata_extension(&mut body, *metadata);
            debug_assert_eq!(body.len() + 16, payload_len);
            if payload_len <= MAX_PAYLOAD_BYTES as usize {
                return Ok(vec![self.frame(2, 5, &body, mask)?]);
            }
            let total =
                u32::try_from(body.len().div_ceil(CHUNK_DATA_BYTES)).map_err(io::Error::other)?;
            return body
                .chunks(CHUNK_DATA_BYTES)
                .zip(0..total)
                .map(|(data, index)| {
                    self.encode_chunk(index, total, index == total - 1, data, mask)
                })
                .collect();
        }
        let mut body = Vec::new();
        let (version, tag) = match &self.op {
            Operation::SetState(state) => {
                encode_state(&mut body, state)?;
                (1, 1)
            }
            Operation::Truncate(size) => {
                body.extend_from_slice(&size.to_le_bytes());
                (1, 2)
            }
            Operation::Delete => (1, 3),
            Operation::Rename(state) => {
                if !state.is_valid(self.file_id) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid rename record",
                    ));
                }
                body.extend_from_slice(&state.parent_id.to_le_bytes());
                body.push(state.kind);
                body.extend_from_slice(&state.modified_ns.to_le_bytes());
                body.extend_from_slice(&state.replaced_id.unwrap_or(0).to_le_bytes());
                encode_text(&mut body, &state.name)?;
                (1, 4)
            }
            Operation::DirCreate(state) => {
                if !state.is_valid(self.file_id) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid directory record",
                    ));
                }
                body.extend_from_slice(&state.parent_id.to_le_bytes());
                body.extend_from_slice(&state.metadata.modified_ns.to_le_bytes());
                encode_metadata_extension(&mut body, state.metadata);
                encode_text(&mut body, &state.name)?;
                (2, 6)
            }
            Operation::DirDelete => (2, 7),
            Operation::SetStateChunk(chunk) => {
                return Ok(vec![self.encode_chunk(
                    chunk.index,
                    chunk.total,
                    chunk.is_final,
                    &chunk.data,
                    mask,
                )?]);
            }
            Operation::SetStateV2(..) => unreachable!(),
        };
        Ok(vec![self.frame(version, tag, &body, mask)?])
    }

    fn encode_chunk(
        &self,
        index: u32,
        total: u32,
        is_final: bool,
        data: &[u8],
        mask: Option<PayloadMask>,
    ) -> io::Result<Vec<u8>> {
        let mut body = Vec::with_capacity(CHUNK_HEADER_LEN - 16 + data.len());
        body.extend_from_slice(&index.to_le_bytes());
        body.extend_from_slice(&total.to_le_bytes());
        body.push(u8::from(is_final));
        body.extend_from_slice(data);
        self.frame(2, 8, &body, mask)
    }

    fn frame(
        &self,
        version: u16,
        tag: u8,
        body: &[u8],
        mask: Option<PayloadMask>,
    ) -> io::Result<Vec<u8>> {
        let len = u32::try_from(body.len() + 16).map_err(io::Error::other)?;
        if len > MAX_PAYLOAD_BYTES {
            return Err(payload_too_large());
        }
        let mut frame = Vec::with_capacity(HEADER_LEN + len as usize + 4);
        frame.extend_from_slice(MAGIC);
        frame.extend_from_slice(&version.to_le_bytes());
        frame.push(tag);
        frame.push(u8::from(mask.is_some()));
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&self.write_gen.to_le_bytes());
        frame.extend_from_slice(&self.file_id.to_le_bytes());
        frame.extend_from_slice(&self.write_gen.to_le_bytes());
        frame.extend_from_slice(body);
        if let Some(mask) = mask {
            mask.apply(
                DOMAIN_RECOVERY_LOG,
                self.write_gen,
                0,
                0,
                &mut frame[HEADER_LEN..],
            );
        }
        frame.extend_from_slice(&crc32(&frame).to_le_bytes());
        Ok(frame)
    }
}

fn payload_too_large() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "recovery payload too large")
}

fn encode_state(body: &mut Vec<u8>, state: &FileState) -> io::Result<()> {
    body.extend_from_slice(&state.logical_size.to_le_bytes());
    body.extend_from_slice(&state.modified_ns.to_le_bytes());
    encode_text(body, &state.path)?;
    body.extend_from_slice(
        &u32::try_from(state.zero_ranges.len())
            .map_err(io::Error::other)?
            .to_le_bytes(),
    );
    for &(start, count) in &state.zero_ranges {
        body.extend_from_slice(&start.to_le_bytes());
        body.extend_from_slice(&count.to_le_bytes());
    }
    Ok(())
}

fn encode_text(body: &mut Vec<u8>, value: &str) -> io::Result<()> {
    body.extend_from_slice(
        &u32::try_from(value.len())
            .map_err(io::Error::other)?
            .to_le_bytes(),
    );
    body.extend_from_slice(value.as_bytes());
    Ok(())
}

fn encode_metadata_extension(body: &mut Vec<u8>, metadata: StateMetadata) {
    body.extend_from_slice(&metadata.attributes.to_le_bytes());
    body.extend_from_slice(&metadata.created_ns.to_le_bytes());
    body.extend_from_slice(&metadata.accessed_ns.to_le_bytes());
}

fn path(root: &Path) -> PathBuf {
    root.join("data/file_meta.log")
}

pub(crate) fn append_batch<'a>(
    root: &Path,
    frames: impl IntoIterator<Item = &'a [u8]>,
    mask: Option<PayloadMask>,
) -> io::Result<()> {
    let path = path(root);
    let mut frames = frames.into_iter().peekable();
    if frames.peek().is_none() {
        return Ok(());
    }
    let mut len = match fs::metadata(&path) {
        Ok(info) if info.len() >= SEGMENT_ROTATE_BYTES => {
            rotate_segment(&path, mask)?;
            0
        }
        Ok(info) => info.len(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
        Err(error) => return Err(error),
    };
    while frames.peek().is_some() {
        let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
        while len < SEGMENT_ROTATE_BYTES {
            let Some(frame) = frames.next() else { break };
            file.write_all(frame)?;
            len += frame.len() as u64;
        }
        file.sync_all()?;
        sync_parent(&path)?;

        if frames.peek().is_some() {
            drop(file);
            rotate_segment(&path, mask)?;
            len = 0;
        }
    }
    Ok(())
}

fn rotate_segment(active: &Path, mask: Option<PayloadMask>) -> io::Result<()> {
    let mut max_write_gen = 0;
    let mut frames = FrameReader::new(File::open(active)?);
    frames
        .scan(|frame| {
            max_write_gen = max_write_gen.max(u64::from_le_bytes(field(frame, 16)));
            // Match replay's resynchronization even when a CRC-valid frame
            // has an invalid payload that conceals another frame.
            decode_record(frame, mask).is_some()
        })
        .map_err(|error| match error {
            PoolError::Io(error) => error,
            error => io::Error::new(io::ErrorKind::InvalidData, error),
        })?;
    drop(frames);

    // Appenders are serialized by the recovery log lock. Leave any previous
    // archive with this generation intact, including after an interrupted write.
    let stem = format!("file_meta_{max_write_gen:016x}");
    for ordinal in 0u64.. {
        let name = if ordinal == 0 {
            format!("{stem}.log")
        } else {
            format!("{stem}_{ordinal:016x}.log")
        };
        let closed = active.with_file_name(name);
        match fs::symlink_metadata(&closed) {
            Ok(_) => continue,
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        rename_durable(active, &closed, false)?;
        return sync_parent(&closed);
    }
    unreachable!()
}

fn segment_key(name: &str) -> Option<(u64, u64)> {
    fn hex(value: &str) -> Option<u64> {
        (value.len() == 16 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| u64::from_str_radix(value, 16).ok())
            .flatten()
    }

    let stem = name.strip_prefix("file_meta_")?.strip_suffix(".log")?;
    match stem.split_once('_') {
        Some((generation, ordinal)) => Some((hex(generation)?, hex(ordinal)?)),
        None => Some((hex(stem)?, 0)),
    }
}

fn closed_segments(root: &Path) -> io::Result<Vec<((u64, u64), PathBuf)>> {
    let entries = match fs::read_dir(root.join("data")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut segments = Vec::new();
    for entry in entries {
        let entry = entry?;
        if let Some(key) = entry.file_name().to_str().and_then(segment_key) {
            if entry.file_type()?.is_file() {
                segments.push((key, entry.path()));
            }
        }
    }
    segments.sort_unstable();
    Ok(segments)
}

pub(crate) fn prune_segments(root: &Path, cutoff: u64) -> io::Result<()> {
    if cutoff == 0 {
        return Ok(());
    }
    for (_, segment) in closed_segments(root)?
        .into_iter()
        .take_while(|((max_write_gen, _), _)| *max_write_gen < cutoff)
    {
        crate::meta::remove_if_present(&segment)?;
        sync_parent(&segment)?;
    }
    Ok(())
}

#[allow(dead_code)] // Compatibility wrapper for callers that need collected records.
pub(crate) fn scan_recovery_log(
    root: &Path,
    mask: Option<PayloadMask>,
) -> Result<(Vec<Record>, u64)> {
    let mut records = Vec::new();
    let skipped = scan_recovery_log_streaming(root, mask, |record| records.push(record))?;
    Ok((records, skipped))
}

pub(crate) fn scan_recovery_log_streaming(
    root: &Path,
    mask: Option<PayloadMask>,
    mut on_record: impl FnMut(Record),
) -> Result<u64> {
    scan_frames(root, |frame| {
        let Some(record) = decode_record(frame, mask) else {
            return false;
        };
        on_record(record);
        true
    })
}

pub(crate) fn check_supported_version(root: &Path) -> Result<()> {
    scan_frames(root, |_| true)?;
    Ok(())
}

fn scan_frames(root: &Path, mut accept: impl FnMut(&mut [u8]) -> bool) -> Result<u64> {
    let mut skipped = 0;
    for (segment, active) in closed_segments(root)?
        .into_iter()
        .map(|(_, segment)| (segment, false))
        .chain([(path(root), true)])
    {
        let file = match File::open(segment) {
            Ok(file) => file,
            Err(error) if active && error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        skipped += FrameReader::new(file).scan(&mut accept)?;
    }
    Ok(skipped)
}

struct FrameReader {
    reader: BufReader<File>,
    bytes: Vec<u8>,
    start: usize,
    eof: bool,
}

impl FrameReader {
    fn new(file: File) -> Self {
        Self {
            reader: BufReader::with_capacity(READER_CAPACITY, file),
            bytes: Vec::with_capacity(READER_CAPACITY),
            start: 0,
            eof: false,
        }
    }

    fn fill(&mut self, needed: usize) -> io::Result<bool> {
        if self.bytes.len() - self.start < needed && !self.eof {
            self.bytes.copy_within(self.start.., 0);
            self.bytes.truncate(self.bytes.len() - self.start);
            self.start = 0;
            let target = needed.max(READER_CAPACITY);
            while self.bytes.len() < needed {
                let available = match self.reader.fill_buf() {
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    result => result?,
                };
                if available.is_empty() {
                    self.eof = true;
                    break;
                }
                let count = available.len().min(target - self.bytes.len());
                self.bytes.extend_from_slice(&available[..count]);
                self.reader.consume(count);
            }
        }
        Ok(self.bytes.len() - self.start >= needed)
    }

    fn frame_len(&mut self) -> io::Result<Option<usize>> {
        if !self.fill(HEADER_LEN)? {
            return Ok(None);
        }
        let header = &self.bytes[self.start..];
        let payload_len = u32::from_le_bytes(field(header, 12));
        if &header[..MAGIC.len()] != MAGIC || payload_len > MAX_PAYLOAD_BYTES {
            return Ok(None);
        }
        let end = HEADER_LEN + payload_len as usize;
        if !self.fill(end + 4)? {
            return Ok(None);
        }
        let bytes = &self.bytes[self.start..];
        Ok((crc32(&bytes[..end]) == u32::from_le_bytes(field(bytes, end))).then_some(end))
    }

    fn seek_magic(&mut self) -> io::Result<()> {
        while self.fill(MAGIC.len())? {
            let remaining = &self.bytes[self.start..];
            if let Some(next) = remaining
                .windows(MAGIC.len())
                .position(|bytes| bytes == MAGIC)
            {
                self.start += next;
                return Ok(());
            }
            // Retain possible magic bytes split across two reads.
            self.start += remaining.len() - (MAGIC.len() - 1);
        }
        self.start = self.bytes.len();
        Ok(())
    }

    fn scan(&mut self, mut accept: impl FnMut(&mut [u8]) -> bool) -> Result<u64> {
        let mut skipped = 0;
        while self.fill(1)? {
            if let Some(len) = self.frame_len()? {
                let frame = &mut self.bytes[self.start..self.start + len];
                let version = u16::from_le_bytes(field(frame, 8));
                if !matches!(version, 1 | 2) {
                    return Err(PoolError::InvalidConfig(format!(
                        "unsupported recovery log version {version}"
                    )));
                }
                if accept(frame) {
                    self.start += len + 4;
                    continue;
                }
            }
            skipped += 1;
            self.start += 1;
            self.seek_magic()?;
        }
        Ok(skipped)
    }
}

fn decode_record(frame: &mut [u8], mask: Option<PayloadMask>) -> Option<Record> {
    if frame[11] != u8::from(mask.is_some()) || frame.len() < HEADER_LEN + 16 {
        return None;
    }
    let seq = u64::from_le_bytes(field(frame, 16));
    let version = u16::from_le_bytes(field(frame, 8));
    let op = frame[10];
    let payload = &mut frame[HEADER_LEN..];
    if let Some(mask) = mask {
        mask.apply(DOMAIN_RECOVERY_LOG, seq, 0, 0, payload);
    }
    let record = decode_payload(payload, version, op, seq);
    if record.is_none() {
        // Failed candidates are searched again in their original on-disk form.
        if let Some(mask) = mask {
            mask.apply(DOMAIN_RECOVERY_LOG, seq, 0, 0, payload);
        }
    }
    record
}

fn decode_payload(payload: &[u8], version: u16, op: u8, seq: u64) -> Option<Record> {
    let file_id = u64::from_le_bytes(field(payload, 0));
    let write_gen = u64::from_le_bytes(field(payload, 8));
    if !(1..i64::MAX as u64).contains(&file_id)
        || (file_id == 1 && (version, op) != (2, 6))
        || !(1..i64::MAX as u64).contains(&write_gen)
        || write_gen != seq
    {
        return None;
    }
    let op = match (version, op) {
        (1, 1) => Operation::SetState(decode_state(&payload[16..])?),
        (1, 2) if payload.len() == 24 => {
            let size = u64::from_le_bytes(field(payload, 16));
            if size > i64::MAX as u64 {
                return None;
            }
            Operation::Truncate(size)
        }
        (1, 3) if payload.len() == 16 => Operation::Delete,
        (1, 4) => Operation::Rename(decode_rename(payload, file_id)?),
        (2, 5) => decode_state_v2(&payload[16..])?,
        (2, 6) => Operation::DirCreate(decode_directory(&payload[16..], file_id)?),
        (2, 7) if payload.len() == 16 => Operation::DirDelete,
        (2, 8) => {
            let data = payload.get(CHUNK_HEADER_LEN..)?;
            if data.is_empty() || data.len() > CHUNK_DATA_BYTES || payload[24] > 1 {
                return None;
            }
            Operation::SetStateChunk(StateChunk {
                index: u32::from_le_bytes(field(payload, 16)),
                total: u32::from_le_bytes(field(payload, 20)),
                is_final: payload[24] == 1,
                data: data.to_vec(),
            })
        }
        _ => return None,
    };
    Some(Record {
        file_id,
        write_gen,
        op,
    })
}

fn decode_rename(payload: &[u8], file_id: u64) -> Option<RenameState> {
    let name = payload.get(45..)?;
    if name.len() != u32::from_le_bytes(field(payload, 41)) as usize {
        return None;
    }
    let replaced = u64::from_le_bytes(field(payload, 33));
    let state = RenameState {
        parent_id: u64::from_le_bytes(field(payload, 16)),
        kind: payload[24],
        modified_ns: i64::from_le_bytes(field(payload, 25)),
        name: std::str::from_utf8(name).ok()?.to_owned(),
        replaced_id: (replaced != 0).then_some(replaced),
    };
    state.is_valid(file_id).then_some(state)
}

fn decode_state_v2(body: &[u8]) -> Option<Operation> {
    let (state, metadata) = body.split_at_checked(body.len().checked_sub(20)?)?;
    let state = decode_state(state)?;
    let metadata = decode_metadata_extension(metadata, state.modified_ns);
    Some(Operation::SetStateV2(state, metadata))
}

fn decode_metadata_extension(bytes: &[u8], modified_ns: i64) -> StateMetadata {
    StateMetadata {
        attributes: u32::from_le_bytes(field(bytes, 0)),
        created_ns: i64::from_le_bytes(field(bytes, 4)),
        accessed_ns: i64::from_le_bytes(field(bytes, 12)),
        modified_ns,
    }
}

fn decode_directory(body: &[u8], file_id: u64) -> Option<DirectoryState> {
    let name = body.get(40..)?;
    if name.len() != u32::from_le_bytes(field(body, 36)) as usize {
        return None;
    }
    let state = DirectoryState {
        parent_id: u64::from_le_bytes(field(body, 0)),
        metadata: decode_metadata_extension(&body[16..36], i64::from_le_bytes(field(body, 8))),
        name: std::str::from_utf8(name).ok()?.to_owned(),
    };
    state.is_valid(file_id).then_some(state)
}

fn decode_state(payload: &[u8]) -> Option<FileState> {
    payload.get(..24)?;
    let logical_size = u64::from_le_bytes(field(payload, 0));
    if logical_size > i64::MAX as u64 {
        return None;
    }
    let modified_ns = i64::from_le_bytes(field(payload, 8));
    let path_end = 20usize.checked_add(u32::from_le_bytes(field(payload, 16)) as usize)?;
    let range_start = path_end.checked_add(4)?;
    let ranges = payload.get(range_start..)?;
    let count = u32::from_le_bytes(field(payload, path_end)) as usize;
    let (ranges, remainder) = ranges.as_chunks::<16>();
    if !remainder.is_empty() || ranges.len() != count {
        return None;
    }
    let path = std::str::from_utf8(&payload[20..path_end]).ok()?.to_owned();
    let mut zero_ranges = Vec::with_capacity(count);
    let mut previous_end = 0;
    for range in ranges {
        let start = u64::from_le_bytes(field(range, 0));
        let count = u64::from_le_bytes(field(range, 8));
        if count == 0 || start < previous_end {
            return None;
        }
        previous_end = start.checked_add(count)?;
        zero_ranges.push((start, count));
    }
    Some(FileState {
        logical_size,
        modified_ns,
        path,
        zero_ranges,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_encoder_and_decoder_respect_payload_limit() {
        let byte_limit = MAX_PAYLOAD_BYTES as usize;
        let count = (byte_limit - 60) / 16;
        let path_len = byte_limit - 60 - count * 16;
        let metadata = StateMetadata {
            attributes: 3,
            created_ns: -42,
            modified_ns: -17,
            accessed_ns: 9,
        };
        for (extra, expected_frames) in [(-1, 1), (0, 1), (1, 5)] {
            let path = "a".repeat((path_len as isize + extra) as usize);
            let record = Record {
                file_id: 2,
                write_gen: 3,
                op: Operation::SetStateV2(
                    FileState {
                        logical_size: 1 << 40,
                        modified_ns: metadata.modified_ns,
                        path: path.clone(),
                        zero_ranges: (0..count as u64).map(|idx| (idx * 2, 1)).collect(),
                    },
                    metadata,
                ),
            };
            let mask = Some(PayloadMask::from_hex(&"12".repeat(32)).unwrap());
            let frames = record.encode_frames(mask).unwrap();
            assert_eq!(frames.len(), expected_frames);
            let mut chunks = std::collections::BTreeMap::new();
            let mut state = None;
            for mut frame in frames {
                let full_len = frame.len() - 4;
                assert_eq!(
                    u32::from_le_bytes(field(&frame, full_len)),
                    crc32(&frame[..full_len])
                );
                let payload_len = u32::from_le_bytes(field(&frame, 12)) as usize;
                assert!(payload_len <= byte_limit);
                assert_eq!(frame.len(), payload_len + HEADER_LEN + 4);
                let decoded = decode_record(&mut frame[..full_len], mask).unwrap();
                assert_eq!((decoded.file_id, decoded.write_gen), (2, 3));
                if let Operation::SetStateChunk(chunk) = decoded.op {
                    assert!(payload_len <= 4 * 1024 * 1024);
                    assert!(chunks.insert(chunk.index, chunk).is_none());
                } else {
                    assert_eq!(payload_len, (byte_limit as isize + extra) as usize);
                    state = Some(decoded.op);
                }
            }
            let state = state.or_else(|| StateChunk::assemble(chunks)).unwrap();
            let Operation::SetStateV2(state, observed) = state else {
                panic!("expected V2 state");
            };
            assert_eq!(observed, metadata);
            assert_eq!(state.path, path);
            assert_eq!(state.logical_size, 1 << 40);
            assert_eq!(state.zero_ranges.len(), count);
            assert_eq!(state.zero_ranges.last(), Some(&((count as u64 - 1) * 2, 1)));
        }
    }
}
