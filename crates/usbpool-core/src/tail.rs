use std::borrow::Cow;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use lru::LruCache;

use crate::mask::{PayloadMask, DOMAIN_TAIL};
use crate::meta::{remove_if_present, LocalTailMeta};
use crate::pack::crc32_update;
use crate::Result;

pub(crate) struct TailEntry {
    pub data: Vec<u8>,
    pub dirty: bool,
}

pub(crate) struct TailCache {
    buffers: LruCache<u64, TailEntry>,
    dirty_bytes: u64,
    clean_bytes: u64,
    dirty_count: usize,
}

impl TailCache {
    pub(crate) fn new() -> Self {
        Self {
            buffers: LruCache::unbounded(),
            dirty_bytes: 0,
            clean_bytes: 0,
            dirty_count: 0,
        }
    }

    pub(crate) fn get(&mut self, id: u64) -> Option<&TailEntry> {
        self.buffers.get(&id)
    }

    pub(crate) fn peek(&self, id: u64) -> Option<&TailEntry> {
        self.buffers.peek(&id)
    }

    pub(crate) fn remove(&mut self, id: u64) -> Option<TailEntry> {
        let entry = self.buffers.pop(&id)?;
        let bytes = if entry.dirty {
            self.dirty_count -= 1;
            &mut self.dirty_bytes
        } else {
            &mut self.clean_bytes
        };
        *bytes -= entry.data.capacity() as u64;
        Some(entry)
    }

    pub(crate) fn insert_dirty(&mut self, id: u64, data: Vec<u8>) {
        self.remove(id);
        self.dirty_bytes += data.capacity() as u64;
        self.dirty_count += 1;
        self.buffers.put(id, TailEntry { data, dirty: true });
    }

    pub(crate) fn insert_clean(&mut self, id: u64, data: Vec<u8>) {
        self.remove(id);
        self.clean_bytes += data.capacity() as u64;
        self.buffers.put(id, TailEntry { data, dirty: false });
    }

    pub(crate) fn mark_clean(&mut self, id: u64) {
        if self.peek(id).is_some_and(|entry| entry.dirty) {
            let entry = self.remove(id).unwrap();
            self.insert_clean(id, entry.data);
        }
    }

    pub(crate) fn pop_lru_clean_except(&mut self, keep: Option<u64>) -> bool {
        if self.clean_bytes == 0 {
            return false;
        }
        let id = self
            .buffers
            .iter()
            .rev()
            .find(|(id, entry)| Some(**id) != keep && !entry.dirty)
            .map(|(&id, _)| id);
        id.is_some_and(|id| self.remove(id).is_some())
    }

    pub(crate) fn dirty_bytes(&self) -> u64 {
        self.dirty_bytes
    }

    pub(crate) fn clean_bytes(&self) -> u64 {
        self.clean_bytes
    }

    pub(crate) fn total_bytes(&self) -> u64 {
        self.dirty_bytes + self.clean_bytes
    }

    pub(crate) fn dirty_count(&self) -> usize {
        self.dirty_count
    }

    pub(crate) fn oldest_dirty_matching(
        &self,
        mut include: impl FnMut(u64) -> bool,
    ) -> Option<u64> {
        self.dirty_ids().rev().find(|&id| include(id))
    }

    pub(crate) fn dirty_ids(&self) -> impl DoubleEndedIterator<Item = u64> + '_ {
        self.buffers
            .iter()
            .filter(|(_, entry)| entry.dirty)
            .map(|(&id, _)| id)
    }
}

pub(crate) fn path(root: &Path, id: u64) -> PathBuf {
    root.join("tails")
        .join(format!("{:02x}", id & 0xff))
        .join(format!("{id:016x}.tail"))
}

pub(crate) fn tail_checksum(
    pool_id: &str,
    file_id: u64,
    file_offset: u64,
    tail_len: u64,
    write_gen: u64,
    data: &[u8],
) -> u32 {
    let crc = crc32_update(!0, pool_id.as_bytes());
    let crc = crc32_update(crc, &file_id.to_le_bytes());
    let crc = crc32_update(crc, &file_offset.to_le_bytes());
    let crc = crc32_update(crc, &tail_len.to_le_bytes());
    let crc = crc32_update(crc, &write_gen.to_le_bytes());
    !crc32_update(crc, data)
}

#[derive(Default)]
pub(crate) struct TailReadBytes {
    pub file_read: u64,
    pub verified: u64,
}

#[derive(Debug)]
pub(crate) enum TailVerifyOutcome {
    Valid(Vec<u8>),
    UnverifiedLegacy(Vec<u8>),
    Corrupt(String),
    IoError(io::Error),
}

impl TailVerifyOutcome {
    pub(crate) fn into_read_result(self) -> Result<(Vec<u8>, bool)> {
        match self {
            Self::Valid(data) => Ok((data, true)),
            Self::UnverifiedLegacy(data) => Ok((data, false)),
            Self::Corrupt(reason) => Err(io::Error::new(io::ErrorKind::InvalidData, reason).into()),
            Self::IoError(error) => Err(error.into()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_local_tail(
    root: &Path,
    mask: Option<&PayloadMask>,
    pool_id: &str,
    id: u64,
    expected_offset: u64,
    expected_len: usize,
    meta: Option<LocalTailMeta>,
    bytes: &mut TailReadBytes,
) -> TailVerifyOutcome {
    use TailVerifyOutcome::*;

    let mut file = match File::open(path(root, id)) {
        Ok(file) => file,
        Err(error) => return IoError(error),
    };
    match file.metadata() {
        Ok(info) if !info.is_file() => {
            return IoError(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("local tail is not a regular file for file {id}"),
            ))
        }
        Ok(info) if info.len() != expected_len as u64 => {
            return Corrupt(format!("local tail length mismatch for file {id}"));
        }
        Ok(_) => {}
        Err(error) => return IoError(error),
    }
    let mut data = vec![0; expected_len];
    let mut reader = (&mut file).take(expected_len as u64);
    let result = reader.read_exact(&mut data);
    bytes.file_read = expected_len as u64 - reader.limit();
    if let Err(error) = result {
        return IoError(error);
    }
    if let Some(mask) = mask {
        mask.apply(DOMAIN_TAIL, id, 0, 0, &mut data);
    }
    let Some(record) = meta else {
        return UnverifiedLegacy(data);
    };
    if record.file_offset != expected_offset || record.tail_len != expected_len as u64 {
        return Corrupt(format!("local tail metadata mismatch for file {id}"));
    }
    let Some(expected) = record.crc32 else {
        return UnverifiedLegacy(data);
    };
    if !(1..i64::MAX as u64).contains(&record.write_gen) {
        return Corrupt(format!("invalid local tail write generation for file {id}"));
    }
    bytes.verified = data.len() as u64;
    let actual = tail_checksum(
        pool_id,
        id,
        expected_offset,
        expected_len as u64,
        record.write_gen,
        &data,
    );
    if actual != expected {
        return Corrupt(format!("local tail CRC32 mismatch for file {id}"));
    }
    Valid(data)
}

pub(crate) fn read_verified(
    root: &Path,
    mask: Option<&PayloadMask>,
    pool_id: &str,
    id: u64,
    expected_offset: u64,
    expected_len: usize,
    meta: Option<LocalTailMeta>,
) -> Result<(Vec<u8>, bool)> {
    verify_local_tail(
        root,
        mask,
        pool_id,
        id,
        expected_offset,
        expected_len,
        meta,
        &mut TailReadBytes::default(),
    )
    .into_read_result()
}

pub(crate) fn replace(
    root: &Path,
    mask: Option<&PayloadMask>,
    id: u64,
    data: &[u8],
) -> io::Result<()> {
    let path = path(root, id);
    if data.is_empty() {
        return remove_if_present(&path);
    }
    let mut bytes = Cow::Borrowed(data);
    if let Some(mask) = mask {
        mask.apply(DOMAIN_TAIL, id, 0, 0, bytes.to_mut());
    }
    crate::io::write_atomic(&path, &bytes, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s01_tail_replace_preserves_the_previous_file_when_temp_creation_fails() {
        // S-01. If the temporary file cannot be written, the old durable
        // payload must survive. A retry must replace it and consume the temp.
        let root = tempfile::tempdir().unwrap();
        let id = 7;
        let path = path(root.path(), id);
        let temp = path.with_extension("tail.tmp");
        let old = b"committed tail";
        let new = b"replacement";
        replace(root.path(), None, id, old).unwrap();
        fs::create_dir(&temp).unwrap();
        assert!(replace(root.path(), None, id, new).is_err());
        assert_eq!(fs::read(&path).unwrap(), old);

        fs::remove_dir(&temp).unwrap();
        replace(root.path(), None, id, new).unwrap();
        assert_eq!(fs::read(&path).unwrap(), new);
        assert!(!temp.exists());
    }
}

pub(crate) fn files(
    root: &Path,
    directory: &str,
    extension: &str,
) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut files = Vec::new();
    let buckets = match fs::read_dir(root.join(directory)) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(files),
        Err(err) => return Err(err),
    };
    for bucket in buckets {
        let bucket = bucket?;
        if !bucket.file_type()?.is_dir() {
            continue;
        }
        for file in fs::read_dir(bucket.path())? {
            let file = file?;
            let path = file.path();
            if file.file_type()?.is_file()
                && path.extension().and_then(|ext| ext.to_str()) == Some(extension)
            {
                if let Some(id) = path
                    .file_stem()
                    .and_then(|name| name.to_str())
                    .and_then(|name| u64::from_str_radix(name, 16).ok())
                {
                    files.push((id, path));
                }
            }
        }
    }
    Ok(files)
}
