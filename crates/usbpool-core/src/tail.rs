use std::borrow::Cow;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use lru::LruCache;

use crate::mask::{PayloadMask, DOMAIN_TAIL};
use crate::meta::remove_if_present;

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

pub(crate) fn read(
    root: &Path,
    mask: Option<&PayloadMask>,
    id: u64,
    offset: u64,
    buf: &mut [u8],
) -> io::Result<()> {
    let mut file = File::open(path(root, id))?;
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)?;
    if let Some(mask) = mask {
        mask.apply(DOMAIN_TAIL, id, 0, offset, buf);
    }
    Ok(())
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
