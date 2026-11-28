use std::borrow::Cow;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use lru::LruCache;

use crate::mask::{PayloadMask, DOMAIN_TAIL};
use crate::meta::remove_if_present;

const MAX_DIRTY_BYTES: usize = 16 * 1024 * 1024;
const MAX_DIRTY_FILES: usize = 256;

// Every cached tail is dirty. Clean tails are read from SSD on demand.
pub(crate) struct TailCache {
    buffers: LruCache<u64, Vec<u8>>,
    bytes: usize,
}

impl TailCache {
    pub(crate) fn new() -> Self {
        Self {
            buffers: LruCache::unbounded(),
            bytes: 0,
        }
    }

    pub(crate) fn get(&mut self, id: u64) -> Option<&[u8]> {
        self.buffers.get(&id).map(Vec::as_slice)
    }

    pub(crate) fn peek(&self, id: u64) -> Option<&[u8]> {
        self.buffers.peek(&id).map(Vec::as_slice)
    }

    pub(crate) fn take(&mut self, id: u64) -> Option<Vec<u8>> {
        let data = self.buffers.pop(&id)?;
        self.bytes -= data.capacity();
        Some(data)
    }

    pub(crate) fn insert(&mut self, id: u64, data: Vec<u8>) {
        let capacity = data.capacity();
        let previous = self.buffers.put(id, data);
        self.bytes += capacity;
        self.bytes -= previous.map_or(0, |buffer| buffer.capacity());
    }

    pub(crate) fn over_limit(&self) -> Option<u64> {
        if self.bytes > MAX_DIRTY_BYTES || self.buffers.len() > MAX_DIRTY_FILES {
            return self.buffers.peek_lru().map(|(&id, _)| id);
        }
        None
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
    fs::create_dir_all(path.parent().unwrap())?;
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    let mut bytes = Cow::Borrowed(data);
    if let Some(mask) = mask {
        mask.apply(DOMAIN_TAIL, id, 0, 0, bytes.to_mut());
    }
    file.write_all(&bytes)?;
    file.sync_all()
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
