use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Instant;

use lru::LruCache;

use crate::io::{read_positioned, write_positioned};
use crate::mask::{PayloadMask, DOMAIN_STAGE};
use crate::meta::remove_if_present;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DirtyLocation {
    Ram,
    Stage,
}

pub(crate) type StripeKey = (u64, u64);

#[derive(Clone, Copy)]
pub(crate) struct DirtyEntry {
    pub location: DirtyLocation,
    pub write_gen: u64,
    pub dirty_since: Instant,
}

pub(crate) fn path(root: &Path, id: u64) -> PathBuf {
    root.join("stage")
        .join(format!("{:02x}", id & 0xff))
        .join(format!("{id:016x}.stg"))
}

pub(crate) struct StageStore {
    root: PathBuf,
    mask: Option<PayloadMask>,
    files: LruCache<u64, File>,
    dirty: BTreeSet<u64>,
    read_only: bool,
}

impl StageStore {
    pub(crate) fn new(root: PathBuf, mask: Option<PayloadMask>) -> Self {
        Self {
            root,
            mask,
            files: LruCache::new(NonZeroUsize::new(64).unwrap()),
            dirty: BTreeSet::new(),
            read_only: false,
        }
    }

    pub(crate) fn read_only(root: PathBuf, mask: Option<PayloadMask>) -> Self {
        Self { read_only: true, ..Self::new(root, mask) }
    }

    fn file(&mut self, id: u64, create: bool) -> io::Result<&File> {
        if !self.files.contains(&id) {
            let path = path(&self.root, id);
            let mut options = OpenOptions::new();
            options.read(true).write(!self.read_only);
            let file = match options.open(&path) {
                Err(err) if create && err.kind() == io::ErrorKind::NotFound => {
                    fs::create_dir_all(path.parent().unwrap())?;
                    let file = options.create_new(true).open(path)?;
                    mark_sparse(&file);
                    file
                }
                result => result?,
            };
            self.files.put(id, file);
        }
        Ok(self.files.get(&id).unwrap())
    }

    // The caller must select a range within a written stripe using the dirty or clean cache index.
    pub(crate) fn read(&mut self, id: u64, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let mask = self.mask;
        let file = self.file(id, false)?;
        let mut filled = 0;
        while filled < buf.len() {
            match read_positioned(file, &mut buf[filled..], offset + filled as u64) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(len) => filled += len,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        if let Some(mask) = mask {
            mask.apply(DOMAIN_STAGE, id, 0, offset, buf);
        }
        Ok(())
    }

    pub(crate) fn write(&mut self, id: u64, mut offset: u64, data: &[u8]) -> io::Result<()> {
        let mut bytes = Cow::Borrowed(data);
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_STAGE, id, 0, offset, bytes.to_mut());
        }
        let mut data = bytes.as_ref();
        self.dirty.insert(id);
        let file = self.file(id, true)?;
        while !data.is_empty() {
            match write_positioned(file, data, offset) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(len) => {
                    offset += len as u64;
                    data = &data[len..];
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    pub(crate) fn sync(&mut self, id: u64) -> io::Result<()> {
        if self.dirty.contains(&id) {
            self.file(id, false)?.sync_all()?;
            let path = path(&self.root, id);
            crate::io::sync_parent(&path)?;
            let bucket = path.parent().unwrap();
            crate::io::sync_parent(bucket)?;
            crate::io::sync_parent(bucket.parent().unwrap())?;
            self.dirty.remove(&id);
        }
        Ok(())
    }

    pub(crate) fn trim(&mut self, id: u64, used_end: u64) -> io::Result<()> {
        if used_end == 0 {
            self.files.pop(&id);
            remove_if_present(&path(&self.root, id))?;
            self.dirty.remove(&id);
        } else {
            let file = self.file(id, false)?;
            if file.metadata()?.len() > used_end {
                file.set_len(used_end)?;
            }
        }
        Ok(())
    }

    pub(crate) fn punch(&mut self, id: u64, start: u64, end: u64) {
        if let Ok(file) = self.file(id, false) {
            punch_file(file, start, end);
        }
    }

    pub(crate) fn close(&mut self) {
        self.files.clear();
    }
}

#[cfg(windows)]
fn mark_sparse(file: &File) {
    use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;
    ioctl(file, FSCTL_SET_SPARSE, std::ptr::null(), 0);
}

#[cfg(windows)]
fn punch_file(file: &File, start: u64, end: u64) {
    use windows_sys::Win32::System::Ioctl::{FILE_ZERO_DATA_INFORMATION, FSCTL_SET_ZERO_DATA};

    let range = FILE_ZERO_DATA_INFORMATION {
        FileOffset: start as i64,
        BeyondFinalZero: end as i64,
    };
    ioctl(
        file,
        FSCTL_SET_ZERO_DATA,
        (&raw const range).cast(),
        size_of_val(&range) as u32,
    );
}

#[cfg(windows)]
fn ioctl(file: &File, code: u32, input: *const std::ffi::c_void, len: u32) {
    use std::os::windows::io::AsRawHandle;
    use std::ptr::null_mut;

    use windows_sys::Win32::System::IO::DeviceIoControl;

    let mut returned = 0;
    // The handle is synchronous and the input and output pointers live through the call.
    // Filesystems without sparse support still reclaim space on trim or deletion.
    unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            code,
            input,
            len,
            null_mut(),
            0,
            &mut returned,
            null_mut(),
        );
    }
}

#[cfg(not(windows))]
fn mark_sparse(_: &File) {}

#[cfg(not(windows))]
fn punch_file(_: &File, _: u64, _: u64) {}
