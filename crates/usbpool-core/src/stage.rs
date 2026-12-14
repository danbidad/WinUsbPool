use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use lru::LruCache;

use crate::io::{read_positioned, write_positioned};
use crate::mask::{DOMAIN_STAGE, PayloadMask};
use crate::meta::{remove_if_present, StripeExtent};
use crate::pack::crc32_update;

const VERIFIED_CACHE_CAP_BYTES: usize = 16 * 1024 * 1024;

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
    pub crc32: Option<u32>,
    pub dirty_since: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct CleanStageEntry {
    pub source: StripeExtent,
    pub write_gen: u64,
    pub crc32: u32,
}

impl CleanStageEntry {
    pub(crate) fn checksum(pool_id: &str, (id, idx): StripeKey, write_gen: u64, data: &[u8]) -> u32 {
        Self::bind_generation(stripe_checksum(pool_id, id, idx, data), write_gen)
    }

    pub(crate) fn bind_generation(crc32: u32, write_gen: u64) -> u32 {
        !crc32_update(!crc32, &write_gen.to_le_bytes())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct StageReadOutcome {
    pub checksum_ok: bool,
    pub requested_bytes: u64,
    pub file_read_bytes: u64,
    pub verified_bytes: u64,
    pub cache_hit_bytes: u64,
}

pub(crate) fn stripe_checksum(pool_id: &str, id: u64, idx: u64, data: &[u8]) -> u32 {
    let crc = crc32_update(!0, pool_id.as_bytes());
    let crc = crc32_update(crc, &id.to_le_bytes());
    let crc = crc32_update(crc, &idx.to_le_bytes());
    !crc32_update(crc, data)
}

pub(crate) fn path(root: &Path, id: u64) -> PathBuf {
    root.join("stage")
        .join(format!("{:02x}", id & 0xff))
        .join(format!("{id:016x}.stg"))
}

pub(crate) struct CleanStageRead {
    file: Result<File, PathBuf>,
    mask: Option<PayloadMask>,
}

impl CleanStageRead {
    pub(crate) fn verify(
        self,
        pool_id: &str,
        key: StripeKey,
        entry: CleanStageEntry,
        buf: &mut [u8],
    ) -> io::Result<(File, bool)> {
        let file = match self.file {
            Ok(file) => file,
            Err(path) => File::open(path)?,
        };
        read_payload(&file, self.mask, key.0, key.1 * buf.len() as u64, buf)?;
        let valid = CleanStageEntry::checksum(pool_id, key, entry.write_gen, buf) == entry.crc32;
        Ok((file, valid))
    }
}

pub(crate) struct StageStore {
    root: PathBuf,
    mask: Option<PayloadMask>,
    files: LruCache<u64, File>,
    clean_read_file: Option<(u64, File)>,
    dirty: BTreeSet<u64>,
    read_only: bool,
    verify_buf: Vec<u8>,
    verified_cache: LruCache<(u64, u64, u64), Arc<[u8]>>,
    verified_cache_bytes: usize,
    verified_cache_cap_bytes: usize,
    verified_pool_id: String,
    verified_gens: HashMap<u64, VerifiedFile>,
}

struct VerifiedFile {
    stripe_size: usize,
    stripes: HashMap<u64, VerifiedStripe>,
}

struct VerifiedStripe {
    write_gen: u64,
    checksum: u32,
}

impl StageStore {
    pub(crate) fn new(root: PathBuf, mask: Option<PayloadMask>) -> Self {
        Self {
            root,
            mask,
            files: LruCache::new(NonZeroUsize::new(64).unwrap()),
            clean_read_file: None,
            dirty: BTreeSet::new(),
            read_only: false,
            verify_buf: Vec::new(),
            verified_cache: LruCache::unbounded(),
            verified_cache_bytes: 0,
            verified_cache_cap_bytes: VERIFIED_CACHE_CAP_BYTES,
            verified_pool_id: String::new(),
            verified_gens: HashMap::new(),
        }
    }

    pub(crate) fn read_only(root: PathBuf, mask: Option<PayloadMask>) -> Self {
        Self {
            read_only: true,
            ..Self::new(root, mask)
        }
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
        read_payload(file, mask, id, offset, buf)
    }

    pub(crate) fn snapshot_clean_read(&mut self, id: u64) -> CleanStageRead {
        // This handle has its own cursor and is opened read-only. Open on a
        // cache miss only after releasing State.
        let file = if self.clean_read_file.as_ref().is_some_and(|&(file_id, _)| file_id == id) {
            Ok(self.clean_read_file.take().unwrap().1)
        } else {
            Err(path(&self.root, id))
        };
        CleanStageRead { file, mask: self.mask }
    }

    pub(crate) fn keep_clean_read_file(&mut self, id: u64, file: File) {
        self.clean_read_file = Some((id, file));
    }

    pub(crate) fn take_verify_buf(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.verify_buf)
    }

    pub(crate) fn keep_verify_buf(&mut self, buf: Vec<u8>) {
        if buf.capacity() > self.verify_buf.capacity() {
            self.verify_buf = buf;
        }
    }

    pub(crate) fn read_verified(
        &mut self,
        pool_id: &str,
        id: u64,
        idx: u64,
        stripe_size: usize,
        expected: u32,
        buf: &mut [u8],
    ) -> io::Result<bool> {
        self.read(id, idx * stripe_size as u64, buf)?;
        Ok(stripe_checksum(pool_id, id, idx, buf) == expected)
    }

    pub(crate) fn read_clean_slice(
        &mut self,
        pool_id: &str,
        key: StripeKey,
        stripe_size: usize,
        entry: CleanStageEntry,
        within: usize,
        out: &mut [u8],
    ) -> io::Result<bool> {
        let mut buf = std::mem::take(&mut self.verify_buf);
        buf.resize(stripe_size, 0);
        let (id, idx) = key;
        let result = self.read(id, idx * stripe_size as u64, &mut buf).map(|()| {
            let valid = CleanStageEntry::checksum(pool_id, key, entry.write_gen, &buf) == entry.crc32;
            if valid {
                out.copy_from_slice(&buf[within..][..out.len()]);
            }
            valid
        });
        self.verify_buf = buf;
        result
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_verified_slice(
        &mut self,
        pool_id: &str,
        id: u64,
        idx: u64,
        write_gen: u64,
        stripe_size: usize,
        expected: u32,
        in_stripe_offset: usize,
        out: &mut [u8],
    ) -> io::Result<StageReadOutcome> {
        let end = in_stripe_offset
            .checked_add(out.len())
            .filter(|&end| end <= stripe_size)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid stage slice"))?;
        let stripe_bytes = stripe_size as u64;
        let offset = idx
            .checked_mul(stripe_bytes)
            .filter(|&offset| stripe_bytes > 0 && offset.checked_add(stripe_bytes - 1).is_some())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid stage stripe"))?;
        let requested_bytes = out.len() as u64;
        let key = (id, idx, write_gen);

        // A cache entry is valid only for the pool, stripe layout, and CRC it verified.
        if self.verified_pool_id != pool_id {
            self.clear_verified_cache();
            pool_id.clone_into(&mut self.verified_pool_id);
        }
        if let Some(file) = self.verified_gens.get(&id) {
            if file.stripe_size != stripe_size {
                self.invalidate_verified_indices(id, 0, u64::MAX);
            } else if let Some(stripe) = file.stripes.get(&idx) {
                if stripe.write_gen == write_gen && stripe.checksum == expected {
                    let cached = self.verified_cache.get(&key).unwrap();
                    out.copy_from_slice(&cached[in_stripe_offset..end]);
                    return Ok(StageReadOutcome {
                        checksum_ok: true,
                        requested_bytes,
                        cache_hit_bytes: requested_bytes,
                        ..StageReadOutcome::default()
                    });
                }
                self.remove_verified_stripe(id, idx);
            }
        }

        let mut buf = std::mem::take(&mut self.verify_buf);
        buf.resize(stripe_size, 0);
        let result = self.read(id, offset, &mut buf);
        self.verify_buf = buf;
        result?;

        let checksum_ok = stripe_checksum(pool_id, id, idx, &self.verify_buf) == expected;
        if checksum_ok {
            out.copy_from_slice(&self.verify_buf[in_stripe_offset..end]);
            if stripe_size <= self.verified_cache_cap_bytes {
                self.evict_verified_to_fit(stripe_size);
                self.verified_cache
                    .put(key, Arc::from(self.verify_buf.as_slice()));
                self.verified_cache_bytes += stripe_size;
                self.verified_gens
                    .entry(id)
                    .or_insert_with(|| VerifiedFile {
                        stripe_size,
                        stripes: HashMap::new(),
                    })
                    .stripes
                    .insert(
                        idx,
                        VerifiedStripe {
                            write_gen,
                            checksum: expected,
                        },
                    );
            }
        }
        Ok(StageReadOutcome {
            checksum_ok,
            requested_bytes,
            file_read_bytes: stripe_bytes,
            verified_bytes: stripe_bytes,
            cache_hit_bytes: 0,
        })
    }

    pub(crate) fn set_verified_cache_cap_bytes(&mut self, cap_bytes: usize) {
        self.verified_cache_cap_bytes = cap_bytes;
        self.evict_verified_to_fit(0);
    }

    fn evict_verified_to_fit(&mut self, incoming_bytes: usize) {
        while self.verified_cache_bytes > self.verified_cache_cap_bytes - incoming_bytes {
            let ((id, idx, _), data) = self.verified_cache.pop_lru().unwrap();
            self.verified_cache_bytes -= data.len();
            self.forget_verified_stripe(id, idx);
        }
    }

    fn forget_verified_stripe(&mut self, id: u64, idx: u64) -> Option<VerifiedStripe> {
        let file = self.verified_gens.get_mut(&id)?;
        let stripe = file.stripes.remove(&idx);
        if file.stripes.is_empty() {
            self.verified_gens.remove(&id);
        }
        stripe
    }

    fn remove_verified_stripe(&mut self, id: u64, idx: u64) {
        if let Some(stripe) = self.forget_verified_stripe(id, idx) {
            let data = self
                .verified_cache
                .pop(&(id, idx, stripe.write_gen))
                .unwrap();
            self.verified_cache_bytes -= data.len();
        }
    }

    fn invalidate_verified_indices(&mut self, id: u64, first: u64, last: u64) {
        let Some(file) = self.verified_gens.get_mut(&id) else {
            return;
        };
        // Look up short ranges directly. For long ranges visit only this file's cached stripes.
        if last - first < file.stripes.len() as u64 {
            for idx in first..=last {
                self.remove_verified_stripe(id, idx);
            }
        } else {
            file.stripes.retain(|&idx, stripe| {
                if !(first..=last).contains(&idx) {
                    return true;
                }
                let data = self
                    .verified_cache
                    .pop(&(id, idx, stripe.write_gen))
                    .unwrap();
                self.verified_cache_bytes -= data.len();
                false
            });
            if file.stripes.is_empty() {
                self.verified_gens.remove(&id);
            }
        }
    }

    pub(crate) fn invalidate_verified_range(
        &mut self,
        id: u64,
        offset: u64,
        len: usize,
        stripe_size: usize,
    ) {
        if len == 0 {
            return;
        }
        if let Some(file) = self.verified_gens.get(&id) {
            if file.stripe_size == stripe_size {
                let stripe_bytes = stripe_size as u64;
                let last_byte = offset.saturating_add(len as u64 - 1);
                self.invalidate_verified_indices(
                    id,
                    offset / stripe_bytes,
                    last_byte / stripe_bytes,
                );
            } else {
                self.invalidate_verified_indices(id, 0, u64::MAX);
            }
        }
    }

    fn clear_verified_cache(&mut self) {
        self.verified_cache.clear();
        self.verified_gens.clear();
        self.verified_cache_bytes = 0;
    }

    pub(crate) fn write(&mut self, id: u64, mut offset: u64, data: &[u8]) -> io::Result<()> {
        // A failed write may already have changed part of the range.
        if let Some(file) = self.verified_gens.get(&id) {
            self.invalidate_verified_range(id, offset, data.len(), file.stripe_size);
        }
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
        if let Some(file) = self.verified_gens.get(&id) {
            self.invalidate_verified_indices(id, used_end / file.stripe_size as u64, u64::MAX);
        }
        if used_end == 0 {
            if self.clean_read_file.as_ref().is_some_and(|&(file_id, _)| file_id == id) {
                self.clean_read_file = None;
            }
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
        if start < end {
            if let Some(file) = self.verified_gens.get(&id) {
                let stripe_bytes = file.stripe_size as u64;
                self.invalidate_verified_indices(
                    id,
                    start / stripe_bytes,
                    (end - 1) / stripe_bytes,
                );
            }
        }
        if let Ok(file) = self.file(id, false) {
            punch_file(file, start, end);
        }
    }

    pub(crate) fn close(&mut self) {
        self.clear_verified_cache();
        self.files.clear();
        self.clean_read_file = None;
    }
}

fn read_payload(
    file: &File,
    mask: Option<PayloadMask>,
    id: u64,
    offset: u64,
    buf: &mut [u8],
) -> io::Result<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    const POOL_ID: &str = "stage-test";
    const ID: u64 = 7;
    const STRIPE_SIZE: usize = 4096;
    const STRIPE_BYTES: u64 = STRIPE_SIZE as u64;
    const SAMPLE_OFFSET: usize = 123;
    const SAMPLE_SIZE: usize = 64;

    fn store() -> (tempfile::TempDir, StageStore) {
        let dir = tempfile::tempdir().unwrap();
        let stage = StageStore::new(dir.path().to_path_buf(), None);
        (dir, stage)
    }

    fn read_sample(
        stage: &mut StageStore,
        id: u64,
        idx: u64,
        write_gen: u64,
        expected: &[u8],
    ) -> (StageReadOutcome, [u8; SAMPLE_SIZE]) {
        let mut out = [0xee; SAMPLE_SIZE];
        let outcome = stage
            .read_verified_slice(
                POOL_ID,
                id,
                idx,
                write_gen,
                STRIPE_SIZE,
                stripe_checksum(POOL_ID, id, idx, expected),
                SAMPLE_OFFSET,
                &mut out,
            )
            .unwrap();
        (outcome, out)
    }

    fn disk_read(checksum_ok: bool) -> StageReadOutcome {
        StageReadOutcome {
            checksum_ok,
            requested_bytes: SAMPLE_SIZE as u64,
            file_read_bytes: STRIPE_BYTES,
            verified_bytes: STRIPE_BYTES,
            cache_hit_bytes: 0,
        }
    }

    fn cache_hit() -> StageReadOutcome {
        StageReadOutcome {
            checksum_ok: true,
            requested_bytes: SAMPLE_SIZE as u64,
            file_read_bytes: 0,
            verified_bytes: 0,
            cache_hit_bytes: SAMPLE_SIZE as u64,
        }
    }

    #[test]
    fn first_small_read_verifies_full_stripe_then_hits_cache_16_times() {
        let (_dir, mut stage) = store();
        let data: Vec<u8> = (0..STRIPE_SIZE).map(|i| i as u8).collect();
        stage.write(ID, STRIPE_BYTES, &data).unwrap();

        let (first, out) = read_sample(&mut stage, ID, 1, 3, &data);
        assert_eq!(first, disk_read(true));
        assert_eq!(first.file_read_bytes, 64 * first.requested_bytes);
        assert_eq!(out, data[SAMPLE_OFFSET..SAMPLE_OFFSET + SAMPLE_SIZE]);

        for _ in 0..16 {
            let (outcome, repeated) = read_sample(&mut stage, ID, 1, 3, &data);
            assert_eq!(outcome, cache_hit());
            assert_eq!(repeated, out);
        }
    }

    #[test]
    fn write_invalidates_overlapping_stripes_across_generations() {
        let (_dir, mut stage) = store();
        let original = [1; STRIPE_SIZE];
        for idx in 0..3 {
            stage.write(ID, idx * STRIPE_BYTES, &original).unwrap();
            assert_eq!(
                read_sample(&mut stage, ID, idx, idx + 10, &original).0,
                disk_read(true)
            );
        }

        stage.write(ID, STRIPE_BYTES - 1, &[2, 3]).unwrap();
        assert_eq!(stage.verified_cache_bytes, STRIPE_SIZE);
        assert_eq!(
            read_sample(&mut stage, ID, 0, 10, &original).0,
            disk_read(false)
        );
        assert_eq!(
            read_sample(&mut stage, ID, 1, 11, &original).0,
            disk_read(false)
        );
        assert_eq!(read_sample(&mut stage, ID, 2, 12, &original).0, cache_hit());

        let mut updated = original;
        updated[0] = 3;
        assert_eq!(
            read_sample(&mut stage, ID, 1, 13, &updated).0,
            disk_read(true)
        );
        assert_eq!(read_sample(&mut stage, ID, 1, 13, &updated).0, cache_hit());
    }

    #[test]
    fn one_bit_corruption_outside_slice_is_detected_and_never_cached() {
        let (dir, mut stage) = store();
        let original = [0x5a; STRIPE_SIZE];
        stage.write(ID, 0, &original).unwrap();
        let file = OpenOptions::new()
            .write(true)
            .open(path(dir.path(), ID))
            .unwrap();
        assert_eq!(write_positioned(&file, &[original[0] ^ 1], 0).unwrap(), 1);

        for _ in 0..2 {
            let (outcome, out) = read_sample(&mut stage, ID, 0, 1, &original);
            assert_eq!(outcome, disk_read(false));
            assert_eq!(out, [0xee; SAMPLE_SIZE]);
            assert!(stage.verified_cache.is_empty());
            assert!(stage.verified_gens.is_empty());
        }

        assert_eq!(write_positioned(&file, &original[..1], 0).unwrap(), 1);
        assert_eq!(
            read_sample(&mut stage, ID, 0, 1, &original).0,
            disk_read(true)
        );
        assert_eq!(read_sample(&mut stage, ID, 0, 1, &original).0, cache_hit());
    }

    #[test]
    fn byte_cap_evicts_lru_and_oversize_reads_reuse_scratch() {
        let (_dir, mut stage) = store();
        let data = [7; STRIPE_SIZE];
        stage.set_verified_cache_cap_bytes(2 * STRIPE_SIZE);
        for idx in 0..3 {
            stage.write(ID, idx * STRIPE_BYTES, &data).unwrap();
        }

        assert_eq!(read_sample(&mut stage, ID, 0, 1, &data).0, disk_read(true));
        let scratch = stage.verify_buf.as_ptr();
        assert_eq!(read_sample(&mut stage, ID, 1, 1, &data).0, disk_read(true));
        assert_eq!(read_sample(&mut stage, ID, 0, 1, &data).0, cache_hit());
        assert_eq!(read_sample(&mut stage, ID, 2, 1, &data).0, disk_read(true));
        assert_eq!(stage.verified_cache_bytes, 2 * STRIPE_SIZE);
        assert_eq!(read_sample(&mut stage, ID, 0, 1, &data).0, cache_hit());
        assert_eq!(read_sample(&mut stage, ID, 1, 1, &data).0, disk_read(true));

        stage.set_verified_cache_cap_bytes(STRIPE_SIZE - 1);
        assert_eq!(stage.verified_cache_bytes, 0);
        assert!(stage.verified_gens.is_empty());
        for _ in 0..2 {
            assert_eq!(read_sample(&mut stage, ID, 0, 1, &data).0, disk_read(true));
            assert!(stage.verified_cache.is_empty());
            assert_eq!(stage.verify_buf.as_ptr(), scratch);
        }
    }

    #[test]
    fn trim_punch_and_close_invalidate_affected_cache_entries() {
        let (_dir, mut stage) = store();
        let data = [7; STRIPE_SIZE];
        for (id, idx) in [(ID, 0), (ID, 1), (ID, 2), (ID + 1, 0)] {
            stage.write(id, idx * STRIPE_BYTES, &data).unwrap();
            assert_eq!(
                read_sample(&mut stage, id, idx, 1, &data).0,
                disk_read(true)
            );
        }

        stage.punch(ID, STRIPE_BYTES, 2 * STRIPE_BYTES);
        assert!(!stage.verified_cache.contains(&(ID, 1, 1)));
        assert!(stage.verified_cache.contains(&(ID, 0, 1)));
        assert!(stage.verified_cache.contains(&(ID, 2, 1)));
        stage.trim(ID, 2 * STRIPE_BYTES + 1).unwrap();
        assert!(!stage.verified_cache.contains(&(ID, 2, 1)));
        assert_eq!(read_sample(&mut stage, ID, 0, 1, &data).0, cache_hit());

        stage.trim(ID, 0).unwrap();
        assert!(!stage.verified_gens.contains_key(&ID));
        assert_eq!(read_sample(&mut stage, ID + 1, 0, 1, &data).0, cache_hit());
        stage.close();
        assert_eq!(stage.verified_cache_bytes, 0);
        assert!(stage.verified_gens.is_empty());
        assert_eq!(
            read_sample(&mut stage, ID + 1, 0, 1, &data).0,
            disk_read(true)
        );
    }

    #[test]
    fn generation_and_checksum_changes_require_reverification() {
        let (_dir, mut stage) = store();
        let data = [7; STRIPE_SIZE];
        stage.write(ID, 0, &data).unwrap();
        assert_eq!(read_sample(&mut stage, ID, 0, 1, &data).0, disk_read(true));
        assert_eq!(read_sample(&mut stage, ID, 0, 2, &data).0, disk_read(true));
        assert!(!stage.verified_cache.contains(&(ID, 0, 1)));
        assert_eq!(stage.verified_cache_bytes, STRIPE_SIZE);

        assert_eq!(
            read_sample(&mut stage, ID, 0, 2, &[0; STRIPE_SIZE]).0,
            disk_read(false)
        );
        assert!(stage.verified_cache.is_empty());
    }

    #[test]
    fn invalid_ranges_and_failed_reads_preserve_scratch() {
        let (_dir, mut stage) = store();
        let mut out = [0xee; SAMPLE_SIZE];
        for (idx, offset) in [(0, STRIPE_SIZE), (0, usize::MAX), (u64::MAX, 0)] {
            let err = stage
                .read_verified_slice(POOL_ID, ID, idx, 1, STRIPE_SIZE, 0, offset, &mut out)
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
        stage.write(ID, 0, &[7]).unwrap();
        let err = stage
            .read_verified_slice(POOL_ID, ID, 0, 1, STRIPE_SIZE, 0, SAMPLE_OFFSET, &mut out)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(out, [0xee; SAMPLE_SIZE]);
        let scratch = stage.verify_buf.as_ptr();

        let data = [8; STRIPE_SIZE];
        stage.write(ID, 0, &data).unwrap();
        assert_eq!(read_sample(&mut stage, ID, 0, 1, &data).0, disk_read(true));
        assert_eq!(stage.verify_buf.as_ptr(), scratch);
    }
}
