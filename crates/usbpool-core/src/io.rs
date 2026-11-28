//! Per-member blocking I/O workers and shard storage.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Mutex,
};
use std::thread::{self, JoinHandle};

use lru::LruCache;

use crate::error::member_io;
use crate::layout::{DiskReadOp, DiskWriteOp};
use crate::meta::remove_if_present;
use crate::stats::{DiskStats, PoolStats, PoolStatsSnapshot};
use crate::{MemberState, PoolError, Result};

pub trait DiskBackend: Send + Sync {
    fn execute_reads(&self, file_id: u64, ops: &[DiskReadOp], buf: &mut [u8]) -> Result<()>;
    fn execute_writes(&self, file_id: u64, ops: &[DiskWriteOp], buf: &[u8]) -> Result<()>;
    fn truncate_shards(&self, file_id: u64, sizes: &[u64]) -> Result<()>;
    fn delete_shards(&self, file_id: u64) -> Result<()>;
    fn flush_file(&self, file_id: u64) -> Result<()>;
    fn flush_all(&self) -> Result<()>;
    fn shutdown(&self) -> Result<()>;
}

const HANDLE_CACHE_SIZE: NonZeroUsize = NonZeroUsize::new(64).unwrap();

pub struct FsDiskBackend {
    workers: Mutex<Option<Vec<WorkerHandle>>>,
    member_ids: Vec<usize>,
    worker_indices: BTreeMap<usize, usize>,
    writable: Vec<bool>,
    stats: Arc<PoolStats>,
    faulted: Arc<AtomicBool>,
}

struct WorkerHandle {
    send: mpsc::Sender<Job>,
    thread: JoinHandle<()>,
}

struct Job {
    command: Command,
    reply: mpsc::Sender<Result<Vec<ReadChunk>>>,
}

enum Command {
    Read(u64, Vec<DiskReadOp>, u64),
    Write(u64, Vec<DiskWriteOp>, Arc<Vec<u8>>),
    Truncate(u64, u64),
    Delete(u64),
    Flush(u64),
    FlushAll,
    PrepareCompact(u64, Vec<(u64, u64)>, Arc<AtomicBool>),
    InstallCompact(u64, u64),
    DiscardCompact(u64),
}

struct ReadChunk {
    buf_offset: usize,
    data: Vec<u8>,
}

pub(crate) struct PendingIo {
    replies: Vec<mpsc::Receiver<Result<Vec<ReadChunk>>>>,
    dispatch_error: Option<PoolError>,
}

impl PendingIo {
    fn finish(self, mut consume: impl FnMut(ReadChunk)) -> Result<()> {
        let mut result = self.dispatch_error.map_or(Ok(()), Err);
        for reply in self.replies {
            match reply.recv().unwrap_or_else(|_| Err(worker_stopped())) {
                Ok(chunks) => chunks.into_iter().for_each(&mut consume),
                Err(err)
                    if result.is_ok() || matches!(err, PoolError::MemberDisconnected { .. }) =>
                {
                    result = Err(err);
                }
                Err(_) => {}
            }
        }
        result
    }

    pub(crate) fn read_into(self, buf: &mut [u8]) -> Result<()> {
        self.finish(|chunk| {
            buf[chunk.buf_offset..chunk.buf_offset + chunk.data.len()].copy_from_slice(&chunk.data);
        })
    }
}

impl FsDiskBackend {
    pub fn new(member_roots: &[PathBuf]) -> Result<Self> {
        let members: Vec<_> = member_roots
            .iter()
            .enumerate()
            .map(|(id, root)| (id as u32, root.clone(), MemberState::Active))
            .collect();
        Self::with_members(&members, Arc::new(AtomicBool::new(false)))
    }

    /// Shard operation indices are member IDs. Shard size slices follow input order.
    pub fn new_with_members(members: &[(u32, PathBuf)]) -> Result<Self> {
        let members: Vec<_> = members
            .iter()
            .map(|(id, root)| (*id, root.clone(), MemberState::Active))
            .collect();
        Self::with_members(&members, Arc::new(AtomicBool::new(false)))
    }

    pub(crate) fn with_members(
        members: &[(u32, PathBuf, MemberState)],
        faulted: Arc<AtomicBool>,
    ) -> Result<Self> {
        if members.is_empty() {
            return Err(PoolError::InvalidConfig("no members".into()));
        }
        let member_ids: Vec<_> = members.iter().map(|(id, _, _)| *id as usize).collect();
        let worker_indices: BTreeMap<_, _> = member_ids
            .iter()
            .copied()
            .enumerate()
            .map(|(index, id)| (id, index))
            .collect();
        if worker_indices.len() != members.len() {
            return Err(PoolError::InvalidConfig("duplicate member ID".into()));
        }
        let backend = Self {
            member_ids,
            worker_indices,
            writable: members
                .iter()
                .map(|(_, _, state)| *state == MemberState::Active)
                .collect(),
            workers: Mutex::new(Some(Vec::new())),
            stats: Arc::new(PoolStats::new(members.len())),
            faulted,
        };
        for (idx, (id, root, _)) in members.iter().enumerate() {
            let id = *id as usize;
            let (send, receive) = mpsc::channel();
            let stats = Arc::clone(&backend.stats);
            let faulted = Arc::clone(&backend.faulted);
            let mut worker = Worker {
                data_root: root.join("data"),
                files: LruCache::new(HANDLE_CACHE_SIZE),
                dirty: HashSet::new(),
            };
            let thread = thread::Builder::new()
                .name(format!("usbpool-member-{id}"))
                .spawn(move || {
                    while let Ok(Job { command, reply }) = receive.recv() {
                        let result = worker.run(command, &stats.disks[idx]).map_err(|err| {
                            if err.kind() == ErrorKind::InvalidData {
                                PoolError::InvalidPoolState(err.to_string())
                            } else {
                                member_io(id, err)
                            }
                        });
                        if matches!(result, Err(PoolError::MemberDisconnected { .. })) {
                            faulted.store(true, Ordering::Release);
                        }
                        let _ = reply.send(result);
                    }
                })?;
            backend
                .workers
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .push(WorkerHandle { send, thread });
        }
        Ok(backend)
    }

    pub(crate) fn member_ids(&self) -> &[usize] {
        &self.member_ids
    }

    fn worker_index(&self, id: usize) -> Result<usize> {
        self.worker_indices
            .get(&id)
            .copied()
            .ok_or_else(|| PoolError::InvalidConfig(format!("unknown member ID {id}")))
    }

    pub(crate) fn is_writable(&self, id: usize) -> bool {
        self.worker_indices
            .get(&id)
            .is_some_and(|&index| self.writable[index])
    }

    fn writable_index(&self, id: usize) -> Result<usize> {
        let index = self.worker_index(id)?;
        if !self.writable[index] {
            return Err(PoolError::InvalidPoolState(format!(
                "member {id} is read-only"
            )));
        }
        Ok(index)
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.stats.snapshot()
    }

    fn dispatch(&self, commands: impl IntoIterator<Item = (usize, Command)>) -> Result<PendingIo> {
        let workers = self.workers.lock().unwrap();
        let workers = workers.as_ref().ok_or_else(worker_stopped)?;
        let mut pending = PendingIo {
            replies: Vec::new(),
            dispatch_error: None,
        };
        for (idx, command) in commands {
            let (reply, receive) = mpsc::channel();
            if workers[idx].send.send(Job { command, reply }).is_ok() {
                pending.replies.push(receive);
            } else {
                pending.dispatch_error = Some(worker_stopped());
            }
        }
        Ok(pending)
    }

    pub(crate) fn dispatch_reads(
        &self,
        file_id: u64,
        ops: &[DiskReadOp],
        buf_len: usize,
    ) -> Result<PendingIo> {
        self.dispatch_reads_impl(file_id, ops, buf_len, &BTreeMap::new())
    }

    pub(crate) fn dispatch_extent_reads(
        &self,
        file_id: u64,
        ops: &[DiskReadOp],
        buf_len: usize,
        disk_ends: &BTreeMap<usize, u64>,
    ) -> Result<PendingIo> {
        self.dispatch_reads_impl(file_id, ops, buf_len, disk_ends)
    }

    fn dispatch_reads_impl(
        &self,
        file_id: u64,
        ops: &[DiskReadOp],
        buf_len: usize,
        disk_ends: &BTreeMap<usize, u64>,
    ) -> Result<PendingIo> {
        let mut by_disk = vec![Vec::new(); self.stats.disks.len()];
        for op in ops {
            validate_op(op.buf_offset, op.len, buf_len, op.shard_offset)?;
            by_disk[self.worker_index(op.disk_idx)?].push(*op);
        }
        self.dispatch(by_disk.into_iter().enumerate().filter_map(|(idx, ops)| {
            (!ops.is_empty()).then_some((
                idx,
                Command::Read(
                    file_id,
                    ops,
                    disk_ends.get(&self.member_ids[idx]).copied().unwrap_or(0),
                ),
            ))
        }))
    }

    pub(crate) fn write_owned(
        &self,
        file_id: u64,
        ops: &[DiskWriteOp],
        data: Arc<Vec<u8>>,
    ) -> Result<()> {
        self.write_batch([(file_id, ops)], data)
    }

    pub(crate) fn write_batch<'a>(
        &self,
        writes: impl IntoIterator<Item = (u64, &'a [DiskWriteOp])>,
        data: Arc<Vec<u8>>,
    ) -> Result<()> {
        let mut by_disk = vec![Vec::new(); self.stats.disks.len()];
        for (file_id, ops) in writes {
            for op in ops {
                validate_op(op.buf_offset, op.len, data.len(), op.shard_offset)?;
                let jobs: &mut Vec<(u64, Vec<DiskWriteOp>)> =
                    &mut by_disk[self.writable_index(op.disk_idx)?];
                if let Some((_, ops)) = jobs.last_mut().filter(|(id, _)| *id == file_id) {
                    ops.push(*op);
                } else {
                    jobs.push((file_id, vec![*op]));
                }
            }
        }
        self.dispatch(by_disk.into_iter().enumerate().flat_map(|(idx, ops)| {
            let data = &data;
            ops.into_iter()
                .map(move |(id, ops)| (idx, Command::Write(id, ops, Arc::clone(data))))
        }))?
        .finish(|_| {})
    }

    pub(crate) fn delete_shard(&self, id: u64, disk: usize) -> Result<()> {
        self.dispatch([(self.writable_index(disk)?, Command::Delete(id))])?
            .finish(|_| {})
    }

    pub(crate) fn truncate_shard(&self, id: u64, disk: usize, size: u64) -> Result<()> {
        if size == 0 {
            return self.delete_shard(id, disk);
        }
        self.dispatch([(self.writable_index(disk)?, Command::Truncate(id, size))])?
            .finish(|_| {})
    }

    pub(crate) fn prepare_compact(
        &self,
        id: u64,
        disk: usize,
        ranges: Vec<(u64, u64)>,
        cancel: Arc<AtomicBool>,
    ) -> Result<()> {
        self.dispatch([(
            self.writable_index(disk)?,
            Command::PrepareCompact(id, ranges, cancel),
        )])?
        .finish(|_| {})
    }

    pub(crate) fn install_compact(&self, id: u64, disk: usize, expected: u64) -> Result<()> {
        self.dispatch([(
            self.writable_index(disk)?,
            Command::InstallCompact(id, expected),
        )])?
        .finish(|_| {})
    }

    pub(crate) fn discard_compact(&self, id: u64, disk: usize) -> Result<()> {
        self.dispatch([(self.writable_index(disk)?, Command::DiscardCompact(id))])?
            .finish(|_| {})
    }

    fn all(&self, command: impl Fn(usize) -> Command) -> Result<()> {
        self.dispatch(
            (0..self.stats.disks.len())
                .filter(|&idx| self.writable[idx])
                .map(|idx| (idx, command(idx))),
        )?
        .finish(|_| {})
    }
}

impl DiskBackend for FsDiskBackend {
    fn execute_reads(&self, file_id: u64, ops: &[DiskReadOp], buf: &mut [u8]) -> Result<()> {
        self.dispatch_reads(file_id, ops, buf.len())?.read_into(buf)
    }

    fn execute_writes(&self, file_id: u64, ops: &[DiskWriteOp], buf: &[u8]) -> Result<()> {
        self.write_owned(file_id, ops, Arc::new(buf.to_vec()))
    }

    fn truncate_shards(&self, file_id: u64, sizes: &[u64]) -> Result<()> {
        if sizes.len() != self.stats.disks.len() {
            return Err(PoolError::InvalidConfig(
                "incorrect number of shard sizes".into(),
            ));
        }
        self.all(|idx| {
            if sizes[idx] == 0 {
                Command::Delete(file_id)
            } else {
                Command::Truncate(file_id, sizes[idx])
            }
        })
    }

    fn delete_shards(&self, file_id: u64) -> Result<()> {
        self.all(|_| Command::Delete(file_id))
    }

    fn flush_file(&self, file_id: u64) -> Result<()> {
        self.all(|_| Command::Flush(file_id))
    }

    fn flush_all(&self) -> Result<()> {
        self.all(|_| Command::FlushAll)
    }

    fn shutdown(&self) -> Result<()> {
        let mut workers = self.workers.lock().unwrap();
        let mut result = Ok(());
        for WorkerHandle { send, thread } in workers.take().into_iter().flatten() {
            drop(send);
            if thread.join().is_err() {
                result = Err(worker_stopped());
            }
        }
        result
    }
}

impl Drop for FsDiskBackend {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn worker_stopped() -> PoolError {
    PoolError::InvalidPoolState("disk worker is stopped".into())
}

fn validate_op(start: usize, len: usize, buf_len: usize, offset: u64) -> Result<()> {
    if start.checked_add(len).is_none_or(|end| end > buf_len)
        || offset.checked_add(len as u64).is_none()
    {
        return Err(PoolError::InvalidConfig("invalid shard operation".into()));
    }
    Ok(())
}

pub fn shard_path(root: &Path, file_id: u64) -> PathBuf {
    path_in_data(&root.join("data"), file_id)
}

fn path_in_data(data_root: &Path, file_id: u64) -> PathBuf {
    data_root
        .join(format!("{:02x}", file_id & 0xff))
        .join(format!("{file_id:016x}.shd"))
}

struct CachedShard {
    file: File,
    writable: bool,
}

struct Worker {
    data_root: PathBuf,
    files: LruCache<u64, CachedShard>,
    dirty: HashSet<u64>,
}

impl Worker {
    fn file(&mut self, id: u64, writable: bool, create: bool) -> io::Result<&File> {
        let reusable = self
            .files
            .peek(&id)
            .is_some_and(|cached| !writable || cached.writable);
        if !reusable {
            let path = path_in_data(&self.data_root, id);
            if create {
                // The existing data root is required even when creating the fan-out directory.
                match fs::create_dir(path.parent().unwrap()) {
                    Ok(()) => sync_parent(path.parent().unwrap())?,
                    Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                    Err(err) => {
                        self.check_data_root()?;
                        return Err(err);
                    }
                }
            }
            let opened = OpenOptions::new()
                .read(true)
                .write(writable)
                .create(create)
                .open(path);
            let file = match opened {
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    self.check_data_root()?;
                    return Err(err);
                }
                result => result?,
            };
            self.files.put(id, CachedShard { file, writable });
        }
        Ok(&self.files.get(&id).unwrap().file)
    }

    fn run(&mut self, command: Command, stats: &DiskStats) -> io::Result<Vec<ReadChunk>> {
        match command {
            Command::Read(id, ops, end) => return self.read(id, ops, stats, end),
            Command::PrepareCompact(id, ranges, cancel) => {
                self.prepare_compact(id, &ranges, stats, &cancel)?
            }
            Command::InstallCompact(id, expected) => self.install_compact(id, expected)?,
            Command::DiscardCompact(id) => {
                self.check_data_root()?;
                let temp = path_in_data(&self.data_root, id).with_extension("shd.compact");
                if temp.try_exists()? {
                    remove_if_present(&temp)?;
                    sync_parent(&temp)?;
                }
            }
            Command::Write(id, ops, data) => {
                self.check_data_root()?;
                self.dirty.insert(id);
                let file = self.file(id, true, true)?;
                for op in ops {
                    let mut data = &data[op.buf_offset..op.buf_offset + op.len];
                    let mut offset = op.shard_offset;
                    while !data.is_empty() {
                        let n = match write_positioned(file, data, offset) {
                            Ok(0) => return Err(ErrorKind::WriteZero.into()),
                            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                            result => result?,
                        };
                        stats.bytes_written.fetch_add(n as u64, Ordering::Relaxed);
                        stats.write_ops.fetch_add(1, Ordering::Relaxed);
                        offset += n as u64;
                        data = &data[n..];
                    }
                }
            }
            Command::Truncate(id, size) => {
                match self.file(id, true, false) {
                    Ok(file) => {
                        // Never extend a sparse backing shard during logical shrink.
                        if file.metadata()?.len() > size {
                            file.set_len(size)?;
                            self.dirty.insert(id);
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(err),
                }
            }
            Command::Delete(id) => {
                self.files.pop(&id);
                self.check_data_root()?;
                let path = path_in_data(&self.data_root, id);
                if path.try_exists()? {
                    remove_if_present(&path)?;
                    sync_parent(&path)?;
                }
                self.dirty.remove(&id);
            }
            Command::Flush(id) => self.flush(id)?,
            Command::FlushAll => {
                let ids: Vec<_> = self.dirty.iter().copied().collect();
                for id in ids {
                    self.flush(id)?;
                }
            }
        }
        Ok(Vec::new())
    }

    fn check_data_root(&self) -> io::Result<()> {
        fs::metadata(&self.data_root).map(|_| ()).map_err(|err| {
            if err.kind() == ErrorKind::NotFound {
                io::Error::new(ErrorKind::NotConnected, err)
            } else {
                err
            }
        })
    }

    fn flush(&mut self, id: u64) -> io::Result<()> {
        if self.dirty.contains(&id) {
            self.file(id, true, false)?.sync_all()?;
            sync_parent(&path_in_data(&self.data_root, id))?;
            self.dirty.remove(&id);
        }
        Ok(())
    }

    fn read(
        &mut self,
        id: u64,
        ops: Vec<DiskReadOp>,
        stats: &DiskStats,
        required_end: u64,
    ) -> io::Result<Vec<ReadChunk>> {
        self.check_data_root()?;
        let file = match self.file(id, false, false) {
            Ok(file) => Some(file),
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(err),
        };
        let exact = required_end != 0;
        if exact
            && file
                .map(File::metadata)
                .transpose()?
                .is_none_or(|info| info.len() < required_end)
        {
            return Err(invalid_extent());
        }
        let mut chunks = Vec::with_capacity(ops.len());
        for op in ops {
            let mut data = vec![0; op.len];
            if let Some(file) = file {
                let mut filled = 0;
                while filled < data.len() {
                    let count = match read_positioned(
                        file,
                        &mut data[filled..],
                        op.shard_offset + filled as u64,
                    ) {
                        Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                        result => result?,
                    };
                    stats.read_ops.fetch_add(1, Ordering::Relaxed);
                    stats.bytes_read.fetch_add(count as u64, Ordering::Relaxed);
                    if count == 0 {
                        break;
                    }
                    filled += count;
                }
                if exact && filled != data.len() {
                    return Err(invalid_extent());
                }
            }
            chunks.push(ReadChunk {
                buf_offset: op.buf_offset,
                data,
            });
        }
        Ok(chunks)
    }
    fn prepare_compact(
        &mut self,
        id: u64,
        ranges: &[(u64, u64)],
        stats: &DiskStats,
        cancel: &AtomicBool,
    ) -> io::Result<()> {
        self.check_data_root()?;
        let path = path_in_data(&self.data_root, id);
        let temp = path.with_extension("shd.compact");
        let mut source = File::open(&path)?;
        let mut target = File::create(&temp)?;
        let mut buffer = vec![0; 256 * 1024];
        // Only physical offsets change, so the stored stripe bytes can be copied as-is.
        for &(offset, len) in ranges {
            source.seek(SeekFrom::Start(offset))?;
            let mut remaining = len;
            while remaining != 0 {
                if cancel.load(Ordering::Acquire) {
                    return Err(ErrorKind::Interrupted.into());
                }
                let count = remaining.min(buffer.len() as u64) as usize;
                source.read_exact(&mut buffer[..count])?;
                target.write_all(&buffer[..count])?;
                stats.bytes_read.fetch_add(count as u64, Ordering::Relaxed);
                stats
                    .bytes_written
                    .fetch_add(count as u64, Ordering::Relaxed);
                stats.read_ops.fetch_add(1, Ordering::Relaxed);
                stats.write_ops.fetch_add(1, Ordering::Relaxed);
                remaining -= count as u64;
            }
        }
        target.sync_all()?;
        sync_parent(&temp)
    }

    fn install_compact(&mut self, id: u64, expected: u64) -> io::Result<()> {
        self.check_data_root()?;
        self.files.pop(&id);
        let path = path_in_data(&self.data_root, id);
        let temp = path.with_extension("shd.compact");
        if temp.try_exists()? {
            if fs::metadata(&temp)?.len() != expected {
                return Err(invalid_extent());
            }
            rename_durable(&temp, &path, true)?;
        }
        if fs::metadata(&path)?.len() != expected {
            return Err(invalid_extent());
        }
        OpenOptions::new().write(true).open(&path)?.sync_all()?;
        sync_parent(&path)
    }
}

fn invalid_extent() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "missing or truncated USB extent")
}

#[cfg(unix)]
fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(path.parent().unwrap())?.sync_all()
}

#[cfg(windows)]
fn sync_parent(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) fn rename_durable(from: &Path, to: &Path, _replace: bool) -> io::Result<()> {
    fs::rename(from, to)
}

#[cfg(windows)]
pub(crate) fn rename_durable(from: &Path, to: &Path, replace: bool) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    };
    let from: Vec<_> = from.as_os_str().encode_wide().chain([0]).collect();
    let to: Vec<_> = to.as_os_str().encode_wide().chain([0]).collect();
    let flags = MOVEFILE_WRITE_THROUGH
        | if replace {
            MOVEFILE_REPLACE_EXISTING
        } else {
            0
        };
    // Both paths stay in the same directory and their buffers are NUL-terminated.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), flags) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) fn read_positioned(file: &File, data: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_read(data, offset)
}

#[cfg(windows)]
pub(crate) fn write_positioned(file: &File, data: &[u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_write(data, offset)
}

#[cfg(unix)]
pub(crate) fn read_positioned(file: &File, data: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.read_at(data, offset)
}

#[cfg(unix)]
pub(crate) fn write_positioned(file: &File, data: &[u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.write_at(data, offset)
}
