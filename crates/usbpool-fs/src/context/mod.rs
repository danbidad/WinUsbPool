use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use usbpool_core::v6::pool::diagnostics;
use usbpool_core::{
    FileEntry, FsBackend, NodeKind, PoolEngine, PoolError, SpaceReservationGuard,
    MAX_NAME_UTF16_UNITS,
};
use windows_sys::Wdk::Storage::FileSystem::{FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE};
use windows_sys::Win32::Foundation::{
    STATUS_END_OF_FILE, STATUS_FILE_IS_A_DIRECTORY, STATUS_INVALID_PARAMETER,
    STATUS_NOT_A_DIRECTORY, STATUS_NOT_SUPPORTED, STATUS_OBJECT_NAME_INVALID,
    STATUS_OBJECT_NAME_NOT_FOUND,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ACCESS_RIGHTS, FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
    FILE_FLAGS_AND_ATTRIBUTES,
};
use winfsp::constants::{FspCleanupFlags, FSP_FSCTL_TRANSACT_RSP_BUFFER_SIZEMAX};
use winfsp::filesystem::{
    DirBuffer, DirInfo, DirMarker, FileInfo, FileSecurity, FileSystemContext, OpenFileInfo,
    VolumeInfo, WideNameInfo,
};
use winfsp::{FspError, Result, U16CStr};

use crate::error::pool_error;
use crate::security::SecurityDescriptor;
use crate::time::{from_filetime, to_filetime};

pub(crate) const SECTOR_SIZE: u16 = 4096;
pub(crate) const ALLOCATION_UNIT: u64 = usbpool_core::v6::CLUSTER_SIZE as u64;

mod dentry;
mod dos_pattern;
mod ioctl;
mod timing;

use dentry::{write_directory_entry, DentryCache, DirSnapshotState};
#[cfg(test)]
use dos_pattern::matches_dos_pattern;
use dos_pattern::CompiledDosPattern;
use ioctl::preserve_sparse_attribute;
#[cfg(test)]
use ioctl::{IOCTL_USBPOOL_SET_SPARSE, IOCTL_USBPOOL_SET_ZERO_DATA};
pub(crate) use timing::FsTiming;
use timing::TimedCallback;
#[cfg(test)]
use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_SPARSE_FILE, FILE_WRITE_DATA};

pub(crate) struct UsbPoolFs<B: FsBackend = PoolEngine> {
    pool: Arc<B>,
    label: String,
    security: SecurityDescriptor,
    dentries: Mutex<DentryCache>,
    pub(crate) timing: Option<Arc<FsTiming>>,
}

pub(crate) struct FileContext {
    file_id: u64,
    is_dir: bool,
    access: FILE_ACCESS_RIGHTS,
    dirty_handle: AtomicBool,
    closed_noted: AtomicBool,
    dir_buffer: DirBuffer,
    dir_snapshot: Mutex<DirSnapshotState>,
    reservation_gen: AtomicU64,
    space_reservation: Mutex<Option<AllocationReservation>>,
}

struct AllocationReservation {
    gen: u64,
    end: u64,
    written_to_end: bool,
    guard: SpaceReservationGuard,
}

impl<B: FsBackend> UsbPoolFs<B> {
    pub(crate) fn new(pool: Arc<B>, label: Option<String>) -> Result<Self> {
        crate::check_winfsp()?;
        Ok(Self {
            label: label.unwrap_or_else(|| pool.metadata().pool_name.clone()),
            pool,
            security: SecurityDescriptor::new()?,
            dentries: Mutex::new(DentryCache::default()),
            timing: diagnostics::enabled().then(Arc::default),
        })
    }

    fn opened(
        &self,
        entry: FileEntry,
        info: &mut OpenFileInfo,
        dirty: bool,
        access: FILE_ACCESS_RIGHTS,
    ) -> Result<FileContext> {
        if info.normalized_name_size() > 0 {
            let name: Vec<_> = self.normalized_path(&entry)?.encode_utf16().collect();
            if name.len() * 2 < FSP_FSCTL_TRANSACT_RSP_BUFFER_SIZEMAX
                && name.len() * 2 <= usize::from(info.normalized_name_size())
            {
                info.set_normalized_name(&name, None);
            }
        }
        *info.as_mut() = file_info(&entry);
        Ok(FileContext {
            file_id: entry.id,
            is_dir: entry.kind == NodeKind::Directory,
            access,
            dirty_handle: AtomicBool::new(dirty),
            closed_noted: AtomicBool::new(false),
            dir_buffer: DirBuffer::new(),
            dir_snapshot: Mutex::default(),
            reservation_gen: AtomicU64::new(0),
            space_reservation: Mutex::default(),
        })
    }

    fn mark_dirty(&self, ctx: &FileContext) {
        if !ctx.is_dir && !ctx.dirty_handle.swap(true, Ordering::AcqRel) {
            self.pool.note_file_opened(ctx.file_id);
        }
    }

    fn finish_handle(&self, ctx: &FileContext) {
        ctx.space_reservation.lock().unwrap().take();
        if ctx.dirty_handle.load(Ordering::Acquire)
            && !ctx.closed_noted.swap(true, Ordering::AcqRel)
        {
            self.pool.note_file_closed(ctx.file_id);
        }
    }

    fn can_delete(&self, file_name: &U16CStr) -> Result<()> {
        self.pool
            .can_delete_path(&path(file_name)?)
            .map_err(pool_error)
    }
}

impl<B: FsBackend> FileSystemContext for UsbPoolFs<B> {
    type FileContext = FileContext;

    fn get_volume_info(&self, info: &mut VolumeInfo) -> Result<()> {
        let space = self
            .pool
            .volume_space_snapshot(std::time::Duration::from_secs(5))
            .map_err(pool_error)?;
        info.total_size = space.effective_total_bytes;
        info.free_size = space.effective_free_bytes;
        info.set_volume_label(&self.label);
        Ok(())
    }

    fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        descriptor: Option<&mut [c_void]>,
        _resolve_reparse_point: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> Result<FileSecurity> {
        let _timer = self.time(TimedCallback::GetSecurityByName);
        let (kind, attributes) = self
            .pool
            .stat_security_path(&path(file_name)?)
            .map_err(pool_error)?;
        Ok(FileSecurity {
            reparse: false,
            sz_security_descriptor: self.security.copy_to(descriptor)?,
            attributes: attributes_for(kind, attributes),
        })
    }

    fn get_security(&self, _ctx: &FileContext, descriptor: Option<&mut [c_void]>) -> Result<u64> {
        self.security.copy_to(descriptor)
    }

    fn open(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        access: FILE_ACCESS_RIGHTS,
        info: &mut OpenFileInfo,
    ) -> Result<FileContext> {
        let _timer = self.time(TimedCallback::Open);
        let entry = self
            .pool
            .stat_path_opened(&path(file_name)?)
            .map_err(pool_error)?;
        let id = entry.id;
        let result = match entry.kind {
            NodeKind::Directory if create_options & FILE_NON_DIRECTORY_FILE != 0 => {
                Err(FspError::NTSTATUS(STATUS_FILE_IS_A_DIRECTORY))
            }
            NodeKind::File if create_options & FILE_DIRECTORY_FILE != 0 => {
                Err(FspError::NTSTATUS(STATUS_NOT_A_DIRECTORY))
            }
            _ => self.opened(entry, info, true, access),
        };
        if result.is_err() {
            self.pool.note_file_closed(id);
        }
        result
    }

    fn create(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        access: FILE_ACCESS_RIGHTS,
        attributes: FILE_FLAGS_AND_ATTRIBUTES,
        _descriptor: Option<&[c_void]>,
        _allocation_size: u64,
        extra_buffer: Option<&[u8]>,
        _extra_buffer_is_reparse_point: bool,
        info: &mut OpenFileInfo,
    ) -> Result<FileContext> {
        let _timer = self.time(TimedCallback::Create);
        if extra_buffer.is_some_and(|bytes| !bytes.is_empty()) {
            return Err(FspError::NTSTATUS(STATUS_NOT_SUPPORTED));
        }
        let path = path(file_name)?;
        let is_dir = create_options & FILE_DIRECTORY_FILE != 0;
        let entry = if is_dir {
            self.pool
                .create_dir(&path, attributes_for(NodeKind::Directory, attributes))
        } else {
            self.pool.create_file_opened(
                &path,
                attributes_for(NodeKind::File, attributes | FILE_ATTRIBUTE_ARCHIVE),
            )
        }
        .map_err(pool_error)?;
        let id = entry.id;
        let result = self.opened(entry, info, !is_dir, access);
        if result.is_err() && !is_dir {
            self.pool.note_file_closed(id);
        }
        result
    }

    fn overwrite(
        &self,
        ctx: &FileContext,
        attributes: FILE_FLAGS_AND_ATTRIBUTES,
        replace_attributes: bool,
        _allocation_size: u64,
        extra_buffer: Option<&[u8]>,
        info: &mut FileInfo,
    ) -> Result<()> {
        let _timer = self.time(TimedCallback::Overwrite);
        if extra_buffer.is_some_and(|bytes| !bytes.is_empty()) {
            return Err(FspError::NTSTATUS(STATUS_NOT_SUPPORTED));
        }
        let mut reservation = ctx.space_reservation.lock().unwrap();
        let entry = self
            .pool
            .set_file_size(ctx.file_id, 0)
            .map_err(pool_error)?;
        ctx.reservation_gen.fetch_add(1, Ordering::AcqRel);
        reservation.take();
        self.mark_dirty(ctx);
        drop(reservation);
        let mut updated = attributes | FILE_ATTRIBUTE_ARCHIVE;
        if !replace_attributes {
            updated |= entry.attributes;
        }
        updated = preserve_sparse_attribute(updated, entry.attributes);
        let now = now_ns();
        let entry = self
            .pool
            .set_file_times_and_attrs(
                ctx.file_id,
                Some(attributes_for(NodeKind::File, updated)),
                None,
                Some(now),
                Some(now),
            )
            .map_err(pool_error)?;
        *info = file_info(&entry);
        Ok(())
    }

    fn cleanup(&self, ctx: &FileContext, file_name: Option<&U16CStr>, flags: u32) {
        let _timer = self.time(TimedCallback::Cleanup);
        let delete = FspCleanupFlags::FspCleanupDelete.is_flagged(flags);
        let _del_timer = delete
            .then(|| self.time(TimedCallback::CleanupDelete))
            .flatten();
        let result = if delete {
            file_name.map(|name| {
                let name = path(name)?;
                // Only directories can appear as ancestors in the cache.
                if ctx.is_dir {
                    self.invalidate_directory_dentry(ctx.file_id);
                }
                let result = self.pool.delete_path(&name);
                // A core error may occur after the name is removed.
                if ctx.is_dir {
                    self.invalidate_directory_dentry(ctx.file_id);
                }
                result.map_err(pool_error)
            })
        } else {
            None
        };
        self.finish_handle(ctx);
        if let Some(Err(error)) = result {
            if !matches!(
                error,
                FspError::NTSTATUS(windows_sys::Win32::Foundation::STATUS_OBJECT_NAME_NOT_FOUND)
            ) {
                eprintln!(
                    "USBPOOL cleanup failed for file ID {}: {error:?}",
                    ctx.file_id
                );
            }
        }
    }

    fn close(&self, ctx: FileContext) {
        let _timer = self.time(TimedCallback::Close);
        self.finish_handle(&ctx);
    }

    fn read(&self, ctx: &FileContext, buffer: &mut [u8], offset: u64) -> Result<u32> {
        match self
            .pool
            .read_at(ctx.file_id, offset, buffer)
            .map_err(pool_error)?
        {
            0 => Err(FspError::NTSTATUS(STATUS_END_OF_FILE)),
            bytes => Ok(bytes as u32),
        }
    }

    fn write(
        &self,
        ctx: &FileContext,
        buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        info: &mut FileInfo,
    ) -> Result<u32> {
        let _timer = self.time(TimedCallback::Write);
        let reservation_gen = ctx.reservation_gen.load(Ordering::Acquire);
        let (written, entry) = self
            .pool
            .write_at_info(ctx.file_id, offset, buffer, write_to_eof, constrained_io)
            .map_err(pool_error)?;
        if written > 0 {
            let end = if write_to_eof {
                entry.size
            } else {
                offset + written as u64
            };
            {
                let mut reservation = ctx.space_reservation.lock().unwrap();
                if let Some(claim) = reservation.as_mut() {
                    if claim.gen == reservation_gen {
                        claim.written_to_end |= end >= claim.end;
                    }
                }
            }
            self.mark_dirty(ctx);
        }
        *info = file_info(&entry);
        Ok(written as u32)
    }

    fn flush(&self, ctx: Option<&FileContext>, info: &mut FileInfo) -> Result<()> {
        match ctx {
            Some(ctx) => {
                if ctx.is_dir {
                    let _timer = self.time(TimedCallback::FlushDirectory);
                    return self.get_file_info(ctx, info);
                }
                let reservation_gen = ctx.reservation_gen.load(Ordering::Acquire);
                let _timer = self.time(TimedCallback::Flush);
                self.pool.flush_file(ctx.file_id).map_err(pool_error)?;
                // Flush returns only durability status. WinFsp needs live metadata here.
                self.get_file_info(ctx, info)?;
                let mut reservation = ctx.space_reservation.lock().unwrap();
                if reservation
                    .as_ref()
                    .is_some_and(|claim| claim.gen == reservation_gen && claim.written_to_end)
                {
                    reservation.take().unwrap().guard.commit();
                }
                Ok(())
            }
            None => {
                let _timer = self.time(TimedCallback::FlushVolume);
                self.pool.flush_all().map_err(pool_error)
            }
        }
    }

    fn get_file_info(&self, ctx: &FileContext, info: &mut FileInfo) -> Result<()> {
        let _timer = self.time(TimedCallback::GetFileInfo);
        *info = file_info(&self.pool.stat_id(ctx.file_id).map_err(pool_error)?);
        Ok(())
    }

    fn set_basic_info(
        &self,
        ctx: &FileContext,
        attrs: u32,
        creation: u64,
        access: u64,
        write: u64,
        _change: u64,
        info: &mut FileInfo,
    ) -> Result<()> {
        let _timer = self.time(TimedCallback::SetBasicInfo);
        let kind = if ctx.is_dir {
            NodeKind::Directory
        } else {
            NodeKind::File
        };
        let attrs = if matches!(attrs, 0 | u32::MAX) {
            None
        } else {
            // Another handle may have changed the sparse bit through FSCTL_SET_SPARSE.
            let entry = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
            Some(attributes_for(
                kind,
                preserve_sparse_attribute(attrs, entry.attributes),
            ))
        };
        let entry = self
            .pool
            .set_file_times_and_attrs(
                ctx.file_id,
                attrs,
                from_filetime(creation),
                from_filetime(write),
                from_filetime(access),
            )
            .map_err(pool_error)?;
        self.mark_dirty(ctx);
        *info = file_info(&entry);
        Ok(())
    }

    fn set_file_size(
        &self,
        ctx: &FileContext,
        new_size: u64,
        set_allocation_size: bool,
        info: &mut FileInfo,
    ) -> Result<()> {
        let _timer = self.time(TimedCallback::SetFileSize);
        if ctx.is_dir {
            return Err(FspError::NTSTATUS(STATUS_FILE_IS_A_DIRECTORY));
        }
        let mut reservation = ctx.space_reservation.lock().unwrap();
        // The current EOF determines both the reservation delta and whether this is a no-op.
        let mut entry = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
        if set_allocation_size && new_size > entry.size {
            if new_size > i64::MAX as u64 {
                return Err(FspError::NTSTATUS(STATUS_INVALID_PARAMETER));
            }
            let delta = new_size - entry.size;
            if let Some(claim) = reservation.as_mut() {
                self.pool
                    .replace_space_reservation(&mut claim.guard, delta)
                    .map_err(pool_error)?;
                claim.gen = ctx.reservation_gen.fetch_add(1, Ordering::AcqRel) + 1;
                claim.end = new_size;
                claim.written_to_end = false;
            } else {
                let guard = self
                    .pool
                    .try_reserve_space(Some(ctx.file_id), delta)
                    .map_err(pool_error)?;
                *reservation = Some(AllocationReservation {
                    gen: ctx.reservation_gen.fetch_add(1, Ordering::AcqRel) + 1,
                    end: new_size,
                    written_to_end: false,
                    guard,
                });
            }
        }
        if !set_allocation_size && new_size == entry.size {
            drop(reservation);
            *info = file_info(&entry);
            return Ok(());
        }
        if !set_allocation_size || new_size < entry.size {
            let shrank = new_size < entry.size;
            entry = self
                .pool
                .set_file_size(ctx.file_id, new_size)
                .map_err(pool_error)?;
            if shrank {
                ctx.reservation_gen.fetch_add(1, Ordering::AcqRel);
                reservation.take();
            }
            self.mark_dirty(ctx);
        } else if new_size == entry.size {
            ctx.reservation_gen.fetch_add(1, Ordering::AcqRel);
            reservation.take();
        }
        drop(reservation);
        *info = file_info(&entry);
        Ok(())
    }

    fn set_delete(&self, _ctx: &FileContext, file_name: &U16CStr, delete_file: bool) -> Result<()> {
        if delete_file {
            let _timer = self.time(TimedCallback::SetDelete);
            self.can_delete(file_name)?;
        }
        Ok(())
    }

    fn rename(
        &self,
        ctx: &FileContext,
        file_name: &U16CStr,
        new_name: &U16CStr,
        replace: bool,
    ) -> Result<()> {
        let _timer = self.time(TimedCallback::Rename);
        let file_name = path(file_name)?;
        let new_name = path(new_name)?;
        // Moving or replacing a directory can change the paths of its descendants.
        if ctx.is_dir {
            self.invalidate_dentries();
        }
        let result = self.pool.rename(&file_name, &new_name, replace);
        if ctx.is_dir {
            self.invalidate_dentries();
        }
        result.map_err(pool_error)?;
        self.mark_dirty(ctx);
        Ok(())
    }

    fn read_directory(
        &self,
        ctx: &FileContext,
        pattern: Option<&U16CStr>,
        marker: DirMarker,
        buffer: &mut [u8],
    ) -> Result<u32> {
        let _timer = self.time(TimedCallback::ReadDirectory);
        let effective_pattern = pattern
            .map(path)
            .transpose()?
            .filter(|p| !matches!(p.as_str(), "*" | "*.*"));
        let mut snap = ctx.dir_snapshot.lock().unwrap();
        // The kernel directory cache can supply the first page before the first read on this handle.
        if marker.is_none() || !snap.populated || snap.pattern != effective_pattern {
            snap.populated = false;
            let pattern = effective_pattern.as_deref();
            let lock = ctx.dir_buffer.acquire(true, None)?;
            let add = |name: &str, entry: &FileEntry| write_directory_entry(&lock, name, entry);
            if let Some(exact) = pattern.filter(|p| !p.contains(['*', '?', '<', '>', '"'])) {
                match exact {
                    "." | ".." => {
                        let dir = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
                        if !dir.name.is_empty() {
                            if exact == "." {
                                add(".", &dir)?;
                            } else {
                                let parent =
                                    self.pool.stat_id(dir.parent_id).map_err(pool_error)?;
                                add("..", &parent)?;
                            }
                        }
                    }
                    name => match self.pool.stat_child(ctx.file_id, name) {
                        Ok(entry) => add(&entry.name, &entry)?,
                        Err(PoolError::NotFound | PoolError::InvalidPath) => {}
                        Err(error) => return Err(pool_error(error)),
                    },
                }
            } else {
                let compiled =
                    pattern.map_or(CompiledDosPattern::MatchAll, CompiledDosPattern::new);
                let mut scratch = Vec::with_capacity(260);
                let mut matches = |name: &str| {
                    // Legacy names that cannot fit in DirInfo must not grow the scratch buffer.
                    (name.len() <= scratch.capacity()
                        || name.encode_utf16().count() <= MAX_NAME_UTF16_UNITS)
                        && compiled.matches(name, &mut scratch)
                };
                let children = self
                    .pool
                    .list_dir_shared_by_id(ctx.file_id)
                    .map_err(pool_error)?;
                let dot = matches(".");
                let dot_dot = matches("..");
                if dot || dot_dot {
                    let dir = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
                    if !dir.name.is_empty() {
                        if dot {
                            add(".", &dir)?;
                        }
                        if dot_dot {
                            let parent = self.pool.stat_id(dir.parent_id).map_err(pool_error)?;
                            add("..", &parent)?;
                        }
                    }
                }
                for entry in children.iter() {
                    if matches(&entry.name) {
                        add(&entry.name, entry)?;
                    }
                }
            }
            drop(lock);
            snap.populated = true;
            snap.pattern = effective_pattern;
        }
        Ok(ctx.dir_buffer.read(marker, buffer))
    }

    fn get_dir_info_by_name(
        &self,
        ctx: &FileContext,
        file_name: &U16CStr,
        out_dir_info: &mut DirInfo,
    ) -> Result<()> {
        let _timer = self.time(TimedCallback::GetDirInfoByName);
        let name = path(file_name)?;
        let not_found = || FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND);
        let (display_name, entry) = match name.as_str() {
            "." | ".." => {
                let dir = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
                if dir.name.is_empty() {
                    return Err(not_found());
                }
                if name == "." {
                    (Some("."), dir)
                } else {
                    (
                        Some(".."),
                        self.pool.stat_id(dir.parent_id).map_err(pool_error)?,
                    )
                }
            }
            name => match self.pool.stat_child(ctx.file_id, name) {
                Ok(entry) => (None, entry),
                Err(PoolError::NotFound | PoolError::InvalidPath) => return Err(not_found()),
                Err(error) => return Err(pool_error(error)),
            },
        };
        let display_name = display_name.unwrap_or(entry.name.as_str());
        let mut name_utf16 = [0; MAX_NAME_UTF16_UNITS];
        let mut len = 0;
        for unit in display_name.encode_utf16() {
            let slot = name_utf16.get_mut(len).ok_or_else(not_found)?;
            *slot = unit;
            len += 1;
        }
        out_dir_info.set_name_raw(&name_utf16[..len])?;
        *out_dir_info.file_info_mut() = file_info(&entry);
        Ok(())
    }

    fn control(
        &self,
        ctx: &FileContext,
        code: u32,
        input: &[u8],
        _output: &mut [u8],
    ) -> Result<u32> {
        self.control_file(ctx, code, input)
    }
}

fn path(file_name: &U16CStr) -> Result<String> {
    file_name
        .to_string()
        .map_err(|_| FspError::NTSTATUS(STATUS_OBJECT_NAME_INVALID))
}

fn attributes_for(kind: NodeKind, attributes: u32) -> u32 {
    let attributes = attributes & !(FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_NORMAL);
    match kind {
        NodeKind::Directory => attributes | FILE_ATTRIBUTE_DIRECTORY,
        NodeKind::File if attributes == 0 => FILE_ATTRIBUTE_NORMAL,
        NodeKind::File => attributes,
    }
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}

fn file_info(entry: &FileEntry) -> FileInfo {
    FileInfo {
        file_attributes: attributes_for(entry.kind, entry.attributes),
        allocation_size: entry.size.div_ceil(ALLOCATION_UNIT) * ALLOCATION_UNIT,
        file_size: entry.size,
        creation_time: to_filetime(entry.created_ns),
        last_access_time: to_filetime(entry.accessed_ns),
        last_write_time: to_filetime(entry.modified_ns),
        change_time: to_filetime(entry.modified_ns),
        index_number: entry.id,
        ..FileInfo::default()
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod lifecycle_tests;

#[cfg(test)]
mod mock_backend_tests;
