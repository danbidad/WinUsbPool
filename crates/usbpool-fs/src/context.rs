use std::ffi::c_void;
use std::sync::Arc;

use usbpool_core::{FileEntry, NodeKind, PoolEngine};
use windows_sys::Wdk::Storage::FileSystem::{FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE};
use windows_sys::Win32::Foundation::{
    STATUS_END_OF_FILE, STATUS_FILE_IS_A_DIRECTORY, STATUS_NOT_A_DIRECTORY, STATUS_NOT_SUPPORTED,
    STATUS_OBJECT_NAME_INVALID,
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
pub(crate) const ALLOCATION_UNIT: u64 = 256 * 1024;

pub(crate) struct UsbPoolFs {
    pool: Arc<PoolEngine>,
    label: String,
    security: SecurityDescriptor,
}

pub(crate) struct FileContext {
    file_id: u64,
    is_dir: bool,
    dir_buffer: DirBuffer,
}

impl UsbPoolFs {
    pub(crate) fn new(pool: Arc<PoolEngine>, label: Option<String>) -> Result<Self> {
        Ok(Self {
            label: label.unwrap_or_else(|| pool.manifest().pool_name.clone()),
            pool,
            security: SecurityDescriptor::new()?,
        })
    }

    fn opened(&self, entry: FileEntry, info: &mut OpenFileInfo) -> Result<FileContext> {
        let mut parents = Vec::new();
        let mut node = entry.clone();
        while node.parent_id != node.id {
            let parent = self.pool.stat_id(node.parent_id).map_err(pool_error)?;
            parents.push(node.name);
            node = parent;
        }
        let mut name = vec![u16::from(b'\\')];
        for part in parents.iter().rev() {
            if name.len() > 1 {
                name.push(u16::from(b'\\'));
            }
            name.extend(part.encode_utf16());
        }
        if name.len() * 2 < FSP_FSCTL_TRANSACT_RSP_BUFFER_SIZEMAX
            && name.len() * 2 <= usize::from(info.normalized_name_size())
        {
            info.set_normalized_name(&name, None);
        }
        *info.as_mut() = file_info(&entry);
        Ok(FileContext {
            file_id: entry.id,
            is_dir: entry.kind == NodeKind::Directory,
            dir_buffer: DirBuffer::new(),
        })
    }

    fn can_delete(&self, file_name: &U16CStr) -> Result<()> {
        self.pool
            .can_delete_path(&path(file_name)?)
            .map_err(pool_error)
    }
}

impl FileSystemContext for UsbPoolFs {
    type FileContext = FileContext;

    fn get_volume_info(&self, info: &mut VolumeInfo) -> Result<()> {
        let space = self.pool.volume_space().map_err(pool_error)?;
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
        let entry = self.pool.stat_path(&path(file_name)?).map_err(pool_error)?;
        Ok(FileSecurity {
            reparse: false,
            sz_security_descriptor: self.security.copy_to(descriptor)?,
            attributes: attributes_for(entry.kind, entry.attributes),
        })
    }

    fn get_security(&self, _ctx: &FileContext, descriptor: Option<&mut [c_void]>) -> Result<u64> {
        self.security.copy_to(descriptor)
    }

    fn open(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        _access: FILE_ACCESS_RIGHTS,
        info: &mut OpenFileInfo,
    ) -> Result<FileContext> {
        let entry = self.pool.stat_path(&path(file_name)?).map_err(pool_error)?;
        match entry.kind {
            NodeKind::Directory if create_options & FILE_NON_DIRECTORY_FILE != 0 => {
                Err(FspError::NTSTATUS(STATUS_FILE_IS_A_DIRECTORY))
            }
            NodeKind::File if create_options & FILE_DIRECTORY_FILE != 0 => {
                Err(FspError::NTSTATUS(STATUS_NOT_A_DIRECTORY))
            }
            _ => self.opened(entry, info),
        }
    }

    fn create(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        _access: FILE_ACCESS_RIGHTS,
        attributes: FILE_FLAGS_AND_ATTRIBUTES,
        _descriptor: Option<&[c_void]>,
        _allocation_size: u64,
        extra_buffer: Option<&[u8]>,
        _extra_buffer_is_reparse_point: bool,
        info: &mut OpenFileInfo,
    ) -> Result<FileContext> {
        if extra_buffer.is_some_and(|bytes| !bytes.is_empty()) {
            return Err(FspError::NTSTATUS(STATUS_NOT_SUPPORTED));
        }
        let path = path(file_name)?;
        let entry = if create_options & FILE_DIRECTORY_FILE != 0 {
            self.pool
                .create_dir(&path, attributes_for(NodeKind::Directory, attributes))
        } else {
            self.pool.create_file(
                &path,
                attributes_for(NodeKind::File, attributes | FILE_ATTRIBUTE_ARCHIVE),
            )
        }
        .map_err(pool_error)?;
        self.opened(entry, info)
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
        if extra_buffer.is_some_and(|bytes| !bytes.is_empty()) {
            return Err(FspError::NTSTATUS(STATUS_NOT_SUPPORTED));
        }
        let entry = self
            .pool
            .set_file_size(ctx.file_id, 0)
            .map_err(pool_error)?;
        let mut updated = attributes | FILE_ATTRIBUTE_ARCHIVE;
        if !replace_attributes {
            updated |= entry.attributes;
        }
        let entry = self
            .pool
            .set_file_times_and_attrs(
                ctx.file_id,
                Some(attributes_for(NodeKind::File, updated)),
                None,
                None,
                None,
            )
            .map_err(pool_error)?;
        *info = file_info(&entry);
        Ok(())
    }

    fn cleanup(&self, ctx: &FileContext, file_name: Option<&U16CStr>, flags: u32) {
        let result = if FspCleanupFlags::FspCleanupDelete.is_flagged(flags) {
            file_name.map(|name| {
                let name = path(name)?;
                self.pool.delete_path(&name).map_err(pool_error)
            })
        } else if !ctx.is_dir {
            Some(self.pool.flush_file(ctx.file_id).map_err(pool_error))
        } else {
            None
        };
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

    fn close(&self, _ctx: FileContext) {}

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
        // WinFsp serializes writes and size changes for each file.
        let entry = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
        let offset = if write_to_eof { entry.size } else { offset };
        let count = if constrained_io {
            entry.size.saturating_sub(offset).min(buffer.len() as u64) as usize
        } else {
            buffer.len()
        };
        let written = self
            .pool
            .write_at(ctx.file_id, offset, &buffer[..count])
            .map_err(pool_error)?;
        self.get_file_info(ctx, info)?;
        Ok(written as u32)
    }

    fn flush(&self, ctx: Option<&FileContext>, info: &mut FileInfo) -> Result<()> {
        match ctx {
            Some(ctx) => {
                if !ctx.is_dir {
                    self.pool.flush_file(ctx.file_id).map_err(pool_error)?;
                }
                self.get_file_info(ctx, info)
            }
            None => self.pool.flush_all().map_err(pool_error),
        }
    }

    fn get_file_info(&self, ctx: &FileContext, info: &mut FileInfo) -> Result<()> {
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
        let kind = if ctx.is_dir {
            NodeKind::Directory
        } else {
            NodeKind::File
        };
        let attrs = (!matches!(attrs, 0 | u32::MAX)).then(|| attributes_for(kind, attrs));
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
        if ctx.is_dir {
            return Err(FspError::NTSTATUS(STATUS_FILE_IS_A_DIRECTORY));
        }
        let mut entry = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
        if !set_allocation_size || new_size < entry.size {
            entry = self
                .pool
                .set_file_size(ctx.file_id, new_size)
                .map_err(pool_error)?;
        }
        *info = file_info(&entry);
        Ok(())
    }

    fn set_delete(&self, _ctx: &FileContext, file_name: &U16CStr, delete_file: bool) -> Result<()> {
        if delete_file {
            self.can_delete(file_name)?;
        }
        Ok(())
    }

    fn rename(
        &self,
        _ctx: &FileContext,
        file_name: &U16CStr,
        new_name: &U16CStr,
        replace: bool,
    ) -> Result<()> {
        self.pool
            .rename(&path(file_name)?, &path(new_name)?, replace)
            .map_err(pool_error)
    }

    fn read_directory(
        &self,
        ctx: &FileContext,
        _pattern: Option<&U16CStr>,
        marker: DirMarker,
        buffer: &mut [u8],
    ) -> Result<u32> {
        if marker.is_none() {
            let dir = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
            let mut children = self.pool.list_dir_by_id(ctx.file_id).map_err(pool_error)?;
            children.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            let lock = ctx.dir_buffer.acquire(true, None)?;
            let add = |name: &str, entry: &FileEntry| -> Result<()> {
                let mut item = DirInfo::<255>::new();
                item.set_name(name)?;
                *item.file_info_mut() = file_info(entry);
                lock.write(&mut item)
            };
            if dir.id != dir.parent_id {
                let parent = self.pool.stat_id(dir.parent_id).map_err(pool_error)?;
                add(".", &dir)?;
                add("..", &parent)?;
            }
            for entry in children {
                add(&entry.name, &entry)?;
            }
        }
        Ok(ctx.dir_buffer.read(marker, buffer))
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
