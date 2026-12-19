use std::sync::Arc;
use std::time::Duration;

use crate::{
    FileEntry, FileTier, NodeKind, PoolEngine, PoolManifest, Result, ShutdownOptions,
    ShutdownReport, SpaceReservationGuard, VolumeSpace,
};

/// Storage operations used by the filesystem adapter.
pub trait FsBackend: Send + Sync {
    fn manifest(&self) -> &PoolManifest;
    fn is_read_only(&self) -> bool;
    fn is_writeback_cached(&self) -> bool;
    fn stat_path(&self, path: &str) -> Result<FileEntry>;
    fn stat_path_opened(&self, path: &str) -> Result<FileEntry>;
    fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)>;
    fn stat_child(&self, parent_id: u64, name: &str) -> Result<FileEntry>;
    fn stat_id(&self, file_id: u64) -> Result<FileEntry>;
    fn list_dir_by_id(&self, dir_id: u64) -> Result<Vec<FileEntry>>;
    fn list_dir_shared_by_id(&self, dir_id: u64) -> Result<Arc<[FileEntry]>>;
    fn create_file_opened(&self, path: &str, attrs: u32) -> Result<FileEntry>;
    fn create_dir(&self, path: &str, attrs: u32) -> Result<FileEntry>;
    fn read_at(&self, file_id: u64, offset: u64, buf: &mut [u8]) -> Result<usize>;
    fn write_at_info(
        &self,
        file_id: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained_io: bool,
    ) -> Result<(usize, FileEntry)>;
    fn zero_range(&self, file_id: u64, start: u64, end: u64) -> Result<()>;
    fn set_file_size(&self, file_id: u64, new_size: u64) -> Result<FileEntry>;
    fn set_file_times_and_attrs(
        &self,
        file_id: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry>;
    fn can_delete_path(&self, path: &str) -> Result<()>;
    fn delete_path(&self, path: &str) -> Result<()>;
    fn rename(&self, old: &str, new: &str, replace: bool) -> Result<()>;
    fn note_file_opened(&self, file_id: u64);
    fn note_file_closed(&self, file_id: u64);
    fn flush_file(&self, file_id: u64) -> Result<()>;
    fn flush_all(&self) -> Result<()>;
    fn volume_space_snapshot(&self, refresh: Duration) -> Result<VolumeSpace>;
    fn try_reserve_space(
        &self,
        file: Option<u64>,
        additional: u64,
    ) -> Result<SpaceReservationGuard>;
    fn replace_space_reservation(
        &self,
        previous: &mut SpaceReservationGuard,
        additional: u64,
    ) -> Result<()>;
    fn shutdown_with_options(&self, options: ShutdownOptions) -> Result<ShutdownReport>;
}

impl FsBackend for PoolEngine {
    fn manifest(&self) -> &PoolManifest {
        PoolEngine::manifest(self)
    }

    fn is_read_only(&self) -> bool {
        PoolEngine::is_read_only(self)
    }

    fn is_writeback_cached(&self) -> bool {
        PoolEngine::is_writeback_cached(self)
    }

    fn stat_path(&self, path: &str) -> Result<FileEntry> {
        PoolEngine::stat_path(self, path)
    }

    fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        PoolEngine::stat_path_opened(self, path)
    }

    fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        PoolEngine::stat_security_path(self, path)
    }

    fn stat_child(&self, parent_id: u64, name: &str) -> Result<FileEntry> {
        PoolEngine::stat_child(self, parent_id, name)
    }

    fn stat_id(&self, file_id: u64) -> Result<FileEntry> {
        PoolEngine::stat_id(self, file_id)
    }

    fn list_dir_by_id(&self, dir_id: u64) -> Result<Vec<FileEntry>> {
        PoolEngine::list_dir_by_id(self, dir_id)
    }

    fn list_dir_shared_by_id(&self, dir_id: u64) -> Result<Arc<[FileEntry]>> {
        PoolEngine::list_dir_shared_by_id(self, dir_id)
    }

    fn create_file_opened(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        PoolEngine::create_file_opened(self, path, attrs)
    }

    fn create_dir(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        PoolEngine::create_dir(self, path, attrs)
    }

    fn read_at(&self, file_id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        PoolEngine::read_at(self, file_id, offset, buf)
    }

    fn write_at_info(
        &self,
        file_id: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained_io: bool,
    ) -> Result<(usize, FileEntry)> {
        PoolEngine::write_at_info(self, file_id, offset, data, write_to_eof, constrained_io)
    }

    fn zero_range(&self, file_id: u64, start: u64, end: u64) -> Result<()> {
        PoolEngine::zero_range(self, file_id, start, end)
    }

    fn set_file_size(&self, file_id: u64, new_size: u64) -> Result<FileEntry> {
        PoolEngine::set_file_size(self, file_id, new_size)
    }

    fn set_file_times_and_attrs(
        &self,
        file_id: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        PoolEngine::set_file_times_and_attrs(self, file_id, attrs, created, modified, accessed)
    }

    fn can_delete_path(&self, path: &str) -> Result<()> {
        PoolEngine::can_delete_path(self, path)
    }

    fn delete_path(&self, path: &str) -> Result<()> {
        PoolEngine::delete_path(self, path)
    }

    fn rename(&self, old: &str, new: &str, replace: bool) -> Result<()> {
        PoolEngine::rename(self, old, new, replace)
    }

    fn note_file_opened(&self, file_id: u64) {
        PoolEngine::note_file_opened(self, file_id)
    }

    fn note_file_closed(&self, file_id: u64) {
        PoolEngine::note_file_closed(self, file_id)
    }

    fn flush_file(&self, file_id: u64) -> Result<()> {
        PoolEngine::flush_file(self, file_id)
    }

    fn flush_all(&self) -> Result<()> {
        PoolEngine::flush_all(self)
    }

    fn volume_space_snapshot(&self, refresh: Duration) -> Result<VolumeSpace> {
        PoolEngine::volume_space_snapshot(self, refresh)
    }

    fn try_reserve_space(
        &self,
        file: Option<u64>,
        additional: u64,
    ) -> Result<SpaceReservationGuard> {
        PoolEngine::try_reserve_space(self, file, additional)
    }

    fn replace_space_reservation(
        &self,
        previous: &mut SpaceReservationGuard,
        additional: u64,
    ) -> Result<()> {
        PoolEngine::replace_space_reservation(self, previous, additional)
    }

    fn shutdown_with_options(&self, options: ShutdownOptions) -> Result<ShutdownReport> {
        PoolEngine::shutdown_with_options(self, options)
    }
}

impl FileEntry {
    /// Create an entry with empty file data and unset timestamps for a filesystem backend.
    pub fn new(id: u64, parent_id: u64, name: String, kind: NodeKind, attributes: u32) -> Self {
        Self {
            id,
            parent_id,
            name,
            kind,
            size: 0,
            created_ns: 0,
            modified_ns: 0,
            accessed_ns: 0,
            attributes,
            tier: FileTier::Normal,
            last_write_ns: 0,
            random_writes: 0,
            incompressible: false,
        }
    }
}
