use std::collections::HashMap;

use usbpool_core::{FileEntry, FsBackend, MAX_NAME_UTF16_UNITS};
use winfsp::filesystem::{DirBufferLock, DirInfo, WideNameInfo};
use winfsp::Result;

use super::{file_info, pool_error, UsbPoolFs};

const MAX_DENTRIES: usize = 4096;
const DENTRY_RETRIES: usize = 3;

#[derive(Default)]
pub(super) struct DentryCache {
    pub(super) epoch: u64,
    pub(super) entries: HashMap<u64, (u64, String)>,
}

#[derive(Default)]
pub(super) struct DirSnapshotState {
    pub(super) populated: bool,
    pub(super) pattern: Option<String>,
}

impl<B: FsBackend> UsbPoolFs<B> {
    pub(super) fn invalidate_dentries(&self) {
        let mut cache = self.dentries.lock().unwrap();
        cache.entries.clear();
        cache.epoch = cache.epoch.wrapping_add(1);
    }

    pub(super) fn invalidate_directory_dentry(&self, id: u64) {
        let mut cache = self.dentries.lock().unwrap();
        cache.entries.remove(&id);
        // Reject in-flight lookups that could reinsert this directory.
        cache.epoch = cache.epoch.wrapping_add(1);
    }

    pub(super) fn normalized_path(&self, entry: &FileEntry) -> Result<String> {
        self.normalized_path_with(entry, |id| self.pool.stat_id(id).map_err(pool_error))
    }

    pub(super) fn normalized_path_with(
        &self,
        entry: &FileEntry,
        mut stat_id: impl FnMut(u64) -> Result<FileEntry>,
    ) -> Result<String> {
        for _ in 0..DENTRY_RETRIES {
            let epoch = self.dentries.lock().unwrap().epoch;
            let path = Self::walk_normalized_path(entry, |id| {
                {
                    let cache = self.dentries.lock().unwrap();
                    if cache.epoch != epoch {
                        return Ok(None);
                    }
                    if let Some(dentry) = cache.entries.get(&id) {
                        return Ok(Some(dentry.clone()));
                    }
                }

                let parent = stat_id(id);
                let mut cache = self.dentries.lock().unwrap();
                if cache.epoch != epoch {
                    return Ok(None);
                }
                let parent = parent?;
                let dentry = (parent.parent_id, parent.name);
                if cache.entries.len() >= MAX_DENTRIES {
                    cache.entries.clear();
                }
                cache.entries.insert(id, dentry.clone());
                Ok(Some(dentry))
            })?;
            if let Some(path) = path {
                return Ok(path);
            }
        }
        // Frequent namespace changes can keep invalidating an otherwise valid walk.
        let path = Self::walk_normalized_path(entry, |id| {
            let parent = stat_id(id)?;
            Ok(Some((parent.parent_id, parent.name)))
        })?;
        Ok(path.expect("uncached walk cannot request a retry"))
    }

    fn walk_normalized_path(
        entry: &FileEntry,
        mut parent: impl FnMut(u64) -> Result<Option<(u64, String)>>,
    ) -> Result<Option<String>> {
        if entry.name.is_empty() {
            return Ok(Some("\\".into()));
        }
        let mut components = vec![entry.name.clone()];
        let mut id = entry.parent_id;
        loop {
            let Some((parent_id, name)) = parent(id)? else {
                return Ok(None);
            };
            if name.is_empty() {
                break;
            }
            components.push(name);
            id = parent_id;
        }
        let mut path = String::new();
        for component in components.iter().rev() {
            path.push('\\');
            path.push_str(component);
        }
        Ok(Some(path))
    }
}

pub(super) fn write_directory_entry(
    lock: &DirBufferLock<'_>,
    name: &str,
    entry: &FileEntry,
) -> Result<()> {
    // Older metadata can contain names that do not fit in the WinFsp entry.
    if name.encode_utf16().count() > MAX_NAME_UTF16_UNITS {
        return Ok(());
    }
    let mut item = DirInfo::<MAX_NAME_UTF16_UNITS>::new();
    item.set_name(name)?;
    *item.file_info_mut() = file_info(entry);
    lock.write(&mut item)
}
