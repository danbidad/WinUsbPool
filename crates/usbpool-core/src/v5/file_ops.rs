use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, MutexGuard};
use std::time::Duration;

use super::codec::{self, Operation};
use super::invalid;
use super::pool::{
    BufferedStripe, Mutable, Publisher, RmwSource, V5Pool, check_delete, clear_extents,
    copy_padded, extend_dirty_bounds, new_node, target,
};
use super::replay::View;
use super::stage;
use super::tiering::HotFileInfo;
use super::writer::{self, FileStripes, Stripes};

use crate::common::model::{name_key, now_ns, valid_name_for_load};
use crate::{CacheMode, FileEntry, FileTier, NodeKind, PoolError, Result};

impl V5Pool {
    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        self.stat_visible(&state, &committed, id)
    }

    pub(crate) fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        let node = state.overlay.node(&committed, id)?;
        let attributes = if node.kind == NodeKind::File {
            state
                .overlay
                .updated
                .get(&id)
                .map_or(node.attributes, |(_, updated)| updated.attributes)
        } else {
            node.attributes
        };
        Ok((node.kind, attributes))
    }

    pub(crate) fn stat_child(&self, parent_id: u64, name: &str) -> Result<FileEntry> {
        if !valid_name_for_load(name) {
            return Err(PoolError::InvalidPath);
        }
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        if state.overlay.hidden(&committed, parent_id) {
            return Err(PoolError::NotFound);
        }
        if state.overlay.node(&committed, parent_id)?.kind != NodeKind::Directory {
            return Err(PoolError::NotADirectory);
        }
        if parent_id == 1 && super::reserved_import_name(name) {
            return Err(PoolError::NotFound);
        }
        let id = state
            .overlay
            .lookup_child(&committed, parent_id, name)
            .ok_or(PoolError::NotFound)?;
        self.stat_visible(&state, &committed, id)
    }

    pub fn stat_id(&self, id: u64) -> Result<FileEntry> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        if state.overlay.hidden(&committed, id) {
            return Err(PoolError::NotFound);
        }
        self.stat_visible(&state, &committed, id)
    }

    pub fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        let entry = self.stat_visible(&state, &committed, id)?;
        if entry.kind == NodeKind::File {
            *state.opened.entry(entry.id).or_default() += 1;
        }
        Ok(entry)
    }

    pub(super) fn stat_visible(&self, state: &Mutable, committed: &View, id: u64) -> Result<FileEntry> {
        Ok(self.snapshot_entry(state, committed, id)?())
    }

    fn visible_file_size(state: &Mutable, committed: &View, node: &FileEntry, dirty_end: u64) -> u64 {
        state
            .overlay
            .size_override
            .get(&node.id)
            .map(|&(_, size)| size)
            .or_else(|| committed.nodes.get(&node.id).map(|entry| entry.size))
            .unwrap_or(node.size)
            .max(dirty_end)
    }

    fn snapshot_entry(
        &self,
        state: &Mutable,
        committed: &View,
        id: u64,
    ) -> Result<impl FnOnce() -> FileEntry + use<>> {
        let mut node = state.overlay.node(committed, id)?.clone();
        let dirty = state.dirty_bounds.get(&id).copied();
        if node.kind == NodeKind::File {
            let dirty_end = dirty.map_or(0, |(end, _)| end);
            node.size = Self::visible_file_size(state, committed, &node, dirty_end);
        }
        let updated = state.overlay.updated.get(&id).map(|(_, entry)| {
            (
                entry.modified_ns,
                entry.accessed_ns,
                entry.created_ns,
                entry.attributes,
            )
        });
        let tier = state.hot_files.get(&id).map(|hot| hot.tier);
        Ok(move || {
            if node.kind == NodeKind::File {
                if let Some((_, modified)) = dirty {
                    node.modified_ns = node.modified_ns.max(modified);
                }
                if let Some((modified, accessed, created, attributes)) = updated {
                    node.modified_ns = modified;
                    node.accessed_ns = accessed;
                    node.created_ns = created;
                    node.attributes = attributes;
                }
                node.last_write_ns = node.modified_ns;
                node.tier = tier.unwrap_or(node.tier);
            }
            node
        })
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<FileEntry>> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        self.list_dir_locked(state, committed, id)
    }

    pub fn list_dir_by_id(&self, id: u64) -> Result<Vec<FileEntry>> {
        self.list_dir_shared_by_id(id).map(|entries| entries.to_vec())
    }

    pub fn list_dir_shared_by_id(&self, id: u64) -> Result<Arc<[FileEntry]>> {
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let generation = (committed.revision(), state.overlay.epoch, state.ram_ver);
        if state.dir_cache_generation != Some(generation) {
            state.dir_cache_generation = Some(generation);
            state.dir_cache.clear();
        }
        if let Some(entries) = state.dir_cache.get(&id) {
            return Ok(entries.clone());
        }
        let snapshots = self.snapshot_dir(&state, &committed, id)?;
        let entries = Arc::from(Self::sort_dir(snapshots));
        if state.dir_cache.len() >= 128 {
            state.dir_cache.clear();
        }
        state.dir_cache.insert(id, Arc::clone(&entries));
        Ok(entries)
    }

    fn list_dir_locked(
        &self,
        state: MutexGuard<'_, Mutable>,
        committed: std::sync::RwLockReadGuard<'_, View>,
        id: u64,
    ) -> Result<Vec<FileEntry>> {
        let snapshots = self.snapshot_dir(&state, &committed, id)?;
        drop(committed);
        drop(state);
        Ok(Self::sort_dir(snapshots))
    }

    fn snapshot_dir(
        &self,
        state: &Mutable,
        committed: &View,
        id: u64,
    ) -> Result<Vec<impl FnOnce() -> FileEntry + use<>>> {
        if state.overlay.hidden(committed, id) {
            return Err(PoolError::NotFound);
        }
        if state.overlay.node(committed, id)?.kind != NodeKind::Directory {
            return Err(PoolError::NotADirectory);
        }
        let mut snapshots = Vec::new();
        for (key, child_id) in committed.children_of(id) {
            if !state
                .overlay
                .removed_children
                .contains(&(id, key.to_owned()))
                && !state.overlay.hidden(committed, child_id)
            {
                snapshots.push(self.snapshot_entry(state, committed, child_id)?);
            }
        }
        for ((parent, _), &child_id) in state
            .overlay
            .added_children
            .range((id, String::new())..)
            .take_while(|((p, _), _)| *p == id)
        {
            debug_assert_eq!(*parent, id);
            if !state.overlay.hidden(committed, child_id) {
                snapshots.push(self.snapshot_entry(state, committed, child_id)?);
            }
        }
        Ok(snapshots)
    }

    fn sort_dir(snapshots: Vec<impl FnOnce() -> FileEntry>) -> Vec<FileEntry> {
        let mut nodes: Vec<_> = snapshots.into_iter().map(|snapshot| snapshot()).collect();
        nodes.sort_by_cached_key(|node| (name_key(&node.name), node.id));
        nodes.dedup_by_key(|node| node.id);
        nodes
    }

    pub fn note_file_opened(&self, id: u64) {
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        if state.overlay.node(&committed, id).is_ok() {
            *state.opened.entry(id).or_default() += 1;
        }
    }

    pub fn note_file_closed(&self, id: u64) {
        let mut state = self.lock_mutable();
        if let Some(count) = state.opened.get_mut(&id) {
            *count -= 1;
            if *count == 0 {
                state.opened.remove(&id);
            } else {
                return;
            }
        }
        state.last_write_end.remove(&id);
    }

    /// Fast direct single-member read with full frame_hash + CRC + plain_hash verification.
    /// Falls back to full RAID5 group parity reconstruction ONLY when direct read fails.
    pub(super) fn groups_for_stripe<'a>(&self, view: &'a View, file: u64, idx: u64) -> impl Iterator<Item = u64> + 'a {
        let width = self.storage.stripe as u64;
        view.extents_in(file, idx * width, (idx + 1) * width)
            .map(|(_, extent)| view.block_slots[&extent.block_id].0)
    }

    pub(super) fn read_committed_stripe(&self, id: u64, idx: u64, writing: bool) -> Result<Arc<Vec<u8>>> {
        let start = idx * self.storage.stripe as u64;
        let mut plain = vec![0; self.storage.stripe];
        self.read_committed_span(id, start, &mut plain, writing)?;
        Ok(Arc::new(plain))
    }

    fn read_committed_span(&self, id: u64, start: u64, buf: &mut [u8], writing: bool) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        loop {
            let _reader = self.backing_readers.read().unwrap_or_else(|e| e.into_inner());
            let extents: Vec<_> = {
                let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
                view.extents_in(id, start, start + buf.len() as u64).map(|(offset, extent)| {
                    let (group, block) = view.block(extent.block_id).expect("validated extent");
                    (offset, extent, group.group_id, block.clone())
                }).collect()
            };
            let mut retry = false;
            buf.fill(0);
            for (offset, extent, group_id, block) in extents {
                if writing && self.suspect.lock().unwrap_or_else(|e| e.into_inner()).contains(&group_id) {
                    return Err(invalid("write touches an unprotected GROUP"));
                }
                let direct = if writing {
                    self.storage.read_block(&block).map(Arc::new)
                } else {
                    self.storage.read_plaintext_cached(&block)
                };
                let plain = match direct {
                    Ok(plain) => plain,
                    Err(_) => {
                        let group = self.committed.read().unwrap_or_else(|e| e.into_inner())
                            .groups.get(&group_id).cloned();
                        let Some(group) = group else {
                            retry = true;
                            break;
                        };
                        let check = self.storage.check_group(&group, Some(block.block_id));
                        if check.unprotected {
                            self.suspect.lock().unwrap_or_else(|e| e.into_inner()).insert(group_id);
                            if writing {
                                return Err(invalid("write touches an unprotected GROUP"));
                            }
                        }
                        let plain = Arc::new(check.target.ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData,
                                format!("committed block {} is unreadable", block.block_id))
                        })?);
                        self.storage.cache_block(block.block_id, Arc::clone(&plain));
                        plain
                    }
                };
                let from = offset.max(start);
                let to = extent.end.min(start + buf.len() as u64);
                let in_block = extent.offset_in_block as usize + (from - offset) as usize;
                let len = (to - from) as usize;
                buf[(from - start) as usize..(to - start) as usize]
                    .copy_from_slice(&plain[in_block..in_block + len]);
            }
            if !retry {
                return Ok(());
            }
        }
    }

    pub(super) fn read_committed(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let node = self.committed.read().unwrap_or_else(|e| e.into_inner()).node(id)?.clone();
        if node.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        let len = node.size.saturating_sub(offset).min(buf.len() as u64) as usize;
        self.read_committed_span(id, offset, &mut buf[..len], false)?;
        Ok(len)
    }

    pub fn read_at(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let (node, truncate_floor) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            let node = self.stat_visible(&state, &committed, id)?;
            let floor = state.overlay.truncate_floor.get(&id).map(|&(_, f)| f);
            (node, floor)
        };
        if node.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        let len = node.size.saturating_sub(offset).min(buf.len() as u64) as usize;
        let stripe = self.storage.stripe as u64;
        let mut done = 0;
        while done < len {
            let position = offset + done as u64;
            let idx = position / stripe;
            let within = (position % stripe) as usize;
            let count = (self.storage.stripe - within).min(len - done);

            let (ram_hit, in_stage) = if self.cache_mode == CacheMode::WriteBack {
                let state = self.lock_mutable();
                if let Some(buffered) = state.ram.get(&id).and_then(|s| s.get(&idx)) {
                    copy_padded(&buffered.data, within, &mut buf[done..done + count]);
                    (true, false)
                } else {
                    (
                        false,
                        state.staged.get(&id).is_some_and(|s| s.contains_key(&idx)),
                    )
                }
            } else {
                (false, false)
            };

            if !ram_hit {
                let staged_bytes = if in_stage {
                    let guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
                    guard
                        .as_ref()
                        .map(|stage| stage.stripe(id, idx))
                        .transpose()?
                        .flatten()
                } else {
                    None
                };
                if let Some(data) = staged_bytes {
                    copy_padded(&data, within, &mut buf[done..done + count]);
                } else if truncate_floor.is_some_and(|floor| idx * stripe >= floor) {
                    buf[done..done + count].fill(0);
                } else {
                    let kept = truncate_floor.map_or(count, |floor| {
                        floor.saturating_sub(position).min(count as u64) as usize
                    });
                    self.read_committed_span(id, position, &mut buf[done..done + kept], false)?;
                    buf[done + kept..done + count].fill(0);
                }
            }
            done += count;
        }
        self.client_bytes_read.fetch_add(done as u64, Relaxed);
        Ok(done)
    }

    pub fn create(
        &self,
        path: &str,
        kind: NodeKind,
        attributes: u32,
        opened: bool,
    ) -> Result<FileEntry> {
        if self.is_writeback_cached() {
            let mut state = self.lock_mutable();
            state.require_writer()?;
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let (parent, name) = state.overlay.target(&committed, path)?;
            state.guard_target(parent, &name)?;
            if state
                .overlay
                .lookup_child(&committed, parent, &name)
                .is_some()
            {
                return Err(PoolError::AlreadyExists);
            }
            let next_id = codec::end(state.overlay.next_node_id.max(committed.max_node), 1)?;
            state.overlay.next_node_id = next_id;
            let now = now_ns();
            let attrs = if kind == NodeKind::Directory {
                attributes | 0x10
            } else {
                attributes & !0x10
            };
            let tier = if self.auto_tier_active()
                && kind == NodeKind::File
                && self.manifest.auto_tier.matches(&name)
            {
                FileTier::HotRule
            } else {
                FileTier::Normal
            };
            let mut node = FileEntry {
                id: next_id,
                parent_id: parent,
                name: name.clone(),
                kind,
                size: 0,
                created_ns: now,
                modified_ns: now,
                accessed_ns: now,
                attributes: attrs,
                tier: FileTier::Normal,
                last_write_ns: now,
                random_writes: 0,
                incompressible: false,
            };
            let epoch = state.overlay.next_epoch();
            state.overlay.created.insert(node.id, (epoch, node.clone()));
            state.overlay.show_child(parent, name_key(&name), node.id);
            if tier == FileTier::HotRule {
                node.tier = FileTier::HotRule;
                state.hot_files.insert(
                    node.id,
                    HotFileInfo {
                        tier: FileTier::HotRule,
                        last_write_ns: now,
                        size: 0,
                    },
                );
                self.hot_files_count.fetch_add(1, Relaxed);
            }
            if opened {
                *state.opened.entry(node.id).or_default() += 1;
            }
            drop(committed);
            drop(state);
            self.schedule_meta();
            return Ok(node);
        }

        // Without WriteBack caching, publish synchronously to USB.
        let mut pub_guard = self.lock_publisher();
        let node = {
            let state = self.lock_mutable();
            state.require_writer()?;
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let (parent, name) = target(&committed, path)?;
            state.guard_target(parent, &name)?;
            if committed.child(parent, &name).is_some() {
                return Err(PoolError::AlreadyExists);
            }
            new_node(&committed, parent, name, kind, attributes)?
        };
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Node(node.clone())],
            FileStripes::new(),
        )?;
        if opened {
            let mut state = self.lock_mutable();
            *state.opened.entry(node.id).or_default() += 1;
        }
        Ok(node)
    }

    pub fn write_at(&self, id: u64, offset: u64, data: &[u8]) -> Result<FileEntry> {
        self.write_at_info(id, offset, data, false, false)
            .map(|(_, node)| node)
    }

    pub fn write_at_info(
        &self,
        id: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained: bool,
    ) -> Result<(usize, FileEntry)> {
        let (offset, count, entry) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            state.guard_node(&committed, id)?;
            state.require_writer()?;
            let entry = self.stat_visible(&state, &committed, id)?;
            if entry.kind != NodeKind::File {
                return Err(PoolError::IsADirectory);
            }
            let offset = if write_to_eof { entry.size } else { offset };
            let count = if constrained {
                entry.size.saturating_sub(offset).min(data.len() as u64) as usize
            } else {
                data.len()
            };
            (offset, count, entry)
        };
        let node = if count == 0 {
            codec::end(offset, 0)?;
            entry
        } else if self.is_writeback_cached() {
            self.write_writeback(id, offset, &data[..count])?
        } else {
            let mut pub_guard = self.lock_publisher();
            self.write_immediate(&mut pub_guard, id, offset, &data[..count], false)?
        };
        self.client_bytes_written.fetch_add(count as u64, Relaxed);
        Ok((count, node))
    }

    fn load_non_ram_stripe(
        &self,
        id: u64,
        idx: u64,
        in_stage: bool,
        truncate_floor: Option<u64>,
    ) -> Result<Vec<u8>> {
        if in_stage {
            let guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(bytes) = guard
                .as_ref()
                .map(|stage| stage.stripe(id, idx))
                .transpose()?
                .flatten()
            {
                return Ok(bytes);
            }
        }
        let stripe = self.storage.stripe as u64;
        if truncate_floor.is_some_and(|floor| idx * stripe >= floor) {
            return Ok(vec![0; self.storage.stripe]);
        }
        let mut plain = Arc::unwrap_or_clone(self.read_committed_stripe(id, idx, true)?);
        if let Some(floor) = truncate_floor {
            let start_byte = idx * stripe;
            if floor > start_byte && floor < start_byte + stripe {
                plain[(floor - start_byte) as usize..].fill(0);
            }
        }
        Ok(plain)
    }

    fn write_writeback(&self, id: u64, offset: u64, data: &[u8]) -> Result<FileEntry> {
        self.write_writeback_range(id, offset, data, false)
    }

    fn write_writeback_range(
        &self,
        id: u64,
        offset: u64,
        data: &[u8],
        keep_size: bool,
    ) -> Result<FileEntry> {
        codec::end(offset, data.len() as u64)?;
        let stripe = self.storage.stripe;
        let ram_only = self.manifest.max_cache_bytes == 0;
        let ram_limit = self.manifest.ram_cache_bytes;
        let batch_limit = if ram_only {
            (writer::BATCH_BYTES as u64).min(ram_limit) as usize
        } else {
            writer::BATCH_BYTES
        };
        let batch = (batch_limit / stripe).max(1) * stripe;
        let ram_would_overflow = |new_ram| {
            new_ram != 0
                && self.ram_dirty_bytes.load(Relaxed) + new_ram > ram_limit
        };
        let local_limit = self
            .manifest
            .max_cache_bytes
            .saturating_add(self.manifest.ram_cache_bytes);
        let mut written = 0;
        let mut result = None;
        let mut spill_attempted = false;
        let mut local_exhausted = false;
        while written < data.len() {
            let start = offset + written as u64;
            let within_batch = (start % stripe as u64) as usize;
            let mut state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.require_writer()?;
            state.guard_node(&committed, id)?;
            let visible = self.stat_visible(&state, &committed, id)?;
            let last = (data.len() - written).min(batch - within_batch);
            let last = if keep_size {
                (visible.size.saturating_sub(start).min(last as u64)) as usize
            } else {
                last
            };
            if last == 0 {
                break;
            }
            let write_end = start + last as u64;
            let indices = start / stripe as u64..=(write_end - 1) / stripe as u64;
            let mut patches = Vec::new();
            for idx in indices {
                let position = idx * stripe as u64;
                let from = start.max(position);
                let to = write_end.min(position + stripe as u64);
                let bytes =
                    &data[written + (from - start) as usize..written + (to - start) as usize];
                let within = (from - position) as usize;
                let source = Self::write_rmw_source(&state, &committed, id, idx, position);
                let full = bytes.len() == stripe;
                if full && {
                    let suspect = self.suspect.lock().unwrap_or_else(|e| e.into_inner());
                    self.groups_for_stripe(&committed, id, idx).any(|gid| suspect.contains(&gid))
                }
                {
                    return Err(invalid("write touches an unprotected GROUP"));
                }
                patches.push((
                    idx,
                    within,
                    bytes,
                    full,
                    if full { None } else { source },
                ));
            }

            let growth = |state: &Mutable, size: u64| {
                let mut ram_bytes = 0;
                let mut local_bytes = 0;
                let mut ram_slots = 0;
                let mut unique_slots = 0;
                for &(idx, _, _, _, _) in &patches {
                    let ram = state.ram.get(&id).and_then(|map| map.get(&idx));
                    let staged = state.staged.get(&id).and_then(|map| map.get(&idx));
                    let old_ram = ram.map_or(0, |slot| slot.data.len());
                    let old_stage = staged.map_or(0, |slot| stage::valid_len(stripe, idx, slot.logical_end));
                    let len = stage::valid_len(stripe, idx, size);
                    ram_bytes += len.saturating_sub(old_ram) as u64;
                    local_bytes += len.saturating_sub(old_ram.max(old_stage)) as u64;
                    ram_slots += u64::from(ram.is_none());
                    unique_slots += u64::from(ram.is_none() && staged.is_none());
                }
                (ram_bytes, local_bytes, ram_slots, unique_slots)
            };
            let (new_ram, new_local, _, _) = growth(&state, visible.size.max(write_end));

            if ram_only && ram_would_overflow(new_ram) {
                drop(committed);
                drop(state);
                if !self.stream_slice(None, false, true)? {
                    // Wait for in-flight writes and publish metadata that can block the planner.
                    let mut publisher = self.lock_publisher();
                    self.flush_overlay_with_publisher(&mut publisher, false)?;
                }
                continue;
            }
            if !ram_only
                && !local_exhausted
                && new_local != 0
                && self.unique_local_bytes.load(Relaxed) + new_local
                    > local_limit
            {
                drop(committed);
                drop(state);
                let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(pipeline) = &self.pipeline {
                    let mut state = pipeline.state.lock().unwrap();
                    if let Some(error) = &state.failure {
                        return Err(error.to_error());
                    }
                    if state.inflight_epochs != 0 {
                        state = self.close_open_epoch(planning, state, true);
                        self.schedule(Duration::ZERO);
                        if state.inflight_epochs != 0 {
                            drop(pipeline.changed.wait(state).unwrap());
                        }
                        continue;
                    }
                }
                let Ok(mut publisher) = self.publisher.try_lock() else {
                    drop(planning);
                    drop(self.publisher.lock().unwrap_or_else(|e| e.into_inner()));
                    continue;
                };
                // Recheck after acquiring the publisher. Another drain may already have made room.
                let needed = {
                    let state = self.lock_mutable();
                    let added = growth(&state, visible.size.max(write_end)).1;
                    added != 0 && self.unique_local_bytes.load(Relaxed) + added > local_limit
                };
                if needed {
                    local_exhausted =
                        !self.destage_one_batch(&mut publisher, None, false, false)?;
                }
                continue;
            }
            if !ram_only && !spill_attempted && ram_would_overflow(new_ram) {
                drop(committed);
                drop(state);
                self.spill_ram_to_stage(None, false)?;
                spill_attempted = true;
                continue;
            }

            // Only RAM misses need RMW outside the lock. Revalidate those sources before use,
            // and always patch the newest RAM slot if another client populated it in the meantime.
            let mut loaded = BTreeMap::new();
            let mut committed = committed;
            let needs_io = patches.iter().any(|patch| patch.4.is_some());
            let needs_prepare = needs_io || (keep_size && patches.iter().any(|patch| patch.3));
            if needs_prepare {
                drop(committed);
                drop(state);
                for &(idx, _, _, full, source) in &patches {
                    if full && keep_size {
                        self.read_committed_stripe(id, idx, true)?;
                    } else if let Some(source) = source {
                        let plain = self.load_non_ram_stripe(
                            id,
                            idx,
                            source.stage_version.is_some(),
                            source.truncate_floor,
                        );
                        loaded.insert(idx, plain);
                    }
                }
                #[cfg(test)]
                if needs_io {
                    let barrier = self.rmw_test_barrier.lock().unwrap().clone();
                    if let Some(barrier) = barrier {
                        barrier.wait();
                    }
                }
                state = self.lock_mutable();
                committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            }
            state.require_writer()?;
            state.guard_node(&committed, id)?;
            let visible = self.stat_visible(&state, &committed, id)?;
            if (keep_size && write_end > visible.size)
                || patches.iter().any(|&(idx, _, _, full, source)| {
                    !full
                        && !state.ram.get(&id).is_some_and(|map| map.contains_key(&idx))
                        && source != Self::write_rmw_source(&state, &committed, id, idx, idx * stripe as u64)
                })
            {
                continue;
            }
            let (new_ram, new_local, ram_slots, local_slots) = growth(&state, visible.size.max(write_end));
            for &(idx, _, _, full, _) in &patches {
                if !full && !state.ram.get(&id).is_some_and(|slots| slots.contains_key(&idx))
                    && loaded.get(&idx).is_some_and(Result::is_err)
                {
                    return Err(loaded.remove(&idx).unwrap().unwrap_err());
                }
            }
            if needs_prepare
                && if ram_only {
                    ram_would_overflow(new_ram)
                } else {
                    !local_exhausted
                        && new_local != 0
                        && self.unique_local_bytes.load(Relaxed) + new_local
                            > local_limit
                        && self.unique_local_stripes.load(Relaxed) != 0
                }
            {
                continue;
            }
            let now = now_ns();
            let prev_size = visible.size;
            let new_size = prev_size.max(write_end);
            let old_hot = state.hot_files.get(&id).map(|hot| hot.size);
            let ram_after_bytes = {
                if new_size > prev_size {
                    self.logical_usb_bytes
                        .fetch_add(new_size - prev_size, Relaxed);
                }
                if self.auto_tier_active() {
                    let is_random = match state.last_write_end.get(&id).copied() {
                        Some(end) => start != end && start < prev_size,
                        None => start != 0 && start < prev_size,
                    };
                    if new_size > self.manifest.auto_tier.max_hot_file_bytes {
                        state.hot_files.remove(&id);
                        state.random_writes.remove(&id);
                    } else if self.manifest.auto_tier.matches(&visible.name) {
                        state.hot_files.insert(
                            id,
                            HotFileInfo {
                                tier: FileTier::HotRule,
                                last_write_ns: now,
                                size: new_size,
                            },
                        );
                    } else if let Some(hot) = state.hot_files.get_mut(&id) {
                        hot.last_write_ns = now;
                        hot.size = new_size;
                    } else if is_random {
                        let rw = state.random_writes.entry(id).or_default();
                        *rw = rw.saturating_add(1);
                        if *rw >= self.manifest.auto_tier.random_write_threshold {
                            state.hot_files.insert(
                                id,
                                HotFileInfo {
                                    tier: FileTier::HotAuto,
                                    last_write_ns: now,
                                    size: new_size,
                                },
                            );
                        }
                    }
                }
                let mut ver = state.ram_ver;
                let slots = state.ram.entry(id).or_default();
                for (idx, within, bytes, full, _) in patches {
                    ver = ver.saturating_add(1);
                    let end = new_size.min((idx + 1) * stripe as u64);
                    if let Some(slot) = slots.get_mut(&idx).filter(|_| !full) {
                        let data = Arc::make_mut(&mut slot.data);
                        data.resize(stage::valid_len(stripe, idx, end), 0);
                        data[within..within + bytes.len()].copy_from_slice(bytes);
                        slot.end = end;
                        slot.modified = now;
                        slot.ver = ver;
                    } else {
                        let len = stage::valid_len(stripe, idx, end);
                        let data = if full || (within == 0 && bytes.len() == len && !loaded.contains_key(&idx)) {
                            bytes.to_vec()
                        } else {
                            let mut data = loaded.remove(&idx).transpose()?.unwrap_or_default();
                            data.resize(len, 0);
                            data[within..within + bytes.len()].copy_from_slice(bytes);
                            data
                        };
                        slots.insert(
                            idx,
                            BufferedStripe {
                                data: Arc::new(data),
                                end,
                                modified: now,
                                ver,
                            },
                        );
                    }
                }
                state.ram_ver = ver;
                if state.mtime_pins.remove(&id).is_some() {
                    let epoch = state.overlay.next_epoch();
                    let mut node = state.overlay.node(&committed, id)?.clone();
                    node.modified_ns = now;
                    node.last_write_ns = now;
                    if state.overlay.created.contains_key(&id) {
                        state.overlay.created.insert(id, (epoch, node));
                    } else {
                        state.overlay.updated.insert(id, (epoch, node));
                    }
                }
                if self.auto_tier_active() {
                    state.last_write_end.insert(id, write_end);
                }
                extend_dirty_bounds(
                    &mut state.dirty_bounds,
                    id,
                    new_size.min(write_end.div_ceil(stripe as u64) * stripe as u64),
                    now,
                );
                if self.auto_tier_active() {
                    let new_hot = state.hot_files.get(&id).map(|hot| hot.size);
                    let hot_bytes = self.hot_tier_bytes.load(Relaxed) - old_hot.unwrap_or(0)
                        + new_hot.unwrap_or(0);
                    self.hot_tier_bytes.store(hot_bytes, Relaxed);
                    self.hot_files_count
                        .store(state.hot_files.len() as u64, Relaxed);
                }
                self.unique_local_stripes.fetch_add(local_slots, Relaxed);
                self.ram_dirty_stripes.fetch_add(ram_slots, Relaxed);
                self.unique_local_bytes.fetch_add(new_local, Relaxed);
                self.ram_dirty_bytes.fetch_add(new_ram, Relaxed) + new_ram
            };
            result = Some(self.stat_visible(&state, &committed, id)?);
            drop(committed);
            drop(state);
            spill_attempted = false;
            local_exhausted = false;
            if !ram_only && ram_after_bytes >= self.spill_watermark() {
                let (signal, ready) = &*self.spill_wakeup;
                signal.lock().unwrap().pending = true;
                ready.notify_one();
            }

            // Start feeding the member workers while the client is still filling RAM.
            let start_bytes = (self.manifest.ram_cache_bytes / 16)
                .min(4 * 1024 * 1024)
                .max(stripe as u64);
            if self.grace > Duration::from_secs(60) {
                self.schedule(self.grace);
            } else if ram_after_bytes >= start_bytes || self.ram_dirty_stripes.load(Relaxed) >= 4096 {
                self.schedule(Duration::ZERO);
            } else {
                self.schedule(self.grace.min(Duration::from_secs(1)));
            }
            written += last;
        }
        match result {
            Some(entry) => Ok(entry),
            None => self.stat_id(id),
        }
    }

    fn write_rmw_source(
        state: &Mutable,
        committed: &View,
        id: u64,
        idx: u64,
        position: u64,
    ) -> Option<RmwSource> {
        if state.ram.get(&id).is_some_and(|map| map.contains_key(&idx)) {
            return None;
        }
        let source = state.rmw_source(id, idx, committed.map_revisions.get(&id).copied());
        let committed_size = committed.nodes.get(&id).map_or(0, |node| node.size);
        (source.stage_version.is_some() || position < committed_size).then_some(source)
    }

    pub(super) fn write_immediate(
        &self,
        pub_guard: &mut Publisher,
        id: u64,
        offset: u64,
        data: &[u8],
        raw: bool,
    ) -> Result<FileEntry> {
        codec::end(offset, data.len() as u64)?;
        let stripe = self.storage.stripe;
        let batch = (writer::BATCH_BYTES / stripe).max(1) * stripe;
        let mut result = self
            .committed
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .node(id)?
            .clone();
        if result.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        let mut written = 0;
        while written < data.len() {
            let start = offset + written as u64;
            let within_batch = (start % stripe as u64) as usize;
            let last = (data.len() - written).min(batch - within_batch);
            let mut fragments = Stripes::new();
            let mut copied = 0;
            while copied < last {
                let position = start + copied as u64;
                let within = (position % stripe as u64) as usize;
                let count = (stripe - within).min(last - copied);
                if within != 0 || count != stripe {
                    let mut prior = vec![0; count];
                    self.read_committed_span(id, position, &mut prior, true)?;
                }
                fragments.insert(position, data[written + copied..written + copied + count].to_vec().into());
                copied += count;
            }
            result.size = result.size.max(start + last as u64);
            result.modified_ns = now_ns();
            result.last_write_ns = result.modified_ns;
            let ops = vec![Operation::Node(result.clone())];
            let mut file_stripes = FileStripes::new();
            file_stripes.fragments.insert(id, fragments);
            if raw {
                file_stripes.raw_files.insert(id);
            }
            self.publish_direct(pub_guard, ops, file_stripes)?;
            written += last;
        }
        Ok(result)
    }

    pub fn set_file_size(&self, id: u64, size: u64) -> Result<FileEntry> {
        codec::end(0, size)?;
        if self.is_writeback_cached() {
            let stripe = self.storage.stripe as u64;
            let keep_stripes = size.div_ceil(stripe);
            let b_idx = size / stripe;

            let entry = loop {
                let planning = if size < self.stat_id(id)?.size {
                    Some(self.wait_mutation(|| {
                        let node = self.stat_id(id)?;
                        Ok((size < node.size).then_some(id))
                    })?)
                } else {
                    None
                };
                let (shrinking, source) = {
                    let state = self.lock_mutable();
                    state.require_writer()?;
                    let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                    state.guard_node(&committed, id)?;
                    let node = self.stat_visible(&state, &committed, id)?;
                    crate::common::model::require_file(&node)?;
                    if size == node.size {
                        return Ok(node);
                    }
                    let shrinking = size < node.size;
                    if shrinking && planning.is_none() {
                        continue;
                    }
                    let source = (shrinking
                        && size % stripe != 0
                        && !state
                            .ram
                            .get(&id)
                            .is_some_and(|map| map.contains_key(&b_idx)))
                    .then(|| {
                        state.rmw_source(
                            id,
                            b_idx,
                            committed.map_revisions.get(&id).copied(),
                        )
                    });
                    (shrinking, source)
                };
                if shrinking
                    && self.pipeline.as_ref().is_some_and(|pipeline| {
                        pipeline
                            .state
                            .lock()
                            .unwrap()
                            .inflight_files
                            .contains_key(&id)
                    })
                {
                    // An ordinary write can grow the file before this request
                    // finishes validating. Re-enter through the input barrier.
                    drop(planning);
                    continue;
                }
                let boundary = source.map(|token| {
                    self.load_non_ram_stripe(
                        id,
                        b_idx,
                        token.stage_version.is_some(),
                        token.truncate_floor,
                    )
                });
                let _spill = shrinking.then(|| self.stage_spill.lock().unwrap());
                let mut stage_guard =
                    shrinking.then(|| self.stage_db.lock().unwrap_or_else(|e| e.into_inner()));
                let mut state = self.lock_mutable();
                state.require_writer()?;
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                state.guard_node(&committed, id)?;
                let prev_visible = self.stat_visible(&state, &committed, id)?;
                let shrinking = size < prev_visible.size;
                let now = now_ns();
                if shrinking {
                    let Some(stage_guard) = stage_guard.as_mut() else {
                        // The file grew while a size extension was being prepared.
                        continue;
                    };
                    let mut new_boundary = None;
                    if size % stripe != 0 {
                        let mut plain = if let Some(slot) =
                            state.ram.get(&id).and_then(|map| map.get(&b_idx))
                        {
                            slot.data.clone()
                        } else {
                            let group = committed.map_revisions.get(&id).copied();
                            if source != Some(state.rmw_source(id, b_idx, group)) {
                                continue;
                            }
                            Arc::new(boundary.expect("validated truncate source")?)
                        };
                        let data = Arc::make_mut(&mut plain);
                        data.resize((size % stripe) as usize, 0);
                        new_boundary = Some(BufferedStripe {
                            data: plain,
                            end: size,
                            modified: now,
                            ver: state.ram_ver.saturating_add(1),
                        });
                    }
                    // If the boundary already lives in SSD staging, replace its bytes and
                    // logical end in the same transaction that drops the rest of the tail.
                    let mut staged_boundary = None;
                    if let Some(stage) = stage_guard.as_mut() {
                        let in_stage = state
                            .staged
                            .get(&id)
                            .is_some_and(|map| map.contains_key(&b_idx));
                        if in_stage && new_boundary.is_some() {
                            let boundary = new_boundary.take().unwrap();
                            staged_boundary =
                                Some(stage.truncate_with_boundary(id, b_idx, boundary)?);
                        } else {
                            stage.truncate_file_dirty(id, keep_stripes)?;
                        }
                    }
                    if let Some(ram_map) = state.ram.get_mut(&id) {
                        ram_map.split_off(&keep_stripes);
                        if staged_boundary.is_some() {
                            ram_map.remove(&b_idx);
                        }
                        if ram_map.is_empty() {
                            state.ram.remove(&id);
                        }
                    }
                    if let Some(staged_map) = state.staged.get_mut(&id) {
                        staged_map.split_off(&keep_stripes);
                        if let Some(meta) = staged_boundary {
                            staged_map.insert(b_idx, meta);
                        }
                        if staged_map.is_empty() {
                            state.staged.remove(&id);
                        }
                    }
                    if let Some(boundary) = new_boundary {
                        state.ram_ver = boundary.ver;
                        state.ram.entry(id).or_default().insert(b_idx, boundary);
                    }
                    state.last_write_end.remove(&id);
                    let epoch = state.overlay.next_epoch();
                    let prev_floor = state
                        .overlay
                        .truncate_floor
                        .get(&id)
                        .map(|&(_, f)| f)
                        .unwrap_or(u64::MAX);
                    state
                        .overlay
                        .truncate_floor
                        .insert(id, (epoch, prev_floor.min(size)));
                }
                let epoch = state.overlay.next_epoch();
                state.overlay.size_override.insert(id, (epoch, size));
                state.mtime_pins.remove(&id);
                if let Some((created_epoch, created)) = state.overlay.created.get_mut(&id) {
                    *created_epoch = epoch;
                    created.modified_ns = now;
                    created.last_write_ns = now;
                } else {
                    let mut updated = state.overlay.node(&committed, id)?.clone();
                    updated.modified_ns = now;
                    updated.last_write_ns = now;
                    state.overlay.updated.insert(id, (epoch, updated));
                }
                if size > prev_visible.size {
                    self.logical_usb_bytes
                        .fetch_add(size - prev_visible.size, Relaxed);
                } else {
                    let delta = prev_visible.size - size;
                    let _ = self
                        .logical_usb_bytes
                        .try_update(Relaxed, Relaxed, |v| Some(v.saturating_sub(delta)));
                }
                if self.auto_tier_active() {
                    let old_hot_size = state.hot_files.get(&id).map_or(0, |hot| hot.size);
                    if size > self.manifest.auto_tier.max_hot_file_bytes {
                        state.hot_files.remove(&id);
                        state.random_writes.remove(&id);
                    } else {
                        if size == 0 {
                            state.random_writes.remove(&id);
                        }
                        if let Some(hot) = state.hot_files.get_mut(&id) {
                            hot.size = size;
                            hot.last_write_ns = now;
                        }
                    }
                    if !shrinking {
                        let new_hot_size = state.hot_files.get(&id).map_or(0, |hot| hot.size);
                        self.hot_tier_bytes.store(
                            self.hot_tier_bytes.load(Relaxed) - old_hot_size + new_hot_size,
                            Relaxed,
                        );
                        self.hot_files_count.store(state.hot_files.len() as u64, Relaxed);
                    }
                }
                if shrinking {
                    state.refresh_dirty_bounds(id);
                    self.refresh_counters(&state);
                }
                // Extending EOF does not resize any buffered or staged stripe.
                break self.stat_visible(&state, &committed, id)?;
            };
            self.schedule_meta();
            return Ok(entry);
        }

        let mut pub_guard = self.lock_publisher();
        let (mut node, prior) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.guard_node(&committed, id)?;
            let node = committed.node(id)?;
            crate::common::model::require_file(node)?;
            (node.clone(), node.size)
        };
        if size == prior {
            return Ok(node);
        }
        node.size = size;
        node.modified_ns = now_ns();
        node.last_write_ns = node.modified_ns;
        let mut ops = vec![Operation::Node(node.clone())];
        clear_extents(&mut ops, id, size, prior);
        self.publish_direct(&mut pub_guard, ops, FileStripes::new())?;
        Ok(node)
    }

    pub fn zero_range(&self, id: u64, start: u64, end: u64) -> Result<()> {
        if self.is_writeback_cached() {
            return self.zero_writeback_range(id, start, end);
        }
        let mut pub_guard = self.lock_publisher();
        self.drain_with_publisher(&mut pub_guard, Some(id))?;
        let (mut node, ranges) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.guard_node(&committed, id)?;
            let node = committed.node(id)?;
            crate::common::model::require_file(node)?;
            let end = end.min(node.size);
            if start >= end {
                return Ok(());
            }
            let ranges: Vec<_> = committed.extents_in(id, start, end).map(|(offset, extent)| {
                (offset.max(start), extent.end.min(end))
            }).collect();
            (node.clone(), ranges)
        };
        for (offset, to) in ranges {
            let mut old = vec![0; (to - offset) as usize];
            self.read_committed_span(id, offset, &mut old, true)?;
        }
        let mut ops = Vec::new();
        let end = end.min(node.size);
        ops.push(Operation::SetExtents {
            file_id: id, range_start: start, range_end: end,
            extents: vec![codec::Extent { file_offset: start, len: end - start, block_id: 0, offset_in_block: 0 }],
        });
        node.modified_ns = now_ns();
        ops.push(Operation::Node(node));
        self.publish_direct(&mut pub_guard, ops, FileStripes::new())
    }

    fn zero_writeback_range(&self, id: u64, start: u64, end: u64) -> Result<()> {
        let stripe = self.storage.stripe as u64;
        let (end, indices) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.require_writer()?;
            state.guard_node(&committed, id)?;
            let node = self.stat_visible(&state, &committed, id)?;
            crate::common::model::require_file(&node)?;
            let end = end.min(node.size);
            if start >= end {
                return Ok(());
            }
            let range = start / stripe..end.div_ceil(stripe);
            let mut indices = BTreeSet::new();
            for (offset, extent) in committed.extents_in(id, start, end) {
                indices.extend(offset.max(start) / stripe..extent.end.min(end).div_ceil(stripe));
            }
            if let Some(map) = state.ram.get(&id) {
                indices.extend(map.range(range.clone()).map(|(&idx, _)| idx));
            }
            if let Some(map) = state.staged.get(&id) {
                indices.extend(map.range(range).map(|(&idx, _)| idx));
            }
            (end, indices)
        };
        if indices.is_empty() {
            self.set_file_times_and_attrs(id, None, None, Some(now_ns()), None)?;
            return Ok(());
        }
        let zeros = vec![0; writer::BATCH_BYTES.max(self.storage.stripe)];
        let mut runs = indices.into_iter().peekable();
        while let Some(first) = runs.next() {
            let mut last = first;
            while runs.peek() == Some(&(last + 1))
                && (last - first + 2) * stripe <= zeros.len() as u64
            {
                last = runs.next().unwrap();
            }
            let from = start.max(first * stripe);
            let to = end.min((last + 1) * stripe);
            self.write_writeback_range(id, from, &zeros[..(to - from) as usize], true)?;
        }
        Ok(())
    }

    pub fn set_file_times_and_attrs(
        &self,
        id: u64,
        attributes: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        if self.is_writeback_cached() {
            let entry = {
                let mut stage_guard = modified
                    .map(|_| self.stage_db.lock().unwrap_or_else(|e| e.into_inner()));
                let mut state = self.lock_mutable();
                state.require_writer()?;
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                state.guard_node(&committed, id)?;
                let mut node = state.overlay.node(&committed, id)?.clone();
                if let Some(attrs) = attributes {
                    node.attributes = attrs;
                }
                if let Some(time) = created {
                    node.created_ns = time;
                }
                if let Some(time) = modified {
                    if let Some(stripes) = state.staged.get_mut(&id) {
                        if let Some(stage) = stage_guard.as_mut().and_then(|guard| guard.as_mut()) {
                            stage.set_dirty_modified(id, time)?;
                        }
                        for stripe in stripes.values_mut() {
                            stripe.modified = time;
                        }
                    }
                    if let Some(stripes) = state.ram.get_mut(&id) {
                        for stripe in stripes.values_mut() {
                            stripe.modified = time;
                        }
                    }
                    if let Some((_, dirty_modified)) = state.dirty_bounds.get_mut(&id) {
                        *dirty_modified = time;
                    }
                    if node.kind == NodeKind::File {
                        let ram_ver = state.ram_ver;
                        state.mtime_pins.insert(id, (ram_ver, time));
                    }
                    node.modified_ns = time;
                    node.last_write_ns = time;
                }
                if let Some(time) = accessed {
                    node.accessed_ns = time;
                }
                let epoch = state.overlay.next_epoch();
                if state.overlay.created.contains_key(&id) {
                    state.overlay.created.insert(id, (epoch, node));
                } else {
                    state.overlay.updated.insert(id, (epoch, node));
                }
                self.stat_visible(&state, &committed, id)?
            };
            self.schedule_meta();
            return Ok(entry);
        }

        let mut pub_guard = self.lock_publisher();
        let node = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.guard_node(&committed, id)?;
            let mut node = committed.node(id)?.clone();
            if let Some(attrs) = attributes {
                node.attributes = attrs;
            }
            if let Some(time) = created {
                node.created_ns = time;
            }
            if let Some(time) = modified {
                node.modified_ns = time;
                node.last_write_ns = time;
            }
            if let Some(time) = accessed {
                node.accessed_ns = time;
            }
            node
        };
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Node(node.clone())],
            FileStripes::new(),
        )?;
        Ok(node)
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        state.guard_node(&committed, id)?;
        if state.overlay.has_children(&committed, id) {
            return Err(PoolError::NotEmpty);
        }
        Ok(())
    }

    pub(crate) fn clear_offline(&self) -> Result<()> {
        let mut pub_guard = self.lock_publisher();
        self.drain_with_publisher(&mut pub_guard, None)?;
        let order = {
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let state = self.lock_mutable();
            state.require_writer()?;
            let mut children = BTreeMap::<u64, Vec<u64>>::new();
            for (&id, node) in committed.nodes.range(2..) {
                if !committed.hidden(id) {
                    state.guard_node(&committed, id)?;
                    children.entry(node.parent_id).or_default().push(id);
                }
            }
            let mut order = vec![1];
            let mut i = 0;
            while i < order.len() {
                if let Some(ids) = children.remove(&order[i]) {
                    order.extend(ids);
                }
                i += 1;
            }
            order[1..].reverse();
            order
        };
        for ids in order[1..].chunks(1024) {
            let ops = ids.iter().copied().map(Operation::Delete).collect();
            self.publish_direct(&mut pub_guard, ops, FileStripes::new())?;
        }
        Ok(())
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        if self.is_writeback_cached() {
            let planning = self.wait_mutation(|| {
                let state = self.lock_mutable();
                let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
                Ok(Some(state.overlay.lookup(&view, path)?))
            })?;
            let mut spill = None;
            let (
                mut stage_guard,
                directory_state,
                id,
                parent_id,
                key,
                local,
                committed_on_usb,
                staged_dirty,
                staged_local,
            ) = loop {
                let stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
                let state = self.lock_mutable();
                state.require_writer()?;
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                // Creates can change the namespace without taking the planning lock.
                let id = state.overlay.lookup(&committed, path)?;
                let staged_dirty = state.staged.contains_key(&id);
                let staged_local = state.staged_local_nodes.contains(&id);
                if spill.is_none() && (staged_local || staged_dirty) {
                    // Staged deletes also take the spill lock, before the DB lock.
                    drop(committed);
                    drop(state);
                    drop(stage_guard);
                    spill = Some(self.stage_spill.lock().unwrap());
                    continue;
                }
                state.guard_node(&committed, id)?;
                let node = state.overlay.node(&committed, id)?;
                let local = state.overlay.created.contains_key(&id)
                    && !state.overlay.in_flight_created.contains(&id);
                let committed_on_usb = committed.nodes.contains_key(&id);
                let is_dir = node.kind == NodeKind::Directory;
                // Keep the directory's emptiness check atomic with child creation.
                if is_dir && state.overlay.has_children(&committed, id) {
                    return Err(PoolError::NotEmpty);
                }
                let parent_id = node.parent_id;
                let key = name_key(&node.name);
                drop(committed);
                break (
                    stage_guard,
                    is_dir.then_some(state),
                    id,
                    parent_id,
                    key,
                    local,
                    committed_on_usb,
                    staged_dirty,
                    staged_local,
                );
            };
            let result = match stage_guard.as_mut() {
                Some(stage) if local && (staged_local || staged_dirty) => stage.delete_file_dirty(id),
                Some(stage) if !local && committed_on_usb => stage.queue_delete(id, staged_dirty),
                _ => Ok(()),
            };
            if let Err(error) = result {
                drop(directory_state);
                drop(stage_guard);
                drop(spill);
                drop(planning);
                if !local {
                    let mut pub_guard = self.lock_publisher();
                    if let Some(writer) = pub_guard.writer.as_mut() {
                        writer.block(&self.storage, &error);
                    }
                    self.sync_writer_flags(&pub_guard);
                }
                return Err(error);
            }
            {
                let is_dir = directory_state.is_some();
                let mut state = directory_state.unwrap_or_else(|| self.lock_mutable());
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let old_size = if is_dir {
                    0
                } else {
                    let node = state.overlay.node(&committed, id)?;
                    let dirty_end = state.dirty_bounds.get(&id).map_or(0, |&(end, _)| end);
                    Self::visible_file_size(&state, &committed, node, dirty_end)
                };
                state.overlay.next_epoch();
                state.staged_local_nodes.remove(&id);
                state.overlay.created.remove(&id);
                state.overlay.updated.remove(&id);
                state.overlay.size_override.remove(&id);
                state.overlay.truncate_floor.remove(&id);
                state.overlay.hide_child(&committed, parent_id, key);
                if !local {
                    state.overlay.deleted_set.insert(id);
                    state.overlay.deletes.push(id);
                }
                let ram = state.ram.remove(&id);
                let staged = state.staged.remove(&id);
                state.dirty_bounds.remove(&id);
                state.mtime_pins.remove(&id);
                state.raw_streaks.remove(&id);
                if let Some(hot) = state.hot_files.remove(&id) {
                    self.hot_files_count.fetch_sub(1, Relaxed);
                    self.hot_tier_bytes.fetch_sub(hot.size, Relaxed);
                }
                state.random_writes.remove(&id);
                state.last_write_end.remove(&id);
                if ram.is_some() || staged.is_some() {
                    let ram_count = ram.as_ref().map_or(0, |rows| rows.len() as u64);
                    let stage_count = staged.as_ref().map_or(0, |rows| rows.len() as u64);
                    let ram_bytes = ram
                        .iter()
                        .flatten()
                        .map(|(_, row)| row.data.len() as u64)
                        .sum::<u64>();
                    let mut stage_bytes = 0;
                    let mut overlap = 0;
                    let mut overlap_bytes = 0;
                    // A stripe present in both tiers contributes its larger length to the union.
                    for (&idx, meta) in staged.iter().flatten() {
                        let len = stage::valid_len(self.storage.stripe, idx, meta.logical_end);
                        stage_bytes += len as u64;
                        if let Some(row) = ram.as_ref().and_then(|rows| rows.get(&idx)) {
                            overlap += 1;
                            overlap_bytes += len.min(row.data.len()) as u64;
                        }
                    }
                    self.ram_dirty_bytes.fetch_sub(ram_bytes, Relaxed);
                    self.stage_dirty_bytes.fetch_sub(stage_bytes, Relaxed);
                    self.unique_local_bytes
                        .fetch_sub(ram_bytes + stage_bytes - overlap_bytes, Relaxed);
                    self.ram_dirty_stripes.fetch_sub(ram_count, Relaxed);
                    self.stage_dirty_stripes.fetch_sub(stage_count, Relaxed);
                    self.unique_local_stripes
                        .fetch_sub(ram_count + stage_count - overlap, Relaxed);
                }
                let _ = self
                    .logical_usb_bytes
                    .try_update(Relaxed, Relaxed, |v| Some(v.saturating_sub(old_size)));
            }
            drop(stage_guard);
            drop(spill);
            drop(planning);
            if local {
                return Ok(());
            }
            self.schedule_meta();
            return Ok(());
        }

        // Without WriteBack caching, acknowledge after durable USB publication.
        let mut pub_guard = self.lock_publisher();
        let id = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let id = committed.lookup(path)?;
            state.guard_node(&committed, id)?;
            check_delete(&committed, id)?;
            id
        };
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Delete(id)],
            FileStripes::new(),
        )
    }

    pub fn rename(&self, old: &str, new: &str, replace: bool) -> Result<()> {
        if self.is_writeback_cached() {
            let planning = self.wait_mutation(|| {
                if !replace {
                    return Ok(None);
                }
                let state = self.lock_mutable();
                let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let (parent, name) = state.overlay.target(&view, new)?;
                Ok(state.overlay.lookup_child(&view, parent, &name))
            })?;
            // Remove a replaced victim's local rows before updating the overlay.
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let victim_to_replace = {
                state.require_writer()?;
                let id = state.overlay.lookup(&committed, old)?;
                state.guard_node(&committed, id)?;
                let (parent, name) = state.overlay.target(&committed, new)?;
                state.guard_target(parent, &name)?;
                // Cycle check before mutating!
                let mut ancestor = parent;
                while ancestor != 1 {
                    if ancestor == id {
                        return Err(invalid("parent cycle"));
                    }
                    ancestor = state.overlay.node(&committed, ancestor)?.parent_id;
                }
                if let Some(victim) = state
                    .overlay
                    .lookup_child(&committed, parent, &name)
                    .filter(|&v| v != id)
                {
                    state.guard_node(&committed, victim)?;
                    if !replace {
                        return Err(PoolError::AlreadyExists);
                    }
                    if state.overlay.node(&committed, victim)?.kind
                        != state.overlay.node(&committed, id)?.kind
                    {
                        return Err(PoolError::InvalidPath);
                    }
                    if state.opened.contains_key(&victim) {
                        return Err(PoolError::Busy);
                    }
                    if state.overlay.has_children(&committed, victim) {
                        return Err(PoolError::NotEmpty);
                    }
                    Some(victim)
                } else {
                    None
                }
            };

            let (_spill, _stage_guard, mut state, committed) = if let Some(victim) = victim_to_replace {
                drop(committed);
                drop(state);
                let spill = self.stage_spill.lock().unwrap();
                let mut stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(stage) = stage_guard.as_mut() {
                    stage.delete_file_dirty(victim)?;
                }
                let state = self.lock_mutable();
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                (Some(spill), Some(stage_guard), state, committed)
            } else {
                (None, None, state, committed)
            };
            {
                state.require_writer()?;
                let id = state.overlay.lookup(&committed, old)?;
                state.guard_node(&committed, id)?;
                let (parent, name) = state.overlay.target(&committed, new)?;
                state.guard_target(parent, &name)?;
                let mut ancestor = parent;
                while ancestor != 1 {
                    if ancestor == id {
                        return Err(invalid("parent cycle"));
                    }
                    ancestor = state.overlay.node(&committed, ancestor)?.parent_id;
                }
                if let Some(victim) = state
                    .overlay
                    .lookup_child(&committed, parent, &name)
                    .filter(|&v| v != id)
                {
                    state.guard_node(&committed, victim)?;
                    if !replace {
                        return Err(PoolError::AlreadyExists);
                    }
                    if state.overlay.node(&committed, victim)?.kind
                        != state.overlay.node(&committed, id)?.kind
                    {
                        return Err(PoolError::InvalidPath);
                    }
                    if state.opened.contains_key(&victim) {
                        return Err(PoolError::Busy);
                    }
                    if state.overlay.has_children(&committed, victim) {
                        return Err(PoolError::NotEmpty);
                    }
                    let victim_entry = self.stat_visible(&state, &committed, victim)?;
                    let victim_size = if victim_entry.kind == NodeKind::File {
                        victim_entry.size
                    } else {
                        0
                    };
                    let v_key = name_key(&victim_entry.name);
                    state.overlay.hide_child(&committed, parent, v_key);
                    if state.overlay.created.contains_key(&victim)
                        && !state.overlay.in_flight_created.contains(&victim)
                    {
                        state.overlay.created.remove(&victim);
                    } else {
                        state.overlay.created.remove(&victim);
                        state.overlay.updated.remove(&victim);
                        if state.overlay.deleted_set.insert(victim) {
                            state.overlay.deletes.push(victim);
                        }
                    }
                    state.overlay.size_override.remove(&victim);
                    state.overlay.truncate_floor.remove(&victim);
                    state.ram.remove(&victim);
                    state.staged.remove(&victim);
                    state.dirty_bounds.remove(&victim);
                    state.mtime_pins.remove(&victim);
                    state.raw_streaks.remove(&victim);
                    state.hot_files.remove(&victim);
                    state.random_writes.remove(&victim);
                    state.last_write_end.remove(&victim);
                    let _ = self
                        .logical_usb_bytes
                        .try_update(Relaxed, Relaxed, |v| Some(v.saturating_sub(victim_size)));
                    self.refresh_counters(&state);
                }
                let mut node = state.overlay.node(&committed, id)?.clone();
                let old_parent = node.parent_id;
                let old_key = name_key(&node.name);
                state.overlay.hide_child(&committed, old_parent, old_key);
                node.parent_id = parent;
                node.name = name.clone();
                let is_file = node.kind == NodeKind::File;
                let epoch = state.overlay.next_epoch();
                if state.overlay.created.contains_key(&id) {
                    state.overlay.created.insert(id, (epoch, node));
                } else {
                    state.overlay.updated.insert(id, (epoch, node));
                }
                state.overlay.show_child(parent, name_key(&name), id);
                if self.auto_tier_active() && is_file {
                    let visible_size = self.stat_visible(&state, &committed, id)?.size;
                    if visible_size <= self.manifest.auto_tier.max_hot_file_bytes
                        && self.manifest.auto_tier.matches(&name)
                    {
                        state.hot_files.insert(
                            id,
                            HotFileInfo {
                                tier: FileTier::HotRule,
                                last_write_ns: now_ns(),
                                size: visible_size,
                            },
                        );
                    } else if state
                        .hot_files
                        .get(&id)
                        .is_some_and(|h| h.tier == FileTier::HotRule)
                    {
                        state.hot_files.remove(&id);
                    }
                    self.refresh_counters(&state);
                }
            }
            drop(committed);
            drop(state);
            drop(_stage_guard);
            drop(planning);
            self.schedule_meta();
            return Ok(());
        }

        // WriteThrough: synchronous USB commit.
        let mut pub_guard = self.lock_publisher();
        let ops = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let id = committed.lookup(old)?;
            state.guard_node(&committed, id)?;
            let (parent, name) = target(&committed, new)?;
            state.guard_target(parent, &name)?;
            let mut ops = Vec::new();
            if let Some(victim) = committed.child(parent, &name).filter(|&v| v != id) {
                state.guard_node(&committed, victim)?;
                if !replace {
                    return Err(PoolError::AlreadyExists);
                }
                if committed.node(victim)?.kind != committed.node(id)?.kind {
                    return Err(PoolError::InvalidPath);
                }
                if state.opened.contains_key(&victim) {
                    return Err(PoolError::Busy);
                }
                check_delete(&committed, victim)?;
                ops.push(Operation::Delete(victim));
            }
            let mut node = committed.node(id)?.clone();
            node.parent_id = parent;
            node.name = name;
            ops.push(Operation::Node(node));
            ops
        };
        self.publish_direct(&mut pub_guard, ops, FileStripes::new())
    }
}
