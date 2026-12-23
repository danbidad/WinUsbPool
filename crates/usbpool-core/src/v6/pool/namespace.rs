//! File and directory lookup, caching, and mutation.

use super::*;
use lru::LruCache;
use std::num::NonZeroUsize;

const NODE_CACHE_LIMIT: usize = 65_536;

// Space accounting checks membership without changing lookup recency.
pub(super) struct CachedNodes(LruCache<u64, Node>);

impl CachedNodes {
    pub(super) fn contains_key(&self, id: &u64) -> bool {
        self.0.contains(id)
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

pub(super) struct NodeCache {
    pub(super) dentries: HashMap<(u64, String), u64>,
    pub(super) by_id: CachedNodes,
}

impl Default for NodeCache {
    fn default() -> Self {
        Self::with_capacity(NonZeroUsize::new(NODE_CACHE_LIMIT).unwrap())
    }
}

impl NodeCache {
    pub(super) fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self {
            dentries: HashMap::new(),
            by_id: CachedNodes(LruCache::new(capacity)),
        }
    }

    pub(super) fn get(&mut self, id: u64) -> Option<Node> {
        self.by_id.0.get(&id).cloned()
    }

    pub(super) fn insert(&mut self, node: Node) {
        let id = node.file_id;
        let key = (id != ROOT).then(|| (node.parent_id, node.name_folded.clone()));
        if let Some((_, old)) = self.by_id.0.push(id, node) {
            self.remove_dentry(old);
        }
        if let Some(key) = key {
            self.dentries.insert(key, id);
        }
    }

    pub(super) fn remove(&mut self, id: u64) {
        if let Some(node) = self.by_id.0.pop(&id) {
            self.remove_dentry(node);
        }
    }

    fn remove_dentry(&mut self, node: Node) {
        let key = (node.parent_id, node.name_folded);
        if self.dentries.get(&key) == Some(&node.file_id) {
            self.dentries.remove(&key);
        }
    }
}

pub(super) fn new_node(id: u64, parent: u64, name: &str, kind: NodeKind, attrs: u32) -> Node {
    let now = now_ns();
    Node {
        file_id: id,
        parent_id: parent,
        name: name.into(),
        name_folded: name_key(name),
        kind: u8::from(kind == NodeKind::Directory),
        size: 0,
        attrs,
        created_ns: now,
        modified_ns: now,
        accessed_ns: now,
    }
}

fn entry(node: Node) -> FileEntry {
    let mut entry = FileEntry::new(
        node.file_id,
        node.parent_id,
        node.name,
        if node.kind == 0 {
            NodeKind::File
        } else {
            NodeKind::Directory
        },
        node.attrs,
    );
    entry.size = node.size;
    entry.created_ns = node.created_ns;
    entry.modified_ns = node.modified_ns;
    entry.accessed_ns = node.accessed_ns;
    entry
}

impl State {
    pub(super) fn clear_lookup_caches(&mut self) {
        let cache = self.nodes.get_mut();
        cache.by_id.0.clear();
        cache.dentries.clear();
        self.extent_free_files.clear();
    }

    fn node_by_id(&self, id: u64) -> Result<Node> {
        let cached = self.nodes.borrow_mut().get(id);
        if let Some(node) = cached {
            return Ok(node);
        }
        let node = meta_db::get_node(self.db.connection(), id)?.ok_or(PoolError::NotFound)?;
        self.nodes.borrow_mut().insert(node.clone());
        Ok(node)
    }

    pub(super) fn stat_id(&self, id: u64) -> Result<FileEntry> {
        self.stat_node(self.node_by_id(id)?).map(entry)
    }

    fn stat_node(&self, mut node: Node) -> Result<Node> {
        let id = node.file_id;
        if let Some((size, modified)) = self.stage.staged_size(id) {
            let invalidated = self.pending_size_cleanup.contains(&id);
            if !invalidated {
                node.size = node.size.max(size);
                node.modified_ns = modified.unwrap_or(node.modified_ns);
            }
        }
        if let Some(rows) = self.wb_extents.get(&id) {
            if let Some((_, run)) = rows.last_key_value() {
                if let Some((size, modified)) = self.wb_rows[&RowKey {
                    slab_id: run.slab_id,
                    stripe_idx: (run.slab_slot_start / SLOTS_PER_ROW) as u8,
                }]
                    .prepared
                    .as_ref()
                    .and_then(|row| {
                        merge_file_extends(
                            row.publish.all_extends().filter(|&(file, ..)| file == id),
                        )
                        .remove(&id)
                    })
                {
                    node.size = node.size.max(size);
                    node.modified_ns = modified;
                }
            }
        }
        if let Some(stream) = self.streams.get(id) {
            node.size = node.size.max(stream.offset + stream.bytes.len() as u64);
            if !stream.bytes.is_empty() || stream.preserve_mtime {
                node.modified_ns = stream.last_write_ns;
            }
        }
        Ok(node)
    }

    pub(super) fn require_file(&self, id: u64) -> Result<FileEntry> {
        let e = self.stat_id(id)?;
        crate::common::model::require_file(&e)?;
        Ok(e)
    }

    fn child_node(&self, parent: u64, name: &str) -> Result<Node> {
        let key = (parent, name_key(name));
        let cached = {
            let mut cache = self.nodes.borrow_mut();
            let id = cache.dentries.get(&key).copied();
            id.and_then(|id| cache.get(id))
        };
        if let Some(node) = cached {
            return Ok(node);
        }
        if self.node_by_id(parent)?.kind == 0 {
            return Err(PoolError::NotADirectory);
        }
        let node =
            meta_db::get_child(self.db.connection(), parent, &key.1)?.ok_or(PoolError::NotFound)?;
        self.nodes.borrow_mut().insert(node.clone());
        Ok(node)
    }

    fn stat_child(&self, parent: u64, name: &str) -> Result<FileEntry> {
        self.stat_node(self.child_node(parent, name)?).map(entry)
    }

    fn walk_node(&self, paths: &[&str]) -> Result<Node> {
        let mut node = self.node_by_id(ROOT)?;
        for &name in paths {
            if node.kind == 0 {
                return Err(PoolError::NotADirectory);
            }
            node = self.child_node(node.file_id, name)?;
        }
        Ok(node)
    }

    fn walk(&self, paths: &[&str]) -> Result<FileEntry> {
        self.stat_node(self.walk_node(paths)?).map(entry)
    }

    fn parent_name<'a>(&self, path: &'a str) -> Result<(u64, &'a str)> {
        let parts = path_parts(path)?;
        let (&leaf, parents) = parts.split_last().ok_or(PoolError::InvalidPath)?;
        if !valid_name(leaf) {
            return Err(PoolError::InvalidPath);
        }
        let parent = self.walk_node(parents)?;
        if parent.kind == 0 {
            return Err(PoolError::NotADirectory);
        }
        Ok((parent.file_id, leaf))
    }

    fn create(&mut self, path: &str, kind: NodeKind, attrs: u32) -> Result<FileEntry> {
        self.can_write()?;
        let (parent, name) = self.parent_name(path)?;
        match self.child_node(parent, name) {
            Ok(_) => return Err(PoolError::AlreadyExists),
            Err(PoolError::NotFound) => {}
            Err(error) => return Err(error),
        }
        let node = self.commit_foreground(|tx| {
            let id = tx.query_row("UPDATE pool_state SET next_file_id=next_file_id+1 WHERE id=1 RETURNING next_file_id-1",[],|r| r.get(0))?;
            let attrs = match kind { NodeKind::Directory => attrs|0x10, NodeKind::File => attrs & !0x10 };
            let node = new_node(id,parent,name,kind,attrs);
            meta_db::upsert_node(tx,&node)?;
            Ok(node)
        })?;
        if kind == NodeKind::File {
            if self.extent_free_files.len() >= NODE_CACHE_LIMIT {
                self.extent_free_files.clear();
            }
            self.extent_free_files.insert(node.file_id);
        }
        self.nodes.get_mut().insert(node.clone());
        Ok(entry(node))
    }

    fn zero_compressed(
        &mut self,
        file: u64,
        bytes: Range<u64>,
        old_size: u64,
        new_size: Option<u64>,
        compressed: &[ExtentRun],
    ) -> Result<()> {
        self.spill_stream(file)?;
        let mut publish = Publish {
            set_size: new_size.map(|size| (file, size, now_ns())),
            ..Publish::default()
        };
        let mut affected = vec![bytes.start / CLUSTER..bytes.end.div_ceil(CLUSTER)];
        let mut partial = Vec::new();
        for &cu in compressed {
            let end = cu.end()?;
            let cu_start = cu
                .logical_cluster
                .checked_mul(CLUSTER)
                .ok_or(PoolError::InvalidPath)?;
            let cu_end = old_size.min(end.checked_mul(CLUSTER).ok_or(PoolError::InvalidPath)?);
            let fully_covered = bytes.start <= cu_start && cu_end <= bytes.end;
            affected.push(cu.logical_cluster..end);
            if !fully_covered {
                partial.push(cu);
            }
        }
        let requested: Vec<_> = partial
            .iter()
            .map(|cu| Ok(cu.logical_cluster..cu.end()?))
            .collect::<Result<_>>()?;
        if !requested.is_empty() {
            self.ensure_write_space(Some(file), None, &requested)?;
        }
        let mut survivors = Vec::new();
        for cu in partial {
            let mut data = self.cow_cu_image(cu)?;
            for (index, cluster) in data.chunks_exact_mut(CLUSTER_SIZE).enumerate() {
                let logical = cu.logical_cluster + index as u64;
                let base = logical * CLUSTER;
                let lo = bytes.start.saturating_sub(base).min(CLUSTER) as usize;
                let hi = bytes.end.saturating_sub(base).min(CLUSTER) as usize;
                cluster[lo..hi].fill(0);
                let valid = old_size.saturating_sub(base).min(CLUSTER) as usize;
                cluster[valid..].fill(0);
                if cluster.iter().any(|&byte| byte != 0) {
                    survivors.push((logical, cluster.to_vec()));
                }
            }
        }
        for logical in BTreeSet::from([bytes.start / CLUSTER, (bytes.end - 1) / CLUSTER]) {
            if compressed.iter().any(|cu| {
                logical >= cu.logical_cluster
                    && logical - cu.logical_cluster < u64::from(cu.cluster_len)
            }) {
                continue;
            }
            let base = logical * CLUSTER;
            let lo = bytes.start.saturating_sub(base).min(CLUSTER) as usize;
            let hi = bytes.end.saturating_sub(base).min(CLUSTER) as usize;
            let valid = old_size.saturating_sub(base).min(CLUSTER) as usize;
            if lo == 0 && hi >= valid {
                continue;
            }
            let mut cluster = self.cluster(file, logical)?;
            cluster[lo..hi].fill(0);
            cluster[valid..].fill(0);
            if cluster.iter().any(|&byte| byte != 0) {
                survivors.push((logical, cluster));
            }
        }
        affected.sort_unstable_by_key(|range| range.start);
        for range in affected {
            if let Some((_, _, end)) = publish
                .remove_ranges
                .last_mut()
                .filter(|last| range.start <= last.2)
            {
                *end = (*end).max(range.end);
            } else {
                publish.remove_ranges.push((file, range.start, range.end));
            }
        }
        for (file, start, end) in publish.remove_ranges.clone() {
            publish.clear_range(file, start, end, self.stage.generation());
        }
        self.commit_cow_clusters(file, publish, survivors)
    }

    fn zero_locked(
        &mut self,
        file: u64,
        start: u64,
        end: u64,
        new_size: Option<u64>,
    ) -> Result<()> {
        let size = self.require_file(file)?.size;
        if end < start {
            return Err(PoolError::InvalidPath);
        }
        let end = end.min(size);
        if start < end && !self.extent_free_files.contains(&file) {
            let compressed: Vec<_> = meta_db::extents_overlapping(
                self.db.connection(),
                file,
                start / CLUSTER,
                end.div_ceil(CLUSTER),
            )?
            .into_iter()
            .filter(ExtentRun::is_compressed)
            .collect();
            if !compressed.is_empty() {
                return self.zero_compressed(file, start..end, size, new_size, &compressed);
            }
        }
        if start >= end {
            if let Some(size) = new_size {
                self.commit_with_size_cleanup(file, |tx| {
                    tx.execute(
                        "UPDATE nodes SET size=?1,modified_ns=?2 WHERE file_id=?3",
                        params![size, now_ns(), file],
                    )?;
                    Ok(())
                })?;
                self.nodes.get_mut().remove(file);
            }
            return Ok(());
        }
        let drop_stream = new_size.is_some()
            && self.streams.get(file).is_some_and(|stream| {
                stream.offset >= start && stream.offset + stream.bytes.len() as u64 <= end
            });
        if !drop_stream {
            self.spill_stream(file)?;
        }
        let mut ranges = Vec::new();
        let mut staged = Vec::new();
        if start < end {
            let first_full = start.div_ceil(CLUSTER);
            let last_full = end / CLUSTER;
            if first_full < last_full {
                ranges.push((first_full, last_full));
            }
            let edges = BTreeSet::from([start / CLUSTER, (end - 1) / CLUSTER]);
            for logical in edges {
                let base = logical * CLUSTER;
                let lo = start.saturating_sub(base) as usize;
                let hi = (end - base).min(CLUSTER) as usize;
                if (lo == 0 && hi == CLUSTER_SIZE) || lo >= hi {
                    continue;
                }
                let mut image = self.cluster(file, logical)?;
                image[lo..hi].fill(0);
                if image.iter().all(|&b| b == 0) {
                    ranges.push((logical, logical + 1));
                } else {
                    staged.push((logical, image));
                }
            }
        }
        let mut stage_ranges = Vec::new();
        for &(lo, hi) in &ranges {
            if self.stage.overlaps(file, lo..hi)? {
                stage_ranges.push((file, lo, hi, self.stage.generation()));
            }
        }
        let has_staged_size = new_size.is_some() && self.stage.staged_size(file).is_some();
        let needs_cleanup = has_staged_size || !stage_ranges.is_empty();
        let seq = self.next_tx()?;
        // The partial edge writes and any released physical slots must survive
        // together with the committed shrink or punch.
        if !staged.is_empty() {
            self.flush_range_cleanup(Some(file), SyncMode::Full)?;
            self.stage.set_sync_full(true)?;
            self.stage.stage_write(file, seq, &staged)?;
        }
        let mut masks = MaskChanges::default();
        let mode = if needs_cleanup || !staged.is_empty() || self.has_published_wb_file(file) {
            SyncMode::Full
        } else {
            self.foreground_sync()
        };
        self.commit_with_sync(mode, |tx| {
            for &(lo, hi) in &ranges {
                release_runs(
                    tx,
                    &mut masks,
                    &meta_db::remove_extent_range(tx, file, lo, hi - lo)?,
                    seq,
                )?;
            }
            if !stage_ranges.is_empty() {
                queue_cleanup(tx, &stage_ranges)?;
            }
            if let Some(size) = new_size {
                tx.execute(
                    "UPDATE nodes SET size=?1,modified_ns=?2 WHERE file_id=?3",
                    params![size, now_ns(), file],
                )?;
                if has_staged_size {
                    queue_size_cleanup(tx, file)?;
                }
            }
            Ok(())
        })?;
        if !ranges.is_empty() {
            self.invalidate_cu_file(file);
        }
        if drop_stream {
            self.streams.forget(file);
        }
        self.apply_mask_changes(masks);
        // A durable range update can return its slots immediately. Pending
        // member writes still keep ownership of their rows.
        if mode == SyncMode::Full && !self.db.has_unsynced_normal() {
            self.release_quarantine(true);
        }
        if new_size.is_some() {
            self.nodes.get_mut().remove(file);
        }
        if has_staged_size {
            self.pending_size_cleanup.insert(file);
        }
        self.has_pending_range_cleanup |= !stage_ranges.is_empty();
        self.has_pending_stage_cleanup |= needs_cleanup;
        if needs_cleanup {
            self.clean_stage()?;
        }
        Ok(())
    }

    fn deletable(&self, id: u64) -> Result<()> {
        if id == ROOT {
            return Err(PoolError::InvalidPath);
        }
        let children = self
            .db
            .connection()
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM nodes WHERE parent_id=?1)")?
            .query_row([id], |r| r.get::<_, bool>(0))?;
        if children {
            return Err(PoolError::NotEmpty);
        }
        Ok(())
    }

    fn deletable_node(&self, id: u64, kind: u8) -> Result<()> {
        if id != ROOT && kind == 0 {
            return Ok(());
        }
        self.deletable(id)
    }

    fn delete(&mut self, path: &str) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.delete.total", None);
        self.can_write()?;
        self.flush_pending_usb_batch()?;
        let walk_check = diagnostics::time(&self.timings, "v6.delete.walk_check", None);
        let node = self.walk_node(&path_parts(path)?)?;
        let id = node.file_id;
        self.deletable_node(id, node.kind)?;
        let has_stage_clusters = self.stage.has_file(id);
        let has_stage_size = self.stage.staged_size(id).is_some();
        let needs_cleanup = has_stage_clusters || has_stage_size;
        let cancel_keys = self.wb_single_file_rows(id);
        drop(walk_check);
        let seq = self.next_tx()?;
        let stage_gen = self.stage.generation();
        let mut masks = MaskChanges::default();
        let mode = if needs_cleanup || self.has_published_wb_file(id) {
            SyncMode::Full
        } else {
            self.foreground_sync()
        };
        let timings = self.timings.clone();
        self.commit_with_sync(mode, |tx| {
            let _timer = diagnostics::time(&timings, "v6.delete.tx_body", None);
            release_runs(tx, &mut masks, &meta_db::delete_node(tx, id)?, seq)?;
            delete_cancelled_wb_intents(tx, &cancel_keys)?;
            if has_stage_size {
                queue_size_cleanup(tx, id)?;
            }
            if has_stage_clusters {
                queue_cleanup(tx, &[(id, 0, SQLITE_END, stage_gen)])?;
            }
            Ok(())
        })?;
        let post_apply = diagnostics::time(&self.timings, "v6.delete.post_apply", None);
        self.bump_content_gen(id);
        self.apply_mask_changes(masks);
        let cancelled = self.finish_cancel_wb_file(id, &cancel_keys);
        if mode == SyncMode::Full && !self.db.has_unsynced_normal() {
            self.release_quarantine(true);
        }
        self.has_pending_stage_cleanup |= needs_cleanup;
        self.has_pending_range_cleanup |= has_stage_clusters;
        if has_stage_size {
            self.pending_size_cleanup.insert(id);
        }
        self.nodes.get_mut().remove(id);
        self.extent_free_files.remove(&id);
        self.cancel_compress_jobs(Some(id));
        self.large_stream_rows.retain(|_, owner| *owner != id);
        self.streams.forget(id);
        drop(post_apply);
        cancelled?;
        if needs_cleanup {
            self.clean_stage()?;
        }
        Ok(())
    }

    fn rename(&mut self, old: &str, new: &str, replace: bool) -> Result<()> {
        self.can_write()?;
        self.flush_pending_usb_batch()?;
        let mut node = self.walk_node(&path_parts(old)?)?;
        let source = entry(node.clone());
        if source.id == ROOT {
            return Err(PoolError::InvalidPath);
        }
        let (parent, name) = self.parent_name(new)?;
        let mut ancestor = parent;
        while ancestor != ROOT {
            if ancestor == source.id {
                return Err(PoolError::InvalidPath);
            }
            ancestor = self.stat_id(ancestor)?.parent_id;
        }
        let target = match self.stat_child(parent, name) {
            Ok(e) if e.id == source.id => None,
            Ok(_) if !replace => return Err(PoolError::AlreadyExists),
            Ok(e) => {
                if e.kind != source.kind {
                    return Err(if e.kind == NodeKind::Directory {
                        PoolError::IsADirectory
                    } else {
                        PoolError::NotADirectory
                    });
                }
                self.deletable(e.id)?;
                Some(e.id)
            }
            Err(PoolError::NotFound) => None,
            Err(error) => return Err(error),
        };
        let seq = self.next_tx()?;
        let stage_gen = self.stage.generation();
        let mut masks = MaskChanges::default();
        let has_stage_clusters = target.is_some_and(|id| self.stage.has_file(id));
        let has_stage_size = target.is_some_and(|id| self.stage.staged_size(id).is_some());
        let needs_cleanup = has_stage_clusters || has_stage_size;
        let cancel_keys = target.map_or_else(Vec::new, |id| self.wb_single_file_rows(id));
        let mode = if needs_cleanup || target.is_some_and(|id| self.has_published_wb_file(id)) {
            SyncMode::Full
        } else {
            self.foreground_sync()
        };
        self.commit_with_sync(mode, |tx| {
            if let Some(id) = target {
                release_runs(tx, &mut masks, &meta_db::delete_node(tx, id)?, seq)?;
                delete_cancelled_wb_intents(tx, &cancel_keys)?;
                if has_stage_size {
                    queue_size_cleanup(tx, id)?;
                }
                if has_stage_clusters {
                    queue_cleanup(tx, &[(id, 0, SQLITE_END, stage_gen)])?;
                }
            }
            tx.execute(
                "UPDATE nodes SET parent_id=?1,name=?2,name_folded=?3 WHERE file_id=?4",
                params![parent, name, name_key(name), source.id],
            )?;
            Ok(())
        })?;
        self.apply_mask_changes(masks);
        let cancelled = if let Some(id) = target {
            self.bump_content_gen(id);
            let cancelled = self.finish_cancel_wb_file(id, &cancel_keys);
            self.nodes.get_mut().remove(id);
            self.extent_free_files.remove(&id);
            self.has_pending_stage_cleanup |= needs_cleanup;
            self.has_pending_range_cleanup |= has_stage_clusters;
            if has_stage_size {
                self.pending_size_cleanup.insert(id);
            }
            self.cancel_compress_jobs(Some(id));
            self.large_stream_rows.retain(|_, owner| *owner != id);
            self.streams.forget(id);
            cancelled
        } else {
            Ok(())
        };
        if mode == SyncMode::Full && !self.db.has_unsynced_normal() {
            self.release_quarantine(true);
        }
        node.parent_id = parent;
        node.name = name.into();
        node.name_folded = name_key(name);
        self.nodes.get_mut().insert(node);
        cancelled?;
        if needs_cleanup {
            self.clean_stage()?;
        }
        Ok(())
    }
}

fn delete_cancelled_wb_intents(tx: &Transaction<'_>, keys: &[RowKey]) -> Result<()> {
    for key in keys {
        tx.execute(
            "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2",
            params![key.slab_id, key.stripe_idx],
        )?;
    }
    Ok(())
}

impl V6Pool {
    pub(crate) fn note_file_opened(&self, id: u64) {
        let _ = self.with(|s| {
            *s.open_files.entry(id).or_default() += 1;
            if s.streams.reopen(id).is_some() {
                s.cancel_tail_compress_jobs(id);
                s.ram_budget.notify_all();
            }
            Ok(())
        });
    }

    pub(crate) fn note_file_closed(&self, id: u64) {
        let action = self.inner.with_file(id, |s| {
            if let Some(count) = s.open_files.get_mut(&id) {
                *count -= 1;
                if *count == 0 {
                    s.open_files.remove(&id);
                    s.writable()?;
                    if s.wb_enabled() || s.compression != CompressionCodec::None {
                        s.schedule_compression(id, true)?;
                        return Ok(if s.streams.close(id, Instant::now()) {
                            DrainAction::Wake
                        } else {
                            DrainAction::None
                        });
                    }
                    if let Err(error) = s.spill_stream(id) {
                        s.remember(&error);
                        return Err(error);
                    }
                    if let Some(grace) = &mut s.wt_drain_grace {
                        grace.file_closed = true;
                    }
                    // after_write wakes the existing worker when the WT threshold is met.
                    return s.after_write(id);
                }
            }
            Ok(DrainAction::None)
        });
        if let Ok(action) = action {
            if let Err(error) = self.inner.run_drain_action(action) {
                let _ = self.with(|s| {
                    s.remember(&error);
                    Ok(())
                });
            }
        }
    }

    pub(crate) fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        self.with(|s| {
            let entry = s.walk(&path_parts(path)?)?;
            *s.open_files.entry(entry.id).or_default() += 1;
            if s.streams.reopen(entry.id).is_some() {
                s.cancel_tail_compress_jobs(entry.id);
                s.ram_budget.notify_all();
            }
            Ok(entry)
        })
    }

    pub(crate) fn create_file_opened(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.with(|s| {
            let entry = s.create(path, NodeKind::File, attrs)?;
            s.open_files.insert(entry.id, 1);
            Ok(entry)
        })
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        self.with(|s| s.walk(&path_parts(path)?))
    }
    pub(crate) fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        self.with(|s| {
            let node = s.walk_node(&path_parts(path)?)?;
            let kind = if node.kind == 0 {
                NodeKind::File
            } else {
                NodeKind::Directory
            };
            Ok((kind, node.attrs))
        })
    }

    pub fn stat_child(&self, parent: u64, name: &str) -> Result<FileEntry> {
        self.with(|s| s.stat_child(parent, name))
    }
    pub fn stat_id(&self, file: u64) -> Result<FileEntry> {
        self.with(|s| s.stat_id(file))
    }

    pub fn list_dir_by_id(&self, dir: u64) -> Result<Vec<FileEntry>> {
        self.with(|s| {
            if s.stat_id(dir)?.kind != NodeKind::Directory {
                return Err(PoolError::NotADirectory);
            }
            meta_db::list_child_nodes(s.db.connection(), dir)?
                .into_iter()
                .map(|node| {
                    s.nodes.borrow_mut().insert(node.clone());
                    s.stat_node(node).map(entry)
                })
                .collect()
        })
    }

    pub fn create_file(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.with(|s| s.create(path, NodeKind::File, attrs))
    }

    pub fn create_dir(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.with(|s| s.create(path, NodeKind::Directory, attrs))
    }

    pub fn zero_range(&self, file: u64, start: u64, end: u64) -> Result<()> {
        let _drain = self.inner.lock_drain("zero_or_resize");
        self.zero_or_resize_locked(file, start, Some(end))
            .map(|_| ())
    }

    pub fn set_file_size(&self, file: u64, size: u64) -> Result<FileEntry> {
        if size > SQLITE_END {
            return Err(PoolError::InvalidPath);
        }
        let _drain = self.inner.lock_drain("zero_or_resize");
        self.zero_or_resize_locked(file, size, None)
    }

    fn zero_or_resize_locked(
        &self,
        file: u64,
        start: u64,
        zero_end: Option<u64>,
    ) -> Result<FileEntry> {
        loop {
            let result = self.inner.with_file_locked(file, |s| {
                let size = s.require_file(file)?.size;
                let end = zero_end.unwrap_or(start.max(size));
                let new_size = zero_end.is_none().then_some(start);
                let covered_end = end.min(size);
                let runs = s.compressed_write_extents(file, start, covered_end)?;
                let partial = runs.into_iter().filter(|run| {
                    let cu_start = run.logical_cluster * CLUSTER;
                    let cu_end = size.min(cu_start + u64::from(run.cluster_len) * CLUSTER);
                    start > cu_start || covered_end < cu_end
                });
                let _reservation = match s.reserve_cow(partial)? {
                    CowRam::Ready(reservation) => reservation,
                    CowRam::Wait(generation) => return Ok(Err(generation)),
                };
                s.zero_locked(file, start, end, new_size)?;
                if start < covered_end || new_size.is_some_and(|new_size| size != new_size) {
                    s.bump_content_gen(file);
                }
                self.wake_namespace_barrier(s);
                Ok(Ok(s.stat_id(file)?))
            })?;
            match result {
                Ok(entry) => return Ok(entry),
                Err(generation) => self.inner.ram_budget.wait_for_change(
                    generation,
                    &self.inner.io_cancel,
                    false,
                )?,
            }
        }
    }

    pub fn set_file_times_and_attrs(
        &self,
        file: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        self.inner.with_file(file, |s| {
            s.can_write()?;
            if s.wb_extents.contains_key(&file) {
                s.sync_wb_locally(Some(file))?;
            }
            let node = s.node_by_id(file)?;
            let mut node = s.stat_node(node)?;
            let old = (
                node.attrs,
                node.created_ns,
                node.modified_ns,
                node.accessed_ns,
            );
            if let Some(attrs) = attrs {
                node.attrs = (attrs & !0x10) | if node.kind == 1 { 0x10 } else { 0 };
            }
            node.created_ns = created.unwrap_or(node.created_ns);
            node.modified_ns = modified.unwrap_or(node.modified_ns);
            node.accessed_ns = accessed.unwrap_or(node.accessed_ns);
            let new = (
                node.attrs,
                node.created_ns,
                node.modified_ns,
                node.accessed_ns,
            );
            if old != new {
                s.commit_with_size_cleanup(file, |tx| meta_db::upsert_node(tx, &node))?;
                s.nodes.get_mut().insert(node.clone());
                if old.1 != new.1 {
                    s.invalidate_cu_file(file);
                }
            }
            if modified.is_some() {
                if let Some(stream) = s.streams.get_mut(file) {
                    stream.preserve_mtime = true;
                    stream.last_write_ns = node.modified_ns;
                }
            }
            Ok(entry(node))
        })
    }

    pub fn rename(&self, old: &str, new: &str, replace: bool) -> Result<()> {
        self.inner.with_paths(
            |s| {
                let source = s.walk(&path_parts(old)?)?.id;
                let (parent, name) = s.parent_name(new)?;
                let target = match s.stat_child(parent, name) {
                    Ok(entry) => Some(entry.id),
                    Err(PoolError::NotFound) => None,
                    Err(error) => return Err(error),
                };
                Ok([Some(source), target])
            },
            |s| {
                s.rename(old, new, replace)?;
                self.wake_namespace_barrier(s);
                Ok(())
            },
        )
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        self.with(|s| {
            let node = s.walk_node(&path_parts(path)?)?;
            s.deletable_node(node.file_id, node.kind)
        })
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        self.inner.with_paths(
            |s| Ok([Some(s.walk(&path_parts(path)?)?.id), None]),
            |s| {
                s.delete(path)?;
                self.wake_namespace_barrier(s);
                Ok(())
            },
        )
    }

    fn wake_namespace_barrier(&self, state: &State) {
        if state.wb_quarantine_wait(Instant::now()).is_some() {
            self.inner.wake_drain();
        }
    }

    pub fn format_contents(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("format_contents");
        self.inner.wait_wb_usb()?;
        self.with(|s| {
            s.can_write()?;
            s.probe_roots();
            if s.roots.len() != s.expected.len() {
                return Err(PoolError::MissingMembers {
                    member_ids: s.missing_ids(),
                });
            }
            s.flush_pending_usb_batch()?;
            s.clear_wb_reservations()?;
            let seq = s.next_tx()?;
            s.commit(|tx| {
                tx.execute(
                    "INSERT INTO v6_stage_cleanup(file_id, start, end, max_dirty_seq)
                     SELECT file_id, 0, ?1, ?2 FROM nodes WHERE file_id<>1",
                    params![SQLITE_END, ALL_STAGE_GENERATIONS],
                )?;
                tx.execute("DELETE FROM file_extents",[])?;
                tx.execute("INSERT OR IGNORE INTO free_rows SELECT slab_id,stripe_idx,?1 FROM stripe_alloc", [seq])?;
                tx.execute("UPDATE stripe_alloc SET used_mask=zeroblob(16),live_clusters=0",[])?;
                tx.execute("INSERT OR IGNORE INTO v6_stage_size_cleanup SELECT file_id FROM nodes WHERE file_id<>1", [])?;
                tx.execute("DELETE FROM nodes WHERE file_id<>1",[])?;
                tx.execute("DELETE FROM write_intent_bitmap", [])?;
                Ok(())
            })?;
            s.clear_lookup_caches();
            s.pool_format_gen = s.pool_format_gen.wrapping_add(1);
            s.file_content_gen.clear();
            s.clear_cu_cache();
            s.cancel_compress_jobs(None);
            s.compaction_failed_slabs.clear();
            s.large_stream_rows.clear();
            s.reload_allocation_cache()?;
            s.invalidate_capacity();
        s.disk_free_cache = None;
            s.streams = SequentialStreamTracker::default();
            s.wb_sealed_tails.clear();
            s.clean_stage()?;
            s.compact_small_slabs(0)?;
            s.reclaim_empty_large_slabs()?;
            for id in s.roots.keys().copied().collect::<Vec<_>>() {
                let result = s.io.flush_member(id);
                s.observe(result)?;
                s.publish_member_generation(id)?;
            }
            Ok(())
        })
    }
}
