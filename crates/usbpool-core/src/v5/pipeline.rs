use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::codec::{self, Operation};
use super::counters::compute_logical_bytes;
use super::epoch::{self, ClosingEpoch, OpenEpoch, PipelineState};
use super::invalid;
use super::overlay::OverlaySnapshot;
use super::pool::{
    DESTAGE_MAX_FILES_PER_COMMIT, META_BATCH_DELAY, META_BATCH_MAX_DELAY, META_BATCH_MAX_OPS,
    Publisher, V5Pool, clear_extents,
};
use super::replay::{RetiredBackings, View};
use super::stage::{self, NodeEpochs};
use super::writer::{self, FileStripes, Stripes, Writer};

use crate::common::flight::PoolFaultInfo;
use crate::{FileEntry, FileTier, NodeKind, PoolError, Result};

pub(super) struct RamDrainBatch {
    file_id: u64,
    size: u64,
    modified: i64,
    stripes: Stripes,
    ram_versions: Vec<(u64, u64)>, // (idx, ram_ver)
}

struct BatchInput {
    ops: Vec<Operation>,
    stripes: FileStripes,
    staged: epoch::Versions,
    ram: epoch::Versions,
}

impl V5Pool {
    pub fn sync_usb(&self, id: u64) -> Result<()> {
        {
            let state = self.lock_mutable();
            state.require_writer()?;
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            crate::common::model::require_file(&self.stat_visible(&state, &committed, id)?)?;
        }
        // Flush metadata overlay first so the file exists on USB, then spill to stage durably
        // (matching crash recovery guarantee if USB fails mid-sync), then drain file to USB.
        self.flush_file(id)?;
        if self.pipeline.is_some() {
            self.drain_epochs(Some(id))?;
        } else {
            let mut pub_guard = self.lock_publisher();
            while self.destage_one_batch(&mut pub_guard, Some(id), true, false)? {}
        }
        Ok(())
    }

    pub fn sync_usb_all(&self) -> Result<()> {
        self.drain_all()
    }

    pub fn drain_all(&self) -> Result<()> {
        if self.pipeline.is_some() {
            self.drain_epochs(None)?;
        }
        let mut pub_guard = self.lock_publisher();
        if self.pipeline.is_none() {
            self.drain_with_publisher(&mut pub_guard, None)?;
        }
        drop(pub_guard);
        {
            let _checkpoint = self.reclaimer.checkpoint_lock.lock().unwrap();
            let mut stage = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(stage) = stage.as_mut().filter(|stage| stage.has_unsynced_wal()) {
                stage.sync_durable()?;
            }
        }
        self.reclaimer.drain()
    }

    fn drain_epochs(&self, file: Option<u64>) -> Result<()> {
        let pipeline = self.pipeline.as_ref().unwrap();
        loop {
            // Surface the original error, including the transaction ID for an
            // unknown outcome, even when the final slice has already settled.
            let state = pipeline.state.lock().unwrap();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            drop(state);
            if self.stream_slice(file, false, true)? {
                continue;
            }
            let state = pipeline.state.lock().unwrap();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            let relevant = file.map_or(state.inflight_epochs != 0, |id| {
                state.inflight_files.contains_key(&id)
            });
            let pending = {
                let mutable = self.lock_mutable();
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let pending_data = mutable.ram.keys().chain(mutable.staged.keys()).any(|id| {
                    file.is_none_or(|target| target == *id)
                        && !mutable.overlay.deleted_set.contains(id)
                });
                let pending_meta = match file {
                    None => mutable.overlay.op_count() != 0,
                    Some(target) => Self::overlay_pending_for(&mutable.overlay, &committed, target),
                };
                pending_data || pending_meta
            };
            if !relevant && !pending {
                return Ok(());
            }
            if state.inflight_epochs == 0 {
                drop(state);
                let mut guard = self.lock_publisher();
                self.flush_overlay_with_publisher(&mut guard, false)?;
                continue;
            }
            // Urgent stream_slice closes the open epoch before returning false.
            drop(pipeline.changed.wait(state).unwrap());
        }
    }

    pub(super) fn drain_with_publisher(
        &self,
        pub_guard: &mut Publisher,
        file: Option<u64>,
    ) -> Result<()> {
        if let Some(tx_id) = pub_guard.writer.as_ref().and_then(|w| w.unknown) {
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        self.flush_overlay_with_publisher(pub_guard, false)?;
        // Drain directly from stage + RAM in batched multi-file commits!
        while self.destage_one_batch(pub_guard, file, false, false)? {}
        Ok(())
    }

    /// Destages one batch (up to 16 MiB across up to 256 files) PLUS any pending metadata overlay
    /// in a SINGLE `commit.v5` record.
    ///
    /// When `staged_only` is false, drains from `stage.db` first and then directly from `RAM`
    /// without double-writing BLOBs through SQLite.
    pub(super) fn destage_one_batch(
        &self,
        pub_guard: &mut Publisher,
        only_file: Option<u64>,
        staged_only: bool,
        skip_hot: bool,
    ) -> Result<bool> {
        let max_bytes = writer::destage_batch_bytes().max(self.storage.stripe);
        let skip_files: BTreeSet<u64> = if skip_hot && self.auto_tier_active() {
            self.lock_mutable().hot_files.keys().copied().collect()
        } else {
            BTreeSet::new()
        };
        let snap = self.take_overlay_snapshot();

        let stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let stage_batches = match stage_guard
            .as_ref()
            .map(|stage| {
                stage.freeze_multi(
                    only_file,
                    max_bytes,
                    DESTAGE_MAX_FILES_PER_COMMIT,
                    &skip_files,
                    &BTreeSet::new(),
                )
            })
            .transpose()
        {
            Ok(batches) => batches,
            Err(error) => {
                self.rollback_overlay_snapshot(&snap);
                return Err(error);
            }
        };
        let staged_bytes = stage_batches.as_ref().map_or(0, |rows| rows.bytes());

        // 2. If not staged_only and we still have batch capacity, pull directly from RAM!
        let ram_batches = if !staged_only && staged_bytes < max_bytes {
            let remaining_bytes = max_bytes - staged_bytes;
            let staged_files: BTreeSet<u64> =
                stage_batches.iter().flat_map(|rows| rows.files()).collect();
            let mut state = self.lock_mutable();
            let mut taken_bytes = 0;
            let mut taken_rows = 0;
            let mut out = Vec::new();
            for (&file_id, stripes_map) in state
                .ram
                .iter()
                .filter(|(f, _)| only_file.is_none_or(|id| id == **f))
            {
                if snap.deletes.contains(&file_id)
                    || state.overlay.deleted_set.contains(&file_id)
                    || skip_files.contains(&file_id)
                {
                    continue;
                }
                if staged_files.contains(&file_id) {
                    // Don't mix stage + RAM for the same file in one commit to keep version ordering trivial.
                    continue;
                }
                if out.len() + staged_files.len() >= DESTAGE_MAX_FILES_PER_COMMIT {
                    break;
                }
                if taken_bytes >= remaining_bytes || taken_rows >= 8192 {
                    break;
                }
                let mut batch = RamDrainBatch {
                    file_id,
                    size: 0,
                    modified: i64::MIN,
                    stripes: Stripes::new(),
                    ram_versions: Vec::new(),
                };
                for (&idx, s) in stripes_map {
                    if taken_bytes + s.data.len() > remaining_bytes || taken_rows >= 8192 {
                        break;
                    }
                    batch.size = batch.size.max(s.end);
                    batch.modified = batch.modified.max(s.modified);
                    batch.ram_versions.push((idx, s.ver));
                    batch.stripes.insert(idx, s.data.clone());
                    taken_bytes += s.data.len();
                    taken_rows += 1;
                }
                if !batch.stripes.is_empty() {
                    out.push(batch);
                }
            }
            state
                .publishing_ram_files
                .extend(out.iter().map(|batch| batch.file_id));
            out
        } else {
            Vec::new()
        };

        drop(stage_guard);
        let stage_batches = match stage_batches.map(|rows| rows.decode()).transpose() {
            Ok(batches) => batches.unwrap_or_default(),
            Err(error) => {
                self.lock_mutable().publishing_ram_files.clear();
                self.rollback_overlay_snapshot(&snap);
                return Err(error);
            }
        };

        if snap.is_empty() && stage_batches.is_empty() && ram_batches.is_empty() {
            self.rollback_overlay_snapshot(&snap);
            return Ok(false);
        }

        let result = self.commit_batch_with_overlay(pub_guard, &snap, stage_batches, ram_batches);
        self.lock_mutable().publishing_ram_files.clear();
        match result {
            Ok(()) => Ok(true),
            Err(error) => {
                self.rollback_overlay_snapshot(&snap);
                Err(error)
            }
        }
    }

    pub(super) fn commit_batch_with_overlay(
        &self,
        pub_guard: &mut Publisher,
        snap: &OverlaySnapshot,
        stage_batches: Vec<super::stage::Batch>,
        ram_batches: Vec<RamDrainBatch>,
    ) -> Result<()> {
        let batch = self.build_batch(snap, stage_batches, ram_batches, None)?;
        if batch.ops.is_empty() {
            self.finish_overlay_snapshot(snap);
            return Ok(());
        }
        self.publish_internal(
            pub_guard,
            batch.ops,
            batch.stripes,
            &batch.staged,
            &batch.ram,
            std::slice::from_ref(snap),
        )
    }

    fn build_batch(
        &self,
        snap: &OverlaySnapshot,
        stage_batches: Vec<super::stage::Batch>,
        ram_batches: Vec<RamDrainBatch>,
        planned: Option<(&View, Option<&BTreeMap<u64, FileEntry>>)>,
    ) -> Result<BatchInput> {
        let stripe_u64 = self.storage.stripe as u64;
        let deleted_set: BTreeSet<u64> = snap.deletes.iter().copied().collect();

        // Build per-file Node + Stripes + Zero ops cleanly from `committed` + `snap` + batches.
        let mut nodes_by_id = BTreeMap::<u64, FileEntry>::new();
        let mut file_stripes = FileStripes::new();
        let mut ops = Vec::<Operation>::new();
        let mut staged_versions = Vec::<(u64, u64, u64)>::new();
        let mut ram_versions = Vec::<(u64, u64, u64)>::new();

        for &id in &snap.deletes {
            ops.push(Operation::Delete(id));
        }

        // Snapshot committed sizes & mappings for any touched files.
        let mut touched_ids = BTreeSet::<u64>::new();
        touched_ids.extend(snap.created.keys().copied());
        touched_ids.extend(snap.updated.keys().copied());
        touched_ids.extend(snap.size_override.keys().copied());
        touched_ids.extend(snap.truncate_floor.keys().copied());
        for b in &stage_batches {
            if !deleted_set.contains(&b.file_id) {
                touched_ids.insert(b.file_id);
            }
        }
        for b in &ram_batches {
            if !deleted_set.contains(&b.file_id) {
                touched_ids.insert(b.file_id);
            }
        }

        let mut base_nodes = BTreeMap::<u64, (FileEntry, u64)>::new(); // (node, committed_size)
        let mut boundary_reads = Vec::<(u64, u64, usize)>::new();
        let mut suspect_check_stripes = Vec::<(u64, u64)>::new();

        {
            let guard;
            let (committed, pending_nodes) = match planned {
                Some(planned) => planned,
                None => {
                    guard = self.committed.read().unwrap_or_else(|e| e.into_inner());
                    (&*guard, None)
                }
            };
            for &id in &touched_ids {
                if deleted_set.contains(&id) {
                    continue;
                }
                let base_node = pending_nodes
                    .and_then(|nodes| nodes.get(&id))
                    .or_else(|| committed.nodes.get(&id));
                let committed_size = base_node.map_or(0, |n| n.size);
                let mut node = if let Some(created) = snap.created.get(&id) {
                    created.clone()
                } else if let Some(updated) = snap.updated.get(&id) {
                    let mut n = updated.clone();
                    n.size = committed_size;
                    n
                } else {
                    base_node.cloned().ok_or(PoolError::NotFound)?
                };
                if node.kind == NodeKind::Directory {
                    node.size = 0;
                    nodes_by_id.insert(id, node);
                    continue;
                }
                base_nodes.insert(id, (node, committed_size));
            }

            // Collect any boundary stripes needed for partial truncates not already covered by batch stripes.
            let mut batch_stripe_keys = BTreeSet::<(u64, u64)>::new();
            for b in &stage_batches {
                for &idx in b.stripes.keys() {
                    batch_stripe_keys.insert((b.file_id, idx));
                    if self.groups_for_stripe(&committed, b.file_id, idx).next().is_some()
                    {
                        suspect_check_stripes.push((b.file_id, idx));
                    }
                }
            }
            for b in &ram_batches {
                for &idx in b.stripes.keys() {
                    batch_stripe_keys.insert((b.file_id, idx));
                    if self.groups_for_stripe(&committed, b.file_id, idx).next().is_some()
                    {
                        suspect_check_stripes.push((b.file_id, idx));
                    }
                }
            }
            for (&id, &floor) in &snap.truncate_floor {
                if deleted_set.contains(&id) {
                    continue;
                }
                let committed_size = committed.nodes.get(&id).map_or(0, |n| n.size);
                if floor < committed_size && floor % stripe_u64 != 0 {
                    let b_idx = floor / stripe_u64;
                    if !batch_stripe_keys.contains(&(id, b_idx))
                        && self.groups_for_stripe(&committed, id, b_idx).next().is_some()
                    {
                        boundary_reads.push((id, b_idx, (floor % stripe_u64) as usize));
                    }
                }
            }
        }

        // Perform any suspect checks / partial truncate reads outside all locks.
        for (fid, idx) in suspect_check_stripes {
            let suspect_hit = {
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let hit = self.groups_for_stripe(&committed, fid, idx).any(|gid| {
                        self.suspect
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .contains(&gid)
                    });
                hit
            };
            if suspect_hit {
                return Err(invalid("write touches an unprotected GROUP"));
            }
        }
        for (fid, b_idx, tail) in boundary_reads {
            let mut plain = Arc::unwrap_or_clone(self.read_committed_stripe(fid, b_idx, true)?);
            plain[tail..].fill(0);
            file_stripes
                .entry(fid)
                .or_default()
                .insert(b_idx, plain.into());
        }

        // Merge stage batches and RAM batches.
        let mut batch_sizes = BTreeMap::<u64, (u64, i64)>::new();
        for batch in stage_batches {
            if deleted_set.contains(&batch.file_id) {
                continue;
            }
            for (idx, ver) in batch.versions {
                staged_versions.push((batch.file_id, idx, ver));
            }
            let entry = batch_sizes.entry(batch.file_id).or_insert((0, i64::MIN));
            entry.0 = entry.0.max(batch.size);
            entry.1 = entry.1.max(batch.modified);
            file_stripes
                .entry(batch.file_id)
                .or_default()
                .extend(batch.stripes);
        }
        for batch in ram_batches {
            if deleted_set.contains(&batch.file_id) {
                continue;
            }
            for (idx, ver) in batch.ram_versions {
                ram_versions.push((batch.file_id, idx, ver));
            }
            let entry = batch_sizes.entry(batch.file_id).or_insert((0, i64::MIN));
            entry.0 = entry.0.max(batch.size);
            entry.1 = entry.1.max(batch.modified);
            file_stripes
                .entry(batch.file_id)
                .or_default()
                .extend(batch.stripes);
        }

        let pinned_times = self
            .lock_mutable()
            .pinned_batch_times(&staged_versions, &ram_versions);
        // Compute final size & explicit ZERO gaps for every touched file.
        for (id, (mut node, committed_size)) in base_nodes {
            let floor = snap
                .truncate_floor
                .get(&id)
                .copied()
                .unwrap_or(committed_size)
                .min(committed_size);
            let explicit_size = snap.size_override.get(&id).copied();
            let batch_info = batch_sizes.get(&id).copied();

            let mut target_size = explicit_size.unwrap_or(floor).max(floor);
            if let Some((b_size, b_mod)) = batch_info {
                target_size = target_size.max(b_size);
                if let Some(&time) = pinned_times.get(&id) {
                    node.modified_ns = time;
                    node.last_write_ns = time;
                } else if !snap.updated.contains_key(&id) {
                    node.modified_ns = node.modified_ns.max(b_mod);
                    node.last_write_ns = node.modified_ns;
                }
            }
            // Drop any stripes beyond target_size (e.g. if truncated).
            let target_limit = target_size.div_ceil(stripe_u64);
            if let Some(stripes) = file_stripes.get_mut(&id) {
                stripes.split_off(&target_limit);
                if stripes.is_empty() {
                    file_stripes.remove(&id);
                }
            }

            // A truncate followed by an extension must discard old bytes even
            // when the final size reaches the old EOF again.
            let clear_end = committed_size.min(target_size);
            let mut cursor = floor.div_ceil(stripe_u64) * stripe_u64;
            if cursor < clear_end {
                for idx in file_stripes.get(&id).into_iter().flat_map(|stripes| stripes.keys()) {
                    let start = idx * stripe_u64;
                    if start >= cursor && start < clear_end {
                        clear_extents(&mut ops, id, cursor, start);
                        cursor = start + stripe_u64;
                    }
                }
                clear_extents(&mut ops, id, cursor, clear_end);
            }
            node.size = target_size;
            nodes_by_id.insert(id, node);
        }

        for mut node in nodes_by_id.into_values() {
            node.tier = FileTier::Normal;
            ops.push(Operation::Node(node));
        }

        Ok(BatchInput {
            ops,
            stripes: file_stripes,
            staged: staged_versions,
            ram: ram_versions,
        })
    }

    pub(super) fn publish_direct(
        &self,
        pub_guard: &mut Publisher,
        ops: Vec<Operation>,
        file_stripes: FileStripes,
    ) -> Result<()> {
        self.flush_overlay_with_publisher(pub_guard, false)?;
        self.publish_internal(pub_guard, ops, file_stripes, &[], &[], &[])
    }

    fn publish_internal(
        &self,
        pub_guard: &mut Publisher,
        ops: Vec<Operation>,
        file_stripes: FileStripes,
        staged_versions: &[(u64, u64, u64)],
        ram_versions: &[(u64, u64, u64)],
        snapshots: &[OverlaySnapshot],
    ) -> Result<()> {
        if let Some(fault) = self.reclaimer.fault() {
            return Err(PoolError::PoolFaulted(fault.reason));
        }
        let writer = match pub_guard.writer.as_mut() {
            Some(w) => {
                if let Some(tx_id) = w.unknown {
                    return Err(PoolError::OutcomeUnknown {
                        tx_id,
                        source: Box::new(invalid("publisher requires reopening")),
                    });
                }
                if w.blocked {
                    return Err(PoolError::NotWritable);
                }
                w
            }
            None => {
                return Err(PoolError::NotWritable);
            }
        };

        let tx = Uuid::new_v4();
        let deleted: Vec<u64> = ops
            .iter()
            .filter_map(|op| match op {
                Operation::Delete(id) => Some(*id),
                _ => None,
            })
            .collect();
        let mut retired = super::replay::RetiredBackings::default();
        let raw_streaks = {
            let state = self.lock_mutable();
            file_stripes
                .keys()
                .filter_map(|file| state.raw_streaks.get(file).map(|&streak| (*file, streak)))
                .collect()
        };

        let mut node_epochs = NodeEpochs::new();
        for snap in snapshots {
            snap.record_node_epochs(&mut node_epochs);
        }
        let commit_result = writer.commit(
            &self.storage,
            &self.manifest,
            &self.committed,
            tx,
            ops,
            file_stripes,
            &raw_streaks,
            self.io_timeout,
            |parent| self.record_pending(tx, parent, staged_versions, &node_epochs),
        );

        let (updated_raw_streaks, cursors, retired_packs, committed_bytes) = match commit_result {
            Ok(res) => res,
            Err(error) => {
                self.sync_writer_flags(pub_guard);
                return Err(error);
            }
        };
        retired.packs = retired_packs;
        let result = self
            .complete_publication(
                writer,
                tx,
                staged_versions,
                ram_versions,
                &deleted,
                updated_raw_streaks,
                &node_epochs,
                snapshots,
                committed_bytes,
            )
            .map(|_| self.enqueue_reclaim(retired, cursors));
        if let Some(pipeline) = &self.pipeline {
            let view = self
                .committed
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let mut state = pipeline.state.lock().unwrap();
            state.planned_view = Arc::new(view);
            state.placement = writer.placement.clone();
            state.head = writer.head;
            state.raw_streaks = self.lock_mutable().raw_streaks.clone();
            if writer.blocked {
                state.faulted = true;
            }
        }
        self.sync_writer_flags(pub_guard);
        result
    }

    fn record_pending(
        &self,
        tx: Uuid,
        parent: codec::Hash,
        staged: &[(u64, u64, u64)],
        node_epochs: &NodeEpochs,
    ) -> Result<()> {
        let bindings = stage::PendingBindings::new(staged, node_epochs);
        if let Some(stage) = self
            .stage_db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            stage.pending(tx, parent, &bindings)?;
        }
        Ok(())
    }

    fn complete_publication(
        &self,
        writer: &mut Writer,
        tx: Uuid,
        staged_versions: &[(u64, u64, u64)],
        ram_versions: &[(u64, u64, u64)],
        deleted: &[u64],
        updated_raw_streaks: BTreeMap<u64, u8>,
        node_epochs: &NodeEpochs,
        snapshots: &[OverlaySnapshot],
        committed_bytes: u64,
    ) -> Result<()> {
        let _spill = self.stage_spill.lock().unwrap();
        // A local flush can copy pinned RAM while USB is busy. Retire those
        // copies only if they still represent the RAM version that committed.
        let mut stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let mut committed_versions = staged_versions.to_vec();
        {
            let state = self.lock_mutable();
            for &(file, idx, version) in ram_versions {
                if let Some(meta) = state.staged.get(&file).and_then(|map| map.get(&idx)) {
                    if meta.ram_version == Some(version) {
                        committed_versions.push((file, idx, meta.version));
                    }
                }
            }
        }
        {
            if let Some(stage) = stage_guard.as_mut() {
                if let Err(source) =
                    self.storage
                        .publication
                        .sqlite(super::publication::Target::Stage, || {
                            stage.complete(
                                tx,
                                writer.head.hash,
                                &committed_versions,
                                deleted.iter().copied(),
                                node_epochs.keys().copied(),
                            )
                        })
                {
                    writer.unknown = Some(tx);
                    let error = PoolError::OutcomeUnknown {
                        tx_id: tx,
                        source: Box::new(source),
                    };
                    writer.block(&self.storage, &error);
                    return Err(error);
                }
            }
        }

        // Remove completed versions from RAM & staged_index under brief mutable lock.
        {
            let mut state = self.lock_mutable();
            for (id, streak) in updated_raw_streaks {
                if streak == 0 {
                    state.raw_streaks.remove(&id);
                } else {
                    state.raw_streaks.insert(id, streak);
                }
            }
            for &(file, idx, ver) in &committed_versions {
                if let Some(map) = state.staged.get_mut(&file) {
                    if map.get(&idx).is_some_and(|m| m.version == ver) {
                        map.remove(&idx);
                    }
                    if map.is_empty() {
                        state.staged.remove(&file);
                    }
                }
            }
            for &(file, idx, ver) in ram_versions {
                if let Some(map) = state.ram.get_mut(&file) {
                    if map.get(&idx).is_some_and(|s| s.ver == ver) {
                        map.remove(&idx);
                    }
                    if map.is_empty() {
                        state.ram.remove(&file);
                    }
                }
            }
            for &id in deleted {
                state.staged_local_nodes.remove(&id);
                state.ram.remove(&id);
                state.staged.remove(&id);
                state.dirty_bounds.remove(&id);
                state.mtime_pins.remove(&id);
                state.raw_streaks.remove(&id);
                state.hot_files.remove(&id);
                state.random_writes.remove(&id);
                state.last_write_end.remove(&id);
            }
            for file in committed_versions
                .iter()
                .chain(ram_versions)
                .map(|&(file, _, _)| file)
                .collect::<BTreeSet<_>>()
            {
                state.refresh_dirty_bounds(file);
            }
            self.refresh_counters(&state);
            // Cached writes maintain the logical byte count incrementally.
            if !self.is_writeback_cached() {
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                self.logical_usb_bytes
                    .store(compute_logical_bytes(&committed), Relaxed);
            }
        }
        for snap in snapshots {
            self.finish_overlay_snapshot(snap);
        }
        self.destage_committed_bytes
            .fetch_add(committed_bytes, Relaxed);
        Ok(())
    }

    fn enqueue_reclaim(
        &self,
        retired: RetiredBackings,
        cursors: super::storage::BackingCursors,
    ) {
        if let Some(pipeline) = self
            .pipeline
            .as_ref()
            .filter(|_| !cursors.is_empty() || !retired.packs.is_empty())
        {
            let mut state = pipeline.state.lock().unwrap();
            state.reserved_cursors.extend(cursors);
            for &(member, pack) in &retired.packs {
                let member = u32::from(member);
                let root = &self.storage.roots[&member];
                let path = super::storage::pack_path(root, pack);
                state.reserved_cursors.remove(&(member, path));
            }
        }
        self.reclaimer.enqueue(retired);
    }

    pub(super) fn schedule(&self, delay: Duration) {
        let (lock, ready) = &*self.wakeup;
        let mut wake = lock.lock().unwrap();
        let now = Instant::now();
        let when = now.checked_add(delay).unwrap_or(now);
        if wake.deadline.is_none_or(|old| when < old) {
            wake.deadline = Some(when);
            ready.notify_one();
        }
    }

    pub(super) fn schedule_meta(&self) {
        let state = self.lock_mutable();
        let ops = state.overlay.op_count();
        if ops == 0 {
            return;
        }
        let (lock, ready) = &*self.wakeup;
        let mut wake = lock.lock().unwrap();
        let now = Instant::now();
        if wake.meta_deadline.is_none_or(|old| old > now) {
            let deadline = if ops >= META_BATCH_MAX_OPS {
                now
            } else {
                let max = wake
                    .meta_max_deadline
                    .get_or_insert(now + META_BATCH_MAX_DELAY);
                (now + META_BATCH_DELAY).min(*max)
            };
            wake.meta_deadline = Some(deadline);
            ready.notify_one();
        }
    }

    fn epoch_max_age(&self) -> Duration {
        if self.grace.is_zero() {
            Duration::from_millis(150)
        } else {
            epoch::EPOCH_MAX_AGE
        }
    }

    pub(super) fn epoch_warmup(&self, state: &PipelineState, urgent: bool) -> bool {
        !urgent
            && state.warmup_committed_bytes < epoch::STREAM_SLICE_BYTES as u64
            && self.storage.has_unmeasured_member()
    }

    fn epoch_close_goal(&self, state: &PipelineState, urgent: bool) -> (u64, Duration) {
        let target = if self.epoch_warmup(state, urgent) {
            epoch::STREAM_SLICE_BYTES as u64
        } else {
            writer::destage_batch_bytes() as u64
        };
        let max_age = self.epoch_max_age();
        if !urgent && state.usb_idle() {
            (target.min(4 * 1024 * 1024), max_age.min(Duration::from_millis(500)))
        } else {
            (target, max_age)
        }
    }

    pub(super) fn close_open_epoch<'a>(
        &'a self,
        planning: MutexGuard<'_, ()>,
        mut state: MutexGuard<'a, PipelineState>,
        urgent: bool,
    ) -> MutexGuard<'a, PipelineState> {
        let Some(mut epoch) = state.open_epoch.take() else {
            return state;
        };
        // Keep the detached epoch in flight while preparing its append offsets.
        self.preparing_epoch.store(true, Relaxed);
        let view = Arc::clone(&state.planned_view);
        let placement = state.placement.clone();
        let raw = state.raw_streaks.clone();
        let cursors = state.reserved_cursors.clone();
        let unpublished = state.inflight_log_bytes.saturating_sub(epoch.log_estimate as u64);
        drop(state);
        drop(planning);

        let prepare_started = self.epoch_prepare_timings.as_ref().map(|_| Instant::now());
        let prepared = self.prepare_epoch(&mut epoch, &view, &placement, &raw, &cursors, unpublished);
        if let (Some(timings), Some(started)) = (&self.epoch_prepare_timings, prepare_started) {
            timings.lock().unwrap().insert(epoch.id, started.elapsed());
        }
        drop(view);
        let pipeline = self.pipeline.as_ref().unwrap();
        let mut state = pipeline.state.lock().unwrap();
        let io = self.storage.io.as_ref().unwrap();
        let tickets = prepared.and_then(|(prepared, plan)| {
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            for (member, writes) in prepared.writes {
                for append in &writes {
                    *epoch.members.entry(member).or_default() += append.bytes.len();
                    let end = append.expected_offset + append.bytes.len() as u64;
                    state.reserved_cursors.insert((member, append.path.clone()), end);
                }
                io.enqueue_writes(member, writes)
                    .map_err(|reason| PoolError::NotCommitted(Box::new(reason)))?;
            }
            Arc::make_mut(&mut state.planned_view).apply_plan(plan);
            state.raw_streaks.extend(prepared.raw_streaks.iter().map(|(&id, &streak)| (id, streak)));
            state.placement = prepared.placement.clone();
            epoch.ops = prepared.ops;
            epoch.raw_streaks = prepared.raw_streaks;
            epoch.placement = Some(prepared.placement);
            Ok(epoch.members.keys().map(|&id| io.sync_barrier(id, urgent)).collect())
        });
        if let Err(error) = &tickets {
            self.capture_epoch_failure(&mut state, error);
        }
        self.preparing_epoch.store(false, Relaxed);
        if let Err(message) = pipeline.sender.lock().unwrap().as_ref()
            .expect("epoch sender is open while preparing").send(ClosingEpoch { epoch, tickets })
        {
            if let Some(timings) = &self.epoch_prepare_timings {
                timings.lock().unwrap().remove(&message.0.epoch.id);
            }
            state.faulted = true;
            state.release(&message.0.epoch);
            io.cancel_pending_writes();
        }
        pipeline.changed.notify_all();
        if !state.faulted && self.unique_local_bytes.load(Relaxed) != 0 {
            self.schedule(Duration::ZERO);
        }
        state
    }

    fn capture_epoch_failure(&self, state: &mut PipelineState, error: &PoolError) {
        state.faulted = true;
        if state.failure.is_none() {
            self.storage.publication.flight.capture_fault(&error.to_string());
            let mut mutable = self.lock_mutable();
            mutable.blocked = true;
            if mutable.last_fault.is_none() {
                mutable.last_fault = Some(PoolFaultInfo::from_error(error));
            }
            if let PoolError::OutcomeUnknown { tx_id, .. } = error {
                mutable.unknown = Some(*tx_id);
            }
            state.failure = Some(epoch::EpochFailure::capture(error));
        }
    }

    fn prepare_epoch(
        &self,
        epoch: &mut OpenEpoch,
        view: &View,
        placement: &super::placement::V5Placement,
        raw: &BTreeMap<u64, u8>,
        cursors: &super::storage::BackingCursors,
        unpublished: u64,
    ) -> Result<(writer::PreparedEpochData, super::replay::CommitPlan)> {
        let mut prepared = Writer::prepare_epoch_data(
            &self.storage,
            &self.manifest,
            view,
            placement,
            epoch.coalesce_ops(),
            std::mem::take(&mut epoch.stripes),
            raw,
            cursors,
            unpublished,
        )?;
        let plan = prepared.plan(&self.storage, &self.manifest, view)?;
        Ok((prepared, plan))
    }

    pub(super) fn wait_mutation(
        &self,
        target: impl Fn() -> Result<Option<u64>>,
    ) -> Result<MutexGuard<'_, ()>> {
        loop {
            let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
            let Some(pipeline) = &self.pipeline else {
                return Ok(planning);
            };
            let Some(id) = target()? else {
                return Ok(planning);
            };
            let mut state = pipeline.state.lock().unwrap();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            if !state.inflight_files.contains_key(&id) {
                let creating = self.lock_mutable().overlay.in_flight_created.contains(&id);
                if creating && self.publishing_metadata.load(Relaxed) {
                    drop(state);
                    drop(planning);
                    drop(self.publisher.lock().unwrap_or_else(|e| e.into_inner()));
                    continue;
                }
                return Ok(planning);
            }
            if state
                    .open_epoch
                    .as_ref()
                    .is_some_and(|open| open.files.contains(&id))
            {
                state = self.close_open_epoch(planning, state, true);
            } else {
                drop(planning);
            }
            drop(pipeline.changed.wait(state).unwrap());
        }
    }

    pub(super) fn stream_slice(
        &self,
        only_file: Option<u64>,
        skip_hot: bool,
        urgent: bool,
    ) -> Result<bool> {
        let pipeline = self.pipeline.as_ref().unwrap();
        let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
        if self.preparing_epoch.load(Relaxed) || self.publishing_metadata.load(Relaxed) {
            self.schedule(Duration::from_millis(20));
            return Ok(false);
        }
        let stripe = self.storage.stripe as u64;
        let limit = (self.manifest.ram_cache_bytes / 2)
            .min(epoch::MAX_INFLIGHT_BYTES)
            .max(stripe);
        let (
            planned,
            pending_nodes,
            mut stage_pins,
            ram_pins,
            open_stripes,
            capacity,
        ) = {
            let state = pipeline.state.lock().unwrap();
            let mutable = self.lock_mutable();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            mutable.require_writer()?;
            if state.stopping {
                return Err(PoolError::InvalidPoolState("v5 epoch planner is stopping".into()));
            }
            let destructive =
                !mutable.overlay.deletes.is_empty() || !mutable.overlay.truncate_floor.is_empty();
            let small_create_burst = (2..=32).contains(&mutable.overlay.created.len())
                && self.ram_dirty_bytes.load(Relaxed) < 1024 * 1024;
            drop(mutable);
            if destructive {
                drop(self.close_open_epoch(planning, state, urgent));
                return Ok(false);
            }
            if state.faulted {
                return Err(PoolError::PoolFaulted(
                    "v5 epoch publisher requires reopening".into(),
                ));
            }
            let (target, max_age) = self.epoch_close_goal(&state, urgent);
            if state
                .open_epoch
                .as_ref()
                .is_some_and(|open| open.should_close(target, max_age))
            {
                drop(self.close_open_epoch(planning, state, urgent));
                return Ok(true);
            }
            // A slice pins newly created nodes against renames. Let a small burst
            // finish its create/write/rename sequence before taking that snapshot.
            if !urgent && only_file.is_none() && small_create_burst {
                let deadline = self.wakeup.0.lock().unwrap().meta_deadline;
                let now = Instant::now();
                if let Some(deadline) = deadline.filter(|&deadline| deadline > now) {
                    let until = state.open_epoch.as_ref().map_or(deadline - now, |open| {
                        (deadline - now).min(max_age.saturating_sub(open.started_at.elapsed()))
                    });
                    self.schedule(until);
                    return Ok(false);
                }
            }
            let max_epochs = if self.epoch_warmup(&state, urgent) {
                1
            } else {
                epoch::MAX_INFLIGHT_EPOCHS
            };
            let available = limit.saturating_sub(state.inflight_bytes);
            let target = self.epoch_close_goal(&state, urgent).0.max(stripe);
            let remaining = target.saturating_sub(state.open_epoch.as_ref().map_or(0, |open| open.data_bytes));
            if available < stripe
                || (state.open_epoch.is_none() && state.inflight_epochs >= max_epochs)
            {
                drop(self.close_open_epoch(planning, state, urgent));
                return Ok(false);
            }
            let stage_pins = state
                .inflight_stage_pins
                .values()
                .flatten()
                .copied()
                .collect::<BTreeSet<_>>();
            let ram_pins = state
                .inflight_ram_pins
                .values()
                .flat_map(|pins| pins.iter().map(|(&(file, idx), &ver)| (file, idx, ver)))
                .collect::<BTreeSet<_>>();
            let open_stripes = state
                .open_epoch
                .as_ref()
                .into_iter()
                .flat_map(|open| {
                    open.staged
                        .iter()
                        .chain(&open.ram)
                        .map(|&(file, idx, _)| (file, idx))
                })
                .collect::<BTreeSet<_>>();
            (
                Arc::clone(&state.planned_view),
                state.open_epoch.as_ref().map(|open| Arc::clone(&open.nodes)),
                stage_pins,
                ram_pins,
                open_stripes,
                available.min(remaining.max(stripe)),
            )
        };
        let max = capacity as usize;
        let stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let skip_files = {
            let state = self.lock_mutable();
            for &(file, idx, ver) in &ram_pins {
                if let Some(meta) = state.staged.get(&file).and_then(|map| map.get(&idx)) {
                    if meta.ram_version == Some(ver) {
                        stage_pins.insert((file, idx, meta.version));
                    }
                }
            }
            for &(file, idx) in &open_stripes {
                if let Some(meta) = state
                    .staged
                    .get(&file)
                    .and_then(|stripes| stripes.get(&idx))
                {
                    stage_pins.insert((file, idx, meta.version));
                }
            }
            let mut skip = state.overlay.deleted_set.clone();
            skip.extend(state.overlay.truncate_floor.keys().copied());
            if skip_hot && self.auto_tier_active() {
                skip.extend(state.hot_files.keys().copied());
            }
            skip
        };
        let frozen = if self.stage_dirty_stripes.load(Relaxed) == 0 {
            None
        } else {
            stage_guard
                .as_ref()
                .map(|stage| {
                    stage.freeze_multi(
                        only_file,
                        max,
                        DESTAGE_MAX_FILES_PER_COMMIT,
                        &skip_files,
                        &stage_pins,
                    )
                })
                .transpose()?
        };
        let staged_files: BTreeSet<_> = frozen.iter().flat_map(|rows| rows.files()).collect();
        let mut left = max - frozen.as_ref().map_or(0, |rows| rows.bytes());
        let mut selected_rows = 0;
        let (ram, current_hot) = {
            let state = self.lock_mutable();
            // A file can be promoted while SQLite is yielding raw rows. Take
            // the tier and RAM version snapshot together so a post-promotion
            // write cannot be picked with a stale cold-file decision.
            let current_hot: BTreeSet<_> = if skip_hot && self.auto_tier_active() {
                state.hot_files.keys().copied().collect()
            } else {
                BTreeSet::new()
            };
            let mut batches = Vec::new();
            for (&file, stripes) in &state.ram {
                if left == 0 || batches.len() + staged_files.len() == DESTAGE_MAX_FILES_PER_COMMIT {
                    break;
                }
                if only_file.is_some_and(|id| id != file)
                    || skip_files.contains(&file)
                    || current_hot.contains(&file)
                    || staged_files.contains(&file)
                {
                    continue;
                }
                let mut batch = RamDrainBatch {
                    file_id: file,
                    size: 0,
                    modified: i64::MIN,
                    stripes: Stripes::new(),
                    ram_versions: Vec::new(),
                };
                for (&idx, buffered) in stripes {
                    if buffered.data.len() > left || selected_rows >= 8192 {
                        break;
                    }
                    if ram_pins.contains(&(file, idx, buffered.ver))
                        || open_stripes.contains(&(file, idx))
                    {
                        continue;
                    }
                    batch.size = batch.size.max(buffered.end);
                    batch.modified = batch.modified.max(buffered.modified);
                    batch.stripes.insert(idx, Arc::clone(&buffered.data));
                    batch.ram_versions.push((idx, buffered.ver));
                    left -= buffered.data.len();
                    selected_rows += 1;
                }
                if !batch.stripes.is_empty() {
                    batches.push(batch);
                }
            }
            (batches, current_hot)
        };
        pipeline
            .state
            .lock()
            .unwrap()
            .preparing_ram_pins
            .extend(ram.iter().flat_map(|batch| {
                batch
                    .ram_versions
                    .iter()
                    .map(|&(idx, ver)| (batch.file_id, idx, ver))
            }));
        drop(stage_guard);
        let mut staged = match frozen.map(|rows| rows.decode()).transpose() {
            Ok(batches) => batches.unwrap_or_default(),
            Err(error) => {
                pipeline.state.lock().unwrap().preparing_ram_pins.clear();
                return Err(error);
            }
        };
        staged.retain(|batch| !current_hot.contains(&batch.file_id));
        let consumed = staged.iter().flat_map(|batch| batch.stripes.values())
            .chain(ram.iter().flat_map(|batch| batch.stripes.values()))
            .map(|bytes| bytes.len() as u64).sum::<u64>();
        if staged.is_empty() && ram.is_empty() {
            drop(planned);
            drop(pending_nodes);
            let state = pipeline.state.lock().unwrap();
            if let Some(open) = &state.open_epoch {
                let (target, max_age) = self.epoch_close_goal(&state, urgent);
                if urgent || open.should_close(target, max_age) {
                    drop(self.close_open_epoch(planning, state, urgent));
                } else {
                    self.schedule(max_age.saturating_sub(open.started_at.elapsed()));
                }
            }
            return Ok(false);
        }
        let mut snap = self.take_overlay_snapshot();
        // Destructive metadata uses the synchronous lane after all earlier
        // epochs settle. It may retire a shared parity suffix.
        snap.deletes.clear();
        snap.truncate_floor.clear();
        snap.size_override.retain(|id, _| {
            if skip_files.contains(id) {
                snap.deferred_sizes.insert(*id);
                false
            } else {
                true
            }
        });
        let BatchInput {
            ops,
            stripes,
            staged,
            ram,
        } = match self.build_batch(&snap, staged, ram, Some((&planned, pending_nodes.as_deref()))) {
            Ok(input) => input,
            Err(error) => {
                pipeline.state.lock().unwrap().preparing_ram_pins.clear();
                self.rollback_overlay_snapshot(&snap);
                return Err(error);
            }
        };
        drop(planned);
        drop(pending_nodes);
        let mut state = pipeline.state.lock().unwrap();
        state.preparing_ram_pins.clear();
        if state.faulted {
            drop(state);
            self.rollback_overlay_snapshot(&snap);
            return Err(PoolError::PoolFaulted("v5 epoch publisher requires reopening".into()));
        }
        let (target, max_age) = self.epoch_close_goal(&state, urgent);
        let mut open = state.open_epoch.take().unwrap_or_else(|| {
            state.next_id += 1;
            state.inflight_epochs += 1;
            OpenEpoch::new(state.next_id)
        });
        state.inflight_bytes += consumed;
        state.inflight_log_bytes -= open.log_estimate as u64;
        open.data_bytes += consumed;
        for op in &ops {
            if let Operation::Node(node) = op {
                if open.files.insert(node.id) {
                    *state.inflight_files.entry(node.id).or_default() += 1;
                }
            }
        }
        state
            .inflight_stage_pins
            .entry(open.id)
            .or_default()
            .extend(staged.iter().copied());
        state
            .inflight_ram_pins
            .entry(open.id)
            .or_default()
            .extend(ram.iter().map(|&(f, i, v)| ((f, i), v)));
        open.extend_ops(ops, ram.len() + staged.len());
        state.inflight_log_bytes += open.log_estimate as u64;
        open.staged.extend(staged);
        open.ram.extend(ram);
        open.stripes.extend_aligned(stripes);
        open.snapshots.push(snap);
        let close = open.should_close(target, max_age) || state.inflight_bytes == limit;
        let remaining = max_age.saturating_sub(open.started_at.elapsed());
        state.open_epoch = Some(open);
        if close {
            drop(self.close_open_epoch(planning, state, urgent));
        } else {
            self.schedule(remaining);
        }
        Ok(true)
    }

    pub(super) fn start_committer(self: &Arc<Self>) -> Result<()> {
        let Some(pipeline) = &self.pipeline else {
            return Ok(());
        };
        let (sender, receiver) = mpsc::channel();
        *pipeline.sender.lock().unwrap() = Some(sender);
        let pool = Arc::downgrade(self);
        let handle = thread::Builder::new()
            .name("usbpool-v5-commit".into())
            .spawn(move || {
                while let Ok(closing) = receiver.recv() {
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    pool.commit_epoch(closing);
                }
            })?;
        *self.commit_worker.lock().unwrap() = Some(handle);
        Ok(())
    }

    pub(super) fn close_commit_queue(&self, discard_open: bool) {
        if let Some(pipeline) = &self.pipeline {
            let open = {
                let _planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
                let mut state = pipeline.changed.wait_while(pipeline.state.lock().unwrap(), |_| {
                    self.preparing_epoch.load(Relaxed)
                }).unwrap();
                state.stopping = true;
                let open = if discard_open {
                    state.open_epoch.take()
                } else {
                    None
                };
                if let Some(open) = &open {
                    state.release(open);
                }
                pipeline.sender.lock().unwrap().take();
                pipeline.changed.notify_all();
                open
            };
            if let Some(open) = open {
                for snap in &open.snapshots {
                    self.rollback_overlay_snapshot(snap);
                }
            }
        }
    }

    pub(super) fn join_committer(&self) {
        if let Some(worker) = self.commit_worker.lock().unwrap().take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }

    fn commit_epoch(&self, ClosingEpoch { mut epoch, tickets }: ClosingEpoch) {
        let pipeline = self.pipeline.as_ref().unwrap();
        let io = self.storage.io.as_ref().unwrap();
        let prepare_time = self.epoch_prepare_timings.as_ref()
            .and_then(|timings| timings.lock().unwrap().remove(&epoch.id));
        let mut wait_time = None;
        let mut result = tickets.and_then(|tickets| {
            if pipeline.state.lock().unwrap().faulted {
                return Err(PoolError::PoolFaulted("v5 epoch publisher requires reopening".into()));
            }
            let timeout = writer::append_timeout(
                self.io_timeout, &io.limits(),
                epoch.members.iter().map(|(&id, &bytes)| (id, bytes)),
            );
            let started = prepare_time.map(|_| Instant::now());
            let result = io.wait_epoch(tickets, timeout);
            wait_time = started.map(|started| started.elapsed());
            result.map_err(|error| PoolError::NotCommitted(Box::new(error.reason)))
        });
        let mut writer = self.publisher.lock().unwrap().writer.take().unwrap();
        let mut publish_time = None;
        if result.is_ok() {
            let started = prepare_time.map(|_| Instant::now());
            result = self.publish_epoch(&mut writer, &mut epoch);
            publish_time = started.map(|started| started.elapsed());
        }
        if let Some(prepare_time) = prepare_time {
            let _ = writeln!(
                io::stderr().lock(),
                "v5_epoch_timing epoch={} prepare_ms={:.3} wait_epoch_ms={:.3} publish_ms={:.3} data_mib={:.3} member_bytes={:?} ok={}",
                epoch.id,
                prepare_time.as_secs_f64() * 1_000.0,
                wait_time.unwrap_or_default().as_secs_f64() * 1_000.0,
                publish_time.unwrap_or_default().as_secs_f64() * 1_000.0,
                epoch.data_bytes as f64 / (1024.0 * 1024.0),
                epoch.members,
                result.is_ok(),
            );
        }
        if let Err(error) = &result {
            {
                let mut state = pipeline.state.lock().unwrap();
                self.capture_epoch_failure(&mut state, error);
                io.cancel_pending_writes();
            }
            writer.block(&self.storage, error);
            *self.background_error.lock().unwrap() = Some(error.to_string());
        }
        {
            let mut publisher = self.publisher.lock().unwrap();
            if !writer.blocked {
                if let Some(error) = pipeline.state.lock().unwrap().failure.as_ref() {
                    writer.block(&self.storage, &error.to_error());
                }
            }
            publisher.writer = Some(writer);
            self.sync_writer_flags(&publisher);
        }
        if result.is_err() {
            for snap in &epoch.snapshots {
                self.rollback_overlay_snapshot(snap);
            }
        }
        let mut state = pipeline.state.lock().unwrap();
        let probe_target = epoch::STREAM_SLICE_BYTES as u64;
        if result.is_ok() && state.warmup_committed_bytes < probe_target {
            // Idle epochs can publish the probe in several smaller batches.
            state.warmup_committed_bytes += epoch.data_bytes;
            if state.warmup_committed_bytes >= probe_target || !self.storage.has_unmeasured_member() {
                state.warmup_committed_bytes = probe_target;
            }
        }
        state.release(&epoch);
        if state.faulted {
            if let Some(open) = state.open_epoch.take() {
                state.release(&open);
                drop(state);
                for snap in &open.snapshots {
                    self.rollback_overlay_snapshot(snap);
                }
                state = pipeline.state.lock().unwrap();
            }
        }
        let (target, max_age) = self.epoch_close_goal(&state, false);
        let due_open = state
            .open_epoch
            .as_ref()
            .is_some_and(|open| open.should_close(target, max_age));
        pipeline.changed.notify_all();
        drop(state);
        if result.is_ok() {
            self.schedule_meta();
            if due_open || self.has_cold_dirty_stripes() {
                self.schedule(Duration::ZERO);
            }
        }
    }

    fn publish_epoch(&self, writer: &mut Writer, epoch: &mut OpenEpoch) -> Result<()> {
        if let Some(fault) = self.reclaimer.fault() {
            return Err(PoolError::PoolFaulted(fault.reason));
        }
        writer.require_members(&self.storage, self.io_timeout)?;
        let mut ops = std::mem::take(&mut epoch.ops);
        // A timestamp set after the epoch was prepared still takes precedence
        // over the data writes that were already in that epoch.
        let pinned_times = self
            .lock_mutable()
            .pinned_batch_times(&epoch.staged, &epoch.ram);
        for op in &mut ops {
            if let Operation::Node(node) = op {
                if let Some(&time) = pinned_times.get(&node.id) {
                    node.modified_ns = time;
                    node.last_write_ns = time;
                }
            }
        }
        let pool =
            Uuid::parse_str(&self.manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
        let seq = codec::end(writer.head.seq, 1)?;
        let bytes = codec::encode_commit(
            pool,
            seq,
            epoch.tx,
            writer.head.hash,
            &ops,
            self.storage.mask,
        )?;
        let record = codec::decode(&bytes, self.storage.mask)?;
        let plan = self
            .committed
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .plan(
                &record,
                self.storage.stripe as u64,
                self.storage.roots.len(),
                self.manifest.raid_mode,
            )?;
        super::placement::SpaceLedger {
            members: self
                .storage
                .cached_member_space(self.manifest.reserve_percent)?,
            log_budget: 0,
        }
        .settle(bytes.len() as u64, std::iter::empty())?;
        let mut node_epochs = NodeEpochs::new();
        for snap in &epoch.snapshots {
            snap.record_node_epochs(&mut node_epochs);
        }
        self.record_pending(epoch.tx, writer.head.hash, &epoch.staged, &node_epochs)?;
        let retired = super::replay::RetiredBackings {
            packs: plan.retired_packs.clone(),
        };
        let committed_bytes = writer.publish(
            &self.storage,
            &self.committed,
            epoch.tx,
            record,
            bytes,
            plan,
            self.io_timeout,
        )?;
        if let Some(placement) = epoch.placement.take() {
            writer.placement = placement;
        }
        self.complete_publication(
            writer,
            epoch.tx,
            &epoch.staged,
            &epoch.ram,
            &[],
            std::mem::take(&mut epoch.raw_streaks),
            &node_epochs,
            &epoch.snapshots,
            committed_bytes,
        )?;
        self.enqueue_reclaim(retired, Default::default());
        Ok(())
    }

    pub(super) fn flush_background_metadata(&self) -> Result<()> {
        let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
        let destructive = {
            let mutable = self.lock_mutable();
            if mutable.overlay.op_count() == 0 {
                return Ok(());
            }
            !mutable.overlay.deletes.is_empty() || !mutable.overlay.truncate_floor.is_empty()
        };
        let inflight = self.pipeline.as_ref().is_some_and(|pipeline| {
            pipeline.state.lock().unwrap().inflight_epochs != 0
        });
        let cold_dirty = self.has_cold_dirty_stripes();
        if inflight || cold_dirty {
            self.schedule(Duration::ZERO);
        }
        if inflight || (cold_dirty && !destructive) {
            return Ok(());
        }
        let Ok(mut publisher) = self.publisher.try_lock() else {
            self.schedule_meta();
            return Ok(());
        };
        let snap = self.take_overlay_snapshot();
        self.publishing_metadata.store(true, Relaxed);
        drop(planning);
        let result = self.commit_batch_with_overlay(&mut publisher, &snap, Vec::new(), Vec::new());
        if result.is_err() {
            self.rollback_overlay_snapshot(&snap);
        } else {
            self.schedule_meta();
            if self.has_cold_dirty_stripes() {
                self.schedule(Duration::ZERO);
            }
        }
        self.publishing_metadata.store(false, Relaxed);
        result
    }

    pub(super) fn start_worker(self: &Arc<Self>) -> Result<()> {
        let wakeup = Arc::clone(&self.wakeup);
        let pool = Arc::downgrade(self);
        let worker = thread::Builder::new()
            .name("usbpool-v5-destage".into())
            .spawn(move || {
                let (signal, ready) = &*wakeup;
                loop {
                    let mut wake = signal.lock().unwrap();
                    while !wake.stop {
                        if let Some(deadline) = wake
                            .deadline
                            .into_iter()
                            .chain(wake.meta_deadline)
                            .min()
                        {
                            let until = deadline.saturating_duration_since(Instant::now());
                            if until.is_zero() {
                                break;
                            }
                            wake = ready.wait_timeout(wake, until).unwrap().0;
                        } else {
                            wake = ready.wait(wake).unwrap();
                        }
                    }
                    if wake.stop {
                        break;
                    }
                    let now = Instant::now();
                    let destage = wake.deadline.is_some_and(|d| d <= now);
                    if destage {
                        wake.deadline = None;
                    }
                    let meta = wake.meta_deadline.is_some_and(|d| d <= now);
                    if meta {
                        wake.meta_deadline = None;
                        wake.meta_max_deadline = None;
                    }
                    drop(wake);
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    let next_tier_wake = if destage { pool.maintain_tiers() } else { None };
                    let data_result = (|| {
                        let mut did_data = false;
                        if destage {
                            while pool.stream_slice(None, true, false)? {
                                did_data = true;
                            }
                        }
                        Ok(did_data)
                    })();
                    let meta_result = if meta {
                        pool.flush_background_metadata()
                    } else {
                        Ok(())
                    };
                    let result = data_result.and_then(|did_data| meta_result.map(|()| did_data));
                    match result {
                        Ok(did_data) => {
                            *pool
                                .background_error
                                .lock()
                                .unwrap_or_else(|e| e.into_inner()) = None;
                            if did_data && pool.has_cold_dirty_stripes() {
                                pool.schedule(pool.cooldown);
                            } else if let Some(wait) = next_tier_wake {
                                pool.schedule(wait);
                            }
                        }
                        Err(error) => {
                            *pool
                                .background_error
                                .lock()
                                .unwrap_or_else(|e| e.into_inner()) = Some(error.to_string());
                            if !pool.is_read_only() {
                                pool.schedule(pool.grace.max(Duration::from_secs(1)));
                            }
                        }
                    }
                }
            })?;
        *self.worker.lock().unwrap() = Some(worker);
        Ok(())
    }

    pub(super) fn stop_worker(&self) {
        let (lock, ready) = &*self.wakeup;
        lock.lock().unwrap().stop = true;
        ready.notify_one();
        if let Some(worker) = self.worker.lock().unwrap().take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}
