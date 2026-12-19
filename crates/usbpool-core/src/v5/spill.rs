use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::thread;

use super::epoch::PipelineState;
use super::invalid;
use super::pool::{AUTO_SPILL_COMMIT_BYTES, AUTO_SPILL_SNAPSHOT_BYTES, Mutable, V5Pool};
use super::replay::View;
use super::stage::{PreparedStripe, Stage, StagedNode};

use crate::{PoolError, Result};

#[derive(Default)]
pub(super) struct SpillWakeup {
    pub(super) pending: bool,
    pub(super) stop: bool,
}

#[derive(Default)]
struct SpillOverlay {
    nodes: Vec<StagedNode>,
    epochs: BTreeMap<u64, (u64, Option<u64>)>,
    deletes: BTreeSet<u64>,
}

fn ram_spill_pinned(pipeline: Option<&PipelineState>, file: u64, idx: u64, version: u64) -> bool {
    pipeline.is_some_and(|state| {
        state.preparing_ram_pins.contains(&(file, idx, version))
            || state.inflight_ram_pins.values().any(|pins| pins.get(&(file, idx)) == Some(&version))
    })
}

impl V5Pool {
    pub fn flush_local(&self) -> Result<()> {
        let should_publish = {
            // Observe the overlay after any synchronous
            // metadata publication, without closing a streaming data epoch.
            let _planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
            let state = self.lock_mutable();
            if let Some(tx_id) = state.unknown {
                return Err(PoolError::OutcomeUnknown {
                    tx_id,
                    source: Box::new(invalid("publisher requires reopening")),
                });
            }
            state.overlay.op_count() != 0
        };
        if should_publish || !self.is_writeback_cached() {
            let mut pub_guard = self.lock_publisher();
            self.flush_overlay_with_publisher(&mut pub_guard, false)?;
        }
        self.spill_ram_to_stage(None, true)?;
        self.reclaimer.drain()
    }

    pub fn flush_file(&self, id: u64) -> Result<()> {
        {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            crate::common::model::require_file(&self.stat_visible(&state, &committed, id)?)?;
            if state.unknown.is_some() {
                state.require_writer()?;
            }
        }
        self.spill_ram_to_stage(Some(id), true)
    }

    pub(super) fn spill_ram_to_stage(&self, only_file: Option<u64>, sync_full: bool) -> Result<()> {
        self.spill_ram_snapshot(only_file, sync_full, false)
    }

    /// The stage lock serializes spills with the publisher's stage/RAM snapshot.
    pub(super) fn spill_ram_snapshot(
        &self,
        only_file: Option<u64>,
        sync_full: bool,
        shutting_down: bool,
    ) -> Result<()> {
        let _spill = sync_full.then(|| self.stage_spill.lock().unwrap());
        let _checkpoint = sync_full.then(|| self.reclaimer.checkpoint_lock.lock().unwrap());
        let limit = if only_file.is_none() && !sync_full {
            AUTO_SPILL_SNAPSHOT_BYTES
        } else {
            usize::MAX
        };
        let mut stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stage) = stage_guard.as_mut() else {
            return Ok(());
        };
        let (snapshot_entries, overlay) = {
            let pipeline = self
                .pipeline
                .as_ref()
                .filter(|_| !sync_full)
                .map(|pipeline| pipeline.state.lock().unwrap());
            let state = self.lock_mutable();
            if state.closed {
                return Ok(());
            }
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if let Some(id) = only_file {
                if state.overlay.hidden(&committed, id) {
                    return Err(PoolError::NotFound);
                }
            }

            let mut entries = Vec::new();
            let mut bytes = 0;
            let mut ram = state.ram.iter();
            let mut single = only_file.and_then(|id| state.ram.get(&id).map(|stripes| (id, stripes)));
            let entries_by_file = std::iter::from_fn(|| match only_file {
                Some(_) => single.take(),
                None => ram.next().map(|(&id, stripes)| (id, stripes)),
            });
            'files: for (file, stripes) in entries_by_file {
                if state.overlay.deleted_set.contains(&file)
                    || (!sync_full && state.publishing_ram_files.contains(&file))
                {
                    continue;
                }
                for (&idx, stripe) in stripes {
                    if ram_spill_pinned(pipeline.as_deref(), file, idx, stripe.ver) {
                        continue;
                    }
                    if bytes + stripe.data.len() > limit {
                        break 'files;
                    }
                    entries.push((file, idx, stripe.clone()));
                    bytes += stripe.data.len();
                }
            }
            let overlay = if sync_full {
                let files = only_file
                    .into_iter()
                    .chain(entries.iter().map(|&(file, _, _)| file))
                    .collect();
                self.spill_overlay(&state, &committed, files, true, shutting_down)?
            } else {
                SpillOverlay::default()
            };
            (entries, overlay)
        };
        if snapshot_entries.is_empty() && overlay.nodes.is_empty() && overlay.deletes.is_empty() {
            if sync_full && stage.has_unsynced_wal() {
                stage.sync_durable()?;
            }
            return Ok(());
        }
        if sync_full {
            // Keep clean deletes ordered with the FULL snapshot and its save.
            let entries = Stage::prepare_entries(self.storage.mask, snapshot_entries);
            return self.save_spill_chunk(stage, entries, overlay, true);
        }
        drop(stage_guard);
        let entries = Stage::prepare_entries(self.storage.mask, snapshot_entries);

        // Budget by stripe width so short rows also bound the work per transaction.
        // A nondefault stripe wider than the budget is stored on its own.
        let stripes_per_chunk = (AUTO_SPILL_COMMIT_BYTES / self.storage.stripe).max(1);
        let mut entries = entries.into_iter().peekable();
        while entries.peek().is_some() {
            let chunk = entries.by_ref().take(stripes_per_chunk).collect();
            self.spill_ram_chunk(chunk)?;
            if entries.peek().is_some() {
                thread::yield_now();
            }
        }
        Ok(())
    }

    fn spill_ram_chunk(&self, mut entries: Vec<PreparedStripe>) -> Result<()> {
        // Publication completion takes both locks in this order. Release both
        // after indexing each committed chunk so it can settle between chunks.
        let _spill = self.stage_spill.lock().unwrap();
        let mut guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stage) = guard.as_mut() else {
            return Ok(());
        };
        let overlay = {
            let pipeline = self
                .pipeline
                .as_ref()
                .map(|pipeline| pipeline.state.lock().unwrap());
            let state = self.lock_mutable();
            if state.closed {
                return Ok(());
            }
            // The planner, writers and destructive operations can run between
            // snapshot and commit. Only move still-current, unpinned RAM rows.
            entries.retain_mut(|entry| {
                let PreparedStripe {
                    file,
                    idx,
                    ram_version,
                    ..
                } = *entry;
                if state.overlay.deleted_set.contains(&file)
                    || state.publishing_ram_files.contains(&file)
                    || ram_spill_pinned(pipeline.as_deref(), file, idx, ram_version)
                {
                    return false;
                }
                let Some(stripe) = state
                    .ram
                    .get(&file)
                    .and_then(|rows| rows.get(&idx))
                    .filter(|stripe| stripe.ver == ram_version)
                else {
                    return false;
                };
                // The mtime can change without a new payload version.
                entry.modified = stripe.modified;
                true
            });
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let files = entries.iter().map(|entry| entry.file).collect();
            self.spill_overlay(&state, &committed, files, false, false)?
        };
        self.save_spill_chunk(stage, entries, overlay, false)
    }

    fn spill_overlay(
        &self,
        state: &Mutable,
        committed: &View,
        mut files: BTreeSet<u64>,
        sync_full: bool,
        shutting_down: bool,
    ) -> Result<SpillOverlay> {
        let mut overlay = SpillOverlay::default();
        if shutting_down {
            files.extend(
                state
                    .overlay
                    .created
                    .keys()
                    .chain(state.overlay.updated.keys())
                    .chain(state.overlay.size_override.keys())
                    .chain(state.overlay.truncate_floor.keys())
                    .copied(),
            );
            overlay.deletes.extend(
                state
                    .overlay
                    .deletes
                    .iter()
                    .copied()
                    .filter(|id| committed.nodes.contains_key(id)),
            );
        }
        let mut visited = BTreeSet::new();
        while let Some(file) = files.pop_first() {
            if file == 1 || !visited.insert(file) || state.overlay.deleted_set.contains(&file) {
                continue;
            }
            let floor = state.overlay.truncate_floor.get(&file).copied();
            let size = state.overlay.size_override.get(&file).copied();
            let epoch = state
                .overlay
                .created
                .get(&file)
                .or_else(|| state.overlay.updated.get(&file))
                .map(|(epoch, _)| *epoch)
                .into_iter()
                .chain(size.map(|(epoch, _)| epoch))
                .chain(floor.map(|(epoch, _)| epoch))
                .max();
            let mut entry = self.stat_visible(state, committed, file)?;
            // A partial spill only persists the selected data. The dirty index
            // restores data-driven bounds without extending past those stripes.
            if !sync_full {
                entry.size = size.map_or_else(
                    || committed.nodes.get(&file).map_or(0, |node| node.size),
                    |(_, size)| size,
                );
            }
            files.insert(entry.parent_id);
            if let Some(epoch) = epoch {
                // An overlay rename can replace or move a committed sibling.
                // Its local replay needs the same dependency as the USB commit.
                if let Some(other) = committed
                    .child(entry.parent_id, &entry.name)
                    .filter(|&id| id != file)
                {
                    if state.overlay.deleted_set.contains(&other) {
                        overlay.deletes.insert(other);
                    } else {
                        files.insert(other);
                    }
                }
                overlay
                    .epochs
                    .insert(file, (epoch, floor.map(|(epoch, _)| epoch)));
                overlay.nodes.push(StagedNode {
                    entry,
                    truncate_floor: floor.map(|(_, floor)| floor),
                });
            }
        }
        Ok(overlay)
    }

    fn save_spill_chunk(
        &self,
        stage: &mut Stage,
        entries: Vec<PreparedStripe>,
        overlay: SpillOverlay,
        sync_full: bool,
    ) -> Result<()> {
        if entries.is_empty() && overlay.nodes.is_empty() && overlay.deletes.is_empty() {
            return Ok(());
        }
        let spill_bytes = entries.iter().map(|entry| entry.data.len()).sum();
        let saved_metas = stage.save_entries(
            entries,
            &overlay.nodes,
            &overlay.epochs,
            &overlay.deletes,
            sync_full,
        )?;
        {
            let mut state = self.lock_mutable();
            for node in &overlay.nodes {
                if state.overlay.created.contains_key(&node.entry.id) {
                    state.staged_local_nodes.insert(node.entry.id);
                }
            }
            for (file, idx, meta) in saved_metas {
                let previous = state.staged.entry(file).or_default().insert(idx, meta);
                if let Some(ram_map) = state.ram.get_mut(&file) {
                    if ram_map.get(&idx).is_some_and(|s| Some(s.ver) == meta.ram_version) {
                        ram_map.remove(&idx);
                    }
                    if ram_map.is_empty() {
                        state.ram.remove(&file);
                    }
                }
                if previous.is_some_and(|old| {
                    old.modified > meta.modified || old.logical_end > meta.logical_end
                }) {
                    state.refresh_dirty_bounds(file);
                }
            }
            self.refresh_counters(&state);
        }
        self.reclaimer.note_spill(spill_bytes);
        Ok(())
    }

    pub(super) fn start_spill_worker(self: &Arc<Self>) -> Result<()> {
        let wakeup = Arc::clone(&self.spill_wakeup);
        let pool = Arc::downgrade(self);
        let worker = thread::Builder::new()
            .name("usbpool-v5-spill".into())
            .spawn(move || {
                let (signal, ready) = &*wakeup;
                loop {
                    let mut wake = ready
                        .wait_while(signal.lock().unwrap(), |wake| !wake.pending && !wake.stop)
                        .unwrap();
                    if wake.stop {
                        break;
                    }
                    wake.pending = false;
                    drop(wake);
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    let before = pool.ram_dirty_bytes.load(Relaxed);
                    if before == 0 || before < pool.spill_watermark() {
                        continue;
                    }
                    match pool.spill_ram_to_stage(None, false) {
                        Ok(()) => {
                            let after = pool.ram_dirty_bytes.load(Relaxed);
                            if after < before && after >= pool.spill_watermark() {
                                signal.lock().unwrap().pending = true;
                            }
                        }
                        Err(error) => {
                            *pool.background_error.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some(error.to_string());
                        }
                    }
                }
            })?;
        *self.spill_worker.lock().unwrap() = Some(worker);
        Ok(())
    }

    pub(super) fn stop_spill_worker(&self) {
        let (signal, ready) = &*self.spill_wakeup;
        signal.lock().unwrap().stop = true;
        ready.notify_one();
        if let Some(worker) = self.spill_worker.lock().unwrap().take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}
