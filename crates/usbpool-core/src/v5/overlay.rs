use std::collections::{BTreeMap, BTreeSet};

use super::pool::{Publisher, V5Pool};
use super::replay::View;
use super::stage::NodeEpochs;

use crate::common::model::{name_key, path_parts, valid_name};
use crate::{FileEntry, NodeKind, PoolError, Result};

#[derive(Default)]
pub(super) struct Overlay {
    pub(super) next_node_id: u64,
    pub(super) epoch: u64,
    pub(super) created: BTreeMap<u64, (u64, FileEntry)>,
    pub(super) updated: BTreeMap<u64, (u64, FileEntry)>,
    pub(super) size_override: BTreeMap<u64, (u64, u64)>,
    pub(super) truncate_floor: BTreeMap<u64, (u64, u64)>,
    pub(super) deletes: Vec<u64>,
    pub(super) deleted_set: BTreeSet<u64>,
    pub(super) in_flight_created: BTreeSet<u64>,
    pub(super) added_children: BTreeMap<(u64, String), u64>,
    pub(super) removed_children: BTreeSet<(u64, String)>,
}

impl Overlay {
    pub(super) fn next_epoch(&mut self) -> u64 {
        self.epoch = self.epoch.saturating_add(1);
        self.epoch
    }

    pub(super) fn op_count(&self) -> usize {
        self.created.len() + self.updated.len() + self.size_override.len() + self.deletes.len()
    }

    pub(super) fn hide_child(&mut self, committed: &View, parent: u64, key: String) {
        self.added_children.remove(&(parent, key.clone()));
        if committed.child_by_key(parent, &key).is_some() {
            self.removed_children.insert((parent, key));
        }
    }

    pub(super) fn show_child(&mut self, parent: u64, key: String, id: u64) {
        self.added_children.insert((parent, key), id);
    }

    pub(super) fn rebuild_child_deltas(&mut self, committed: &View) {
        self.added_children.clear();
        self.removed_children.clear();
        for &id in &self.deleted_set {
            if let Some(old) = committed.nodes.get(&id) {
                self.removed_children
                    .insert((old.parent_id, name_key(&old.name)));
            }
        }
        for (&id, (_, node)) in &self.updated {
            if let Some(old) = committed.nodes.get(&id) {
                self.removed_children
                    .insert((old.parent_id, name_key(&old.name)));
            }
            self.added_children
                .insert((node.parent_id, name_key(&node.name)), id);
        }
        for (&id, (_, node)) in &self.created {
            self.added_children
                .insert((node.parent_id, name_key(&node.name)), id);
        }
    }

    pub(super) fn lookup_child(&self, committed: &View, parent: u64, name: &str) -> Option<u64> {
        let key = name_key(name);
        if let Some(&id) = self.added_children.get(&(parent, key.clone())) {
            return Some(id);
        }
        if self.removed_children.contains(&(parent, key.clone())) {
            return None;
        }
        committed.child_by_key(parent, &key)
    }

    pub(super) fn node<'a>(&'a self, committed: &'a View, id: u64) -> Result<&'a FileEntry> {
        if self.deleted_set.contains(&id) {
            return Err(PoolError::NotFound);
        }
        if let Some((_, node)) = self.created.get(&id) {
            return Ok(node);
        }
        if let Some((_, node)) = self.updated.get(&id) {
            return Ok(node);
        }
        committed.node(id)
    }

    pub(super) fn hidden(&self, committed: &View, id: u64) -> bool {
        if self.deleted_set.contains(&id) {
            return true;
        }
        committed.incoming().is_some_and(|incoming| {
            id == incoming
                || self
                    .node(committed, id)
                    .is_ok_and(|n| n.parent_id == incoming)
        })
    }

    pub(super) fn has_children(&self, committed: &View, id: u64) -> bool {
        if self
            .added_children
            .range((id, String::new())..)
            .next()
            .is_some_and(|((p, _), _)| *p == id)
        {
            return true;
        }
        committed
            .children_of(id)
            .any(|(key, _)| !self.removed_children.contains(&(id, key.to_owned())))
    }

    pub(super) fn lookup(&self, committed: &View, path: &str) -> Result<u64> {
        let mut id = 1;
        for part in path_parts(path)? {
            if id == 1 && super::reserved_import_name(part) {
                return Err(PoolError::NotFound);
            }
            if self.node(committed, id)?.kind != NodeKind::Directory {
                return Err(PoolError::NotADirectory);
            }
            id = self
                .lookup_child(committed, id, part)
                .ok_or(PoolError::NotFound)?;
        }
        Ok(id)
    }

    pub(super) fn target(&self, committed: &View, path: &str) -> Result<(u64, String)> {
        let parts = path_parts(path)?;
        let (name, parents) = parts.split_last().ok_or(PoolError::InvalidPath)?;
        if !valid_name(name) {
            return Err(PoolError::InvalidPath);
        }
        let parent = self.lookup(committed, &parents.join("/"))?;
        if self.node(committed, parent)?.kind != NodeKind::Directory {
            return Err(PoolError::NotADirectory);
        }
        if parent == 1 && super::reserved_import_name(name) {
            return Err(PoolError::InvalidPath);
        }
        Ok((parent, (*name).to_owned()))
    }
}

pub(super) struct OverlaySnapshot {
    pub(super) epoch: u64,
    pub(super) created: BTreeMap<u64, FileEntry>,
    pub(super) updated: BTreeMap<u64, FileEntry>,
    pub(super) size_override: BTreeMap<u64, u64>,
    pub(super) truncate_floor: BTreeMap<u64, u64>,
    pub(super) deferred_sizes: BTreeSet<u64>,
    pub(super) deletes: Vec<u64>,
}

impl OverlaySnapshot {
    pub(super) fn record_node_epochs(&self, nodes: &mut NodeEpochs) {
        for id in self
            .created
            .keys()
            .chain(self.updated.keys())
            .chain(self.size_override.keys())
            .chain(self.truncate_floor.keys())
        {
            if self.deferred_sizes.contains(id) {
                continue;
            }
            let (epoch, truncates) = nodes.entry(*id).or_default();
            *epoch = (*epoch).max(self.epoch);
            *truncates |= self.truncate_floor.contains_key(id);
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.created.is_empty()
            && self.updated.is_empty()
            && self.size_override.is_empty()
            && self.truncate_floor.is_empty()
            && self.deletes.is_empty()
    }
}

impl V5Pool {
    pub(super) fn overlay_pending_for(overlay: &Overlay, committed: &View, target: u64) -> bool {
        let mut current = target;
        let mut hops = 0usize;
        loop {
            if overlay.created.contains_key(&current)
                || overlay.updated.contains_key(&current)
                || overlay.size_override.contains_key(&current)
                || overlay.truncate_floor.contains_key(&current)
                || overlay.deleted_set.contains(&current)
            {
                return true;
            }
            if current <= 1 || hops >= 4096 {
                return false;
            }
            let Ok(node) = overlay.node(committed, current) else {
                return false;
            };
            if node.parent_id == current {
                return false;
            }
            current = node.parent_id;
            hops += 1;
        }
    }

    pub(super) fn take_overlay_snapshot(&self) -> OverlaySnapshot {
        let mut state = self.lock_mutable();
        let epoch = state.overlay.epoch;
        let created: BTreeMap<u64, FileEntry> = state
            .overlay
            .created
            .iter()
            .map(|(&id, (_, n))| (id, n.clone()))
            .collect();
        state
            .overlay
            .in_flight_created
            .extend(created.keys().copied());
        let updated: BTreeMap<u64, FileEntry> = state
            .overlay
            .updated
            .iter()
            .map(|(&id, (_, n))| (id, n.clone()))
            .collect();
        let size_override: BTreeMap<u64, u64> = state
            .overlay
            .size_override
            .iter()
            .map(|(&id, &(_, s))| (id, s))
            .collect();
        let truncate_floor: BTreeMap<u64, u64> = state
            .overlay
            .truncate_floor
            .iter()
            .map(|(&id, &(_, f))| (id, f))
            .collect();
        let deletes = state.overlay.deletes.clone();
        OverlaySnapshot {
            epoch,
            created,
            updated,
            size_override,
            truncate_floor,
            deferred_sizes: BTreeSet::new(),
            deletes,
        }
    }

    pub(super) fn rollback_overlay_snapshot(&self, snap: &OverlaySnapshot) {
        let mut state = self.lock_mutable();
        state.dir_cache.clear();
        for id in snap.created.keys() {
            state.overlay.in_flight_created.remove(id);
            // If deleted while in-flight, it was never committed to USB, so drop from deleted_set!
            if state.overlay.deleted_set.remove(id) {
                state.overlay.deletes.retain(|d| d != id);
            }
        }
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        state.overlay.rebuild_child_deltas(&committed);
    }

    pub(super) fn finish_overlay_snapshot(&self, snap: &OverlaySnapshot) {
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        state.dir_cache.clear();
        for (&id, _) in &snap.created {
            state.overlay.in_flight_created.remove(&id);
            state.staged_local_nodes.remove(&id);
            if let Some(&(ep, _)) = state.overlay.created.get(&id) {
                if ep <= snap.epoch {
                    state.overlay.created.remove(&id);
                } else if let Some((_, newer)) = state.overlay.created.remove(&id) {
                    // Modified concurrently while being created: promote to `updated`.
                    state.overlay.updated.insert(id, (ep, newer));
                }
            }
        }
        for (&id, _) in &snap.updated {
            if state
                .overlay
                .updated
                .get(&id)
                .is_some_and(|&(ep, _)| ep <= snap.epoch)
            {
                state.overlay.updated.remove(&id);
            }
        }
        for (&id, _) in &snap.size_override {
            if state
                .overlay
                .size_override
                .get(&id)
                .is_some_and(|&(ep, _)| ep <= snap.epoch)
            {
                state.overlay.size_override.remove(&id);
            }
        }
        for (&id, _) in &snap.truncate_floor {
            if state
                .overlay
                .truncate_floor
                .get(&id)
                .is_some_and(|&(ep, _)| ep <= snap.epoch)
            {
                state.overlay.truncate_floor.remove(&id);
            }
        }
        if !snap.deletes.is_empty() {
            let committed_dels: BTreeSet<u64> = snap.deletes.iter().copied().collect();
            state
                .overlay
                .deletes
                .retain(|id| !committed_dels.contains(id));
            for id in &committed_dels {
                state.overlay.deleted_set.remove(id);
                state.ram.remove(id);
                state.staged.remove(id);
                state.dirty_bounds.remove(id);
                state.mtime_pins.remove(id);
            }
        }
        state.overlay.rebuild_child_deltas(&committed);
        self.refresh_counters(&state);
        if state.overlay.op_count() == 0 {
            let mut wake = self.wakeup.0.lock().unwrap();
            wake.meta_deadline = None;
            wake.meta_max_deadline = None;
        }
    }

    /// Flushes any pending WriteBack metadata overlay (creates, updates, renames, sizes, deletes)
    /// into ONE batched `commit.v5` record.
    pub(super) fn flush_overlay_with_publisher(
        &self,
        pub_guard: &mut Publisher,
        include_data: bool,
    ) -> Result<bool> {
        if include_data {
            return self.destage_one_batch(pub_guard, None, false, false);
        }
        let snap = self.take_overlay_snapshot();
        if snap.is_empty() {
            return Ok(false);
        }
        let result = self.commit_batch_with_overlay(pub_guard, &snap, Vec::new(), Vec::new());
        match result {
            Ok(()) => Ok(true),
            Err(error) => {
                self.rollback_overlay_snapshot(&snap);
                Err(error)
            }
        }
    }
}
