use std::sync::atomic::Ordering::Relaxed;

use super::pool::{Mutable, V5Pool};
use super::replay::View;
use super::stage;

use crate::{NodeKind, Result};

pub(super) fn compute_logical_bytes(view: &View) -> u64 {
    view.nodes
        .values()
        .filter(|node| node.kind == NodeKind::File && !view.hidden(node.id))
        .fold(0u64, |sum, node| sum.saturating_add(node.size))
}

impl V5Pool {
    pub(super) fn refresh_counters(&self, state: &Mutable) {
        let ram_count: u64 = state.ram.values().map(|m| m.len() as u64).sum();
        let stage_count: u64 = state.staged.values().map(|m| m.len() as u64).sum();
        let mut overlap = 0;
        let mut overlap_bytes = 0;
        let mut ram_bytes = 0;
        let stage_bytes = state.staged.values().flat_map(|rows| rows.iter())
            .map(|(&idx, meta)| stage::valid_len(self.storage.stripe, idx, meta.logical_end) as u64)
            .sum::<u64>();
        for (&file, ram_stripes) in &state.ram {
            for (&idx, row) in ram_stripes {
                ram_bytes += row.data.len() as u64;
                if let Some(meta) = state.staged.get(&file).and_then(|rows| rows.get(&idx)) {
                    overlap += 1;
                    overlap_bytes += row.data.len().min(
                        stage::valid_len(self.storage.stripe, idx, meta.logical_end)
                    ) as u64;
                }
            }
        }
        let unique = ram_count + stage_count - overlap;
        self.ram_dirty_bytes.store(ram_bytes, Relaxed);
        self.stage_dirty_bytes.store(stage_bytes, Relaxed);
        self.unique_local_bytes.store(ram_bytes + stage_bytes - overlap_bytes, Relaxed);
        self.ram_dirty_stripes.store(ram_count, Relaxed);
        self.stage_dirty_stripes.store(stage_count, Relaxed);
        self.unique_local_stripes.store(unique, Relaxed);
        self.hot_files_count
            .store(state.hot_files.len() as u64, Relaxed);
        self.hot_tier_bytes
            .store(state.hot_files.values().map(|h| h.size).sum(), Relaxed);
    }

    pub fn pending_stripes(&self) -> Result<u64> {
        Ok(self.unique_local_stripes.load(Relaxed))
    }

    /// O(1), zero USB I/O, zero SQLite queries, zero publisher lock contention.
    pub fn stats(&self) -> crate::PoolStatsSnapshot {
        let ram_stripes = self.ram_dirty_stripes.load(Relaxed);
        let unique_stripes = self.unique_local_stripes.load(Relaxed);
        let physical = self.storage.publication.physical_bytes();
        let logical = self.logical_usb_bytes.load(Relaxed);
        let last_error = self
            .background_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        crate::PoolStatsSnapshot {
            client_bytes_read: self.client_bytes_read.load(Relaxed),
            client_bytes_written: self.client_bytes_written.load(Relaxed),
            disks: self.storage.publication.disk_stats(),
            logical_usb_bytes: logical,
            destage_committed_bytes: self.destage_committed_bytes.load(Relaxed),
            physical_usb_bytes: physical,
            allocated_usb_bytes: physical,
            pending_dirty_stripes: unique_stripes,
            pending_stage_bytes: self.stage_dirty_bytes.load(Relaxed),
            ram_dirty_bytes: self.ram_dirty_bytes.load(Relaxed),
            ram_dirty_stripes: ram_stripes,
            ram_cache_cap_bytes: self.manifest.ram_cache_bytes,
            pending_drain_bytes: self.unique_local_bytes.load(Relaxed),
            stage_cache_cap_bytes: self.manifest.max_cache_bytes,
            hot_files_count: self.hot_files_count.load(Relaxed),
            hot_tier_bytes: self.hot_tier_bytes.load(Relaxed),
            stats_incomplete: false,
            last_stats_error: last_error,
            ..Default::default()
        }
    }
}
