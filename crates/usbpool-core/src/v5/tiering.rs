use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use super::pool::V5Pool;

use crate::FileTier;
use crate::common::model::now_ns;

#[derive(Clone, Copy, Debug)]
pub(super) struct HotFileInfo {
    pub(super) tier: FileTier,
    pub(super) last_write_ns: i64,
    pub(super) size: u64,
}

impl V5Pool {
    pub(super) fn auto_tier_active(&self) -> bool {
        self.manifest.auto_tier.enabled
            && self.is_writeback_cached()
            && self.manifest.max_cache_bytes > 0
    }

    pub(super) fn maintain_tiers(&self) -> Option<Duration> {
        if !self.auto_tier_active() {
            return None;
        }
        let mut state = self.lock_mutable();
        if state.hot_files.is_empty() {
            return None;
        }
        let now = now_ns();
        let cold_ns =
            (self.manifest.auto_tier.cold_after_secs as i128).saturating_mul(1_000_000_000);
        let max_file = self.manifest.auto_tier.max_hot_file_bytes;
        let max_tier = self.manifest.auto_tier.max_hot_tier_bytes;

        let expired: Vec<u64> = state
            .hot_files
            .iter()
            .filter_map(|(&id, info)| {
                let age = (now as i128).saturating_sub(info.last_write_ns as i128);
                if info.size > max_file || age >= cold_ns {
                    Some(id)
                } else {
                    None
                }
            })
            .collect();
        let hot_before = state.hot_files.len();
        for id in expired {
            state.hot_files.remove(&id);
        }

        if state.hot_files.len() != hot_before {
            state.dir_cache.clear();
        }
        let mut total_bytes: u64 = state.hot_files.values().map(|h| h.size).sum();
        if total_bytes > max_tier {
            let mut lru: Vec<(i64, u64, u64)> = state
                .hot_files
                .iter()
                .map(|(&id, info)| (info.last_write_ns, id, info.size))
                .collect();
            lru.sort_unstable();
            for (_, id, size) in lru {
                if total_bytes <= max_tier {
                    break;
                }
                state.hot_files.remove(&id);
                state.dir_cache.clear();
                total_bytes = total_bytes.saturating_sub(size);
            }
        }

        let mut next_wake: Option<Duration> = None;
        for (&id, info) in &state.hot_files {
            if state.ram.contains_key(&id) || state.staged.contains_key(&id) {
                let age = (now as i128).saturating_sub(info.last_write_ns as i128);
                let rem_ns = (cold_ns - age).max(1_000_000) as u64;
                let wait = Duration::from_nanos(rem_ns);
                next_wake = Some(next_wake.map_or(wait, |prev| prev.min(wait)));
            }
        }
        self.hot_files_count.store(state.hot_files.len() as u64, Relaxed);
        self.hot_tier_bytes.store(total_bytes, Relaxed);
        next_wake
    }

    pub(super) fn has_cold_dirty_stripes(&self) -> bool {
        let state = self.lock_mutable();
        if state.ram.is_empty() && state.staged.is_empty() {
            return false;
        }
        state
            .ram
            .keys()
            .chain(state.staged.keys())
            .any(|id| !state.hot_files.contains_key(id))
    }
}
