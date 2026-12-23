use crate::{stats::CompressionStats, DeviceFaultDomainReport, MemberState, PoolMetadata};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    path::PathBuf,
    sync::{Mutex, Weak},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemberSpace {
    pub member_id: u32,
    pub state: MemberState,
    pub root: PathBuf,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub reserved_bytes: u64,
    pub usable_total_bytes: u64,
    pub usable_free_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeSpace {
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
    /// Effective free space before write reservations.
    pub theoretical_free_bytes: u64,
    /// Logical bytes promised to writes that do not yet have a mapping.
    pub reserved_write_bytes: u64,
    /// Physical commitment for undetermined layout (two copies on RAID5).
    pub physical_reserved_write_bytes: u64,
    /// Small-layout capacity before outstanding write commitments.
    pub small_writable_bytes: u64,
    /// Large sequential capacity before outstanding write commitments.
    pub large_writable_bytes: u64,
    /// Additional logical capacity for writes of undetermined layout.
    pub conservative_writable_bytes: u64,
    pub physical_usable_total_bytes: u64,
    pub physical_usable_free_bytes: u64,
    pub reserved_total_bytes: u64,
    pub members: Vec<MemberSpace>,
}

#[derive(Default)]
pub(crate) struct SpaceReservationLedger {
    pub(crate) next_id: u64,
    pub(crate) entries: BTreeMap<u64, SpaceReservation>,
    total_clusters: u64,
    by_file: BTreeMap<u64, BTreeSet<u64>>,
}

pub(crate) struct SpaceReservation {
    pub(crate) file: Option<u64>,
    pub(crate) ranges: Vec<Range<u64>>,
}

impl SpaceReservationLedger {
    pub(crate) fn consume(&mut self, file: u64, written: Range<u64>) {
        let Some(ids) = self.by_file.get(&file) else {
            return;
        };
        for id in ids {
            let entry = self.entries.get_mut(id).unwrap();
            let before = entry.clusters();
            entry.ranges = entry
                .ranges
                .drain(..)
                .flat_map(|range| {
                    let before = range.start..range.end.min(written.start);
                    let after = range.start.max(written.end)..range.end;
                    [before, after]
                        .into_iter()
                        .filter(|range| !range.is_empty())
                })
                .collect();
            self.total_clusters = self
                .total_clusters
                .saturating_sub(before - entry.clusters());
        }
    }

    pub(crate) fn insert(&mut self, id: u64, entry: SpaceReservation) {
        self.remove(id);
        self.total_clusters = self.total_clusters.saturating_add(entry.clusters());
        if let Some(file) = entry.file {
            self.by_file.entry(file).or_default().insert(id);
        }
        self.entries.insert(id, entry);
    }

    pub(crate) fn remove(&mut self, id: u64) {
        if let Some(entry) = self.entries.remove(&id) {
            self.total_clusters = self.total_clusters.saturating_sub(entry.clusters());
            if let Some(file) = entry.file {
                let ids = self.by_file.get_mut(&file).unwrap();
                ids.remove(&id);
                if ids.is_empty() {
                    self.by_file.remove(&file);
                }
            }
        }
    }

    pub(crate) fn total_clusters_except(&self, except: Option<u64>) -> u64 {
        self.total_clusters.saturating_sub(
            except
                .and_then(|id| self.entries.get(&id))
                .map_or(0, SpaceReservation::clusters),
        )
    }
}

impl SpaceReservation {
    fn clusters(&self) -> u64 {
        self.ranges.iter().fold(0u64, |sum, range| {
            sum.saturating_add(range.end - range.start)
        })
    }
}

pub struct SpaceReservationGuard {
    pub(crate) ledger: Weak<Mutex<SpaceReservationLedger>>,
    pub(crate) id: u64,
    pub(crate) logical_bytes: u64,
    pub(crate) physical_bytes: u64,
}

impl SpaceReservationGuard {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }

    /// Physical budget of the rounded claim at creation or replacement.
    pub fn physical_bytes(&self) -> u64 {
        self.physical_bytes
    }

    /// Retire the claim after the caller has committed its write.
    pub fn commit(self) {}

    /// Cancel the claim before writing.
    pub fn release(self) {}
}

impl Drop for SpaceReservationGuard {
    fn drop(&mut self) {
        if let Some(ledger) = self.ledger.upgrade() {
            ledger.lock().unwrap().remove(self.id);
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolInfo {
    pub metadata: PoolMetadata,
    pub members: Vec<MemberSpace>,
    pub device_topology: DeviceFaultDomainReport,
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
    pub small_writable_bytes: u64,
    pub large_writable_bytes: u64,
    pub physical_usable_total_bytes: u64,
    pub physical_usable_free_bytes: u64,
    pub meta_dir: PathBuf,
    pub ssd_meta_bytes: u64,
    pub ssd_stage_bytes: u64,
    pub dirty_write_intent_rows: u64,
    pub logical_usb_bytes: u64,
    pub physical_usb_bytes: u64,
    pub compression: CompressionStats,
    pub reserved_usb_bytes: u64,
}
