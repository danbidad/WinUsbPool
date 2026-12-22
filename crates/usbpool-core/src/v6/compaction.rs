use super::{
    allocator::{layout, Slab, SlabKind, SlabLayout, SlabState},
    degraded::{parity, redo_image, xor_into},
    member_spill::RowKey,
    meta_db,
    pool::{Address, Publish, State},
    redo::RedoKind,
    CLUSTER_SIZE, SLAB_STRIPES, STRIPE_CLUSTERS, STRIPE_SIZE,
};
use crate::{PoolError, Result};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct V6ScrubReport {
    pub rows_checked: u64,
    pub damaged_rows: u64,
    pub repaired_rows: u64,
    pub unrecoverable_rows: u64,
    pub parity_checked: u64,
    pub parity_corrupt: u64,
    pub parity_repaired: u64,
    pub parity_degraded: u64,
    pub mirror_checked: u64,
    pub mirror_corrupt: u64,
    pub mirror_repaired: u64,
    pub mirror_degraded: u64,
    pub mirror_unrecoverable: u64,
    pub cancelled: bool,
    pub faults: Vec<String>,
}

impl State {
    fn empty(&self, id: u32) -> Result<bool> {
        Ok(!self.db.connection().query_row(
            "SELECT EXISTS(SELECT 1 FROM stripe_alloc WHERE slab_id=?1 AND live_clusters<>0)
                  OR EXISTS(SELECT 1 FROM file_extents WHERE slab_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )?)
    }

    fn reclaim_slab(&mut self, slab: &Slab) -> Result<bool> {
        self.checkpoint_released_rows()?;
        if self.wb_slab_busy(slab.slab_id)
            || !self.empty(slab.slab_id)?
            || slab.members.iter().any(|id| !self.roots.contains_key(id))
        {
            return Ok(false);
        }
        let id = slab.slab_id;
        self.clear_wb_slab_reservations(id)?;
        let state: u8 = self.db.connection().query_row(
            "SELECT state FROM slabs WHERE slab_id=?1",
            [id],
            |r| r.get(0),
        )?;
        if state == 2 {
            return Ok(false);
        }
        if slab.kind == SlabKind::Large && state != 3 {
            let count: usize = self.db.connection().query_row(
                "SELECT count(*) FROM free_rows WHERE slab_id=?1",
                [id],
                |r| r.get(0),
            )?;
            if count != SLAB_STRIPES {
                return Ok(false);
            }
        }
        // A FULL commit excludes this slab from allocation before opening any deletion window.
        if state != 3 {
            self.commit(|tx| {
                tx.execute("UPDATE slabs SET state=3 WHERE slab_id=?1", [id])?;
                tx.execute("DELETE FROM free_rows WHERE slab_id=?1", [id])?;
                Ok(())
            })?;
            self.slab_cache.get_mut(&id).unwrap().state = SlabState::Draining;
            self.invalidate_capacity();
            self.free_rows_fifo.retain(|&(slab, _)| slab != id);
        }
        #[cfg(test)]
        if super::pool::mirror_crash_hooks::at("reclaim-member") {
            let first = self
                .io
                .delete_slab_members(slab.members.iter().copied().take(1), id);
            self.observe_member_results(first)?;
            super::pool::mirror_crash_hooks::crash("reclaim-member");
        }
        let results = self
            .io
            .delete_slab_members(slab.members.iter().copied(), id);
        self.observe_member_results(results)?;
        self.commit(|tx| {
            tx.execute("DELETE FROM write_intent_bitmap WHERE slab_id=?1", [id])?;
            tx.execute("DELETE FROM stripe_alloc WHERE slab_id=?1", [id])?;
            tx.execute("DELETE FROM slabs WHERE slab_id=?1", [id])?;
            Ok(())
        })?;
        self.slab_cache.remove(&id);
        self.invalidate_capacity();
        self.stripe_masks_cache.retain(|&(slab, _), _| slab != id);
        self.disk_free_cache = None;
        Ok(true)
    }

    pub(crate) fn reclaim_empty_large_slabs(&mut self) -> Result<u64> {
        self.writable()?;
        let mut deleted = 0;
        for slab in self
            .slabs()?
            .into_iter()
            .filter(|s| s.kind == SlabKind::Large)
        {
            deleted += u64::from(self.reclaim_slab(&slab)?);
        }
        self.compacted_slabs = self.compacted_slabs.saturating_add(deleted);
        Ok(deleted)
    }

    pub(crate) fn compact_small_slabs(&mut self, threshold: u8) -> Result<u64> {
        let mut deleted = 0;
        for slab in self
            .slabs()?
            .into_iter()
            .rev()
            .filter(|slab| slab.kind == SlabKind::Small)
        {
            loop {
                let (count, more) = self.compact_small_batch(slab.slab_id, threshold)?;
                deleted += count;
                if !more {
                    break;
                }
            }
        }
        Ok(deleted)
    }

    pub(crate) fn compact_small_batch(&mut self, id: u32, threshold: u8) -> Result<(u64, bool)> {
        self.writable()?;
        let Some(slab) = self.slab_cache.get(&id).cloned() else {
            return Ok((0, false));
        };
        self.checkpoint_released_rows()?;
        if self.wb_slab_busy(id) {
            return Ok((0, false));
        }
        let (live, state): (u64,u8) = self.db.connection().query_row(
                "SELECT COALESCE((SELECT sum(live_clusters) FROM stripe_alloc WHERE slab_id=?1),0),state
                 FROM slabs WHERE slab_id=?1",[id],|r| Ok((r.get(0)?,r.get(1)?)),
            )?;
        if state == 2 {
            return Ok((0, false));
        }
        let mirrored = layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2;
        let columns = if mirrored { 1 } else { slab.members.len() };
        let max = (columns * STRIPE_CLUSTERS * SLAB_STRIPES) as u64;
        if live == 0 {
            let deleted = u64::from(self.reclaim_slab(&slab)?);
            self.compacted_slabs = self.compacted_slabs.saturating_add(deleted);
            return Ok((deleted, false));
        }
        if state == 0 && live * 100 >= u64::from(threshold.min(100)) * max {
            return Ok((0, false));
        }
        if state == 0 {
            self.commit(|tx| {
                tx.execute("UPDATE slabs SET state=1 WHERE slab_id=?1", [id])?;
                Ok(())
            })?;
            self.slab_cache.get_mut(&id).unwrap().state = SlabState::Draining;
            self.invalidate_capacity();
        }
        let references: Vec<(u64, u64, u32, u32)> = {
            let mut stmt = self.db.connection().prepare_cached(
                    "SELECT file_id,logical_cluster,cluster_len,slab_slot_start FROM file_extents WHERE slab_id=?1")?;
            let rows =
                stmt.query_map([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let mut allocator = self.allocator()?;
        let mut moves = Vec::new();
        for (file, start, len, slot) in references {
            for i in 0..len {
                let slot = slot + i;
                let source = Address {
                    slab: id,
                    row: (slot / 128) as u8,
                    slot: (slot % 128) as u8,
                };
                match self.allocate_small(&mut allocator, false) {
                    Ok(destination) => {
                        moves.push((file, start + u64::from(i), source, destination))
                    }
                    Err(PoolError::OutOfSpace(_)) => break,
                    Err(error) => return Err(error),
                }
            }
        }
        // Skip relocation unless all live slots fit elsewhere.
        if moves.len() as u64 == live {
            moves.sort_by_key(|(_, _, _, d)| (d.slab, d.row));
            let batch: Vec<_> = moves
                .chunk_by(|a, b| (a.3.slab, a.3.row) == (b.3.slab, b.3.row))
                .take(8)
                .collect();
            let mut mirror_images = BTreeMap::new();
            if mirrored {
                let mut masks = BTreeMap::<u8, u16>::new();
                for &(_, _, source, _) in batch.iter().flat_map(|group| group.iter()) {
                    *masks.entry(source.row).or_default() |= 1 << source.slot;
                }
                for (src_row, mask) in masks {
                    let inspection = self.inspect_mirror(&slab, src_row, mask)?;
                    if inspection.lost != 0 {
                        if state == 0 {
                            self.commit(|tx| {
                                tx.execute("UPDATE slabs SET state=0 WHERE slab_id=?1", [id])?;
                                Ok(())
                            })?;
                            self.slab_cache.get_mut(&id).unwrap().state = SlabState::Active;
                            self.invalidate_capacity();
                        }
                        return Err(PoolError::MemberFailures {
                            member_ids: slab.members,
                            detail: format!(
                                "slab {}, row {}: conflicting or unrecoverable mirror data in slots {:#x}",
                                slab.slab_id, src_row, inspection.lost
                            ),
                        });
                    }
                    mirror_images.insert(src_row, inspection.image);
                }
            }

            let mut rows = Vec::new();
            for group in batch {
                let target = self.slab(group[0].3.slab)?;
                let row = group[0].3.row;
                let mut publish = Publish::default();
                let mut changes = Vec::new();
                for &(file, logical, source, destination) in group {
                    publish.mappings.push((file, logical, destination, 1));
                    let data = if mirrored {
                        let start = usize::from(source.slot) * CLUSTER_SIZE;
                        mirror_images[&source.row][start..start + CLUSTER_SIZE].to_vec()
                    } else {
                        self.read_address(source)?
                    };
                    changes.push((destination.slot, data));
                }
                let (kind, writes) =
                    self.prepare_row(&target, row, &changes, false, RedoKind::Compaction)?;
                rows.push((target.slab_id, row, kind, writes, publish));
            }
            self.commit_drain_rows(rows)?;
            #[cfg(test)]
            super::pool::mirror_crash_hooks::crash("move-published");
            let more = !self.empty(id)?;
            let deleted = u64::from(!more && self.reclaim_slab(&slab)?);
            self.compacted_slabs = self.compacted_slabs.saturating_add(deleted);
            Ok((deleted, more))
        } else {
            self.commit(|tx| {
                tx.execute("UPDATE slabs SET state=0 WHERE slab_id=?1", [id])?;
                Ok(())
            })?;
            self.slab_cache.get_mut(&id).unwrap().state = SlabState::Active;
            self.invalidate_capacity();
            Ok((0, false))
        }
    }

    pub(crate) fn scrub_row(
        &mut self,
        slab_id: u32,
        row: u8,
        repair: bool,
        report: &mut V6ScrubReport,
    ) -> Result<()> {
        if self.scheduler.has_pending_row(RowKey {
            slab_id,
            stripe_idx: row,
        }) {
            return Ok(());
        }
        let live = meta_db::stripe_mask(self.db.connection(), slab_id, row)?.unwrap_or(0);
        if live == 0 {
            return Ok(());
        }
        let slab = self.slab(slab_id)?;
        report.rows_checked += 1;
        if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
            report.mirror_checked += 1;
            let inspection = self.inspect_mirror(&slab, row, live as u16)?;
            let corrupt = inspection.repairs != [0; 2] || inspection.mismatch != 0;
            report.mirror_corrupt += u64::from(corrupt);
            report.mirror_degraded += u64::from(inspection.unavailable);
            report.damaged_rows += u64::from(corrupt || inspection.unavailable);
            if inspection.lost != 0 {
                report.mirror_unrecoverable += 1;
                report.unrecoverable_rows += 1;
                report.faults.push(format!(
                    "slab {slab_id}, row {row}: no unambiguous mirror data in slots {:#x}",
                    inspection.lost
                ));
            }
            let mut repaired = false;
            if repair {
                for (&id, mask) in slab.members.iter().zip(inspection.repairs) {
                    let mask = mask & !inspection.lost;
                    if mask != 0 && self.member_row_available(slab_id, row, id)? {
                        self.commit_mirror_scrub_row(
                            slab_id,
                            row,
                            redo_image(id, mask, &inspection.image),
                        )?;
                        repaired = true;
                    }
                }
            }
            report.repaired_rows += u64::from(repaired);
            report.mirror_repaired += u64::from(repaired);
            return Ok(());
        }
        let parity_member = parity(self.config.raid_mode, &slab, row);
        let protected = parity_member.is_some();
        report.parity_checked += u64::from(protected);
        match self.row_images(&slab, row) {
            Ok(mut rows) => {
                let mut damaged = rows.recovered;
                if let Some(id) = parity_member.filter(|_| damaged.is_none()) {
                    let mut expected = vec![0; STRIPE_SIZE];
                    for (&member, image) in &rows.images {
                        if member != id {
                            xor_into(&mut expected, image);
                        }
                    }
                    if expected != rows.images[&id] {
                        rows.images.insert(id, expected);
                        damaged = Some(id);
                    }
                }
                if let Some(id) = damaged {
                    report.damaged_rows += 1;
                    let online = self.roots.contains_key(&id) && !self.stale.contains(&id);
                    report.parity_degraded += u64::from(protected && !online);
                    let bad_parity = Some(id) == parity_member && online;
                    report.parity_corrupt += u64::from(bad_parity);
                    if repair && online {
                        self.writable()?;
                        self.commit_row(
                            slab_id,
                            row,
                            RedoKind::Rmw,
                            vec![redo_image(id, u16::MAX, &rows.images[&id])],
                            Publish::default(),
                        )?;
                        report.repaired_rows += 1;
                        report.parity_repaired += u64::from(bad_parity);
                    }
                }
            }
            Err(error @ (PoolError::MemberIo { .. } | PoolError::MemberFailures { .. })) => {
                report.damaged_rows += 1;
                report.unrecoverable_rows += 1;
                report.parity_degraded += u64::from(protected);
                report.faults.push(error.to_string());
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }
}
