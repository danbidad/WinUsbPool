use super::{
    allocator::{layout, Slab, SlabKind, SlabLayout, SlabState},
    degraded::{parity, redo_image, xor_into},
    member_spill::RowKey,
    meta_db,
    pool::{Address, ExtentMapping, Publish, State},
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
        if let Some(pending) = self.abandoned_slab_creates.get_mut(&slab.slab_id) {
            // A late create must finish before deletion. Never wait on it with pool state held.
            pending.retain_mut(|job| job.try_wait().is_none());
            if !pending.is_empty() {
                return Ok(false);
            }
            self.abandoned_slab_creates.remove(&slab.slab_id);
        }
        self.checkpoint_released_rows()?;
        if self.wb_slab_busy(slab.slab_id)
            || self
                .large_stream_rows
                .keys()
                .any(|key| key.slab_id == slab.slab_id)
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
        self.invalidate_cu_slab(id);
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
        self.remove_cached_slab(id);
        self.space_reclaim_gen += 1;
        self.compaction_failed_slabs.remove(&id);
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
        if self.compaction_failed_slabs.get(&id) == Some(&self.space_reclaim_gen) {
            return Ok((0, false));
        }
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
        let references: Vec<_> = {
            let columns = self.db.extent_columns();
            let mut stmt = self.db.connection().prepare_cached(&format!(
                "SELECT {columns},file_id FROM file_extents WHERE slab_id=?1
                 ORDER BY CASE WHEN codec<>0 THEN physical_len ELSE 1 END DESC,
                          slab_slot_start"
            ))?;
            let rows = stmt.query_map([id], |r| meta_db::ExtentRun::from_row(r.get(8)?, r))?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let mut allocator = self.allocator()?;
        let mut moves = Vec::new();
        let mut moved_slots = 0;
        'allocate: for run in references {
            let units = if run.is_compressed() {
                1
            } else {
                run.cluster_len
            };
            for offset in 0..units {
                let (cluster_len, physical_len) = if run.is_compressed() {
                    (run.cluster_len, run.physical_len)
                } else {
                    (1, 1)
                };
                let source_slot = run.slab_slot_start + offset;
                let source = Address {
                    slab: id,
                    row: (source_slot / 128) as u8,
                    slot: (source_slot % 128) as u8,
                };
                let destination =
                    match allocator.allocate_clusters(SlabKind::Small, physical_len as usize) {
                        Ok(slot) => Address {
                            slab: slot.slab_id,
                            row: slot.stripe_idx,
                            slot: slot.cluster_mask.trailing_zeros() as u8,
                        },
                        Err(PoolError::OutOfSpace(_)) => break 'allocate,
                        Err(error) => return Err(error),
                    };
                let mapping = ExtentMapping {
                    file_id: run.file_id,
                    logical_cluster: run.logical_cluster + u64::from(offset),
                    address: destination,
                    cluster_len,
                    physical_len,
                    codec: run.codec,
                    compressed_bytes: run.compressed_bytes,
                };
                moved_slots += u64::from(physical_len);
                moves.push((source, mapping));
            }
        }
        // Skip relocation unless all live slots fit elsewhere.
        if moved_slots == live {
            let destination_row =
                |mapping: &ExtentMapping| (mapping.address.slab, mapping.address.row);
            moves.sort_by_key(|(_, mapping)| destination_row(mapping));
            let batch: Vec<_> = moves
                .chunk_by(|a, b| destination_row(&a.1) == destination_row(&b.1))
                .take(8)
                .collect();
            let mut mirror_images = BTreeMap::new();
            if mirrored {
                let mut masks = BTreeMap::<u8, u16>::new();
                for (source, mapping) in batch.iter().flat_map(|group| group.iter()) {
                    let mask = u16::MAX >> (16 - mapping.physical_len);
                    *masks.entry(source.row).or_default() |= mask << source.slot;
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
                let (slab_id, row) = destination_row(&group[0].1);
                let target = self.slab(slab_id)?;
                let mut publish = Publish::default();
                let mut changes = Vec::new();
                for (source, mapping) in group {
                    publish.mappings.push(mapping.clone());
                    for offset in 0..mapping.physical_len as u8 {
                        let source = Address {
                            slot: source.slot + offset,
                            ..*source
                        };
                        let data = if mirrored {
                            let start = usize::from(source.slot) * CLUSTER_SIZE;
                            mirror_images[&source.row][start..start + CLUSTER_SIZE].to_vec()
                        } else {
                            self.read_address(source)?
                        };
                        changes.push((mapping.address.slot + offset, data));
                    }
                }
                let (kind, writes) =
                    self.prepare_row(&target, row, &changes, false, RedoKind::Compaction)?;
                rows.push((target.slab_id, row, kind, writes, publish));
            }
            self.commit_drain_rows(rows)?;
            self.invalidate_cu_slab(id);
            #[cfg(test)]
            super::pool::mirror_crash_hooks::crash("move-published");
            let more = !self.empty(id)?;
            let deleted = u64::from(!more && self.reclaim_slab(&slab)?);
            self.compacted_slabs = self.compacted_slabs.saturating_add(deleted);
            Ok((deleted, more))
        } else {
            self.compaction_failed_slabs
                .insert(id, self.space_reclaim_gen);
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
        if self.writable().is_ok() {
            for &id in &slab.members {
                if self.roots.contains_key(&id) && !self.stale.contains(&id) {
                    self.io.backfill_slab_crcs(id, slab_id)?;
                }
            }
        }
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
