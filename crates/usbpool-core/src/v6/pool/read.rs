//! Cluster and file reads, including degraded and mirror recovery.

use super::{snapshot::snapshot_file_path, *};
use crate::v6::degraded::MemberReadError;

pub(super) fn row_lost_ranges(
    conn: &rusqlite::Connection,
    slab: u32,
    row: u8,
    mask: u128,
) -> Result<Vec<crate::LostRange>> {
    let start = u32::from(row) * SLOTS_PER_ROW;
    let end = start + SLOTS_PER_ROW;
    let mut stmt = conn.prepare_cached(
        "SELECT file_id,logical_cluster,cluster_len,slab_slot_start,size
             FROM file_extents JOIN nodes USING (file_id)
             WHERE slab_id=?1 AND slab_slot_start<?3 AND slab_slot_start+cluster_len>?2",
    )?;
    let mut rows = stmt.query(params![slab, start, end])?;
    let mut lost = Vec::new();
    while let Some(run) = rows.next()? {
        let file_id = run.get(0)?;
        let logical: u64 = run.get(1)?;
        let count: u32 = run.get(2)?;
        let slot: u32 = run.get(3)?;
        let size: u64 = run.get(4)?;
        for physical in slot.max(start)..(slot + count).min(end) {
            if mask & (1 << (physical - start)) == 0 {
                continue;
            }
            let offset = (logical + u64::from(physical - slot)) * CLUSTER;
            let len = size.saturating_sub(offset).min(CLUSTER);
            if len != 0 {
                lost.push(crate::LostRange {
                    file_id,
                    path: snapshot_file_path(conn, file_id)?,
                    offset,
                    len,
                    kind: crate::LostRangeKind::Missing,
                });
            }
        }
    }
    Ok(lost)
}

impl State {
    pub(crate) fn row_lost_ranges(
        &self,
        slab: u32,
        row: u8,
        mask: u128,
    ) -> Result<Vec<crate::LostRange>> {
        row_lost_ranges(self.db.connection(), slab, row, mask)
    }

    pub(super) fn locate(&self, file: u64, logical: u64) -> Result<Option<Address>> {
        if let Some(addr) = self.locate_wb(file, logical) {
            return Ok(Some(addr));
        }
        let result = self
            .db
            .connection()
            .query_row(
                "SELECT logical_cluster,cluster_len,slab_id,slab_slot_start,flags FROM file_extents
             WHERE file_id=?1 AND logical_cluster<=?2 ORDER BY logical_cluster DESC LIMIT 1",
                params![file, logical],
                |r| {
                    Ok(ExtentRun {
                        file_id: file,
                        logical_cluster: r.get(0)?,
                        cluster_len: r.get(1)?,
                        slab_id: r.get(2)?,
                        slab_slot_start: r.get(3)?,
                        flags: r.get(4)?,
                    })
                },
            )
            .optional()?;
        Ok(result
            .filter(|r| logical - r.logical_cluster < u64::from(r.cluster_len))
            .map(|r| Address::from_run(r, logical)))
    }

    pub(super) fn cluster(&mut self, file: u64, logical: u64) -> Result<Vec<u8>> {
        let start = logical * CLUSTER;
        let buffered = self.streams.get(file).and_then(|stream| {
            let lo = start.max(stream.offset);
            let hi = (start + CLUSTER).min(stream.offset + stream.bytes.len() as u64);
            (lo < hi).then(|| {
                (
                    (lo - start) as usize,
                    stream.bytes[(lo - stream.offset) as usize..(hi - stream.offset) as usize]
                        .to_vec(),
                )
            })
        });
        if let Some((0, data)) = &buffered {
            if data.len() == CLUSTER_SIZE {
                return Ok(buffered.unwrap().1);
            }
        }
        let mut data = if let Some(data) = self.stage.read_staged_cluster(file, logical)? {
            data
        } else if let Some(addr) = self.locate_wb(file, logical) {
            self.read_address(addr)?
        } else if self.extent_free_files.contains(&file) {
            vec![0; CLUSTER_SIZE]
        } else if let Some(addr) = self.locate(file, logical)? {
            self.read_address(addr)?
        } else {
            vec![0; CLUSTER_SIZE]
        };
        if let Some((offset, buffered)) = buffered {
            data[offset..offset + buffered.len()].copy_from_slice(&buffered);
        }
        Ok(data)
    }

    pub(crate) fn repair_mirror_read(
        &mut self,
        slab: &Slab,
        addr: Address,
        bad: u32,
        data: &[u8],
    ) -> Result<()> {
        if !self.member_row_available(addr.slab, addr.row, bad)? {
            return Ok(());
        }
        self.repair_mirror_clusters(slab, addr.row, &[(addr.slot, data.to_vec())])
    }

    fn repair_mirror_clusters(
        &mut self,
        slab: &Slab,
        row: u8,
        changes: &[(u8, Vec<u8>)],
    ) -> Result<()> {
        if changes.is_empty() || self.read_only || self.redo_in_flight || self.unflushed_rows != 0 {
            return Ok(());
        }
        let writes = super::super::degraded::prepare_mirror_writes(slab, changes)?;
        self.commit_row(
            slab.slab_id,
            row,
            RedoKind::Rmw,
            writes.into(),
            Publish::default(),
        )
    }

    fn read(&mut self, file: u64, offset: u64, output: &mut [u8]) -> Result<usize> {
        if self.pending {
            return Err(PoolError::PoolFaulted(
                "pending Redo must be replayed on reopen".into(),
            ));
        }
        let size = self.require_file(file)?.size;
        let len = size.saturating_sub(offset).min(output.len() as u64) as usize;
        if len == 0 {
            return Ok(0);
        }
        let end = offset + len as u64;
        let first = offset / CLUSTER;
        let last = end.div_ceil(CLUSTER);
        let extents = {
            let mut stmt = self.db.connection().prepare_cached(
                "SELECT logical_cluster,cluster_len,slab_id,slab_slot_start,flags FROM file_extents
                 WHERE file_id=?1 AND logical_cluster>=COALESCE((
                     SELECT max(logical_cluster) FROM file_extents WHERE file_id=?1 AND logical_cluster<=?2
                 ), ?2) AND logical_cluster<?3 ORDER BY logical_cluster",
            )?;
            let rows = stmt.query_map(params![file, first, last], |row| {
                Ok(ExtentRun {
                    file_id: file,
                    logical_cluster: row.get(0)?,
                    cluster_len: row.get(1)?,
                    slab_id: row.get(2)?,
                    slab_slot_start: row.get(3)?,
                    flags: row.get(4)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let output = &mut output[..len];
        output.fill(0);
        let copy_cluster = |output: &mut [u8], logical: u64, data: &[u8]| {
            let start = logical * CLUSTER;
            let lo = start.max(offset);
            let hi = (start + CLUSTER).min(end);
            output[(lo - offset) as usize..(hi - offset) as usize]
                .copy_from_slice(&data[(lo - start) as usize..(hi - start) as usize]);
        };
        let mut extents = extents.into_iter().peekable();
        let mut groups = BTreeMap::<(u32, u8, u32), (u16, Vec<(u64, Address)>)>::new();
        let staged = self.stage.has_file(file);
        let mut stage_overlay = Vec::new();
        for logical in first..last {
            let start = logical * CLUSTER;
            if self.streams.get(file).is_some_and(|stream| {
                stream.offset <= start.max(offset)
                    && stream.offset + stream.bytes.len() as u64 >= (start + CLUSTER).min(end)
            }) {
                continue;
            }
            if staged {
                if let Some(data) = self.stage.read_staged_cluster(file, logical)? {
                    stage_overlay.push((logical, data));
                    continue;
                }
            }
            while extents
                .peek()
                .is_some_and(|run| run.logical_cluster + u64::from(run.cluster_len) <= logical)
            {
                extents.next();
            }
            let addr = self.locate_wb(file, logical).or_else(|| {
                extents
                    .peek()
                    .filter(|run| run.logical_cluster <= logical)
                    .map(|run| Address::from_run(*run, logical))
            });
            if let Some(addr) = addr {
                let slab = &self.slab_cache[&addr.slab];
                let mut member = super::super::degraded::data_member(
                    self.config.raid_mode,
                    slab,
                    addr.row,
                    usize::from(addr.slot),
                );
                if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2
                    && !self.member_row_available(addr.slab, addr.row, member)?
                {
                    member = *slab.members.iter().find(|&&peer| peer != member).unwrap();
                }
                let (mask, targets) = groups.entry((addr.slab, addr.row, member)).or_default();
                *mask |= 1 << (usize::from(addr.slot) % super::super::STRIPE_CLUSTERS);
                targets.push((logical, addr));
            }
        }
        let pending: Vec<_> = groups
            .into_iter()
            .map(|((slab, row, member), (mask, targets))| {
                (
                    mask,
                    targets,
                    self.enqueue_checked_member_row(slab, row, member, mask),
                )
            })
            .collect();
        for (mask, targets, completion) in pending {
            let result = match completion {
                Ok(completion) => self
                    .observe(completion.wait().map(|(bytes, _)| bytes))
                    .map_err(MemberReadError::from),
                Err(error) => Err(error),
            };
            match result {
                Ok(bytes) => {
                    for (logical, addr) in targets {
                        let bit = 1 << (usize::from(addr.slot) % super::super::STRIPE_CLUSTERS);
                        let from = (mask & (bit - 1)).count_ones() as usize * CLUSTER_SIZE;
                        copy_cluster(output, logical, &bytes[from..from + CLUSTER_SIZE]);
                    }
                }
                Err(
                    MemberReadError::Failed(PoolError::MemberIo { .. })
                    | MemberReadError::KnownUnavailable(_),
                ) => {
                    let first = targets[0].1;
                    let slab = self.slab(first.slab)?;
                    if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
                        let inspection = self.inspect_mirror(&slab, first.row, mask)?;
                        if inspection.lost != 0 {
                            let error = PoolError::MemberFailures {
                                member_ids: slab.members,
                                detail: format!(
                                    "slab {}, row {}: no unambiguous mirror data in slots {:#x}",
                                    first.slab, first.row, inspection.lost
                                ),
                            };
                            self.remember(&error);
                            return Err(error);
                        }
                        let mut repair = Vec::new();
                        for (logical, addr) in targets {
                            let from = usize::from(addr.slot) * CLUSTER_SIZE;
                            let bytes = &inspection.image[from..from + CLUSTER_SIZE];
                            copy_cluster(output, logical, bytes);
                            if (inspection.repairs[0] | inspection.repairs[1]) & (1 << addr.slot)
                                != 0
                            {
                                repair.push((addr.slot, bytes.to_vec()));
                            }
                        }
                        self.repair_mirror_clusters(&slab, first.row, &repair)?;
                        continue;
                    }
                    for (logical, addr) in targets {
                        let data = self.read_address(addr)?;
                        copy_cluster(output, logical, &data);
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        for (logical, data) in stage_overlay {
            copy_cluster(output, logical, &data);
        }
        if let Some(stream) = self.streams.get(file) {
            let lo = offset.max(stream.offset);
            let hi = end.min(stream.offset + stream.bytes.len() as u64);
            if lo < hi {
                output[(lo - offset) as usize..(hi - offset) as usize].copy_from_slice(
                    &stream.bytes[(lo - stream.offset) as usize..(hi - stream.offset) as usize],
                );
            }
        }
        Ok(len)
    }
}

impl V6Pool {
    pub fn read_at(&self, file: u64, offset: u64, output: &mut [u8]) -> Result<usize> {
        self.inner.with_file(file, |s| s.read(file, offset, output))
    }
}
