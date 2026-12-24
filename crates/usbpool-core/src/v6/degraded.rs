use super::{
    allocator::{layout, Slab, SlabLayout},
    crc32c::{nonzero_crc32c, CrcRow},
    member_spill::RowKey,
    meta_db,
    pool::{Address, State},
    redo::{compose_parity, RedoKind, RedoMemberWrite},
    slab_io::Completion,
    CLUSTER_SIZE, STRIPE_CLUSTERS, STRIPE_SIZE,
};
use crate::{MemberOp, PoolError, RaidMode, Result, ResyncReport};
use std::collections::BTreeMap;

pub(crate) fn parity(mode: RaidMode, slab: &Slab, row: u8) -> Option<u32> {
    (layout(mode, slab.kind) == SlabLayout::RotatingParity)
        .then(|| slab.members[usize::from(row) % slab.members.len()])
}

pub(crate) fn data_member(mode: RaidMode, slab: &Slab, row: u8, slot: usize) -> u32 {
    if layout(mode, slab.kind) == SlabLayout::Mirror2 {
        return slab.members[((u64::from(slab.slab_id) + u64::from(row)) % 2) as usize];
    }
    let p = parity(mode, slab, row);
    slab.members
        .iter()
        .copied()
        .filter(|id| Some(*id) != p)
        .nth(slot / STRIPE_CLUSTERS)
        .expect("validated slab address")
}

pub(crate) fn prepare_mirror_writes(
    slab: &Slab,
    changes: &[(u8, Vec<u8>)],
) -> Result<[RedoMemberWrite; 2]> {
    let mut slots = [None; STRIPE_CLUSTERS];
    for (slot, data) in changes {
        let slot = usize::from(*slot);
        if slot >= STRIPE_CLUSTERS || data.len() != CLUSTER_SIZE || slots[slot].is_some() {
            return Err(super::invalid("invalid or duplicate mirror cluster change"));
        }
        slots[slot] = Some(data);
    }
    let mut first = RedoMemberWrite {
        member_id: slab.members[0],
        cluster_mask: 0,
        row_crcs: [0; STRIPE_CLUSTERS],
        data_bytes: Vec::with_capacity(changes.len() * CLUSTER_SIZE),
    };
    for (slot, data) in slots
        .into_iter()
        .enumerate()
        .filter_map(|(slot, data)| data.map(|data| (slot, data)))
    {
        first.cluster_mask |= 1 << slot;
        first.row_crcs[slot] = cluster_crc(data);
        first.data_bytes.extend_from_slice(data);
    }
    let mut second = first.clone();
    second.member_id = slab.members[1];
    Ok([first, second])
}

pub(crate) fn xor_into(dst: &mut [u8], src: &[u8]) {
    let len = dst.len().min(src.len());
    let mut left = dst[..len].chunks_exact_mut(16);
    let mut right = src[..len].chunks_exact(16);
    for (dst, src) in left.by_ref().zip(right.by_ref()) {
        let value = u128::from_ne_bytes(dst.try_into().unwrap())
            ^ u128::from_ne_bytes(src.try_into().unwrap());
        dst.copy_from_slice(&value.to_ne_bytes());
    }
    for (dst, src) in left.into_remainder().iter_mut().zip(right.remainder()) {
        *dst ^= src;
    }
}

fn packed_cluster(mask: u16, cluster: usize) -> std::ops::Range<usize> {
    let start = (mask & ((1 << cluster) - 1)).count_ones() as usize * CLUSTER_SIZE;
    start..start + CLUSTER_SIZE
}

pub(crate) fn cluster_crc(cluster: &[u8]) -> u32 {
    if cluster.iter().any(|&b| b != 0) {
        nonzero_crc32c(cluster)
    } else {
        0
    }
}

pub(crate) fn redo_image(id: u32, mask: u16, image: &[u8]) -> RedoMemberWrite {
    let mut row_crcs = [0; STRIPE_CLUSTERS];
    let mut data_bytes = Vec::with_capacity(mask.count_ones() as usize * CLUSTER_SIZE);
    for (i, cluster) in image.chunks_exact(CLUSTER_SIZE).enumerate() {
        row_crcs[i] = cluster_crc(cluster);
        if mask & (1 << i) != 0 {
            data_bytes.extend_from_slice(cluster);
        }
    }
    RedoMemberWrite {
        member_id: id,
        cluster_mask: mask,
        row_crcs,
        data_bytes,
    }
}

pub(crate) struct RowImages {
    pub images: BTreeMap<u32, Vec<u8>>,
    pub recovered: Option<u32>,
}

pub(crate) struct MirrorInspection {
    pub image: Vec<u8>,
    pub repairs: [u16; 2],
    pub unavailable: bool,
    pub lost: u16,
    pub mismatch: u16,
}

#[derive(Clone, Copy)]
pub(crate) enum RowPreparation {
    Read,
    FreshZero,
    Full,
}

#[derive(Debug)]
pub(crate) enum MemberReadError {
    KnownUnavailable(u32),
    Failed(PoolError),
}

impl From<PoolError> for MemberReadError {
    fn from(error: PoolError) -> Self {
        Self::Failed(error)
    }
}

impl From<MemberReadError> for PoolError {
    fn from(error: MemberReadError) -> Self {
        match error {
            MemberReadError::KnownUnavailable(id) => PoolError::MissingMembers {
                member_ids: vec![id],
            },
            MemberReadError::Failed(error) => error,
        }
    }
}

pub(crate) type MemberReadResult<T> = std::result::Result<T, MemberReadError>;

pub(crate) struct PendingRowImages(Vec<(u32, MemberReadResult<MemberRead>)>);

impl PendingRowImages {
    pub(crate) fn wait(self) -> Vec<(u32, MemberReadResult<Vec<u8>>)> {
        self.0
            .into_iter()
            .map(|(id, read)| {
                (
                    id,
                    read.and_then(|read| read.wait().map(|(bytes, _)| bytes).map_err(Into::into)),
                )
            })
            .collect()
    }
}

pub(crate) struct MemberRead {
    mask: u16,
    usb: Option<(u16, Completion<(Vec<u8>, CrcRow)>)>,
    overlay: Option<(u16, Vec<u8>, CrcRow)>,
}

impl MemberRead {
    pub(crate) fn wait(self) -> Result<(Vec<u8>, CrcRow)> {
        let Some((usb_mask, usb)) = self.usb else {
            return Ok(self
                .overlay
                .map_or((Vec::new(), [0; STRIPE_CLUSTERS]), |(_, bytes, crcs)| {
                    (bytes, crcs)
                }));
        };
        let (usb, mut crcs) = usb.wait()?;
        let Some((overlay_mask, overlay, overlay_crcs)) = self.overlay else {
            return Ok((usb, crcs));
        };
        let mut data = Vec::with_capacity(self.mask.count_ones() as usize * CLUSTER_SIZE);
        for slot in 0..STRIPE_CLUSTERS {
            let bit = 1 << slot;
            if overlay_mask & bit != 0 {
                data.extend_from_slice(&overlay[packed_cluster(overlay_mask, slot)]);
                crcs[slot] = overlay_crcs[slot];
            } else if usb_mask & bit != 0 {
                data.extend_from_slice(&usb[packed_cluster(usb_mask, slot)]);
            }
        }
        Ok((data, crcs))
    }
}

impl State {
    pub(crate) fn inspect_mirror(
        &mut self,
        slab: &Slab,
        row: u8,
        mask: u16,
    ) -> Result<MirrorInspection> {
        let mut result = MirrorInspection {
            image: vec![0; STRIPE_SIZE],
            repairs: [0; 2],
            unavailable: false,
            lost: 0,
            mismatch: 0,
        };
        let mut available = [false; 2];
        let mut full = [None, None];
        for (i, &id) in slab.members.iter().enumerate() {
            available[i] = self.member_row_available(slab.slab_id, row, id)?;
            if available[i] {
                match self.checked_member_row(slab.slab_id, row, id, mask) {
                    Ok(data) => full[i] = Some(data),
                    Err(
                        MemberReadError::Failed(PoolError::MemberIo { .. })
                        | MemberReadError::KnownUnavailable(_),
                    ) => {
                        available[i] = self.member_row_available(slab.slab_id, row, id)?;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        result.unavailable = available.contains(&false);
        for slot in 0..STRIPE_CLUSTERS {
            let bit = 1 << slot;
            if mask & bit == 0 {
                continue;
            }
            let mut data = [None, None];
            for (i, &id) in slab.members.iter().enumerate() {
                if let Some(full) = &full[i] {
                    data[i] = Some(full[packed_cluster(mask, slot)].to_vec());
                } else if available[i] {
                    match self.checked_member_row(slab.slab_id, row, id, bit) {
                        Ok(bytes) => data[i] = Some(bytes),
                        Err(
                            MemberReadError::Failed(PoolError::MemberIo { .. })
                            | MemberReadError::KnownUnavailable(_),
                        ) => result.repairs[i] |= bit,
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            match (&data[0], &data[1]) {
                (Some(a), Some(b)) if a != b => {
                    result.lost |= bit;
                    result.mismatch |= bit;
                }
                (Some(data), _) | (_, Some(data)) => {
                    result.image[slot * CLUSTER_SIZE..(slot + 1) * CLUSTER_SIZE]
                        .copy_from_slice(data);
                }
                (None, None) => result.lost |= bit,
            }
        }
        Ok(result)
    }

    pub(crate) fn member_row_available(&self, slab: u32, row: u8, id: u32) -> Result<bool> {
        if self.scheduler.has_member_row(
            id,
            RowKey {
                slab_id: slab,
                stripe_idx: row,
            },
        ) {
            return Ok(true);
        }
        self.usb_row_available(slab, row, id)
    }

    fn usb_row_available(&self, slab: u32, row: u8, id: u32) -> Result<bool> {
        let dirty = self
            .db
            .connection()
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM write_intent_bitmap
             WHERE slab_id=?1 AND stripe_idx=?2 AND member_id=?3)",
            )?
            .query_row(rusqlite::params![slab, row, id], |r| r.get::<_, bool>(0))?;
        let mirror = layout(self.config.raid_mode, self.slab(slab)?.kind) == SlabLayout::Mirror2;
        Ok(self.roots.contains_key(&id) && !dirty && !(mirror && self.stale.contains(&id)))
    }

    pub(crate) fn checked_member_row(
        &mut self,
        slab: u32,
        row: u8,
        id: u32,
        mask: u16,
    ) -> MemberReadResult<Vec<u8>> {
        let pending = self.enqueue_checked_member_row(slab, row, id, mask)?;
        self.observe(pending.wait().map(|(bytes, _)| bytes))
            .map_err(Into::into)
    }

    pub(crate) fn enqueue_checked_member_row(
        &mut self,
        slab: u32,
        row: u8,
        id: u32,
        mask: u16,
    ) -> MemberReadResult<MemberRead> {
        self.enqueue_member_read(slab, row, id, mask, false)
    }

    fn enqueue_member_read(
        &mut self,
        slab: u32,
        row: u8,
        id: u32,
        mask: u16,
        verify_rebuild: bool,
    ) -> MemberReadResult<MemberRead> {
        if verify_rebuild {
            return Ok(Self::enqueue_rebuild_member_read(
                &self.io, slab, row, id, mask,
            )?);
        }
        let key = RowKey {
            slab_id: slab,
            stripe_idx: row,
        };
        let overlay = self.scheduler.read_pending_overlay(id, key, mask)?;
        let missing = mask & !overlay.as_ref().map_or(0, |(covered, _, _)| *covered);
        let usb = if missing == 0 {
            None
        } else {
            self.wait_inflight_target(slab, row)?;
            let available = if overlay.is_some() {
                self.roots.contains_key(&id) && !self.scheduler.is_stale(id)
            } else {
                self.usb_row_available(slab, row, id)?
            };
            if !available {
                return Err(MemberReadError::KnownUnavailable(id));
            }
            Some((
                missing,
                self.io
                    .enqueue_read_clusters_with_crcs(id, slab, row, missing)?,
            ))
        };
        Ok(MemberRead { mask, usb, overlay })
    }

    pub(crate) fn enqueue_rebuild_member_read(
        io: &super::slab_io::SlabIoRuntime,
        slab: u32,
        row: u8,
        id: u32,
        mask: u16,
    ) -> Result<MemberRead> {
        Ok(MemberRead {
            mask,
            usb: Some((
                mask,
                io.enqueue_read_clusters_with_crcs(id, slab, row, mask)?,
            )),
            overlay: None,
        })
    }

    pub(crate) fn row_images(&mut self, slab: &Slab, row: u8) -> Result<RowImages> {
        self.row_images_excluding(slab, row, None)
    }

    pub(crate) fn row_images_excluding(
        &mut self,
        slab: &Slab,
        row: u8,
        exclude: Option<u32>,
    ) -> Result<RowImages> {
        let pending = self.enqueue_row_images_excluding(slab, row, exclude)?;
        self.finish_row_images(slab, row, exclude, pending.wait())
    }

    pub(crate) fn enqueue_row_images_excluding(
        &mut self,
        slab: &Slab,
        row: u8,
        exclude: Option<u32>,
    ) -> Result<PendingRowImages> {
        self.wait_inflight_target(slab.slab_id, row)?;
        let pending = slab
            .members
            .iter()
            .copied()
            .filter(|id| Some(*id) != exclude)
            .map(|id| {
                (
                    id,
                    self.enqueue_checked_member_row(slab.slab_id, row, id, u16::MAX),
                )
            })
            .collect();
        Ok(PendingRowImages(pending))
    }

    pub(crate) fn finish_row_images(
        &mut self,
        slab: &Slab,
        row: u8,
        exclude: Option<u32>,
        reads: Vec<(u32, MemberReadResult<Vec<u8>>)>,
    ) -> Result<RowImages> {
        let mut images = BTreeMap::new();
        let mut known_unavailable = Vec::new();
        let mut io_failures = Vec::new();
        known_unavailable.extend(exclude);
        for (id, result) in reads {
            match result {
                Ok(data) => {
                    images.insert(id, data);
                }
                Err(MemberReadError::KnownUnavailable(id)) => known_unavailable.push(id),
                Err(MemberReadError::Failed(error @ PoolError::MemberIo { .. })) => {
                    self.record_member_io(&error);
                    io_failures.push((id, error));
                }
                Err(error) => return Err(error.into()),
            }
        }
        let mirror =
            exclude.is_some() && layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2;
        let allowed = usize::from(mirror || parity(self.config.raid_mode, slab, row).is_some());
        if known_unavailable.len() + io_failures.len() > allowed {
            let error = PoolError::MemberFailures {
                member_ids: known_unavailable
                    .iter()
                    .copied()
                    .chain(io_failures.iter().map(|(id, _)| *id))
                    .collect(),
                detail: known_unavailable
                    .iter()
                    .map(|id| format!("member {id} is offline or awaiting resynchronization"))
                    .chain(io_failures.iter().map(|(_, error)| error.to_string()))
                    .collect::<Vec<_>>()
                    .join(" / "),
            };
            self.remember(&error);
            return Err(error);
        }
        let recovered = known_unavailable
            .pop()
            .or_else(|| io_failures.pop().map(|(id, _)| id));
        if let Some(id) = recovered {
            let mut rebuilt = vec![0; STRIPE_SIZE];
            for image in images.values() {
                xor_into(&mut rebuilt, image);
            }
            images.insert(id, rebuilt);
        }
        Ok(RowImages { images, recovered })
    }

    pub(crate) fn read_address(&mut self, addr: Address) -> Result<Vec<u8>> {
        let slab = self.slab(addr.slab)?;
        let id = data_member(
            self.config.raid_mode,
            &slab,
            addr.row,
            usize::from(addr.slot),
        );
        let cluster = usize::from(addr.slot) % STRIPE_CLUSTERS;
        if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
            let other = *slab.members.iter().find(|&&peer| peer != id).unwrap();
            let mut failed = None;
            for member in [id, other] {
                if !self.member_row_available(addr.slab, addr.row, member)? {
                    continue;
                }
                match self.checked_member_row(addr.slab, addr.row, member, 1 << cluster) {
                    Ok(data) => {
                        if let Some(bad) = failed {
                            self.repair_mirror_read(&slab, addr, bad, &data)?;
                        }
                        return Ok(data);
                    }
                    Err(
                        MemberReadError::Failed(PoolError::MemberIo { .. })
                        | MemberReadError::KnownUnavailable(_),
                    ) => failed = Some(member),
                    Err(error) => return Err(error.into()),
                }
            }
            let error = PoolError::MemberFailures {
                member_ids: slab.members,
                detail: format!(
                    "no valid mirror copy for slab {}, row {}, cluster {cluster}",
                    addr.slab, addr.row
                ),
            };
            self.remember(&error);
            return Err(error);
        }
        match self.checked_member_row(addr.slab, addr.row, id, 1 << cluster) {
            Ok(data) => Ok(data),
            Err(
                error @ (MemberReadError::Failed(PoolError::MemberIo { .. })
                | MemberReadError::KnownUnavailable(_)),
            ) if self.config.raid_mode == RaidMode::Raid5 => {
                let error = PoolError::from(error);
                let mut restored = vec![0; CLUSTER_SIZE];
                for survivor in slab.members.into_iter().filter(|&member| member != id) {
                    match self.checked_member_row(addr.slab, addr.row, survivor, 1 << cluster) {
                        Ok(bytes) => xor_into(&mut restored, &bytes),
                        Err(
                            second @ (MemberReadError::Failed(PoolError::MemberIo { .. })
                            | MemberReadError::KnownUnavailable(_)),
                        ) => {
                            let second = PoolError::from(second);
                            let failure = PoolError::MemberFailures {
                                member_ids: vec![id, survivor],
                                detail: format!("{error} / {second}"),
                            };
                            self.remember(&failure);
                            return Err(failure);
                        }
                        Err(second) => return Err(second.into()),
                    }
                }
                Ok(restored)
            }
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) fn prepare_row(
        &mut self,
        slab: &Slab,
        row: u8,
        changes: &[(u8, Vec<u8>)],
        full: bool,
        kind: RedoKind,
    ) -> Result<(RedoKind, Vec<RedoMemberWrite>)> {
        let preparation = if full {
            RowPreparation::Full
        } else {
            RowPreparation::Read
        };
        self.prepare_row_with(slab, row, changes, preparation, kind)
    }

    fn selective_row_writes(
        &mut self,
        slab: &Slab,
        row: u8,
        changes: &[(u8, Vec<u8>)],
    ) -> Result<Option<Vec<RedoMemberWrite>>> {
        self.wait_inflight_target(slab.slab_id, row)?;
        if slab
            .members
            .iter()
            .any(|id| !self.roots.contains_key(id) || self.stale.contains(id))
        {
            return Ok(None);
        }
        let dirty: bool = self.db.connection().prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2)",
        )?.query_row(rusqlite::params![slab.slab_id, row], |r| r.get(0))?;
        if dirty {
            return Ok(None);
        }
        let parity = parity(self.config.raid_mode, slab, row);
        let mut masks = BTreeMap::<u32, u16>::new();
        let mut parity_mask = 0;
        for &(slot, _) in changes {
            let id = data_member(self.config.raid_mode, slab, row, usize::from(slot));
            let bit = 1 << (usize::from(slot) % STRIPE_CLUSTERS);
            *masks.entry(id).or_default() |= bit;
            parity_mask |= bit;
        }
        if let Some(id) = parity {
            masks.insert(id, parity_mask);
        }
        let pending: Vec<_> = masks
            .into_iter()
            .map(|(id, mask)| {
                (
                    id,
                    mask,
                    self.enqueue_checked_member_row(slab.slab_id, row, id, mask),
                )
            })
            .collect();
        let mut writes = BTreeMap::new();
        let mut failed = false;
        for (id, mask, completion) in pending {
            match completion.and_then(|read| self.observe(read.wait()).map_err(Into::into)) {
                Ok((data_bytes, row_crcs)) => {
                    writes.insert(
                        id,
                        RedoMemberWrite {
                            member_id: id,
                            cluster_mask: mask,
                            data_bytes,
                            row_crcs,
                        },
                    );
                }
                Err(
                    MemberReadError::Failed(PoolError::MemberIo { .. })
                    | MemberReadError::KnownUnavailable(_),
                ) => failed = true,
                Err(error) => return Err(error.into()),
            }
        }
        if failed {
            return Ok(None);
        }

        let mut parity_write = parity.and_then(|id| writes.remove(&id));
        for (slot, data) in changes {
            let cluster = usize::from(*slot) % STRIPE_CLUSTERS;
            let id = data_member(self.config.raid_mode, slab, row, usize::from(*slot));
            let write = writes.get_mut(&id).unwrap();
            let old = &mut write.data_bytes[packed_cluster(write.cluster_mask, cluster)];
            if let Some(parity) = &mut parity_write {
                let target = &mut parity.data_bytes[packed_cluster(parity.cluster_mask, cluster)];
                xor_into(target, old);
                xor_into(target, data);
                parity.row_crcs[cluster] = cluster_crc(target);
            }
            old.copy_from_slice(data);
            write.row_crcs[cluster] = cluster_crc(data);
        }
        if let Some(parity) = parity_write {
            writes.insert(parity.member_id, parity);
        }
        Ok(Some(writes.into_values().collect()))
    }

    pub(crate) fn prepare_row_with(
        &mut self,
        slab: &Slab,
        row: u8,
        changes: &[(u8, Vec<u8>)],
        preparation: RowPreparation,
        kind: RedoKind,
    ) -> Result<(RedoKind, Vec<RedoMemberWrite>)> {
        if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
            return Ok((kind, prepare_mirror_writes(slab, changes)?.into()));
        }
        if matches!(preparation, RowPreparation::Read) {
            if let Some(writes) = self.selective_row_writes(slab, row, changes)? {
                return Ok((kind, writes));
            }
        }
        let p = parity(self.config.raid_mode, slab, row);
        let RowImages {
            mut images,
            recovered,
        } = if matches!(preparation, RowPreparation::Read) {
            self.row_images(slab, row)?
        } else {
            RowImages {
                images: slab
                    .members
                    .iter()
                    .map(|&id| (id, vec![0; STRIPE_SIZE]))
                    .collect(),
                recovered: None,
            }
        };
        let mut masks = BTreeMap::<u32, u16>::new();
        let mut delta = vec![0; STRIPE_SIZE];
        let mut parity_mask = 0;
        for (slot, data) in changes {
            let cluster = usize::from(*slot) % STRIPE_CLUSTERS;
            let id = data_member(self.config.raid_mode, slab, row, usize::from(*slot));
            let range = cluster * CLUSTER_SIZE..(cluster + 1) * CLUSTER_SIZE;
            let old = &mut images.get_mut(&id).unwrap()[range.clone()];
            xor_into(&mut delta[range.clone()], old);
            xor_into(&mut delta[range], data);
            old.copy_from_slice(data);
            *masks.entry(id).or_default() |= 1 << cluster;
            parity_mask |= 1 << cluster;
        }
        if let Some(id) = p {
            images.insert(id, compose_parity(&images[&id], &delta)?);
            masks.insert(id, parity_mask);
        }
        if let Some(id) = recovered {
            // Rewrite all reconstructed bytes, including previously damaged CRC entries.
            masks.insert(id, u16::MAX);
        }
        if matches!(preparation, RowPreparation::Full) {
            masks.extend(slab.members.iter().map(|&id| (id, u16::MAX)));
        }
        let degraded = recovered.is_some_and(|id| {
            Some(id) != p && (!self.roots.contains_key(&id) || self.stale.contains(&id))
        });
        let kind = if degraded && kind == RedoKind::Rmw {
            RedoKind::DegradedReconstruct
        } else {
            kind
        };
        Ok((
            kind,
            masks
                .into_iter()
                .map(|(id, mask)| redo_image(id, mask, &images[&id]))
                .collect(),
        ))
    }

    pub(crate) fn synchronize_member(&mut self, id: u32) -> Result<ResyncReport> {
        self.synchronize_member_rows(id, |_| true)
    }

    pub(crate) fn synchronize_member_rows(
        &mut self,
        id: u32,
        selected: impl Fn((u32, u8)) -> bool,
    ) -> Result<ResyncReport> {
        self.writable()?;
        self.check_recovery_evidence()?;
        if !self.roots.contains_key(&id) {
            return Err(self.member_failure(id, MemberOp::Write, "member is offline".to_owned()));
        }
        let replacement = meta_db::pending_rebuilds(self.db.connection())?
            .iter()
            .any(|&(member, _)| member == id);
        let mut report = ResyncReport::default();
        let mut failures = BTreeMap::new();
        if replacement {
            for slab in self
                .slabs()?
                .iter()
                .filter(|slab| slab.members.contains(&id))
            {
                let result = self.io.ensure_slab(id, slab.slab_id);
                if let Err(error) = self.observe(result) {
                    failures.insert(slab.slab_id, error.to_string());
                    report.faults.push(error.to_string());
                }
            }
        }
        let dirt = meta_db::write_intents(self.db.connection(), id)?;
        for (slab_id, row) in dirt {
            if !selected((slab_id, row))
                || self.scheduler.has_pending_row(RowKey {
                    slab_id,
                    stripe_idx: row,
                })
            {
                continue;
            }
            let slab = self.slab(slab_id)?;
            let live = self
                .stripe_masks_cache
                .get(&(slab_id, row))
                .copied()
                .unwrap_or(0);
            if failures.contains_key(&slab_id) {
                report.failed_rows += 1;
                continue;
            }
            if live == 0 && self.wb_reservation(slab_id, row) {
                continue;
            }
            let mirror = layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2;
            let image = if mirror {
                let inspection = self.inspect_mirror(&slab, row, u16::MAX)?;
                let lost = u128::from(inspection.lost) & live;
                if lost != 0 {
                    report.failed_rows += 1;
                    report.faults.push(format!(
                        "slab {slab_id}, row {row}: no valid mirror source for slots {lost:#x}"
                    ));
                    report
                        .lost_ranges
                        .extend(self.row_lost_ranges(slab_id, row, lost)?);
                    continue;
                }
                inspection.image
            } else {
                match self.row_images_excluding(&slab, row, Some(id)) {
                    Ok(mut images) => images.images.remove(&id).unwrap(),
                    Err(
                        error @ (PoolError::MemberIo { .. } | PoolError::MemberFailures { .. }),
                    ) => {
                        report.failed_rows += 1;
                        report.faults.push(error.to_string());
                        report
                            .lost_ranges
                            .extend(self.row_lost_ranges(slab_id, row, live)?);
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            };
            let priority = super::slab_io::IoPriority::Meta;
            let write = redo_image(id, u16::MAX, &image);
            let result = if mirror {
                self.io
                    .enqueue_mirror_patch(slab_id, row, priority, write, true)
                    .and_then(Completion::wait)
            } else {
                self.io
                    .apply_redo(slab_id, row, priority, write)
                    .and_then(|()| self.io.flush_member(id))
            };
            let verified = self.observe(result).and_then(|()| {
                let result = self
                    .enqueue_member_read(slab_id, row, id, u16::MAX, true)
                    .map_err(PoolError::from)
                    .and_then(MemberRead::wait)
                    .map(|(bytes, _)| bytes);
                self.observe(result)
            });
            match verified {
                Ok(bytes) if bytes == image => {
                    self.commit(|tx| meta_db::set_write_intent(tx, slab_id, row, id, false))?;
                    self.wb_member_recovered(slab_id, row, id);
                    report.completed_rows += 1;
                    #[cfg(test)]
                    if replacement {
                        super::pool::mirror_crash_hooks::crash("replacement-row");
                    }
                }
                Ok(_) => {
                    report.failed_rows += 1;
                    report.faults.push(format!(
                        "member {id}, slab {slab_id}, row {row}: recovery verification mismatch"
                    ));
                }
                Err(error) => {
                    report.failed_rows += 1;
                    report.faults.push(error.to_string());
                }
            }
        }
        report.remaining_dirty_rows =
            meta_db::write_intents(self.db.connection(), id)?.len() as u64;
        if report.remaining_dirty_rows == 0 && failures.is_empty() {
            match self.finish_member_recovery(id) {
                Ok(()) => report.complete = true,
                Err(error) => {
                    self.stale.insert(id);
                    self.invalidate_capacity();
                    report.faults.push(error.to_string());
                }
            }
        }
        Ok(report)
    }
}
