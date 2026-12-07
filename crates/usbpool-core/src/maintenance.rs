use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use crate::error::member_io;
use crate::io::{rename_durable, shard_path, DiskBackend, FsDiskBackend};
use crate::layout::{DiskReadOp, DiskWriteOp};
use crate::meta::{remove_if_present, MetaStore, SmallPackRecord, StripeExtent};
use crate::placement::CapacityPlacement;
use crate::pool::{
    active_free, canonicalize, compaction_plan, hold_manifest, lock_pool, preflight_init,
    prepare_root, read_manifest, recover_usb, resolve_roots, shard_len, space, validate_extents,
    write_manifest, LockedPool, MemberRoot, MemberSpace, VolumeSpace,
    MANIFEST_NAME, MANIFEST_TEMP,
};
use crate::shard_frame::{self, STRIPE_HEADER_LEN};
use crate::stage::StripeKey;
use crate::{MemberState, PoolEngine, PoolError, RaidMode, Result};

const BATCH_SIZE: usize = 16;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransferProgress {
    pub moved_stripes: u64,
    pub total_stripes: u64,
    pub moved_bytes: u64,
    pub total_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MemberTarget {
    Id(u32),
    Path(PathBuf),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RemoveSummary {
    pub removed_member_id: u32,
    pub moved_stripes: u64,
    pub moved_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RebalanceSummary {
    pub moved_stripes: u64,
    pub moved_bytes: u64,
    pub compacted_shards: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransferReport {
    pub moved_stripes: u64,
    pub moved_bytes: u64,
    pub removed_member_id: Option<u32>,
    pub compacted_shards: u64,
}

/// Evacuate a member offline, honoring cancellation at committed batch boundaries.
pub fn remove_member_cancellable<F>(
    meta_dir: &Path,
    member_roots: &[PathBuf],
    target: MemberTarget,
    cancel: &AtomicBool,
    on_progress: F,
) -> Result<TransferReport>
where
    F: FnMut(TransferProgress),
{
    PoolEngine::remove_member_cancellable(meta_dir, member_roots, target, cancel, on_progress)
}

/// Redistribute extents offline, honoring cancellation at committed batch boundaries.
pub fn rebalance_cancellable<F>(
    meta_dir: &Path,
    member_roots: &[PathBuf],
    cancel: &AtomicBool,
    on_progress: F,
) -> Result<TransferReport>
where
    F: FnMut(TransferProgress),
{
    PoolEngine::rebalance_cancellable(meta_dir, member_roots, cancel, on_progress)
}

#[derive(Clone, Copy)]
struct Move {
    key: StripeKey,
    source: StripeExtent,
    destination: usize,
}

struct PackMove {
    source: SmallPackRecord,
    destination: u32,
}

impl PoolEngine {
    /// Register a member without moving existing extents. The pool must be offline.
    pub fn add_member(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        new_disk: &Path,
        force: bool,
    ) -> Result<u32> {
        let mut pool = lock_pool(existing_roots, Some(meta_dir))?;
        // Inspect the nearest existing ancestor before creating the candidate directory.
        let absolute = std::path::absolute(new_disk)?;
        for ancestor in absolute.ancestors().filter(|path| path.exists()).take(1) {
            let resolved = canonicalize(ancestor)?;
            let prospective = resolved.join(absolute.strip_prefix(ancestor).unwrap());
            check_new_root(&pool, &prospective)?;
        }
        let root = resolve_roots(&[absolute], true)?.remove(0);
        check_new_root(&pool, &root)?;
        pool.meta.durable_maintenance()?;
        let id = pool.meta.next_member_id()?;
        let mut manifest = pool.manifest.clone();
        manifest.member_id = id;
        // A durable add intent prevents a different path from publishing the same ID
        // if power is lost between writing the manifest and committing registration.
        let intent = pool.meta.pending_add()?;
        if let Some((pending_id, path)) = &intent {
            if *pending_id != id || path != &root {
                return Err(PoolError::InvalidConfig(format!(
                    "resume adding member {pending_id} at {}",
                    path.display()
                )));
            }
        } else {
            preflight_init(&root, force)?;
            prepare_root(&root, force)?;
            pool.meta.begin_add(id, &root)?;
        }
        let manifest_path = root.join(MANIFEST_NAME);
        if manifest_path.try_exists()? {
            if read_manifest(fs::File::open(manifest_path)?)? != manifest {
                return Err(PoolError::MemberMismatch(
                    "pending member manifest changed".into(),
                ));
            }
        } else {
            let temporary = root.join(MANIFEST_TEMP);
            match fs::symlink_metadata(&temporary) {
                Ok(info) => {
                    // A resumed registration may have written its manifest before
                    // the rename. Preserve any artifact that cannot be verified.
                    let conflict = || {
                        PoolError::InvalidPoolState(format!(
                            "unverified pending member manifest at {}",
                            temporary.display()
                        ))
                    };
                    if intent.is_none() || !info.is_file() {
                        return Err(conflict());
                    }
                    let lock = hold_manifest(&temporary)?;
                    if read_manifest(&lock).map_err(|_| conflict())? != manifest {
                        return Err(conflict());
                    }
                    lock.sync_all()?;
                    drop(lock);
                    rename_durable(&temporary, &manifest_path, false)?;
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    if intent.is_some() {
                        preflight_init(&root, force)?;
                    }
                    write_manifest(&root, &manifest)?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        let new_lock = hold_manifest(&root.join(MANIFEST_NAME))?;
        if read_manifest(&new_lock)? != manifest {
            return Err(PoolError::MemberMismatch(
                "new member manifest changed".into(),
            ));
        }
        pool.meta.register_member(id)?;
        Ok(id)
    }

    /// Evacuate a member while the pool is offline. A retry continues from
    /// the last committed batch; progress counts the remaining work for that call.
    pub fn remove_member(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<RemoveSummary> {
        Self::remove_with_space(
            meta_dir,
            member_roots,
            target,
            &AtomicBool::new(false),
            on_progress,
            space,
        )
    }

    /// A cancelled evacuation can resume with the same target and member paths.
    pub fn remove_member_cancellable<F>(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        cancel: &AtomicBool,
        on_progress: F,
    ) -> Result<TransferReport>
    where
        F: FnMut(TransferProgress),
    {
        let summary =
            Self::remove_with_space(meta_dir, member_roots, target, cancel, on_progress, space)?;
        Ok(TransferReport {
            moved_stripes: summary.moved_stripes,
            moved_bytes: summary.moved_bytes,
            removed_member_id: Some(summary.removed_member_id),
            ..Default::default()
        })
    }

    fn remove_with_space(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        cancel: &AtomicBool,
        mut on_progress: impl FnMut(TransferProgress),
        measure: impl FnOnce(&[MemberRoot], u8, RaidMode, u64) -> Result<VolumeSpace>,
    ) -> Result<RemoveSummary> {
        check_cancel(cancel)?;
        let target = match target {
            MemberTarget::Id(id) => MemberTarget::Id(id),
            MemberTarget::Path(path) => MemberTarget::Path(canonicalize(&path)?),
        };
        let matches_target = |id: u32, root: &Path| match &target {
            MemberTarget::Id(target) => id == *target,
            MemberTarget::Path(target) => root == target,
        };
        if let Some((id, root)) = MetaStore::inspect_retirements(meta_dir)?
            .into_iter()
            .find(|(id, root)| matches_target(*id, root))
        {
            let remaining: Vec<_> = member_roots
                .iter()
                .filter(|path| !canonicalize(path).is_ok_and(|path| path == root))
                .cloned()
                .collect();
            let pool = lock_pool(&remaining, Some(meta_dir))?;
            check_cancel(cancel)?;
            pool.meta.durable_maintenance()?;
            if pool.meta.retirements()?.contains(&(id, root.clone())) {
                cleanup_retired(&pool, id, &root)?;
            }
            return Ok(RemoveSummary {
                removed_member_id: id,
                ..Default::default()
            });
        }
        let mut pool = lock_pool(member_roots, Some(meta_dir))?;
        check_cancel(cancel)?;
        let index = pool
            .members
            .iter()
            .position(|(id, root, _)| matches_target(*id, root))
            .ok_or_else(|| PoolError::MemberMismatch("target member is not registered".into()))?;
        let (target_id, target_root, _) = pool.members[index].clone();
        let remaining: Vec<_> = pool
            .members
            .iter()
            .filter(|(id, _, state)| *id != target_id && *state == MemberState::Active)
            .cloned()
            .collect();
        if remaining.is_empty() {
            return Err(PoolError::InvalidConfig(
                "cannot remove the last active member".into(),
            ));
        }
        let backend = maintenance_backend(&mut pool)?;
        let volume = measure(
            &remaining,
            pool.manifest.reserve_percent,
            pool.manifest.raid_mode,
            pool.manifest.stripe_size as u64,
        )?;
        let mut placement =
            CapacityPlacement::new(pool.manifest.stripe_size, &active_free(&volume));
        let extents: Vec<_> = pool.meta.all_extents()
            .filter(|(_, e)| e.disk_idx == target_id as usize)
            .collect();
        let packs = pool.meta.packs_on_member(target_id)?;
        let progress_bytes = extents.iter().map(|(_, extent)| extent.stored_len as u64)
            .chain(packs.iter().map(|pack| pack.physical_len())).sum();
        let mut progress = TransferProgress {
            total_stripes: extents.len() as u64,
            total_bytes: progress_bytes,
            ..Default::default()
        };
        let required_bytes = extents.iter().map(|(_, extent)| move_frame_len(*extent))
            .chain(packs.iter().map(|pack| pack.physical_len())).sum::<u64>();
        if required_bytes > volume.physical_usable_free_bytes {
            return Err(PoolError::OutOfSpace(format!(
                "need at least {required_bytes} bytes to evacuate member {target_id}, {} usable bytes available",
                volume.physical_usable_free_bytes
            )));
        }
        // Plan all moves before changing membership or writing to a destination.
        let mut plan = Vec::new();
        let mut overhead = MoveOverhead::default();
        for (key, source) in extents {
            let frame_len = move_frame_len(source);
            let extras = overhead.for_stripe(
                &pool, key.0, source, remaining.iter().map(|(id, _, _)| *id as usize),
            )?;
            let destination = placement.place_excluding_with_overhead(
                frame_len, None, &[], |disk| extras.get(&(disk as usize)).copied().unwrap_or(0),
            )? as usize;
            overhead.assigned(key.0, source, destination);
            plan.push(Move { key, source, destination });
        }
        let pack_plan = packs
            .into_iter()
            .map(|source| {
                let destination = placement.place(source.physical_len())?;
                Ok(PackMove {
                    source,
                    destination,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        check_cancel(cancel)?;
        pool.meta.mark_removing(target_id)?;
        execute_moves(
            &mut pool,
            &backend,
            &plan,
            false,
            &mut progress,
            &mut on_progress,
            cancel,
        )?;
        execute_pack_moves(
            &mut pool.meta,
            &backend,
            &pack_plan,
            &mut progress,
            &mut on_progress,
            cancel,
        )?;
        check_cancel(cancel)?;
        pool.meta.forget_member(target_id, &target_root)?;
        pool.meta.sync()?;
        backend.shutdown()?;
        // Hold the remaining members while completing the detached member's cleanup.
        pool.members.remove(index);
        drop(pool.locks.remove(index));
        cleanup_retired(&pool, target_id, &target_root)?;
        Ok(RemoveSummary {
            removed_member_id: target_id,
            moved_stripes: progress.moved_stripes,
            moved_bytes: progress.moved_bytes,
        })
    }

    /// Redistribute stored extents and reclaim source shards while the pool is offline.
    pub fn rebalance(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<RebalanceSummary> {
        Self::rebalance_inner(meta_dir, member_roots, &AtomicBool::new(false), on_progress)
    }

    /// A cancelled rebalance keeps relocated stripes and resumes pending reclamation on retry.
    pub fn rebalance_cancellable<F>(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        cancel: &AtomicBool,
        on_progress: F,
    ) -> Result<TransferReport>
    where
        F: FnMut(TransferProgress),
    {
        let summary = Self::rebalance_inner(meta_dir, member_roots, cancel, on_progress)?;
        Ok(TransferReport {
            moved_stripes: summary.moved_stripes,
            moved_bytes: summary.moved_bytes,
            compacted_shards: summary.compacted_shards,
            ..Default::default()
        })
    }

    fn rebalance_inner(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        cancel: &AtomicBool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<RebalanceSummary> {
        check_cancel(cancel)?;
        let mut pool = lock_pool(member_roots, Some(meta_dir))?;
        check_cancel(cancel)?;
        let backend = maintenance_backend(&mut pool)?;
        let recovered = reclaim_sources(&mut pool, &backend, cancel)?;
        let volume = space(
            &pool.members,
            pool.manifest.reserve_percent,
            pool.manifest.raid_mode,
            pool.manifest.stripe_size as u64,
        )?;
        let mut summary =
            rebalance_with_space(&mut pool, &backend, &volume.members, cancel, on_progress)?;
        summary.compacted_shards += recovered;
        Ok(summary)
    }
}

fn check_cancel(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    Ok(())
}

fn cleanup_retired(pool: &LockedPool, id: u32, root: &Path) -> Result<()> {
    check_new_root(pool, root)?;
    let path = root.join(MANIFEST_NAME);
    match hold_manifest(&path) {
        Ok(lock) => {
            let mut expected = pool.manifest.clone();
            expected.member_id = id;
            if read_manifest(&lock)? != expected {
                return Err(PoolError::MemberMismatch(format!(
                    "retired member {id} manifest changed"
                )));
            }
            for directory in ["data", "packs", "meta_backups"] {
                match fs::remove_dir_all(root.join(directory)) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            drop(lock);
            remove_if_present(&path)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    pool.meta.finish_retirement(id)
}

fn check_new_root(pool: &LockedPool, path: &Path) -> Result<()> {
    let overlaps = |other: &Path| path.starts_with(other) || other.starts_with(path);
    if overlaps(&pool.meta_dir) || pool.members.iter().any(|(_, root, _)| overlaps(root)) {
        return Err(PoolError::InvalidConfig(
            "new member overlaps a member or metadata directory".into(),
        ));
    }
    Ok(())
}

fn maintenance_backend(pool: &mut LockedPool) -> Result<FsDiskBackend> {
    if pool.manifest.raid_mode == crate::RaidMode::Raid5
        || pool.meta.all_small_packs()?.iter().any(|pack| pack.replica_disk_idx.is_some())
    {
        return Err(PoolError::InvalidPoolState(
            "member relocation requires a pool without parity or replicated packs".into(),
        ));
    }
    pool.meta.durable_maintenance()?;
    let backend = FsDiskBackend::with_members(&pool.members, Arc::default())?;
    validate_extents(&pool.meta, pool.manifest.stripe_size, backend.member_ids())?;
    recover_usb(&mut pool.meta, &backend)?;
    Ok(backend)
}

fn rebalance_with_space(
    pool: &mut LockedPool,
    backend: &FsDiskBackend,
    space: &[MemberSpace],
    cancel: &AtomicBool,
    mut on_progress: impl FnMut(TransferProgress),
) -> Result<RebalanceSummary> {
    check_cancel(cancel)?;
    let active: Vec<_> = space
        .iter()
        .filter(|m| m.state == MemberState::Active)
        .collect();
    let total: u128 = active
        .iter()
        .map(|m| u128::from(m.usable_total_bytes))
        .sum();
    if active.len() < 2 || total == 0 {
        return Ok(RebalanceSummary::default());
    }
    let used: u128 = active.iter().map(|m| u128::from(used_bytes(m))).sum();
    let target_ratio = used as f64 / total as f64;
    let min_excess = 4 * pool.manifest.stripe_size as u64;
    let mut sources = BTreeMap::new();
    let mut receivers = BTreeMap::new();
    for member in active.into_iter().filter(|m| m.usable_total_bytes != 0) {
        let used = used_bytes(member);
        let ratio = used as f64 / member.usable_total_bytes as f64;
        let target = (target_ratio * member.usable_total_bytes as f64) as u64;
        let excess = used.saturating_sub(target);
        let id = member.member_id as usize;
        if ratio - target_ratio > 0.05 && excess >= min_excess {
            sources.insert(id, excess);
        } else if ratio < target_ratio {
            receivers.insert(id, (member.usable_free_bytes, target.saturating_sub(used)));
        }
    }
    let mut plan = Vec::new();
    let mut overhead = MoveOverhead::default();
    for (key, source) in pool.meta.all_extents() {
        let len = move_frame_len(source);
        let Some(budget) = sources
            .get_mut(&source.disk_idx)
            .filter(|budget| len <= **budget && len != 0)
        else {
            continue;
        };
        let extras = overhead.for_stripe(pool, key.0, source, receivers.keys().copied())?;
        let cost = |id| len + extras.get(&id).copied().unwrap_or(0);
        let destination = receivers
            .iter_mut()
            .filter(|(id, (free, deficit))| cost(**id) <= *free && len <= *deficit)
            .max_by_key(|(id, (free, _))| (*free, std::cmp::Reverse(**id)));
        if let Some((&destination, (free, deficit))) = destination {
            *budget -= len;
            *free -= cost(destination);
            *deficit = deficit.saturating_sub(cost(destination));
            overhead.assigned(key.0, source, destination);
            plan.push(Move {
                key,
                source,
                destination,
            });
        }
    }
    let mut pack_plan = Vec::new();
    for source in pool.meta.all_small_packs()? {
        let len = source.physical_len();
        let Some(budget) = sources
            .get_mut(&(source.disk_idx as usize))
            .filter(|budget| len <= **budget)
        else {
            continue;
        };
        if let Some((&destination, (free, deficit))) = receivers
            .iter_mut()
            .filter(|(_, (free, deficit))| len <= *free && len <= *deficit)
            .max_by_key(|(id, (free, _))| (*free, std::cmp::Reverse(**id)))
        {
            *budget -= len;
            *free -= len;
            *deficit -= len;
            pack_plan.push(PackMove {
                source,
                destination: destination as u32,
            });
        }
    }
    let mut progress = TransferProgress {
        total_stripes: plan.len() as u64,
        total_bytes: plan
            .iter()
            .map(|m| m.source.stored_len as u64)
            .chain(pack_plan.iter().map(|m| m.source.physical_len()))
            .sum(),
        ..Default::default()
    };
    execute_moves(
        pool,
        backend,
        &plan,
        true,
        &mut progress,
        &mut on_progress,
        cancel,
    )?;
    execute_pack_moves(
        &mut pool.meta,
        backend,
        &pack_plan,
        &mut progress,
        &mut on_progress,
        cancel,
    )?;
    let compacted_shards = reclaim_sources(pool, backend, cancel)?;
    Ok(RebalanceSummary {
        moved_stripes: progress.moved_stripes,
        moved_bytes: progress.moved_bytes,
        compacted_shards,
    })
}

fn used_bytes(m: &MemberSpace) -> u64 {
    m.usable_total_bytes.saturating_sub(m.usable_free_bytes)
}

fn move_frame_len(source: StripeExtent) -> u64 {
    if source.stored_len == 0 { 0 } else { (source.stored_len + STRIPE_HEADER_LEN) as u64 }
}

#[derive(Default)]
struct MoveOverhead {
    hints: BTreeMap<(u64, usize), u64>,
    has_shard: BTreeMap<(u64, usize), bool>,
}

impl MoveOverhead {
    fn for_stripe(
        &mut self,
        pool: &LockedPool,
        file: u64,
        source: StripeExtent,
        destinations: impl Iterator<Item = usize>,
    ) -> Result<BTreeMap<usize, u64>> {
        let mut extras = BTreeMap::new();
        if source.stored_len == 0 {
            return Ok(extras);
        }
        let root = |disk| &pool.members.iter().find(|(id, _, _)| *id as usize == disk).unwrap().1;
        let hint = match self.hints.entry((file, source.disk_idx)) {
            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::btree_map::Entry::Vacant(entry) => *entry.insert(
                fs::File::open(shard_path(root(source.disk_idx), file))
                    .and_then(|mut shard| shard_frame::read_hint(&mut shard, file))
                    .map_err(|err| member_io(source.disk_idx, err))?.len() as u64,
            ),
        };
        if hint != 0 {
            for disk in destinations {
                let present = match self.has_shard.entry((file, disk)) {
                    std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                    std::collections::btree_map::Entry::Vacant(entry) =>
                        *entry.insert(shard_len(root(disk), file, disk)? != 0),
                };
                if !present {
                    extras.insert(disk, hint);
                }
            }
        }
        Ok(extras)
    }

    fn assigned(&mut self, file: u64, source: StripeExtent, disk: usize) {
        if source.stored_len != 0 {
            self.has_shard.insert((file, disk), true);
        }
    }
}

fn execute_moves(
    pool: &mut LockedPool,
    backend: &FsDiskBackend,
    plan: &[Move],
    reclaim: bool,
    progress: &mut TransferProgress,
    on_progress: &mut impl FnMut(TransferProgress),
    cancel: &AtomicBool,
) -> Result<()> {
    for batch in plan.chunks(BATCH_SIZE) {
        check_cancel(cancel)?;
        let mut ends = BTreeMap::new();
        let mut extents = Vec::with_capacity(batch.len());
        let mut writes = BTreeMap::<u64, Vec<DiskWriteOp>>::new();
        let mut data = Vec::new();
        let mut stale = BTreeSet::new();
        let mut framed = Vec::new();
        for &Move {
            key: (file, stripe),
            source,
            destination,
        } in batch
        {
            let mut extent = StripeExtent {
                disk_idx: destination,
                ..source
            };
            if source.stored_len != 0 {
                let offset = match ends.entry((file, destination)) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let index = backend.member_ids().binary_search(&destination).unwrap();
                        entry.insert(shard_len(&pool.members[index].1, file, destination)?)
                    }
                };
                let index = backend.member_ids().binary_search(&source.disk_idx).unwrap();
                let (header_len, hint) = (|| -> std::io::Result<_> {
                    let mut shard = fs::File::open(shard_path(&pool.members[index].1, file))?;
                    let header_len = shard_frame::read_extent_header(&mut shard, file, stripe, source)?
                        .map_or(0, |header| header.len());
                    let hint = if *offset == 0 && header_len != 0 {
                        shard_frame::read_hint(&mut shard, file)?
                    } else {
                        Vec::new()
                    };
                    Ok((header_len, hint))
                })().map_err(|error| member_io(source.disk_idx, error))?;
                let start = data.len();
                data.extend_from_slice(&hint);
                let frame_start = data.len();
                let frame_len = header_len + source.stored_len;
                data.resize(frame_start + frame_len, 0);
                let read = DiskReadOp {
                    disk_idx: source.disk_idx,
                    shard_offset: source.disk_offset - header_len as u64,
                    buf_offset: frame_start,
                    len: frame_len,
                };
                let required = source.disk_offset + source.stored_len as u64;
                backend
                    .dispatch_extent_reads(
                        file,
                        &[read],
                        data.len(),
                        &BTreeMap::from([(source.disk_idx, required)]),
                    )?
                    .read_into(&mut data)?;
                if header_len != 0 {
                    let payload_start = frame_start + header_len;
                    shard_frame::verify_payload(&data[frame_start..payload_start], &data[payload_start..])
                        .map_err(|error| member_io(source.disk_idx, error))?;
                    framed.push(frame_start..payload_start);
                }
                extent.disk_offset = *offset + (hint.len() + header_len) as u64;
                let len = hint.len() + frame_len;
                writes.entry(file).or_default().push(DiskWriteOp {
                    disk_idx: destination,
                    shard_offset: *offset,
                    buf_offset: start,
                    len,
                });
                *offset += len as u64;
                if reclaim {
                    stale.insert((file, source.disk_idx));
                }
            }
            extents.push(((file, stripe), extent));
        }
        let bytes = batch.iter().map(|movement| movement.source.stored_len as u64).sum::<u64>();
        if !framed.is_empty() {
            let first = pool.meta.allocate_write_gens(framed.len())?;
            for (index, header) in framed.into_iter().enumerate() {
                shard_frame::set_header_write_gen(&mut data[header], first + index as u64);
            }
        }
        if !ends.is_empty() {
            pool.meta
                .begin_relocation(&ends.into_keys().collect::<Vec<_>>())?;
            backend.write_batch(
                writes.iter().map(|(&file, ops)| (file, ops.as_slice())),
                Arc::new(data),
            )?;
            backend.flush_all()?;
        }
        pool.meta
            .commit_relocation(&extents, &stale.into_iter().collect::<Vec<_>>())?;
        progress.moved_stripes += batch.len() as u64;
        progress.moved_bytes += bytes;
        on_progress(*progress);
        check_cancel(cancel)?;
    }
    Ok(())
}

fn execute_pack_moves(
    meta: &mut MetaStore,
    backend: &FsDiskBackend,
    plan: &[PackMove],
    progress: &mut TransferProgress,
    on_progress: &mut impl FnMut(TransferProgress),
    cancel: &AtomicBool,
) -> Result<()> {
    for movement in plan {
        check_cancel(cancel)?;
        let pack = movement.source;
        let data = backend.read_pack(pack.disk_idx, pack.pack_id)?;
        if data.len() as u64 != pack.physical_len() {
            return Err(PoolError::InvalidPoolState(format!(
                "truncated pack {}",
                pack.pack_id
            )));
        }
        backend.write_pack(movement.destination, pack.pack_id, Arc::new(data))?;
        // The durable index update journals the old location for recovery.
        meta.update_pack_disk(pack.pack_id, movement.destination)?;
        backend.delete_pack(pack.disk_idx, pack.pack_id)?;
        meta.finish_pack_cleanup(pack.pack_id)?;
        progress.moved_bytes += pack.physical_len();
        on_progress(*progress);
    }
    check_cancel(cancel)
}

fn reclaim_sources(
    pool: &mut LockedPool,
    backend: &FsDiskBackend,
    cancel: &AtomicBool,
) -> Result<u64> {
    check_cancel(cancel)?;
    let mut count = 0;
    for (file, disk) in pool.meta.reclaims()? {
        check_cancel(cancel)?;
        if !backend.is_writable(disk) {
            continue;
        }
        let live = pool.meta.live_disk_bytes(file, disk);
        let index = backend.member_ids().binary_search(&disk).unwrap();
        if shard_len(&pool.members[index].1, file, disk)? > live {
            if live == 0 {
                backend.delete_shard(file, disk)?;
            } else {
                let before: Vec<_> = pool
                    .meta
                    .extents(file)
                    .filter(|(_, e)| e.disk_idx == disk && e.stored_len != 0)
                    .collect();
                let mut gens = pool.meta.allocate_write_gens(before.len())?..;
                let plan = compaction_plan(&pool.members[index].1, file, disk, before, |_, _| gens.next())?;
                pool.meta.begin_compaction(file, disk)?;
                backend.prepare_compact(file, disk, plan.ranges, Arc::new(AtomicBool::new(false)))?;
                pool.meta.prepare_compaction(file, disk, &plan.extents, &[])?;
                backend.install_compact(file, disk, plan.len)?;
                pool.meta.clear_compaction(file, disk)?;
            }
            count += 1;
        }
        pool.meta.clear_reclaim(file, disk)?;
        check_cancel(cancel)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool::volume_from_members;
    use crate::{PoolInitOptions, PoolOpenOptions};

    const STRIPE: usize = 4096;

    fn init(path: &Path, count: usize) -> (PathBuf, Vec<PathBuf>) {
        let roots: Vec<_> = (0..count)
            .map(|i| path.join(format!("member{i}")))
            .collect();
        let meta = path.join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        (meta, roots)
    }

    #[test]
    fn add_member_preserves_an_unverified_pending_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, roots) = init(dir.path(), 1);
        let root = dir.path().join("new");
        fs::create_dir_all(root.join("data")).unwrap();
        let root = canonicalize(&root).unwrap();
        let pool = lock_pool(&roots, Some(&meta)).unwrap();
        let id = pool.meta.next_member_id().unwrap();
        pool.meta.begin_add(id, &root).unwrap();
        let mut manifest = pool.manifest.clone();
        manifest.member_id = id;
        drop(pool);

        let temporary = root.join(MANIFEST_TEMP);
        let contents = b"unowned data";
        fs::write(&temporary, contents).unwrap();
        assert!(matches!(
            PoolEngine::add_member(&meta, &roots, &root, true),
            Err(PoolError::InvalidPoolState(message))
                if message.contains(&*temporary.to_string_lossy())
        ));
        assert_eq!(fs::read(&temporary).unwrap(), contents);

        fs::write(&temporary, serde_json::to_vec(&manifest).unwrap()).unwrap();
        assert_eq!(PoolEngine::add_member(&meta, &roots, &root, true).unwrap(), id);
        assert!(!temporary.exists());
        assert!(root.join(MANIFEST_NAME).is_file());
    }

    fn capacity(id: u32, root: &Path, total: u64, used: u64) -> MemberSpace {
        MemberSpace {
            member_id: id,
            state: MemberState::Active,
            root: root.to_owned(),
            total_bytes: total,
            free_bytes: total - used,
            reserved_bytes: 0,
            usable_total_bytes: total,
            usable_free_bytes: total - used,
        }
    }

    fn write(pool: &PoolEngine, name: &str, bytes: &[u8]) -> u64 {
        let id = pool.create_file(name, 0).unwrap().id;
        pool.write_at(id, 0, bytes).unwrap();
        id
    }

    fn read(pool: &PoolEngine, id: u64, expected: &[u8]) {
        let mut result = vec![0; expected.len()];
        assert_eq!(pool.read_at(id, 0, &mut result).unwrap(), result.len());
        assert_eq!(result, expected);
    }

    #[test]
    fn rebalance_moves_packs_and_reclaims_the_source() {
        let dir = tempfile::tempdir().unwrap();
        let (meta_dir, roots) = init(dir.path(), 2);
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
        let bytes = vec![0x55; STRIPE / 2];
        let id = write(&pool, "small", &bytes);
        let db = rusqlite::Connection::open(meta_dir.join("meta.db")).unwrap();
        db.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
        let start = std::time::Instant::now();
        let (pack_id, source, len) = loop {
            match db.query_row(
                "SELECT pack_id, disk_idx, stored_len FROM small_packs",
                [],
                |row| {
                    Ok((
                        row.get::<_, u64>(0)?,
                        row.get::<_, u32>(1)?,
                        row.get::<_, u64>(2)?,
                    ))
                },
            ) {
                Ok(pack) => break pack,
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    assert!(start.elapsed() < std::time::Duration::from_secs(10));
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(err) => panic!("{err}"),
            }
        };
        drop(db);
        pool.shutdown_with_mode(false).unwrap();
        let mut locked = lock_pool(&roots, Some(&meta_dir)).unwrap();
        let backend = maintenance_backend(&mut locked).unwrap();
        let destination = 1 - source;
        let space = [
            capacity(
                source,
                &roots[source as usize],
                100 * STRIPE as u64,
                90 * STRIPE as u64,
            ),
            capacity(
                destination,
                &roots[destination as usize],
                100 * STRIPE as u64,
                0,
            ),
        ];
        let report = rebalance_with_space(
            &mut locked,
            &backend,
            &space,
            &AtomicBool::new(false),
            |_| {},
        )
        .unwrap();
        assert_eq!(report.moved_bytes, len + crate::pack::HEADER_LEN as u64);
        assert_eq!(
            locked.meta.small_pack(pack_id).unwrap().disk_idx,
            destination
        );
        assert!(!crate::pack::pack_path(&roots[source as usize], pack_id).exists());
        backend.shutdown().unwrap();
        drop(locked);
        let pool = PoolEngine::open(&roots).unwrap();
        read(&pool, id, &bytes);
        pool.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn rebalance_reclaims_real_shards_using_heterogeneous_capacity_measurements() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, mut roots) = init(dir.path(), 2);
        let pool = PoolEngine::open(&roots).unwrap();
        let mut seed = 4021u64;
        let random: Vec<_> = (0..40 * STRIPE)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        let files = [
            ("compressed", vec![7; 80 * STRIPE]),
            ("random", random),
            ("zero", vec![0; 12 * STRIPE]),
        ]
        .map(|(name, data)| (write(&pool, name, &data), data));
        pool.shutdown().unwrap();
        let new = dir.path().join("new");
        assert_eq!(
            PoolEngine::add_member(&meta, &roots, &new, false).unwrap(),
            2
        );
        roots.push(new);

        // The test directories share a host volume. Supply distinct member
        // capacities while reading, moving and syncing actual shard files.
        let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
        let backend = maintenance_backend(&mut offline).unwrap();
        let bytes_per_member = |meta: &MetaStore, id: usize| {
            meta.all_extents()
                .filter(|(_, e)| e.disk_idx == id)
                .map(|(_, e)| e.stored_len as u64)
                .sum::<u64>()
        };
        let original = [
            bytes_per_member(&offline.meta, 0),
            bytes_per_member(&offline.meta, 1),
        ];
        let initial_extents: BTreeMap<_, _> = offline.meta.all_extents().collect();
        let volume = volume_from_members(vec![
            capacity(0, &roots[0], 180_000, original[0]),
            capacity(1, &roots[1], 160_000, original[1]),
            capacity(2, &roots[2], 600_000, 0),
        ]);
        assert_eq!(volume.effective_total_bytes, 940_000);
        assert_eq!(
            volume.effective_free_bytes,
            940_000 - original.iter().sum::<u64>()
        );
        let mut completed = TransferProgress::default();
        let cancel = AtomicBool::new(false);
        let result = rebalance_with_space(&mut offline, &backend, &volume.members, &cancel, |p| {
            completed = p;
            cancel.store(true, Ordering::Release);
        });
        assert!(matches!(result, Err(PoolError::Cancelled)));
        assert_eq!(completed.moved_stripes, BATCH_SIZE as u64);
        assert!(completed.total_stripes > completed.moved_stripes);
        let after_cancel: BTreeMap<_, _> = offline.meta.all_extents().collect();
        let cancel_delta = initial_extents
            .iter()
            .filter_map(|(key, before)| {
                after_cancel
                    .get(key)
                    .filter(|after| after.disk_idx != before.disk_idx)
                    .map(|_| before.stored_len as u64)
            })
            .sum::<u64>();
        assert_eq!(cancel_delta, completed.moved_bytes);
        drop(backend);
        drop(offline);

        cancel.store(false, Ordering::Release);
        let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
        let backend = maintenance_backend(&mut offline).unwrap();
        let reclaimed = reclaim_sources(&mut offline, &backend, &cancel).unwrap();
        let before_retry: BTreeMap<_, _> = offline.meta.all_extents().collect();
        let members: Vec<_> = [180_000, 160_000, 600_000]
            .into_iter()
            .enumerate()
            .map(|(id, total)| {
                capacity(
                    id as u32,
                    &roots[id],
                    total,
                    bytes_per_member(&offline.meta, id),
                )
            })
            .collect();
        let mut progress = TransferProgress::default();
        let summary = rebalance_with_space(&mut offline, &backend, &members, &cancel, |p| {
            progress = p;
        })
        .unwrap();
        assert!(summary.moved_stripes > 0 && reclaimed + summary.compacted_shards > 0);
        assert_eq!(progress.moved_stripes, progress.total_stripes);
        assert_eq!(progress.moved_bytes, progress.total_bytes);
        assert_eq!(summary.moved_bytes, progress.moved_bytes);
        let after_retry: BTreeMap<_, _> = offline.meta.all_extents().collect();
        let retry_delta = before_retry
            .iter()
            .filter_map(|(key, before)| {
                after_retry
                    .get(key)
                    .filter(|after| after.disk_idx != before.disk_idx)
                    .map(|_| before.stored_len as u64)
            })
            .sum::<u64>();
        assert_eq!(retry_delta, summary.moved_bytes);
        let moved_bytes = completed.moved_bytes + summary.moved_bytes;
        let moved: Vec<_> = offline
            .meta
            .all_extents()
            .filter(|(_, e)| e.disk_idx == 2)
            .collect();
        assert!(moved.iter().any(|((file, _), _)| *file == files[0].0));
        assert!(moved.iter().any(|((file, _), _)| *file == files[1].0));
        assert!(moved.iter().all(|(_, e)| e.stored_len > 0));
        for (disk, root) in roots.iter().enumerate() {
            for (file, _) in &files {
                let path = shard_path(root, *file);
                let physical = fs::metadata(&path).map_or(0, |m| m.len());
                assert_eq!(physical, offline.meta.shard_end(*file, disk));
                if physical != 0 {
                    let scan = shard_frame::scan_shard_file(&path, *file).unwrap();
                    assert_eq!(scan.skipped_corrupt, 0);
                    assert!(scan.hint.is_some());
                    assert_eq!(
                        scan.stripes.iter().map(|stripe| u64::from(stripe.stored_len)).sum::<u64>(),
                        offline.meta.live_disk_bytes(*file, disk),
                    );
                }
            }
        }
        assert!(moved_bytes > 0);
        assert_eq!(roots.iter().enumerate().map(|(disk, _)| bytes_per_member(&offline.meta, disk)).sum::<u64>(),
            original.iter().sum::<u64>());
        drop(backend);
        drop(offline);
        let pool = PoolEngine::open(&roots).unwrap();
        for (id, data) in files {
            read(&pool, id, &data);
        }
        pool.shutdown().unwrap();
    }

    #[test]
    fn m03_rebalance_skips_members_that_cannot_fit_a_new_file_hint() {
        // Regression M-03: rebalance's destination budget must include the frame
        // header and the FileHint needed to create a shard on a new member. A
        // candidate that can fit only the stored payload must remain untouched.
        let dir = tempfile::tempdir().unwrap();
        let (meta, roots) = init(dir.path(), 9);
        let pool = PoolEngine::open(&roots).unwrap();
        let name = "n".repeat(30_000);
        let bytes = vec![0x31; STRIPE];
        let id = write(&pool, &name, &bytes);
        pool.shutdown().unwrap();

        let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
        let extents: Vec<_> = offline.meta.all_extents().collect();
        assert_eq!(extents.len(), 1);
        let extent = extents[0].1;
        let source = extent.disk_idx as usize;
        let hint_len = shard_frame::read_hint(
            &mut fs::File::open(shard_path(&roots[source], id)).unwrap(),
            id,
        )
        .unwrap()
        .len() as u64;
        let frame_len = move_frame_len(extent);
        assert!(frame_len + hint_len > 20_000);
        assert!(hint_len > 20_000, "the long logical path makes hint cost explicit");

        let backend = maintenance_backend(&mut offline).unwrap();
        let members: Vec<_> = roots
            .iter()
            .enumerate()
            .map(|(id, root)| {
                if id == source {
                    capacity(id as u32, root, 160_000, 160_000)
                } else {
                    capacity(id as u32, root, 20_000, 0)
                }
            })
            .collect();
        let summary = rebalance_with_space(
            &mut offline,
            &backend,
            &members,
            &AtomicBool::new(false),
            |_| {},
        )
        .unwrap();

        assert_eq!(summary.moved_stripes, 0);
        assert_eq!(summary.moved_bytes, 0);
        assert_eq!(offline.meta.extent((id, 0)).unwrap().disk_idx, source);
        assert!(roots
            .iter()
            .enumerate()
            .all(|(member, root)| member == source || !shard_path(root, id).exists()));
        backend.shutdown().unwrap();
        drop(offline);
        let pool = PoolEngine::open(&roots).unwrap();
        read(&pool, id, &bytes);
        pool.shutdown().unwrap();
    }

    #[test]
    fn retry_finishes_cleanup_after_membership_commit() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, roots) = init(dir.path(), 2);
        let mut pool = lock_pool(&roots, Some(&meta)).unwrap();
        let target = pool.members[1].1.clone();
        pool.meta.durable_maintenance().unwrap();
        pool.meta.mark_removing(1).unwrap();
        pool.meta.forget_member(1, &target).unwrap();
        drop(pool);

        let result = PoolEngine::remove_member(&meta, &roots, MemberTarget::Id(1), |_| {}).unwrap();
        assert_eq!(result.removed_member_id, 1);
        assert!(!target.join("pool.json").exists());
        assert!(!target.join("data").exists());
        assert!(MetaStore::inspect_retirements(&meta).unwrap().is_empty());
        PoolEngine::open(&roots[..1]).unwrap().shutdown().unwrap();
    }

    #[test]
    fn reopen_discards_uncommitted_relocation_append() {
        use std::io::Write as _;

        let dir = tempfile::tempdir().unwrap();
        let (meta, roots) = init(dir.path(), 2);
        let pool = PoolEngine::open(&roots).unwrap();
        let bytes = vec![67; 8 * STRIPE];
        let id = write(&pool, "file", &bytes);
        pool.shutdown().unwrap();
        let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
        offline.meta.durable_maintenance().unwrap();
        offline.meta.begin_relocation(&[(id, 1)]).unwrap();
        let path = shard_path(&roots[1], id);
        let end = fs::metadata(&path).unwrap().len();
        let mut shard = fs::OpenOptions::new().append(true).open(&path).unwrap();
        shard.write_all(&[0xAB; 300]).unwrap();
        shard.sync_all().unwrap();
        drop(shard);
        drop(offline);

        let pool = PoolEngine::open(&roots).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), end);
        read(&pool, id, &bytes);
        pool.shutdown().unwrap();
        let offline = lock_pool(&roots, Some(&meta)).unwrap();
        assert!(offline.meta.relocations().unwrap().is_empty());
    }

    #[test]
    fn insufficient_evacuation_space_preserves_active_membership_and_data() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, roots) = init(dir.path(), 2);
        let pool = PoolEngine::open(&roots).unwrap();
        let bytes = vec![31; 6 * STRIPE];
        let id = write(&pool, "file", &bytes);
        pool.shutdown().unwrap();
        let result = PoolEngine::remove_with_space(
            &meta,
            &roots,
            MemberTarget::Id(1),
            &AtomicBool::new(false),
            |_| {
                panic!("insufficient space must fail before transfer");
            },
            |remaining, _, _, _| {
                Ok(volume_from_members(vec![capacity(
                    0,
                    &remaining[0].1,
                    64_000,
                    64_000,
                )]))
            },
        );
        assert!(
            matches!(result, Err(PoolError::OutOfSpace(msg)) if msg.contains("0 usable bytes"))
        );
        let pool = PoolEngine::open_with_options(&roots, PoolOpenOptions::default()).unwrap();
        assert_eq!(
            pool.volume_space().unwrap().members[1].state,
            MemberState::Active
        );
        read(&pool, id, &bytes);
        pool.shutdown().unwrap();
    }

    #[test]
    fn m03_remove_rejects_missing_file_hint_space_before_moving_any_shard() {
        // Regression M-03: member removal must preflight the destination's first
        // shard as frame plus FileHint, before membership changes or any data moves.
        // This prevents a relocation from failing only after it has started.
        let dir = tempfile::tempdir().unwrap();
        let (meta, mut roots) = init(dir.path(), 1);
        let pool = PoolEngine::open(&roots).unwrap();
        let bytes = vec![0x31; 16 * STRIPE];
        let id = write(&pool, "single-shard", &bytes);
        pool.shutdown().unwrap();
        let receiver = dir.path().join("receiver");
        assert_eq!(PoolEngine::add_member(&meta, &roots, &receiver, false).unwrap(), 1);
        roots.push(receiver);

        let (payload_bytes, frame_bytes) = {
            let locked = lock_pool(&roots, Some(&meta)).unwrap();
            let extents: Vec<_> = locked.meta.all_extents().collect();
            assert_eq!(extents.len(), 16);
            assert!(extents.iter().all(|(_, extent)| {
                extent.disk_idx == 0 && (1..STRIPE).contains(&extent.stored_len)
            }));
            (
                extents.iter().map(|(_, extent)| extent.stored_len as u64).sum::<u64>(),
                extents.iter().map(|(_, extent)| move_frame_len(*extent)).sum::<u64>(),
            )
        };
        let hint_len = shard_frame::read_hint(
            &mut fs::File::open(shard_path(&roots[0], id)).unwrap(),
            id,
        )
        .unwrap()
        .len() as u64;
        assert!(frame_bytes - 1 >= payload_bytes);
        assert!(hint_len > 0);
        for available in [frame_bytes - 1, frame_bytes + hint_len - 1] {
            let result = PoolEngine::remove_with_space(
                &meta,
                &roots,
                MemberTarget::Id(0),
                &AtomicBool::new(false),
                |_| panic!("the exact-overhead capacity failure must happen before transfer"),
                |remaining, _, _, _| {
                    assert_eq!(remaining.len(), 1);
                    Ok(volume_from_members(vec![capacity(
                        1,
                        &remaining[0].1,
                        available,
                        0,
                    )]))
                },
            );
            assert!(matches!(result, Err(PoolError::OutOfSpace(_))));
            assert!(!shard_path(&roots[1], id).exists());
        }

        let locked = lock_pool(&roots, Some(&meta)).unwrap();
        assert!(locked.meta.extents(id).all(|(_, extent)| extent.disk_idx == 0));
        assert!(MetaStore::inspect_retirements(&meta).unwrap().is_empty());
        drop(locked);
        let pool = PoolEngine::open(&roots).unwrap();
        read(&pool, id, &bytes);
        pool.shutdown().unwrap();
    }
}
