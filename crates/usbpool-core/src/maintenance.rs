use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use crate::io::{DiskBackend, FsDiskBackend};
use crate::layout::{DiskReadOp, DiskWriteOp};
use crate::meta::{remove_if_present, MetaStore, StripeExtent};
use crate::placement::CapacityPlacement;
use crate::pool::{
    active_free, canonicalize, compaction_plan, hold_manifest, lock_pool, preflight_init,
    prepare_root, read_manifest, recover_usb, resolve_roots, shard_len, space, validate_extents,
    write_manifest, CompactionPlan, LockedPool, MemberRoot, MemberSpace, VolumeSpace,
    MANIFEST_NAME, MANIFEST_TEMP,
};
use crate::stage::StripeKey;
use crate::{MemberState, PoolEngine, PoolError, Result};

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
        if let Some((pending_id, path)) = intent {
            if pending_id != id || path != root {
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
            remove_if_present(&root.join(MANIFEST_TEMP))?;
            write_manifest(&root, &manifest)?;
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
        measure: impl FnOnce(&[MemberRoot], u8) -> Result<VolumeSpace>,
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
        let volume = measure(&remaining, pool.manifest.reserve_percent)?;
        let mut placement =
            CapacityPlacement::new(pool.manifest.stripe_size, &active_free(&volume));
        let mut progress = TransferProgress::default();
        for (_, extent) in pool
            .meta
            .all_extents()
            .filter(|(_, e)| e.disk_idx == target_id as usize)
        {
            progress.total_bytes += extent.stored_len as u64;
            progress.total_stripes += 1;
        }
        let insufficient = || {
            PoolError::OutOfSpace(format!(
                "need {} bytes to evacuate member {target_id}, {} usable bytes available",
                progress.total_bytes, volume.effective_free_bytes
            ))
        };
        if progress.total_bytes > volume.effective_free_bytes {
            return Err(insufficient());
        }
        // Plan before changing state so a stripe that cannot fit any single member
        // fails the same way as insufficient aggregate capacity.
        let plan = pool
            .meta
            .all_extents()
            .filter(|(_, e)| e.disk_idx == target_id as usize)
            .map(|(key, source)| {
                let destination = placement
                    .place(source.stored_len as u64)
                    .map_err(|_| insufficient())? as usize;
                Ok(Move {
                    key,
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
        let volume = space(&pool.members, pool.manifest.reserve_percent)?;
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
            match fs::remove_dir_all(root.join("data")) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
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
    for (key, source) in pool.meta.all_extents() {
        let len = source.stored_len as u64;
        let Some(budget) = sources
            .get_mut(&source.disk_idx)
            .filter(|budget| len <= **budget && len != 0)
        else {
            continue;
        };
        let destination = receivers
            .iter_mut()
            .filter(|(_, (free, deficit))| len <= *free && len <= *deficit)
            .max_by_key(|(id, (free, _))| (*free, std::cmp::Reverse(**id)));
        if let Some((&destination, (free, deficit))) = destination {
            *budget -= len;
            *free -= len;
            *deficit -= len;
            plan.push(Move {
                key,
                source,
                destination,
            });
        }
    }
    let mut progress = TransferProgress {
        total_stripes: plan.len() as u64,
        total_bytes: plan.iter().map(|m| m.source.stored_len as u64).sum(),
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
                extent.disk_offset = *offset;
                *offset += source.stored_len as u64;
                let start = data.len();
                data.resize(start + source.stored_len, 0);
                let read = DiskReadOp {
                    disk_idx: source.disk_idx,
                    shard_offset: source.disk_offset,
                    buf_offset: start,
                    len: source.stored_len,
                };
                let required = source.disk_offset + source.stored_len as u64;
                // Relocation preserves the file ID and stripe index of these stored bytes.
                backend
                    .dispatch_extent_reads(
                        file,
                        &[read],
                        data.len(),
                        &BTreeMap::from([(source.disk_idx, required)]),
                    )?
                    .read_into(&mut data)?;
                writes.entry(file).or_default().push(DiskWriteOp {
                    disk_idx: destination,
                    shard_offset: extent.disk_offset,
                    buf_offset: start,
                    len: source.stored_len,
                });
                if reclaim {
                    stale.insert((file, source.disk_idx));
                }
            }
            extents.push(((file, stripe), extent));
        }
        let bytes = data.len() as u64;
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
                let before = pool
                    .meta
                    .extents(file)
                    .filter(|(_, e)| e.disk_idx == disk && e.stored_len != 0)
                    .collect();
                let CompactionPlan { extents, ranges } = compaction_plan(before);
                pool.meta.begin_compaction(file, disk)?;
                backend.prepare_compact(file, disk, ranges, Arc::new(AtomicBool::new(false)))?;
                pool.meta.prepare_compaction(file, disk, &extents)?;
                backend.install_compact(file, disk, live)?;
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
    use crate::io::shard_path;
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
        assert_eq!(bytes_per_member(&offline.meta, 2), completed.moved_bytes);
        drop(backend);
        drop(offline);

        cancel.store(false, Ordering::Release);
        let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
        let backend = maintenance_backend(&mut offline).unwrap();
        let reclaimed = reclaim_sources(&mut offline, &backend, &cancel).unwrap();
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
        let moved_bytes = completed.moved_bytes + summary.moved_bytes;
        let moved: Vec<_> = offline
            .meta
            .all_extents()
            .filter(|(_, e)| e.disk_idx == 2)
            .collect();
        assert!(moved.iter().any(|((file, _), _)| *file == files[0].0));
        assert!(moved.iter().any(|((file, _), _)| *file == files[1].0));
        assert!(moved.iter().all(|(_, e)| e.stored_len > 0));
        let physical = |paths: &[PathBuf]| {
            paths
                .iter()
                .flat_map(|root| files.iter().map(move |(id, _)| shard_path(root, *id)))
                .map(|p| fs::metadata(p).map_or(0, |m| m.len()))
                .sum::<u64>()
        };
        assert_eq!(
            physical(&roots[..2]) + moved_bytes,
            original.iter().sum::<u64>()
        );
        assert_eq!(physical(&roots[2..]), moved_bytes);
        drop(backend);
        drop(offline);
        let pool = PoolEngine::open(&roots).unwrap();
        for (id, data) in files {
            read(&pool, id, &data);
        }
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
            |remaining, _| {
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
}
