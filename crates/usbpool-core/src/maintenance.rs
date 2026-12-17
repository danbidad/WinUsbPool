use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use crate::commit_v5::maintenance::{self as v5, Change};
use crate::error::member_io;
use crate::io::{rename_durable, shard_path, DiskBackend, FsDiskBackend};
use crate::layout::{DiskReadOp, DiskWriteOp};
use crate::mask::{PayloadMask, DOMAIN_STRIPE};
use crate::meta::{remove_if_present, MetaStore, SmallPackEntry, SmallPackRecord, StripeExtent};
use crate::pack;
use crate::parity::{self, Group};
use crate::placement::CapacityPlacement;
use crate::pool::{
    active_free, canonicalize, compaction_plan, hold_manifest, lock_pool, lock_pool_for_replacement,
    preflight_init, prepare_root, prospective_canonical_path, read_manifest,
    recover_parity_compactions, recover_usb, resolve_roots, shard_len,
    space, validate_device_fault_domains, validate_extents, write_manifest, LockedPool, MemberRoot,
    MemberSpace, VolumeSpace,
    MANIFEST_NAME, MANIFEST_TEMP,
};
use crate::shard_frame::{self, STRIPE_HEADER_LEN};
use crate::stage::StripeKey;
use crate::{MemberState, PoolEngine, PoolError, RaidMode, Result, StoredCodec};

const BATCH_SIZE: usize = 16;

#[cfg(test)]
enum MaintenanceHook<'a> {
    RelocationRead(&'a mut Vec<u8>),
    Planning(usize),
    CompactionCommitted,
}

#[cfg(test)]
thread_local! {
    static MAINTENANCE_HOOK: std::cell::RefCell<Option<Box<dyn FnMut(MaintenanceHook<'_>)>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
fn maintenance_hook(event: MaintenanceHook<'_>) {
    MAINTENANCE_HOOK.with_borrow_mut(|hook| {
        if let Some(hook) = hook {
            hook(event);
        }
    });
}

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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MaintenancePreflightReport {
    pub movable: bool,
    pub required_bytes: u64,
    pub available_bytes: u64,
    pub extra_space_needed_bytes: u64,
    pub blocking_replicated_packs: usize,
    pub blocking_parity_groups: usize,
    pub missing_independent_members: usize,
    pub reasons: Vec<String>,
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
    pub fn preflight_rebalance(
        meta_dir: &Path,
        member_roots: &[PathBuf],
    ) -> Result<MaintenancePreflightReport> {
        if Self::member_format(member_roots)? == crate::PoolFormat::V5 {
            return v5::preflight(meta_dir, member_roots, Change::Compact);
        }
        let pool = lock_pool(member_roots, Some(meta_dir))?;
        let volume = maintenance_space(&pool, &pool.members)?;
        let mut report = MaintenancePreflightReport {
            available_bytes: volume.physical_usable_free_bytes,
            blocking_replicated_packs: pool
                .meta
                .all_small_packs()?
                .iter()
                .filter(|pack| pack.replica_disk_idx.is_some())
                .count(),
            ..Default::default()
        };
        if pool.manifest.raid_mode == RaidMode::Raid5 {
            report.blocking_parity_groups = parity::all_groups(&pool.meta.conn)?.len();
            report
                .reasons
                .push("rebalance does not relocate RAID 5 data".into());
        }
        if report.blocking_replicated_packs != 0 {
            report
                .reasons
                .push("rebalance does not relocate replicated packs".into());
        }
        report.movable = report.reasons.is_empty();
        if report.movable {
            let (stripes, packs) = plan_rebalance(&pool, &volume.members, &AtomicBool::new(false))?;
            report.required_bytes = planned_rebalance_bytes(&pool, &stripes, &packs)?;
        }
        Ok(report)
    }

    pub fn preflight_remove_member(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
    ) -> Result<MaintenancePreflightReport> {
        if Self::member_format(member_roots)? == crate::PoolFormat::V5 {
            return v5::preflight(meta_dir, member_roots, Change::Remove(target));
        }
        let pool = lock_pool(member_roots, Some(meta_dir))?;
        let (id, _) = evacuation_target(&pool, &target)?;
        let remaining = evacuation_members(&pool, id);
        let volume = maintenance_space(&pool, &remaining)?;
        Ok(plan_evacuation(&pool, id, &volume, None, &AtomicBool::new(false))?.report)
    }

    /// Simulate replacement capacity and placement before enrolling the new disk.
    pub fn preflight_replace_member(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
    ) -> Result<MaintenancePreflightReport> {
        if Self::member_format(member_roots)? == crate::PoolFormat::V5 {
            return v5::preflight(meta_dir, member_roots, Change::Replace(target, new_disk));
        }
        let (pool, disk, _lock) = lock_replacement(meta_dir, member_roots, new_disk)?;
        let (id, _) = evacuation_target(&pool, &target)?;
        let (remaining, preferred, _) = replacement_members(&pool, id, &disk)?;
        pool.validate_replacement_delete_targets(id, preferred)?;
        let volume = maintenance_space(&pool, &remaining)?;
        Ok(plan_evacuation(&pool, id, &volume, Some(preferred), &AtomicBool::new(false))?.report)
    }

    pub fn replace_member(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
        force: bool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<TransferReport> {
        Self::replace_member_cancellable(
            meta_dir,
            existing_roots,
            target,
            new_disk,
            force,
            &AtomicBool::new(false),
            on_progress,
        )
    }

    pub fn replace_member_cancellable(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
        force: bool,
        cancel: &AtomicBool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<TransferReport> {
        Self::replace_member_with_options(
            meta_dir,
            existing_roots,
            target,
            new_disk,
            force,
            false,
            cancel,
            on_progress,
        )
    }

    /// Evacuate one member after enrolling its replacement, resuming committed work on retry.
    #[allow(clippy::too_many_arguments)]
    pub fn replace_member_with_options(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
        force: bool,
        allow_shared_device_for_test: bool,
        cancel: &AtomicBool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<TransferReport> {
        check_cancel(cancel)?;
        if Self::member_format(existing_roots)? == crate::PoolFormat::V5 {
            if force { return Err(PoolError::UnsupportedV5Operation("overwrite replacement volume")); }
            return v5::rewrite(meta_dir, existing_roots, Change::Replace(target, new_disk),
                allow_shared_device_for_test, cancel, on_progress);
        }
        let (mut pool, disk, _lock) = lock_replacement(meta_dir, existing_roots, new_disk)?;
        if let Some((id, root)) = pool
            .meta
            .retirements()?
            .into_iter()
            .find(|(id, root)| target_matches(&target, *id, root))
        {
            if !pool
                .members
                .iter()
                .any(|(_, root, state)| *root == disk && *state == MemberState::Active)
            {
                return Err(PoolError::MemberMismatch(
                    "replacement member is unavailable".into(),
                ));
            }
            check_cancel(cancel)?;
            pool.replay_pending_deletes()?;
            pool.meta.durable_maintenance()?;
            cleanup_retired(&pool, id, &root)?;
            return Ok(TransferReport {
                removed_member_id: Some(id),
                ..Default::default()
            });
        }
        let (id, source_root) = evacuation_target(&pool, &target)?;
        let (remaining, preferred, registered) = replacement_members(&pool, id, &disk)?;
        validate_replacement_devices(&pool, &remaining, preferred, allow_shared_device_for_test)?;
        let retarget = pool.validate_replacement_delete_targets(id, preferred)?;
        if !registered {
            let volume = maintenance_space(&pool, &remaining)?;
            check_evacuation(&plan_evacuation(&pool, id, &volume, Some(preferred), cancel)?.report)?;
            check_cancel(cancel)?;
            Self::register_maintenance_member(&mut pool, &disk, force)?;
        }
        check_cancel(cancel)?;
        if retarget {
            pool.meta.retarget_pending_delete_log(id, preferred)?;
        }
        pool.replay_pending_deletes()?;
        let progress = evacuate_member_to(
            &mut pool,
            id,
            source_root.as_deref(),
            Some(preferred),
            cancel,
            on_progress,
            space,
        )?;
        Ok(TransferReport {
            moved_stripes: progress.moved_stripes,
            moved_bytes: progress.moved_bytes,
            removed_member_id: Some(id),
            ..Default::default()
        })
    }

    /// Register a member without moving existing extents. The pool must be offline.
    pub fn add_member(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        new_disk: &Path,
        force: bool,
    ) -> Result<u32> {
        Self::add_member_with_options(meta_dir, existing_roots, new_disk, force, false)
    }

    /// Register an offline member, with an explicit bypass for tests on shared storage.
    pub fn add_member_with_options(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        new_disk: &Path,
        force: bool,
        allow_shared_device_for_test: bool,
    ) -> Result<u32> {
        if Self::member_format(existing_roots)? == crate::PoolFormat::V5 {
            if force { return Err(PoolError::UnsupportedV5Operation("overwrite new volume")); }
            return Self::add_v5_member_cancellable(meta_dir, existing_roots, new_disk,
                allow_shared_device_for_test, &AtomicBool::new(false), |_| {});
        }
        let mut pool = lock_pool(existing_roots, Some(meta_dir))?;
        // Inspect the nearest existing ancestor before creating the candidate directory.
        let absolute = std::path::absolute(new_disk)?;
        let prospective = prospective_canonical_path(&absolute)?;
        check_new_root(&pool, &prospective)?;
        let proposed_roots: Vec<_> = pool.members.iter()
            .map(|(_, root, _)| root.clone())
            .chain(std::iter::once(prospective))
            .collect();
        validate_device_fault_domains(
            &proposed_roots,
            &BTreeMap::new(),
            pool.manifest.raid_mode,
            pool.manifest.pack_replication,
            allow_shared_device_for_test,
        )?;
        let (id, _) = Self::register_maintenance_member(&mut pool, &absolute, force)?;
        Ok(id)
    }

    fn register_maintenance_member(
        pool: &mut LockedPool,
        path: &Path,
        force: bool,
    ) -> Result<(u32, PathBuf)> {
        let root = resolve_roots(&[path.to_owned()], true)?.remove(0);
        check_new_root(pool, &root)?;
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
        if !fs::symlink_metadata(root.join("data"))?.is_dir() {
            return Err(PoolError::MemberMismatch("new member data path changed".into()));
        }
        pool.meta.register_member(id)?;
        let index = pool.members.partition_point(|(member, _, _)| *member < id);
        pool.members.insert(index, (id, root.clone(), MemberState::Active));
        pool.locks.insert(index, new_lock);
        Ok((id, root))
    }

    /// Evacuate a member while the pool is offline. A retry continues from
    /// the last committed batch; progress counts the remaining work for that call.
    pub fn remove_member(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<RemoveSummary> {
        if Self::member_format(member_roots)? == crate::PoolFormat::V5 {
            let report = v5::rewrite(
                meta_dir,
                member_roots,
                Change::Remove(target),
                false,
                &AtomicBool::new(false),
                on_progress,
            )?;
            return Ok(RemoveSummary {
                removed_member_id: report.removed_member_id.unwrap_or(0),
                moved_stripes: report.moved_stripes,
                moved_bytes: report.moved_bytes,
            });
        }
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
        if Self::member_format(member_roots)? == crate::PoolFormat::V5 {
            return v5::rewrite(
                meta_dir,
                member_roots,
                Change::Remove(target),
                false,
                cancel,
                on_progress,
            );
        }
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
        if pool.manifest.raid_mode == RaidMode::Raid5
            || pool.meta.all_small_packs()?.iter().any(|pack| pack.replica_disk_idx.is_some())
        {
            let progress = evacuate_member(
                &mut pool, target_id, Some(&target_root), cancel, on_progress, measure,
            )?;
            return Ok(RemoveSummary {
                removed_member_id: target_id,
                moved_stripes: progress.moved_stripes,
                moved_bytes: progress.moved_bytes,
            });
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
        let mask = pool
            .manifest
            .payload_mask_key
            .as_deref()
            .map(PayloadMask::from_hex)
            .transpose()?;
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
            mask.as_ref(),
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
        if Self::member_format(member_roots)? == crate::PoolFormat::V5 {
            let report = v5::rewrite(meta_dir, member_roots, Change::Compact, false, cancel, on_progress)?;
            return Ok(RebalanceSummary {
                moved_stripes: report.moved_stripes,
                moved_bytes: report.moved_bytes,
                compacted_shards: report.compacted_shards,
            });
        }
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


fn normalized_member_path(path: &Path) -> Result<PathBuf> {
    prospective_canonical_path(&std::path::absolute(path)?)
}

fn target_matches(target: &MemberTarget, id: u32, root: &Path) -> bool {
    match target {
        MemberTarget::Id(target) => *target == id,
        MemberTarget::Path(path) => {
            !root.as_os_str().is_empty()
                && normalized_member_path(path).is_ok_and(|path| path == root)
        }
    }
}

fn lock_replacement(
    meta_dir: &Path,
    roots: &[PathBuf],
    new_disk: &Path,
) -> Result<(LockedPool, PathBuf, fs::File)> {
    let disk = normalized_member_path(new_disk)?;
    // With one member missing, two callers can otherwise lock disjoint sets
    // of manifests in a two-member pool. Keep this lock through enrollment,
    // transfer and retirement.
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(meta_dir.join("member-replacement.lock"))?;
    lock.try_lock().map_err(std::io::Error::from)?;
    let (pool_id, records) = MetaStore::inspect_members(meta_dir)?;
    let retired = MetaStore::inspect_retirements(meta_dir)?;
    let mut input = roots.to_vec();
    if !input
        .iter()
        .any(|root| normalized_member_path(root).is_ok_and(|root| root == disk))
    {
        input.push(disk.clone());
    }
    input.retain(|root| {
        let Ok(root) = normalized_member_path(root) else {
            return true;
        };
        if retired.iter().any(|(_, path)| *path == root) {
            return false;
        }
        if root != disk {
            return true;
        }
        // A write interrupted between manifest publication and registration is
        // resumed by the add intent under the metadata and member locks.
        fs::File::open(root.join(MANIFEST_NAME))
            .ok()
            .and_then(|file| read_manifest(file).ok())
            .is_some_and(|m| {
                m.pool_id == pool_id && records.iter().any(|record| record.member_id == m.member_id)
            })
    });
    Ok((lock_pool_for_replacement(&input, meta_dir)?, disk, lock))
}

fn evacuation_target(pool: &LockedPool, target: &MemberTarget) -> Result<(u32, Option<PathBuf>)> {
    let missing: Vec<_> = pool
        .meta
        .members()?
        .into_iter()
        .filter(|record| {
            !pool
                .members
                .iter()
                .any(|(id, _, _)| *id == record.member_id)
        })
        .map(|record| record.member_id)
        .collect();
    if let Some((id, root, _)) = pool
        .members
        .iter()
        .find(|(id, root, _)| target_matches(target, *id, root))
    {
        if missing.is_empty() {
            return Ok((*id, Some(root.clone())));
        }
    } else if let [id] = missing.as_slice() {
        match target {
            MemberTarget::Id(target) if id == target => return Ok((*id, None)),
            MemberTarget::Path(path) if !path.try_exists()? => {
                let root = normalized_member_path(path)?;
                check_new_root(pool, &root)?;
                return Ok((*id, Some(root)));
            }
            _ => {}
        }
    }
    Err(PoolError::MemberMismatch(format!(
        "target member is unknown or a surviving member is missing (missing IDs {missing:?})"
    )))
}

fn evacuation_members(pool: &LockedPool, target: u32) -> Vec<MemberRoot> {
    pool.members
        .iter()
        .filter(|(id, _, state)| *id != target && *state == MemberState::Active)
        .cloned()
        .collect()
}

fn replacement_members(
    pool: &LockedPool,
    target: u32,
    disk: &Path,
) -> Result<(Vec<MemberRoot>, u32, bool)> {
    let mut remaining = evacuation_members(pool, target);
    if let Some((id, _, _)) = remaining.iter().find(|(_, root, _)| root == disk) {
        let id = *id;
        return Ok((remaining, id, true));
    }
    check_new_root(pool, disk)?;
    if pool
        .meta
        .retirements()?
        .iter()
        .any(|(_, retired)| retired == disk)
    {
        return Err(PoolError::InvalidConfig(
            "replacement path is pending retirement".into(),
        ));
    }
    let id = pool.meta.next_member_id()?;
    if let Some((pending, path)) = pool.meta.pending_add()? {
        if pending != id || path != disk {
            return Err(PoolError::InvalidConfig(format!(
                "resume adding member {pending} at {}",
                path.display()
            )));
        }
    }
    // Use the actual disk for an existing directory, or the nearest existing
    // ancestor for a proposed directory that has yet to be created.
    let probe = disk.ancestors().find(|path| path.is_dir()).ok_or_else(|| {
        PoolError::InvalidConfig("replacement has no accessible parent directory".into())
    })?;
    remaining.push((id, probe.to_owned(), MemberState::Active));
    Ok((remaining, id, false))
}

fn validate_replacement_devices(
    pool: &LockedPool,
    remaining: &[MemberRoot],
    replacement: u32,
    allow_shared: bool,
) -> Result<()> {
    let roots: Vec<_> = remaining.iter().map(|(_, root, _)| root.clone()).collect();
    validate_device_fault_domains(
        &roots,
        &BTreeMap::new(),
        pool.manifest.raid_mode,
        pool.manifest.pack_replication,
        allow_shared,
    )?;
    if !allow_shared
        && (pool.manifest.raid_mode == RaidMode::Raid5
            || pool.manifest.pack_replication >= 2
            || pool
                .meta
                .all_small_packs()?
                .iter()
                .any(|pack| pack.replica_disk_idx.is_some()))
    {
        let probe = |path: &Path| crate::device_id::probe_member_identity(path);
        let (_, root, _) = remaining
            .iter()
            .find(|(id, _, _)| *id == replacement)
            .unwrap();
        let new = probe(root);
        if new.physical_disk_id.is_none()
            || new.volume_id.is_none()
            || remaining
                .iter()
                .filter(|(id, _, _)| *id != replacement)
                .any(|(_, root, _)| {
                    let other = probe(root);
                    other.physical_disk_id.is_none()
                        || other.volume_id.is_none()
                        || other.physical_disk_id == new.physical_disk_id
                        || other.volume_id == new.volume_id
                })
        {
            return Err(PoolError::InvalidConfig(
                "replacement must be on a device independent of the surviving members".into(),
            ));
        }
    }
    Ok(())
}

fn maintenance_space(pool: &LockedPool, members: &[MemberRoot]) -> Result<VolumeSpace> {
    space(
        members,
        pool.manifest.reserve_percent,
        pool.manifest.raid_mode,
        pool.manifest.stripe_size as u64,
    )
}

struct EvacuationStripe {
    key: StripeKey,
    source: StripeExtent,
    live: bool,
    groups: Vec<usize>,
}

enum EvacuationItem {
    Stripe(EvacuationStripe),
    Pack(SmallPackRecord),
    Parity(usize),
}

struct EvacuationPlan {
    report: MaintenancePreflightReport,
    groups: Vec<Group>,
    moves: Vec<(EvacuationItem, u32)>,
}

fn member_exclusions(group: &Group, source: u32) -> impl Iterator<Item = u32> + '_ {
    std::iter::once(group.disk)
        .chain(
            group
                .stripes
                .iter()
                .map(|(_, extent)| extent.disk_idx as u32),
        )
        .filter(move |disk| *disk != source)
}

fn stripe_hint(pool: &LockedPool, file: u64) -> Result<Vec<u8>> {
    let entry = pool.meta.stat_id(file)?;
    let mut path = pool.meta.node_path(file)?;
    if path.len() > u16::MAX as usize {
        path = format!("recovered/{file:016x}.bin");
    }
    shard_frame::encode_hint(
        file,
        &shard_frame::FileHint {
            modified_ns: entry.modified_ns,
            stripe_size: pool.manifest.stripe_size as u32,
            path,
        },
    )
}

fn plan_evacuation(
    pool: &LockedPool,
    target: u32,
    volume: &VolumeSpace,
    preferred: Option<u32>,
    cancel: &AtomicBool,
) -> Result<EvacuationPlan> {
    check_cancel(cancel)?;
    let mut groups = parity::groups_with_data_on_disk(&pool.meta.conn, target)?;
    let data_group_count = groups.len();
    groups.extend(parity::all_groups_for_disk(&pool.meta.conn, target)?);
    let mut stripes = BTreeMap::new();
    for (index, (key, source)) in pool.meta.all_extents().enumerate() {
        check_plan_cancel(cancel, index)?;
        if source.disk_idx != target as usize {
            continue;
        }
        stripes.insert(
            (key, source.disk_offset),
            EvacuationStripe {
                key,
                source,
                live: true,
                groups: Vec::new(),
            },
        );
    }
    for (index, group) in groups.iter().enumerate().take(data_group_count) {
        check_plan_cancel(cancel, index)?;
        for &(key, source) in group
            .stripes
            .iter()
            .filter(|(_, e)| e.disk_idx == target as usize)
        {
            let stripe =
                stripes
                    .entry((key, source.disk_offset))
                    .or_insert_with(|| EvacuationStripe {
                        key,
                        source,
                        live: false,
                        groups: Vec::new(),
                    });
            if stripe.source != source {
                return Err(PoolError::InvalidPoolState(
                    "conflicting parity stripe references".into(),
                ));
            }
            stripe.groups.push(index);
        }
    }
    let packs = pool.meta.packs_touching_member(target)?;
    let has_source = pool.members.iter().any(|(id, _, _)| *id == target);
    let mut report = MaintenancePreflightReport {
        available_bytes: volume.physical_usable_free_bytes,
        ..Default::default()
    };
    let minimum: usize = match pool.manifest.raid_mode {
        RaidMode::Raid5 => 2,
        _ => 1,
    };
    report.missing_independent_members = minimum.saturating_sub(volume.members.len());
    if !has_source
        && (stripes
            .values()
            .any(|stripe| stripe.groups.is_empty() && stripe.source.stored_len != 0)
            || packs.iter().any(|pack| pack.replica_disk_idx.is_none()))
    {
        report
            .reasons
            .push("unavailable source contains data without a surviving copy".into());
    }
    let mut items = Vec::new();
    for (index, stripe) in stripes.into_values().enumerate() {
        check_plan_cancel(cancel, index)?;
        let excluded: BTreeSet<_> = stripe
            .groups
            .iter()
            .flat_map(|&index| member_exclusions(&groups[index], target))
            .collect();
        // A disconnected source may need to be reconstructed as a raw frame.
        let bytes = if !has_source && stripe.source.stored_len != 0 && !stripe.groups.is_empty() {
            (pool.manifest.stripe_size + STRIPE_HEADER_LEN) as u64
        } else {
            move_frame_len(stripe.source)
        };
        items.push((EvacuationItem::Stripe(stripe), excluded, bytes));
    }
    for (index, pack) in packs.into_iter().enumerate() {
        check_plan_cancel(cancel, index)?;
        let sibling = if pack.disk_idx == target {
            pack.replica_disk_idx
        } else {
            Some(pack.disk_idx)
        };
        items.push((
            EvacuationItem::Pack(pack),
            sibling.into_iter().collect(),
            pack.physical_len(),
        ));
    }
    for (index, group) in groups.iter().enumerate().skip(data_group_count) {
        check_plan_cancel(cancel, index - data_group_count)?;
        let bytes = (group.size + parity::HEADER_LEN) as u64;
        items.push((
            EvacuationItem::Parity(index),
            member_exclusions(group, target).collect(),
            bytes,
        ));
    }

    let mut budgets = BTreeMap::new();
    let members: Vec<_> = volume
        .members
        .iter()
        .map(|member| {
            let volume_id = crate::device_id::probe_member_identity(&member.root).volume_id;
            let domain = volume_id.map_or(Err(member.member_id), Ok);
            budgets
                .entry(domain.clone())
                .or_insert(i128::from(member.usable_free_bytes));
            (member, domain)
        })
        .collect();
    // Allocate the most constrained items first. Preserve the order of the
    // actual copy phases, so committed progress has stable cancellation boundaries.
    let mut order: Vec<_> = (0..items.len()).collect();
    order.sort_by_key(|&index| {
        let (_, excluded, bytes) = &items[index];
        (
            members
                .iter()
                .filter(|(m, _)| !excluded.contains(&m.member_id))
                .count(),
            std::cmp::Reverse(*bytes),
        )
    });
    check_cancel(cancel)?;
    let mut assignments = BTreeMap::new();
    let mut hints = BTreeMap::new();
    let mut existing_shards = BTreeMap::new();
    let mut blocked_groups = BTreeSet::new();
    for (step, index) in order.into_iter().enumerate() {
        check_plan_cancel(cancel, step)?;
        let (item, excluded, bytes) = &items[index];
        let mut choices = Vec::new();
        for (member, domain) in &members {
            let id = member.member_id;
            if excluded.contains(&id) {
                continue;
            }
            let mut cost = *bytes;
            if let EvacuationItem::Stripe(stripe) = item {
                if *bytes != 0 {
                    let file = stripe.key.0;
                    let has_shard = match existing_shards.entry((file, id)) {
                        std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            let registered_root =
                                pool.members.iter().find(|(disk, _, _)| *disk == id);
                            *entry.insert(match registered_root {
                                Some((_, root, _)) => shard_len(root, file, id as usize)? != 0,
                                None => false,
                            })
                        }
                    };
                    if !has_shard {
                        let hint_len = match hints.entry(file) {
                            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                *entry.insert(stripe_hint(pool, file)?.len() as u64)
                            }
                        };
                        cost += hint_len;
                    }
                }
            }
            let free = budgets[domain];
            let deficit = (i128::from(cost) - free.max(0)).max(0);
            let priority = (deficit, Some(id) != preferred, std::cmp::Reverse(free), id);
            choices.push((priority, domain, cost));
        }
        if let Some(((deficit, _, _, dest), domain, cost)) = choices.into_iter().min() {
            *budgets.get_mut(domain).unwrap() -= i128::from(cost);
            report.required_bytes = report.required_bytes.saturating_add(cost);
            report.extra_space_needed_bytes = report
                .extra_space_needed_bytes
                .saturating_add(deficit as u64);
            assignments.insert(index, dest);
            if let EvacuationItem::Stripe(stripe) = item {
                if *bytes != 0 {
                    existing_shards.insert((stripe.key.0, dest), true);
                }
            }
        } else {
            report.required_bytes = report.required_bytes.saturating_add(*bytes);
            report.missing_independent_members = report.missing_independent_members.max(1);
            match item {
                EvacuationItem::Stripe(stripe) => {
                    blocked_groups.extend(stripe.groups.iter().copied())
                }
                EvacuationItem::Pack(pack) if pack.replica_disk_idx.is_some() => {
                    report.blocking_replicated_packs += 1;
                }
                EvacuationItem::Parity(group) => {
                    blocked_groups.insert(*group);
                }
                EvacuationItem::Pack(_) => {}
            }
        }
    }
    report.blocking_parity_groups = blocked_groups.len();
    if report.missing_independent_members != 0 {
        report.reasons.push(format!(
            "{} additional independent member(s) needed ({} replicated packs and {} parity groups blocked)",
            report.missing_independent_members, report.blocking_replicated_packs, report.blocking_parity_groups,
        ));
    }
    if report.extra_space_needed_bytes != 0 {
        report.reasons.push(format!(
            "{} additional usable bytes needed on eligible members",
            report.extra_space_needed_bytes,
        ));
    }
    report.movable = report.reasons.is_empty();
    let mut moves = Vec::with_capacity(assignments.len());
    for (index, (item, _, _)) in items.into_iter().enumerate() {
        check_plan_cancel(cancel, index)?;
        if let Some(&dest) = assignments.get(&index) {
            moves.push((item, dest));
        }
    }
    check_cancel(cancel)?;
    Ok(EvacuationPlan {
        report,
        groups,
        moves,
    })
}

fn check_evacuation(report: &MaintenancePreflightReport) -> Result<()> {
    if report.movable {
        Ok(())
    } else if report.missing_independent_members != 0 || report.extra_space_needed_bytes == 0 {
        Err(PoolError::InvalidPoolState(report.reasons.join(". ")))
    } else {
        Err(PoolError::OutOfSpace(report.reasons.join(". ")))
    }
}

fn evacuate_member(
    pool: &mut LockedPool,
    target: u32,
    root: Option<&Path>,
    cancel: &AtomicBool,
    on_progress: impl FnMut(TransferProgress),
    measure: impl FnOnce(&[MemberRoot], u8, RaidMode, u64) -> Result<VolumeSpace>,
) -> Result<TransferProgress> {
    evacuate_member_to(pool, target, root, None, cancel, on_progress, measure)
}

fn evacuate_member_to(
    pool: &mut LockedPool,
    target: u32,
    root: Option<&Path>,
    preferred: Option<u32>,
    cancel: &AtomicBool,
    mut on_progress: impl FnMut(TransferProgress),
    measure: impl FnOnce(&[MemberRoot], u8, RaidMode, u64) -> Result<VolumeSpace>,
) -> Result<TransferProgress> {
    check_cancel(cancel)?;
    let backend = FsDiskBackend::with_members(&pool.members, Arc::default())?;
    let source_present = backend
        .member_ids()
        .binary_search(&(target as usize))
        .is_ok();
    let registered: Vec<_> = pool
        .meta
        .members()?
        .iter()
        .map(|r| r.member_id as usize)
        .collect();
    validate_extents(&pool.meta, pool.manifest.stripe_size, &registered)?;
    pool.meta.durable_maintenance()?;
    recover_parity_compactions(&pool.meta, &backend, false)?;
    if !source_present {
        // A crash may leave an already superseded copy queued for deletion on
        // the old disk. Its contents can be cleaned up when the disk returns.
        for (pack, disk, replica) in pool.meta.pending_pack_cleanups()? {
            if disk == target && replica.is_none() {
                pool.meta.finish_pack_cleanup(pack)?;
            }
        }
    }
    recover_usb(&mut pool.meta, &backend)?;
    let remaining = evacuation_members(pool, target);
    if pool.manifest.raid_mode == RaidMode::Raid5 {
        // A failed parity copy can leave an unreferenced suffix. Recover it
        // before measuring capacity so retries can reuse those bytes.
        for (disk, root, _) in &remaining {
            let end = parity::committed_end(&pool.meta.conn, *disk)?;
            let path = root.join("data").join("parity.par");
            match fs::OpenOptions::new().write(true).open(path) {
                Ok(file) => {
                    if file.metadata()?.len() > end {
                        file.set_len(end)?;
                        file.sync_all()?;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(member_io(*disk as usize, err)),
            }
        }
    }
    let volume = measure(
        &remaining,
        pool.manifest.reserve_percent,
        pool.manifest.raid_mode,
        pool.manifest.stripe_size as u64,
    )?;
    let plan = plan_evacuation(pool, target, &volume, preferred, cancel)?;
    check_evacuation(&plan.report)?;
    let mask = pool
        .manifest
        .payload_mask_key
        .as_deref()
        .map(PayloadMask::from_hex)
        .transpose()?;
    let dirty: BTreeSet<_> = pool.meta.dirty_keys()?.into_iter().collect();
    let verify_replacement = |pool: &LockedPool| -> Result<()> {
        if let Some(preferred) = preferred {
            let (_, root, _) = remaining
                .iter()
                .find(|(id, _, _)| *id == preferred)
                .unwrap();
            let manifest = read_manifest(
                fs::File::open(root.join(MANIFEST_NAME))
                    .map_err(|err| member_io(preferred as usize, err))?,
            )?;
            let mut expected = pool.manifest.clone();
            expected.member_id = preferred;
            if manifest != expected || !root.join("data").is_dir() {
                return Err(PoolError::MemberMismatch(
                    "replacement member changed".into(),
                ));
            }
        }
        Ok(())
    };
    let mut progress = TransferProgress {
        total_stripes: plan
            .moves
            .iter()
            .filter(|(item, _)| matches!(item, EvacuationItem::Stripe(_)))
            .count() as u64,
        total_bytes: plan
            .moves
            .iter()
            .map(|(item, _)| evacuation_bytes(item, &plan.groups))
            .sum(),
        ..Default::default()
    };
    check_cancel(cancel)?;
    verify_replacement(pool)?;
    pool.meta.mark_removing(target)?;
    for (item, destination) in plan.moves {
        check_cancel(cancel)?;
        verify_replacement(pool)?;
        match &item {
            EvacuationItem::Stripe(stripe) => {
                let extent = copy_evacuation_stripe(
                    pool,
                    &backend,
                    stripe,
                    &plan.groups,
                    destination,
                    mask,
                    dirty.contains(&stripe.key),
                )?;
                check_cancel(cancel)?;
                verify_replacement(pool)?;
                let group_ids: Vec<_> = stripe
                    .groups
                    .iter()
                    .map(|&index| plan.groups[index].id)
                    .collect();
                pool.meta.commit_member_stripe(
                    stripe.key,
                    stripe.source,
                    extent,
                    stripe.live,
                    &group_ids,
                )?;
                progress.moved_stripes += 1;
            }
            EvacuationItem::Pack(pack) => {
                let movement = PackMove {
                    source: *pack,
                    destination,
                };
                let verify = || {
                    check_cancel(cancel)?;
                    backend.read_pack(destination, pack.pack_id)
                };
                copy_pack(
                    &pool.meta,
                    &backend,
                    &movement,
                    target,
                    mask.as_ref(),
                    verify,
                )?;
                check_cancel(cancel)?;
                verify_replacement(pool)?;
                if pack.disk_idx == target {
                    pool.meta.update_pack_disk(pack.pack_id, destination)?;
                } else {
                    pool.meta
                        .update_pack_replica_disk(pack.pack_id, destination)?;
                }
                if source_present {
                    backend.delete_pack(target, pack.pack_id)?;
                }
                pool.meta.finish_pack_cleanup(pack.pack_id)?;
            }
            EvacuationItem::Parity(index) => {
                let group = &plan.groups[*index];
                let offset = copy_evacuation_parity(pool, &backend, group, destination, mask)?;
                check_cancel(cancel)?;
                verify_replacement(pool)?;
                pool.meta
                    .commit_member_parity(group.id, target, destination, offset)?;
            }
        }
        progress.moved_bytes += evacuation_bytes(&item, &plan.groups);
        on_progress(progress);
    }
    check_cancel(cancel)?;
    verify_replacement(pool)?;
    backend.shutdown()?;
    let root = root.unwrap_or_else(|| Path::new(""));
    pool.meta.forget_member(target, root)?;
    pool.meta.sync()?;
    if let Some(index) = pool.members.iter().position(|(disk, _, _)| *disk == target) {
        pool.members.remove(index);
        drop(pool.locks.remove(index));
    }
    cleanup_retired(pool, target, root)?;
    Ok(progress)
}

fn evacuation_bytes(item: &EvacuationItem, groups: &[Group]) -> u64 {
    match item {
        EvacuationItem::Stripe(stripe) => stripe.source.stored_len as u64,
        EvacuationItem::Pack(pack) => pack.physical_len(),
        EvacuationItem::Parity(index) => (groups[*index].size + parity::HEADER_LEN) as u64,
    }
}

fn read_evacuation_stripe(
    pool: &LockedPool,
    key: StripeKey,
    extent: StripeExtent,
    mask: Option<PayloadMask>,
) -> Result<(Option<[u8; STRIPE_HEADER_LEN]>, Vec<u8>)> {
    let file = key.0;
    let (_, root, _) = pool
        .members
        .iter()
        .find(|(disk, _, _)| *disk as usize == extent.disk_idx)
        .ok_or_else(|| {
            PoolError::MemberMismatch(format!("member {} is unavailable", extent.disk_idx))
        })?;
    (|| -> std::io::Result<_> {
        let mut shard = fs::File::open(shard_path(root, file))?;
        let header = shard_frame::read_extent_header(&mut shard, file, key.1, extent)?;
        let mut payload = vec![0; extent.stored_len];
        shard.seek(SeekFrom::Start(extent.disk_offset))?;
        shard.read_exact(&mut payload)?;
        if let Some(header) = header {
            let frame = [header.as_slice(), &payload].concat();
            shard_frame::verify_extent_frame(&frame, file, key.1, extent, mask.is_some())?;
        } else if pool.manifest.raid_mode == RaidMode::Raid5
            || !shard_frame::read_hint(&mut shard, file)?.is_empty()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "missing or invalid stripe frame header",
            ));
        }
        Ok((header, payload))
    })()
    .map_err(|err| member_io(extent.disk_idx, err))
}

fn read_parity_operand(
    pool: &LockedPool,
    key: StripeKey,
    extent: StripeExtent,
    mask: Option<PayloadMask>,
) -> Result<Vec<u8>> {
    let size = pool.manifest.stripe_size;
    let mut plain = vec![0; size];
    if extent.codec != StoredCodec::Zero {
        let (_, mut payload) = read_evacuation_stripe(pool, key, extent, mask)?;
        if let Some(mask) = mask {
            mask.apply(DOMAIN_STRIPE, key.0, key.1, 0, &mut payload);
        }
        crate::compress::decompress_stripe(extent.codec, &payload, size, &mut plain)?;
    }
    Ok(plain)
}

fn validate_evacuation_group(pool: &LockedPool, group: &Group) -> Result<()> {
    let mut disks = BTreeSet::from([group.disk as usize]);
    if group.size != pool.manifest.stripe_size
        || group.stripes.is_empty()
        || group
            .stripes
            .iter()
            .any(|(_, extent)| !disks.insert(extent.disk_idx) || extent.stored_len > group.size)
    {
        return Err(PoolError::InvalidPoolState(format!(
            "invalid parity group {}",
            group.id
        )));
    }
    Ok(())
}

fn reconstruct_evacuation_stripe(
    pool: &LockedPool,
    backend: &FsDiskBackend,
    group: &Group,
    missing: StripeKey,
    mask: Option<PayloadMask>,
) -> Result<Vec<u8>> {
    validate_evacuation_group(pool, group)?;
    let frame = backend.read_parity(group.disk, group.offset, parity::HEADER_LEN + group.size)?;
    let mut data = group.decode(frame, mask)?;
    for &(key, extent) in group.stripes.iter().filter(|(key, _)| *key != missing) {
        parity::xor_into(&mut data, &read_parity_operand(pool, key, extent, mask)?);
    }
    Ok(data)
}

fn copy_evacuation_stripe(
    pool: &mut LockedPool,
    backend: &FsDiskBackend,
    stripe: &EvacuationStripe,
    groups: &[Group],
    destination: u32,
    mask: Option<PayloadMask>,
    dirty: bool,
) -> Result<StripeExtent> {
    let (file, index) = stripe.key;
    let mut extent = StripeExtent {
        disk_idx: destination as usize,
        ..stripe.source
    };
    if extent.stored_len == 0 {
        return Ok(extent);
    }
    let (mut header, payload) = match read_evacuation_stripe(pool, stripe.key, stripe.source, mask)
    {
        Ok(frame) => frame,
        Err(error) => {
            let Some(plain) = stripe.groups.iter().find_map(|&group| {
                reconstruct_evacuation_stripe(pool, backend, &groups[group], stripe.key, mask).ok()
            }) else {
                return Err(error);
            };
            let mut payload = plain;
            if let Some(mask) = mask {
                mask.apply(DOMAIN_STRIPE, file, index, 0, &mut payload);
            }
            extent.codec = StoredCodec::Raw;
            extent.stored_len = payload.len();
            // A historical frame is never advertised as a new logical write.
            let header = shard_frame::encode_pool_stripe_header(
                shard_frame::pool_fingerprint(&pool.manifest.pool_id),
                file,
                index,
                stripe.source.write_gen.max(1),
                extent.codec,
                mask.is_some(),
                &payload,
            );
            (Some(header), payload)
        }
    };
    if let Some(header) = &mut header {
        extent.write_gen = if stripe.live && !dirty {
            let write_gen = pool.meta.allocate_write_gens(1)?;
            shard_frame::set_header_write_gen(header, write_gen);
            write_gen
        } else {
            shard_frame::header_write_gen(header)
        };
    }
    let (_, root, _) = pool
        .members
        .iter()
        .find(|(disk, _, _)| *disk == destination)
        .unwrap();
    let offset = shard_len(root, file, extent.disk_idx)?;
    let mut bytes = if offset == 0 && header.is_some() {
        stripe_hint(pool, file)?
    } else {
        Vec::new()
    };
    if extent.stored_len > stripe.source.stored_len {
        let (total, free) = crate::pool::disk_space(root)?;
        let available =
            free.saturating_sub(crate::pool::reserved(total, pool.manifest.reserve_percent));
        let required = bytes.len() as u64 + move_frame_len(extent);
        if required > available {
            return Err(PoolError::OutOfSpace(format!(
                "reconstructed stripe needs {required} bytes on member {destination}, {available} available"
            )));
        }
    }
    if let Some(header) = header {
        bytes.extend_from_slice(&header);
    }
    extent.disk_offset = offset + bytes.len() as u64;
    bytes.extend_from_slice(&payload);
    let len = bytes.len();
    write_relocation_batch(
        pool,
        backend,
        &BTreeMap::from([(file, vec![DiskWriteOp {
            disk_idx: extent.disk_idx,
            shard_offset: offset,
            buf_offset: 0,
            len,
        }])]),
        bytes,
    )?;
    Ok(extent)
}

fn write_relocation_batch(
    pool: &mut LockedPool,
    backend: &FsDiskBackend,
    writes: &BTreeMap<u64, Vec<DiskWriteOp>>,
    data: Vec<u8>,
) -> Result<()> {
    let mut starts = BTreeMap::new();
    for (&file, ops) in writes {
        for op in ops {
            starts.entry((file, op.disk_idx)).or_insert(op.shard_offset);
        }
    }
    pool.meta.begin_relocation(&starts.keys().copied().collect::<Vec<_>>())?;
    let data = Arc::new(data);
    let verified = (|| {
        backend.write_batch(
            writes.iter().map(|(&file, ops)| (file, ops.as_slice())),
            Arc::clone(&data),
        )?;
        backend.flush_all()?;
        let mut actual = Vec::new();
        for (&file, ops) in writes {
            for op in ops {
                let index = backend.member_ids().binary_search(&op.disk_idx).unwrap();
                let path = shard_path(&pool.members[index].1, file);
                let verify = (|| -> std::io::Result<()> {
                    let mut shard = fs::File::open(path)?;
                    shard.seek(SeekFrom::Start(op.shard_offset))?;
                    actual.resize(op.len, 0);
                    shard.read_exact(&mut actual)?;
                    #[cfg(test)]
                    maintenance_hook(MaintenanceHook::RelocationRead(&mut actual));
                    if actual.len() != op.len {
                        return Err(std::io::ErrorKind::UnexpectedEof.into());
                    }
                    if actual != data[op.buf_offset..op.buf_offset + op.len] {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData, "stripe reread differs",
                        ));
                    }
                    Ok(())
                })();
                verify.map_err(|error| member_io(op.disk_idx, error))?;
            }
        }
        Ok::<_, PoolError>(())
    })();
    if let Err(error) = verified {
        let cleanup = (|| {
            for ((file, disk), offset) in starts {
                backend.truncate_shard(file, disk, offset)?;
            }
            backend.flush_all()?;
            pool.meta.clear_relocations()
        })();
        if let Err(cleanup) = cleanup {
            // Retain the journal for recovery when rollback cannot finish.
            return Err(PoolError::InvalidPoolState(format!(
                "{error}; relocation rollback failed: {cleanup}"
            )));
        }
        return Err(error);
    }
    Ok(())
}

fn copy_evacuation_parity(
    pool: &LockedPool,
    backend: &FsDiskBackend,
    group: &Group,
    dest: u32,
    mask: Option<PayloadMask>,
) -> Result<u64> {
    validate_evacuation_group(pool, group)?;
    let len = parity::HEADER_LEN + group.size;
    let frame = backend
        .read_parity(group.disk, group.offset, len)
        .and_then(|frame| {
            group.verify(&frame)?;
            Ok(frame)
        })
        .or_else(|_| -> Result<_> {
            let mut plain = vec![0; group.size];
            for &(key, extent) in &group.stripes {
                parity::xor_into(&mut plain, &read_parity_operand(pool, key, extent, mask)?);
            }
            let frame = group.clone().frame(plain, mask);
            group.verify(&frame)?;
            Ok(frame)
        })?;
    let offset = backend.append_parity(dest, frame)?;
    group.verify(&backend.read_parity(dest, offset, len)?)?;
    Ok(offset)
}

fn check_cancel(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    Ok(())
}

fn check_plan_cancel(cancel: &AtomicBool, index: usize) -> Result<()> {
    if index.is_multiple_of(256) {
        #[cfg(test)]
        maintenance_hook(MaintenanceHook::Planning(index));
        check_cancel(cancel)?;
    }
    Ok(())
}

fn cleanup_retired(pool: &LockedPool, id: u32, root: &Path) -> Result<()> {
    let roots: Vec<_> = pool
        .members
        .iter()
        .filter(|(member_id, _, state)| *member_id != id && *state == MemberState::Active)
        .map(|(id, root, _)| (*id, root.clone()))
        .collect();
    let mask = pool
        .manifest
        .payload_mask_key
        .as_deref()
        .map(PayloadMask::from_hex)
        .transpose()?;
    crate::meta_backup::backup_before_retirement(
        &pool.meta,
        &pool.meta_dir,
        &roots,
        id,
        mask.as_ref(),
    )?;
    if root.as_os_str().is_empty() {
        return pool.meta.finish_retirement(id);
    }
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
    let (plan, pack_plan) = plan_rebalance(pool, space, cancel)?;
    let mut progress = TransferProgress {
        total_stripes: plan.len() as u64,
        total_bytes: plan
            .iter()
            .map(|m| m.source.stored_len as u64)
            .chain(pack_plan.iter().map(|m| m.source.physical_len()))
            .sum(),
        ..Default::default()
    };
    let mask = pool
        .manifest
        .payload_mask_key
        .as_deref()
        .map(PayloadMask::from_hex)
        .transpose()?;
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
        mask.as_ref(),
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

fn plan_rebalance(
    pool: &LockedPool,
    space: &[MemberSpace],
    cancel: &AtomicBool,
) -> Result<(Vec<Move>, Vec<PackMove>)> {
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
        return Ok((Vec::new(), Vec::new()));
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
    for (index, (key, source)) in pool.meta.all_extents().enumerate() {
        check_plan_cancel(cancel, index)?;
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
    for (index, source) in pool.meta.all_small_packs()?.into_iter().enumerate() {
        check_plan_cancel(cancel, index)?;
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
    check_cancel(cancel)?;
    Ok((plan, pack_plan))
}

fn planned_rebalance_bytes(pool: &LockedPool, plan: &[Move], packs: &[PackMove]) -> Result<u64> {
    let mut required = packs.iter().map(|movement| movement.source.physical_len()).sum::<u64>();
    let mut overhead = MoveOverhead::default();
    for movement in plan {
        let file = movement.key.0;
        let extras = overhead.for_stripe(pool, file, movement.source, std::iter::once(movement.destination))?;
        required += move_frame_len(movement.source) + extras.get(&movement.destination).copied().unwrap_or(0);
        overhead.assigned(file, movement.source, movement.destination);
    }
    Ok(required)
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
    let dirty: BTreeSet<_> = pool.meta.dirty_keys()?.into_iter().collect();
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
                    shard_frame::verify_extent_frame(
                        &data[frame_start..],
                        file, stripe, source, pool.manifest.payload_mask_key.is_some(),
                    )
                    .map_err(|error| member_io(source.disk_idx, error))?;
                    extent.write_gen = shard_frame::header_write_gen(&data[frame_start..payload_start]);
                    if !dirty.contains(&(file, stripe)) {
                        framed.push((extents.len(), frame_start..payload_start));
                    }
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
            for (index, (extent_index, header)) in framed.into_iter().enumerate() {
                let write_gen = first + index as u64;
                shard_frame::set_header_write_gen(&mut data[header], write_gen);
                extents[extent_index].1.write_gen = write_gen;
            }
        }
        if !writes.is_empty() {
            write_relocation_batch(pool, backend, &writes, data)?;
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
    mask: Option<&PayloadMask>,
    progress: &mut TransferProgress,
    on_progress: &mut impl FnMut(TransferProgress),
    cancel: &AtomicBool,
) -> Result<()> {
    for movement in plan {
        check_cancel(cancel)?;
        execute_pack_move(meta, backend, movement, mask, || {
            backend.read_pack(movement.destination, movement.source.pack_id)
        })?;
        progress.moved_bytes += movement.source.physical_len();
        on_progress(*progress);
    }
    check_cancel(cancel)
}

fn execute_pack_move(
    meta: &mut MetaStore,
    backend: &FsDiskBackend,
    movement: &PackMove,
    mask: Option<&PayloadMask>,
    reread_destination: impl FnOnce() -> Result<Vec<u8>>,
) -> Result<()> {
    let pack = movement.source;
    copy_pack(meta, backend, movement, pack.disk_idx, mask, reread_destination)?;
    // The durable index update journals the old location for recovery.
    meta.update_pack_disk(pack.pack_id, movement.destination)?;
    backend.delete_pack(pack.disk_idx, pack.pack_id)?;
    meta.finish_pack_cleanup(pack.pack_id)?;
    Ok(())
}

fn copy_pack(
    meta: &MetaStore,
    backend: &FsDiskBackend,
    movement: &PackMove,
    old_disk: u32,
    mask: Option<&PayloadMask>,
    reread_destination: impl FnOnce() -> Result<Vec<u8>>,
) -> Result<()> {
    let pack = movement.source;
    let entries = meta.list_pack_entries(pack.pack_id)?;
    let validate = |bytes| -> Result<()> {
        let decoded = pack::verify_pack_bytes(pack, bytes, mask)?;
        for &entry in &entries {
            pack::verify_pack_entry(&decoded.toc, entry)?;
        }
        Ok(())
    };
    let source_error = |error| {
        pack_move_error(
            meta,
            pack.pack_id,
            &entries,
            "source verification failed",
            error,
        )
    };
    let read_verified = |disk| {
        let bytes = backend.read_pack(disk, pack.pack_id)?;
        validate(bytes.clone())?;
        Ok::<_, PoolError>(bytes)
    };
    let source = read_verified(old_disk).or_else(|original| {
        [Some(pack.disk_idx), pack.replica_disk_idx].into_iter().flatten()
            .find(|&disk| disk != old_disk)
            .map_or(Err(original), read_verified)
    }).map_err(source_error)?;

    let source = Arc::new(source);
    backend.write_pack(movement.destination, pack.pack_id, Arc::clone(&source))?;
    let verified = reread_destination().and_then(|bytes| {
        if bytes != *source {
            return Err(PoolError::InvalidPoolState("bytes differ from source".into()));
        }
        validate(bytes)?;
        Ok(())
    });
    if let Err(error) = verified {
        let _ = backend.delete_pack(movement.destination, pack.pack_id);
        return Err(pack_move_error(
            meta,
            pack.pack_id,
            &entries,
            "destination reread verification failed",
            error,
        ));
    }

    Ok(())
}

fn pack_move_error(
    meta: &MetaStore,
    pack_id: u64,
    entries: &[SmallPackEntry],
    stage: &str,
    error: PoolError,
) -> PoolError {
    let files = entries
        .iter()
        .map(|entry| {
            let file_id = entry.file_id;
            match meta.node_path(file_id) {
                Ok(path) => format!("file {file_id} ({path})"),
                Err(_) => format!("file {file_id}"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    PoolError::InvalidPoolState(format!("pack {pack_id} {stage}: {error}. Affected files: [{files}]"))
}

fn reclaim_sources(
    pool: &mut LockedPool,
    backend: &FsDiskBackend,
    cancel: &AtomicBool,
) -> Result<u64> {
    check_cancel(cancel)?;
    let dirty: BTreeSet<_> = pool.meta.dirty_keys()?.into_iter().collect();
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
                let refresh = before
                    .iter()
                    .filter(|(key, _)| !dirty.contains(key))
                    .count();
                let mut gens = pool.meta.allocate_write_gens(refresh)?..;
                let plan =
                    compaction_plan(&pool.members[index].1, file, disk, before, |key, _| {
                        (!dirty.contains(&key)).then(|| gens.next().unwrap())
                    })?;
                check_cancel(cancel)?;
                pool.meta.begin_compaction(file, disk)?;
                let copied = backend.prepare_compact_offline(file, disk, &plan.ranges, cancel);
                if cancel.load(Ordering::Acquire) {
                    backend.discard_compact(file, disk)?;
                    pool.meta.clear_compaction(file, disk)?;
                    return Err(PoolError::Cancelled);
                }
                copied?;
                pool.meta.prepare_compaction(file, disk, &plan.extents, &[])?;
                #[cfg(test)]
                maintenance_hook(MaintenanceHook::CompactionCommitted);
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

    #[test]
    fn replacement_replays_pending_deletes_before_evacuating() {
        for failed in [0u32, 1] {
            let dir = tempfile::tempdir().unwrap();
            let (meta, roots) = init(dir.path(), 2);
            let pool = PoolEngine::open(&roots).unwrap();
            let victim = write(&pool, "victim", &vec![37; 4 * STRIPE]);
            pool.shutdown().unwrap();

            let survivor = roots[1 - failed as usize].clone();
            let survivor_shard = shard_path(&survivor, victim);
            assert!(survivor_shard.is_file());
            let replacement = dir.path().join("new");
            let survivor_log = survivor.join("data/file_meta.log");
            let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
            let entry = offline.meta.stat_path("victim").unwrap();
            let mask = offline.manifest.payload_mask_key.as_deref()
                .map(PayloadMask::from_hex).transpose().unwrap();
            let (_, cleanup, frames) = offline.meta.delete_file_with_log(
                entry, &Default::default(), (0, Some(1)), mask, false, false,
            ).unwrap();
            assert!(cleanup);
            if failed == 1 {
                // The manifest was published, but the member row was never committed.
                prepare_replacement_intent(&offline, &replacement);
            }
            drop(offline);

            let target = MemberTarget::Id(failed);
            let connected = [survivor.clone()];
            assert!(matches!(
                lock_pool_for_replacement(&connected, &meta).unwrap().replay_pending_deletes(),
                Err(PoolError::MemberMismatch(message))
                    if message == format!("unpublished deletion requires member {failed}")
            ));
            let prior_log = fs::read(&survivor_log).unwrap();
            PoolEngine::preflight_replace_member(&meta, &connected, target.clone(), &replacement)
                .unwrap();
            {
                let (pool, _, _) = lock_replacement(&meta, &connected, &replacement).unwrap();
                let pending = pool.meta.pending_delete_log().unwrap().unwrap();
                assert_eq!(pending.targets, (0, Some(1)));
                assert_eq!(pending.frames, frames);
                assert_eq!(pool.meta.members().unwrap().len(), 2);
                assert_eq!(fs::read(&survivor_log).unwrap(), prior_log);
            }

            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt as _;

                // Permit the version scan, then fail the survivor's append.
                let read_only = fs::OpenOptions::new().read(true).share_mode(1)
                    .open(&survivor_log).unwrap();
                assert!(matches!(
                    PoolEngine::replace_member(
                        &meta, &connected, target.clone(), &replacement, false,
                        |_| panic!("evacuation ran before log publication"),
                    ),
                    Err(PoolError::Io(error)) if error.raw_os_error() == Some(32)
                ));
                drop(read_only);

                let (pool, _, _) = lock_replacement(&meta, &connected, &replacement).unwrap();
                let pending = pool.meta.pending_delete_log().unwrap().unwrap();
                let targets = if failed == 0 { (2, Some(1)) } else { (0, Some(2)) };
                assert_eq!(pending.targets, targets);
                assert_eq!(pending.frames, frames);
                assert_eq!(pool.meta.members().unwrap().len(), 3);
                assert!(pool.meta.retirements().unwrap().is_empty());
                assert!(survivor_shard.is_file());
                assert_eq!(fs::read(&survivor_log).unwrap(), prior_log);
                assert!(fs::read(replacement.join("data/file_meta.log")).unwrap()
                    .ends_with(&frames.concat()));
            }

            let report = PoolEngine::replace_member(
                &meta, &connected, target, &replacement, false, |_| {},
            ).unwrap();
            assert_eq!(report.removed_member_id, Some(failed));
            for root in [&survivor, &replacement] {
                let (records, _) = crate::recovery_log::scan_recovery_log(root, mask).unwrap();
                assert!(records.iter().any(|record| record.file_id == victim
                    && matches!(record.op, crate::recovery_log::Operation::Delete)));
            }
            let roots = [survivor, replacement];
            let pool = lock_pool_for_replacement(&roots, &meta).unwrap();
            assert!(pool.meta.pending_delete_log().unwrap().is_none());
            drop(pool);
            PoolEngine::open(&roots).unwrap().shutdown().unwrap();
            assert!(!survivor_shard.exists());
        }
    }

    fn prepare_replacement_intent(pool: &LockedPool, replacement: &Path) {
        pool.meta.durable_maintenance().unwrap();
        prepare_root(replacement, false).unwrap();
        let root = canonicalize(replacement).unwrap();
        let mut manifest = pool.manifest.clone();
        manifest.member_id = pool.meta.next_member_id().unwrap();
        pool.meta.begin_add(manifest.member_id, &root).unwrap();
        write_manifest(&root, &manifest).unwrap();
    }

    #[test]
    fn replacement_rejects_an_unavailable_delete_target_before_registration() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, roots) = init(dir.path(), 2);
        let mut pool = lock_pool(&roots, Some(&meta)).unwrap();
        let victim = pool.meta.create("victim", crate::NodeKind::File, 0).unwrap();
        // An unavailable publication target other than the selected failed ID.
        pool.meta.delete_file_with_log(
            victim, &Default::default(), (0, Some(99)), None, false, false,
        ).unwrap();
        drop(pool);

        let replacement = dir.path().join("new");
        let connected = &roots[1..];
        assert!(matches!(
            PoolEngine::replace_member(
                &meta, connected, MemberTarget::Id(0), &replacement, false, |_| {},
            ),
            Err(PoolError::MemberMismatch(message))
                if message == "unpublished deletion requires member 99"
        ));
        assert!(!replacement.exists());
        let (pool, _, _) = lock_replacement(&meta, connected, &replacement).unwrap();
        assert_eq!(pool.meta.pending_delete_targets().unwrap(), Some((0, Some(99))));
        assert_eq!(pool.meta.members().unwrap().len(), 2);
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
    fn relocation_rejects_short_and_mismatched_destination_reads() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, roots) = init(dir.path(), 2);
        let pool = PoolEngine::open(&roots).unwrap();
        let bytes = vec![0xa2; 8 * STRIPE];
        let id = write(&pool, "relocate", &bytes);
        pool.shutdown().unwrap();
        let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
        let backend = maintenance_backend(&mut offline).unwrap();
        let key = (id, 0);
        let source = offline.meta.extent(key).unwrap();
        let destination = 1 - source.disk_idx;
        let path = shard_path(&roots[destination], id);
        let original_destination = fs::read(&path).ok();
        let original_source = fs::read(shard_path(&roots[source.disk_idx], id)).unwrap();
        for short in [false, true] {
            MAINTENANCE_HOOK.with_borrow_mut(|hook| *hook = Some(Box::new(move |event| {
                if let MaintenanceHook::RelocationRead(bytes) = event {
                    if short {
                        bytes.pop();
                    } else {
                        bytes[0] ^= 1;
                    }
                }
            })));
            let mut progress = TransferProgress::default();
            let result = execute_moves(
                &mut offline, &backend, &[Move { key, source, destination }], true,
                &mut progress, &mut |_| panic!("failed relocation reported progress"),
                &AtomicBool::new(false),
            );
            MAINTENANCE_HOOK.with_borrow_mut(|hook| *hook = None);
            let expected = if short { std::io::ErrorKind::UnexpectedEof } else { std::io::ErrorKind::InvalidData };
            assert!(matches!(result, Err(PoolError::Io(error)) if error.kind() == expected));
            assert_eq!((progress.moved_stripes, progress.moved_bytes), (0, 0));
            assert_eq!(offline.meta.extent(key), Some(source));
            assert!(offline.meta.relocations().unwrap().is_empty());
            assert!(offline.meta.reclaims().unwrap().is_empty());
            assert_eq!(fs::read(&path).ok(), original_destination);
            assert_eq!(fs::read(shard_path(&roots[source.disk_idx], id)).unwrap(), original_source);
        }
        drop(backend);
        drop(offline);
        let pool = PoolEngine::open(&roots).unwrap();
        read(&pool, id, &bytes);
        pool.shutdown().unwrap();
    }

    #[test]
    fn maintenance_cancellation_preserves_plans_and_compaction_commit_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member0"), dir.path().join("member1")];
        let meta = dir.path().join("ssd");
        PoolEngine::init(&roots, PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            compression: crate::CompressionCodec::None,
            reserve_percent: 0,
            ..Default::default()
        }).unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let bytes = vec![0xa7; STRIPE * 320];
        let id = write(&pool, "compact", &bytes);
        pool.shutdown().unwrap();
        let mut offline = lock_pool(&roots, Some(&meta)).unwrap();
        let backend = maintenance_backend(&mut offline).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let initial: Vec<_> = offline.meta.all_extents().collect();
        assert!(initial.len() > 256);
        let members = [capacity(0, &roots[0], 5_000_000, 4_000_000), capacity(1, &roots[1], 8_000_000, 0)];
        let volume = maintenance_space(&offline, &evacuation_members(&offline, 0)).unwrap();
        for evacuation in [false, true] {
            let signal = cancel.clone();
            MAINTENANCE_HOOK.with_borrow_mut(|hook| *hook = Some(Box::new(move |event| {
                if let MaintenanceHook::Planning(256) = event {
                    signal.store(true, Ordering::Release);
                }
            })));
            let result = if evacuation {
                plan_evacuation(&offline, 0, &volume, None, &cancel).map(|_| ())
            } else {
                plan_rebalance(&offline, &members, &cancel).map(|_| ())
            };
            MAINTENANCE_HOOK.with_borrow_mut(|hook| *hook = None);
            assert!(matches!(result, Err(PoolError::Cancelled)));
            assert_eq!(offline.meta.all_extents().collect::<Vec<_>>(), initial);
            assert!(offline.meta.relocations().unwrap().is_empty());
            cancel.store(false, Ordering::Release);
        }
        let (key, source) = initial[0];
        let disk = source.disk_idx;
        execute_moves(
            &mut offline, &backend, &[Move { key, source, destination: 1 - disk }], true,
            &mut TransferProgress::default(), &mut |_| {}, &cancel,
        ).unwrap();
        let path = shard_path(&roots[disk], id);
        let temp = path.with_extension("shd.compact");
        let original = fs::read(&path).unwrap();
        assert!(original.len() > 256 * 1024);
        let extents: Vec<_> = offline.meta.all_extents().collect();
        let signal = cancel.clone();
        let partial = temp.clone();
        crate::io::COMPACT_CHUNK_HOOK.with_borrow_mut(|hook| *hook = Some(Box::new(move || {
            assert!(fs::metadata(&partial).unwrap().len() > 0);
            signal.store(true, Ordering::Release);
        })));
        let result = reclaim_sources(&mut offline, &backend, &cancel);
        crate::io::COMPACT_CHUNK_HOOK.with_borrow_mut(|hook| *hook = None);
        assert!(matches!(result, Err(PoolError::Cancelled)));
        assert!(!temp.exists());
        assert_eq!(fs::read(&path).unwrap(), original);
        assert_eq!(offline.meta.all_extents().collect::<Vec<_>>(), extents);
        assert_eq!(offline.meta.reclaims().unwrap(), [(id, disk)]);
        assert!(offline.meta.compactions().unwrap().is_empty());

        cancel.store(false, Ordering::Release);
        let signal = cancel.clone();
        MAINTENANCE_HOOK.with_borrow_mut(|hook| *hook = Some(Box::new(move |event| {
            if let MaintenanceHook::CompactionCommitted = event {
                signal.store(true, Ordering::Release);
            }
        })));
        let result = reclaim_sources(&mut offline, &backend, &cancel);
        MAINTENANCE_HOOK.with_borrow_mut(|hook| *hook = None);
        assert!(matches!(result, Err(PoolError::Cancelled)));
        assert!(!temp.exists());
        assert!(fs::metadata(&path).unwrap().len() < original.len() as u64);
        assert!(offline.meta.reclaims().unwrap().is_empty());
        assert!(offline.meta.compactions().unwrap().is_empty());
        drop(backend);
        drop(offline);
        let pool = PoolEngine::open(&roots).unwrap();
        let mut actual = vec![0; bytes.len()];
        assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), bytes.len());
        assert_eq!(pack::crc32(&actual), pack::crc32(&bytes));
        assert_eq!(actual, bytes);
        pool.shutdown().unwrap();
    }

    #[test]
    fn destination_reread_failure_preserves_pack_location_and_cleans_the_copy() {
        let dir = tempfile::tempdir().unwrap();
        let (meta_dir, roots) = init(dir.path(), 2);
        let pool = PoolEngine::open(&roots).unwrap();
        let file = write(&pool, "small", &[0x55; STRIPE / 2]);
        pool.shutdown().unwrap();

        let mut locked = lock_pool(&roots, Some(&meta_dir)).unwrap();
        let backend = maintenance_backend(&mut locked).unwrap();
        let mask = PayloadMask::from_hex(locked.manifest.payload_mask_key.as_deref().unwrap())
            .unwrap();
        let pack_id = locked.meta.get_small_pack_entry(file).unwrap().unwrap().pack_id;
        let source = locked.meta.small_pack(pack_id).unwrap();
        let destination = 1 - source.disk_idx;
        let movement = PackMove { source, destination };
        let source_path = pack::pack_path(&roots[source.disk_idx as usize], pack_id);
        let dest_path = pack::pack_path(&roots[destination as usize], pack_id);
        let original = fs::read(&source_path).unwrap();

        for corrupt_bytes in [true, false] {
            let error = execute_pack_move(&mut locked.meta, &backend, &movement, Some(&mask), || {
                assert_eq!(fs::read(&dest_path).unwrap(), original);
                if corrupt_bytes {
                    let mut changed = original.clone();
                    *changed.last_mut().unwrap() ^= 1;
                    fs::write(&dest_path, changed).unwrap();
                    backend.read_pack(destination, pack_id)
                } else {
                    Err(std::io::Error::other("injected destination read failure").into())
                }
            })
            .unwrap_err();
            let PoolError::InvalidPoolState(message) = error else {
                panic!("{error}");
            };
            assert!(message.contains(&format!("pack {pack_id} destination reread verification failed")));
            assert!(message.contains(&format!("file {file} (small)")));
            assert!(message.contains(if corrupt_bytes {
                "bytes differ from source"
            } else {
                "injected destination read failure"
            }));
            assert_eq!(locked.meta.small_pack(pack_id).unwrap().disk_idx, source.disk_idx);
            assert!(locked.meta.pending_pack_cleanups().unwrap().is_empty());
            assert_eq!(fs::read(&source_path).unwrap(), original);
            assert!(!dest_path.exists());
        }
        backend.shutdown().unwrap();
    }

    #[test]
    fn pack_move_rejects_a_v2_file_offset_mismatch_before_copying() {
        let dir = tempfile::tempdir().unwrap();
        let (meta_dir, roots) = init(dir.path(), 2);
        let pool = PoolEngine::open(&roots).unwrap();
        let file = write(&pool, "small", &[0x55; STRIPE / 2]);
        pool.shutdown().unwrap();

        let mut locked = lock_pool(&roots, Some(&meta_dir)).unwrap();
        let backend = maintenance_backend(&mut locked).unwrap();
        let mask = PayloadMask::from_hex(locked.manifest.payload_mask_key.as_deref().unwrap())
            .unwrap();
        let pack_id = locked.meta.get_small_pack_entry(file).unwrap().unwrap().pack_id;
        let source = locked.meta.small_pack(pack_id).unwrap();
        let destination = 1 - source.disk_idx;
        let movement = PackMove { source, destination };
        locked.meta.conn.execute(
            "UPDATE small_pack_entries SET file_offset = file_offset + 1 WHERE file_id = ?1",
            [file],
        ).unwrap();

        let error = execute_pack_move(&mut locked.meta, &backend, &movement, Some(&mask), || {
            panic!("mismatched source should be rejected before the copy")
        }).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("source verification failed"), "{message}");
        assert!(message.contains("TOC does not match"), "{message}");
        assert!(!pack::pack_path(&roots[destination as usize], pack_id).exists());
        assert_eq!(locked.meta.small_pack(pack_id).unwrap().disk_idx, source.disk_idx);
        assert!(locked.meta.pending_pack_cleanups().unwrap().is_empty());
        backend.shutdown().unwrap();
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
        // Each path component is limited to 255 UTF-16 units (PLAN2 item 08), so
        // build the long logical path from nested maximum-length directories.
        let component = "n".repeat(255);
        let mut name = String::new();
        for _ in 0..120 {
            name.push_str(&component);
            pool.create_dir(&name, 0).unwrap();
            name.push('\\');
        }
        name.push_str(&component);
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
