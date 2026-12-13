use super::scrub::scrub_lane;
use super::*;
use crate::meta::{SmallPackEntry, SmallPackRecord};
use crate::pack::{self, PackFile, HEADER_LEN};

const SMALL_PACK_TARGET_RAW_BYTES: usize = 4 * 1024 * 1024;
const SMALL_PACK_BACKPRESSURE_FILES: u64 = 2000;
const SMALL_PACK_BACKPRESSURE_BYTES: u64 = 128 * 1024 * 1024;
const SMALL_PACK_MIN_BATCH_BYTES: u64 = 512 * 1024;
const SMALL_PACK_MAX_IDLE_NS: i64 = 300_000_000_000;
const WRITE_THROUGH_PACK_GRACE_NS: i64 = 2_000_000_000;
// Each TOC entry takes at least 42 bytes, so this can fill a pack even with tiny files.
const CANDIDATE_LIMIT: usize = 100 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackProtectionStatus {
    pub configured_replication: u8,
    pub supported_max_replication: u8,
    pub target_replication: u8,
    pub effective_replication: u8,
    pub total_packs: usize,
    pub under_replicated_packs: usize,
    pub config_exceeds_supported: bool,
    pub insufficient_members: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackReReplicationReport {
    pub checked_packs: usize,
    pub replicated_packs: usize,
    pub failed_packs: Vec<u64>,
    pub remaining_under_replicated: usize,
}

#[derive(Default)]
pub(super) struct PackLoad {
    result: Mutex<Option<Result<Arc<Vec<u8>>>>>,
    ready: Condvar,
}

#[derive(Default)]
pub(super) struct PackLoads {
    active: Mutex<BTreeMap<u64, Arc<PackLoad>>>,
    changed: Condvar,
}

impl PackLoads {
    pub(super) fn wait_until_empty(&self) {
        let active = self.active.lock().unwrap();
        drop(
            self.changed
                .wait_while(active, |active| !active.is_empty())
                .unwrap(),
        );
    }
}

pub(super) struct PackLoadGuard {
    pack_id: u64,
    load: Arc<PackLoad>,
    loads: Arc<PackLoads>,
    finished: bool,
}

impl PackLoadGuard {
    fn unregister(&self) {
        self.loads.active.lock().unwrap().remove(&self.pack_id);
        self.load.ready.notify_all();
        self.loads.changed.notify_all();
    }

    fn finish(mut self, result: &Result<Arc<Vec<u8>>>) {
        *self.load.result.lock().unwrap() =
            Some(result.as_ref().map(Arc::clone).map_err(copy_pack_error));
        self.unregister();
        self.finished = true;
    }
}

impl Drop for PackLoadGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.load.result.lock().unwrap().get_or_insert_with(|| {
                Err(PoolError::InvalidPoolState("pack load aborted".into()))
            });
            // A leader may be dropped while its caller still holds State.
            self.unregister();
        }
    }
}

pub(super) enum PackBuffer {
    Cached(Arc<Vec<u8>>),
    Loading(Arc<PackLoad>),
    Leader(SmallPackRecord, PackLoadGuard),
}

struct PackingFiles<'a> {
    shared: &'a Shared,
    ids: Vec<u64>,
}

impl Drop for PackingFiles<'_> {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap();
        for id in &self.ids {
            state.packing_files.remove(id);
        }
        self.shared.changed.notify_all();
    }
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PackTestEvent {
    Read,
    Write,
    JoinRead,
    PinWait,
}

#[cfg(test)]
pub(super) type PackTestHook = Arc<dyn Fn(PackTestEvent) + Send + Sync>;

#[cfg(test)]
#[path = "../tests/phase1/pack_concurrency.rs"]
mod concurrency_tests;

impl Shared {
    fn writable_pack_members(&self) -> impl Iterator<Item = usize> + '_ {
        self.backend
            .member_ids()
            .iter()
            .copied()
            .filter(|&disk| self.backend.is_writable(disk))
    }

    fn live_packs(&self) -> Result<Vec<SmallPackRecord>> {
        let mut packs = self.lock_open()?.meta().all_small_packs()?;
        packs.retain(|pack| pack.live_count > 0);
        Ok(packs)
    }

    fn pack_protection(&self, packs: &[SmallPackRecord]) -> PackProtectionStatus {
        let configured_replication = self.pack_replication;
        let target_replication =
            configured_replication.clamp(MIN_PACK_REPLICATION, MAX_PACK_REPLICATION);
        let writable_members = self.writable_pack_members().count();
        let under_replicated_packs = if target_replication == MAX_PACK_REPLICATION {
            packs
                .iter()
                .filter(|&&pack| {
                    pack.replica_disk_idx.is_none_or(|disk| {
                        disk == pack.disk_idx || self.decode_pack_copy(pack, disk).is_err()
                    })
                })
                .count()
        } else {
            0
        };
        PackProtectionStatus {
            configured_replication,
            supported_max_replication: MAX_PACK_REPLICATION,
            target_replication,
            effective_replication: usize::from(target_replication).min(writable_members) as u8,
            total_packs: packs.len(),
            under_replicated_packs,
            config_exceeds_supported: configured_replication != target_replication,
            insufficient_members: writable_members < usize::from(target_replication),
        }
    }

    pub(super) fn pack_protection_status(&self) -> Result<PackProtectionStatus> {
        Ok(self.pack_protection(&self.live_packs()?))
    }

    pub(super) fn re_replicate_packs(&self) -> Result<PackReReplicationReport> {
        let packs = self.live_packs()?;
        let mut report = PackReReplicationReport::default();
        if self.pack_replication < MAX_PACK_REPLICATION
            || self.writable_pack_members().count() < usize::from(MAX_PACK_REPLICATION)
        {
            report.remaining_under_replicated = self.pack_protection(&packs).under_replicated_packs;
            return Ok(report);
        }
        for candidate in packs
            .into_iter()
            .filter(|pack| pack.replica_disk_idx.is_none())
        {
            // Keep the live record stable through verification, copy, and publication.
            let mut state = self.lock_write()?;
            let pack = match state.meta().small_pack(candidate.pack_id) {
                Ok(pack) if pack.live_count > 0 && pack.replica_disk_idx.is_none() => pack,
                Ok(_) | Err(PoolError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => continue,
                Err(error) => return Err(error),
            };
            report.checked_packs += 1;
            match self.re_replicate_pack(state.meta_mut(), pack) {
                Ok(()) => report.replicated_packs += 1,
                Err(_) => report.failed_packs.push(pack.pack_id),
            }
        }
        report.remaining_under_replicated = self.pack_protection_status()?.under_replicated_packs;
        Ok(report)
    }

    fn re_replicate_pack(&self, meta: &mut MetaStore, pack: SmallPackRecord) -> Result<()> {
        let bytes = self.backend.read_pack(pack.disk_idx, pack.pack_id)?;
        self.validate_pack(pack, bytes.clone())?;
        let disk = self
            .writable_pack_members()
            .filter(|&disk| disk != pack.disk_idx as usize)
            .find(|&disk| self.usable_free(disk).is_ok_and(|free| free >= pack.physical_len()))
            .ok_or_else(|| {
                PoolError::OutOfSpace(format!("no member can replicate pack {}", pack.pack_id))
            })? as u32;
        let result = self
            .backend
            .write_pack(disk, pack.pack_id, Arc::new(bytes))
            .and_then(|()| self.decode_pack_copy(pack, disk))
            .and_then(|_| meta.set_pack_replica(pack.pack_id, disk));
        self.placement.lock().unwrap().refreshed_at = None;
        if let Err(error) = &result {
            // A write can fail after renaming the file. A preexisting path is
            // reported as AlreadyExists and is left alone.
            if matches!(error, PoolError::Io(io) if io.kind() == std::io::ErrorKind::AlreadyExists) {
                return result;
            }
            if let Err(error) = self.backend.delete_pack(disk, pack.pack_id) {
                eprintln!(
                    "usbpool: cleaning up uncommitted replica of pack {}: {error}",
                    pack.pack_id
                );
            }
        }
        result
    }

    #[cfg(test)]
    pub(super) fn pack_test_event(&self, event: PackTestEvent) {
        let hook = self.pack_test_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(event);
        }
    }

    pub(super) fn prepare_pack_load(&self, state: &mut State, id: u64) -> Result<PackBuffer> {
        if let Some(data) = state.pack_cache.get(id) {
            return Ok(PackBuffer::Cached(data));
        }
        let mut loads = self.pack_loads.active.lock().unwrap();
        if let Some(load) = loads.get(&id) {
            return Ok(PackBuffer::Loading(Arc::clone(load)));
        }
        let record = state.meta().small_pack(id)?;
        let load = Arc::new(PackLoad::default());
        loads.insert(id, Arc::clone(&load));
        Ok(PackBuffer::Leader(
            record,
            PackLoadGuard {
                pack_id: id,
                load,
                loads: Arc::clone(&self.pack_loads),
                finished: false,
            },
        ))
    }

    fn load_pack_buffer(&self, buffer: PackBuffer) -> Result<Arc<Vec<u8>>> {
        let (record, guard) = match buffer {
            PackBuffer::Cached(raw) => return Ok(raw),
            PackBuffer::Loading(load) => {
                let result = load.result.lock().unwrap();
                #[cfg(test)]
                self.pack_test_event(PackTestEvent::JoinRead);
                let result = load
                    .ready
                    .wait_while(result, |result| result.is_none())
                    .unwrap();
                return result
                    .as_ref()
                    .unwrap()
                    .as_ref()
                    .map(Arc::clone)
                    .map_err(copy_pack_error);
            }
            PackBuffer::Leader(record, guard) => (record, guard),
        };
        let result = self.read_pack_buffer(record);
        {
            let mut state = self.state.lock().unwrap();
            if let Ok(raw) = &result {
                state.pack_cache.insert(record.pack_id, Arc::clone(raw));
            }
            guard.finish(&result);
            self.changed.notify_all();
        }
        result
    }

    fn read_pack_buffer(&self, record: SmallPackRecord) -> Result<Arc<Vec<u8>>> {
        #[cfg(test)]
        self.pack_test_event(PackTestEvent::Read);
        self.decode_pack_copy(record, record.disk_idx).or_else(|error| {
            match record.replica_disk_idx {
                Some(disk) => self.decode_pack_copy(record, disk),
                None => Err(error),
            }
        })
    }

    fn decode_pack_copy(&self, record: SmallPackRecord, disk: u32) -> Result<Arc<Vec<u8>>> {
        self.validate_pack(record, self.backend.read_pack(disk, record.pack_id)?)
    }

    fn validate_pack(&self, record: SmallPackRecord, bytes: Vec<u8>) -> Result<Arc<Vec<u8>>> {
        pack::verify_pack_bytes(record, bytes, self.payload_mask.as_ref(), |_| Ok(()))
    }

    pub(super) fn scrub_pack_item(
        &self,
        pack: SmallPackRecord,
        hubs: &BTreeMap<u32, u32>,
        repair: bool,
        cancel: &AtomicBool,
        report: &mut ScrubReport,
    ) -> Result<bool> {
        let verify = |disk| {
            let bytes = self.backend.read_pack(disk, pack.pack_id)?;
            self.validate_pack(pack, bytes.clone())?;
            Ok::<_, PoolError>(bytes)
        };
        let (primary, replica) = match pack.replica_disk_idx {
            Some(disk)
                if scrub_lane(hubs, pack.disk_idx as usize) != scrub_lane(hubs, disk as usize) =>
            {
                thread::scope(|scope| {
                    let replica = scope.spawn(|| verify(disk));
                    (verify(pack.disk_idx), Some((disk, replica.join().unwrap())))
                })
            }
            replica => (verify(pack.disk_idx), replica.map(|disk| (disk, verify(disk)))),
        };
        if primary.is_ok() && replica.as_ref().is_none_or(|(_, result)| result.is_ok()) {
            report.packs_checked += 1;
            return Ok(true);
        }
        if repair && cancel.load(Ordering::Acquire) {
            return Ok(false);
        }

        let _mutation = repair.then(|| self.mutations.write().unwrap());
        let mut state = if repair {
            self.lock_scrub_repair()?
        } else {
            self.lock_open()?
        };
        if repair && cancel.load(Ordering::Acquire) {
            return Ok(false);
        }

        // The snapshot can outlive a deletion, relocation, or repack.
        let current = match state.meta().small_pack(pack.pack_id) {
            Ok(record) => {
                record.live_count > 0
                    && record.disk_idx == pack.disk_idx
                    && record.replica_disk_idx == pack.replica_disk_idx
                    && record.stored_len == pack.stored_len
                    && record.raw_len == pack.raw_len
                    && record.created_ns == pack.created_ns
            }
            Err(PoolError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => false,
            Err(error) => return Err(error),
        };
        if !current {
            report.packs_checked += 1;
            return Ok(true);
        }

        let result = match (primary, replica) {
            (Ok(bytes), Some((disk, Err(_)))) if repair => {
                self.backend.repair_pack(disk, pack.pack_id, bytes)
            }
            (Err(_), Some((_, Ok(bytes)))) if repair => {
                self.backend.repair_pack(pack.disk_idx, pack.pack_id, bytes)
            }
            (Ok(_), Some((_, Err(error)))) | (Err(error), None | Some((_, Ok(_)))) => Err(error),
            (Err(primary), Some((_, Err(replica)))) => Err(PoolError::InvalidPoolState(
                format!("both copies failed ({primary}, {replica})"),
            )),
            (Ok(_), None | Some((_, Ok(_)))) => unreachable!(),
        };
        if repair && result.is_err() && cancel.load(Ordering::Acquire) {
            return Ok(false);
        }
        report.packs_checked += 1;
        state.pack_cache.remove(pack.pack_id);
        report.packs_corrupt += 1;
        match result {
            Ok(()) => report.packs_repaired += 1,
            Err(error) => report.errors.push(format!("pack {}: {error}", pack.pack_id)),
        }
        Ok(true)
    }

    pub(super) fn read_packed(
        &self,
        buffer: PackBuffer,
        entry: SmallPackEntry,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<()> {
        let raw = self.load_pack_buffer(buffer)?;
        let data = entry_data(&raw, entry)?;
        let offset = usize::try_from(offset).map_err(|_| invalid_pack_index(entry.pack_id))?;
        let source = data
            .get(offset..)
            .and_then(|rest| rest.get(..buf.len()))
            .ok_or_else(|| invalid_pack_index(entry.pack_id))?;
        buf.copy_from_slice(source);
        Ok(())
    }

    pub(super) fn unpack_small_file<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
    ) -> Result<MutexGuard<'a, State>> {
        // The foreground mutation owns this ID across the unlocked I/O.
        debug_assert!(state.mutating_files.contains(&id));
        debug_assert!(!state.packing_files.contains(&id));
        if state.shadow_unpacked.contains(&id) {
            return Ok(state);
        }
        let Some(entry) = state.meta().get_small_pack_entry(id)? else {
            return Ok(state);
        };
        let (state, raw) = match self.prepare_pack_load(&mut state, entry.pack_id)? {
            PackBuffer::Cached(raw) => (state, raw),
            buffer => {
                drop(state);
                let raw = self.load_pack_buffer(buffer)?;
                (self.lock_write()?, raw)
            }
        };
        let data = entry_data(&raw, entry)?;
        let mut state = self.make_ram_space(state, data.len() as u64, Some(id), None)?;
        let saved_size = state.meta().entry(id)?.size;
        state.invalidate_recovery(id);
        state.tail_cache.insert_dirty(id, data.to_vec());
        state.shadow_unpacked.insert(id);
        state.pending_files.entry(id).or_insert(PendingFile { saved_size });
        self.record_tail_rewrite(&mut state, id);
        Ok(state)
    }

    pub(super) fn record_tail_rewrite(&self, state: &mut State, id: u64) {
        let backoff = state.tail_backoff.entry(id).or_insert(TailBackoff {
            rewrites: 0,
            next_eligible_at: Instant::now(),
        });
        backoff.rewrites = backoff.rewrites.saturating_add(1);
        let delay = (self.pack_grace * (1 << backoff.rewrites.min(4))).min(Duration::from_secs(300));
        backoff.next_eligible_at = Instant::now() + delay;
    }

    fn pin_files<'a>(
        &'a self,
        state: &mut State,
        ids: impl Iterator<Item = u64>,
    ) -> PackingFiles<'a> {
        let ids: Vec<_> = ids.collect();
        for &id in &ids {
            let inserted = state.packing_files.insert(id);
            debug_assert!(inserted);
        }
        PackingFiles { shared: self, ids }
    }

    pub(super) fn maintain_packs<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
    ) -> Result<(MutexGuard<'a, State>, bool)> {
        let mut packed = self.pack_small_files(state, false, None);
        let state = self.state.lock().unwrap();
        if matches!(packed, Ok(false)) && state.urgent && self.stage_cap == 0
            && state.ram_dirty.is_empty() && state.tail_cache.dirty_bytes() > 0
        {
            // A blocked writer may hold another handle open itself. With no
            // stripes or closed tails to reclaim, force an eligible tail out.
            packed = self.pack_small_files(state, true, None);
        } else {
            drop(state);
        }
        let mut state = self.state.lock().unwrap();
        let packed = match packed {
            Ok(packed) => packed,
            Err(PoolError::OutOfSpace(error)) => {
                if state.urgent {
                    state.space_error = Some(error);
                    self.changed.notify_all();
                }
                false
            }
            Err(error) => return Err(error),
        };
        if state.closing || state.draining || state.stop {
            return Ok((state, false));
        }
        state = self.cleanup_empty_packs(state)?;
        let gc = self.gc_small_packs(state);
        let mut state = self.state.lock().unwrap();
        let gc = match gc {
            Ok(gc) => gc,
            Err(PoolError::OutOfSpace(error)) => {
                if state.urgent {
                    state.space_error = Some(error);
                    self.changed.notify_all();
                }
                false
            }
            Err(error) => return Err(error),
        };
        let state = if gc {
            self.cleanup_empty_packs(state)?
        } else {
            state
        };
        Ok((state, packed || gc))
    }

    pub(super) fn pack_small_files<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        force: bool,
        only: Option<u64>,
    ) -> Result<bool> {
        self.commit_destaged(&mut state)?;
        state = self.publish_ready_recovery(state)?;
        let stripe = self.stripe();
        let now = now_ns();
        let fast_write_through = self.mode == CacheMode::WriteThrough && !self.pack_short_grace;
        let grace_ns = self.pack_grace.as_nanos().min(i64::MAX as u128) as i64;
        let cutoff = now.saturating_sub(if fast_write_through {
            grace_ns.min(WRITE_THROUGH_PACK_GRACE_NS)
        } else {
            grace_ns
        });
        let (disk_files, disk_bytes) = if only.is_none() {
            state.meta().count_unpacked_small_files(stripe)?
        } else {
            (0, 0)
        };
        let pressure = state.urgent
            || state.tail_cache.dirty_bytes() >= self.ram_cap / 2
            || (self.stage_cap == 0 && self.ram_used_bytes(&state) >= self.ram_cap / 2)
            || (!fast_write_through
                && ((self.stage_cap == 0 && disk_files > 0)
                    || backpressure(
                        disk_files + state.tail_cache.dirty_count() as u64,
                        disk_bytes.saturating_add(state.tail_cache.dirty_bytes()),
                    )));
        let eligible = |id| {
            !state.packing_files.contains(&id)
                && (only == Some(id) || !state.mutating_files.contains(&id))
                && !state.has_ram_dirty(id)
                && (force || (!state.open_handles.contains_key(&id)
                    && (pressure || fast_write_through || state.tail_backoff.get(&id)
                        .is_none_or(|backoff| backoff.next_eligible_at <= Instant::now()))))
        };
        let include_recent = force || pressure || fast_write_through;
        let mut candidates = Vec::new();
        let ram_ids = only.into_iter().chain(state.tail_cache.dirty_ids().rev().filter(|_| only.is_none()));
        for id in ram_ids.filter(|&id| eligible(id)) {
            if !state.tail_cache.peek(id).is_some_and(|entry| entry.dirty) {
                continue;
            }
            let node = state.meta().entry(id)?;
            if node.tier == FileTier::Normal && node.size % stripe > 0
                && (include_recent || node.modified_ns.max(node.last_write_ns) <= cutoff)
            {
                candidates.push((node.clone(), true));
            }
        }
        if disk_files > 0 {
            for id in state.meta().list_pack_candidates(
                stripe, if include_recent { i64::MAX } else { cutoff }, CANDIDATE_LIMIT,
            )? {
                if eligible(id) && !state.tail_cache.peek(id).is_some_and(|entry| entry.dirty)
                    && !state.pending_files.contains_key(&id)
                {
                    candidates.push((state.meta().entry(id)?.clone(), false));
                }
            }
        } else if let Some(id) = only.filter(|&id| eligible(id)) {
            let node = state.meta().entry(id)?;
            if node.tier == FileTier::Normal && node.size % stripe > 0
                && state.meta().get_small_pack_entry(id)?.is_none()
                && !state.tail_cache.peek(id).is_some_and(|entry| entry.dirty)
            {
                candidates.push((node.clone(), false));
            }
        }
        let tail_is_lost = |state: &State, node: &FileEntry| {
            let full_end = node.size / stripe * stripe;
            state.meta().lost_ranges(node.id).iter().any(|&(start, len)| {
                full_end.max(start) < node.size.min(start + len)
            })
        };
        if !force && !pressure && !self.pack_short_grace {
            if fast_write_through {
                // Only packable tails count toward bypassing the per-file grace.
                let mut eligible_bytes = 0;
                for (node, from_ram) in &candidates {
                    if (*from_ram || !tail_is_lost(&state, node))
                        && state.meta().node_path(node.id)?.len() <= u16::MAX as usize
                    {
                        eligible_bytes += node.size % stripe;
                        if eligible_bytes >= SMALL_PACK_MIN_BATCH_BYTES {
                            break;
                        }
                    }
                }
                if eligible_bytes < SMALL_PACK_MIN_BATCH_BYTES {
                    // Copy tools can set the mtime independently of the last data write.
                    candidates.retain(|(node, _)| {
                        let last_write = if node.last_write_ns == 0 {
                            node.modified_ns
                        } else {
                            node.last_write_ns
                        };
                        last_write <= cutoff
                    });
                }
            } else {
                let small_batch_ready =
                    candidates.iter().map(|(node, _)| node.size % stripe).sum::<u64>()
                        >= SMALL_PACK_MIN_BATCH_BYTES
                    || candidates.iter().any(|(node, _)| {
                        now.saturating_sub(node.modified_ns.max(node.last_write_ns))
                            >= SMALL_PACK_MAX_IDLE_NS
                    });
                if !small_batch_ready {
                    return Ok(false);
                }
            }
        }

        let mut files = Vec::new();
        let mut raw_len = pack::TOC_HEADER_LEN;
        for (node, from_ram) in candidates {
            if !from_ram && tail_is_lost(&state, &node) {
                continue;
            }
            let path = state.meta().node_path(node.id)?;
            if path.len() > u16::MAX as usize {
                if force {
                    return Err(PoolError::InvalidPoolState("path too long for pack TOC".into()));
                }
                continue;
            }
            let mut file = PackFile {
                file_id: node.id,
                write_gen: 0,
                modified_ns: node.modified_ns,
                file_offset: node.size / stripe * stripe,
                path,
                data: Vec::new(),
            };
            let raw_size = file.raw_len() + (node.size % stripe) as usize;
            if !files.is_empty() && raw_len + raw_size > SMALL_PACK_TARGET_RAW_BYTES {
                break;
            }
            if from_ram {
                self.flush_pending(&mut state, Some(node.id), false)?;
            }
            if from_ram {
                file.data.clone_from(&state.tail_cache.peek(node.id).unwrap().data);
            }
            let tail_meta = state.meta().local_tail(node.id);
            raw_len += raw_size;
            files.push((node, from_ram, file, tail_meta));
        }
        if files.is_empty() {
            return Ok(false);
        }
        let pins = self.pin_files(&mut state, files.iter().map(|(node, _, _, _)| node.id));
        drop(state);

        let mut legacy_reads = 0;
        for (node, _, file, tail_meta) in &mut files {
            if file.data.is_empty() {
                let (data, verified) = tail::read_verified(
                    &self.meta_dir, self.payload_mask.as_ref(), &self.pool_id, node.id,
                    file.file_offset, (node.size % stripe) as usize, *tail_meta,
                )?;
                file.data = data;
                legacy_reads += u64::from(!verified);
            }
        }
        let (id, first_gen) = {
            let mut state = self.state.lock().unwrap();
            state.stats.legacy_unverified_reads += legacy_reads;
            state.meta_mut().allocate_pack_id_and_gens(files.len())?
        };
        files.sort_by_cached_key(|(node, _, file, _)| {
            let extension = Path::new(&file.path).extension().unwrap_or_default();
            (node.parent_id, extension.to_string_lossy().to_lowercase(), node.id)
        });
        let (nodes, files): (Vec<_>, Vec<_>) = files.into_iter().enumerate()
            .map(|(index, (node, from_ram, mut file, _))| {
                file.write_gen = first_gen + index as u64;
                ((node, from_ram), file)
            }).unzip();
        let (record, entries, raw) = self.write_pack(id, &files)?;
        let entries: Vec<_> = entries.into_iter().zip(nodes)
            .map(|(entry, (node, from_ram))| (entry, node, from_ram)).collect();
        let mut state = self.state.lock().unwrap();
        let committed = state.meta_mut().commit_small_pack(&record, &entries)?;
        debug_assert_eq!(committed.len(), entries.len());
        if !committed.is_empty() {
            state.pack_cache.insert(record.pack_id, raw);
        }
        for &id in &committed {
            state.invalidate_recovery(id);
            state.tail_cache.remove(id);
            state.shadow_unpacked.remove(&id);
            state.pending_files.remove(&id);
        }
        if self.ram_used_bytes(&state) < self.ram_cap {
            state.urgent = false;
        }
        state.space_error = None;
        drop(state);
        for id in committed {
            self.remove_tail(id)?;
        }
        drop(pins);
        Ok(true)
    }

    fn gc_small_packs(&self, state: MutexGuard<'_, State>) -> Result<bool> {
        if state.closing || state.draining || state.stop {
            return Ok(false);
        }
        let candidates = state.meta().list_gc_candidate_packs()?;
        drop(state);
        let mut pins = Vec::new();
        let mut files = Vec::new();
        let mut old_ids = Vec::new();
        let mut raw_len = pack::TOC_HEADER_LEN;
        'packs: for candidate in candidates {
            let mut state = self.state.lock().unwrap();
            if state.closing || state.draining || state.stop {
                break;
            }
            let record = state.meta().small_pack(candidate.pack_id)?;
            let entries = state.meta().list_pack_entries(record.pack_id)?;
            if entries.is_empty()
                || entries
                    .iter()
                    .any(|entry| state.mutating_files.contains(&entry.file_id) || state.packing_files.contains(&entry.file_id))
            {
                continue;
            }
            if entries.len() as u64 != record.live_count
                || entries.iter().map(|entry| entry.len as u64).sum::<u64>() != record.live_bytes
            {
                return Err(invalid_pack_index(record.pack_id));
            }
            let entries = entries
                .into_iter()
                .map(|entry| {
                    let node = state.meta().entry(entry.file_id)?;
                    Ok((
                        entry,
                        node.modified_ns,
                        state.meta().node_path(entry.file_id)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            let buffer = self.prepare_pack_load(&mut state, record.pack_id)?;
            let pin = self.pin_files(
                &mut state,
                entries.iter().map(|(entry, _, _)| entry.file_id),
            );
            drop(state);

            let raw = self.load_pack_buffer(buffer)?;
            let toc = pack::parse_toc(&raw)?;
            if record.total_count == 0 {
                let total_count = toc.len() as u64;
                let total_bytes = toc.iter().map(|entry| entry.data_len as u64).sum();
                self.state.lock().unwrap().meta()
                    .backfill_pack_totals(record.pack_id, total_count, total_bytes)?;
                if record.live_count >= total_count
                    || (record.live_bytes * 2 > total_bytes && record.live_count * 2 > total_count)
                {
                    continue;
                }
            }
            let mut pin = Some(pin);
            for (entry, modified_ns, path) in entries {
                let path = if path.len() <= u16::MAX as usize {
                    path
                } else {
                    toc.binary_search_by_key(&entry.offset_in_pack, |item| item.data_offset)
                        .ok()
                        .map(|i| toc[i].path.to_owned())
                        .ok_or_else(|| invalid_pack_index(record.pack_id))?
                };
                let file = PackFile {
                    file_id: entry.file_id,
                    write_gen: entry.write_gen,
                    modified_ns,
                    file_offset: entry.file_offset,
                    path,
                    data: entry_data(&raw, entry)?.to_vec(),
                };
                if !files.is_empty() && raw_len + file.raw_len() > SMALL_PACK_TARGET_RAW_BYTES {
                    break 'packs;
                }
                if let Some(pin) = pin.take() {
                    pins.push(pin);
                    old_ids.push(record.pack_id);
                }
                raw_len += file.raw_len();
                files.push(file);
            }
        }
        if files.is_empty() {
            return Ok(false);
        }
        let (id, _) = self
            .state
            .lock()
            .unwrap()
            .meta_mut()
            .allocate_pack_id_and_gens(0)?;
        let (record, entries, _) = self.write_pack(id, &files)?;
        let mut state = self.state.lock().unwrap();
        state
            .meta_mut()
            .commit_gc_repack(&record, &entries, &old_ids)?;
        for entry in &entries {
            state.invalidate_recovery(entry.file_id);
        }
        for id in old_ids {
            state.pack_cache.remove(id);
        }
        drop(state);
        drop(pins);
        Ok(true)
    }

    pub(super) fn cleanup_empty_packs<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        let mut pending = state.meta().pending_pack_cleanups()?;
        let empty = state.meta().list_empty_packs()?;
        for pack in empty {
            // A read registers its load before releasing State. Entries disappear
            // from the index before cleanup starts, so no new read can select them.
            if self.pack_loads.active.lock().unwrap().contains_key(&pack.pack_id) {
                continue;
            }
            state
                .meta_mut()
                .mark_pack_cleanup(pack)?;
            state.pack_cache.remove(pack.pack_id);
            pending.push((pack.pack_id, pack.disk_idx, pack.replica_disk_idx));
        }
        if pending.is_empty() {
            return Ok(state);
        }
        drop(state);
        for (id, disk, replica) in pending {
            delete_pack_copies(&self.backend, id, disk, replica)?;
            self.state.lock().unwrap().meta().finish_pack_cleanup(id)?;
        }
        Ok(self.state.lock().unwrap())
    }

    fn write_pack(
        &self,
        id: u64,
        files: &[PackFile],
    ) -> Result<(SmallPackRecord, Vec<SmallPackEntry>, Arc<Vec<u8>>)> {
        let packed = pack::encode(
            id,
            files,
            self.compression,
            self.compression_level,
            self.payload_mask.as_ref(),
        )?;
        let (disk, replica_disk_idx) = {
            let mut placement = self.placement.lock().unwrap();
            self.refresh_placement(&mut placement)?;
            let mut next = placement.capacity.clone();
            let bytes = packed.bytes.len() as u64;
            let disk = next.place(bytes)?;
            let replica = if self.pack_replication >= 2 && self.active_members >= 2 {
                Some(next.place_excluding(bytes, next.hub_group(disk), &[disk])?)
            } else {
                None
            };
            placement.capacity = next;
            placement.pack_write_pending = true;
            (disk, replica)
        };
        let record = SmallPackRecord {
            pack_id: id,
            disk_idx: disk,
            replica_disk_idx,
            stored_len: packed.bytes.len() - HEADER_LEN,
            raw_len: packed.raw_len,
            codec: packed.codec,
            live_bytes: 0,
            live_count: 0,
            total_count: files.len() as u64,
            total_bytes: files.iter().map(|file| file.data.len() as u64).sum(),
            created_ns: now_ns(),
        };
        #[cfg(test)]
        self.pack_test_event(PackTestEvent::Write);
        let data = Arc::new(packed.bytes);
        let result = if let Some(replica) = replica_disk_idx {
            let (primary_result, replica_result) = std::thread::scope(|scope| {
                let primary_data = Arc::clone(&data);
                let primary = scope.spawn(move || self.backend.write_pack(disk, id, primary_data));
                let replica_result = self.backend.write_pack(replica, id, data);
                (primary.join().unwrap(), replica_result)
            });
            match (primary_result, replica_result) {
                (Ok(()), Ok(())) => Ok(()),
                (Ok(()), Err(error)) => {
                    let _ = self.backend.delete_pack(disk, id);
                    Err((replica, error))
                }
                (Err(error), Ok(())) => {
                    let _ = self.backend.delete_pack(replica, id);
                    Err((disk, error))
                }
                (Err(primary_error), Err(replica_error)) => {
                    let primary_full = matches!(&primary_error, PoolError::Io(error)
                        if error.kind() == std::io::ErrorKind::StorageFull);
                    let replica_full = matches!(&replica_error, PoolError::Io(error)
                        if error.kind() == std::io::ErrorKind::StorageFull);
                    let error = if replica_full && !primary_full {
                        replica_error
                    } else {
                        primary_error
                    };
                    Err((disk, error))
                }
            }
        } else {
            self.backend
                .write_pack(disk, id, data)
                .map_err(|error| (disk, error))
        };
        {
            let mut placement = self.placement.lock().unwrap();
            placement.pack_write_pending = false;
            if result.is_err() {
                placement.refreshed_at = None;
            }
        }
        match result {
            Err((failed_disk, PoolError::Io(error)))
                if error.kind() == std::io::ErrorKind::StorageFull =>
            {
                return Err(PoolError::OutOfSpace(format!("member {failed_disk} is full")));
            }
            Err((_, error)) => return Err(error),
            Ok(()) => {}
        }
        let entries = files
            .iter()
            .zip(packed.offsets)
            .map(|(file, offset)| SmallPackEntry {
                file_id: file.file_id,
                pack_id: id,
                file_offset: file.file_offset,
                offset_in_pack: offset,
                len: file.data.len(),
                write_gen: file.write_gen,
            })
            .collect();
        Ok((record, entries, packed.raw))
    }
}

// The backend and decoder return I/O or validation errors. Preserve the member
// identity and OS error when sharing a failure with concurrent readers.
fn copy_pack_error(error: &PoolError) -> PoolError {
    fn copy_io(error: &std::io::Error) -> std::io::Error {
        error.raw_os_error().map_or_else(
            || std::io::Error::new(error.kind(), error.to_string()),
            std::io::Error::from_raw_os_error,
        )
    }
    match error {
        PoolError::Io(error) => PoolError::Io(copy_io(error)),
        PoolError::MemberDisconnected {
            member_index,
            source,
        } => PoolError::MemberDisconnected {
            member_index: *member_index,
            source: copy_io(source),
        },
        PoolError::InvalidPoolState(message) => PoolError::InvalidPoolState(message.clone()),
        other => PoolError::InvalidPoolState(other.to_string()),
    }
}

fn backpressure(files: u64, bytes: u64) -> bool {
    files > SMALL_PACK_BACKPRESSURE_FILES || bytes > SMALL_PACK_BACKPRESSURE_BYTES
}

fn invalid_pack_index(id: u64) -> PoolError {
    PoolError::InvalidPoolState(format!("invalid index or lengths for pack {id}"))
}

fn entry_data(raw: &[u8], entry: SmallPackEntry) -> Result<&[u8]> {
    raw.get(entry.offset_in_pack..)
        .and_then(|data| data.get(..entry.len))
        .ok_or_else(|| invalid_pack_index(entry.pack_id))
}

pub(super) fn cleanup_empty_packs(meta: &mut MetaStore, backend: &FsDiskBackend) -> Result<()> {
    let empty = meta.list_empty_packs()?;
    for pack in &empty {
        meta.mark_pack_cleanup(*pack)?;
    }
    let pending = meta.pending_pack_cleanups()?;
    for (id, disk, replica) in pending {
        delete_pack_copies(backend, id, disk, replica)?;
        meta.finish_pack_cleanup(id)?;
    }
    Ok(())
}

pub(super) fn recover_packs(meta: &mut MetaStore, backend: &FsDiskBackend) -> Result<()> {
    cleanup_empty_packs(meta, backend)?;
    let known: BTreeSet<_> = meta
        .all_small_packs()?
        .into_iter()
        .flat_map(|pack| {
            [Some(pack.disk_idx), pack.replica_disk_idx]
                .into_iter().flatten().map(move |disk| (disk, pack.pack_id))
        })
        .collect();
    for &disk in backend.member_ids() {
        let disk = disk as u32;
        let scanned = backend.scan_packs(disk)?;
        for path in scanned.temporary {
            remove_if_present(&path)?;
        }
        for id in scanned.ids {
            if !known.contains(&(disk, id)) {
                backend.delete_pack(disk, id)?;
            }
        }
    }
    Ok(())
}

fn delete_pack_copies(backend: &FsDiskBackend, id: u64, primary: u32, replica: Option<u32>) -> Result<()> {
    backend.delete_pack(primary, id)?;
    if let Some(disk) = replica {
        backend.delete_pack(disk, id)?;
    }
    Ok(())
}
