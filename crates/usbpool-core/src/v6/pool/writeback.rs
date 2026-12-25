//! Write-back scheduling, spill recovery, and USB durability tracking.

use super::write_drain::update_size;
use super::*;
use crate::v6::{degraded::RowPreparation, STRIPE_CLUSTERS};
use crate::v6::{member_spill::FlushBatch, slab_io::FlushOutcome};

struct WbTransitionGuard<'a>(Option<&'a Inner>);

impl Drop for WbTransitionGuard<'_> {
    fn drop(&mut self) {
        if let Some(inner) = self.0 {
            let mut guard = inner
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(state) = guard.as_mut() {
                state.wb_transitioning = false;
            }
        }
    }
}

struct WbFlushRequest<'a>(&'a Inner);

impl Drop for WbFlushRequest<'_> {
    fn drop(&mut self) {
        let mut guard = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(state) = guard.as_mut() {
            state.wb_flush_requests -= 1;
            self.0
                .wb_flush_requests
                .store(state.wb_flush_requests, Ordering::Release);
        }
        drop(guard);
        self.0.scheduler.wb_wake.notify();
    }
}

impl Inner {
    pub(super) fn member_writer(&self, id: u32) {
        let wake = &self.scheduler.wb_wake;
        let mut writes = VecDeque::<(RowKey, u64, u64, Instant, Completion<()>)>::new();
        let mut flush = None::<(FlushBatch, Instant, Completion<FlushOutcome>)>;
        let mut writer = None;
        while let Some(seen_gen) = wake.generation() {
            let mut flush_age = WB_FLUSH_IDLE;
            let result = (|| {
                while let Some((key, epoch, written_gen, started, completion)) = writes.front_mut()
                {
                    let Some(result) = completion.try_wait() else {
                        if started.elapsed() >= WB_IO_TIMEOUT && !self.scheduler.is_stale(id) {
                            return Err(self.with(|state| {
                                Ok(state.member_failure(
                                    id,
                                    MemberOp::Write,
                                    "member write timed out".into(),
                                ))
                            })?);
                        }
                        break;
                    };
                    let (key, epoch, written_gen) = (*key, *epoch, *written_gen);
                    writes.pop_front();
                    if let Err(error) = result {
                        return self.with(|state| {
                            state.invalidate_capacity();
                            self.scheduler.complete_inflight_with_generation(
                                id,
                                key,
                                epoch,
                                false,
                                written_gen,
                            )?;
                            Err(error)
                        });
                    }
                    self.scheduler.complete_inflight_with_generation(
                        id,
                        key,
                        epoch,
                        true,
                        written_gen,
                    )?;
                    if self.has_quarantine.load(Ordering::Acquire) {
                        self.with(|state| {
                            state.release_quarantine(false);
                            Ok(())
                        })?;
                    }
                }
                if let Some((_, started, completion)) = &mut flush {
                    if let Some(result) = completion.try_wait() {
                        let (rows, _, _) = flush.take().unwrap();
                        match result {
                            Ok(outcome) => {
                                self.with(|state| state.finish_wb_flush_batch(id, &rows, outcome))?
                            }
                            Err(error) => {
                                return self.with(|state| {
                                    state.invalidate_capacity();
                                    self.scheduler.complete_flush(id, &rows.epochs, false)?;
                                    Err(error)
                                })
                            }
                        }
                    } else if started.elapsed() >= WB_IO_TIMEOUT && !self.scheduler.is_stale(id) {
                        return Err(self.with(|state| {
                            Ok(state.member_failure(
                                id,
                                MemberOp::Sync,
                                "member flush timed out".into(),
                            ))
                        })?);
                    }
                }
                // A member drains and flushes independently of other member workers.
                if !self.scheduler.has_member_work(id) {
                    return Ok(());
                }
                if self.io_cancel.load(Ordering::Acquire) {
                    return Err(PoolError::NotWritable);
                }
                // Keep the existing entry alive until every completion is reflected
                // in State, but obtain a fresh entry before submitting more work.
                let Some(entry) = self.enter_wb_writer() else {
                    return Ok(());
                };
                writer = Some(entry);
                let io = self.runtime.read().unwrap().upgrade();
                let io = io.ok_or(PoolError::NotWritable)?;
                if self.wb_flush_requests.load(Ordering::Acquire) != 0 {
                    flush_age = Duration::ZERO;
                }
                if flush.is_none() {
                    if let Some(rows) =
                        self.scheduler
                            .take_flush_batch(id, WB_FLUSH_BYTES, flush_age)
                    {
                        let priority = if self.scheduler.is_straggler(id) {
                            IoPriority::StragglerDrain
                        } else {
                            IoPriority::FastWrite
                        };
                        let started = Instant::now();
                        match io.enqueue_flush_member_outcome(id, priority) {
                            Ok(completion) => flush = Some((rows, started, completion)),
                            Err(error) => {
                                self.scheduler.complete_flush(id, &rows.epochs, false)?;
                                return Err(error);
                            }
                        }
                    }
                }
                while let Some(piece) = self.scheduler.pop_next_submittable(id) {
                    let key = piece.key;
                    let epoch = piece.epoch;
                    let priority = if self.scheduler.is_straggler(id) {
                        IoPriority::StragglerDrain
                    } else {
                        IoPriority::FastWrite
                    };
                    let submitted = self
                        .scheduler
                        .piece_payload(id, &piece)
                        .and_then(|payload| {
                            io.enqueue_member_piece(
                                key.slab_id,
                                key.stripe_idx,
                                priority,
                                RedoMemberWrite {
                                    member_id: id,
                                    cluster_mask: piece.cluster_mask,
                                    row_crcs: piece.row_crcs,
                                    data_bytes: Arc::unwrap_or_clone(payload),
                                },
                            )
                        });
                    match submitted {
                        Ok(completion) => writes.push_back((
                            key,
                            epoch,
                            io.generation(),
                            Instant::now(),
                            completion,
                        )),
                        Err(error) => {
                            return self.with(|state| {
                                state.invalidate_capacity();
                                self.scheduler.complete_inflight_with_generation(
                                    id,
                                    key,
                                    epoch,
                                    false,
                                    io.generation(),
                                )?;
                                Err(error)
                            });
                        }
                    }
                }
                Ok(())
            })();
            if let Err(error) = result {
                let _ = self.with(|state| {
                    state.invalidate_capacity();
                    let _ = self.scheduler.mark_stale(id);
                    if matches!(error, PoolError::MemberIo { .. }) {
                        state.stale.insert(id);
                        state.disk_free_cache = None;
                        let _ = state.observe(Err::<(), _>(error));
                    } else {
                        state.remember(&error);
                        state.pending = true;
                    }
                    Ok(())
                });
            }
            if writes.is_empty() && flush.is_none() {
                writer = None;
            }
            let paused = self.wb_quiesce.0.lock().unwrap().pausing;
            let deadline = if self.scheduler.is_stale(id) {
                // Timed-out I/O still owns its row until the actual completion.
                None
            } else {
                [
                    writes
                        .front()
                        .map(|(_, _, _, started, _)| *started + WB_IO_TIMEOUT),
                    flush
                        .as_ref()
                        .map(|(_, started, _)| *started + WB_IO_TIMEOUT),
                    (!paused)
                        .then(|| self.scheduler.flush_deadline(id, WB_FLUSH_BYTES, flush_age))
                        .flatten(),
                ]
                .into_iter()
                .flatten()
                .min()
            };
            wake.wait(seen_gen, deadline);
        }
        drop(writer);
    }

    pub(super) fn wait_wb_usb(&self) -> Result<()> {
        self.with(|state| {
            state.wb_flush_requests += 1;
            self.wb_flush_requests
                .store(state.wb_flush_requests, Ordering::Release);
            Ok(())
        })?;
        let _request = WbFlushRequest(self);
        let wake = &self.scheduler.wb_wake;
        wake.notify();
        let deadline = Instant::now() + WB_IO_TIMEOUT;
        loop {
            let seen_gen = wake.generation();
            let mut wait_until = None;
            let done = self.with(|state| {
                state.publish_durable_wb_rows()?;
                let mut missing = BTreeSet::new();
                let mut active = false;
                for (&key, row) in &state.wb_rows {
                    for &id in &row.members {
                        if row.usb_durable.contains(&id) {
                            continue;
                        }
                        if self.scheduler.is_stale(id)
                            || !state.roots.contains_key(&id)
                            || !self.scheduler.has_member_row(id, key)
                        {
                            missing.insert(id);
                        } else {
                            active = true;
                        }
                    }
                }
                if active {
                    Ok(false)
                } else if state
                    .quarantine_rows
                    .keys()
                    .any(|key| self.scheduler.has_pending_row(*key))
                {
                    if Instant::now() >= deadline {
                        return Err(invalid(
                            "cancelled member writes did not retire before USB flush",
                        ));
                    }
                    wait_until = Some(deadline);
                    Ok(false)
                } else if missing.is_empty() {
                    Ok(true)
                } else {
                    Err(PoolError::MissingMembers {
                        member_ids: missing.into_iter().collect(),
                    })
                }
            })?;
            if done {
                return Ok(());
            }
            let Some(seen_gen) = seen_gen else {
                return Err(PoolError::NotWritable);
            };
            wake.wait(seen_gen, wait_until);
        }
    }
}

impl State {
    pub(super) fn flush_write_back_databases(&mut self) -> Result<()> {
        if !self.read_only && self.cache_mode == CacheMode::WriteBack {
            self.db.flush_durable()?;
            self.release_quarantine(true);
            self.stage.flush_durable()?;
        }
        Ok(())
    }

    pub(super) fn locate_wb(&self, file: u64, logical: u64) -> Option<Address> {
        self.locate_wb_run(file, logical)
            .map(|run| Address::from_run(run, logical))
    }

    pub(super) fn locate_wb_run(&self, file: u64, logical: u64) -> Option<ExtentRun> {
        let (_, run) = self.wb_extents.get(&file)?.range(..=logical).next_back()?;
        (logical - run.logical_cluster < u64::from(run.cluster_len)).then_some(*run)
    }

    pub(super) fn clear_wb_reservations(&mut self) -> Result<()> {
        if self.wb_reserved.is_empty() {
            return Ok(());
        }
        let keys: Vec<_> = self.wb_reserved.keys().copied().collect();
        self.commit(|tx| {
            for key in keys {
                tx.execute("DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2 AND expected_epoch<>0",
                    params![key.slab_id, key.stripe_idx])?;
            }
            Ok(())
        })?;
        self.wb_reserved.clear();
        Ok(())
    }

    pub(crate) fn general_busy_row(&self, key: RowKey) -> bool {
        self.wb_rows.contains_key(&key)
            || self.quarantine_rows.contains_key(&key)
            || self.wb_reserved.contains_key(&key)
            || self.admitting_rows.contains(&key)
    }

    pub(super) fn valid_wb_reservation(&self, key: RowKey, kind: SlabKind) -> bool {
        !self.admitting_rows.contains(&key)
            && !self.wb_rows.contains_key(&key)
            && !self.quarantine_rows.contains_key(&key)
            && self.slab_cache.get(&key.slab_id).is_some_and(|slab| {
                slab.kind == kind
                    && slab.state == SlabState::Active
                    && slab.members.iter().all(|id| {
                        self.roots.contains_key(id)
                            && !self.stale.contains(id)
                            && !self.scheduler.is_stale(*id)
                    })
            })
    }

    fn reserve_wb_window(&mut self, first: RowKey) -> Result<()> {
        let slab = self.slab(first.slab_id)?;
        let keys: Vec<_> = std::iter::once(first)
            .chain(
                self.free_rows_fifo
                    .iter()
                    .filter_map(|&(slab_id, stripe_idx)| {
                        let key = RowKey {
                            slab_id,
                            stripe_idx,
                        };
                        (key != first && slab_id == first.slab_id && !self.general_busy_row(key))
                            .then_some(key)
                    }),
            )
            .take(WB_INTENT_WINDOW)
            .collect();
        if self.wb_epochs.end - self.wb_epochs.start < keys.len() as u64 {
            let start = self.commit(|tx| meta_db::reserve_epoch_block(tx, WB_EPOCH_BLOCK))?;
            self.wb_epochs = start..start + WB_EPOCH_BLOCK;
        }
        let reservations: Vec<_> = keys.into_iter().zip(self.wb_epochs.by_ref()).collect();
        self.commit(|tx| {
            for (key, epoch) in &reservations {
                for &id in &slab.members {
                    meta_db::set_write_intent_with_epoch(
                        tx,
                        key.slab_id,
                        key.stripe_idx,
                        id,
                        *epoch,
                    )?;
                }
            }
            Ok(())
        })?;
        for &(key, _) in &reservations {
            if !self.general_busy_row(key) {
                self.debit_small_row(key);
            }
        }
        self.wb_reserved.extend(reservations);
        Ok(())
    }

    pub(super) fn queue_wb_rows(&mut self, rows: Vec<RowWork>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let keys: BTreeSet<_> = rows
            .iter()
            .map(|&(slab_id, stripe_idx, ..)| RowKey {
                slab_id,
                stripe_idx,
            })
            .collect();
        if keys.len() != rows.len()
            || keys.iter().any(|key| {
                self.wb_rows.contains_key(key)
                    || self.quarantine_rows.contains_key(key)
                    || self.admitting_rows.contains(key)
            })
        {
            return Err(invalid("WB row is already owned"));
        }
        for &key in &keys {
            if !self.wb_reserved.contains_key(&key) {
                self.debit_small_row(key);
            }
        }
        self.admitting_rows.extend(&keys);
        let mut window = Vec::with_capacity(rows.len());
        let queued = (|| {
            for (slab_id, stripe_idx, kind, writes, publish) in rows {
                self.decoder_reserved |= publish.mappings.iter().any(|mapping| mapping.codec != 0);
                let slab = self.slab(slab_id)?;
                let key = RowKey {
                    slab_id,
                    stripe_idx,
                };
                let mirror = layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2;
                let required = match layout(self.config.raid_mode, slab.kind) {
                    SlabLayout::Mirror2 => 1,
                    SlabLayout::RotatingParity => slab.members.len() - 1,
                    SlabLayout::Stripe => slab.members.len(),
                };
                let missing: Vec<_> = slab
                    .members
                    .iter()
                    .copied()
                    .filter(|id| {
                        !self.roots.contains_key(id)
                            || self.stale.contains(id)
                            || self.scheduler.is_stale(*id)
                    })
                    .collect();
                if !missing.is_empty() && (mirror || slab.members.len() - missing.len() < required)
                {
                    return Err(PoolError::MissingMembers {
                        member_ids: missing,
                    });
                }
                if !self.wb_reserved.contains_key(&key) {
                    self.reserve_wb_window(key)?;
                }
                let epoch = self.wb_reserved[&key];
                let files = publish
                    .mappings
                    .iter()
                    .map(|mapping| mapping.file_id)
                    .chain(publish.all_extends().map(|(file, ..)| file))
                    .collect();
                let tx_seq = self.alloc_seq()?;
                let members = slab.members;
                let active_writes = writes
                    .into_iter()
                    .filter(|w| !missing.contains(&w.member_id))
                    .collect::<Vec<_>>();
                let prepared = PreparedRow {
                    record: RedoRecord {
                        kind,
                        flags: 0,
                        tx_seq,
                        pool_id: self.pool_id,
                        pool_gen: self.generation,
                        slab_id,
                        stripe_idx,
                        member_writes: Vec::new(),
                    },
                    publish,
                    missing: BTreeSet::new(),
                    mirror,
                };
                window.push((
                    key,
                    WbRow {
                        tx_seq,
                        files,
                        epoch,
                        required,
                        members,
                        usb_durable: BTreeSet::new(),
                        prepared: Some(prepared),
                    },
                    active_writes,
                ));
            }
            for (key, row, writes) in &mut window {
                for write in writes.drain(..) {
                    let enqueued = self.scheduler.enqueue_piece(
                        write.member_id,
                        PendingPiece {
                            key: *key,
                            epoch: row.epoch,
                            cluster_mask: write.cluster_mask,
                            row_crcs: write.row_crcs,
                            storage: PieceStorage::Ram(Arc::new(write.data_bytes)),
                            durable: false,
                        },
                        row.members.len() - row.required,
                    )?;
                    if !enqueued && row.required == row.members.len() {
                        return Err(PoolError::MissingMembers {
                            member_ids: vec![write.member_id],
                        });
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = queued {
            for &key in &keys {
                self.wb_reserved.remove(&key);
                self.admitting_rows.remove(&key);
                self.quarantine_row(key, QuarantineEntry::default());
                if let Err(cancel_error) = self.scheduler.cancel_row(key) {
                    self.remember(&cancel_error);
                }
            }
            let clear = self.commit(|tx| {
                for key in &keys {
                    tx.execute(
                        "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2 AND expected_epoch<>0",
                        params![key.slab_id, key.stripe_idx],
                    )?;
                }
                Ok(())
            });
            if clear.is_ok() {
                for key in &keys {
                    let entry = self.quarantine_rows.get_mut(key).unwrap();
                    entry.intent_cleared = true;
                }
                self.release_quarantine(false);
            }
            return Err(error);
        }
        self.cu_mapping_gen = self.cu_mapping_gen.wrapping_add(1);
        for (key, row, _) in window {
            for mapping in &row.prepared.as_ref().unwrap().publish.mappings {
                self.cu_cache.invalidate_file(mapping.file_id);
                self.wb_extents
                    .entry(mapping.file_id)
                    .or_default()
                    .insert(mapping.logical_cluster, mapping.to_extent_run());
            }
            self.wb_reserved.remove(&key);
            self.admitting_rows.remove(&key);
            self.wb_rows.insert(key, row);
        }
        self.free_rows_fifo.retain(|&(slab_id, stripe_idx)| {
            !self.wb_rows.contains_key(&RowKey {
                slab_id,
                stripe_idx,
            })
        });
        self.publish_durable_wb_rows()
    }

    pub(super) fn publish_durable_wb_rows(&mut self) -> Result<()> {
        let mut pending = self
            .wb_rows
            .iter()
            .filter_map(|(&key, row)| row.prepared.as_ref().map(|_| (row.tx_seq, key)))
            .collect::<Vec<_>>();
        pending.sort_unstable();
        let mut blocked = BTreeSet::new();
        let ready = pending
            .into_iter()
            .filter_map(|(_, key)| {
                let row = &self.wb_rows[&key];
                let durable = row
                    .members
                    .iter()
                    .filter(|id| {
                        row.usb_durable.contains(id)
                            || self.scheduler.spill_durable(**id, key, row.epoch)
                    })
                    .count();
                if durable >= row.required && row.files.is_disjoint(&blocked) {
                    Some(key)
                } else {
                    blocked.extend(&row.files);
                    None
                }
            })
            .collect::<Vec<_>>();
        let rows = ready
            .iter()
            .map(|key| self.wb_rows.get_mut(key).unwrap().prepared.take().unwrap())
            .collect::<Vec<_>>();
        if !rows.is_empty() {
            if let Err(error) = self.publish_rows_with_stage_sizes(&rows, false) {
                for (key, row) in ready.into_iter().zip(rows) {
                    self.wb_rows.get_mut(&key).unwrap().prepared = Some(row);
                }
                return Err(error);
            }
            for row in rows {
                for ExtentMapping {
                    file_id: file,
                    logical_cluster: logical,
                    ..
                } in row.publish.mappings
                {
                    if let Some(extents) = self.wb_extents.get_mut(&file) {
                        extents.remove(&logical);
                        if extents.is_empty() {
                            self.wb_extents.remove(&file);
                        }
                    }
                }
            }
            self.clean_stage()?;
        }
        for (&key, row) in &self.wb_rows {
            if row.prepared.is_none()
                && row.usb_durable.len() >= row.required
                && row.members.iter().all(|id| {
                    row.usb_durable.contains(id)
                        || self.scheduler.is_stale(*id)
                        || !self.roots.contains_key(id)
                })
            {
                self.scheduler.cancel_row(key)?;
            }
        }
        self.wb_rows
            .retain(|_, row| row.prepared.is_some() || row.usb_durable.len() < row.members.len());
        self.ram_budget.notify_all();
        Ok(())
    }

    fn finish_wb_flush_batch(
        &mut self,
        member: u32,
        batch: &FlushBatch,
        outcome: FlushOutcome,
    ) -> Result<()> {
        let synced_gen = self.synced_runtime_gen.get(&member).copied().unwrap_or(0);
        if batch.written_gens.values().any(|&written_gen| {
            written_gen != outcome.runtime_gen && !outcome.volume_synced && synced_gen < written_gen
        }) {
            return Err(self.member_failure(
                member,
                MemberOp::Sync,
                format!(
                    "flush from runtime {} cannot cover unsynced member writes",
                    outcome.runtime_gen
                ),
            ));
        }
        self.finish_wb_member_flush(member, &batch.epochs)
    }

    pub(super) fn finish_wb_member_flush(
        &mut self,
        member: u32,
        rows: &BTreeMap<RowKey, u64>,
    ) -> Result<()> {
        let current: Vec<_> = rows
            .iter()
            .filter_map(|(&key, epoch)| {
                self.wb_rows
                    .get(&key)
                    .filter(|row| row.epoch == *epoch)
                    .map(|_| (key.slab_id, key.stripe_idx))
            })
            .collect();
        if !current.is_empty() {
            self.commit(|tx| {
                meta_db::clear_write_intents_for_member(tx, member, &current)?;
                Ok(())
            })?;
        }
        for (&key, &epoch) in rows {
            if let Some(row) = self.wb_rows.get_mut(&key).filter(|row| row.epoch == epoch) {
                row.usb_durable.insert(member);
            }
        }
        self.scheduler.complete_flush(member, rows, true)?;
        self.release_quarantine(false);
        self.publish_durable_wb_rows()
    }

    pub(crate) fn wb_reservation(&self, slab_id: u32, stripe_idx: u8) -> bool {
        self.wb_reserved.contains_key(&RowKey {
            slab_id,
            stripe_idx,
        })
    }

    pub(crate) fn wb_slab_busy(&self, slab_id: u32) -> bool {
        self.wb_rows
            .keys()
            .chain(self.quarantine_rows.keys())
            .chain(self.quarantine_slots.keys())
            .chain(&self.admitting_rows)
            .any(|key| key.slab_id == slab_id)
    }

    pub(crate) fn clear_wb_slab_reservations(&mut self, slab_id: u32) -> Result<()> {
        if !self.wb_reserved.keys().any(|key| key.slab_id == slab_id) {
            return Ok(());
        }
        self.commit(|tx| {
            tx.execute(
                "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND expected_epoch<>0",
                [slab_id],
            )?;
            Ok(())
        })?;
        self.wb_reserved.retain(|key, _| key.slab_id != slab_id);
        Ok(())
    }

    pub(crate) fn checkpoint_released_rows(&mut self) -> Result<()> {
        if self.has_quarantine() || self.db.has_unsynced_normal() {
            self.db.flush_durable()?;
            self.release_quarantine(true);
        }
        Ok(())
    }

    pub(super) fn has_quarantine(&self) -> bool {
        !self.quarantine_rows.is_empty() || !self.quarantine_slots.is_empty()
    }

    pub(super) fn update_quarantine_flag(&self) {
        if let Some(inner) = self.quarantine_owner.upgrade() {
            inner
                .has_quarantine
                .store(self.has_quarantine(), Ordering::Release);
        }
    }

    pub(super) fn quarantine_row(&mut self, key: RowKey, entry: QuarantineEntry) {
        if self.quarantine_rows.insert(key, entry).is_none() {
            self.quarantine_fifo.push_back(key);
            self.update_quarantine_flag();
        }
    }

    pub(super) fn sync_meta_wal_and_release_quarantine(&mut self) -> Result<bool> {
        if self.db.has_unsynced_normal() {
            let seq = self.alloc_seq()?;
            self.db.ensure_wal_synced(seq)?;
            self.tx_seq = seq;
        } else if !self.has_quarantine() {
            return Ok(false);
        }
        self.release_quarantine(true);
        Ok(true)
    }

    pub(super) fn release_quarantine(&mut self, synced: bool) {
        let slots_cleared = synced && !self.quarantine_slots.is_empty();
        if slots_cleared {
            self.quarantine_slots.clear();
        }
        let mut released = HashSet::new();
        self.quarantine_rows.retain(|key, entry| {
            entry.db_synced |= synced;
            if entry.intent_cleared && entry.db_synced && !self.scheduler.has_pending_row(*key) {
                released.insert(*key);
                false
            } else {
                true
            }
        });
        if !released.is_empty() {
            let existing: HashSet<_> = self.free_rows_fifo.iter().copied().collect();
            // The WAL barrier can release several delete transactions at once.
            self.quarantine_fifo.retain(|key| {
                if !released.contains(key) {
                    return true;
                }
                let row = (key.slab_id, key.stripe_idx);
                if !existing.contains(&row) {
                    self.free_rows_fifo.push_back(row);
                }
                false
            });
        }
        if slots_cleared || !released.is_empty() {
            self.update_quarantine_flag();
            self.invalidate_capacity();
            self.scheduler.wb_wake.notify();
        }
    }

    /// Published rows can still need their spill for recovery until USB writes finish.
    pub(super) fn has_published_wb_file(&self, file: u64) -> bool {
        self.wb_rows
            .values()
            .any(|row| row.prepared.is_none() && row.files.contains(&file))
    }

    pub(super) fn wb_single_file_rows(&self, file: u64) -> Vec<RowKey> {
        self.wb_rows
            .iter()
            .filter_map(|(&key, row)| {
                (row.files.len() == 1 && row.files.contains(&file)).then_some(key)
            })
            .collect()
    }

    pub(super) fn finish_cancel_wb_file(
        &mut self,
        file: u64,
        cancelled_keys: &[RowKey],
    ) -> Result<()> {
        self.wb_sealed_tails.remove(&file);
        let mut changed = self.wb_extents.remove(&file).is_some();
        for row in self.wb_rows.values_mut() {
            if row.files.len() > 1 && row.files.remove(&file) {
                changed = true;
                if let Some(prepared) = &mut row.prepared {
                    prepared.publish.remove_file(file);
                }
            }
        }
        let mut failure = None;
        for &key in cancelled_keys {
            if self.wb_rows.remove(&key).is_none() {
                continue;
            }
            self.quarantine_row(
                key,
                QuarantineEntry {
                    intent_cleared: true,
                    db_synced: false,
                },
            );
            changed = true;
            if let Err(error) = self.scheduler.cancel_row(key) {
                failure.get_or_insert(error);
            }
        }
        if changed {
            self.invalidate_cu_file(file);
            self.scheduler.wb_wake.notify();
        }
        failure.map_or(Ok(()), Err)
    }

    pub(super) fn sync_wb_locally(&mut self, file: Option<u64>) -> Result<()> {
        let selected: BTreeSet<_> = if let Some(file) = file {
            let mut needed = BTreeSet::from([file]);
            let mut unpublished = Vec::new();
            let mut selected = BTreeSet::new();
            for (&key, row) in &self.wb_rows {
                if row.prepared.is_some() {
                    unpublished.push((row.tx_seq, key, &row.files));
                } else if row.files.contains(&file) {
                    selected.insert(key);
                }
            }
            unpublished.sort_unstable_by_key(|&(seq, ..)| std::cmp::Reverse(seq));
            for (_, key, files) in unpublished {
                if !needed.is_disjoint(files) {
                    selected.insert(key);
                    needed.extend(files);
                }
            }
            selected
        } else {
            self.wb_rows.keys().copied().collect()
        };
        self.scheduler
            .spill_rows_durable(|key| selected.contains(&key))?;
        self.publish_durable_wb_rows()?;
        for key in selected {
            if let Some(row) = self.wb_rows.get(&key) {
                let protection = layout(self.config.raid_mode, self.slab(key.slab_id)?.kind);
                if row.prepared.is_some()
                    || (protection != SlabLayout::RotatingParity
                        && row.members.iter().any(|id| self.scheduler.is_stale(*id)))
                {
                    return Err(PoolError::MissingMembers {
                        member_ids: row
                            .members
                            .iter()
                            .copied()
                            .filter(|id| !row.usb_durable.contains(id))
                            .collect(),
                    });
                }
            }
        }
        for id in file.map_or_else(|| self.streams.ids(), |id| vec![id]) {
            self.stage_stream_tail(id, true, SyncMode::Full)?;
            self.streams.forget(id);
            if self.stage.has_file(id) {
                self.wb_sealed_tails.insert(id);
            }
        }
        self.flush_size_cleanup(file, SyncMode::Full)?;
        self.flush_range_cleanup(file, SyncMode::Full)?;
        if file.is_none() {
            self.stage.flush_durable()?;
        } else {
            self.stage.ensure_wal_synced()?;
        }
        let sizes: Vec<_> = self
            .wb_sealed_tails
            .iter()
            .copied()
            .filter(|id| file.is_none_or(|target| target == *id))
            .filter(|id| !self.pending_size_cleanup.contains(id))
            .filter_map(|id| {
                self.stage
                    .staged_size(id)
                    .map(|(size, modified)| (id, size, modified))
            })
            .collect();
        if !sizes.is_empty() {
            self.commit(|tx| {
                for &(id, size, modified) in &sizes {
                    update_size(tx, id, size, modified)?;
                }
                Ok(())
            })?;
            for (id, _, _) in sizes {
                self.nodes.get_mut().remove(id);
            }
        }
        if file.is_none() {
            self.db.flush_durable()?;
            self.release_quarantine(true);
        } else if self.db.has_unsynced_normal() {
            self.sync_meta_wal_and_release_quarantine()?;
        }
        Ok(())
    }

    pub(super) fn replay_member_spill(&mut self, meta_dir: &Path) -> Result<()> {
        let intents = meta_db::load_write_intents_with_epoch(self.db.connection())?;
        let mut parts = BTreeMap::<u32, Vec<(RowKey, u64)>>::new();
        let unpublished: BTreeSet<_> = intents
            .iter()
            .filter_map(|(&(slab, row, _), &epoch)| {
                (epoch != 0
                    && self
                        .stripe_masks_cache
                        .get(&(slab, row))
                        .copied()
                        .unwrap_or(0)
                        == 0)
                    .then_some((slab, row))
            })
            .collect();
        if !unpublished.is_empty() {
            self.commit(|tx| {
                for &(slab, row) in &unpublished {
                    tx.execute(
                        "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2
                                AND expected_epoch<>0",
                        params![slab, row],
                    )?;
                }
                Ok(())
            })?;
        }
        let mut records = SpillStore::scan_valid_records(&meta_dir.join("spill"), self.pool_id)?;
        records.sort_unstable_by_key(|record| (record.location.segment_id, record.location.offset));
        for record in records {
            let key = record.key;
            let id = record.member_id;
            if record.pool_gen != self.generation
                || record.epoch == 0
                || intents.get(&(key.slab_id, key.stripe_idx, id)) != Some(&record.epoch)
                || unpublished.contains(&(key.slab_id, key.stripe_idx))
                || !self.roots.contains_key(&id)
            {
                continue;
            }
            let result = self.io.apply_redo(
                key.slab_id,
                key.stripe_idx,
                IoPriority::Meta,
                RedoMemberWrite {
                    member_id: id,
                    cluster_mask: record.cluster_mask,
                    row_crcs: record.row_crcs,
                    data_bytes: record.payload,
                },
            );
            self.observe(result)?;
            parts.entry(id).or_default().push((key, record.epoch));
        }
        for (id, parts) in parts {
            let result = self.io.flush_member(id);
            self.observe(result)?;
            let rows: Vec<_> = parts
                .iter()
                .map(|(key, _)| (key.slab_id, key.stripe_idx))
                .collect();
            self.commit(|tx| {
                meta_db::clear_write_intents_for_member(tx, id, &rows)?;
                Ok(())
            })?;
        }
        Ok(())
    }

    pub(crate) fn wb_member_recovered(&mut self, slab_id: u32, stripe_idx: u8, id: u32) {
        let key = RowKey {
            slab_id,
            stripe_idx,
        };
        if let Some(row) = self.wb_rows.get_mut(&key) {
            if row.usb_durable.insert(id) {
                self.scheduler.wb_wake.notify();
            }
            if row.usb_durable.len() == row.members.len() && row.prepared.is_none() {
                self.wb_rows.remove(&key);
            }
        }
    }

    pub(super) fn recover_wb_intents(&mut self) -> Result<()> {
        let intents = meta_db::load_write_intents_with_epoch(self.db.connection())?;
        let mut dirty = BTreeMap::<(u32, u8), Vec<(u32, u64)>>::new();
        for ((slab, row, id), epoch) in intents {
            dirty.entry((slab, row)).or_default().push((id, epoch));
        }
        let mut recover = BTreeMap::<u32, BTreeSet<(u32, u8)>>::new();
        for ((slab, row), members) in dirty {
            if !members.iter().any(|&(_, epoch)| epoch != 0) {
                continue;
            }
            let slab = self.slab(slab)?;
            let unavailable: Vec<_> = slab
                .members
                .iter()
                .copied()
                .filter(|id| {
                    !self.roots.contains_key(id) || members.iter().any(|&(member, _)| member == *id)
                })
                .collect();
            if unavailable.len() != 1
                || layout(self.config.raid_mode, slab.kind) == SlabLayout::Stripe
            {
                return Err(PoolError::MissingMembers {
                    member_ids: unavailable,
                });
            }
            let id = unavailable[0];
            if self.roots.contains_key(&id) {
                recover.entry(id).or_default().insert((slab.slab_id, row));
            }
        }
        for (id, rows) in recover {
            let report = self.synchronize_member_rows(id, |key| rows.contains(&key))?;
            if report.completed_rows != rows.len() as u64 {
                return Err(PoolError::MemberFailures {
                    member_ids: vec![id],
                    detail: report.faults.join(", "),
                });
            }
        }
        self.load_recovery_targets()?;
        self.mark_wb_recovery_targets()?;
        Ok(())
    }

    fn mark_wb_recovery_targets(&mut self) -> Result<()> {
        let mut stmt = self.db.connection().prepare(
            "SELECT DISTINCT i.member_id FROM write_intent_bitmap i JOIN stripe_alloc s
             USING(slab_id,stripe_idx) WHERE i.expected_epoch<>0 AND s.live_clusters>0",
        )?;
        let dirty = stmt
            .query_map([], |row| row.get::<_, u32>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        if !dirty.is_empty() {
            self.invalidate_capacity();
            self.stale.extend(dirty);
        }
        Ok(())
    }

    pub(super) fn wb_enabled(&self) -> bool {
        self.cache_mode == CacheMode::WriteBack
            && self.config.max_cache_bytes != 0
            && !self.read_only
            && !self.wb_transitioning
    }

    pub(super) fn wb_quarantine_wait(&self, now: Instant) -> Option<Duration> {
        // After the barrier, rows still owned by USB writes are released by
        // the scheduler's completion path.
        (self.cache_mode == CacheMode::WriteBack
            && !self.read_only
            && !self.wb_transitioning
            && (self.db.has_unsynced_normal()
                || !self.quarantine_slots.is_empty()
                || self.quarantine_rows.values().any(|row| !row.db_synced)))
        .then(|| (self.last_activity + WB_SMALL_DEADLINE).saturating_duration_since(now))
    }

    pub(super) fn wb_ram_used(&self) -> u64 {
        self.ram_base()
    }

    pub(super) fn make_wb_headroom(&mut self, exclude: Option<u64>) -> Result<()> {
        let threshold = u128::from(self.ram_limit_for_background()?) * 85;
        let base_limit = (threshold.saturating_sub(1) / 100) as u64;
        self.cu_cache
            .shrink_to(base_limit.saturating_sub(self.ram_base_without_cache()));
        self.evict_cu_cache_for_background(WB_ASSEMBLY_HEADROOM)?;
        while self.streams.non_empty_count() != 0 {
            let used = self.wb_ram_used();
            if u128::from(used) * 100 < threshold
                && self.background_ram_available()? >= WB_ASSEMBLY_HEADROOM
            {
                break;
            }
            let candidate = self
                .streams
                .ids()
                .into_iter()
                .filter(|id| {
                    Some(*id) != exclude
                        && self.open_files.contains_key(id)
                        && !self.large_stream_rows.values().any(|owner| owner == id)
                })
                .max_by_key(|&id| self.streams.get(id).unwrap().bytes.len())
                .or_else(|| {
                    self.streams.closed_files().find(|&id| {
                        Some(id) != exclude
                            && !self.large_stream_rows.values().any(|&owner| owner == id)
                    })
                });
            let Some(candidate) = candidate else { break };
            self.spill_stream(candidate)?;
        }
        Ok(())
    }

    pub(super) fn wb_small_wait(&self, now: Instant) -> Option<Duration> {
        if !self.wb_enabled() {
            return None;
        }
        let closed_at = self.streams.oldest_closed_at()?;
        let width = match self.config.raid_mode {
            RaidMode::Raid5 => STRIPE_CLUSTERS,
            RaidMode::Raid0 => self
                .slab_cache
                .values()
                .find(|slab| slab.kind == SlabKind::Small && slab.state == SlabState::Active)
                .map_or(STRIPE_CLUSTERS * self.expected.len(), |slab| {
                    slab.row_clusters(self.config.raid_mode)
                }),
        };
        if self.streams.closed_clusters() >= width as u64
            || u128::from(self.ram_base_without_cache()) * 100
                >= u128::from(self.ram_cache_bytes) * 70
        {
            Some(Duration::ZERO)
        } else {
            Some((closed_at + WB_SMALL_DEADLINE).saturating_duration_since(now))
        }
    }

    #[cfg(test)]
    pub(super) fn assemble_wb_small_row(&mut self) -> Result<Option<u64>> {
        let mut creation = None;
        loop {
            match self.assemble_wb_small_row_step(creation.take())? {
                WbSmallStep::Done(file) => return Ok(file),
                WbSmallStep::Create => {
                    creation = Some(self.allocate_wb_fresh_row(SlabKind::Small).map(|_| ()));
                }
            }
        }
    }

    pub(super) fn assemble_wb_small_row_step(
        &mut self,
        creation: Option<Result<()>>,
    ) -> Result<WbSmallStep<Option<u64>>> {
        self.make_wb_headroom(None)?;
        if self.streams.oldest_closed_at().is_none() {
            return Ok(WbSmallStep::Done(None));
        }

        // Leading sparse-only streams need neither a slab nor a scheduler entry.
        let sparse: Vec<_> = self
            .streams
            .closed_files()
            .take(STRIPE_CLUSTERS)
            .take_while(|&file| {
                self.streams
                    .get(file)
                    .unwrap()
                    .bytes
                    .iter()
                    .all(|&byte| byte == 0)
            })
            .collect();
        if !sparse.is_empty() {
            let extends: Vec<_> = sparse
                .iter()
                .map(|&file| {
                    let stream = self.streams.get(file).unwrap();
                    (
                        file,
                        stream.offset + stream.bytes.len() as u64,
                        stream.last_write_ns,
                    )
                })
                .collect();
            self.commit_foreground(|tx| {
                for &(file, size, modified) in &extends {
                    update_size(tx, file, size, Some(modified))?;
                }
                Ok(())
            })?;
            for file in sparse {
                self.streams.forget(file);
                self.nodes.get_mut().remove(file);
            }
            return Ok(WbSmallStep::Done(None));
        }

        let key = match self.wb_small_row_after_creation(creation) {
            Ok(Some(key)) => key,
            Ok(None) => return Ok(WbSmallStep::Create),
            Err(PoolError::OutOfSpace(_)) => {
                if !self.quarantine_slots.is_empty() {
                    self.sync_meta_wal_and_release_quarantine()?;
                }
                let file = self.streams.closed_files().next().unwrap();
                self.spill_stream(file)?;
                return Ok(WbSmallStep::Done(
                    (self.compression != CompressionCodec::None).then_some(file),
                ));
            }
            Err(error) => return Err(error),
        };
        let slab = self.slab(key.slab_id)?;
        let width = slab.row_clusters(self.config.raid_mode);
        let copies = if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
            2
        } else {
            1
        };
        let headroom = (width * copies * CLUSTER_SIZE) as u64;
        self.evict_cu_cache_for_background(headroom)?;
        if self.background_ram_available()? < headroom {
            let file = self.streams.closed_files().next().unwrap();
            self.spill_stream(file)?;
            return Ok(WbSmallStep::Done(None));
        }
        self.assembly_reserved_bytes += headroom;
        let result = self.submit_wb_small_row(key, &slab, width, None);
        self.assembly_reserved_bytes -= headroom;
        result.map(|()| WbSmallStep::Done(None))
    }

    pub(super) fn admit_compressed_small_tail(
        &mut self,
        file: u64,
        creation: Option<Result<()>>,
    ) -> Result<WbSmallStep<()>> {
        let key = match self.wb_small_row_after_creation(creation) {
            Ok(Some(key)) => key,
            Ok(None) => return Ok(WbSmallStep::Create),
            Err(PoolError::OutOfSpace(_) | PoolError::MissingMembers { .. }) => {
                return Ok(WbSmallStep::Done(()))
            }
            Err(error) => return Err(error),
        };
        let slab = self.slab(key.slab_id)?;
        let width = slab.row_clusters(self.config.raid_mode);
        let headroom = (width * CLUSTER_SIZE * 2) as u64;
        self.evict_cu_cache_for_background(headroom)?;
        if self.background_ram_available()? >= headroom {
            self.assembly_reserved_bytes += headroom;
            let result = self.submit_wb_small_row(key, &slab, width, Some(file));
            self.assembly_reserved_bytes -= headroom;
            result?;
        }
        Ok(WbSmallStep::Done(()))
    }

    #[cfg(test)]
    pub(super) fn admit_wb_file_for_flush(&mut self, file: u64) -> Result<bool> {
        let mut creation = None;
        loop {
            match self.admit_wb_file_for_flush_step(file, creation.take())? {
                WbSmallStep::Done(raw) => return Ok(raw),
                WbSmallStep::Create => {
                    creation = Some(self.allocate_wb_fresh_row(SlabKind::Small).map(|_| ()));
                }
            }
        }
    }

    pub(super) fn admit_wb_file_for_flush_step(
        &mut self,
        file: u64,
        mut creation: Option<Result<()>>,
    ) -> Result<WbSmallStep<bool>> {
        if self.compression == CompressionCodec::None
            && self.config.raid_mode == RaidMode::Raid0
            && self.expected.len() > 1
        {
            return Ok(WbSmallStep::Done(false));
        }
        while let Some(stream) = self.streams.get(file) {
            if stream.bytes.is_empty()
                || stream.staged_until > stream.offset
                || stream.bytes.iter().all(|&byte| byte == 0)
            {
                break;
            }
            self.evict_cu_cache_for_background(WB_ASSEMBLY_HEADROOM)?;
            if self.background_ram_available()? < WB_ASSEMBLY_HEADROOM {
                break;
            }
            let key = match self.wb_small_row_after_creation(creation.take()) {
                Ok(Some(key)) => key,
                Ok(None) => return Ok(WbSmallStep::Create),
                Err(PoolError::OutOfSpace(_)) if self.compression != CompressionCodec::None => {
                    self.spill_stream(file)?;
                    return Ok(WbSmallStep::Done(true));
                }
                Err(PoolError::OutOfSpace(_) | PoolError::MissingMembers { .. }) => break,
                Err(error) => return Err(error),
            };
            let slab = self.slab(key.slab_id)?;
            let width = slab.row_clusters(self.config.raid_mode);
            let headroom = (width * CLUSTER_SIZE * 2) as u64;
            self.evict_cu_cache_for_background(headroom)?;
            if self.background_ram_available()? < headroom {
                break;
            }
            self.assembly_reserved_bytes += headroom;
            let result = self.submit_wb_small_row(key, &slab, width, Some(file));
            self.assembly_reserved_bytes -= headroom;
            result?;
        }
        Ok(WbSmallStep::Done(false))
    }

    fn wb_small_row_after_creation(
        &mut self,
        creation: Option<Result<()>>,
    ) -> Result<Option<RowKey>> {
        if let Some(result) = creation {
            result?;
        }
        self.find_wb_fresh_row(SlabKind::Small)
    }

    fn submit_wb_small_row(
        &mut self,
        key: RowKey,
        slab: &Slab,
        width: usize,
        file: Option<u64>,
    ) -> Result<()> {
        let mut changes = Vec::new();
        let mut consumed = Vec::new();
        let mut adopted = Vec::new();
        let mut publish = Publish::default();
        let generation = self.stage.generation();
        for file in file
            .into_iter()
            .chain(self.streams.closed_files().filter(|_| file.is_none()))
        {
            let stream = self.streams.get(file).unwrap();
            let remaining = width - changes.len();
            if remaining == 0 || consumed.len() == width {
                break;
            }
            let logical = stream.offset / CLUSTER;
            let mut len = 0;
            while len < stream.bytes.len() && changes.len() < width {
                let start = stream.offset + len as u64;
                let index = len / CLUSTER_SIZE;
                let slot = changes.len() as u8;
                if let Some(cu) = stream.prepared_cus.get(&start) {
                    if let Some((meta, bytes)) = &cu.encoded {
                        if changes.len() + meta.physical_len as usize <= width {
                            publish.mappings.push(ExtentMapping {
                                file_id: file,
                                logical_cluster: start / CLUSTER,
                                address: Address {
                                    slab: key.slab_id,
                                    row: key.stripe_idx,
                                    slot,
                                },
                                cluster_len: meta.cluster_len,
                                physical_len: meta.physical_len,
                                codec: meta.codec,
                                compressed_bytes: meta.compressed_bytes,
                            });
                            changes.extend(
                                bytes
                                    .chunks_exact(CLUSTER_SIZE)
                                    .enumerate()
                                    .map(|(i, bytes)| (slot + i as u8, bytes.to_vec())),
                            );
                            len += cu.actual_len;
                            adopted.push((file, start));
                            continue;
                        }
                    }
                }
                let end = (len + CLUSTER_SIZE).min(stream.bytes.len());
                let bytes = &stream.bytes[len..end];
                len = end;
                if bytes.iter().all(|&byte| byte == 0) {
                    continue;
                }
                let mut data = vec![0; CLUSTER_SIZE];
                data[..bytes.len()].copy_from_slice(bytes);
                changes.push((slot, data));
                publish.mappings.push(ExtentMapping::raw(
                    file,
                    logical + index as u64,
                    Address {
                        slab: key.slab_id,
                        row: key.stripe_idx,
                        slot,
                    },
                    1,
                ));
            }
            let end = stream.offset + len as u64;
            publish.clear_range(file, logical, end.div_ceil(CLUSTER), generation);
            publish.extends.push((file, end, stream.last_write_ns));
            consumed.push((file, len, len == stream.bytes.len()));
        }
        let (kind, writes) = self.prepare_row_with(
            slab,
            key.stripe_idx,
            &changes,
            RowPreparation::FreshZero,
            RedoKind::Rmw,
        )?;
        let all_members = slab
            .members
            .iter()
            .all(|&id| writes.iter().any(|write| write.member_id == id));
        let row = (key.slab_id, key.stripe_idx, kind, writes, publish);
        if all_members && self.wb_enabled() {
            self.queue_wb_rows(vec![row])?;
        } else {
            // This row may carry a WB reservation from an earlier admission.
            // Clear its intent before handing the row to the Redo path.
            if self.wb_reserved.contains_key(&key) {
                self.commit(|tx| {
                    tx.execute("DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2 AND expected_epoch<>0",
                        params![key.slab_id, key.stripe_idx])?;
                    Ok(())
                })?;
                self.wb_reserved.remove(&key);
            }
            self.commit_drain_rows(vec![row])?;
        }
        for (file, start) in adopted {
            self.streams.adopt_cus(file, [start]);
        }
        for (file, len, done) in consumed {
            self.cancel_compress_jobs(Some(file));
            if done {
                self.streams.forget(file);
            } else {
                self.streams.consume(file, len);
            }
        }
        self.ram_budget.notify_all();
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_DECODER_RESIZE: RefCell<Option<Box<dyn FnOnce(&ZstdDecoderPool)>>> =
        RefCell::new(None);
}

impl V6Pool {
    pub(crate) fn override_cache(
        &self,
        mode: Option<CacheMode>,
        ram_bytes: Option<u64>,
        max_bytes: Option<u64>,
    ) -> Result<()> {
        let check_budget = |s: &State| {
            if let Some(bytes) = ram_bytes.filter(|&bytes| bytes != 0) {
                let ledger = s.ram_budget.lock_ledger();
                let conservative_codec = s.codec_context_bytes();
                let non_evictable =
                    s.ram_base_without_cache() + conservative_codec + ledger.read + ledger.compress;
                drop(ledger);
                if non_evictable > bytes {
                    return Err(PoolError::Busy);
                }
            }
            Ok(())
        };
        let apply_budgets = |s: &mut State| {
            if let Some(bytes) = ram_bytes {
                #[cfg(test)]
                BEFORE_DECODER_RESIZE.with(|hook| {
                    if let Some(hook) = hook.take() {
                        hook(&s.ram_budget.zstd_decoders);
                    }
                });
                s.ram_cache_bytes = bytes;
                s.ram_budget.zstd_decoders.resize(decoder_slots(bytes));
                let ledger = s.ram_budget.lock_ledger();
                let non_evictable = s.ram_base_without_cache()
                    + s.codec_context_bytes()
                    + ledger.read
                    + ledger.compress;
                drop(ledger);
                s.cu_cache
                    .shrink_to(s.cu_cache_cap().min(bytes.saturating_sub(non_evictable)));
            }
            if let Some(bytes) = max_bytes {
                s.config.max_cache_bytes = bytes;
                s.invalidate_capacity();
            }
            s.scheduler
                .set_budgets(s.ram_cache_bytes, s.config.max_cache_bytes);
            s.ram_budget.notify_all();
        };
        let _drain = mode.map(|_| self.inner.lock_drain("override_cache"));
        if mode == Some(CacheMode::WriteThrough) {
            self.with(|s| {
                check_budget(s)?;
                s.wb_transitioning = true;
                Ok(())
            })?;
            let mut transition = WbTransitionGuard(Some(&self.inner));
            loop {
                let done = self.with(|s| {
                    check_budget(s)?;
                    if !s.wb_rows.is_empty()
                        || s.quarantine_rows
                            .keys()
                            .any(|&key| s.scheduler.has_pending_row(key))
                    {
                        return Ok(false);
                    }
                    for id in s.streams.ids() {
                        s.stage_stream_tail(id, false, SyncMode::Full)?;
                        s.streams.forget(id);
                    }
                    s.clear_wb_reservations()?;
                    s.sync_meta_wal_and_release_quarantine()?;
                    s.stage.ensure_wal_synced()?;
                    s.stage.set_sync_full(true)?;
                    s.db.set_sync_mode(SyncMode::Full)?;
                    s.cache_mode = CacheMode::WriteThrough;
                    s.wb_transitioning = false;
                    s.invalidate_capacity();
                    apply_budgets(s);
                    Ok(true)
                })?;
                if done {
                    transition.0 = None;
                    return Ok(());
                }
                self.inner.wait_wb_usb()?;
            }
        }
        self.with(|s| {
            check_budget(s)?;
            if let Some(CacheMode::WriteBack) = mode {
                s.stage.set_sync_full(false)?;
                s.cache_mode = CacheMode::WriteBack;
                s.invalidate_capacity();
            }
            apply_budgets(s);
            Ok(())
        })
    }
}

#[cfg(all(test, windows))]
mod runtime_swap_tests {
    use super::*;

    #[test]
    fn fallback_flush_requires_old_runtime_sync_before_acknowledging_rows() {
        let dir = tempfile::tempdir().unwrap();
        let members = (0..3)
            .map(|id| {
                let root = dir.path().join(format!("member-{id}"));
                fs::create_dir(&root).unwrap();
                SlabMember {
                    hub_id: None,
                    location: MemberRoot {
                        member_id: id,
                        label: format!("member-{id}"),
                        root,
                    },
                }
            })
            .collect::<Vec<_>>();
        let pool = V6Pool::init(
            members.clone(),
            &dir.path().join("meta"),
            V6PoolConfig {
                raid_mode: RaidMode::Raid5,
                member_quota_bytes: Some(4 * SLAB_DISK_BYTES),
                ..Default::default()
            },
        )
        .unwrap();
        pool.with(|state| {
            for member in &members {
                let root = member.location.root.clone();
                let label = root.to_string_lossy().into_owned();
                state.device_identities.insert(
                    root,
                    crate::MemberDeviceIdentity {
                        volume_id: Some(label.clone()),
                        physical_disk_id: Some(member.location.member_id),
                        transport: crate::device_id::StorageTransport::Usb {
                            device_id: label,
                            hub_id: "test-hub".into(),
                        },
                    },
                );
            }
            Ok(())
        })
        .unwrap();
        pool.stop_workers();
        for worker in std::mem::take(&mut *pool.threads.lock().unwrap()) {
            worker.join().unwrap();
        }
        let file = pool.create_file("row", 0).unwrap().id;
        let data = vec![0x67; 2 * crate::v6::STRIPE_SIZE];
        pool.write_at(file, 0, &data).unwrap();
        let (old_io, key, epoch) = pool
            .with(|state| {
                let (&key, row) = state.wb_rows.first_key_value().unwrap();
                Ok((Arc::clone(&state.io), key, row.epoch))
            })
            .unwrap();

        // Complete the writes under the same entry the production worker uses.
        let writer = pool.inner.enter_wb_writer().unwrap();
        let scheduler = &pool.inner.scheduler;
        let id = 1;
        let piece = scheduler.pop_next_submittable(id).unwrap();
        old_io
            .apply_redo(
                key.slab_id,
                key.stripe_idx,
                IoPriority::FastWrite,
                RedoMemberWrite {
                    member_id: id,
                    cluster_mask: piece.cluster_mask,
                    row_crcs: piece.row_crcs,
                    data_bytes: Arc::unwrap_or_clone(scheduler.piece_payload(id, &piece).unwrap()),
                },
            )
            .unwrap();

        assert!(old_io.has_dirty_handles_for_test(id).unwrap());
        thread::scope(|scope| {
            let swap = scope.spawn(|| pool.set_hub_write_limits(BTreeMap::new(), BTreeMap::new()));
            let deadline = Instant::now() + Duration::from_secs(2);
            while !pool.inner.wb_quiesce.0.lock().unwrap().pausing {
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
            pool.with(|state| {
                assert_eq!(state.io.generation(), old_io.generation());
                scheduler.complete_inflight_with_generation(
                    id,
                    key,
                    epoch,
                    true,
                    old_io.generation(),
                )
            })
            .unwrap();
            drop(writer);
            swap.join().unwrap().unwrap();
        });

        assert!(!old_io.has_dirty_handles_for_test(id).unwrap());
        let io = pool
            .with(|state| {
                assert_eq!(state.synced_runtime_gen[&id], old_io.generation());
                Ok(Arc::clone(&state.io))
            })
            .unwrap();
        io.force_flush_volume_fallback();
        let outcome = io
            .enqueue_flush_member_outcome(id, IoPriority::FastWrite)
            .unwrap()
            .wait()
            .unwrap();
        assert!(!outcome.volume_synced);
        assert_eq!(outcome.runtime_gen, io.generation());
        assert_ne!(outcome.runtime_gen, old_io.generation());

        let batch = scheduler.take_flush_batch(id, 0, Duration::ZERO).unwrap();
        pool.with(|state| {
            // Simulate a replacement without evidence of a sync of the old runtime.
            let synced = state.synced_runtime_gen.remove(&id).unwrap();
            let err = state
                .finish_wb_flush_batch(id, &batch, outcome)
                .unwrap_err();
            assert!(matches!(
                err,
                PoolError::MemberIo {
                    op: MemberOp::Sync,
                    ..
                }
            ));
            assert!(meta_db::write_intents(state.db.connection(), id)?
                .contains(&(key.slab_id, key.stripe_idx)));
            assert!(!state.wb_rows[&key].usb_durable.contains(&id));

            state.synced_runtime_gen.insert(id, synced);
            state.finish_wb_flush_batch(id, &batch, outcome)?;
            assert!(!meta_db::write_intents(state.db.connection(), id)?
                .contains(&(key.slab_id, key.stripe_idx)));
            assert!(state.wb_rows[&key].usb_durable.contains(&id));
            Ok(())
        })
        .unwrap();
        let mut read = vec![0; data.len()];
        assert_eq!(pool.read_at(file, 0, &mut read).unwrap(), data.len());
        assert_eq!(read, data);
    }
}
