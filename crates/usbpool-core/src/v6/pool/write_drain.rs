//! Foreground writes, stage cleanup, redo replay, and draining staged rows.

use super::*;
use crate::v6::{K_MAX, STRIPE_CLUSTERS, STRIPE_SIZE};

impl BatchWriteResults {
    pub(super) fn wait(io: &SlabIoRuntime, pending: Vec<(RowWriteOutcome, Result<Completion<()>>)>) -> Self {
        let mut errors = Vec::new();
        let mut rows = Vec::with_capacity(pending.len());
        for (mut outcome, completion) in pending {
            match completion.and_then(Completion::wait) {
                Ok(()) => outcome.write_ok = true,
                Err(error) => errors.push((outcome.member_id, error)),
            }
            rows.push(outcome);
        }
        let members: BTreeSet<_> = rows.iter().map(|row| row.member_id).collect();
        let mut flushed = BTreeSet::new();
        #[cfg(not(test))]
        let flushes = io.flush_members(members.iter().copied());
        #[cfg(test)]
        let flushes = if members
            .iter()
            .any(|&id| mirror_crash_hooks::member_fault(id, MemberOp::Sync).is_some())
        {
            members
                .iter()
                .map(|&id| {
                    mirror_crash_hooks::member_fault(id, MemberOp::Sync)
                        .map_or_else(|| io.flush_member(id), Err)
                })
                .collect()
        } else {
            io.flush_members(members.iter().copied())
        };
        for (id, result) in members.iter().copied().zip(flushes) {
            match result {
                Ok(()) => {
                    flushed.insert(id);
                }
                Err(error) => errors.push((id, error)),
            }
        }
        for row in &mut rows {
            row.flush_ok = flushed.contains(&row.member_id);
        }
        Self { rows, errors }
    }
}

impl Inner {
    pub(super) fn run_drain_action(&self, action: DrainAction) -> Result<()> {
        match action {
            DrainAction::None => Ok(()),
            DrainAction::Wake => {
                self.wake_drain();
                Ok(())
            }
            DrainAction::Drain(file, reason) => self.drain_unlocked(file, reason),
        }
    }

    fn drain_unlocked(&self, file: Option<u64>, reason: &'static str) -> Result<()> {
        let _drain = self.lock_drain_during_resync(reason);
        self.drain_locked(file, reason)
    }

    fn create_large_slab_unlocked(&self, file: u64) -> Result<()> {
        let _drain = self.lock_drain_during_resync("create_large_slab");
        let Some(((io, slab), cached_at)) = self.with_file_for_write(file, |state| {
            state.can_write()?;
            if !state.full_rows(file)? {
                return Ok(None);
            }
            let mut allocator = state.allocator()?;
            let work = match state.begin_create_slab(&mut allocator, SlabKind::Large) {
                Ok(work) => work,
                Err(PoolError::OutOfSpace(_)) => {
                    state.spill_stream(file)?;
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            Ok(Some((
                work,
                state.disk_free_cache.as_ref().map(|(at, _)| *at),
            )))
        })?
        else {
            return Ok(());
        };
        let results = io.ensure_slab_members(slab.members.iter().copied(), slab.slab_id, true);
        self.with(|state| {
            // A concurrent space query can sample free bytes before the slab exists on USB.
            if state.disk_free_cache.as_ref().map(|(at, _)| *at) != cached_at {
                state.invalidate_capacity();
                state.disk_free_cache = None;
            }
            state.complete_creating(&slab, true, results)
        })
    }

    pub(super) fn background_drain(&self) -> Result<()> {
        self.with(|state| {
            state.writable()?;
            if state.wb_quarantine_wait(Instant::now()) == Some(Duration::ZERO) {
                state.sync_meta_wal_and_release_quarantine()?;
            }
            for _ in 0..WB_ADMISSION_ROWS {
                if state.wb_small_wait(Instant::now()) != Some(Duration::ZERO) {
                    break;
                }
                state.assemble_wb_small_row()?;
            }
            Ok(())
        })?;
        let (idle, dirty, pressure, threshold, flush) = self.with(|state| {
            state.writable()?;
            let used = state.stage.used_bytes()?;
            let threshold = state.wt_threshold_reached(used);
            if !threshold {
                state.wt_drain_grace = None;
            }
            Ok((
                state.last_activity.elapsed() >= state.drain_idle(),
                used != 0 || state.streams.non_empty_count() != 0,
                state.drain_pressure_reason()?,
                threshold,
                state.unflushed_rows >= FLUSH_BATCH_ROWS,
            ))
        })?;
        if let Some(reason) = pressure {
            self.drain_locked(None, reason)?;
        } else if idle && dirty {
            self.drain_locked(None, "idle")?;
        } else if threshold {
            self.drain_selected_locked(None, "write_through_threshold", true)?;
        } else if idle || flush {
            self.flush_queued_rows_locked(if flush {
                "queued_row_threshold"
            } else {
                "idle"
            })?;
        }
        if idle {
            self.with(|state| {
                if state.last_activity.elapsed() >= state.drain_idle() {
                    state.clean_stage()?;
                    state.flush_size_cleanup(None, SyncMode::Full)?;
                    state.flush_range_cleanup(None, SyncMode::Full)?;
                    state.stage.checkpoint_passive()?;
                    state.db.checkpoint_passive()?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    pub(super) fn flush_queued_rows_unlocked(&self) -> Result<()> {
        let _drain = self.lock_drain_during_resync("foreground_queued_rows");
        self.flush_queued_rows_locked("foreground_queued_rows")
    }

    pub(super) fn flush_queued_rows_locked(&self, reason: &'static str) -> Result<()> {
        let Some((io, rows, members, batch)) = self.with(|state| {
            if state.unflushed_rows == 0 {
                return Ok(None);
            }
            state.writable()?;
            state.probe_roots();
            if let Some(id) = state
                .unflushed_members
                .iter()
                .find(|id| !state.roots.contains_key(id))
                .copied()
            {
                state.pending = true;
                return Err(state.member_failure(
                    id,
                    MemberOp::Sync,
                    "member offline while flushing Redo".into(),
                ));
            }
            if let Err(error) = state.check_write_members() {
                state.pending = true;
                return Err(error);
            }
            state.redo_in_flight = true;
            state.flushing_files = std::mem::take(&mut state.unflushed_files);
            let batch = BatchSize {
                rows: state.unflushed_rows as u64,
                files: state.flushing_files.len() as u64,
                clusters: std::mem::take(&mut state.diagnostic_unflushed_clusters),
                ..BatchSize::default()
            };
            state.unflushed_rows = 0;
            state.detached_drain_rows = state.inflight_rows.len();
            Ok(Some((
                Arc::clone(&state.io),
                std::mem::take(&mut state.inflight_rows),
                std::mem::take(&mut state.unflushed_members),
                batch,
            )))
        })?
        else {
            return Ok(());
        };
        let mut timer = diagnostics::time(
            &self.timings,
            "v6.usb.queued_rows_completion_wait",
            Some(reason),
        );
        if let Some(timer) = &mut timer {
            timer.batch = batch;
        }
        let mut results: Vec<_> = rows
            .into_iter()
            .flat_map(|row| row.members)
            .map(|(_, completion)| completion.wait())
            .collect();
        results.extend(io.flush_members(members));
        drop(timer);
        self.with(|state| {
            state.detached_drain_rows = 0;
            state.flushing_files.clear();
            self.drain_done.notify_all();
            self.observe_completed_io(state, results)?;
            state.redo_in_flight = false;
            state.truncate_redo_if_idle()
        })
    }

    fn observe_completed_io(&self, state: &mut State, results: Vec<Result<()>>) -> Result<()> {
        if let Err(error) = state
            .observe_member_results(results)
            .and_then(|()| state.writable())
        {
            state.redo_in_flight = false;
            state.pending = true;
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn drain_locked(&self, file: Option<u64>, reason: &'static str) -> Result<()> {
        self.drain_selected_locked(file, reason, false)
    }

    fn drain_selected_locked(
        &self,
        file: Option<u64>,
        reason: &'static str,
        mut threshold: bool,
    ) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.drain.inclusive", Some(reason));
        if self.with(|state| {
            if !state.read_only && !threshold && file.is_none() {
                state.wt_drain_grace = None;
                if state.cache_mode == CacheMode::WriteThrough
                    && (reason == "stage_pressure"
                        || (reason == "write_backpressure" && state.stage_write_pressure()?))
                {
                    diagnostics::event(&state.timings, "v6.drain.wt_pressure_bypass", Some(reason));
                }
            }
            Ok(state.read_only)
        })? {
            return Ok(());
        }
        loop {
            self.flush_queued_rows_locked(reason)?;
            let Some((io, mut rows, pending, batch, batch_timer)) = self.with(|state| {
                // Foreground rows can arrive during the flush. Flush them before reading
                // any published rows to prepare staged changes.
                if state.unflushed_rows != 0 {
                    return Ok(None);
                }
                let selection = if threshold {
                    state.writable()?;
                    state.clean_stage()?;
                    if let Some(reason) = state.drain_pressure_reason()? {
                        state.wt_drain_grace = None;
                        if state.cache_mode == CacheMode::WriteThrough {
                            diagnostics::event(
                                &state.timings,
                                "v6.drain.wt_pressure_bypass",
                                Some(reason),
                            );
                        }
                        threshold = false;
                        DrainSelection::All
                    } else {
                        let Some(selection) = state.wt_drain_selection(Instant::now())? else {
                            return Ok(None);
                        };
                        selection
                    }
                } else {
                    DrainSelection::All
                };
                state.can_write()?;
                let Some(mut batch) = state.prepare_drain_batch(file, selection)? else {
                    return Ok(None);
                };
                let mut batch_timer = diagnostics::time(
                    &self.timings,
                    "v6.drain.prepared_batch.inclusive",
                    Some(reason),
                );
                if let Some(timer) = &mut batch_timer {
                    let ranges = batch.rows.iter().flat_map(|row| &row.4.clear_stage);
                    let files: BTreeSet<_> = ranges
                        .clone()
                        .map(|range| range.0)
                        .chain(batch.sparse.iter().map(|(cluster, _)| cluster.file))
                        .chain(batch.consumed.iter().map(|&(id, _, _)| id))
                        .collect();
                    timer.batch = BatchSize {
                        files: files.len() as u64,
                        clusters: ranges.map(|&(_, start, end)| end - start).sum::<u64>()
                            + batch.sparse.len() as u64,
                        rows: batch.rows.len() as u64,
                        open_files_included: files
                            .iter()
                            .filter(|id| state.open_files.contains_key(id))
                            .count() as u64,
                        open_files_excluded: state
                            .open_files
                            .keys()
                            .filter(|&&id| {
                                file.is_none_or(|target| target == id)
                                    && !files.contains(&id)
                                    && (state.stage.has_file(id)
                                        || state.streams.get(id).is_some_and(|stream| {
                                            stream.staged_until
                                                < stream.offset + stream.bytes.len() as u64
                                        }))
                            })
                            .count() as u64,
                        all_batches: u64::from(selection == DrainSelection::All),
                        prefer_closed_batches: u64::from(selection != DrainSelection::All),
                    };
                }
                // Degraded reads can reconstruct data from another file in this row.
                let mut sharing = BTreeSet::new();
                if state.config.raid_mode == RaidMode::Raid5 {
                    let mut query = state.db.connection().prepare_cached(
                        "SELECT DISTINCT file_id FROM file_extents WHERE slab_id=?1
                         AND slab_slot_start<?3 AND slab_slot_start+cluster_len>?2",
                    )?;
                    for &(slab, row, _, _, _) in &batch.rows {
                        let start = u32::from(row) * SLOTS_PER_ROW;
                        let ids = query
                            .query_map(params![slab, start, start + SLOTS_PER_ROW], |row| {
                                row.get::<_, u64>(0)
                            })?;
                        for id in ids {
                            sharing.insert(id?);
                        }
                    }
                }
                let rows = state.begin_drain_rows(std::mem::take(&mut batch.rows), 0)?;
                state.detached_drain_rows = rows.len();
                state.draining_files.extend(
                    rows.iter()
                        .flat_map(|row| row.publish.clear_stage.iter().map(|&(file, _, _)| file)),
                );
                state
                    .draining_files
                    .extend(batch.sparse.iter().map(|(cluster, _)| cluster.file));
                state
                    .draining_files
                    .extend(batch.consumed.iter().map(|&(file, _, _)| file));
                state.draining_files.extend(sharing);
                let pending = state.enqueue_prepared_batch(&rows, IoPriority::Background);
                Ok(Some((
                    Arc::clone(&state.io),
                    rows,
                    pending,
                    batch,
                    batch_timer,
                )))
            })?
            else {
                if self.with(|state| Ok(state.unflushed_rows == 0))? {
                    return Ok(());
                }
                continue;
            };
            let usb_timer = diagnostics::time(
                &self.timings,
                "v6.usb.drain_batch_completion_wait",
                Some(reason),
            );
            let results = BatchWriteResults::wait(&io, pending);
            drop(usb_timer);
            self.with(|state| {
                let publication = state
                    .finish_prepared_batch(&mut rows, results)
                    .and_then(|()| state.writable())
                    .and_then(|()| {
                        if rows.is_empty() {
                            Ok(())
                        } else {
                            state.publish_rows(&rows)
                        }
                    });
                state.redo_in_flight = false;
                state.pending |= publication.is_err();
                state.detached_drain_rows = 0;
                state.draining_files.clear();
                self.drain_done.notify_all();
                publication?;
                if !rows.is_empty() {
                    state.truncate_redo_if_idle()?;
                    state.clean_stage()?;
                }
                state.finish_drain_batch(&batch.sparse, batch.consumed, batch.allocation_error)
            })?;
            drop(batch_timer);
            if threshold
                && !self.with(|state| Ok(state.wt_threshold_reached(state.stage.used_bytes()?)))?
            {
                return Ok(());
            }
        }
    }
}

impl State {
    pub(super) fn can_write(&mut self) -> Result<()> {
        self.writable()?;
        self.clean_stage_ranges()?;
        if self
            .last_root_probe
            .is_none_or(|t| t.elapsed() >= Duration::from_millis(500))
        {
            self.probe_roots();
        }
        self.check_write_members()?;
        self.last_activity = Instant::now();
        Ok(())
    }

    pub(super) fn check_write_members(&mut self) -> Result<()> {
        let mut ids = self.missing_ids();
        let allowed = usize::from(self.config.raid_mode == RaidMode::Raid5);
        if allowed == 0 && self.cache_mode == CacheMode::WriteBack {
            ids.extend(
                self.expected
                    .keys()
                    .copied()
                    .filter(|id| self.scheduler.is_stale(*id)),
            );
            ids.sort_unstable();
            ids.dedup();
        }
        if ids.len() > allowed {
            for &id in &ids {
                self.member_failure(id, MemberOp::Write, "member is offline".into());
            }
            return Err(PoolError::MissingMembers { member_ids: ids });
        }
        Ok(())
    }

    pub(crate) fn commit<T>(
        &mut self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.commit_with_sync(SyncMode::Full, operation)
    }

    pub(super) fn foreground_sync(&self) -> SyncMode {
        match self.cache_mode {
            CacheMode::WriteThrough => SyncMode::Full,
            CacheMode::WriteBack => SyncMode::Normal,
        }
    }

    pub(super) fn commit_foreground<T>(
        &mut self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.commit_with_sync(self.foreground_sync(), operation)
    }

    pub(super) fn commit_with_sync<T>(
        &mut self,
        mode: SyncMode,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let seq = self.alloc_seq()?;
        let value = self.commit_meta(seq, mode, operation)?;
        self.tx_seq = seq;
        #[cfg(test)]
        {
            // Unit fixtures can update slab state directly through this transaction helper.
            let slabs = super::space::load_slabs(self.db.connection())?;
            if self.slab_cache != slabs {
                self.invalidate_capacity();
                self.committed_slabs = super::space::count_committed_slabs(&slabs);
                self.slab_cache = slabs;
            }
        }
        Ok(value)
    }

    pub(super) fn commit_meta_full<T>(
        &mut self,
        seq: u64,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.commit_meta(seq, SyncMode::Full, operation)
    }

    fn commit_meta<T>(
        &mut self,
        seq: u64,
        mode: SyncMode,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let sizes = &self.completed_size_cleanup;
        let ranges = &self.completed_range_cleanup;
        let apply = |tx: &Transaction<'_>| {
            let deleted = delete_size_cleanup(tx, sizes.iter().copied())?;
            delete_range_cleanup(tx, ranges.iter().copied())?;
            Ok((operation(tx)?, deleted))
        };
        let result = match mode {
            SyncMode::Full => self.db.commit_full(seq, apply).map(|(value, _)| value),
            SyncMode::Normal => self.db.commit_normal(seq, apply),
        };
        if result.is_err() {
            self.clear_lookup_caches();
            self.invalidate_capacity();
            // Reload committed rows while keeping outstanding USB work and all
            // in-memory reservations. The exact allocator combines both again.
            if let Err(error) = self.reload_allocation_cache() {
                self.remember(&error);
                self.pending = true;
            }
        }
        let (value, deleted) = result?;
        if mode == SyncMode::Full && seq > self.tx_seq {
            self.release_quarantine(true);
        }
        self.finish_merged_size_cleanup(deleted);
        self.completed_range_cleanup.clear();
        Ok(value)
    }

    fn finish_merged_size_cleanup(&mut self, deleted: u64) {
        self.completed_size_cleanup.clear();
        if deleted != 0 {
            let mut timer = diagnostics::time(&self.timings, "v6.meta.size_cleanup.merged", None);
            if let Some(timer) = &mut timer {
                timer.batch.files = deleted;
            }
        }
    }

    pub(super) fn next_tx(&self) -> Result<u64> {
        self.next_seq
            .checked_add(1)
            .filter(|&seq| seq < SQLITE_END)
            .ok_or_else(|| invalid("metadata transaction counter exhausted"))
    }

    pub(super) fn alloc_seq(&mut self) -> Result<u64> {
        self.next_seq = self.next_tx()?;
        Ok(self.next_seq)
    }

    pub(super) fn reload_stage_cleanup(&mut self) -> Result<()> {
        let conn = self.db.connection();
        self.has_pending_range_cleanup =
            conn.query_row("SELECT EXISTS(SELECT 1 FROM v6_stage_cleanup)", [], |r| {
                r.get(0)
            })?;
        let mut stmt = conn.prepare_cached("SELECT file_id FROM v6_stage_size_cleanup")?;
        self.pending_size_cleanup = stmt
            .query_map([], |row| row.get(0))?
            .filter(|id| match id {
                Ok(id) => !self.completed_size_cleanup.contains(id),
                Err(_) => true,
            })
            .collect::<rusqlite::Result<_>>()?;
        self.has_pending_stage_cleanup =
            self.has_pending_range_cleanup || !self.pending_size_cleanup.is_empty();
        Ok(())
    }
}

pub(super) fn update_size(tx: &Transaction<'_>, file: u64, size: u64, modified: Option<i64>) -> Result<()> {
    tx.execute(
        "UPDATE nodes SET size=max(size,?1),modified_ns=COALESCE(?2,modified_ns) WHERE file_id=?3",
        params![size, modified, file],
    )?;
    Ok(())
}

fn delete_size_cleanup(tx: &Transaction<'_>, ids: impl IntoIterator<Item = u64>) -> Result<u64> {
    let mut ids = ids.into_iter().peekable();
    if ids.peek().is_none() {
        return Ok(0);
    }
    let mut delete = tx.prepare_cached("DELETE FROM v6_stage_size_cleanup WHERE file_id=?1")?;
    let mut deleted = 0;
    for id in ids {
        deleted += delete.execute([id])? as u64;
    }
    Ok(deleted)
}

fn delete_range_cleanup(
    tx: &Transaction<'_>,
    ranges: impl IntoIterator<Item = StageRange>,
) -> Result<()> {
    let mut ranges = ranges.into_iter().peekable();
    if ranges.peek().is_none() {
        return Ok(());
    }
    let mut delete =
        tx.prepare_cached("DELETE FROM v6_stage_cleanup WHERE file_id=?1 AND start=?2 AND end=?3 AND max_dirty_seq=?4")?;
    for (file, start, end, generation) in ranges {
        delete.execute(params![file, start, end, generation])?;
    }
    Ok(())
}

pub(super) fn queue_size_cleanup(tx: &Transaction<'_>, file: u64) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO v6_stage_size_cleanup VALUES (?1)",
        [file],
    )?;
    Ok(())
}

pub(super) fn queue_cleanup(tx: &Transaction<'_>, ranges: &[StageRange]) -> Result<()> {
    for &(file, start, end, generation) in ranges {
        tx.execute(
            "INSERT INTO v6_stage_cleanup(file_id, start, end, max_dirty_seq) VALUES (?1,?2,?3,?4)",
            params![file, start, end, generation],
        )?;
    }
    Ok(())
}

impl State {
    pub(super) fn commit_with_size_cleanup(
        &mut self,
        file: u64,
        update: impl FnOnce(&Transaction<'_>) -> Result<()>,
    ) -> Result<()> {
        let needs_cleanup =
            self.stage.staged_size(file).is_some() && !self.pending_size_cleanup.contains(&file);
        let timings = self.timings.clone();
        self.commit_foreground(|tx| {
            update(tx)?;
            if needs_cleanup {
                let _timer = diagnostics::time(&timings, "v6.stage.size_cleanup.register", None);
                queue_size_cleanup(tx, file)?;
            }
            Ok(())
        })?;
        if needs_cleanup {
            self.has_pending_stage_cleanup = true;
            self.pending_size_cleanup.insert(file);
        } else {
            let _timer = diagnostics::time(&timings, "v6.stage.size_cleanup.skip", None);
        }
        Ok(())
    }

    pub(super) fn purge_orphan_stage(&mut self) -> Result<()> {
        // The stage WAL can survive a lost metadata create. Remove its data
        // before restoring sizes or allowing next_file_id to be reused.
        let ids = self.stage.staged_file_ids();
        if ids.is_empty() {
            return Ok(());
        }
        let mut orphans = Vec::new();
        {
            let mut exists = self
                .db
                .connection()
                .prepare_cached("SELECT EXISTS(SELECT 1 FROM nodes WHERE file_id=?1)")?;
            for file in ids {
                if !exists.query_row([file], |row| row.get::<_, bool>(0))? {
                    orphans.push(file);
                }
            }
        }
        self.stage.purge_files(&orphans)
    }

    pub(super) fn restore_staged_sizes(&mut self) -> Result<()> {
        self.clean_stage()?;
        let sizes = self.stage.staged_sizes().clone();
        if sizes.is_empty() {
            return Ok(());
        }
        self.commit(|tx| {
            for (&file, &(size, modified)) in &sizes {
                update_size(tx, file, size, modified)?;
                queue_size_cleanup(tx, file)?;
            }
            Ok(())
        })?;
        self.has_pending_stage_cleanup = true;
        self.pending_size_cleanup.extend(sizes.into_keys());
        self.clean_stage()
    }

    fn clean_stage_ranges(&mut self) -> Result<()> {
        if !self.has_pending_range_cleanup {
            return Ok(());
        }
        let ranges: Vec<_> = {
            let mut stmt = self
                .db
                .connection()
                .prepare_cached("SELECT file_id,start,end,max_dirty_seq FROM v6_stage_cleanup")?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
            rows.filter(|range| match range {
                Ok(range) => !self.completed_range_cleanup.contains(range),
                Err(_) => true,
            })
            .collect::<rusqlite::Result<_>>()?
        };
        if self.db.has_unsynced_normal() {
            for &(file, start, end, _) in &ranges {
                if self.stage.overlaps(file, start..end)? {
                    self.sync_meta_wal_and_release_quarantine()?;
                    break;
                }
            }
        }
        if let Err(error) = self.stage.remove_ranges(&ranges) {
            self.pending = true;
            return Err(error);
        }
        self.completed_range_cleanup.extend(ranges);
        self.has_pending_range_cleanup = false;
        self.has_pending_stage_cleanup = !self.pending_size_cleanup.is_empty();
        Ok(())
    }

    pub(super) fn clean_stage(&mut self) -> Result<()> {
        if !self.has_pending_stage_cleanup {
            return Ok(());
        }
        let _timer = diagnostics::time(&self.timings, "v6.stage.cleanup.inclusive", None);
        self.clean_stage_ranges()?;
        if !self.pending_size_cleanup.is_empty() {
            let sizes: Vec<_> = self.pending_size_cleanup.iter().copied().collect();
            self.sync_before_stage_size_cleanup(&sizes)?;
            let mut timer = diagnostics::time(&self.timings, "v6.stage.size_cleanup.execute", None);
            if let Some(timer) = &mut timer {
                timer.batch.files = sizes.len() as u64;
            }
            self.stage.clear_staged_sizes(&sizes)?;
            self.completed_size_cleanup
                .append(&mut self.pending_size_cleanup);
        }
        self.has_pending_stage_cleanup = false;
        Ok(())
    }

    fn sync_before_stage_size_cleanup(&mut self, sizes: &[u64]) -> Result<()> {
        if self.db.has_unsynced_normal()
            && sizes.iter().any(|&id| self.stage.staged_size(id).is_some())
        {
            self.sync_meta_wal_and_release_quarantine()?;
        }
        Ok(())
    }

    pub(super) fn flush_range_cleanup(&mut self, file: Option<u64>, mode: SyncMode) -> Result<()> {
        let matches = |id| file.is_none_or(|file| id == file);
        let mut ranges = self
            .completed_range_cleanup
            .iter()
            .copied()
            .filter(|&(id, _, _, _)| matches(id))
            .peekable();
        if ranges.peek().is_none() {
            return Ok(());
        }
        let _timer = diagnostics::time(&self.timings, "v6.meta.range_cleanup.delete_sql", None);
        self.db
            .run_tx(mode, |tx| delete_range_cleanup(tx, ranges))?;
        self.completed_range_cleanup
            .retain(|&(id, _, _, _)| !matches(id));
        Ok(())
    }

    pub(super) fn flush_size_cleanup(&mut self, file: Option<u64>, mode: SyncMode) -> Result<()> {
        if self.completed_size_cleanup.is_empty()
            || file.is_some_and(|id| !self.completed_size_cleanup.contains(&id))
        {
            return Ok(());
        }
        let _timer = diagnostics::time(&self.timings, "v6.meta.size_cleanup.delete_sql", None);
        self.db.run_tx(mode, |tx| match file {
            Some(id) => delete_size_cleanup(tx, std::iter::once(id)),
            None => delete_size_cleanup(tx, self.completed_size_cleanup.iter().copied()),
        })?;
        match file {
            Some(id) => {
                self.completed_size_cleanup.remove(&id);
            }
            None => self.completed_size_cleanup.clear(),
        }
        Ok(())
    }

    pub(super) fn row_member_dirty(&self, record: &RedoRecord, id: u32) -> Result<bool> {
        Ok(self.db.connection().query_row(
            "SELECT EXISTS(SELECT 1 FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2 AND member_id=?3)",
            params![record.slab_id, record.stripe_idx, id],
            |r| r.get(0),
        )?)
    }

    pub(crate) fn observe_member_results(&mut self, results: Vec<Result<()>>) -> Result<()> {
        let mut failure = None;
        for result in results {
            if let Err(error) = self.observe(result) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn redo_missing_members(&mut self, slab: &Slab, record: &RedoRecord) -> Result<BTreeSet<u32>> {
        let mirror = layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2;
        if mirror {
            record.validate_mirror_writes([slab.members[0], slab.members[1]])?;
        } else if record.flags & REDO_FLAG_MIRROR_SCRUB_REPAIR != 0 {
            return Err(invalid("mirror repair Redo on a non-mirror slab"));
        }
        if record
            .member_writes
            .iter()
            .any(|w| !slab.members.contains(&w.member_id))
        {
            return Err(invalid("Redo includes a member outside the slab"));
        }
        let mut missing = BTreeSet::new();
        for &id in &slab.members {
            if !self.roots.contains_key(&id)
                || self.row_member_dirty(record, id)?
                || (mirror && self.stale.contains(&id))
            {
                missing.insert(id);
            }
        }
        let permitted = usize::from(self.config.raid_mode == RaidMode::Raid5);
        if missing.len() > permitted {
            let member_ids: Vec<_> = missing.into_iter().collect();
            for &id in &member_ids {
                self.member_failure(
                    id,
                    MemberOp::Write,
                    format!(
                        "slab {}, row {} cannot be replayed with an offline or dirty member",
                        record.slab_id, record.stripe_idx
                    ),
                );
            }
            return Err(PoolError::MissingMembers { member_ids });
        }
        Ok(missing)
    }

    fn apply_record(&mut self, record: &RedoRecord) -> Result<()> {
        let publish = self
            .db
            .connection()
            .query_row(
                "SELECT body FROM v6_pending_row WHERE tx_seq=?1",
                [record.tx_seq],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        if record.kind == RedoKind::FullStripe && publish.is_none() {
            // No USB writes were queued before publication of a new full-stripe batch.
            return Ok(());
        }
        let publish = publish
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?
            .unwrap_or_default();
        let slab = self.slab(record.slab_id)?;
        let missing = self.redo_missing_members(&slab, record)?;
        let mut row = PreparedRow {
            record: record.clone(),
            publish,
            missing,
            mirror: layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2,
        };
        self.write_prepared_rows(std::slice::from_mut(&mut row))?;
        self.publish_rows(&[row])?;
        self.clean_stage()
    }

    pub(super) fn publish_rows(&mut self, rows: &[PreparedRow]) -> Result<()> {
        self.publish_rows_with_stage_sizes(rows, true)
    }

    pub(super) fn publish_rows_with_stage_sizes(
        &mut self,
        rows: &[PreparedRow],
        publish_stage_sizes: bool,
    ) -> Result<()> {
        self.stage.set_sync_full(true)?;
        let evidence = self.persist_degraded_evidence()?;
        let seq = self.alloc_seq()?;
        let staged_sizes: BTreeMap<_, _> = rows
            .iter()
            .flat_map(|row| {
                row.publish
                    .clear_stage
                    .iter()
                    .map(|&(file, _, _)| file)
                    .chain(row.publish.all_extends().map(|(file, _, _)| file))
            })
            .filter(|file| publish_stage_sizes && !self.pending_size_cleanup.contains(file))
            .filter_map(|file| self.stage.staged_size(file).map(|size| (file, size)))
            .collect();
        // The stage index is updated under the state lock. A range with no staged
        // clusters needs no recovery marker or separate cleanup transaction.
        let mut stage_cleanup = Vec::new();
        for row in rows {
            for (file, start, end, generation) in row.publish.stage_ranges()? {
                if self.stage.overlaps(file, start..end)? {
                    stage_cleanup.push((file, start, end, generation));
                }
            }
        }
        let extends = merge_file_extends(rows.iter().flat_map(|row| row.publish.all_extends()));
        let mut changes = MaskChanges::default();
        self.commit_meta_full(seq, |tx| {
            if let Some(evidence) = evidence {
                meta_db::record_degraded_evidence(tx, evidence)?;
            }
            for (&file, &(size, modified)) in &staged_sizes {
                update_size(tx, file, size, modified)?;
                queue_size_cleanup(tx, file)?;
            }
            for PreparedRow {
                record,
                publish,
                missing,
                ..
            } in rows
            {
                for &(file, logical, addr, len) in &publish.mappings {
                    let detached = meta_db::put_extent(tx, addr.run(file, logical, len))?;
                    release_runs(tx, &mut changes, &detached, seq)?;
                    let bits = (u128::MAX >> (128 - len)) << addr.slot;
                    change_mask(tx, &mut changes, addr.slab, addr.row, bits, true, seq)?;
                }
                for &id in missing {
                    meta_db::set_write_intent(tx, record.slab_id, record.stripe_idx, id, true)?;
                }
                tx.execute(
                    "DELETE FROM v6_pending_row WHERE tx_seq=?1",
                    [record.tx_seq],
                )?;
            }
            for (&file, &(size, modified)) in &extends {
                update_size(tx, file, size, Some(modified))?;
            }
            queue_cleanup(tx, &stage_cleanup)?;
            #[cfg(test)]
            mirror_crash_hooks::fail_full_commit()?;
            Ok(())
        })?;
        self.tx_seq = seq;
        self.apply_mask_changes(changes);
        let cache = self.nodes.get_mut();
        for row in rows {
            for &(file, _, _, _) in &row.publish.mappings {
                self.extent_free_files.remove(&file);
            }
        }
        for &file in staged_sizes.keys().chain(extends.keys()) {
            cache.remove(file);
        }
        self.pending_size_cleanup.extend(staged_sizes.into_keys());
        self.has_pending_range_cleanup |= !stage_cleanup.is_empty();
        self.has_pending_stage_cleanup |=
            !self.pending_size_cleanup.is_empty() || self.has_pending_range_cleanup;
        Ok(())
    }

    fn enqueue_prepared_row(
        &self,
        row: &PreparedRow,
        priority: IoPriority,
    ) -> Vec<(u32, Result<Completion<()>>)> {
        let writes = row
            .record
            .member_writes
            .iter()
            .filter(|w| !row.missing.contains(&w.member_id));
        if row.mirror {
            return writes
                .map(|write| {
                    let enqueue = || {
                        self.io.enqueue_mirror_patch(
                            row.record.slab_id,
                            row.record.stripe_idx,
                            priority,
                            write.clone(),
                            false,
                        )
                    };
                    #[cfg(test)]
                    if let Some(error) =
                        mirror_crash_hooks::member_fault(write.member_id, MemberOp::Write)
                    {
                        return (write.member_id, Err(error));
                    }
                    let completion = enqueue();
                    #[cfg(test)]
                    if mirror_crash_hooks::at("first-copy") {
                        completion.and_then(Completion::wait).unwrap();
                        mirror_crash_hooks::crash("first-copy");
                        unreachable!();
                    }
                    (write.member_id, completion)
                })
                .collect();
        }
        writes
            .clone()
            .map(|write| write.member_id)
            .zip(self.io.enqueue_row_no_flush(
                row.record.slab_id,
                row.record.stripe_idx,
                priority,
                writes.cloned(),
            ))
            .collect()
    }

    fn enqueue_prepared_batch(
        &self,
        rows: &[PreparedRow],
        priority: IoPriority,
    ) -> Vec<(RowWriteOutcome, Result<Completion<()>>)> {
        rows.iter()
            .flat_map(|row| {
                self.enqueue_prepared_row(row, priority).into_iter().map(
                    move |(member_id, completion)| {
                        (
                            RowWriteOutcome {
                                tx_seq: row.record.tx_seq,
                                slab_id: row.record.slab_id,
                                stripe_idx: row.record.stripe_idx,
                                member_id,
                                write_ok: false,
                                flush_ok: false,
                            },
                            completion,
                        )
                    },
                )
            })
            .collect()
    }

    pub(super) fn finish_prepared_batch(
        &mut self,
        rows: &mut [PreparedRow],
        results: BatchWriteResults,
    ) -> Result<()> {
        let mut errors = BTreeMap::new();
        for (id, error) in results.errors {
            let error = self.observe::<()>(Err(error)).unwrap_err();
            errors.entry(id).or_insert(error);
        }
        let mut outcomes = results.rows.into_iter().peekable();
        for row in rows {
            let mut durable = 0;
            while outcomes
                .peek()
                .is_some_and(|outcome| outcome.tx_seq == row.record.tx_seq)
            {
                let outcome = outcomes.next().unwrap();
                debug_assert_eq!(
                    (outcome.slab_id, outcome.stripe_idx),
                    (row.record.slab_id, row.record.stripe_idx)
                );
                if outcome.write_ok && outcome.flush_ok {
                    durable += 1;
                } else if row.mirror
                    && row.record.flags & REDO_FLAG_MIRROR_SCRUB_REPAIR == 0
                    && !self.roots.contains_key(&outcome.member_id)
                {
                    row.missing.insert(outcome.member_id);
                } else {
                    return Err(errors
                        .remove(&outcome.member_id)
                        .unwrap_or_else(|| invalid("member write or flush did not complete")));
                }
            }
            if row.mirror {
                let repair = row.record.flags & REDO_FLAG_MIRROR_SCRUB_REPAIR != 0;
                let new_mapping = !row.publish.mappings.is_empty();
                let required = if new_mapping { 2 } else { 1 };
                let skipped_repair = repair
                    && row
                        .record
                        .member_writes
                        .iter()
                        .all(|write| row.missing.contains(&write.member_id));
                if !skipped_repair && (durable < required || row.missing.len() > 1) {
                    return Err(PoolError::MissingMembers {
                        member_ids: row.missing.iter().copied().collect(),
                    });
                }
            }
        }
        self.check_write_members()
    }

    fn write_prepared_rows(&mut self, rows: &mut [PreparedRow]) -> Result<()> {
        let pending = self.enqueue_prepared_batch(rows, IoPriority::Background);
        let timer = diagnostics::time(&self.timings, "v6.usb.prepared_rows_completion_wait", None);
        let results = BatchWriteResults::wait(&self.io, pending);
        drop(timer);
        self.finish_prepared_batch(rows, results)
    }

    fn queue_inflight(&mut self, row: &PreparedRow) -> Result<()> {
        let pending = self.enqueue_prepared_row(row, IoPriority::Meta);
        let mut members = Vec::new();
        let mut errors = Vec::new();
        for (id, completion) in pending {
            self.unflushed_members.insert(id);
            match completion {
                Ok(completion) => members.push((id, completion)),
                Err(error) => errors.push(Err(error)),
            }
        }
        self.unflushed_files
            .insert(row.publish.extend.expect("full-row file").0);
        self.inflight_rows.push_back(InflightRow {
            slab: row.record.slab_id,
            row: row.record.stripe_idx,
            members,
        });
        self.unflushed_rows += 1;
        if self.timings.is_some() {
            self.diagnostic_unflushed_clusters += row
                .publish
                .clear_stage
                .iter()
                .map(|&(_, start, end)| end - start)
                .sum::<u64>();
        }
        self.observe_member_results(errors)
    }

    pub(super) fn reap_inflight(&mut self) -> Result<()> {
        let mut results = Vec::new();
        self.inflight_rows.retain_mut(|row| {
            row.members.retain_mut(|(_, completion)| {
                if let Some(result) = completion.try_wait() {
                    results.push(result);
                    false
                } else {
                    true
                }
            });
            !row.members.is_empty()
        });
        self.finish_inflight(results)
    }

    fn finish_inflight(&mut self, results: Vec<Result<()>>) -> Result<()> {
        let result = self.observe_member_results(results);
        if result.is_err() {
            // Fail closed until replay. Partially written rows must be neither read
            // nor flushed and truncated as though they had succeeded.
            self.pending = true;
        }
        result
    }

    fn wait_inflight_row(&mut self, index: usize) -> Result<()> {
        let timer = diagnostics::time(&self.timings, "v6.usb.inflight_row_completion_wait", None);
        let row = self.inflight_rows.remove(index).unwrap();
        let results = row
            .members
            .into_iter()
            .map(|(_, completion)| completion.wait())
            .collect();
        drop(timer);
        self.finish_inflight(results)
    }

    fn wait_inflight_rows(&mut self) -> Result<()> {
        let timer = diagnostics::time(&self.timings, "v6.usb.inflight_rows_completion_wait", None);
        let results = self
            .inflight_rows
            .drain(..)
            .flat_map(|row| row.members)
            .map(|(_, completion)| completion.wait())
            .collect();
        drop(timer);
        self.finish_inflight(results)
    }

    pub(crate) fn wait_inflight_target(&mut self, slab: u32, row: u8) -> Result<()> {
        if self.pending {
            return Err(PoolError::PoolFaulted(
                "pending Redo must be replayed on reopen".into(),
            ));
        }
        while let Some(index) = self
            .inflight_rows
            .iter()
            .position(|r| (r.slab, r.row) == (slab, row))
        {
            self.wait_inflight_row(index)?;
        }
        Ok(())
    }

    pub(super) fn flush_pending_usb_batch(&mut self) -> Result<()> {
        self.wait_inflight_rows()?;
        if self.unflushed_rows == 0 {
            return Ok(());
        }
        self.writable()?;
        self.probe_roots();
        self.check_write_members()?;
        if let Some(id) = self
            .unflushed_members
            .iter()
            .find(|id| !self.roots.contains_key(id))
            .copied()
        {
            self.pending = true;
            return Err(self.member_failure(
                id,
                MemberOp::Sync,
                "member offline while flushing Redo".into(),
            ));
        }
        let mut timer = diagnostics::time(
            &self.timings,
            "v6.usb.queued_rows_flush_wait",
            Some("sync_pending_rows"),
        );
        if let Some(timer) = &mut timer {
            timer.batch = BatchSize {
                rows: self.unflushed_rows as u64,
                files: self.unflushed_files.len() as u64,
                clusters: self.diagnostic_unflushed_clusters,
                ..BatchSize::default()
            };
        }
        let results = self
            .io
            .flush_members(self.unflushed_members.iter().copied());
        drop(timer);
        self.observe_member_results(results)?;
        self.unflushed_rows = 0;
        self.diagnostic_unflushed_clusters = 0;
        self.unflushed_members.clear();
        self.unflushed_files.clear();
        self.truncate_redo_if_idle()?;
        Ok(())
    }

    pub(super) fn truncate_redo_if_idle(&mut self) -> Result<()> {
        if !self.redo_in_flight && self.unflushed_rows == 0 && !self.pending {
            if let Err(error) = self.redo.truncate_after_commit() {
                self.pending = true;
                return Err(error);
            }
        }
        Ok(())
    }

    pub(super) fn prepare_records(&mut self, rows: Vec<RowWork>) -> Result<Vec<PreparedRow>> {
        self.prepare_records_flagged(rows, 0)
    }

    fn prepare_records_flagged(
        &mut self,
        rows: Vec<RowWork>,
        flags: u8,
    ) -> Result<Vec<PreparedRow>> {
        rows.into_iter()
            .map(|(id, row, kind, writes, publish)| {
                let seq = self.alloc_seq()?;
                let slab = self.slab(id)?;
                let mirror = layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2;
                let record = RedoRecord {
                    kind,
                    flags,
                    tx_seq: seq,
                    pool_id: self.pool_id,
                    pool_gen: self.generation,
                    slab_id: id,
                    stripe_idx: row,
                    member_writes: writes,
                };
                let missing = self.redo_missing_members(&slab, &record)?;
                if mirror && !publish.mappings.is_empty() && !missing.is_empty() {
                    return Err(PoolError::MissingMembers {
                        member_ids: missing.into_iter().collect(),
                    });
                }
                Ok(PreparedRow {
                    record,
                    publish,
                    missing,
                    mirror,
                })
            })
            .collect()
    }

    fn commit_full_rows(
        &mut self,
        rows: Vec<(u32, u8, RedoKind, Vec<RedoMemberWrite>, Publish)>,
    ) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.write.full_rows", None);
        if self.wb_enabled() {
            return self.queue_wb_rows(rows);
        }
        let rows = self.prepare_records(rows)?;
        self.reap_inflight()?;
        self.pending = true;
        let redo_timer = diagnostics::time(&self.timings, "v6.write.redo_sync", None);
        let records: Vec<_> = rows.iter().map(|row| &row.record).collect();
        self.redo.append_batch_and_sync(&records)?;
        drop(redo_timer);
        let publish_timer = diagnostics::time(&self.timings, "v6.write.publish", None);
        self.publish_rows(&rows)?;
        drop(publish_timer);
        for row in &rows {
            self.queue_inflight(row)?;
        }
        self.pending = false;
        self.clean_stage()
    }

    pub(crate) fn commit_drain_rows(&mut self, rows: Vec<RowWork>) -> Result<()> {
        self.commit_drain_rows_flagged(rows, 0)
    }

    fn commit_drain_rows_flagged(&mut self, rows: Vec<RowWork>, flags: u8) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.writable()?;
        self.flush_pending_usb_batch()?;
        let mut rows = self.begin_drain_rows(rows, flags)?;
        self.pending = true;
        let result = self.write_prepared_rows(&mut rows).and_then(|()| {
            #[cfg(test)]
            if rows[0].record.kind == RedoKind::Compaction {
                mirror_crash_hooks::crash("move-before-publish");
            }
            self.publish_rows(&rows)
        });
        self.redo_in_flight = false;
        result?;
        self.pending = false;
        self.truncate_redo_if_idle()?;
        self.clean_stage()
    }

    pub(super) fn begin_drain_rows(&mut self, rows: Vec<RowWork>, flags: u8) -> Result<Vec<PreparedRow>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let rows = self.prepare_records_flagged(rows, flags)?;
        self.persist_degraded_evidence()?;
        let deleted = self.db.run_tx(SyncMode::Full, |tx| {
            let deleted = delete_size_cleanup(&tx, self.completed_size_cleanup.iter().copied())?;
            for row in &rows {
                tx.execute(
                    "INSERT INTO v6_pending_row VALUES (?1,?2)",
                    params![row.record.tx_seq, serde_json::to_string(&row.publish)?],
                )?;
            }
            let _timer = diagnostics::time(&self.timings, "v6.meta.pending_rows.commit_sql", None);
            Ok(deleted)
        })?;
        self.finish_merged_size_cleanup(deleted);
        self.pending = true;
        let records: Vec<_> = rows.iter().map(|row| &row.record).collect();
        self.redo.append_batch_and_sync(&records)?;
        self.pending = false;
        self.redo_in_flight = true;
        Ok(rows)
    }

    pub(crate) fn commit_row(
        &mut self,
        slab: u32,
        row: u8,
        kind: RedoKind,
        writes: Vec<RedoMemberWrite>,
        publish: Publish,
    ) -> Result<()> {
        self.commit_drain_rows(vec![(slab, row, kind, writes, publish)])
    }

    pub(crate) fn commit_mirror_scrub_row(
        &mut self,
        slab: u32,
        row: u8,
        write: RedoMemberWrite,
    ) -> Result<()> {
        self.commit_drain_rows_flagged(
            vec![(slab, row, RedoKind::Rmw, vec![write], Publish::default())],
            REDO_FLAG_MIRROR_SCRUB_REPAIR,
        )
    }

    pub(super) fn replay(&mut self) -> Result<()> {
        // Publishing one recovery record must not change how later records are classified.
        let committed_tx_seq = self.tx_seq;
        let records = self.redo.replay_pending(self.pool_id, self.generation)?;
        self.next_seq = self
            .next_seq
            .max(records.iter().map(|r| r.tx_seq).max().unwrap_or(0));
        for record in records {
            let is_pending = self.db.connection().query_row(
                "SELECT EXISTS(SELECT 1 FROM v6_pending_row WHERE tx_seq=?1)",
                [record.tx_seq],
                |row| row.get::<_, bool>(0),
            )?;
            if is_pending || record.tx_seq > committed_tx_seq {
                self.apply_record(&record)?;
            } else {
                self.replay_committed_row(&record)?;
            }
            #[cfg(test)]
            mirror_crash_hooks::crash("replay-row");
        }
        // A crash can leave a USB marker before the first Redo append. Complete
        // that publication even when there was no record to replay.
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        if self.newer_usb_evidence(epoch, active)?.is_some() {
            if let Some(evidence) = self.persist_degraded_evidence()? {
                self.commit(|tx| meta_db::record_degraded_evidence(tx, evidence))?;
            }
        }
        self.clean_stage()?;
        self.db.run_tx(SyncMode::Full, |tx| {
            tx.execute("DELETE FROM v6_pending_row", [])?;
            Ok(())
        })?;
        self.truncate_redo_if_idle()?;
        let creating: Vec<u32> = {
            let mut stmt = self
                .db
                .connection()
                .prepare("SELECT slab_id FROM slabs WHERE state=2")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        for id in creating {
            let slab = self.slab(id)?;
            if slab.members.iter().all(|id| self.roots.contains_key(id)) {
                self.finish_creating(&slab, false)?;
            }
        }
        self.reload_allocation_cache()?;
        Ok(())
    }

    fn replay_committed_row(&mut self, record: &RedoRecord) -> Result<()> {
        let exists = self.db.connection().query_row(
            "SELECT EXISTS(SELECT 1 FROM slabs WHERE slab_id=?1)",
            [record.slab_id],
            |r| r.get::<_, bool>(0),
        )?;
        if !exists {
            return Ok(());
        }
        let slab = self.slab(record.slab_id)?;
        let missing = self.redo_missing_members(&slab, record)?;
        if !missing.is_empty() {
            self.persist_degraded_evidence()?;
        }
        if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
            let mut row = PreparedRow {
                record: record.clone(),
                publish: Publish::default(),
                missing,
                mirror: true,
            };
            self.write_prepared_rows(std::slice::from_mut(&mut row))?;
            let evidence = self.persist_degraded_evidence()?;
            return self.commit_meta_full(self.tx_seq, |tx| {
                if let Some(evidence) = evidence {
                    meta_db::record_degraded_evidence(tx, evidence)?;
                }
                for id in row.missing {
                    meta_db::set_write_intent(tx, record.slab_id, record.stripe_idx, id, true)?;
                }
                Ok(())
            });
        }
        let results = self.io.write_and_flush_row(
            record.slab_id,
            record.stripe_idx,
            IoPriority::Meta,
            record
                .member_writes
                .iter()
                .filter(|w| !missing.contains(&w.member_id))
                .cloned(),
        );
        self.observe_member_results(results)?;
        if !missing.is_empty() {
            let evidence = self.persist_degraded_evidence()?;
            // The next journal record may still need to publish its metadata at tx_seq + 1.
            self.commit_meta_full(self.tx_seq, |tx| {
                if let Some(evidence) = evidence {
                    meta_db::record_degraded_evidence(tx, evidence)?;
                }
                for id in missing {
                    meta_db::set_write_intent(tx, record.slab_id, record.stripe_idx, id, true)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn stage_bytes(
        &mut self,
        file: u64,
        offset: u64,
        data: &[u8],
        touch_mtime: bool,
        wake_quarantine: &mut bool,
    ) -> Result<()> {
        self.stage_bytes_with_sync(
            file,
            offset,
            data,
            touch_mtime.then(now_ns),
            self.foreground_sync(),
            Some(wake_quarantine),
        )
    }

    fn stage_bytes_with_sync(
        &mut self,
        file: u64,
        offset: u64,
        data: &[u8],
        modified: Option<i64>,
        mode: SyncMode,
        wake_quarantine: Option<&mut bool>,
    ) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.write.stage", None);
        let mut write = Vec::new();
        let mut zero = Vec::new();
        let mut cursor = 0;
        while cursor < data.len() {
            let position = offset + cursor as u64;
            let logical = position / CLUSTER;
            let first = (position % CLUSTER) as usize;
            let count = (CLUSTER_SIZE - first).min(data.len() - cursor);
            let bytes = &data[cursor..cursor + count];
            let cluster = if count == CLUSTER_SIZE {
                bytes.to_vec()
            } else {
                let mut old = self.cluster(file, logical)?;
                old[first..first + count].copy_from_slice(bytes);
                old
            };
            if cluster.iter().all(|&b| b == 0) {
                zero.push((logical, logical + 1));
            } else {
                write.push((logical, cluster));
            }
            cursor += count;
        }
        let seq = self.next_tx()?;
        let end = offset + data.len() as u64;
        if zero.is_empty() {
            if write.is_empty() {
                return Ok(());
            }
            self.clean_stage_ranges()?;
            if self.pending_size_cleanup.contains(&file) {
                self.clean_stage()?;
            }
            // An old marker must never survive publication of replacement stage data.
            self.flush_size_cleanup(Some(file), mode)?;
            self.flush_range_cleanup(Some(file), mode)?;
            self.stage.set_sync_full(mode == SyncMode::Full)?;
            // A NORMAL write cannot durably retire another file's size marker.
            let clear_files: Vec<_> = if mode == SyncMode::Full {
                self.pending_size_cleanup.iter().copied().collect()
            } else {
                Vec::new()
            };
            self.sync_before_stage_size_cleanup(&clear_files)?;
            self.stage.stage_write_with_size_and_clear(
                file,
                seq,
                &write,
                end,
                modified,
                &clear_files,
            )?;
            if mode == SyncMode::Full {
                self.completed_size_cleanup
                    .append(&mut self.pending_size_cleanup);
            }
            self.has_pending_stage_cleanup =
                self.has_pending_range_cleanup || !self.pending_size_cleanup.is_empty();
            return Ok(());
        }
        let has_staged_size = self.stage.staged_size(file).is_some();
        let (staged_size, staged_mtime) = if self.pending_size_cleanup.contains(&file) {
            (0, None)
        } else {
            self.stage.staged_size(file).unwrap_or_default()
        };
        let stage_gen = self.stage.generation();
        let mut stage_zero = Vec::new();
        for &(first, last) in &zero {
            if self.stage.overlaps(file, first..last)? {
                stage_zero.push((file, first, last, stage_gen));
            }
        }
        let needs_cleanup = has_staged_size || !stage_zero.is_empty();
        let zero_mode = if needs_cleanup || self.has_published_wb_file(file) {
            SyncMode::Full
        } else {
            mode
        };
        let mut masks = MaskChanges::default();
        self.commit_with_sync(zero_mode, |tx| {
            for &(first, last) in &zero {
                let detached = meta_db::remove_extent_range(tx, file, first, last - first)?;
                release_runs(tx, &mut masks, &detached, seq)?;
            }
            if !stage_zero.is_empty() {
                queue_cleanup(tx, &stage_zero)?;
            }
            update_size(tx, file, end.max(staged_size), modified.or(staged_mtime))?;
            if has_staged_size {
                queue_size_cleanup(tx, file)?;
            }
            Ok(())
        })?;
        self.nodes.get_mut().remove(file);
        if zero_mode == SyncMode::Normal && self.cache_mode == CacheMode::WriteBack {
            if let Some(wake) = wake_quarantine {
                *wake |= masks.0.iter().any(|(_, old, new)| old & !new != 0);
            }
        }
        self.apply_mask_changes(masks);
        if zero_mode == SyncMode::Full && !self.db.has_unsynced_normal() {
            self.release_quarantine(true);
        }
        self.has_pending_range_cleanup |= !stage_zero.is_empty();
        self.has_pending_stage_cleanup |= needs_cleanup;
        if has_staged_size {
            self.pending_size_cleanup.insert(file);
        }
        if needs_cleanup {
            self.clean_stage()?;
        }
        if !write.is_empty() {
            self.flush_range_cleanup(Some(file), mode)?;
            self.stage.set_sync_full(mode == SyncMode::Full)?;
        }
        self.stage.stage_write(file, seq, &write)
    }

    pub(super) fn spill_stream(&mut self, file: u64) -> Result<()> {
        self.stage_stream_tail(file, false, self.foreground_sync())?;
        self.streams.forget(file);
        Ok(())
    }

    pub(super) fn stage_stream_tail(&mut self, file: u64, _touch_mtime: bool, mode: SyncMode) -> Result<()> {
        if let Some(stream) = self.streams.get(file) {
            if stream.staged_until < stream.offset + stream.bytes.len() as u64 {
                let start = stream.staged_until / CLUSTER * CLUSTER;
                let data = stream.bytes[(start - stream.offset) as usize..].to_vec();
                let end = stream.offset + stream.bytes.len() as u64;
                let modified = stream.last_write_ns;
                self.stage_bytes_with_sync(file, start, &data, Some(modified), mode, None)?;
                self.streams.mark_staged(file, end);
            }
        }
        Ok(())
    }

    fn free_large_rows<'a>(
        &'a self,
        eligible: &'a BTreeSet<u32>,
    ) -> impl Iterator<Item = (&'a Slab, u8)> + 'a {
        self.free_rows_fifo.iter().filter_map(|&(id, row)| {
            let slab = &self.slab_cache[&id];
            (slab.kind == SlabKind::Large
                && (!self.general_busy_row(RowKey {
                    slab_id: id,
                    stripe_idx: row,
                }) || self.wb_enabled()
                    && self.wb_reserved.contains_key(&RowKey {
                        slab_id: id,
                        stripe_idx: row,
                    })
                    && self.valid_wb_reservation(
                        RowKey {
                            slab_id: id,
                            stripe_idx: row,
                        },
                        SlabKind::Large,
                    ))
                && slab.state == SlabState::Active
                && slab.members.iter().all(|id| eligible.contains(id)))
            .then_some((slab, row))
        })
    }

    fn full_row_chunks(bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
        bytes
            .chunks_exact(CLUSTER_SIZE)
            .enumerate()
            .filter(|(_, buf)| buf.iter().any(|&byte| byte != 0))
            .map(|(slot, buf)| (slot as u8, buf.to_vec()))
            .collect()
    }

    fn prepare_full_row(
        &mut self,
        file: u64,
        slab: &Slab,
        row: u8,
        offset: u64,
        chunks: &[(u8, Vec<u8>)],
        modified: i64,
    ) -> Result<RowWork> {
        let width = slab.row_clusters(self.config.raid_mode) as u64;
        let logical = offset / CLUSTER;
        let mut mappings = Vec::<(u64, u64, Address, u32)>::new();
        for &(slot, _) in chunks {
            if let Some((_, _, last, len)) = mappings.last_mut() {
                if u32::from(last.slot) + *len == u32::from(slot) {
                    *len += 1;
                    continue;
                }
            }
            mappings.push((
                file,
                logical + u64::from(slot),
                Address {
                    slab: slab.slab_id,
                    row,
                    slot,
                },
                1,
            ));
        }
        let (kind, writes) = self.prepare_row(slab, row, chunks, true, RedoKind::FullStripe)?;
        Ok((
            slab.slab_id,
            row,
            kind,
            writes,
            Publish {
                mappings,
                extend: Some((file, offset + width * CLUSTER, modified)),
                clear_stage: vec![(file, logical, logical + width)],
                clear_stage_max_seq: vec![self.stage.generation()],
                ..Publish::default()
            },
        ))
    }

    // Returns true when the stream needs a new large slab to make progress.
    fn full_rows(&mut self, file: u64) -> Result<bool> {
        if !self.streams.active(file) {
            return Ok(false);
        }
        let eligible = self.placement_members();
        while self.streams.active(file) && !self.row_write_pressure() {
            let wb = self.wb_enabled();
            let room = if wb {
                WB_ADMISSION_ROWS
            } else {
                MAX_UNFLUSHED_ROWS - self.unflushed_rows.max(self.inflight_rows.len())
            };
            let mut rows = Vec::new();
            let mut reserved = BTreeSet::new();
            let mut consumed = 0;
            let mut sparse = None;
            while rows.len() < if wb { room } else { FLUSH_BATCH_ROWS.min(room) } {
                let next = self
                    .free_large_rows(&eligible)
                    .find(|&(slab, row)| !reserved.contains(&(slab.slab_id, row)))
                    .map(|(slab, row)| (slab.clone(), row));
                let Some((slab, row)) = next else {
                    if !rows.is_empty() {
                        break;
                    }
                    if self.has_placeable_quarantined_row(SlabKind::Large, &eligible) {
                        self.sync_meta_wal_and_release_quarantine()?;
                        if self.free_large_rows(&eligible).next().is_some() {
                            continue;
                        }
                    }
                    let mut allocator = self.allocator()?;
                    if allocator.new_row_clusters() == 0 {
                        self.refresh_disk_free()?;
                        allocator = self.allocator()?;
                    }
                    let width = allocator.new_row_clusters();
                    let bytes = width * CLUSTER_SIZE;
                    let stream = self.streams.get(file).unwrap();
                    if width == 0 || stream.bytes.len() < bytes {
                        break;
                    }
                    if stream.bytes[..bytes].iter().all(|&byte| byte == 0) {
                        let modified = stream.last_write_ns;
                        sparse = Some((stream.offset + bytes as u64, Some(modified)));
                        consumed = bytes;
                        break;
                    }
                    return Ok(true);
                };
                let bytes = slab.row_clusters(self.config.raid_mode) * CLUSTER_SIZE;
                let stream = self.streams.get(file).unwrap();
                if stream.bytes.len() - consumed < bytes {
                    break;
                }
                let offset = stream.offset + consumed as u64;
                let modified = stream.last_write_ns;
                let chunks = Self::full_row_chunks(&stream.bytes[consumed..consumed + bytes]);
                if chunks.is_empty() {
                    if rows.is_empty() {
                        sparse = Some((offset + bytes as u64, Some(modified)));
                        consumed += bytes;
                    }
                    break;
                }
                rows.push(self.prepare_full_row(file, &slab, row, offset, &chunks, modified)?);
                reserved.insert((slab.slab_id, row));
                consumed += bytes;
            }
            if consumed == 0 {
                break;
            }
            if let Some((size, modified)) = sparse {
                let logical = self.streams.get(file).unwrap().offset / CLUSTER;
                let range = (file, logical, size / CLUSTER);
                let stage_gen = self.stage.generation();
                let previous = self
                    .wb_rows
                    .values_mut()
                    .filter(|row| row.files.contains(&file))
                    .filter_map(|row| row.prepared.as_mut())
                    .max_by_key(|row| row.record.tx_seq);
                if let Some(previous) = previous {
                    let (_, previous_size, previous_mtime) = previous.publish.extend.unwrap();
                    previous.publish.extend = Some((
                        file,
                        size.max(previous_size),
                        modified.unwrap_or(previous_mtime),
                    ));
                    previous
                        .publish
                        .clear_range(range.0, range.1, range.2, stage_gen);
                } else if self.stage.overlaps(file, range.1..range.2)? {
                    self.commit(|tx| {
                        update_size(tx, file, size, modified)?;
                        queue_cleanup(tx, &[(range.0, range.1, range.2, stage_gen)])
                    })?;
                    self.nodes.get_mut().remove(file);
                    self.has_pending_stage_cleanup = true;
                    self.has_pending_range_cleanup = true;
                    self.clean_stage()?;
                } else {
                    self.commit_foreground(|tx| update_size(tx, file, size, modified))?;
                    self.nodes.get_mut().remove(file);
                }
            } else {
                self.commit_full_rows(rows)?;
            }
            self.streams.consume(file, consumed);
            self.last_activity = Instant::now();
            if wb {
                break;
            }
        }
        Ok(false)
    }

    fn write_existing_large_rows(
        &mut self,
        file: u64,
        offset: u64,
        data: &[u8],
        requested: Vec<Range<u64>>,
        contiguous: bool,
    ) -> Result<Option<usize>> {
        if offset % CLUSTER != 0 || self.ram_cache_bytes == 0 {
            return Ok(None);
        }
        let stream = self.streams.get(file);
        let prefix = stream
            .filter(|_| contiguous)
            .map_or_else(Vec::new, |s| s.bytes.clone());
        let preserve_mtime = stream.is_some_and(|s| contiguous && s.preserve_mtime);
        let start = offset - prefix.len() as u64;
        let other_buffered = self.streams.buffered_bytes() - stream.map_or(0, |s| s.bytes.len());
        let budget = self.ram_cache_bytes.saturating_sub(other_buffered as u64);
        if budget < STRIPE_SIZE as u64 {
            return Ok(None);
        }
        let row_bytes = |range: Range<usize>| -> Cow<'_, [u8]> {
            if range.start >= prefix.len() {
                Cow::Borrowed(&data[range.start - prefix.len()..range.end - prefix.len()])
            } else if range.end <= prefix.len() {
                Cow::Borrowed(&prefix[range])
            } else {
                Cow::Owned([&prefix[range.start..], &data[..range.end - prefix.len()]].concat())
            }
        };

        // The caller holds the state lock through selection, S admission and publication.
        // Rows skipped at backpressure and plans rejected by S admission stay in the FIFO.
        let wb = self.wb_enabled();
        let room = if wb {
            WB_ADMISSION_ROWS
        } else {
            MAX_UNFLUSHED_ROWS - self.unflushed_rows.max(self.inflight_rows.len())
        };
        let eligible = self.placement_members();
        let mut free = self.free_large_rows(&eligible).peekable();
        let mut planned = Vec::new();
        let mut position = 0;
        let mut covered = 0;
        let batch_rows = if wb {
            WB_ADMISSION_ROWS
        } else {
            FLUSH_BATCH_ROWS
        };
        while prefix.len() + data.len() - position >= STRIPE_SIZE {
            let Some(&(slab, row)) = free.peek() else {
                break;
            };
            let width = slab.row_clusters(self.config.raid_mode) * CLUSTER_SIZE;
            if width as u64 > budget || width > prefix.len() + data.len() - position {
                free.next();
                continue;
            }
            let end = position + width;
            if row_bytes(position..end).iter().any(|&byte| byte != 0) {
                planned.push((slab.clone(), row, position..end, covered));
                free.next();
                covered = end;
            }
            position = end;
        }
        drop(free);
        if planned.is_empty() {
            return Ok(None);
        }
        let covered_end = (start + covered as u64) / CLUSTER;
        let tail: Vec<_> = requested
            .into_iter()
            .filter_map(|range| {
                let tail = range.start.max(covered_end)..range.end;
                (!tail.is_empty()).then_some(tail)
            })
            .collect();
        if !tail.is_empty() {
            self.ensure_write_space(Some(file), None, &tail)?;
        }
        let modified = if preserve_mtime {
            self.require_file(file)?.modified_ns
        } else {
            now_ns()
        };
        if !contiguous {
            self.spill_stream(file)?;
        }
        let mut consumed = 0;
        for batch in planned[..planned.len().min(room)].chunks(batch_rows) {
            let mut rows = Vec::with_capacity(batch.len());
            for (slab, row, range, previous_end) in batch {
                let chunks = Self::full_row_chunks(&row_bytes(range.clone()));
                let mut work = self.prepare_full_row(
                    file,
                    slab,
                    *row,
                    start + range.start as u64,
                    &chunks,
                    modified,
                )?;
                // Clear any preceding sparse rows from the same buffered stream.
                work.4.clear_stage[0].1 = (start + *previous_end as u64) / CLUSTER;
                rows.push(work);
            }
            self.commit_full_rows(rows)?;
            let end = batch.last().unwrap().2.end;
            if consumed < prefix.len() {
                self.streams.consume(file, end.min(prefix.len()) - consumed);
            }
            self.consume_reservation(
                file,
                start + consumed.max(prefix.len()) as u64,
                end.saturating_sub(consumed.max(prefix.len())),
            );
            consumed = end;
        }
        if consumed > prefix.len() {
            // Keep the next sequential fragment past probation, as full_rows does.
            self.streams.forget(file);
            self.streams
                .append(file, start + consumed as u64, &[], modified);
            self.streams.consume(file, 0);
            self.streams.get_mut(file).unwrap().preserve_mtime = preserve_mtime;
        }
        Ok(Some(consumed.saturating_sub(prefix.len())))
    }

    fn resync_overlapping_write(
        &self,
        file: u64,
        offset: u64,
        len: usize,
    ) -> Result<Option<RowKey>> {
        let Some(key) = self.resyncing_row else {
            return Ok(None);
        };
        if len == 0 {
            return Ok(None);
        }
        let end = offset
            .checked_add(len as u64)
            .filter(|&end| end <= SQLITE_END)
            .ok_or(PoolError::InvalidPath)?;
        let first_slot = u32::from(key.stripe_idx) * SLOTS_PER_ROW;
        let overlaps = self
            .db
            .connection()
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM file_extents
             WHERE file_id=?1 AND slab_id=?2
             AND max(logical_cluster,?3,logical_cluster+?5-slab_slot_start)
               < min(logical_cluster+cluster_len,?4,logical_cluster+?6-slab_slot_start))",
            )?
            .query_row(
                params![
                    file,
                    key.slab_id,
                    offset / CLUSTER,
                    end.div_ceil(CLUSTER),
                    first_slot,
                    first_slot + SLOTS_PER_ROW
                ],
                |row| row.get::<_, bool>(0),
            )?;
        Ok(overlaps.then_some(key))
    }

    fn write(
        &mut self,
        file: u64,
        offset: u64,
        data: &[u8],
        wake_quarantine: &mut bool,
    ) -> Result<WriteStep> {
        // write_at_info validates the file under the same state lock.
        self.can_write()?;
        let end = offset
            .checked_add(data.len() as u64)
            .filter(|&n| n <= SQLITE_END)
            .ok_or(PoolError::InvalidPath)?;
        if data.is_empty() {
            self.last_activity = Instant::now();
            return Ok(WriteStep::Progress {
                len: 0,
                create_large_slab: false,
            });
        }
        let first = offset / CLUSTER;
        let last = end.div_ceil(CLUSTER);
        let modified = now_ns();
        let overlaps_wb = self.wb_extents.get(&file).is_some_and(|runs| {
            runs.range(..last)
                .next_back()
                .is_some_and(|(&start, run)| start + u64::from(run.cluster_len) > first)
        });
        if overlaps_wb {
            self.sync_wb_locally(Some(file))?;
        }
        let incoming = self.streams.get(file);
        let contiguous = incoming.is_some_and(|s| s.offset + s.bytes.len() as u64 == offset);
        let has_stream = incoming.is_some();
        let stream_overlap = incoming.is_some_and(|stream| {
            !contiguous
                && first < (stream.offset + stream.bytes.len() as u64).div_ceil(CLUSTER)
                && stream.offset / CLUSTER < last
        });
        let mapped = !self.extent_free_files.contains(&file)
            && self
                .db
                .connection()
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM file_extents
                     WHERE file_id=?1 AND logical_cluster>=?2 AND logical_cluster<?3)
                     OR COALESCE((SELECT logical_cluster+cluster_len>?2 FROM file_extents
                     WHERE file_id=?1 AND logical_cluster<?2 ORDER BY logical_cluster DESC LIMIT 1), 0)",
                )?
                .query_row(params![file, first, last], |r| r.get::<_, bool>(0))?;
        let first_staged = if contiguous {
            offset.div_ceil(CLUSTER)
        } else {
            first
        };
        let stage_overlap = self.stage.overlaps(file, first_staged..last)?;
        let sequential = !mapped && !stage_overlap && !stream_overlap;
        if !sequential
            && (self.flushing_files.contains(&file) || self.unflushed_files.contains(&file))
        {
            return Ok(WriteStep::FlushQueued);
        }
        let mut requested: Vec<Range<u64>> = Vec::new();
        let mut remaining = data;
        let mut position = offset;
        while !remaining.is_empty() {
            let len = (CLUSTER_SIZE - (position % CLUSTER) as usize).min(remaining.len());
            if remaining[..len].iter().any(|&byte| byte != 0) {
                let logical = position / CLUSTER;
                match requested.last_mut() {
                    Some(tail) if tail.end == logical => tail.end += 1,
                    _ => requested.push(logical..logical + 1),
                }
            }
            remaining = &remaining[len..];
            position += len as u64;
        }
        let mut cursor = 0;
        if !requested.is_empty() {
            match self.ensure_write_space(Some(file), None, &requested) {
                Err(error @ PoolError::OutOfSpace(_)) if sequential => {
                    cursor = self
                        .write_existing_large_rows(file, offset, data, requested, contiguous)?
                        .ok_or(error)?;
                    if cursor == data.len()
                        || self.row_write_pressure()
                        || (cursor != 0 && self.cache_mode == CacheMode::WriteBack)
                    {
                        return Ok(WriteStep::Progress {
                            len: cursor,
                            create_large_slab: false,
                        });
                    }
                }
                result => result?,
            }
        }
        if sequential {
            if has_stream && !contiguous {
                self.spill_stream(file)?;
            }
            if !contiguous && offset % CLUSTER != 0 {
                let prefix = (offset % CLUSTER) as usize;
                self.streams
                    .append(file, offset - prefix as u64, &vec![0; prefix], modified);
            }
            while cursor < data.len() && !self.row_write_pressure() {
                let fragment_offset = offset + cursor as u64;
                let wb = self.wb_enabled();
                let budget = if wb {
                    self.make_wb_headroom(Some(file))?;
                    self.ram_cache_bytes
                        .saturating_sub(self.wb_ram_used() + WB_ASSEMBLY_HEADROOM)
                } else {
                    self.ram_cache_bytes
                        .saturating_sub(self.streams.buffered_bytes() as u64)
                };
                let max_batch = if wb {
                    let row_clusters = self
                        .free_large_rows(&self.placement_members())
                        .next()
                        .map_or(STRIPE_CLUSTERS, |(slab, _)| {
                            slab.row_clusters(self.config.raid_mode)
                        });
                    (WB_ADMISSION_ROWS * row_clusters * CLUSTER_SIZE)
                        .saturating_sub(
                            self.streams
                                .get(file)
                                .map_or(0, |stream| stream.bytes.len()),
                        )
                        .max(CLUSTER_SIZE)
                } else {
                    FLUSH_BATCH_ROWS * K_MAX * STRIPE_SIZE
                };
                let len = (data.len() - cursor).min(max_batch).min(budget as usize);
                if len == 0 {
                    self.spill_stream(file)?;
                    self.stage_bytes(
                        file,
                        fragment_offset,
                        &data[cursor..],
                        true,
                        wake_quarantine,
                    )?;
                    cursor = data.len();
                    break;
                }
                let bytes = &data[cursor..cursor + len];
                let probation = !wb
                    && !self.streams.is_promoted(file)
                    && self.streams.get(file).map_or(0, |s| s.bytes.len()) + bytes.len()
                        < STRIPE_SIZE;
                if probation {
                    let modified = self
                        .streams
                        .get(file)
                        .filter(|stream| stream.preserve_mtime)
                        .map_or(modified, |stream| stream.last_write_ns);
                    self.stage_bytes_with_sync(
                        file,
                        fragment_offset,
                        bytes,
                        Some(modified),
                        self.foreground_sync(),
                        Some(wake_quarantine),
                    )?;
                }
                self.streams.append(file, fragment_offset, bytes, modified);
                if probation {
                    self.streams.mark_staged(file, fragment_offset + len as u64);
                }
                cursor += len;
                if self.full_rows(file)? {
                    self.consume_reservation(file, offset, cursor);
                    return Ok(WriteStep::Progress {
                        len: cursor,
                        create_large_slab: true,
                    });
                }
                if self.row_write_pressure() {
                    break;
                }
                if self
                    .streams
                    .get(file)
                    .is_some_and(|s| s.bytes.len() >= K_MAX * STRIPE_SIZE)
                {
                    self.spill_stream(file)?;
                    self.stage_bytes(
                        file,
                        offset + cursor as u64,
                        &data[cursor..],
                        true,
                        wake_quarantine,
                    )?;
                    cursor = data.len();
                    break;
                }
                if wb {
                    break;
                }
            }
        } else {
            self.spill_stream(file)?;
            self.stage_bytes(file, offset, data, true, wake_quarantine)?;
            cursor = data.len();
        }
        if self.cache_mode == CacheMode::WriteThrough {
            self.stage_stream_tail(file, true, SyncMode::Full)?;
        }
        self.last_activity = Instant::now();
        self.consume_reservation(file, offset, cursor);
        Ok(WriteStep::Progress {
            len: cursor,
            create_large_slab: false,
        })
    }

    fn prepare_drain_batch(
        &mut self,
        file: Option<u64>,
        selection: DrainSelection,
    ) -> Result<Option<DrainBatch>> {
        let open_files = (selection != DrainSelection::All).then_some(&self.open_files);
        let closed_only = selection == DrainSelection::ClosedOnly;
        let mut clusters: BTreeMap<_, _> = self
            .stage
            .take_drain_batch(file, DRAIN_CLUSTER_LIMIT, open_files, closed_only)?
            .into_iter()
            .map(|dirty| ((dirty.file, dirty.logical), (dirty, None)))
            .collect();
        let mut consumed = Vec::new();
        let mut stream_ids = file.map_or_else(|| self.streams.ids(), |id| vec![id]);
        if let Some(open_files) = open_files {
            if closed_only {
                stream_ids.retain(|id| !open_files.contains_key(id));
            } else {
                stream_ids.sort_by_key(|id| open_files.contains_key(id));
            }
        }
        for id in stream_ids {
            let Some(stream) = self.streams.get(id) else {
                continue;
            };
            let end = stream.offset + stream.bytes.len() as u64;
            if stream.staged_until >= end {
                self.streams.forget(id);
                continue;
            }
            let modified = stream.last_write_ns;
            let first = stream.staged_until / CLUSTER;
            if selection != DrainSelection::All
                && clusters.len() == DRAIN_CLUSTER_LIMIT
                && !clusters.contains_key(&(id, first))
            {
                continue;
            }
            let mut next_offset = first * CLUSTER;
            for logical in first..end.div_ceil(CLUSTER) {
                if clusters.len() == DRAIN_CLUSTER_LIMIT && !clusters.contains_key(&(id, logical)) {
                    break;
                }
                let start = logical * CLUSTER;
                next_offset = (start + CLUSTER).min(end);
                let src = &stream.bytes
                    [(start - stream.offset) as usize..(next_offset - stream.offset) as usize];
                let mut data = vec![0; CLUSTER_SIZE];
                data[..src.len()].copy_from_slice(src);
                clusters.insert(
                    (id, logical),
                    (
                        DirtyCluster {
                            file: id,
                            logical,
                            data,
                            dirty_seq: self.stage.generation(),
                        },
                        Some((id, next_offset, modified)),
                    ),
                );
            }
            if next_offset > first * CLUSTER {
                consumed.push((
                    id,
                    (next_offset - stream.offset) as usize,
                    next_offset == end,
                ));
            }
            // The existing publication format carries one size update per row.
            break;
        }
        if clusters.is_empty() {
            return Ok(None);
        }
        let mut by_extent = BTreeMap::new();
        for &(id, _) in clusters.keys() {
            if let std::collections::btree_map::Entry::Vacant(entry) = by_extent.entry(id) {
                entry.insert(meta_db::extents(self.db.connection(), id)?);
            }
        }
        let clusters: Vec<_> = clusters.into_iter().collect();
        if !self.wb_reserved.is_empty()
            && self.allocator()?.small_writable_bytes()
                < (clusters.len() as u64).saturating_mul(CLUSTER)
        {
            self.clear_wb_reservations()?;
        }
        enum Placement {
            Skip,
            Sparse,
            Physical(Address, bool),
        }
        let mut planned = Vec::with_capacity(clusters.len());
        let mut allocation_error = None;
        'attempt: for attempt in 0..2 {
            let mut allocator = None;
            planned.clear();
            allocation_error = None;
            for &((id, logical), (ref dirty, extend)) in &clusters {
                let runs = &by_extent[&id];
                let index = runs.partition_point(|run| run.logical_cluster <= logical);
                let existing = index.checked_sub(1).and_then(|i| {
                    let run = runs[i];
                    (logical - run.logical_cluster < u64::from(run.cluster_len))
                        .then(|| Address::from_run(run, logical))
                });
                if self
                    .locate_wb(id, logical)
                    .or(existing)
                    .is_some_and(|addr| {
                        self.general_busy_row(RowKey {
                            slab_id: addr.slab,
                            stripe_idx: addr.row,
                        })
                    })
                {
                    if extend.is_some() {
                        return Ok(None);
                    }
                    planned.push(Placement::Skip);
                    continue;
                }
                let placement = if let Some(addr) = existing {
                    Placement::Physical(addr, false)
                } else if extend.is_some() && dirty.data.iter().all(|&byte| byte == 0) {
                    Placement::Sparse
                } else {
                    if allocation_error.is_some() {
                        planned.push(Placement::Skip);
                        continue;
                    }
                    if allocator.is_none() {
                        allocator = Some(self.allocator()?);
                    }
                    match self.allocate_small(allocator.as_mut().unwrap(), attempt == 1) {
                        Ok(addr) => Placement::Physical(addr, true),
                        Err(PoolError::OutOfSpace(_)) if attempt == 0 => {
                            if self.has_quarantine() {
                                self.sync_meta_wal_and_release_quarantine()?;
                            }
                            continue 'attempt;
                        }
                        Err(error @ PoolError::OutOfSpace(_)) => {
                            allocation_error = Some(error);
                            Placement::Skip
                        }
                        Err(error) => return Err(error),
                    }
                };
                planned.push(placement);
            }
            break;
        }
        let mut physical = BTreeMap::<(u32, u8), Vec<_>>::new();
        let mut sparse = Vec::new();
        for (placement, (_, (dirty, extend))) in planned.into_iter().zip(clusters) {
            match placement {
                Placement::Skip => {}
                Placement::Sparse => sparse.push((dirty, extend.unwrap())),
                Placement::Physical(addr, new) => physical
                    .entry((addr.slab, addr.row))
                    .or_default()
                    .push((addr, dirty, new, extend)),
            }
        }
        if physical.is_empty() && sparse.is_empty() && allocation_error.is_none() {
            return Ok(None);
        }
        let mut batch = Vec::new();
        for ((id, row), items) in physical {
            let slab = self.slab(id)?;
            let mut publish = Publish::default();
            let mut changes = Vec::new();
            for (addr, dirty, new, extend) in items {
                if new {
                    publish.mappings.push((dirty.file, dirty.logical, addr, 1));
                }
                if let Some((_, size, _)) = extend {
                    if publish
                        .extend
                        .is_none_or(|(_, previous, _)| size > previous)
                    {
                        publish.extend = extend;
                    }
                }
                publish.clear_range(
                    dirty.file,
                    dirty.logical,
                    dirty.logical + 1,
                    dirty.dirty_seq,
                );
                changes.push((addr.slot, dirty.data));
            }
            use crate::v6::degraded::RowPreparation;
            let data_columns =
                slab.members.len() - usize::from(self.config.raid_mode == RaidMode::Raid5);
            let preparation = match self.stripe_masks_cache.get(&(id, row)) {
                None => RowPreparation::FreshZero,
                Some(0) if changes.len() == data_columns * STRIPE_CLUSTERS => {
                    RowPreparation::Full
                }
                Some(_) => RowPreparation::Read,
            };
            let (kind, writes) =
                self.prepare_row_with(&slab, row, &changes, preparation, RedoKind::Rmw)?;
            batch.push((id, row, kind, writes, publish));
        }
        Ok(Some(DrainBatch {
            rows: batch,
            sparse,
            consumed,
            allocation_error,
        }))
    }

    fn finish_drain_batch(
        &mut self,
        sparse: &[(DirtyCluster, (u64, u64, i64))],
        consumed: Vec<(u64, usize, bool)>,
        allocation_error: Option<PoolError>,
    ) -> Result<()> {
        if let Some(error) = allocation_error {
            // Streams stay readable and retryable, including bytes that had no allocated slot.
            return Err(error);
        }
        if !sparse.is_empty() {
            self.commit(|tx| {
                for (dirty, (file, size, modified)) in sparse {
                    update_size(tx, *file, *size, Some(*modified))?;
                    queue_cleanup(
                        tx,
                        &[(*file, dirty.logical, dirty.logical + 1, dirty.dirty_seq)],
                    )?;
                }
                Ok(())
            })?;
            for (_, (file, _, _)) in sparse {
                self.nodes.get_mut().remove(*file);
            }
            self.has_pending_stage_cleanup = true;
            self.has_pending_range_cleanup = true;
            self.clean_stage()?;
        }
        for (id, len, finished) in consumed {
            if finished {
                self.streams.forget(id);
            } else {
                self.streams.consume(id, len);
            }
        }
        self.wb_sealed_tails
            .retain(|file| self.stage.has_file(*file));
        Ok(())
    }

    pub(super) fn background_maintenance(&mut self) -> Result<bool> {
        self.writable()?;
        if self.resyncing_row.is_some() {
            return Ok(false);
        }
        let idle = self.last_activity.elapsed() >= self.drain_idle();
        let dirty = self.stage.used_bytes()? != 0 || self.streams.non_empty_count() != 0;
        if idle && !dirty {
            if self.maintained_tx != self.tx_seq
                || self
                    .slab_cache
                    .values()
                    .any(|slab| slab.kind == SlabKind::Small && slab.state == SlabState::Draining)
            {
                let ids: Vec<_> = self
                    .slab_cache
                    .values()
                    .rev()
                    .filter(|slab| slab.kind == SlabKind::Small)
                    .map(|slab| slab.slab_id)
                    .collect();
                for id in ids {
                    let (deleted, more) = self.compact_small_batch(id, 30)?;
                    if deleted != 0 && !more {
                        return Ok(true);
                    }
                    if more {
                        return Ok(false);
                    }
                }
                self.reclaim_empty_large_slabs()?;
                self.maintained_tx = self.tx_seq;
            }
            if self.auto_backup_snapshot
                && self.wb_rows.is_empty()
                && self.backed_up_tx != Some(self.tx_seq)
                && self.backup_at.elapsed() >= BACKUP_INTERVAL
            {
                self.snapshot()?;
            }
        }
        Ok(false)
    }

    fn drain_idle(&self) -> Duration {
        if self.cache_mode == CacheMode::WriteThrough {
            WT_DRAIN_IDLE
        } else {
            DRAIN_IDLE
        }
    }

    fn wt_batch(&self) -> u64 {
        WT_DRAIN_BATCH_BYTES.min(self.config.max_cache_bytes)
    }

    fn wt_threshold_reached(&self, used: u64) -> bool {
        self.cache_mode == CacheMode::WriteThrough
            && self.config.max_cache_bytes > 0
            && used >= self.wt_batch()
    }

    fn row_write_pressure(&self) -> bool {
        self.unflushed_rows >= MAX_UNFLUSHED_ROWS || self.inflight_rows.len() >= MAX_UNFLUSHED_ROWS
    }

    fn stage_write_pressure(&self) -> Result<bool> {
        Ok(self.cache_mode == CacheMode::WriteThrough
            && self.config.max_cache_bytes > 0
            && self.stage.used_bytes()?
                >= WT_DRAIN_BACKPRESSURE_BYTES.min(self.config.max_cache_bytes))
    }

    fn drain_pressure_reason(&self) -> Result<Option<&'static str>> {
        if self
            .stage
            .needs_pressure_drain(self.config.max_cache_bytes)?
        {
            Ok(Some("stage_pressure"))
        } else if self.stage_write_pressure()? {
            Ok(Some("write_backpressure"))
        } else {
            Ok(None)
        }
    }

    pub(super) fn wt_drain_selection(&mut self, now: Instant) -> Result<Option<DrainSelection>> {
        if !self.wt_threshold_reached(self.stage.used_bytes()?) {
            self.wt_drain_grace = None;
            return Ok(None);
        }

        let mut closed = self.stage.closed_cluster_count(&self.open_files);
        if closed < DRAIN_CLUSTER_LIMIT {
            for id in self.streams.ids() {
                if self.open_files.contains_key(&id) {
                    continue;
                }
                let stream = self.streams.get(id).unwrap();
                let end = stream.offset + stream.bytes.len() as u64;
                if stream.staged_until < end {
                    closed += (stream.staged_until / CLUSTER..end.div_ceil(CLUSTER))
                        .filter(|&logical| !self.stage.contains_cluster(id, logical))
                        .take(DRAIN_CLUSTER_LIMIT - closed)
                        .count();
                    if closed == DRAIN_CLUSTER_LIMIT {
                        break;
                    }
                }
            }
        }

        if closed >= DRAIN_CLUSTER_LIMIT {
            if self
                .wt_drain_grace
                .take()
                .is_some_and(|grace| grace.file_closed)
            {
                diagnostics::event(&self.timings, "v6.drain.wt_resumed_after_close", None);
            }
            return Ok(Some(DrainSelection::ClosedOnly));
        }
        if self
            .wt_drain_grace
            .as_ref()
            .is_some_and(|grace| now >= grace.deadline)
        {
            self.wt_drain_grace = None;
            diagnostics::event(&self.timings, "v6.drain.wt_grace_expired", None);
            return Ok(Some(DrainSelection::PreferClosed));
        }
        if closed == 0 {
            self.wt_drain_grace = None;
            return Ok(Some(DrainSelection::PreferClosed));
        }
        if self.wt_drain_grace.is_none() {
            self.wt_drain_grace = Some(WtDrainGrace {
                deadline: now + WT_DRAIN_POLL,
                file_closed: false,
            });
            diagnostics::event(&self.timings, "v6.drain.wt_deferred", None);
        }
        Ok(None)
    }

    pub(super) fn after_write(&self, file: u64) -> Result<DrainAction> {
        if self.config.max_cache_bytes == 0 {
            Ok(DrainAction::Drain(Some(file), "cache_disabled"))
        } else if self.stage_write_pressure()? {
            Ok(DrainAction::Drain(None, "write_backpressure"))
        } else if self.unflushed_rows >= FLUSH_BATCH_ROWS
            || (self.cache_mode == CacheMode::WriteThrough
                && self.stage.used_bytes()? >= self.wt_batch())
        {
            Ok(DrainAction::Wake)
        } else {
            Ok(DrainAction::None)
        }
    }

    pub(super) fn pending_stage_bytes(&self) -> Result<u64> {
        let mut bytes = self.stage.used_bytes()?;
        for id in self.streams.ids() {
            let stream = self.streams.get(id).unwrap();
            let first = stream.offset / CLUSTER;
            let last = (stream.offset + stream.bytes.len() as u64).div_ceil(CLUSTER);
            for logical in first..last {
                if !self.stage.contains_cluster(id, logical) {
                    bytes = bytes.saturating_add(CLUSTER);
                }
            }
        }
        Ok(bytes)
    }
}

impl V6Pool {
    pub fn write_at(&self, file: u64, offset: u64, data: &[u8]) -> Result<usize> {
        self.write_at_info(file, offset, data, false, false)
            .map(|(len, _)| len)
    }

    pub fn write_at_info(
        &self,
        file: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained: bool,
    ) -> Result<(usize, FileEntry)> {
        let mut written = 0;
        let mut resume_rows = false;
        loop {
            let wb_members = self.with(|s| {
                if !s.wb_enabled() {
                    return Ok(None);
                }
                let eligible = s.placement_members();
                let members = s
                    .free_large_rows(&eligible)
                    .next()
                    .map_or_else(Vec::new, |(slab, _)| slab.members.clone());
                Ok(Some(members))
            })?;
            if let Some(members) = wb_members {
                let scheduler = &self.inner.scheduler;
                while !scheduler.wait_for_pacing(&members, WB_FLUSH_IDLE)
                    || !scheduler.wait_for_spill_budget(WB_FLUSH_IDLE)
                {
                    self.with(|s| s.writable())?;
                }
            }
            let mut wake_quarantine = false;
            let step = self.inner.with_file_for_write(file, |s| {
                s.writable()?;
                let size = s.require_file(file)?.size;
                let position = if write_to_eof {
                    size
                } else {
                    offset
                        .checked_add(written as u64)
                        .ok_or(PoolError::InvalidPath)?
                };
                let remaining = &data[written..];
                let remaining = if constrained {
                    &remaining[..size.saturating_sub(position).min(remaining.len() as u64) as usize]
                } else {
                    remaining
                };
                if let Some(key) = s.resync_overlapping_write(file, position, remaining.len())? {
                    return Ok(WriteStep::WaitResync(key));
                }
                if s.row_write_pressure() && (!remaining.is_empty() || resume_rows) {
                    return Ok(WriteStep::FlushQueued);
                }
                if resume_rows {
                    let before = s.streams.get(file).map_or(0, |stream| stream.bytes.len());
                    if s.full_rows(file)? {
                        return Ok(WriteStep::Progress {
                            len: 0,
                            create_large_slab: true,
                        });
                    }
                    if s.cache_mode == CacheMode::WriteBack
                        && before > s.streams.get(file).map_or(0, |stream| stream.bytes.len())
                    {
                        return Ok(WriteStep::Progress {
                            len: 0,
                            create_large_slab: false,
                        });
                    }
                    if s.cache_mode == CacheMode::WriteThrough {
                        s.stage_stream_tail(file, true, SyncMode::Full)?;
                    }
                    resume_rows = false;
                }
                if remaining.is_empty() {
                    let action = if written == 0 {
                        s.write(file, position, remaining, &mut wake_quarantine)?;
                        DrainAction::None
                    } else {
                        s.after_write(file)?
                    };
                    return Ok(WriteStep::Done(s.stat_id(file)?, action));
                }
                if s.stage_write_pressure()? {
                    return Ok(WriteStep::DrainStage);
                }
                if s.row_write_pressure() {
                    return Ok(WriteStep::FlushQueued);
                }
                let step = s.write(file, position, remaining, &mut wake_quarantine)?;
                if !wake_quarantine && s.unflushed_rows >= FLUSH_BATCH_ROWS {
                    self.inner.wake_drain();
                }
                if let WriteStep::Progress {
                    len,
                    create_large_slab: false,
                } = step
                {
                    if len == remaining.len() {
                        written += len;
                        return Ok(WriteStep::Done(s.stat_id(file)?, s.after_write(file)?));
                    }
                }
                Ok(step)
            });
            // Even a subsequent stage write failure can leave the NORMAL commit in place.
            if wake_quarantine && !matches!(step, Ok(WriteStep::Done(_, DrainAction::Wake))) {
                self.inner.wake_drain();
            }
            match step? {
                WriteStep::WaitResync(key) => self.inner.wait_resync_row(key)?,
                WriteStep::Progress {
                    len,
                    create_large_slab,
                } => {
                    written += len;
                    if create_large_slab {
                        self.inner.create_large_slab_unlocked(file)?;
                        resume_rows = true;
                    }
                }
                WriteStep::FlushQueued => self.inner.flush_queued_rows_unlocked()?,
                WriteStep::DrainStage => self.inner.drain_unlocked(None, "write_backpressure")?,
                WriteStep::Done(entry, action) => {
                    self.inner.run_drain_action(action)?;
                    return Ok((written, entry));
                }
            }
        }
    }

    pub fn flush_file(&self, file: u64) -> Result<()> {
        self.stat_id(file)?;
        let _drain = self.inner.lock_drain("flush_file");
        if self.with(|s| {
            Ok(s.cache_mode == CacheMode::WriteBack
                && !s.read_only
                && s.config.max_cache_bytes != 0)
        })? {
            return self.with(|s| {
                s.admit_wb_file_for_flush(file)?;
                s.sync_wb_locally(Some(file))
            });
        }
        self.inner.drain_locked(Some(file), "flush_file")?;
        self.finish_durable_flush()
    }

    pub fn flush_all(&self) -> Result<()> {
        self.flush_all_usb()
    }

    pub fn flush_all_usb(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("flush_all");
        self.inner.wait_wb_usb()?;
        self.release_quarantine_before_drain()?;
        self.inner.drain_locked(None, "flush_all")?;
        self.inner.wait_wb_usb()?;
        self.with(|s| s.clear_wb_reservations())?;
        self.finish_durable_flush()
    }

    pub fn flush_all_durable(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("flush_all_durable");
        if self.with(|s| Ok(s.cache_mode == CacheMode::WriteBack && !s.read_only))? {
            self.inner.flush_queued_rows_locked("flush_all_durable")?;
            return self.with(|s| s.sync_wb_locally(None));
        }
        self.inner.drain_locked(None, "flush_all_durable")?;
        self.finish_durable_flush()
    }

    fn finish_durable_flush(&self) -> Result<()> {
        self.with(|state| {
            if state.read_only {
                return Ok(());
            }
            state.flush_size_cleanup(None, SyncMode::Full)?;
            state.flush_range_cleanup(None, SyncMode::Full)?;
            state.flush_write_back_databases()
        })
    }

    fn release_quarantine_before_drain(&self) -> Result<()> {
        self.with(|state| {
            if state.has_quarantine() {
                state.sync_meta_wal_and_release_quarantine()?;
            }
            Ok(())
        })
    }

    pub fn drain_all(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("drain_all");
        self.with(|state| state.writable())?;
        self.inner.wait_wb_usb()?;
        self.release_quarantine_before_drain()?;
        self.inner.drain_locked(None, "drain_all")?;
        self.finish_durable_flush()
    }
}
