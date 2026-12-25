//! Foreground writes, stage cleanup, redo replay, and draining staged rows.

use super::*;
use crate::v6::{
    compression::{
        decode_cu_pooled, encode_cu_with, skip_compression_for_magic, skip_compression_for_path,
        CU_HEADER_BYTES,
    },
    seq_writer::PreparedCu,
};

fn compress_ram_bytes(input_len: usize, codec: CompressionCodec) -> u64 {
    let bound = if codec == CompressionCodec::Lz4 {
        lz4_flex::block::get_maximum_output_size(input_len)
    } else {
        zstd::zstd_safe::compress_bound(input_len)
    };
    // shrink_to_fit can overlap the original output with the compact allocation.
    (input_len + bound + CU_HEADER_BYTES + input_len - CLUSTER_SIZE) as u64
}

#[cfg(test)]
pub(super) static BENCH_JOB_COUNTS: [std::sync::atomic::AtomicU64; 3] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 3];

#[cfg(test)]
pub(super) static BENCH_WAIT_RAM: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
pub(crate) static BENCH_DISABLE_MULTI_ROW_DRAIN: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
pub(crate) static BENCH_STAGE_TAIL_CALLS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_STAGE_TAIL_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_REDO_SYNC_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_REDO_SYNC_NS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_PROBE_WAIT_NS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_BG_RAM_SHORT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_BG_RAM_SHORT_NS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_SPILL_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_COMPRESS_REJECT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static BENCH_RAW_FALLBACK: [std::sync::atomic::AtomicU64; 4] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 4];
#[cfg(test)]
pub(crate) static BENCH_CTX_PEAK: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

impl Inner {
    pub(super) fn compress_worker(&self) {
        let mut encoder = None;
        loop {
            let mut queue = self.compress_queue.0.lock().unwrap();
            queue = self
                .compress_queue
                .1
                .wait_while(queue, |queue| {
                    queue.as_ref().is_some_and(VecDeque::is_empty)
                })
                .unwrap();
            let Some(job) = queue.as_mut().and_then(VecDeque::pop_front) else {
                return;
            };
            drop(queue);
            let key = (job.token.file, job.token.logical_start);
            let _registration = CompressRegistration {
                inner: self,
                key,
                job_id: job.token.job_id,
            };
            let CompressJob {
                token,
                input,
                reservation,
            } = job;
            let prepared = if token.cancelled.load(Ordering::Acquire) {
                #[cfg(test)]
                BENCH_JOB_COUNTS[1].fetch_add(1, Ordering::Relaxed);
                None
            } else {
                #[cfg(test)]
                BENCH_JOB_COUNTS[0].fetch_add(1, Ordering::Relaxed);
                let encoded = encode_cu_with(token.codec, &input, &mut encoder)
                    .unwrap_or_default()
                    .map(|(meta, mut bytes)| {
                        bytes.shrink_to_fit();
                        (meta, bytes)
                    });
                Some(PreparedCu {
                    actual_len: token.actual_len,
                    encoded,
                })
            };
            drop(input);
            if let Ok(mut guard) = self.state() {
                let state = guard.as_mut().unwrap();
                #[cfg(test)]
                let encoded = prepared.is_some();
                let accepted = state
                    .remove_compress_job(key, token.job_id)
                    .filter(|entry| state.accepts_compress_job(&token, entry))
                    .and(prepared);
                #[cfg(test)]
                if encoded && accepted.is_none() {
                    BENCH_JOB_COUNTS[2].fetch_add(1, Ordering::Relaxed);
                }
                drop(reservation);
                if let Some(cu) = accepted {
                    let stream = state.streams.get_mut(token.file).unwrap();
                    stream.probe.record_attempt(cu.encoded.is_some());
                    state.streams.prepare(token.file, token.logical_start, cu);
                }
            } else {
                drop(prepared);
                drop(reservation);
            }
            self.wake_drain();
        }
    }
}

impl State {
    pub(super) fn remove_compress_job(
        &mut self,
        key: (u64, u64),
        job_id: u64,
    ) -> Option<CompressJobEntry> {
        if self
            .compress_jobs
            .get(&key)
            .is_some_and(|entry| entry.job_id == job_id)
        {
            self.compress_jobs.remove(&key)
        } else {
            None
        }
    }

    fn accepts_compress_job(&self, token: &CompressToken, entry: &CompressJobEntry) -> bool {
        entry.job_id == token.job_id
            && !entry.cancelled.load(Ordering::Acquire)
            && !token.cancelled.load(Ordering::Acquire)
            && entry.content_gen == token.content_gen
            && entry.actual_len == token.actual_len
            && token.pool_format_gen == self.pool_format_gen
            && self
                .require_file(token.file)
                .is_ok_and(|file| file.created_ns == token.file_incarnation)
            && self.streams.get(token.file).is_some_and(|stream| {
                entry.matches_stream(stream, token.logical_start)
                    && !stream.prepared_cus.contains_key(&token.logical_start)
                    && (entry.is_full()
                        || (stream.stream_gen == token.stream_gen
                            && stream.end() == token.eof_offset))
            })
            && self.compression == token.codec
    }

    pub(super) fn cancel_compress_jobs(&mut self, file: Option<u64>) {
        self.cancel_matching_compress_jobs(|owner, _, _| file.is_none_or(|file| file == owner));
    }

    pub(super) fn cancel_tail_compress_jobs(&mut self, file: u64) {
        self.cancel_matching_compress_jobs(|owner, _, job| {
            owner == file && job.actual_len < CU_BYTES
        });
    }

    fn cancel_compress_jobs_before(&mut self, file: u64, consumed_end: u64) {
        self.cancel_matching_compress_jobs(|owner, start, job| {
            owner == file && (start < consumed_end || job.actual_len < CU_BYTES)
        });
    }

    fn cancel_matching_compress_jobs(
        &mut self,
        mut matches: impl FnMut(u64, u64, &CompressJobEntry) -> bool,
    ) {
        self.compress_jobs.retain(|&(owner, start), entry| {
            if matches(owner, start, entry) {
                entry.cancelled.store(true, Ordering::Release);
                false
            } else {
                true
            }
        });
    }

    fn compression_stream(&mut self, file: u64) -> Result<bool> {
        if self.compression == CompressionCodec::None {
            return Ok(false);
        }
        let Some(stream) = self.streams.get_mut(file) else {
            return Ok(false);
        };
        if stream.skip_compression {
            return Ok(false);
        }
        if stream.offset == 0 && skip_compression_for_magic(&stream.bytes) {
            stream.skip_compression = true;
            return Ok(false);
        }
        let entry = self.require_file(file)?;
        let skip = skip_compression_for_path(Path::new(&entry.name));
        self.streams.get_mut(file).unwrap().skip_compression = skip;
        Ok(!skip)
    }

    pub(super) fn schedule_compression(&mut self, file: u64, include_tail: bool) -> Result<()> {
        if !self.compression_stream(file)? {
            return Ok(());
        }
        let Some(inner) = self.quarantine_owner.upgrade() else {
            return Ok(());
        };
        let entry = self.require_file(file)?;
        let stream = self.streams.get(file).unwrap();
        let cu = CU_BYTES as u64;
        let first = stream.offset.max(stream.source_offset).div_ceil(cu) * cu;
        let eof = stream.end();
        let content_gen = stream.content_gen;
        let stream_gen = stream.stream_gen;
        #[cfg(test)]
        BENCH_CTX_PEAK.fetch_max(self.codec_context_bytes(), Ordering::Relaxed);
        self.evict_cu_cache_for_background(compress_ram_bytes(CU_BYTES, self.compression))?;
        let available = self.background_ram_available()?;
        let mut consumed = 0;
        let mut queue = inner.compress_queue.0.lock().unwrap();
        let Some(queue) = queue.as_mut() else {
            return Ok(());
        };
        for logical_start in (first..eof).step_by(CU_BYTES) {
            let stream = self.streams.get(file).unwrap();
            let Some(actual_len) = stream.cu_len(logical_start, include_tail) else {
                break;
            };
            let key = (file, logical_start);
            if stream.prepared_cus.contains_key(&logical_start) {
                continue;
            }
            if let Some(job) = self.compress_jobs.get(&key) {
                if job.matches_stream(stream, logical_start) {
                    continue;
                }
                job.cancelled.store(true, Ordering::Release);
                self.compress_jobs.remove(&key);
            }
            if self.ram_budget.lock_ledger().compress_count >= compression_workers() {
                #[cfg(test)]
                BENCH_COMPRESS_REJECT.fetch_add(1, Ordering::Relaxed);
                break;
            }
            let input_len = actual_len.div_ceil(CLUSTER_SIZE) * CLUSTER_SIZE;
            let bytes = compress_ram_bytes(input_len, self.compression);
            if consumed + bytes > available {
                #[cfg(test)]
                BENCH_COMPRESS_REJECT.fetch_add(1, Ordering::Relaxed);
                break;
            }
            if !self.streams.get_mut(file).unwrap().probe.should_attempt() {
                #[cfg(test)]
                BENCH_RAW_FALLBACK[0].fetch_add(1, Ordering::Relaxed);
                self.streams.prepare(
                    file,
                    logical_start,
                    PreparedCu {
                        actual_len,
                        encoded: None,
                    },
                );
                continue;
            }
            let stream = self.streams.get(file).unwrap();
            let from = (logical_start - stream.offset) as usize;
            let mut input = Vec::new();
            input
                .try_reserve_exact(input_len)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::OutOfMemory, error))?;
            input.extend_from_slice(&stream.bytes[from..from + actual_len]);
            input.resize(input_len, 0);
            queue
                .try_reserve(1)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::OutOfMemory, error))?;
            self.compress_jobs
                .try_reserve(1)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::OutOfMemory, error))?;
            self.next_compress_job += 1;
            let job_id = self.next_compress_job;
            let cancelled = Arc::new(AtomicBool::new(false));
            let token = CompressToken {
                job_id,
                file,
                logical_start,
                actual_len,
                eof_offset: eof,
                content_gen,
                stream_gen,
                file_incarnation: entry.created_ns,
                pool_format_gen: self.pool_format_gen,
                codec: self.compression,
                cancelled,
            };
            // With State locked, only reservation releases can race the worker-count check.
            {
                let mut ledger = self.ram_budget.lock_ledger();
                ledger.compress += bytes;
                ledger.compress_count += 1;
            }
            let reservation = RamReservationGuard {
                budget: Arc::clone(&self.ram_budget),
                work: RamWork::Compress,
                bytes,
                active: true,
            };
            consumed += bytes;
            self.compress_jobs.insert(
                key,
                CompressJobEntry {
                    job_id,
                    cancelled: Arc::clone(&token.cancelled),
                    content_gen,
                    stream_gen,
                    actual_len,
                },
            );
            queue.push_back(CompressJob {
                token,
                input,
                reservation,
            });
            inner.compress_queue.1.notify_one();
        }
        Ok(())
    }
}

impl Inner {
    pub(super) fn drain_compressed_streams(
        &self,
        file: Option<u64>,
        force: bool,
        shutdown_drain: bool,
    ) -> Result<()> {
        let ids = self.with(|state| {
            Ok(
                if state.compression == CompressionCodec::None || state.read_only {
                    Vec::new()
                } else {
                    file.map_or_else(|| state.streams.ids(), |file| vec![file])
                },
            )
        })?;
        for file in ids {
            loop {
                self.flush_queued_rows_locked("compression")?;
                let mut small_tail = false;
                let step = self.with(|state| {
                    state.writable()?;
                    state.schedule_compression(file, force)?;
                    let step = state.compressed_large_row(file, force)?;
                    if force
                        && matches!(step, CompressedRowStep::Idle)
                        && state.streams.get(file).is_some_and(|stream| {
                            state.compress_jobs.iter().any(|(&(owner, start), job)| {
                                file == owner && job.matches_stream(stream, start)
                            })
                        })
                    {
                        return Ok(CompressedRowStep::Wait(
                            state.ram_budget.lock_ledger().generation,
                        ));
                    }
                    if force
                        && matches!(step, CompressedRowStep::Idle)
                        && state.streams.get(file).is_some_and(|stream| {
                            stream
                                .prepared_cus
                                .get(&stream.offset)
                                .is_some_and(|cu| cu.encoded.is_some())
                        })
                    {
                        small_tail = true;
                    }
                    Ok(step)
                })?;
                if small_tail {
                    let mut creation = None;
                    loop {
                        match self.with(|state| {
                            state.admit_compressed_small_tail(file, creation.take())
                        })? {
                            WbSmallStep::Done(()) => break,
                            WbSmallStep::Create => {
                                creation = Some(self.create_small_slab_unlocked())
                            }
                        }
                    }
                }
                match step {
                    CompressedRowStep::Idle => break,
                    CompressedRowStep::Wait(generation) if force => {
                        #[cfg(test)]
                        let wait_t0 = std::time::Instant::now();
                        self.ram_budget.wait_for_change(
                            generation,
                            &self.io_cancel,
                            shutdown_drain,
                        )?;
                        #[cfg(test)]
                        BENCH_PROBE_WAIT_NS
                            .fetch_add(wait_t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    CompressedRowStep::Wait(_) => break,
                    CompressedRowStep::Published => {}
                    CompressedRowStep::Create => {
                        match self.create_slab_unlocked(SlabKind::Large, |state, allocator| {
                            state
                                .begin_create_slab(allocator, SlabKind::Large)
                                .map(Some)
                        }) {
                            Ok(()) => {}
                            Err(PoolError::OutOfSpace(_)) => break,
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
use crate::v6::{K_MAX, STRIPE_CLUSTERS, STRIPE_SIZE};

impl BatchWriteResults {
    pub(super) fn wait(
        io: &SlabIoRuntime,
        pending: Vec<(RowWriteOutcome, Result<Completion<()>>)>,
    ) -> Self {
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

    fn create_slab_unlocked(
        &self,
        kind: SlabKind,
        prepare: impl FnOnce(
            &mut State,
            &mut SlabAllocator,
        ) -> Result<Option<(Arc<SlabIoRuntime>, Slab)>>,
    ) -> Result<()> {
        let Some(((io, slab), cached_at)) = self.with(|state| {
            state.writable()?;
            let mut allocator = state.allocator()?;
            Ok(prepare(state, &mut allocator)?.map(|work| {
                debug_assert_eq!(work.1.kind, kind);
                (work, state.disk_free_cache.as_ref().map(|(at, _)| *at))
            }))
        })?
        else {
            return Ok(());
        };
        self.complete_slab_unlocked(io, slab, cached_at)
    }

    fn complete_slab_unlocked(
        &self,
        io: Arc<SlabIoRuntime>,
        slab: Slab,
        cached_at: Option<Instant>,
    ) -> Result<()> {
        let results = io.ensure_slab_members(slab.members.iter().copied(), slab.slab_id, true);
        self.publish_slab_creation(&slab, cached_at, results)
    }

    fn publish_slab_creation(
        &self,
        slab: &Slab,
        cached_at: Option<Instant>,
        results: Vec<Result<()>>,
    ) -> Result<()> {
        self.with(|state| {
            // A concurrent space query can sample free bytes before the slab exists on USB.
            if state.disk_free_cache.as_ref().map(|(at, _)| *at) != cached_at {
                state.invalidate_capacity();
                state.disk_free_cache = None;
            }
            state.complete_creating(slab, true, results)
        })
    }

    fn create_large_slab_unlocked(&self, file: u64) -> Result<()> {
        let _drain = self.lock_drain_during_resync("create_large_slab");
        let Some(((io, slab), cached_at, wb)) = self.with_file_for_write(file, |state| {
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
                state.wb_enabled(),
            )))
        })?
        else {
            return Ok(());
        };
        if !wb {
            return self.complete_slab_unlocked(io, slab, cached_at);
        }

        let deadline = Instant::now() + Duration::from_millis(250);
        let mut pending = Vec::new();
        let jobs: Vec<_> = slab
            .members
            .iter()
            .map(|&id| io.enqueue_ensure_slab(id, slab.slab_id, true))
            .collect();
        let mut completed: Vec<_> = jobs
            .into_iter()
            .enumerate()
            .map(|(idx, job)| match job {
                Ok(job) => {
                    match job.wait_timeout(deadline.saturating_duration_since(Instant::now())) {
                        Some(result) => Some(result),
                        None => {
                            pending.push((idx, job));
                            None
                        }
                    }
                }
                Err(error) => Some(Err(error)),
            })
            .collect();
        if !pending.is_empty() && completed.iter().flatten().all(Result::is_ok) {
            let slow_members = pending.iter().map(|&(idx, _)| slab.members[idx]).collect();
            let replacement = self.with(|state| {
                state.writable()?;
                let work = match state.begin_create_slab_excluding(slab.slab_id, &slow_members) {
                    Ok(work) => work,
                    Err(PoolError::OutOfSpace(_) | PoolError::MissingMembers { .. }) => {
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                state.abandoned_slab_creates.insert(
                    slab.slab_id,
                    std::mem::take(&mut pending)
                        .into_iter()
                        .map(|(_, job)| job)
                        .collect(),
                );
                Ok(Some((
                    work,
                    state.disk_free_cache.as_ref().map(|(at, _)| *at),
                )))
            })?;
            if let Some(((io, replacement), cached_at)) = replacement {
                return self.complete_slab_unlocked(io, replacement, cached_at);
            }
        }

        for (idx, job) in pending {
            completed[idx] = Some(job.wait());
        }
        self.publish_slab_creation(
            &slab,
            cached_at,
            completed.into_iter().map(Option::unwrap).collect(),
        )
    }

    fn create_small_slab_unlocked(&self) -> Result<()> {
        self.create_slab_unlocked(SlabKind::Small, |state, allocator| {
            if state.find_wb_fresh_row(SlabKind::Small)?.is_some() {
                return Ok(None);
            }
            state
                .begin_create_slab(allocator, SlabKind::Small)
                .map(Some)
        })
    }

    fn create_healthy_large_slab_unlocked(&self, file: u64) -> Result<bool> {
        let _drain = self.lock_drain_during_resync("create_healthy_large_slab");
        let result = self.create_slab_unlocked(SlabKind::Large, |state, allocator| {
            if !state.wb_enabled() || state.has_healthy_large_row(file) {
                return Ok(None);
            }
            state
                .begin_create_slab_with_placement(allocator, SlabKind::Large, true)
                .map(Some)
        });
        match result {
            Ok(()) => self.with(|state| Ok(state.has_healthy_large_row(file))),
            Err(PoolError::OutOfSpace(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) fn background_drain(&self) -> Result<()> {
        self.drain_compressed_streams(None, false, false)?;
        self.with(|state| {
            state.writable()?;
            if state.wb_quarantine_wait(Instant::now()) == Some(Duration::ZERO) {
                state.sync_meta_wal_and_release_quarantine()?;
            }
            Ok(())
        })?;
        let mut raw_fallback = None;
        for _ in 0..WB_ADMISSION_ROWS {
            let mut creation = None;
            let step = loop {
                let step = self.with(|state| {
                    state.writable()?;
                    if state.wb_small_wait(Instant::now()) != Some(Duration::ZERO) {
                        return Ok(None);
                    }
                    state.assemble_wb_small_row_step(creation.take()).map(Some)
                })?;
                match step {
                    Some(WbSmallStep::Create) => creation = Some(self.create_small_slab_unlocked()),
                    Some(WbSmallStep::Done(file)) => break Some(file),
                    None => break None,
                }
            };
            match step {
                Some(None) => {}
                Some(Some(file)) => {
                    raw_fallback = Some(file);
                    break;
                }
                None => break,
            }
        }
        if let Some(file) = raw_fallback {
            self.drain_locked(Some(file), "wb_small_raw_fallback")?;
        }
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
            state.truncate_redo_if_idle().map(|_| ())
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
            let shutdown_drain = reason == "shutdown";
            self.drain_compressed_streams(file, !threshold, shutdown_drain)?;
            self.flush_queued_rows_locked(reason)?;
            let mut ram_wait = None;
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
                let Some(mut batch) = state.prepare_drain_batch(file, selection, &mut ram_wait)?
                else {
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
                         AND slab_slot_start<?3 AND slab_slot_start+physical_len>?2",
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
                if let Some(generation) = ram_wait {
                    self.ram_budget
                        .wait_for_change(generation, &self.io_cancel, shutdown_drain)?;
                    continue;
                }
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

pub(super) fn update_size(
    tx: &Transaction<'_>,
    file: u64,
    size: u64,
    modified: Option<i64>,
) -> Result<()> {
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
        let publishes: Vec<_> = rows.iter().map(|row| &row.publish).collect();
        self.commit_publication(&publishes, rows, publish_stage_sizes, None)
    }

    fn commit_publication(
        &mut self,
        publishes: &[&Publish],
        rows: &[PreparedRow],
        publish_stage_sizes: bool,
        batch_id: Option<u64>,
    ) -> Result<()> {
        self.stage.set_sync_full(true)?;
        let evidence = self.persist_degraded_evidence()?;
        let seq = self.alloc_seq()?;
        let mut staged_sizes: BTreeMap<_, _> = publishes
            .iter()
            .flat_map(|publish| {
                publish
                    .clear_stage
                    .iter()
                    .map(|&(file, _, _)| file)
                    .chain(publish.all_extends().map(|(file, _, _)| file))
            })
            .filter(|file| publish_stage_sizes && !self.pending_size_cleanup.contains(file))
            .filter_map(|file| self.stage.staged_size(file).map(|size| (file, size)))
            .collect();
        let mut exact_sizes = BTreeMap::new();
        let mut stage_cleanup = Vec::new();
        for publish in publishes {
            if let Some((file, size, modified)) = publish.set_size {
                exact_sizes.insert(file, (size, modified));
                if let Some(staged) = self.stage.staged_size(file) {
                    staged_sizes.insert(file, staged);
                }
            }
            for (file, start, end, generation) in publish.stage_ranges()? {
                if self.stage.overlaps(file, start..end)? {
                    stage_cleanup.push((file, start, end, generation));
                }
            }
        }
        let extends =
            merge_file_extends(publishes.iter().flat_map(|publish| publish.all_extends()));
        let changes = self.commit_meta_full(seq, |tx| {
            let changes = Self::apply_publish_in_tx(
                tx,
                seq,
                publishes,
                rows,
                evidence,
                &staged_sizes,
                &extends,
                &exact_sizes,
                &stage_cleanup,
            )?;
            if let Some(id) = batch_id {
                if tx.execute("DELETE FROM v6_pending_batch WHERE batch_id=?1", [id])? != 1 {
                    return Err(invalid("COW batch vanished before publication"));
                }
            }
            #[cfg(test)]
            mirror_crash_hooks::fail_full_commit()?;
            Ok(changes)
        })?;
        self.tx_seq = seq;
        self.cu_mapping_gen = self.cu_mapping_gen.wrapping_add(1);
        for publish in publishes {
            for file in publish
                .mappings
                .iter()
                .map(|mapping| mapping.file_id)
                .chain(publish.remove_ranges.iter().map(|&(file, _, _)| file))
            {
                self.cu_cache.invalidate_file(file);
            }
        }
        self.apply_mask_changes(changes);
        let cache = self.nodes.get_mut();
        for publish in publishes {
            for mapping in &publish.mappings {
                self.decoder_reserved |= mapping.codec != 0;
                self.extent_free_files.remove(&mapping.file_id);
            }
        }
        for &file in staged_sizes
            .keys()
            .chain(extends.keys())
            .chain(exact_sizes.keys())
        {
            cache.remove(file);
        }
        self.pending_size_cleanup.extend(staged_sizes.into_keys());
        self.has_pending_range_cleanup |= !stage_cleanup.is_empty();
        self.has_pending_stage_cleanup |=
            !self.pending_size_cleanup.is_empty() || self.has_pending_range_cleanup;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_publish_in_tx(
        tx: &Transaction<'_>,
        seq: u64,
        publishes: &[&Publish],
        rows: &[PreparedRow],
        evidence: Option<meta_db::DegradedEvidence>,
        staged_sizes: &BTreeMap<u64, (u64, Option<i64>)>,
        extends: &BTreeMap<u64, (u64, i64)>,
        exact_sizes: &BTreeMap<u64, (u64, i64)>,
        stage_cleanup: &[StageRange],
    ) -> Result<MaskChanges> {
        if let Some(evidence) = evidence {
            meta_db::record_degraded_evidence(tx, evidence)?;
        }
        let mut changes = MaskChanges::default();
        for publish in publishes {
            for &(file, start, end) in &publish.remove_ranges {
                let len = end
                    .checked_sub(start)
                    .ok_or_else(|| invalid("reversed publication range"))?;
                let detached = meta_db::remove_extent_range(tx, file, start, len)?;
                release_runs(tx, &mut changes, &detached, seq)?;
            }
        }
        for publish in publishes {
            for mapping in &publish.mappings {
                let addr = mapping.address;
                let len = mapping.effective_physical_len();
                let detached = meta_db::put_extent(tx, mapping.to_extent_run())?;
                release_runs(tx, &mut changes, &detached, seq)?;
                let bits = (u128::MAX >> (128 - len)) << addr.slot;
                change_mask(tx, &mut changes, addr.slab, addr.row, bits, true, seq)?;
            }
        }
        for row in rows {
            for &id in &row.missing {
                meta_db::set_write_intent(tx, row.record.slab_id, row.record.stripe_idx, id, true)?;
            }
            if row.record.flags & REDO_FLAG_BATCH_MEMBER == 0 {
                tx.execute(
                    "DELETE FROM v6_pending_row WHERE tx_seq=?1",
                    [row.record.tx_seq],
                )?;
            }
        }
        for (&file, &(size, modified)) in staged_sizes {
            if !exact_sizes.contains_key(&file) {
                update_size(tx, file, size, modified)?;
            }
        }
        for (&file, &(size, modified)) in extends {
            update_size(tx, file, size, Some(modified))?;
        }
        for (&file, &(size, modified)) in exact_sizes {
            tx.execute(
                "UPDATE nodes SET size=?1, modified_ns=?2 WHERE file_id=?3",
                params![size, modified, file],
            )?;
        }
        for &file in staged_sizes.keys() {
            queue_size_cleanup(tx, file)?;
        }
        queue_cleanup(tx, stage_cleanup)?;
        Ok(changes)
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
        if self.timings.as_ref().is_some_and(|timings| timings.collecting()) {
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

    fn db_pending_batch_count(&self) -> Result<u64> {
        Ok(self
            .db
            .connection()
            .query_row("SELECT count(*) FROM v6_pending_batch", [], |row| {
                row.get(0)
            })?)
    }

    fn redo_is_idle(&self) -> bool {
        !self.redo_in_flight && self.unflushed_rows == 0 && !self.pending
    }

    pub(super) fn truncate_redo_if_idle(&mut self) -> Result<bool> {
        if !self.redo_is_idle() || self.active_cow_batch || self.db_pending_batch_count()? != 0 {
            return Ok(false);
        }
        if let Err(error) = self.redo.truncate_after_commit() {
            self.pending = true;
            return Err(error);
        }
        Ok(true)
    }

    fn truncate_redo_for_aborting_batch(&mut self) -> Result<bool> {
        if !self.redo_is_idle() {
            return Ok(false);
        }
        let eligible = self.db.connection().query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM v6_pending_row)
                AND (SELECT count(*) FROM v6_pending_batch) = 1
                AND EXISTS(SELECT 1 FROM v6_pending_batch WHERE state=1)",
            [],
            |row| row.get::<_, bool>(0),
        )?;
        if !eligible {
            return Ok(false);
        }
        self.redo.truncate_after_commit()?;
        Ok(true)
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
        #[cfg(test)]
        let redo_t0 = std::time::Instant::now();
        self.redo.append_batch_and_sync(&records)?;
        #[cfg(test)]
        {
            BENCH_REDO_SYNC_COUNT.fetch_add(1, Ordering::Relaxed);
            BENCH_REDO_SYNC_NS.fetch_add(redo_t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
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

    pub(super) fn begin_drain_rows(
        &mut self,
        rows: Vec<RowWork>,
        flags: u8,
    ) -> Result<Vec<PreparedRow>> {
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
        #[cfg(test)]
        let redo_t0 = std::time::Instant::now();
        self.redo.append_batch_and_sync(&records)?;
        #[cfg(test)]
        {
            BENCH_REDO_SYNC_COUNT.fetch_add(1, Ordering::Relaxed);
            BENCH_REDO_SYNC_NS.fetch_add(redo_t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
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

    pub(super) fn cow_cu_image(&mut self, cu: ExtentRun) -> Result<Vec<u8>> {
        let meta = cu
            .frame_meta()
            .ok_or_else(|| invalid("expected a compressed CU"))?;
        let stored = self.read_cu_slots(cu)?;
        debug_assert_ne!(self.ram_budget.lock_ledger().read, 0);
        let mut image = decode_cu_pooled(&self.ram_budget.zstd_decoders, meta, &stored)?;
        for (index, cluster) in image.chunks_exact_mut(CLUSTER_SIZE).enumerate() {
            if let Some(staged) = self
                .stage
                .read_staged_cluster(cu.file_id, cu.logical_cluster + index as u64)?
            {
                cluster.copy_from_slice(&staged);
            }
            if let Some((offset, stream)) =
                self.stream_overlap(cu.file_id, cu.logical_cluster + index as u64)
            {
                cluster[offset..offset + stream.len()].copy_from_slice(stream);
            }
        }
        Ok(image)
    }

    pub(super) fn compressed_write_extents(
        &self,
        file: u64,
        offset: u64,
        end: u64,
    ) -> Result<Vec<ExtentRun>> {
        if self.extent_free_files.contains(&file) || !self.has_any_compressed_extents()? {
            return Ok(Vec::new());
        }
        Ok(meta_db::extents_overlapping(
            self.db.connection(),
            file,
            offset / CLUSTER,
            end.div_ceil(CLUSTER),
        )?
        .into_iter()
        .filter(ExtentRun::is_compressed)
        .collect())
    }

    fn write_covers_cu_with_zeros(
        cu: ExtentRun,
        offset: u64,
        data: &[u8],
        size: u64,
    ) -> Result<bool> {
        let first = cu
            .logical_cluster
            .checked_mul(CLUSTER)
            .ok_or(PoolError::InvalidPath)?;
        let last = size.min(
            cu.end()?
                .checked_mul(CLUSTER)
                .ok_or(PoolError::InvalidPath)?,
        );
        let end = offset + data.len() as u64;
        Ok(offset <= first
            && first < last
            && last <= end
            && data[(first - offset) as usize..(last - offset) as usize]
                .iter()
                .all(|&byte| byte == 0))
    }

    /// The private allocator owns all destination reservations until S4 publishes them.
    pub(super) fn commit_cow_clusters(
        &mut self,
        file: u64,
        mut publish: Publish,
        survivors: Vec<(u64, Vec<u8>)>,
    ) -> Result<()> {
        self.flush_pending_usb_batch()?;
        if self.active_cow_batch || self.db_pending_batch_count()? != 0 {
            return Err(PoolError::PoolFaulted(
                "another COW batch is pending".into(),
            ));
        }
        if survivors.is_empty() {
            self.commit_publication(&[&publish], &[], true, None)?;
            return self.clean_stage();
        }

        let mut allocator = self.allocator()?;
        let mut destinations = BTreeMap::<_, Vec<_>>::new();
        for (logical, data) in survivors {
            let addr = self.allocate_small(&mut allocator, true)?;
            publish
                .mappings
                .push(ExtentMapping::raw(file, logical, addr, 1));
            destinations
                .entry((addr.slab, addr.row))
                .or_default()
                .push((addr.slot, data));
        }
        let mut work = Vec::with_capacity(destinations.len());
        for ((id, row), changes) in destinations {
            use crate::v6::degraded::RowPreparation;
            let slab = self.slab(id)?;
            let preparation = if self.stripe_masks_cache.contains_key(&(id, row)) {
                RowPreparation::Read
            } else {
                RowPreparation::FreshZero
            };
            let (kind, writes) =
                self.prepare_row_with(&slab, row, &changes, preparation, RedoKind::Rmw)?;
            work.push((id, row, kind, writes, Publish::default()));
        }
        let mut rows = self.prepare_records_flagged(work, REDO_FLAG_BATCH_MEMBER)?;
        let records: Vec<_> = rows.iter().map(|row| &row.record).collect();
        let seqs: Vec<_> = records.iter().map(|record| record.tx_seq).collect();
        let batch_id = seqs[0];
        self.validate_cow_records(&publish, &records)?;
        // COW destinations are new mappings, so the ordinary mirrored-write
        // completion rule must require both copies before S4.
        Self::mark_cow_row_mappings(&publish, &mut rows);
        let seqs_json = serde_json::to_string(&seqs)?;
        let publish_json = serde_json::to_string(&publish)?;
        self.persist_degraded_evidence()?;
        self.db.commit_full(self.tx_seq, |tx| {
            tx.execute(
                "INSERT INTO v6_pending_batch VALUES (?1,0,?2,?3,?1)",
                params![batch_id, seqs_json, publish_json],
            )?;
            Ok(())
        })?;
        self.active_cow_batch = true;
        self.pending = true;
        let records: Vec<_> = rows.iter().map(|row| &row.record).collect();
        #[cfg(test)]
        let redo_t0 = std::time::Instant::now();
        self.redo.append_batch_and_sync(&records)?;
        #[cfg(test)]
        {
            BENCH_REDO_SYNC_COUNT.fetch_add(1, Ordering::Relaxed);
            BENCH_REDO_SYNC_NS.fetch_add(redo_t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        self.write_prepared_rows(&mut rows)?;
        #[cfg(test)]
        mirror_crash_hooks::crash("cow-before-publish");
        self.commit_publication(&[&publish], &rows, true, Some(batch_id))?;
        self.active_cow_batch = false;
        self.pending = false;
        self.truncate_redo_if_idle()?;
        self.clean_stage()
    }

    fn mark_cow_row_mappings(publish: &Publish, rows: &mut [PreparedRow]) {
        for row in rows {
            row.publish.mappings.extend(
                publish
                    .mappings
                    .iter()
                    .filter(|mapping| {
                        (mapping.address.slab, mapping.address.row)
                            == (row.record.slab_id, row.record.stripe_idx)
                    })
                    .cloned(),
            );
        }
    }

    fn validate_cow_records(&self, publish: &Publish, records: &[&RedoRecord]) -> Result<()> {
        use crate::v6::degraded::{data_member, parity};

        let mut masks = BTreeMap::<_, u128>::new();
        for mapping in &publish.mappings {
            let addr = mapping.address;
            let slab = self.slab(addr.slab)?;
            let width = slab_row_mask(self.config.raid_mode, &slab)?;
            let len = mapping.effective_physical_len();
            meta_db::validate_extent(&mapping.to_extent_run(), width.count_ones())?;
            if len == 0 || u32::from(addr.slot) + len > 128 {
                return Err(invalid("COW destination exceeds its row"));
            }
            let bits = (u128::MAX >> (128 - len)) << addr.slot;
            let key = (addr.slab, addr.row);
            let mask = masks.entry(key).or_default();
            let occupied = self
                .stripe_masks_cache
                .get(&key)
                .copied()
                .unwrap_or_default();
            if bits & (!width | *mask | occupied) != 0 {
                return Err(invalid(
                    "COW destination is occupied, duplicated or outside the slab",
                ));
            }
            *mask |= bits;
        }
        for record in records {
            let key = (record.slab_id, record.stripe_idx);
            let bits = masks
                .remove(&key)
                .ok_or_else(|| invalid("unexpected or duplicate COW row"))?;
            let slab = self.slab(record.slab_id)?;
            let mode = self.config.raid_mode;
            let mut expected = BTreeMap::<u32, u16>::new();
            if layout(mode, slab.kind) == SlabLayout::Mirror2 {
                record.validate_mirror_writes([slab.members[0], slab.members[1]])?;
                for &id in &slab.members {
                    expected.insert(id, bits as u16);
                }
            } else {
                let mut parity_mask = 0;
                let mut remaining = bits;
                while remaining != 0 {
                    let slot = remaining.trailing_zeros() as usize;
                    remaining &= remaining - 1;
                    let bit = 1 << (slot % STRIPE_CLUSTERS);
                    let member = data_member(mode, &slab, record.stripe_idx, slot);
                    *expected.entry(member).or_default() |= bit;
                    parity_mask |= bit;
                }
                if let Some(id) = parity(mode, &slab, record.stripe_idx) {
                    expected.insert(id, parity_mask);
                }
            }
            if record.flags != REDO_FLAG_BATCH_MEMBER
                || record.member_writes.len() != expected.len()
                || record
                    .member_writes
                    .iter()
                    .any(|write| expected.remove(&write.member_id) != Some(write.cluster_mask))
            {
                return Err(invalid(
                    "COW Redo mask differs from its publication destinations",
                ));
            }
        }
        if !masks.is_empty() {
            return Err(invalid("COW publication is missing a destination row"));
        }
        Ok(())
    }

    fn finish_aborting_batch(&mut self, batch_id: u64) -> Result<()> {
        if !self.truncate_redo_for_aborting_batch()? {
            return Err(PoolError::PoolFaulted(
                "COW batch cannot be safely truncated".into(),
            ));
        }
        #[cfg(test)]
        mirror_crash_hooks::crash("cow-abort-after-truncate");
        self.db.commit_full(self.tx_seq, |tx| {
            tx.execute("DELETE FROM v6_pending_batch WHERE batch_id=?1", [batch_id])?;
            Ok(())
        })?;
        Ok(())
    }

    fn replay_cow_batch(&mut self, records: Vec<RedoRecord>) -> Result<()> {
        if self.db_pending_batch_count()? > 1 {
            return Err(PoolError::PoolFaulted(
                "multiple pending COW batches".into(),
            ));
        }
        let pending = self
            .db
            .connection()
            .query_row(
                "SELECT batch_id, state, tx_seqs_json, publish_json FROM v6_pending_batch",
                [],
                |row| {
                    Ok((
                        row.get::<_, u64>(0)?,
                        row.get::<_, u8>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                },
            )
            .optional()?;
        let Some((batch_id, state, seqs_json, publish_json)) = pending else {
            self.truncate_redo_if_idle()?;
            return Ok(());
        };
        self.next_seq = self.next_seq.max(batch_id);
        if state == 1 {
            return self.finish_aborting_batch(batch_id);
        }
        let seqs: Vec<u64> = serde_json::from_str(&seqs_json)?;
        if state != 0
            || seqs.is_empty()
            || seqs[0] == 0
            || seqs.last().is_some_and(|&seq| seq >= SQLITE_END)
            || seqs.windows(2).any(|pair| pair[0] >= pair[1])
            || records.len() > seqs.len()
            || records
                .iter()
                .zip(&seqs)
                .any(|(record, &seq)| record.tx_seq != seq)
        {
            return Err(PoolError::PoolFaulted(
                "invalid COW batch transaction sequence".into(),
            ));
        }
        self.next_seq = self.next_seq.max(*seqs.last().unwrap());
        if records.len() < seqs.len() {
            self.db.commit_full(self.tx_seq, |tx| {
                tx.execute(
                    "UPDATE v6_pending_batch SET state=1 WHERE batch_id=?1",
                    [batch_id],
                )?;
                Ok(())
            })?;
            #[cfg(test)]
            mirror_crash_hooks::crash("cow-abort-before-truncate");
            return self.finish_aborting_batch(batch_id);
        }
        let publish: Publish = serde_json::from_str(&publish_json)?;
        self.validate_cow_records(&publish, &records.iter().collect::<Vec<_>>())?;
        let mut rows = Vec::with_capacity(records.len());
        for record in records {
            let slab = self.slab(record.slab_id)?;
            let missing = self.redo_missing_members(&slab, &record)?;
            rows.push(PreparedRow {
                record,
                missing,
                publish: Publish::default(),
                mirror: layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2,
            });
        }
        Self::mark_cow_row_mappings(&publish, &mut rows);
        self.write_prepared_rows(&mut rows)?;
        self.commit_publication(&[&publish], &rows, true, Some(batch_id))?;
        self.truncate_redo_if_idle()?;
        self.clean_stage()
    }

    pub(super) fn replay(&mut self) -> Result<()> {
        // Publishing one recovery record must not change how later records are classified.
        let committed_tx_seq = self.tx_seq;
        let records = self.redo.replay_pending(self.pool_id, self.generation)?;
        self.next_seq = self
            .next_seq
            .max(records.iter().map(|r| r.tx_seq).max().unwrap_or(0));
        let (batch_records, normal_records): (Vec<_>, Vec<_>) = records
            .into_iter()
            .partition(|record| record.flags & REDO_FLAG_BATCH_MEMBER != 0);
        let normal_rows: HashSet<_> = normal_records
            .iter()
            .map(|record| (record.slab_id, record.stripe_idx))
            .collect();
        if batch_records
            .iter()
            .any(|record| normal_rows.contains(&(record.slab_id, record.stripe_idx)))
        {
            return Err(PoolError::PoolFaulted(
                "normal and COW Redo target the same row".into(),
            ));
        }
        for record in normal_records {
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
        self.replay_cow_batch(batch_records)?;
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
        let end = offset + data.len() as u64;
        let compressed = self.compressed_write_extents(file, offset, end)?;
        let covered_size = if compressed.is_empty() {
            end
        } else {
            end.max(self.require_file(file)?.size)
        };
        let mut write = Vec::new();
        let mut zero = Vec::new();
        let mut decoded = None;
        let mut cursor = 0;
        while cursor < data.len() {
            let position = offset + cursor as u64;
            let logical = position / CLUSTER;
            let first = (position % CLUSTER) as usize;
            let count = (CLUSTER_SIZE - first).min(data.len() - cursor);
            let cu = compressed.iter().copied().find(|cu| {
                logical >= cu.logical_cluster
                    && logical - cu.logical_cluster < u64::from(cu.cluster_len)
            });
            if let Some(cu) = cu {
                if Self::write_covers_cu_with_zeros(cu, offset, data, covered_size)? {
                    let last = cu.end()?;
                    zero.push((cu.logical_cluster, last));
                    cursor = ((last * CLUSTER).min(end) - offset) as usize;
                    continue;
                }
            }
            let bytes = &data[cursor..cursor + count];
            let cluster = if count == CLUSTER_SIZE {
                bytes.to_vec()
            } else {
                let mut old = if let Some(cu) = cu {
                    if decoded
                        .as_ref()
                        .is_none_or(|(start, _)| *start != cu.logical_cluster)
                    {
                        drop(decoded.take());
                        decoded = Some((cu.logical_cluster, self.cow_cu_image(cu)?));
                    }
                    let start = (logical - cu.logical_cluster) as usize * CLUSTER_SIZE;
                    decoded.as_ref().unwrap().1[start..start + CLUSTER_SIZE].to_vec()
                } else {
                    self.cluster(file, logical)?
                };
                old[first..first + count].copy_from_slice(bytes);
                old
            };
            if cu.is_none() && cluster.iter().all(|&b| b == 0) {
                zero.push((logical, logical + 1));
            } else {
                write.push((logical, cluster));
            }
            cursor += count;
        }
        let seq = self.next_tx()?;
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
        if !zero.is_empty() {
            self.invalidate_cu_file(file);
        }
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
        #[cfg(test)]
        if let Some(stream) = self.streams.get(file) {
            BENCH_SPILL_BYTES.fetch_add(stream.bytes.len() as u64, Ordering::Relaxed);
        }
        self.stage_stream_tail(file, false, self.foreground_sync())?;
        self.cancel_compress_jobs(Some(file));
        self.streams.forget(file);
        self.ram_budget.notify_all();
        Ok(())
    }

    pub(super) fn stage_stream_tail(
        &mut self,
        file: u64,
        _touch_mtime: bool,
        mode: SyncMode,
    ) -> Result<()> {
        #[cfg(test)]
        BENCH_STAGE_TAIL_CALLS.fetch_add(1, Ordering::Relaxed);
        if let Some(stream) = self.streams.get(file) {
            if stream.staged_until < stream.offset + stream.bytes.len() as u64 {
                let start = stream.staged_until / CLUSTER * CLUSTER;
                let data = stream.bytes[(start - stream.offset) as usize..].to_vec();
                #[cfg(test)]
                BENCH_STAGE_TAIL_BYTES.fetch_add(data.len() as u64, Ordering::Relaxed);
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
        file: Option<u64>,
    ) -> impl Iterator<Item = (&'a Slab, u8)> + 'a {
        let rows = self.free_rows_fifo.iter().filter_map(move |&(id, row)| {
            let slab = &self.slab_cache[&id];
            let key = RowKey {
                slab_id: id,
                stripe_idx: row,
            };
            (slab.kind == SlabKind::Large
                && self
                    .large_stream_rows
                    .get(&key)
                    .is_none_or(|&owner| Some(owner) == file)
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
        });
        let stragglers = Arc::new(if self.wb_enabled() {
            self.scheduler.straggler_members()
        } else {
            BTreeSet::new()
        });
        let healthy = {
            let stragglers = Arc::clone(&stragglers);
            move |(slab, _): &(&Slab, u8)| slab.members.iter().all(|id| !stragglers.contains(id))
        };
        rows.clone()
            .filter(healthy.clone())
            .chain(rows.filter(move |row| !stragglers.is_empty() && !healthy(row)))
    }

    fn has_healthy_large_row(&self, file: u64) -> bool {
        let eligible = self.placement_members();
        let mut rows = self.free_large_rows(&eligible, Some(file));
        rows.next()
            .is_some_and(|(slab, _)| self.scheduler.slab_is_healthy(&slab.members))
    }

    fn full_row_chunks(bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
        bytes
            .chunks(CLUSTER_SIZE)
            .enumerate()
            .filter(|(_, buf)| buf.iter().any(|&byte| byte != 0))
            .map(|(slot, buf)| {
                let mut data = vec![0; CLUSTER_SIZE];
                data[..buf.len()].copy_from_slice(buf);
                (slot as u8, data)
            })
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
        let mut mappings = Vec::<ExtentMapping>::new();
        for &(slot, _) in chunks {
            if let Some(last) = mappings.last_mut() {
                if u32::from(last.address.slot) + last.cluster_len == u32::from(slot) {
                    last.cluster_len += 1;
                    last.physical_len += 1;
                    continue;
                }
            }
            mappings.push(ExtentMapping::raw(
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

    fn compressed_large_row(&mut self, file: u64, force: bool) -> Result<CompressedRowStep> {
        let has_claims = self.large_stream_rows.values().any(|&owner| owner == file);
        let force = force || has_claims;
        if (!has_claims && !self.compression_stream(file)?) || self.row_write_pressure() {
            return Ok(CompressedRowStep::Idle);
        }
        let eligible = self.placement_members();
        let row = self
            .free_large_rows(&eligible, Some(file))
            .find(|(slab, row)| {
                !has_claims
                    || self.large_stream_rows.contains_key(&RowKey {
                        slab_id: slab.slab_id,
                        stripe_idx: *row,
                    })
            })
            .map(|(slab, row)| (slab.clone(), row));
        let width = match &row {
            Some((slab, _)) => slab.row_clusters(self.config.raid_mode),
            None => self.allocator()?.new_row_clusters(),
        };
        let stream = self.streams.get(file).unwrap();
        let available = stream.bytes.len();
        let width_bytes = width * CLUSTER_SIZE;
        if width == 0
            || available <= width_bytes && force && !has_claims
            || available < width_bytes && !has_claims
        {
            return Ok(CompressedRowStep::Idle);
        }
        let first_cu = stream
            .offset
            .max(stream.source_offset)
            .div_ceil(CU_BYTES as u64)
            * CU_BYTES as u64;
        let prefix = (first_cu - stream.offset) as usize;
        self.schedule_compression(file, force)?;
        let compress_charge = compress_ram_bytes(CU_BYTES, self.compression);
        self.evict_cu_cache_for_background(compress_charge)?;
        let stream = self.streams.get(file).unwrap();
        let mut packed = Vec::new();
        let mut used = 0;
        let mut logical = 0;
        let mut sealed = prefix != 0;
        if prefix == 0 {
            for start in (stream.offset..stream.end()).step_by(CU_BYTES) {
                let Some(actual_len) = stream.cu_len(start, force) else {
                    break;
                };
                let Some(prepared) = stream.prepared_cus.get(&start) else {
                    break;
                };
                let slots = prepared
                    .encoded
                    .as_ref()
                    .map_or(actual_len.div_ceil(CLUSTER_SIZE), |(meta, _)| {
                        meta.physical_len as usize
                    });
                if used + slots > width {
                    sealed = true;
                    break;
                }
                packed.push((start, used as u8));
                used += slots;
                logical += actual_len;
                if used == width || logical.div_ceil(CLUSTER_SIZE) >= 4 * width {
                    sealed = true;
                    break;
                }
                if actual_len < CU_BYTES {
                    break;
                }
            }
        }
        let next = (file, stream.offset + logical as u64);
        let pending = self
            .compress_jobs
            .get(&next)
            .is_some_and(|entry| entry.matches_stream(stream, next.1));
        let pressure = self.background_ram_available()? < compress_charge;
        if !sealed && pending {
            if force || pressure || available >= 4 * width_bytes {
                return Ok(CompressedRowStep::Wait(
                    self.ram_budget.lock_ledger().generation,
                ));
            }
            return Ok(CompressedRowStep::Idle);
        }
        if !sealed && !force && !pressure && available < 4 * width_bytes {
            return Ok(CompressedRowStep::Idle);
        }
        if !sealed
            && !force
            && !pressure
            && available >= 4 * width_bytes
            && logical < 4 * width_bytes
        {
            // If another worker owns the reservation, wait for it to make room.
            let ledger = self.ram_budget.lock_ledger();
            if ledger.compress_count != 0 {
                return Ok(CompressedRowStep::Wait(ledger.generation));
            }
        }
        let Some((slab, row)) = row else {
            return Ok(CompressedRowStep::Create);
        };
        let start = stream.offset;
        let modified = stream.last_write_ns;
        // Budget the row's full physical images before handing bytes to the WB scheduler.
        let row_charge = (slab.members.len() * STRIPE_SIZE) as u64;
        if self.wb_enabled() {
            self.evict_cu_cache_for_background(row_charge)?;
        }
        if self.wb_enabled() && self.background_ram_available()? < row_charge {
            if has_claims {
                return Ok(CompressedRowStep::Wait(
                    self.ram_budget.lock_ledger().generation,
                ));
            }
            return Ok(CompressedRowStep::Idle);
        }
        let compressed = logical.div_ceil(CLUSTER_SIZE) > width;
        let consumed = if compressed {
            logical
        } else if prefix != 0 {
            prefix.min(width_bytes).min(available)
        } else {
            width_bytes.min(available)
        };
        let stream = self.streams.get(file).unwrap();
        let prepared = if compressed {
            let mut publish = Publish::default();
            let mut chunks = Vec::with_capacity(used);
            for (cu_start, slot) in packed {
                let prepared = &stream.prepared_cus[&cu_start];
                if let Some((meta, bytes)) = &prepared.encoded {
                    publish.mappings.push(ExtentMapping {
                        file_id: file,
                        logical_cluster: cu_start / CLUSTER,
                        address: Address {
                            slab: slab.slab_id,
                            row,
                            slot,
                        },
                        cluster_len: meta.cluster_len,
                        physical_len: meta.physical_len,
                        codec: meta.codec,
                        compressed_bytes: meta.compressed_bytes,
                    });
                    chunks.extend(
                        bytes
                            .chunks_exact(CLUSTER_SIZE)
                            .enumerate()
                            .map(|(i, bytes)| (slot + i as u8, bytes.to_vec())),
                    );
                } else {
                    let offset = (cu_start - start) as usize;
                    for (index, data) in
                        Self::full_row_chunks(&stream.bytes[offset..offset + prepared.actual_len])
                    {
                        publish.mappings.push(ExtentMapping::raw(
                            file,
                            cu_start / CLUSTER + u64::from(index),
                            Address {
                                slab: slab.slab_id,
                                row,
                                slot: slot + index,
                            },
                            1,
                        ));
                        chunks.push((slot + index, data));
                    }
                }
            }
            let (kind, writes) =
                self.prepare_row(&slab, row, &chunks, true, RedoKind::FullStripe)?;
            (slab.slab_id, row, kind, writes, publish)
        } else {
            let chunks = Self::full_row_chunks(&stream.bytes[..consumed]);
            self.prepare_full_row(file, &slab, row, start, &chunks, modified)?
        };
        let mut prepared = prepared;
        let end = start + consumed as u64;
        prepared.4.clear_stage.clear();
        prepared.4.clear_stage_max_seq.clear();
        prepared.4.clear_range(
            file,
            start / CLUSTER,
            end.div_ceil(CLUSTER),
            self.stage.generation(),
        );
        prepared.4.extend = Some((file, end, modified));
        self.commit_full_rows(vec![prepared])?;
        if compressed {
            self.streams.adopt_cus(file, (start..end).step_by(CU_BYTES));
        }
        self.cancel_compress_jobs_before(file, end);
        self.streams.consume(file, consumed);
        self.large_stream_rows.remove(&RowKey {
            slab_id: slab.slab_id,
            stripe_idx: row,
        });
        if self.streams.get(file).unwrap().bytes.is_empty() {
            self.large_stream_rows.retain(|_, &mut owner| owner != file);
        }
        self.ram_budget.notify_all();
        Ok(CompressedRowStep::Published)
    }

    // Returns true when the stream needs a new large slab to make progress.
    fn full_rows(&mut self, file: u64) -> Result<bool> {
        if self.compression_stream(file)? {
            #[cfg(test)]
            if BENCH_DISABLE_MULTI_ROW_DRAIN.load(Ordering::Relaxed) {
                return Ok(matches!(
                    self.compressed_large_row(file, false)?,
                    CompressedRowStep::Create
                ));
            }
            let limit = if self.wb_enabled() {
                WB_ADMISSION_ROWS
            } else {
                FLUSH_BATCH_ROWS
            };
            for _ in 0..limit {
                if self.row_write_pressure() {
                    break;
                }
                match self.compressed_large_row(file, false)? {
                    CompressedRowStep::Published => {}
                    CompressedRowStep::Create => return Ok(true),
                    CompressedRowStep::Idle | CompressedRowStep::Wait(_) => break,
                }
            }
            return Ok(false);
        }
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
            let mut wb_reserved = 0;
            while rows.len() < if wb { room } else { FLUSH_BATCH_ROWS.min(room) } {
                let next = self
                    .free_large_rows(&eligible, None)
                    .find(|&(slab, row)| !reserved.contains(&(slab.slab_id, row)))
                    .map(|(slab, row)| (slab.clone(), row));
                let Some((slab, row)) = next else {
                    if !rows.is_empty() {
                        break;
                    }
                    if self.has_placeable_quarantined_row(SlabKind::Large, &eligible) {
                        self.sync_meta_wal_and_release_quarantine()?;
                        if self.free_large_rows(&eligible, None).next().is_some() {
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
                let row_charge = (slab.members.len() * STRIPE_SIZE) as u64;
                if wb {
                    self.evict_cu_cache_for_background(wb_reserved + row_charge)?;
                    if self.background_ram_available()? < wb_reserved + row_charge {
                        break;
                    }
                    wb_reserved += row_charge;
                }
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
        if self.compression != CompressionCodec::None
            && !skip_compression_for_path(Path::new(&self.require_file(file)?.name))
            && !self
                .streams
                .get(file)
                .is_some_and(|stream| stream.skip_compression)
            && !(offset == 0 && skip_compression_for_magic(data))
        {
            return self.buffer_existing_large_rows(file, offset, data, requested, contiguous);
        }
        let wb = self.wb_enabled();
        let prefix_len = self
            .streams
            .get(file)
            .filter(|_| contiguous)
            .map_or(0, |s| s.bytes.len());
        self.evict_cu_cache_for_background(prefix_len as u64 + STRIPE_SIZE as u64)?;
        let mut budget = self
            .background_ram_available_without_cache()?
            .saturating_sub(prefix_len as u64);
        let stream = self.streams.get(file);
        if self
            .background_ram_available()?
            .saturating_sub(prefix_len as u64)
            < STRIPE_SIZE as u64
        {
            return Ok(None);
        }
        let prefix = stream
            .filter(|_| contiguous)
            .map_or_else(Vec::new, |s| s.bytes.clone());
        let preserve_mtime = stream.is_some_and(|s| contiguous && s.preserve_mtime);
        let start = offset - prefix.len() as u64;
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
        // Plan coverage for the entire request before limiting the submission to one window.
        let room = if wb {
            WB_ADMISSION_ROWS
        } else {
            MAX_UNFLUSHED_ROWS - self.unflushed_rows.max(self.inflight_rows.len())
        };
        let eligible = self.placement_members();
        let mut free = self.free_large_rows(&eligible, None).peekable();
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
            let row_charge = (slab.members.len() * STRIPE_SIZE) as u64;
            if row_charge > budget || width > prefix.len() + data.len() - position {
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
        let mut admitted = planned.len().min(room);
        if wb {
            admitted = planned[..admitted]
                .iter()
                .take_while(|(slab, ..)| {
                    let charge = (slab.members.len() * STRIPE_SIZE) as u64;
                    if charge > budget {
                        return false;
                    }
                    budget -= charge;
                    true
                })
                .count();
        }
        let mut consumed = 0;
        for batch in planned[..admitted].chunks(batch_rows) {
            let row_bytes_needed = batch
                .iter()
                .map(|(slab, ..)| (slab.members.len() * STRIPE_SIZE) as u64)
                .sum::<u64>();
            self.evict_cu_cache_for_background(prefix_len as u64 + row_bytes_needed)?;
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

    fn buffer_existing_large_rows(
        &mut self,
        file: u64,
        offset: u64,
        data: &[u8],
        requested: Vec<Range<u64>>,
        contiguous: bool,
    ) -> Result<Option<usize>> {
        let stream = self.streams.get(file).filter(|_| contiguous);
        let prefix = stream.map_or(0, |stream| stream.bytes.len());
        let start = offset - prefix as u64;
        let source_start = stream.map_or(start, |stream| stream.source_offset.max(start));
        let first_cu = source_start.div_ceil(CU_BYTES as u64) * CU_BYTES as u64;
        let row_headroom = ((K_MAX + 1) * STRIPE_SIZE) as u64;
        self.evict_cu_cache_for_background(row_headroom + data.len() as u64)?;
        let budget = self
            .background_ram_available()?
            .saturating_sub(row_headroom) as usize;
        let limit = data.len().min(budget) + prefix;
        let eligible = self.placement_members();
        let mut covered = 0;
        let mut claimed = Vec::new();
        for (slab, row) in self.free_large_rows(&eligible, Some(file)).take(4) {
            let width = slab.row_clusters(self.config.raid_mode) * CLUSTER_SIZE;
            let raw_prefix = first_cu.saturating_sub(start + covered as u64) as usize;
            let len = if raw_prefix == 0 {
                width
            } else {
                raw_prefix.min(width)
            };
            if covered + len > limit {
                break;
            }
            covered += len;
            claimed.push(RowKey {
                slab_id: slab.slab_id,
                stripe_idx: row,
            });
        }
        if covered <= prefix {
            return Ok(None);
        }
        let end = start + covered as u64;
        let tail = requested
            .into_iter()
            .filter_map(|range| {
                let tail = range.start.max(end / CLUSTER)..range.end;
                (!tail.is_empty()).then_some(tail)
            })
            .collect::<Vec<_>>();
        if !tail.is_empty() {
            self.ensure_write_space(Some(file), None, &tail)?;
        }
        if contiguous {
            self.cancel_tail_compress_jobs(file);
        } else {
            self.spill_stream(file)?;
        }
        let accepted = covered - prefix;
        self.streams
            .append(file, offset, &data[..accepted], now_ns());
        self.large_stream_rows
            .extend(claimed.into_iter().map(|key| (key, file)));
        self.schedule_compression(file, false)?;
        Ok(Some(accepted))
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
             AND ((codec=0 AND max(logical_cluster,?3,logical_cluster+?5-slab_slot_start)
               < min(logical_cluster+cluster_len,?4,logical_cluster+?6-slab_slot_start))
               OR (codec<>0 AND logical_cluster<?4 AND logical_cluster+cluster_len>?3
                   AND slab_slot_start<?6 AND slab_slot_start+physical_len>?5)))",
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
        if mapped {
            let size = end.max(self.require_file(file)?.size);
            for cu in self.compressed_write_extents(file, offset, end)? {
                if !Self::write_covers_cu_with_zeros(cu, offset, data, size)? {
                    requested.push(cu.logical_cluster..cu.end()?);
                }
            }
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
                        || self.large_stream_rows.values().any(|&owner| owner == file)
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
                self.evict_cu_cache_for_background(prefix as u64 + 1)?;
                if self.compression != CompressionCodec::None
                    && self.background_ram_available()? <= prefix as u64
                {
                    self.stage_bytes(file, offset, data, true, wake_quarantine)?;
                    self.consume_reservation(file, offset, data.len());
                    return Ok(WriteStep::Progress {
                        len: data.len(),
                        create_large_slab: false,
                    });
                }
                self.streams
                    .append(file, offset - prefix as u64, &vec![0; prefix], modified);
                self.streams.get_mut(file).unwrap().source_offset = offset;
            }
            while cursor < data.len() && !self.row_write_pressure() {
                let fragment_offset = offset + cursor as u64;
                let wb = self.wb_enabled();
                let compress = self.compression != CompressionCodec::None;
                if wb {
                    self.make_wb_headroom(Some(file))?;
                }
                let row_headroom = if compress || wb {
                    ((K_MAX + 1) * STRIPE_SIZE) as u64
                } else {
                    0
                };
                let max_batch = if compress {
                    (4 * K_MAX * STRIPE_SIZE)
                        .saturating_sub(
                            self.streams
                                .get(file)
                                .map_or(0, |stream| stream.bytes.len()),
                        )
                        .max(CLUSTER_SIZE)
                } else if wb {
                    let row_clusters = self
                        .free_large_rows(&self.placement_members(), Some(file))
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
                let needed = (data.len() - cursor).min(max_batch) as u64;
                self.evict_cu_cache_for_background(row_headroom + needed)?;
                let budget = self
                    .background_ram_available()?
                    .saturating_sub(row_headroom);
                let len = (needed as usize).min(budget as usize);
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
                self.cancel_tail_compress_jobs(file);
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
                    && !self.compression_stream(file)?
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
                if wb || compress {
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
        ram_wait: &mut Option<u64>,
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
        let mut cow = BTreeMap::new();
        if self.has_any_compressed_extents()? {
            for &(id, logical) in clusters.keys() {
                for cu in
                    self.compressed_write_extents(id, logical * CLUSTER, (logical + 1) * CLUSTER)?
                {
                    cow.insert((id, cu.logical_cluster), cu);
                }
            }
        }
        for ((id, start), cu) in cow {
            let _cow_ram = match self.reserve_cow([cu])? {
                CowRam::Ready(reservation) => reservation,
                CowRam::Wait(generation) => {
                    *ram_wait = Some(generation);
                    return Ok(None);
                }
            };
            let end = cu.end()?;
            if self.wb_extents.contains_key(&id) {
                self.sync_wb_locally(Some(id))?;
            }
            let image = self.cow_cu_image(cu)?;
            let mut publish = Publish::default();
            publish.remove_ranges.push((id, start, end));
            publish.clear_range(id, start, end, self.stage.generation());
            let survivors = image
                .chunks_exact(CLUSTER_SIZE)
                .enumerate()
                .filter(|(_, data)| data.iter().any(|&byte| byte != 0))
                .map(|(index, data)| (start + index as u64, data.to_vec()))
                .collect();
            self.commit_cow_clusters(id, publish, survivors)?;
            for logical in start..end {
                clusters.remove(&(id, logical));
            }
        }
        if clusters.is_empty() {
            // Return an empty batch so the caller can continue draining beyond these CUs.
            return Ok(Some(DrainBatch {
                rows: Vec::new(),
                sparse: Vec::new(),
                consumed,
                allocation_error: None,
            }));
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
                    publish
                        .mappings
                        .push(ExtentMapping::raw(dirty.file, dirty.logical, addr, 1));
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
                Some(0) if changes.len() == data_columns * STRIPE_CLUSTERS => RowPreparation::Full,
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
                || !self.abandoned_slab_creates.is_empty()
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
                    .free_large_rows(&eligible, Some(file))
                    .next()
                    .map_or_else(Vec::new, |(slab, _)| slab.members.clone());
                Ok(Some(members))
            })?;
            if let Some(members) = wb_members {
                let scheduler = &self.inner.scheduler;
                if !scheduler.wait_for_spill_budget(&members, Duration::ZERO) {
                    if self.inner.create_healthy_large_slab_unlocked(file)? {
                        continue;
                    }
                    if !scheduler.wait_for_spill_budget(&members, WB_FLUSH_IDLE) {
                        self.with(|s| s.writable())?;
                        continue;
                    }
                }
                if !scheduler.wait_for_pacing(&members, WB_FLUSH_IDLE) {
                    self.with(|s| s.writable())?;
                    continue;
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
                if s.large_stream_rows.values().any(|&owner| owner == file) {
                    return match s.compressed_large_row(file, true)? {
                        CompressedRowStep::Wait(generation) => Ok(WriteStep::WaitRam(generation)),
                        CompressedRowStep::Published => Ok(WriteStep::Progress {
                            len: 0,
                            create_large_slab: false,
                        }),
                        CompressedRowStep::Idle if s.row_write_pressure() => {
                            Ok(WriteStep::FlushQueued)
                        }
                        _ => Err(PoolError::OutOfSpace(
                            "reserved large row unavailable".into(),
                        )),
                    };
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
                let end = position
                    .checked_add(remaining.len() as u64)
                    .filter(|&end| end <= SQLITE_END)
                    .ok_or(PoolError::InvalidPath)?;
                let mut cows = s.compressed_write_extents(file, position, end)?;
                if let Some(wb) = s.wb_extents.get(&file) {
                    cows.extend(
                        wb.range(..end.div_ceil(CLUSTER))
                            .map(|(_, run)| *run)
                            .filter(|run| {
                                run.is_compressed()
                                    && run.logical_cluster + u64::from(run.cluster_len)
                                        > position / CLUSTER
                            }),
                    );
                }
                cows.retain(|run| {
                    let start = run.logical_cluster;
                    let stop = start + u64::from(run.cluster_len);
                    start <= position / CLUSTER
                        && position / CLUSTER < stop
                        && position % CLUSTER != 0
                        || start <= end / CLUSTER && end / CLUSTER < stop && end % CLUSTER != 0
                });
                let _cow_ram = match s.reserve_cow(cows)? {
                    CowRam::Ready(reservation) => reservation,
                    CowRam::Wait(generation) => return Ok(WriteStep::WaitRam(generation)),
                };
                if s.compression_stream(file)? {
                    match s.compressed_large_row(file, false)? {
                        CompressedRowStep::Wait(generation) => {
                            return Ok(WriteStep::WaitRam(generation))
                        }
                        CompressedRowStep::Create => {
                            return Ok(WriteStep::Progress {
                                len: 0,
                                create_large_slab: true,
                            })
                        }
                        CompressedRowStep::Published | CompressedRowStep::Idle => {}
                    }
                }
                let step = s.write(file, position, remaining, &mut wake_quarantine)?;
                if matches!(step, WriteStep::Progress { len, .. } if len != 0) {
                    s.bump_content_gen(file);
                }
                if !wake_quarantine && s.unflushed_rows >= FLUSH_BATCH_ROWS {
                    self.inner.wake_drain();
                }
                if let WriteStep::Progress {
                    len,
                    create_large_slab: false,
                } = step
                {
                    if len == remaining.len()
                        && !s.large_stream_rows.values().any(|&owner| owner == file)
                    {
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
                WriteStep::WaitRam(generation) => {
                    #[cfg(test)]
                    BENCH_WAIT_RAM.fetch_add(1, Ordering::Relaxed);
                    self.inner.ram_budget.wait_for_change(
                        generation,
                        &self.inner.io_cancel,
                        false,
                    )?
                }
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
        self.inner
            .drain_compressed_streams(Some(file), true, false)?;
        if self.with(|s| {
            Ok(s.cache_mode == CacheMode::WriteBack
                && !s.read_only
                && s.config.max_cache_bytes != 0)
        })? {
            let mut creation = None;
            loop {
                match self
                    .with(|state| state.admit_wb_file_for_flush_step(file, creation.take()))?
                {
                    WbSmallStep::Create => creation = Some(self.inner.create_small_slab_unlocked()),
                    WbSmallStep::Done(raw) => {
                        if raw {
                            self.inner
                                .drain_locked(Some(file), "wb_small_raw_fallback")?;
                        }
                        break;
                    }
                }
            }
            return self.with(|s| s.sync_wb_locally(Some(file)));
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

#[cfg(test)]
pub(super) mod cow_tests {
    use super::*;
    use crate::{config::CompressionCodec, v6::compression::encode_cu};

    const CU: usize = 16 * CLUSTER_SIZE;

    pub(in crate::v6::pool) struct CowFixture {
        dir: tempfile::TempDir,
        members: Vec<SlabMember>,
    }

    impl CowFixture {
        pub(in crate::v6::pool) fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("usb");
            fs::create_dir(&root).unwrap();
            let members = vec![SlabMember {
                location: MemberRoot {
                    member_id: 0,
                    label: "test".into(),
                    root,
                },
                hub_id: None,
            }];
            Self { dir, members }
        }

        pub(in crate::v6::pool) fn init(&self) -> V6Pool {
            let pool = V6Pool::init_registered(
                self.members.clone(),
                &self.dir.path().join("meta"),
                V6PoolConfig {
                    raid_mode: RaidMode::Raid0,
                    member_quota_bytes: Some(4 * SLAB_DISK_BYTES),
                    ..V6PoolConfig::default()
                },
                *uuid::Uuid::new_v4().as_bytes(),
                CacheMode::WriteThrough,
                crate::DEFAULT_RAM_CACHE_BYTES,
                0,
            )
            .unwrap();
            pool.stop_workers();
            pool
        }

        fn open(&self) -> Result<V6Pool> {
            V6Pool::open(
                self.members.clone(),
                &self.dir.path().join("meta"),
                V6OpenOptions::default(),
            )
        }

        fn redo_len(&self) -> u64 {
            fs::metadata(self.dir.path().join("meta").join(REDO_FILE))
                .unwrap()
                .len()
        }
    }

    pub(in crate::v6::pool) fn seed_cu(pool: &V6Pool, file: u64, start: u64, data: &[u8]) {
        seed_cu_with_slots(pool, file, start, data, 1);
    }

    pub(in crate::v6::pool) fn seed_cu_with_slots(
        pool: &V6Pool,
        file: u64,
        start: u64,
        data: &[u8],
        slots: u32,
    ) {
        seed_cu_with_codec(pool, file, start, data, slots, CompressionCodec::Lz4);
    }

    fn seed_cu_with_codec(
        pool: &V6Pool,
        file: u64,
        start: u64,
        data: &[u8],
        slots: u32,
        codec: CompressionCodec,
    ) {
        let (meta, stored) = encode_cu(codec, data).unwrap().unwrap();
        pool.with(|state| {
            let mut allocator = state.allocator()?;
            let slot = match allocator.allocate_clusters(SlabKind::Small, slots as usize) {
                Ok(slot) => slot,
                Err(PoolError::OutOfSpace(_)) => {
                    state.create_slab(&mut allocator, SlabKind::Small)?;
                    allocator.allocate_clusters(SlabKind::Small, slots as usize)?
                }
                Err(error) => return Err(error),
            };
            let address = Address {
                slab: slot.slab_id,
                row: slot.stripe_idx,
                slot: slot.cluster_mask.trailing_zeros() as u8,
            };
            assert_eq!(meta.physical_len, slots);
            let slab = state.slab(address.slab)?;
            let changes = stored
                .chunks_exact(CLUSTER_SIZE)
                .enumerate()
                .map(|(index, data)| (address.slot + index as u8, data.to_vec()))
                .collect::<Vec<_>>();
            let (kind, writes) = state.prepare_row_with(
                &slab,
                address.row,
                &changes,
                crate::v6::degraded::RowPreparation::Read,
                RedoKind::Rmw,
            )?;
            let mut publish = Publish::default();
            publish.mappings.push(ExtentMapping {
                file_id: file,
                logical_cluster: start,
                address,
                cluster_len: meta.cluster_len,
                physical_len: meta.physical_len,
                codec: meta.codec,
                compressed_bytes: meta.compressed_bytes,
            });
            publish.extend = Some((file, start * CLUSTER + data.len() as u64, now_ns()));
            state.commit_row(address.slab, address.row, kind, writes, publish)
        })
        .unwrap();
    }

    fn read_file(pool: &V6Pool, file: u64) -> Vec<u8> {
        let mut data = vec![0; pool.stat_id(file).unwrap().size as usize];
        assert_eq!(pool.read_at(file, 0, &mut data).unwrap(), data.len());
        data
    }

    #[test]
    fn w4_four_codecs_reopen_and_reduce_large_rows() {
        let mut baseline = 0;
        for codec in [
            CompressionCodec::None,
            CompressionCodec::Lz4,
            CompressionCodec::ZstdFast,
            CompressionCodec::Zstd,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let members: Vec<_> = (0..3)
                .map(|id| {
                    let root = dir.path().join(format!("member-{id}"));
                    fs::create_dir(&root).unwrap();
                    SlabMember {
                        location: MemberRoot {
                            member_id: id,
                            label: id.to_string(),
                            root,
                        },
                        hub_id: None,
                    }
                })
                .collect();
            let path = dir.path().join("metadata");
            let roots: Vec<_> = members
                .iter()
                .map(|member| member.location.root.clone())
                .collect();
            crate::PoolEngine::init(
                &roots,
                crate::PoolInitOptions {
                    meta_dir: Some(path.clone()),
                    raid_mode: RaidMode::Raid0,
                    compression: codec,
                    cache_mode: CacheMode::WriteBack,
                    ram_cache_bytes: 32 * MIB,
                    ..Default::default()
                },
            )
            .unwrap();
            let pool = V6Pool::open(members.clone(), &path, V6OpenOptions::default()).unwrap();
            let file = pool.create_file("data", 0).unwrap().id;
            let data: Vec<_> = (0..24 * CU).map(|index| (1 + index / CU) as u8).collect();
            assert_eq!(pool.write_at(file, 0, &data).unwrap(), data.len());
            pool.flush_all().unwrap();
            pool.with(|state| {
                let conn = state.db.connection();
                let large: u64 = conn.query_row(
                    "SELECT count(*) FROM stripe_alloc JOIN slabs USING(slab_id)
                     WHERE slabs.kind=0 AND live_clusters>0",
                    [],
                    |row| row.get(0),
                )?;
                let runs = meta_db::extents(conn, file)?;
                assert!(state
                    .slabs()?
                    .iter()
                    .any(|slab| slab.kind == SlabKind::Large && slab.members.len() == 3));
                if codec == CompressionCodec::None {
                    baseline = large;
                } else {
                    assert!(
                        large < baseline && large != 0,
                        "codec {codec:?}, {large}/{baseline}"
                    );
                    assert!(runs
                        .iter()
                        .any(|run| run.is_compressed() && run.physical_len == 1));
                }
                Ok(())
            })
            .unwrap();
            pool.shutdown(false).unwrap();
            let pool = V6Pool::open(members, &path, V6OpenOptions::default()).unwrap();
            pool.with(|state| {
                assert_eq!(state.compression, codec);
                Ok(())
            })
            .unwrap();
            assert_eq!(read_file(&pool, file), data);
            assert!(pool.verify_logical_extents().unwrap().is_empty());
        }
    }

    #[test]
    fn w4_non_aligned_stream_starts_compressing_at_cluster_sixteen() {
        let fixture = CowFixture::new();
        let pool = V6Pool::init_registered(
            fixture.members.clone(),
            &fixture.dir.path().join("meta"),
            V6PoolConfig {
                raid_mode: RaidMode::Raid0,
                compression: CompressionCodec::Lz4,
                ..Default::default()
            },
            *uuid::Uuid::new_v4().as_bytes(),
            CacheMode::WriteBack,
            16 * MIB,
            0,
        )
        .unwrap();
        let file = pool.create_file("misaligned", 0).unwrap().id;
        let start = 4096;
        let data = vec![42; 5 * CU - start];
        assert_eq!(
            pool.write_at(file, start as u64, &data).unwrap(),
            data.len()
        );
        pool.flush_all().unwrap();
        pool.with(|state| {
            let runs = meta_db::extents(state.db.connection(), file)?;
            assert_eq!(
                runs.iter()
                    .find(|run| run.is_compressed())
                    .map(|run| run.logical_cluster),
                Some(16)
            );
            Ok(())
        })
        .unwrap();
        let mut expected = vec![0; start];
        expected.extend(data);
        assert_eq!(read_file(&pool, file), expected);
    }

    #[test]
    fn w4_existing_large_rows_compress_when_no_small_slab_fits() {
        let fixture = CowFixture::new();
        let pool = V6Pool::init_registered(
            fixture.members.clone(),
            &fixture.dir.path().join("meta"),
            V6PoolConfig {
                raid_mode: RaidMode::Raid0,
                compression: CompressionCodec::Lz4,
                member_quota_bytes: Some(SLAB_DISK_BYTES),
                ..Default::default()
            },
            *uuid::Uuid::new_v4().as_bytes(),
            CacheMode::WriteBack,
            16 * MIB,
            0,
        )
        .unwrap();
        pool.with(|state| {
            let mut allocator = state.allocator()?;
            state.create_slab(&mut allocator, SlabKind::Large)?;
            Ok(())
        })
        .unwrap();
        let file = pool.create_file("large-only", 0).unwrap().id;
        let bytes = vec![31; 4 * CU];
        assert_eq!(pool.write_at(file, 0, &bytes).unwrap(), bytes.len());
        pool.flush_all().unwrap();
        pool.with(|state| {
            assert!(state.large_stream_rows.is_empty());
            let runs = meta_db::extents(state.db.connection(), file)?;
            assert_eq!(runs.len(), 4);
            assert!(runs
                .iter()
                .all(|run| run.is_compressed() && run.physical_len == 1));
            Ok(())
        })
        .unwrap();
        assert!(read_file(&pool, file) == bytes);
    }

    fn register_test_compress_job(
        state: &mut State,
        file: u64,
        logical_start: u64,
    ) -> CompressToken {
        let stream = state.streams.get(file).unwrap();
        state.next_compress_job += 1;
        let token = CompressToken {
            job_id: state.next_compress_job,
            file,
            logical_start,
            actual_len: stream.cu_len(logical_start, true).unwrap(),
            eof_offset: stream.end(),
            content_gen: stream.content_gen,
            stream_gen: stream.stream_gen,
            file_incarnation: state.require_file(file).unwrap().created_ns,
            pool_format_gen: state.pool_format_gen,
            codec: state.compression,
            cancelled: Arc::default(),
        };
        state.compress_jobs.insert(
            (file, logical_start),
            CompressJobEntry {
                job_id: token.job_id,
                cancelled: Arc::clone(&token.cancelled),
                content_gen: token.content_gen,
                stream_gen: token.stream_gen,
                actual_len: token.actual_len,
            },
        );
        token
    }

    #[test]
    fn p2_t8_full_jobs_survive_append_reopen_and_earlier_consume() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("data", 0).unwrap().id;
        let (full, tail) = pool
            .with(|state| {
                state.compression = CompressionCodec::Lz4;
                let len = 2 * CU + 2 * CLUSTER_SIZE;
                state.streams.append(file, 0, &vec![9; len], 0);
                let full = register_test_compress_job(state, file, CU as u64);
                let tail = register_test_compress_job(state, file, (2 * CU) as u64);
                let tail_key = (file, tail.logical_start);
                let full_key = (file, full.logical_start);
                assert!(state.accepts_compress_job(&tail, &state.compress_jobs[&tail_key]));
                state.cancel_tail_compress_jobs(file);
                state
                    .streams
                    .append(file, len as u64, &[9; CLUSTER_SIZE], 0);
                assert!(state.accepts_compress_job(&full, &state.compress_jobs[&full_key]));
                assert!(tail.cancelled.load(Ordering::Acquire));
                assert!(state.remove_compress_job(tail_key, tail.job_id).is_none());
                let tail = register_test_compress_job(state, file, tail.logical_start);
                assert!(state.streams.close(file, Instant::now()));
                Ok((full, tail))
            })
            .unwrap();
        assert_eq!(pool.stat_path_opened("data").unwrap().id, file);
        pool.with(|state| {
            let key = (file, full.logical_start);
            assert!(tail.cancelled.load(Ordering::Acquire));
            assert!(state.accepts_compress_job(&full, &state.compress_jobs[&key]));
            state.cancel_compress_jobs_before(file, CU as u64);
            state.streams.consume(file, CU);
            assert!(state.accepts_compress_job(&full, &state.compress_jobs[&key]));
            state.streams.consume(file, CLUSTER_SIZE);
            assert!(!state.accepts_compress_job(&full, &state.compress_jobs[&key]));
            state.cancel_compress_jobs_before(file, (CU + CLUSTER_SIZE) as u64);
            assert!(full.cancelled.load(Ordering::Acquire));
            assert!(state.remove_compress_job(key, full.job_id).is_none());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn p2_t8_full_jobs_reject_stream_replacement_and_reverse_completion() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("data", 0).unwrap().id;
        pool.with(|state| {
            state.compression = CompressionCodec::Lz4;
            let key = (file, 0);
            state.streams.append(file, 0, &vec![9; CU], 0);
            let spilled = register_test_compress_job(state, file, 0);
            state.spill_stream(file)?;
            assert!(spilled.cancelled.load(Ordering::Acquire));
            assert!(!state.compress_jobs.contains_key(&key));
            state.streams.append(file, 0, &vec![8; CU], 0);
            let old = register_test_compress_job(state, file, 0);
            assert!(old.content_gen > spilled.content_gen);
            // Isolate content identity by leaving an uncancelled stale registration.
            assert!(state.streams.forget(file).is_some());
            state.streams.append(file, 0, &vec![7; CU], 0);
            assert!(!state.accepts_compress_job(&old, &state.compress_jobs[&key]));
            let new = register_test_compress_job(state, file, 0);
            assert!(new.content_gen > old.content_gen);
            assert!(state.remove_compress_job(key, old.job_id).is_none());
            let entry = state.remove_compress_job(key, new.job_id).unwrap();
            assert!(state.accepts_compress_job(&new, &entry));
            assert!(state.remove_compress_job(key, old.job_id).is_none());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn p2_t8_full_jobs_are_cancelled_by_delete_and_format() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let deleted = pool.create_file("deleted", 0).unwrap().id;
        let formatted = pool.create_file("formatted", 0).unwrap().id;
        let (delete_job, format_job) = pool
            .with(|state| {
                state.compression = CompressionCodec::Lz4;
                state.streams.append(deleted, 0, &vec![9; CU], 0);
                state.streams.append(formatted, 0, &vec![9; CU], 0);
                Ok((
                    register_test_compress_job(state, deleted, 0),
                    register_test_compress_job(state, formatted, 0),
                ))
            })
            .unwrap();
        pool.delete_path("deleted").unwrap();
        pool.with(|state| {
            assert!(delete_job.cancelled.load(Ordering::Acquire));
            assert!(state
                .remove_compress_job((deleted, 0), delete_job.job_id)
                .is_none());
            assert!(state.accepts_compress_job(&format_job, &state.compress_jobs[&(formatted, 0)]));
            Ok(())
        })
        .unwrap();
        pool.format_contents().unwrap();
        pool.with(|state| {
            assert!(format_job.cancelled.load(Ordering::Acquire));
            assert!(state
                .remove_compress_job((formatted, 0), format_job.job_id)
                .is_none());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn w4_job_tokens_reject_late_completions_and_format_reuse() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("file", 0).unwrap().id;
        let token = pool
            .with(|state| {
                state.compression = CompressionCodec::Lz4;
                state
                    .streams
                    .append(file, 0, &vec![0x61; 4 * CLUSTER_SIZE], 0);
                state.streams.close(file, Instant::now());
                let stream = state.streams.get(file).unwrap();
                let token = CompressToken {
                    job_id: 1,
                    file,
                    logical_start: 0,
                    actual_len: stream.bytes.len(),
                    eof_offset: stream.end(),
                    content_gen: stream.content_gen,
                    stream_gen: stream.stream_gen,
                    file_incarnation: state.require_file(file)?.created_ns,
                    pool_format_gen: state.pool_format_gen,
                    codec: state.compression,
                    cancelled: Arc::default(),
                };
                let old = CompressJobEntry {
                    job_id: 1,
                    content_gen: token.content_gen,
                    stream_gen: token.stream_gen,
                    actual_len: token.actual_len,
                    cancelled: Arc::clone(&token.cancelled),
                };
                assert!(state.accepts_compress_job(&token, &old));
                state.compress_jobs.insert((file, 0), old);
                state.cancel_compress_jobs(Some(file));
                assert!(state.streams.reopen(file).is_some());
                state
                    .streams
                    .append(file, token.eof_offset, &[0x62; 2048], 0);
                let new = CompressJobEntry {
                    job_id: 2,
                    content_gen: token.content_gen,
                    stream_gen: state.streams.get(file).unwrap().stream_gen,
                    actual_len: token.actual_len + 2048,
                    cancelled: Arc::default(),
                };
                state.compress_jobs.insert((file, 0), new);
                assert!(state.remove_compress_job((file, 0), 1).is_none());
                assert_eq!(state.compress_jobs[&(file, 0)].job_id, 2);
                Ok(token)
            })
            .unwrap();
        pool.format_contents().unwrap();
        // Force ID reuse so the test isolates the format generation from the file ID counter.
        pool.with(|state| {
            state.commit(|tx| {
                tx.execute("UPDATE pool_state SET next_file_id=?1 WHERE id=1", [file])?;
                Ok(())
            })
        })
        .unwrap();
        let reused = pool.create_file("file", 0).unwrap().id;
        assert_eq!(reused, file);
        pool.with(|state| {
            state
                .streams
                .append(reused, 0, &vec![0x61; token.actual_len], 0);
            let mut token = token;
            token.content_gen = state.streams.get(file).unwrap().content_gen;
            token.stream_gen = state.streams.get(file).unwrap().stream_gen;
            token.file_incarnation = state.require_file(file)?.created_ns;
            token.cancelled = Arc::default();
            let old = CompressJobEntry {
                job_id: 1,
                content_gen: token.content_gen,
                stream_gen: token.stream_gen,
                actual_len: token.actual_len,
                cancelled: Arc::default(),
            };
            assert!(!state.accepts_compress_job(&token, &old));
            token.pool_format_gen = state.pool_format_gen;
            assert!(state.accepts_compress_job(&token, &old));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn w4_budget_wait_releases_state_and_wakes_on_cancel() {
        use std::sync::mpsc;
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("data", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![9; CU]);
        let reservation = pool
            .with(|state| {
                state.ram_cache_bytes = 16 * MIB;
                let mut ledger = state.ram_budget.lock_ledger();
                let bytes = state.read_ram_available(&ledger)?;
                ledger.read += bytes;
                drop(ledger);
                Ok(RamReservationGuard {
                    budget: Arc::clone(&state.ram_budget),
                    work: RamWork::Read,
                    bytes,
                    active: true,
                })
            })
            .unwrap();
        thread::scope(|scope| {
            let (done, rx) = mpsc::channel();
            let read = done.clone();
            let pool = &pool;
            scope.spawn(move || {
                read.send(pool.read_at(file, 0, &mut [0])).unwrap();
            });
            scope.spawn(move || {
                done.send(pool.zero_range(file, 1, 2).map(|()| 0)).unwrap();
            });
            assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
            assert!(pool.inner.state.try_lock().is_ok());
            pool.shutdown(true).unwrap();
            for _ in 0..2 {
                assert!(matches!(
                    rx.recv_timeout(Duration::from_secs(2)).unwrap(),
                    Err(PoolError::NotWritable)
                ));
            }
        });
        drop(reservation);
    }

    #[test]
    fn w4_dense_overlay_and_sixteen_fifteen_slot_cus_fit_the_ram_budget() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("dense-overlay", 0).unwrap().id;
        let mut raw = vec![0; CU];
        let mut seed = 17u32;
        for byte in &mut raw[..14 * CLUSTER_SIZE + 512] {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            *byte = (seed >> 16) as u8;
        }
        for cu in 0..16 {
            seed_cu_with_slots(&pool, file, cu * 16, &raw, 15);
        }
        let mut expected = raw.repeat(16);
        let backlog: Vec<_> = (0..44)
            .map(|stripe_idx| RowKey {
                slab_id: u32::MAX,
                stripe_idx,
            })
            .collect();
        pool.with(|state| {
            state.ram_cache_bytes = 16 * MIB;
            let sequence = state.next_tx()?;
            let mut dirty = Vec::new();
            for logical in 0..256 {
                if logical % 16 != 15 {
                    dirty.push((logical, vec![3; CLUSTER_SIZE]));
                    let start = logical as usize * CLUSTER_SIZE;
                    expected[start..start + CLUSTER_SIZE].fill(3);
                }
            }
            state.stage.stage_write(file, sequence, &dirty)?;
            state
                .scheduler
                .set_budgets(16 * MIB, state.config.max_cache_bytes);
            for &key in &backlog {
                assert!(state.scheduler.enqueue_piece(
                    0,
                    PendingPiece {
                        key,
                        epoch: 1,
                        cluster_mask: u16::MAX,
                        row_crcs: [0; STRIPE_CLUSTERS],
                        storage: PieceStorage::Ram(Arc::new(vec![3; STRIPE_SIZE])),
                        durable: false,
                    },
                    1
                )?);
            }
            assert_eq!(state.scheduler.ram_usage(), 11 * MIB);
            Ok(())
        })
        .unwrap();
        let budget_pool = &pool;
        super::super::read::READ_CHUNK_DONE.with(|hook| {
            // The chunk has transferred its read reservation to the cache.
            let budget = Arc::clone(&budget_pool.inner);
            hook.replace(Some(Box::new(move || {
                budget
                    .with(|state| {
                        let ledger = state.ram_budget.lock_ledger();
                        assert_eq!(ledger.read, 0);
                        assert!(state.cu_cache.bytes() != 0);
                        assert!(
                            state.ram_base()
                                + state.codec_context_bytes()
                                + ledger.read
                                + ledger.compress
                                <= 16 * MIB
                        );
                        Ok(())
                    })
                    .unwrap();
            })));
        });
        assert_eq!(read_file(&pool, file), expected);
        pool.with(|state| {
            for key in backlog {
                state.scheduler.cancel_row(key)?;
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn w4_read_shortens_after_truncate_or_rename_replacement_between_chunks() {
        use std::sync::mpsc;
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let bytes = vec![0x11; 4 * MIB as usize + 1];
        for replace in [false, true] {
            let path = if replace { "replaced" } else { "truncated" };
            let file = pool.create_file(path, 0).unwrap().id;
            pool.write_at(file, 0, &bytes).unwrap();
            pool.flush_all().unwrap();
            thread::scope(|scope| {
                let (first, ready) = mpsc::channel();
                let (resume, changed) = mpsc::channel();
                let reader = scope.spawn(|| {
                    super::super::read::READ_CHUNK_DONE.with(|hook| {
                        hook.replace(Some(Box::new(move || {
                            first.send(()).unwrap();
                            changed.recv().unwrap();
                        })));
                    });
                    let mut output = vec![0; bytes.len()];
                    let count = pool.read_at(file, 0, &mut output).unwrap();
                    assert_eq!(output[..count], bytes[..count]);
                    count
                });
                ready.recv_timeout(Duration::from_secs(5)).unwrap();
                if replace {
                    pool.create_file("new", 0).unwrap();
                    pool.rename("new", path, true).unwrap();
                } else {
                    pool.set_file_size(file, 11).unwrap();
                }
                resume.send(()).unwrap();
                assert_eq!(reader.join().unwrap(), 8 * CU);
            });
        }
    }

    #[test]
    fn w4_unpublished_wb_cu_is_read_as_logical_clusters() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("pending", 0).unwrap().id;
        let data: Vec<_> = (0..CU).map(|i| 1 + (i / CLUSTER_SIZE) as u8).collect();
        let (meta, encoded) = encode_cu(CompressionCodec::Lz4, &data).unwrap().unwrap();
        pool.with(|state| {
            state.cache_mode = CacheMode::WriteBack;
            let mut allocator = state.allocator()?;
            let address = state.allocate_small(&mut allocator, true)?;
            let slab = state.slab(address.slab)?;
            let (kind, writes) = state.prepare_row_with(
                &slab,
                address.row,
                &[(address.slot, encoded)],
                crate::v6::degraded::RowPreparation::FreshZero,
                RedoKind::Rmw,
            )?;
            let publish = Publish {
                mappings: vec![ExtentMapping {
                    file_id: file,
                    logical_cluster: 0,
                    address,
                    cluster_len: meta.cluster_len,
                    physical_len: meta.physical_len,
                    codec: meta.codec,
                    compressed_bytes: meta.compressed_bytes,
                }],
                extend: Some((file, CU as u64, now_ns())),
                ..Default::default()
            };
            state.queue_wb_rows(vec![(address.slab, address.row, kind, writes, publish)])?;
            assert!(meta_db::extents(state.db.connection(), file)?.is_empty());
            assert_eq!(state.locate_wb(file, 7), Some(address));
            assert_eq!(
                state.cluster(file, 7)?,
                &data[7 * CLUSTER_SIZE..8 * CLUSTER_SIZE]
            );
            Ok(())
        })
        .unwrap();
        assert!(
            read_file(&pool, file) == data,
            "public read must decode the unpublished frame"
        );
    }

    #[test]
    fn w4_compaction_moves_cu_and_tracks_space_changes_and_lost_eof() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("data", 0).unwrap().id;
        let expected = vec![7; 2 * CU];
        seed_cu(&pool, file, 0, &expected[..CU]);
        seed_cu(&pool, file, 16, &expected[CU..]);
        pool.with(|state| {
            let generation = state.space_reclaim_gen;
            let runs = meta_db::extents(state.db.connection(), file)?;
            let slab = runs[0].slab_id;
            assert!(runs
                .iter()
                .all(|run| run.slab_id == slab && run.physical_len == 1));
            assert_eq!(state.compact_small_batch(slab, 100)?, (0, false));
            assert_eq!(state.compaction_failed_slabs.get(&slab), Some(&generation));
            state.commit(|_| Ok(()))?;
            assert_eq!(state.space_reclaim_gen, generation);
            let mut allocator = state.allocator()?;
            state.create_slab(&mut allocator, SlabKind::Small)?;
            assert!(state.space_reclaim_gen > generation);
            assert_eq!(state.compact_small_batch(slab, 100)?, (1, false));
            let conn = state.db.connection();
            let moved = meta_db::extents(conn, file)?;
            for (old, new) in runs.iter().zip(&moved) {
                assert_ne!(old.slab_id, new.slab_id);
                assert_eq!(old.frame_meta(), new.frame_meta());
            }
            let first = Address::from_run(moved[0], 0);
            let second = Address::from_run(moved[1], 16);
            assert_eq!((first.slab, first.row), (second.slab, second.row));
            state.commit(|tx| update_size(tx, file, (2 * CU) as u64, None))?;
            state.commit(|tx| {
                tx.execute(
                    "UPDATE nodes SET size=?1 WHERE file_id=?2",
                    params![2 * CU - 7, file],
                )?;
                Ok(())
            })?;
            let conn = state.db.connection();
            let mask = (1u128 << first.slot) | (1u128 << second.slot);
            assert_eq!(
                meta_db::stripe_mask(conn, first.slab, first.row)?,
                Some(mask)
            );
            assert_eq!(space::DbStats::cached(conn)?, space::DbStats::oracle(conn)?);
            let lost = state.row_lost_ranges(first.slab, first.row, mask)?;
            assert_eq!(lost.len(), 1);
            assert_eq!(
                (lost[0].file_id, lost[0].offset, lost[0].len),
                (file, 0, (2 * CU - 7) as u64)
            );
            state.clear_lookup_caches();
            Ok(())
        })
        .unwrap();
        assert_eq!(read_file(&pool, file), &expected[..expected.len() - 7]);
    }

    #[test]
    fn cow_zero_byte_boundaries_and_dirty_overlay() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        for (index, (start, end)) in [(1, CU - 1), (4096, CU)].into_iter().enumerate() {
            let file = pool.create_file(&format!("/f{index}"), 0).unwrap().id;
            seed_cu(&pool, file, 0, &vec![9; CU]);
            pool.with(|state| {
                let seq = state.next_tx()?;
                state
                    .stage
                    .stage_write(file, seq, &[(1, vec![7; CLUSTER_SIZE])])
            })
            .unwrap();
            pool.zero_range(file, start as u64, end as u64).unwrap();
            let mut expected = vec![9; CU];
            expected[start..end].fill(0);
            assert_eq!(read_file(&pool, file), expected);
            pool.with(|state| {
                assert!(!state.stage.has_file(file));
                assert_eq!(state.db_pending_batch_count()?, 0);
                Ok(())
            })
            .unwrap();
        }
        let file = pool.create_file("/empty-survivors", 0).unwrap().id;
        let mut data = vec![0; CU];
        data[1..CU - 1].fill(3);
        seed_cu(&pool, file, 0, &data);
        pool.with(|state| {
            state.db.connection().execute_batch(
                "CREATE TEMP TRIGGER no_batch BEFORE INSERT ON v6_pending_batch
                 BEGIN SELECT RAISE(ABORT, 'zero writes must not create a batch'); END;",
            )?;
            Ok(())
        })
        .unwrap();
        pool.zero_range(file, 1, (CU - 1) as u64).unwrap();
        assert_eq!(read_file(&pool, file), vec![0; CU]);
        assert_eq!(fixture.redo_len(), 0);
    }

    #[test]
    fn cow_replay_after_s3_preserves_exact_eof_and_staged_size_cleanup() {
        let retained = 20 * 1024;
        for shrinking in [false, true] {
            let fixture = CowFixture::new();
            let pool = fixture.init();
            let file = pool.create_file("/file", 0).unwrap().id;
            seed_cu(&pool, file, 0, &vec![9; CU]);
            pool.with(|state| {
                let seq = state.next_tx()?;
                state
                    .stage
                    .stage_write_with_size_and_clear(file, seq, &[], CU as u64, None, &[])
            })
            .unwrap();
            mirror_crash_hooks::FAULT.set(Some(mirror_crash_hooks::Fault::FullCommit));
            let result = if shrinking {
                pool.set_file_size(file, retained as u64).map(|_| ())
            } else {
                pool.zero_range(file, retained as u64, CU as u64)
            };
            mirror_crash_hooks::FAULT.set(None);
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("injected FULL commit failure"));
            assert_ne!(fixture.redo_len(), 0);
            drop(pool);
            let reopened = fixture.open().unwrap();
            let mut expected = vec![9; retained];
            if !shrinking {
                expected.resize(CU, 0);
            }
            assert_eq!(read_file(&reopened, file), expected);
            reopened
                .with(|state| {
                    assert_eq!(state.db_pending_batch_count()?, 0);
                    if shrinking {
                        assert!(state.stage.staged_size(file).is_none());
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(fixture.redo_len(), 0);
        }
    }

    fn queued_raw_row(state: &mut State, file: u64, data: u8) -> Result<Address> {
        let mut allocator = state.allocator()?;
        let address = state.allocate_small(&mut allocator, true)?;
        let slab = state.slab(address.slab)?;
        let (kind, writes) = state.prepare_row_with(
            &slab,
            address.row,
            &[(address.slot, vec![data; CLUSTER_SIZE])],
            crate::v6::degraded::RowPreparation::Read,
            RedoKind::FullStripe,
        )?;
        let publish = Publish {
            mappings: vec![ExtentMapping::raw(file, 0, address, 1)],
            extend: Some((file, CLUSTER, now_ns())),
            ..Publish::default()
        };
        state.commit_full_rows(vec![(address.slab, address.row, kind, writes, publish)])?;
        Ok(address)
    }

    #[test]
    fn cow_zero_and_resize_flush_queued_wt_within_five_seconds() {
        for shrinking in [false, true] {
            let fixture = CowFixture::new();
            let pool = fixture.init();
            let file = pool.create_file("/file", 0).unwrap().id;
            pool.with(|state| {
                queued_raw_row(state, file, 23)?;
                assert!(state.unflushed_files.contains(&file));
                Ok(())
            })
            .unwrap();
            let (send, receive) = std::sync::mpsc::channel();
            let worker = thread::spawn(move || {
                let result = if shrinking {
                    pool.set_file_size(file, 20).map(|_| ())
                } else {
                    pool.zero_range(file, 20, CLUSTER)
                };
                send.send((pool, result)).unwrap();
            });
            let (pool, result) = receive.recv_timeout(Duration::from_secs(5)).unwrap();
            worker.join().unwrap();
            result.unwrap();
            let mut expected = vec![23; 20];
            if !shrinking {
                expected.resize(CLUSTER_SIZE, 0);
            }
            assert_eq!(read_file(&pool, file), expected);
        }
    }

    fn seed_pending_batch(state: &mut State, tx_seqs: &[u64], status: u8) -> Result<()> {
        state.db.commit_full(state.tx_seq, |tx| {
            tx.execute(
                "INSERT INTO v6_pending_batch VALUES (?1,?2,?3,?4,?1)",
                params![
                    tx_seqs[0],
                    status,
                    serde_json::to_string(tx_seqs)?,
                    serde_json::to_string(&Publish::default())?,
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn cow_aborting_batch_truncates_after_committed_normal_redo_and_survives_reopen() {
        for truncated_before_reopen in [false, true] {
            let fixture = CowFixture::new();
            let pool = fixture.init();
            let file = pool.create_file("/normal", 0).unwrap().id;
            pool.with(|state| {
                let address = queued_raw_row(state, file, 11)?;
                let normal = state
                    .redo
                    .replay_pending(state.pool_id, state.generation)?
                    .pop()
                    .unwrap();
                state.flush_pending_usb_batch()?;
                let mut replay = normal.clone();
                let slab = state.slab(address.slab)?;
                replay.member_writes = state
                    .prepare_row_with(
                        &slab,
                        address.row,
                        &[(address.slot, vec![22; CLUSTER_SIZE])],
                        crate::v6::degraded::RowPreparation::Read,
                        RedoKind::FullStripe,
                    )?
                    .1;
                let batch_seq = state.alloc_seq()?;
                let missing_seq = state.alloc_seq()?;
                seed_pending_batch(
                    state,
                    &[batch_seq, missing_seq],
                    u8::from(truncated_before_reopen),
                )?;
                let batch = RedoRecord {
                    flags: REDO_FLAG_BATCH_MEMBER,
                    tx_seq: batch_seq,
                    stripe_idx: address.row + 1,
                    member_writes: Vec::new(),
                    ..normal
                };
                state.redo.append_batch_and_sync(&[&replay, &batch])?;
                assert!(!state.truncate_redo_if_idle()?);
                if truncated_before_reopen {
                    state.replay_committed_row(&replay)?;
                    assert!(state.truncate_redo_for_aborting_batch()?);
                    assert_eq!(state.db_pending_batch_count()?, 1);
                } else {
                    assert!(!state.truncate_redo_for_aborting_batch()?);
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(fixture.redo_len() == 0, truncated_before_reopen);
            drop(pool);
            let reopened = fixture.open().unwrap();
            assert_eq!(fixture.redo_len(), 0);
            assert_eq!(read_file(&reopened, file), vec![22; CLUSTER_SIZE]);
            assert_eq!(
                reopened
                    .with(|state| state.db_pending_batch_count())
                    .unwrap(),
                0
            );
        }
    }

    #[test]
    fn cow_replay_rejects_a_gap_or_duplicate_in_the_batch() {
        for duplicate in [false, true] {
            let fixture = CowFixture::new();
            let pool = fixture.init();
            pool.with(|state| {
                let a = state.alloc_seq()?;
                let b = state.alloc_seq()?;
                let c = state.alloc_seq()?;
                seed_pending_batch(state, &[a, b, c], 0)?;
                let first = RedoRecord {
                    kind: RedoKind::Rmw,
                    flags: REDO_FLAG_BATCH_MEMBER,
                    tx_seq: a,
                    pool_id: state.pool_id,
                    pool_gen: state.generation,
                    slab_id: 1,
                    stripe_idx: 0,
                    member_writes: Vec::new(),
                };
                let last = RedoRecord {
                    tx_seq: if duplicate { a } else { c },
                    ..first.clone()
                };
                state.redo.append_batch_and_sync(&[&first, &last])
            })
            .unwrap();
            drop(pool);
            assert!(
                matches!(fixture.open(), Err(PoolError::PoolFaulted(message))
                             if message.contains("transaction sequence"))
            );
            assert_ne!(fixture.redo_len(), 0);
        }
    }

    #[test]
    fn cow_write_at_partial_zero_keeps_old_mapping_until_drain() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("/file", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![5; CU]);
        assert_eq!(
            pool.write_at(file, CLUSTER, &vec![0; CLUSTER_SIZE])
                .unwrap(),
            CLUSTER_SIZE
        );
        pool.with(|state| {
            assert!(meta_db::extents(state.db.connection(), file)?[0].is_compressed());
            assert_eq!(
                state.stage.read_staged_cluster(file, 1)?,
                Some(vec![0; CLUSTER_SIZE])
            );
            Ok(())
        })
        .unwrap();
        pool.drain_all().unwrap();
        let mut expected = vec![5; CU];
        expected[CLUSTER_SIZE..2 * CLUSTER_SIZE].fill(0);
        assert_eq!(read_file(&pool, file), expected);
    }

    #[test]
    fn decoder_ram_stays_reserved_after_last_zstd_file_is_deleted() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("/zstd", 0).unwrap().id;
        let raw = vec![23; CU];
        seed_cu_with_codec(&pool, file, 0, &raw, 1, CompressionCodec::Zstd);
        pool.shutdown(false).unwrap();

        let pool = fixture.open().unwrap();
        let (meta, stored, budget, bytes) = pool
            .with(|state| {
                assert_eq!(state.compression, CompressionCodec::None);
                assert!(state.decoder_reserved);
                let run = meta_db::extents(state.db.connection(), file)?[0];
                Ok((
                    run.frame_meta().unwrap(),
                    state.read_cu_slots(run)?,
                    Arc::clone(&state.ram_budget),
                    state.codec_context_bytes(),
                ))
            })
            .unwrap();
        let start = std::sync::Barrier::new(3);
        thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..8 {
                        assert_eq!(
                            decode_cu_pooled(&budget.zstd_decoders, meta, &stored).unwrap(),
                            raw
                        );
                    }
                });
            }
            start.wait();
            pool.delete_path("/zstd").unwrap();
            pool.with(|state| {
                assert!(!state.has_any_compressed_extents()?);
                assert!(state.decoder_reserved);
                assert!(bytes > 0);
                assert_eq!(state.codec_context_bytes(), bytes);
                Ok(())
            })
            .unwrap();
        });
        assert_eq!(budget.zstd_decoders.active_slots(), 0);
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn write_space_bounds_avoid_exact_scan_until_capacity_boundary() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("/compressed", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![7; CU]);
        let fresh = pool.create_file("/fresh", 0).unwrap().id;
        pool.with(|state| {
            let timings = Arc::new(Timings::default());
            state.timings = Some(Arc::clone(&timings));
            state.ensure_write_space(Some(fresh), None, &[0..1])?;
            state.ensure_write_space(Some(file), None, &[0..1])?;
            let exact_scans = || {
                timings
                    .snapshot()
                    .iter()
                    .filter(|row| row.operation == "v6.space.pending_write_bytes")
                    .map(|row| row.count)
                    .sum::<u64>()
            };
            assert_eq!(exact_scans(), 0);

            // Repeated overlapping reservations inflate the bound, while
            // exact accounting charges the existing CU just once.
            let overlapping = vec![0..1; 4096];
            assert!(
                (overlapping.len() as u64) * CU as u64 > state.small_writable_cached(u64::MAX)?
            );
            state.ensure_write_space(Some(file), None, &overlapping)?;
            assert_eq!(exact_scans(), 1);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn cow_space_accounts_only_requested_cus_once_and_notices_unpublished_wb() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("/file", 0).unwrap().id;
        pool.with(|state| {
            assert!(!state.has_any_compressed_extents()?);
            let record = RedoRecord {
                kind: RedoKind::Rmw,
                flags: 0,
                tx_seq: state.next_tx()?,
                pool_id: state.pool_id,
                pool_gen: state.generation,
                slab_id: 1,
                stripe_idx: 0,
                member_writes: Vec::new(),
            };
            let key = RowKey {
                slab_id: 1,
                stripe_idx: 0,
            };
            let mapping = ExtentMapping {
                file_id: file,
                logical_cluster: 0,
                address: Address {
                    slab: 1,
                    row: 0,
                    slot: 0,
                },
                cluster_len: 16,
                physical_len: 1,
                codec: 1,
                compressed_bytes: 120,
            };
            state
                .wb_extents
                .entry(file)
                .or_default()
                .insert(0, mapping.to_extent_run());
            state.wb_rows.insert(
                key,
                WbRow {
                    tx_seq: record.tx_seq,
                    epoch: 1,
                    files: BTreeSet::from([file]),
                    members: vec![0],
                    usb_durable: BTreeSet::new(),
                    required: 1,
                    prepared: Some(PreparedRow {
                        record,
                        publish: Publish {
                            mappings: vec![mapping],
                            ..Publish::default()
                        },
                        missing: BTreeSet::new(),
                        mirror: false,
                    }),
                },
            );
            assert!(state.has_any_compressed_extents()?);
            assert_eq!(
                state.pending_write_bytes(None, Some((Some(file), &[1..2])))?,
                16 * CLUSTER
            );
            state.wb_rows.remove(&key);
            state.wb_extents.remove(&file);
            assert!(!state.has_any_compressed_extents()?);
            Ok(())
        })
        .unwrap();
        seed_cu(&pool, file, 0, &vec![5; CU]);
        seed_cu(&pool, file, 32, &vec![8; CU]);
        pool.with(|state| {
            assert!(meta_db::extents_overlapping(state.db.connection(), file, 16, 17)?.is_empty());
            assert_eq!(
                state.pending_write_bytes(None, Some((Some(file), &[17..18, 48..49])))?,
                2 * CLUSTER
            );
            let seq = state.next_tx()?;
            state
                .stage
                .stage_write(file, seq, &[(1, vec![0; CLUSTER_SIZE])])?;
            for id in [1, 2] {
                state.reservations.lock().unwrap().insert(
                    id,
                    SpaceReservation {
                        file: Some(file),
                        ranges: vec![3..4],
                    },
                );
            }
            assert_eq!(
                state.pending_write_bytes(None, Some((Some(file), &[8..9])))?,
                16 * CLUSTER
            );
            Ok(())
        })
        .unwrap();
    }

    fn warm(pool: &V6Pool, file: u64, offset: u64, value: u8) {
        let mut out = [0; 1];
        assert_eq!(pool.read_at(file, offset, &mut out).unwrap(), 1);
        assert_eq!(out, [value]);
    }

    fn cache_bytes(pool: &V6Pool) -> u64 {
        pool.with(|state| Ok(state.cu_cache.bytes())).unwrap()
    }

    // P2-T2 remaining invalidation coverage (plan §4.1 #2): publish/coW and
    // WB registration paths that the read.rs matrix covered only indirectly
    // (finish_cancel_wb_file/compact_small_batch). Here the public WT drain
    // (commit_publication) and queue_wb_rows registration are driven so the
    // warmed CU must be gone immediately after each event.
    #[test]
    fn p2_t2_cow_and_wb_registration_invalidate_cached_cu() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("cowfile", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![1; CU]);
        warm(&pool, file, 0, 1);
        assert_eq!(cache_bytes(&pool), CU as u64);
        // Partial overwrite of the compressed CU forces COW + publication.
        pool.write_at(file, 0, &vec![2; CLUSTER_SIZE]).unwrap();
        assert_eq!(cache_bytes(&pool), 0, "COW publication must invalidate");
        warm(&pool, file, 0, 2);
        // WB registration: reuse the warm cache, then register a WB intent.
        let expected = cache_bytes(&pool);
        assert!(expected > 0);
        pool.with(|state| {
            // Drive the real WB registration path: prepare a fresh row whose
            // publish carries this file's mapping, then queue it. The
            // queue_wb_rows tail invalidates the file's cached CUs
            // (writeback.rs:572-580); inserting wb_extents by hand would
            // bypass that contract, which is exactly what this test guards.
            let run = meta_db::extents_overlapping(state.db.connection(), file, 0, 1)?.into_iter().next().unwrap();
            let mut allocator = state.allocator()?;
            let slot = match allocator.allocate_clusters(SlabKind::Small, 1) {
                Ok(slot) => slot,
                Err(PoolError::OutOfSpace(_)) => {
                    state.create_slab(&mut allocator, SlabKind::Small)?;
                    allocator.allocate_clusters(SlabKind::Small, 1)?
                }
                Err(error) => return Err(error),
            };
            let slab = state.slab(slot.slab_id)?;
            let chunks = vec![(slot.cluster_mask.trailing_zeros() as u8, vec![9; CLUSTER_SIZE])];
            let (kind, writes) = state.prepare_row(&slab, slot.stripe_idx, &chunks, true, RedoKind::FullStripe)?;
            let mut publish = Publish::default();
            publish.mappings.push(ExtentMapping {
                file_id: file,
                logical_cluster: 0,
                address: Address { slab: slot.slab_id, row: slot.stripe_idx, slot: slot.cluster_mask.trailing_zeros() as u8 },
                cluster_len: run.cluster_len,
                physical_len: run.physical_len,
                codec: run.codec,
                compressed_bytes: run.compressed_bytes,
            });
            state.queue_wb_rows(vec![(slot.slab_id, slot.stripe_idx, kind, writes, publish)])?;
            assert_eq!(state.cu_cache.bytes(), 0, "WB registration must invalidate");
            Ok(())
        }).unwrap();
    }

    // P2-T9 SQL-count contract (plan §4.1 #9): the O(1) fast path taken by
    // write_space_bounds_avoid_exact_scan_until_capacity_boundary must also
    // issue zero overlapping-extent SQL queries, for both a brand-new
    // extent-free file and an existing compressed file.
    #[test]
    fn p2_t9_fast_space_path_issues_zero_overlap_sql() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("/compressed", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![7; CU]);
        let fresh = pool.create_file("/fresh", 0).unwrap().id;
        pool.with(|state| {
            // Fresh extent-free file: no SQL at all inside ensure_write_space.
            let _ = meta_db::bench_reset_overlap_counts();
            state.ensure_write_space(Some(fresh), None, &[0..1])?;
            let (fresh_q, _) = meta_db::bench_reset_overlap_counts();
            assert_eq!(fresh_q, 0, "fresh file fast path must not query SQL");
            // Existing compressed file under the same ample-space condition:
            // the pending_write_bytes scan is skipped, so no overlap query.
            state.ensure_write_space(Some(file), None, &[0..1])?;
            let (file_q, _) = meta_db::bench_reset_overlap_counts();
            assert_eq!(file_q, 0, "compressed file fast path must not query SQL");
            Ok(())
        }).unwrap();
    }

}
