//! Cluster and file reads, including degraded and mirror recovery.

use super::super::compression::decode_cu_pooled;
use super::{snapshot::snapshot_file_path, *};
use crate::v6::degraded::MemberReadError;

type ReadVersion = (u64, i64, u64, u64);

struct ReadCu {
    run: ExtentRun,
    key: CuCacheKey,
    expected_mapping_gen: u64,
    stored: Vec<u8>,
    overlays: Vec<(u64, usize, Vec<u8>)>,
    targets: Vec<u64>,
}

enum ReadChunk {
    End,
    Wait(u64),
    Ready {
        len: usize,
        cus: Vec<ReadCu>,
        reservation: Option<RamReservationGuard>,
    },
}

struct DecodedCu {
    key: CuCacheKey,
    expected_mapping_gen: u64,
    raw: Box<[u8]>,
}

struct ClearCacheGuard<'a> {
    cache: &'a mut CuReadCache,
    active: bool,
}

impl ClearCacheGuard<'_> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for ClearCacheGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.cache.clear();
        }
    }
}

#[cfg(test)]
thread_local! {
    static FINISH_DECODE_PANIC: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    static BEFORE_FINISH_DECODE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    pub(super) static READ_CHUNK_DONE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
}

#[cfg(test)]
pub(super) fn inject_finish_decode_panic(point: u8) {
    FINISH_DECODE_PANIC.with(|hook| {
        if hook.get() == point {
            hook.set(0);
            panic!("read decode transfer panic at point {point}");
        }
    });
}

fn copy_overlay(output: &mut [u8], offset: u64, start: u64, bytes: &[u8]) {
    let lo = start.max(offset);
    let hi = (start + bytes.len() as u64).min(offset + output.len() as u64);
    if lo < hi {
        output[(lo - offset) as usize..(hi - offset) as usize]
            .copy_from_slice(&bytes[(lo - start) as usize..(hi - start) as usize]);
    }
}

impl CuCacheKey {
    fn for_run(version: ReadVersion, run: ExtentRun) -> Self {
        Self {
            pool_format_gen: version.0,
            file_id: run.file_id,
            file_incarnation: version.1,
            file_content_gen: version.2,
            logical_cluster: run.logical_cluster,
            cluster_len: run.cluster_len,
            slab_id: run.slab_id,
            slab_slot_start: run.slab_slot_start,
            physical_len: run.physical_len,
            codec: run.codec,
            compressed_bytes: run.compressed_bytes,
        }
    }
}

fn copy_cluster(output: &mut [u8], offset: u64, logical: u64, bytes: &[u8]) {
    let start = logical * CLUSTER;
    let from = start.max(offset);
    let end = (start + CLUSTER).min(offset + output.len() as u64);
    output[(from - offset) as usize..(end - offset) as usize]
        .copy_from_slice(&bytes[(from - start) as usize..(end - start) as usize]);
}

pub(super) fn row_lost_ranges(
    conn: &rusqlite::Connection,
    slab: u32,
    row: u8,
    mask: u128,
) -> Result<Vec<crate::LostRange>> {
    let start = u32::from(row) * SLOTS_PER_ROW;
    let end = start + SLOTS_PER_ROW;
    let (physical, codec) = if meta_db::has_extent_columns(conn)? {
        ("physical_len", "codec")
    } else {
        ("cluster_len", "0")
    };
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT file_id,logical_cluster,cluster_len,slab_slot_start,size,{physical},{codec}
             FROM file_extents JOIN nodes USING (file_id)
             WHERE slab_id=?1 AND slab_slot_start<?3 AND slab_slot_start+{physical}>?2"
    ))?;
    let mut rows = stmt.query(params![slab, start, end])?;
    let mut ranges = Vec::new();
    while let Some(run) = rows.next()? {
        let file_id = run.get(0)?;
        let logical: u64 = run.get(1)?;
        let count: u32 = run.get(2)?;
        let slot: u32 = run.get(3)?;
        let size: u64 = run.get(4)?;
        let physical_len: u32 = run.get(5)?;
        let codec: u8 = run.get(6)?;
        for physical in slot.max(start)..(slot + physical_len).min(end) {
            if mask & (1 << (physical - start)) == 0 {
                continue;
            }
            if codec != 0 {
                ranges.push((
                    file_id,
                    logical * CLUSTER,
                    ((logical + u64::from(count)) * CLUSTER).min(size),
                ));
                break;
            }
            let offset = (logical + u64::from(physical - slot)) * CLUSTER;
            ranges.push((file_id, offset, (offset + CLUSTER).min(size)));
        }
    }
    lost_range_union(conn, ranges)
}

fn lost_range_union(
    conn: &rusqlite::Connection,
    mut ranges: Vec<(u64, u64, u64)>,
) -> Result<Vec<crate::LostRange>> {
    ranges.sort_unstable();
    let mut result: Vec<crate::LostRange> = Vec::new();
    for (file_id, offset, end) in ranges {
        if offset >= end {
            continue;
        }
        if let Some(last) = result
            .last_mut()
            .filter(|range| range.file_id == file_id && offset <= range.offset + range.len)
        {
            last.len = last.len.max(end - last.offset);
        } else {
            result.push(crate::LostRange {
                file_id,
                path: snapshot_file_path(conn, file_id)?,
                offset,
                len: end - offset,
                kind: crate::LostRangeKind::Missing,
            });
        }
    }
    Ok(result)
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

    #[cfg(test)]
    pub(super) fn locate(&self, file: u64, logical: u64) -> Result<Option<Address>> {
        Ok(self
            .locate_run(file, logical)?
            .map(|run| Address::from_run(run, logical)))
    }

    fn locate_run(&self, file: u64, logical: u64) -> Result<Option<ExtentRun>> {
        if let Some(run) = self.locate_wb_run(file, logical) {
            return Ok(Some(run));
        }
        if self.extent_free_files.contains(&file) {
            return Ok(None);
        }
        let columns = self.db.extent_columns();
        let result = self
            .db
            .connection()
            .query_row(
                &format!(
                    "SELECT {columns} FROM file_extents
             WHERE file_id=?1 AND logical_cluster<=?2 ORDER BY logical_cluster DESC LIMIT 1"
                ),
                params![file, logical],
                |r| ExtentRun::from_row(file, r),
            )
            .optional()?;
        Ok(result.filter(|run| logical - run.logical_cluster < u64::from(run.cluster_len)))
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
        } else if let Some(run) = self.locate_run(file, logical)? {
            if let Some(meta) = run.frame_meta() {
                let _reservation = match self.reserve_cow([run])? {
                    CowRam::Ready(reservation) => reservation,
                    CowRam::Wait(_) => return Err(PoolError::Busy),
                };
                let stored = self.read_cu_slots(run)?;
                let raw = decode_cu_pooled(&self.ram_budget.zstd_decoders, meta, &stored)?;
                let from = (logical - run.logical_cluster) as usize * CLUSTER_SIZE;
                raw[from..from + CLUSTER_SIZE].to_vec()
            } else {
                self.read_address(Address::from_run(run, logical))?
            }
        } else {
            vec![0; CLUSTER_SIZE]
        };
        if let Some((offset, buffered)) = buffered {
            data[offset..offset + buffered.len()].copy_from_slice(&buffered);
        }
        Ok(data)
    }

    pub(super) fn read_cu_slots(&mut self, run: ExtentRun) -> Result<Vec<u8>> {
        let base = Address::from_run(run, run.logical_cluster);
        let slab = self.slab(base.slab)?;
        meta_db::validate_extent(&run, slab.row_clusters(self.config.raid_mode) as u32)?;
        let mut stored = Vec::with_capacity(run.physical_len as usize * CLUSTER_SIZE);
        for slot in base.slot..base.slot + run.physical_len as u8 {
            stored.extend(self.read_address(Address { slot, ..base })?);
        }
        Ok(stored)
    }

    pub(super) fn stream_overlap(&self, file: u64, logical: u64) -> Option<(usize, &[u8])> {
        let stream = self.streams.get(file)?;
        let start = logical * CLUSTER;
        let from = start.max(stream.offset);
        let end = (start + CLUSTER).min(stream.offset + stream.bytes.len() as u64);
        (from < end).then(|| {
            (
                (from - start) as usize,
                &stream.bytes[(from - stream.offset) as usize..(end - stream.offset) as usize],
            )
        })
    }

    fn read_chunk(
        &mut self,
        file: u64,
        offset: u64,
        output: &mut [u8],
        version: &mut Option<ReadVersion>,
    ) -> Result<ReadChunk> {
        if self.pending || self.fatal_fault {
            return Err(PoolError::PoolFaulted("pool cannot service a read".into()));
        }
        let entry = match self.require_file(file) {
            Ok(entry) => entry,
            Err(PoolError::NotFound) if version.is_some() => return Ok(ReadChunk::End),
            Err(error) => return Err(error),
        };
        let current = (
            self.pool_format_gen,
            entry.created_ns,
            self.file_content_gen.get(&file).copied().unwrap_or(0),
            entry.size,
        );
        if version.is_some_and(|previous| previous != current) {
            return Ok(ReadChunk::End);
        }
        let cu_bytes = CU_BYTES as u64;
        let start_cu = offset / cu_bytes;
        let request_end = offset + entry.size.saturating_sub(offset).min(output.len() as u64);
        let end = request_end.min((start_cu + 8) * cu_bytes);
        if end == offset {
            return Ok(ReadChunk::End);
        }
        let raw_len = (end - offset) as usize;
        let targets: Vec<_> = if (self.extent_free_files.contains(&file)
            && !self.wb_extents.contains_key(&file))
            || !self.has_any_compressed_extents()?
        {
            Vec::new()
        } else {
            let runs = meta_db::extents_overlapping(
                self.db.connection(),
                file,
                offset / CLUSTER,
                end.div_ceil(CLUSTER),
            )?;
            (offset / CLUSTER..end.div_ceil(CLUSTER))
                .map(|logical| {
                    self.locate_wb_run(file, logical).or_else(|| {
                        let index = runs.partition_point(|run| run.logical_cluster <= logical);
                        let run = runs.get(index.checked_sub(1)?)?;
                        (logical - run.logical_cluster < u64::from(run.cluster_len)).then_some(*run)
                    })
                })
                .collect()
        };
        if targets.iter().flatten().all(|run| !run.is_compressed()) {
            let len = self.read(file, offset, &mut output[..raw_len])?;
            *version = Some(current);
            return Ok(ReadChunk::Ready {
                len,
                cus: Vec::new(),
                reservation: None,
            });
        }
        let first = offset / CLUSTER;
        // Plan without touching the caller's buffer or the LRU order.
        let mut hits = BTreeMap::<u64, (CuCacheKey, Vec<u64>)>::new();
        let mut misses = BTreeMap::<u64, (ExtentRun, CuCacheKey, Vec<u64>, u64)>::new();
        for (index, run) in targets.iter().enumerate() {
            let Some(run) = run.filter(ExtentRun::is_compressed) else {
                continue;
            };
            let logical = first + index as u64;
            let key = CuCacheKey::for_run(current, run);
            if self.cu_cache.peek(&key).is_some() {
                hits.entry(run.logical_cluster)
                    .or_insert_with(|| (key, Vec::new()))
                    .1
                    .push(logical);
            } else {
                let (_, _, targets, overlays) = misses
                    .entry(run.logical_cluster)
                    .or_insert_with(|| (run, key, Vec::new(), 0));
                targets.push(logical);
                if self.stage.contains_cluster(file, logical)
                    || self.stream_overlap(file, logical).is_some()
                {
                    *overlays += CLUSTER;
                }
            }
        }

        let mut chosen_end = end;
        let mut chosen_misses = Vec::new();
        let mut miss_sum = 0;
        let budget = Arc::clone(&self.ram_budget);
        if !misses.is_empty() {
            // Slot I/O uses temporary storage before appending to the CU input.
            let degraded = !self.stale.is_empty() || !self.missing_ids().is_empty();
            let scratch = if degraded { cu_bytes } else { CLUSTER };
            let ledger = budget.lock_ledger();
            let max_available = self.read_ram_available(&ledger)? + self.cu_cache.bytes();
            for (cu_start, entry) in misses {
                let cost = u64::from(entry.0.physical_len) * CLUSTER + cu_bytes + entry.3 + scratch;
                if miss_sum + cost > max_available {
                    chosen_end = chosen_end.min(cu_start * CLUSTER);
                    break;
                }
                miss_sum += cost;
                chosen_misses.push(entry);
            }
            if chosen_end <= offset {
                self.cu_cache.clear();
                let wait_gen = ledger.generation;
                drop(ledger);
                if self.is_faulted()? {
                    return Err(PoolError::PoolFaulted(
                        "read RAM budget unavailable in a faulted pool".into(),
                    ));
                }
                return Ok(ReadChunk::Wait(wait_gen));
            }
        }

        let len = (chosen_end - offset) as usize;
        let output = &mut output[..len];
        output.fill(0);
        for (cu_start, (key, logicals)) in hits {
            if cu_start * CLUSTER >= chosen_end {
                break;
            }
            let raw = self.cu_cache.get(&key).unwrap();
            for logical in logicals
                .into_iter()
                .take_while(|logical| logical * CLUSTER < chosen_end)
            {
                let index = (logical - cu_start) as usize * CLUSTER_SIZE;
                copy_cluster(output, offset, logical, &raw[index..index + CLUSTER_SIZE]);
            }
        }
        let reservation = if miss_sum != 0 {
            let mut ledger = budget.lock_ledger();
            while self.cu_cache.bytes() != 0 && self.read_ram_available(&ledger)? < miss_sum {
                self.cu_cache.pop_lru();
            }
            debug_assert!(self.read_ram_available(&ledger)? >= miss_sum);
            ledger.read += miss_sum;
            drop(ledger);
            Some(RamReservationGuard {
                budget,
                work: RamWork::Read,
                bytes: miss_sum,
                active: true,
            })
        } else {
            None
        };

        let mut cus = Vec::new();
        let mut miss_starts = HashSet::new();
        let expected_mapping_gen = self.cu_mapping_gen;
        for (run, key, mut targets, _) in chosen_misses {
            targets.retain(|logical| logical * CLUSTER < chosen_end);
            miss_starts.insert(run.logical_cluster);
            let stored = self.read_cu_slots(run)?;
            let mut overlays = Vec::new();
            for &logical in &targets {
                let staged = self.stage.read_staged_cluster(file, logical)?;
                let stream = self.stream_overlap(file, logical);
                if let Some(mut bytes) = staged {
                    if let Some((offset, stream)) = stream {
                        bytes[offset..offset + stream.len()].copy_from_slice(stream);
                    }
                    overlays.push((logical, 0, bytes));
                } else if let Some((offset, stream)) = stream {
                    overlays.push((logical, offset, stream.to_vec()));
                }
            }
            cus.push(ReadCu {
                run,
                key,
                expected_mapping_gen,
                stored,
                overlays,
                targets,
            });
        }
        for logical in first..chosen_end.div_ceil(CLUSTER) {
            let run = targets[(logical - first) as usize];
            if run.is_some_and(|run| {
                run.is_compressed() && miss_starts.contains(&run.logical_cluster)
            }) {
                continue;
            }
            let data = if let Some(staged) = self.stage.read_staged_cluster(file, logical)? {
                Some(staged)
            } else if let Some(run) = run.filter(|run| !run.is_compressed()) {
                Some(self.read_address(Address::from_run(run, logical))?)
            } else {
                None
            };
            if let Some(data) = data {
                copy_cluster(output, offset, logical, &data);
            }
            if let Some((in_cluster, stream)) = self.stream_overlap(file, logical) {
                copy_overlay(
                    output,
                    offset,
                    logical * CLUSTER + in_cluster as u64,
                    stream,
                );
            }
        }
        *version = Some(current);
        Ok(ReadChunk::Ready {
            len,
            cus,
            reservation,
        })
    }

    fn finish_read_decode(
        &mut self,
        mut decoded: Vec<DecodedCu>,
        reservation: &mut Option<RamReservationGuard>,
        io_cancel: &AtomicBool,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let cap = self.cu_cache_cap();
            decoded.retain(|cu| {
                let key = cu.key;
                !self.pending
                    && !self.fatal_fault
                    && !self.ram_budget.shutting_down.load(Ordering::Acquire)
                    && !io_cancel.load(Ordering::Acquire)
                    && cap > 0
                    && self.pool_format_gen == key.pool_format_gen
                    && self.cu_mapping_gen == cu.expected_mapping_gen
                    && self
                        .file_content_gen
                        .get(&key.file_id)
                        .copied()
                        .unwrap_or(0)
                        == key.file_content_gen
                    && self
                        .require_file(key.file_id)
                        .is_ok_and(|file| file.created_ns == key.file_incarnation)
            });

            let base = self.ram_base_without_cache() + self.codec_context_bytes();
            let target_cap = {
                let ledger = self.ram_budget.lock_ledger();
                #[cfg(test)]
                inject_finish_decode_panic(1);
                let freed = reservation
                    .as_ref()
                    .filter(|guard| guard.active)
                    .map_or(0, |guard| guard.bytes);
                let post_read = ledger.read - freed;
                cap.min(
                    self.ram_cache_bytes
                        .saturating_sub(base + post_read + ledger.compress),
                )
            };
            let mut clear_cache = ClearCacheGuard {
                cache: &mut self.cu_cache,
                active: true,
            };
            clear_cache.cache.shrink_to(target_cap);
            for DecodedCu { key, raw, .. } in decoded {
                let size = raw.len() as u64;
                if size <= target_cap && !clear_cache.cache.contains(&key) {
                    clear_cache.cache.shrink_to(target_cap - size);
                    clear_cache.cache.insert(key, raw);
                }
            }

            #[cfg(test)]
            inject_finish_decode_panic(3);
            if let Some(guard) = reservation.as_mut().filter(|guard| guard.active) {
                let mut ledger = self.ram_budget.lock_ledger();
                ledger.read -= guard.bytes;
                ledger.generation = ledger.generation.wrapping_add(1);
                guard.disarm();
                self.ram_budget.changed.notify_all();
            }
            clear_cache.disarm();
        }));
        if let Err(payload) = result {
            self.cu_cache.clear();
            self.fatal_fault = true;
            drop(reservation.take());
            self.ram_budget.notify_all();
            return Some(payload);
        }
        None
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
            let columns = self.db.extent_columns();
            let mut stmt = self.db.connection().prepare_cached(
                &format!("SELECT {columns} FROM file_extents
                 WHERE file_id=?1 AND logical_cluster>=COALESCE((
                     SELECT max(logical_cluster) FROM file_extents WHERE file_id=?1 AND logical_cluster<=?2
                 ), ?2) AND logical_cluster<?3 ORDER BY logical_cluster"),
            )?;
            let rows = stmt.query_map(params![file, first, last], |row| {
                ExtentRun::from_row(file, row)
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
        let mut version = None;
        let mut read = 0;
        while read < output.len() || version.is_none() {
            let position = offset + read as u64;
            let result = self.inner.with_file(file, |state| {
                state.read_chunk(file, position, &mut output[read..], &mut version)
            })?;
            match result {
                ReadChunk::End => break,
                ReadChunk::Wait(generation) => self.inner.ram_budget.wait_for_change(
                    generation,
                    &self.inner.io_cancel,
                    false,
                )?,
                ReadChunk::Ready {
                    len,
                    cus,
                    mut reservation,
                } => {
                    let chunk_end = position
                        .checked_add(len as u64)
                        .ok_or_else(|| invalid("invalid read bounds"))?;
                    let mut any_partial_cu = false;
                    for cu in &cus {
                        let start = cu
                            .run
                            .logical_cluster
                            .checked_mul(CLUSTER)
                            .ok_or_else(|| invalid("invalid CU start"))?;
                        let end = cu
                            .run
                            .end()?
                            .checked_mul(CLUSTER)
                            .ok_or_else(|| invalid("invalid CU end"))?;
                        if position > start
                            || chunk_end < end
                            || cu.targets.len() != cu.run.cluster_len as usize
                        {
                            any_partial_cu = true;
                            break;
                        }
                    }
                    let mut decoded = Vec::with_capacity(cus.len());
                    for cu in cus {
                        let start = cu.run.logical_cluster;
                        let raw = decode_cu_pooled(
                            &self.inner.ram_budget.zstd_decoders,
                            cu.run.frame_meta().unwrap(),
                            &cu.stored,
                        )?
                        .into_boxed_slice();
                        let out = &mut output[read..read + len];
                        for logical in cu.targets {
                            let index = (logical - start) as usize * CLUSTER_SIZE;
                            copy_cluster(out, position, logical, &raw[index..index + CLUSTER_SIZE]);
                        }
                        for (logical, in_cluster, bytes) in cu.overlays {
                            copy_overlay(
                                out,
                                position,
                                logical * CLUSTER + in_cluster as u64,
                                &bytes,
                            );
                        }
                        decoded.push(DecodedCu {
                            key: cu.key,
                            expected_mapping_gen: cu.expected_mapping_gen,
                            raw,
                        });
                    }
                    if reservation.is_some() {
                        #[cfg(test)]
                        BEFORE_FINISH_DECODE.with(|hook| {
                            if let Some(hook) = hook.take() {
                                hook();
                            }
                        });
                        let state = if any_partial_cu {
                            Some(self.inner.state.lock().unwrap())
                        } else {
                            match self.inner.state.try_lock() {
                                Ok(state) => Some(state),
                                Err(std::sync::TryLockError::WouldBlock) => None,
                                Err(std::sync::TryLockError::Poisoned(error)) => panic!("{error}"),
                            }
                        };
                        if let Some(mut state) = state {
                            let panic_payload = state.as_mut().and_then(|state| {
                                state.finish_read_decode(
                                    decoded,
                                    &mut reservation,
                                    &self.inner.io_cancel,
                                )
                            });
                            drop(state);
                            if let Some(payload) = panic_payload {
                                std::panic::resume_unwind(payload);
                            }
                        } else {
                            drop(decoded);
                            drop(reservation);
                        }
                    }
                    read += len;
                    #[cfg(test)]
                    READ_CHUNK_DONE.with(|hook| {
                        if let Some(hook) = hook.take() {
                            hook();
                        }
                    });
                }
            }
        }
        Ok(read)
    }

    /// Checks logical CRCs and frame validity independently of the physical scrub.
    pub fn verify_logical_extents(&self) -> Result<Vec<crate::LostRange>> {
        let mut after = (0, 0);
        let mut lost = Vec::new();
        loop {
            let next = self.with(|state| {
                if !meta_db::has_extent_columns(state.db.connection())? {
                    return Ok(None);
                }
                let columns = state.db.extent_columns();
                let run = state
                    .db
                    .connection()
                    .prepare_cached(&format!(
                    "SELECT {columns},file_id FROM file_extents WHERE codec<>0
                     AND (file_id,logical_cluster)>(?1,?2) ORDER BY file_id,logical_cluster LIMIT 1"
                ))?
                    .query_row(params![after.0, after.1], |row| {
                        ExtentRun::from_row(row.get(8)?, row)
                    })
                    .optional()?;
                let Some(run) = run else { return Ok(None) };
                let reservation = match state.reserve_cow([run])? {
                    CowRam::Ready(reservation) => reservation,
                    CowRam::Wait(generation) => return Ok(Some(Err(generation))),
                };
                let conn = state.db.connection();
                let size: u64 = conn.query_row(
                    "SELECT size FROM nodes WHERE file_id=?1",
                    [run.file_id],
                    |r| r.get(0),
                )?;
                let path = snapshot_file_path(conn, run.file_id)?;
                let stored = match state.read_cu_slots(run) {
                    Ok(stored) => Some(stored),
                    Err(
                        PoolError::CorruptData { .. }
                        | PoolError::MemberIo { .. }
                        | PoolError::MemberFailures { .. }
                        | PoolError::MissingMembers { .. },
                    ) => None,
                    Err(error) => return Err(error),
                };
                Ok(Some(Ok((run, size, path, stored, reservation))))
            })?;
            let Some(next) = next else { break };
            let (run, size, path, stored, _reservation) = match next {
                Ok(next) => next,
                Err(generation) => {
                    self.inner.ram_budget.wait_for_change(
                        generation,
                        &self.inner.io_cancel,
                        false,
                    )?;
                    continue;
                }
            };
            after = (run.file_id, run.logical_cluster);
            let valid = if let Some(stored) = stored {
                decode_cu_pooled(
                    &self.inner.ram_budget.zstd_decoders,
                    run.frame_meta().unwrap(),
                    &stored,
                )
                .is_ok()
            } else {
                false
            };
            let offset = run.logical_cluster * CLUSTER;
            let end = (run.end()? * CLUSTER).min(size);
            if !valid && offset < end {
                lost.push(crate::LostRange {
                    file_id: run.file_id,
                    path,
                    offset,
                    len: end - offset,
                    kind: crate::LostRangeKind::Missing,
                });
            }
        }
        Ok(lost)
    }
}

#[cfg(test)]
mod cu_cache_tests {
    use super::*;
    use crate::v6::{slab_bin_name, DATA_DIR_NAME};
    use std::io::{Seek, SeekFrom, Write};

    use super::super::write_drain::cow_tests::{seed_cu, seed_cu_with_slots, CowFixture};

    const CU: usize = CU_BYTES;
    const CU_CLUSTERS: u64 = CU as u64 / CLUSTER;

    fn warm(pool: &V6Pool, file: u64, offset: u64, value: u8) {
        let mut out = [0; 1];
        assert_eq!(pool.read_at(file, offset, &mut out).unwrap(), 1);
        assert_eq!(out, [value]);
    }

    fn cache_bytes(pool: &V6Pool) -> u64 {
        pool.with(|state| {
            let cache = &state.cu_cache;
            assert_eq!(
                cache.bytes(),
                cache
                    .entries
                    .iter()
                    .map(|(_, raw)| raw.len() as u64)
                    .sum::<u64>()
            );
            assert_eq!(
                cache.entries.len(),
                cache.by_file.values().map(HashSet::len).sum::<usize>()
            );
            assert_eq!(
                cache.entries.len(),
                cache.by_slab.values().map(HashSet::len).sum::<usize>()
            );
            for (key, _) in cache.entries.iter() {
                assert!(cache.by_file[&key.file_id].contains(key));
                assert!(cache.by_slab[&key.slab_id].contains(key));
            }
            Ok(cache.bytes())
        })
        .unwrap()
    }

    fn run_at(state: &State, file: u64, logical: u64) -> ExtentRun {
        meta_db::extents_overlapping(state.db.connection(), file, logical, logical + 1).unwrap()[0]
    }

    fn contended_read(
        pool: &V6Pool,
        file: u64,
        offset: u64,
        expected: &[u8],
        full_cu: bool,
        after_chunk: Option<Box<dyn FnOnce() + Send>>,
    ) {
        use std::{sync::mpsc, thread, time::Duration};

        thread::scope(|scope| {
            let (acquire_tx, acquire_rx) = mpsc::channel();
            let (locked_tx, locked_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel::<()>();
            let (ready_tx, ready_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();

            let holder = scope.spawn(move || {
                if acquire_rx.recv().is_ok() {
                    let _state = pool.inner.state.lock().unwrap();
                    let _ = locked_tx.send(());
                    let _ = release_rx.recv();
                }
            });
            let reader = scope.spawn(move || {
                BEFORE_FINISH_DECODE.with(|hook| {
                    hook.replace(Some(Box::new(move || {
                        acquire_tx.send(()).unwrap();
                        locked_rx.recv().unwrap();
                        ready_tx.send(()).unwrap();
                    })));
                });
                READ_CHUNK_DONE.with(|hook| {
                    hook.replace(after_chunk.map(|callback| callback as Box<dyn FnOnce()>));
                });
                let mut output = vec![0; expected.len()];
                let len = pool.read_at(file, offset, &mut output).unwrap();
                assert_eq!(len, expected.len());
                assert_eq!(output, expected);
                done_tx.send(()).unwrap();
            });

            let ready = ready_rx.recv_timeout(Duration::from_secs(2));
            let before_release = done_rx.recv_timeout(if full_cu {
                Duration::from_secs(2)
            } else {
                Duration::from_millis(30)
            });
            // Dropping the sender releases the holder even on timeout or unwind.
            drop(release_tx);
            holder.join().unwrap();
            reader.join().unwrap();
            ready.unwrap();
            if full_cu {
                before_release.unwrap();
            } else {
                assert_eq!(before_release, Err(mpsc::RecvTimeoutError::Timeout));
            }
        });
    }

    #[test]
    fn p3_t1_full_cu_returns_under_contention_without_caching() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("full", 0).unwrap().id;
        let data = vec![1; CU];
        seed_cu(&pool, file, 0, &data);
        contended_read(&pool, file, 0, &data, true, None);
        assert_eq!(pool.inner.ram_budget.lock_ledger().read, 0);
        assert_eq!(cache_bytes(&pool), 0);
    }

    #[test]
    fn p3_t2_partial_cu_waits_and_populates_cache() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("partial", 0).unwrap().id;
        let data = vec![1; CU];
        seed_cu(&pool, file, 0, &data);
        contended_read(&pool, file, 0, &data[..4 * KIB as usize], false, None);
        assert_eq!(cache_bytes(&pool), CU as u64);
        pool.with(|state| {
            let mut output = [0; 4096];
            let ReadChunk::Ready {
                len,
                cus,
                reservation,
            } = state.read_chunk(file, 0, &mut output, &mut None)?
            else {
                panic!("expected a cache hit");
            };
            assert_eq!(len, output.len());
            assert!(cus.is_empty() && reservation.is_none());
            assert_eq!(output, [1; 4096]);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn p3_t3_partial_cu_boundaries_cache_under_contention() {
        let fixture = CowFixture::new();
        let pool = Arc::new(fixture.init());
        let start = 4096;
        let first = vec![1; CU];
        let second = vec![2; CU];

        let cached = pool.create_file("next-cached", 0).unwrap().id;
        seed_cu(&pool, cached, 0, &first);
        seed_cu(&pool, cached, CU_CLUSTERS, &second);
        warm(&pool, cached, CU as u64, 2);
        let expected = [&first[start..], &second[..start]].concat();
        contended_read(&pool, cached, start as u64, &expected, false, None);
        assert_eq!(cache_bytes(&pool), 2 * CU as u64);

        let hole = pool.create_file("next-hole", 0).unwrap().id;
        seed_cu(&pool, hole, 0, &first);
        seed_cu(&pool, hole, 2 * CU_CLUSTERS, &second);
        let expected_hole = [&first[start..], &[0; 4096]].concat();
        contended_read(&pool, hole, start as u64, &expected_hole, false, None);
        assert_eq!(cache_bytes(&pool), 3 * CU as u64);

        let pressured = pool.create_file("next-pressured", 0).unwrap().id;
        seed_cu(&pool, pressured, 0, &first);
        seed_cu(&pool, pressured, CU_CLUSTERS, &second);
        pool.override_cache(None, Some(16 * MIB), None).unwrap();
        let pressure = pool
            .with(|state| {
                state.cu_cache.clear();
                let cost = |logical| {
                    CU as u64
                        + (u64::from(run_at(state, pressured, logical).physical_len) + 1) * CLUSTER
                };
                let first_cost = cost(0);
                let bytes = {
                    let mut ledger = state.ram_budget.lock_ledger();
                    let bytes = state.read_ram_available(&ledger)? - first_cost;
                    ledger.read += bytes;
                    bytes
                };
                let pressure = RamReservationGuard {
                    budget: Arc::clone(&state.ram_budget),
                    work: RamWork::Read,
                    bytes,
                    active: true,
                };
                let mut output = vec![0; CU];
                let ReadChunk::Ready {
                    len,
                    cus,
                    reservation,
                } = state.read_chunk(pressured, start as u64, &mut output, &mut None)?
                else {
                    panic!("expected CU0 to fit under RAM pressure");
                };
                assert_eq!(len, 252 * KIB as usize);
                assert_eq!(cus.len(), 1);
                assert_eq!(cus[0].run.logical_cluster, 0);
                drop(cus);
                drop(reservation);
                Ok(pressure)
            })
            .unwrap();
        let pool_for_hook = Arc::clone(&pool);
        contended_read(
            &pool,
            pressured,
            start as u64,
            &expected,
            false,
            Some(Box::new(move || {
                assert_eq!(cache_bytes(&pool_for_hook), CU as u64);
                drop(pressure);
            })),
        );
        assert_eq!(cache_bytes(&pool), 2 * CU as u64);

        let unaligned = pool.create_file("unaligned", 0).unwrap().id;
        seed_cu(&pool, unaligned, 0, &first);
        contended_read(&pool, unaligned, start as u64, &first[start..], false, None);
        assert_eq!(cache_bytes(&pool), 3 * CU as u64);

        let tail = pool.create_file("tail", 0).unwrap().id;
        let tail_data = vec![3; 3 * CLUSTER_SIZE];
        seed_cu(&pool, tail, 0, &tail_data);
        contended_read(&pool, tail, 0, &tail_data[..33 * KIB as usize], false, None);
        assert_eq!(cache_bytes(&pool), (3 * CU + tail_data.len()) as u64);
    }

    #[test]
    fn p2_t1_mixed_unaligned_read_and_overlays_leave_cached_image_intact() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("mixed", 0).unwrap().id;
        pool.write_at(file, CU as u64, &vec![2; CU]).unwrap();
        pool.flush_all().unwrap();
        seed_cu(&pool, file, 0, &vec![1; CU]);
        seed_cu(&pool, file, 3 * CU_CLUSTERS, &vec![4; CU]);
        warm(&pool, file, 0, 1);
        pool.with(|state| {
            assert!(!run_at(state, file, CU_CLUSTERS).is_compressed());
            for logical in [1, 3 * CU_CLUSTERS] {
                state
                    .stage
                    .stage_write(file, state.tx_seq, &[(logical, vec![7; CLUSTER_SIZE])])?;
            }
            state.streams.forget(file);
            state
                .streams
                .append(file, CLUSTER + 211, &[9; 913], now_ns());
            Ok(())
        })
        .unwrap();
        let mut expected = [vec![1; CU], vec![2; CU], vec![0; CU], vec![4; CU]].concat();
        expected[CLUSTER_SIZE..2 * CLUSTER_SIZE].fill(7);
        expected[CLUSTER_SIZE + 211..CLUSTER_SIZE + 1124].fill(9);
        expected[3 * CU..3 * CU + CLUSTER_SIZE].fill(7);
        let start = 4096;
        let end = expected.len() - 4096;
        let mut out = vec![0xcc; end - start];
        assert_eq!(
            pool.read_at(file, start as u64, &mut out).unwrap(),
            out.len()
        );
        assert_eq!(out, expected[start..end]);
        assert_eq!(cache_bytes(&pool), 2 * CU as u64);

        let before = pool.io_flight_snapshot().events;
        let mut out = vec![0; 2 * CU];
        assert_eq!(
            pool.read_at(file, 2 * CU as u64, &mut out).unwrap(),
            out.len()
        );
        assert_eq!(out, expected[2 * CU..]);
        let mut hot = vec![0; CU];
        assert_eq!(pool.read_at(file, 0, &mut hot).unwrap(), CU);
        assert_eq!(hot, expected[..CU]);
        assert_eq!(pool.io_flight_snapshot().events, before);
        pool.with(|state| {
            for (key, raw) in state.cu_cache.entries.iter() {
                let value = if key.logical_cluster == 0 { 1 } else { 4 };
                assert!(raw.iter().all(|&byte| byte == value));
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn p2_t2_namespace_changes_invalidate_and_format_reuses_file_id() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        for event in [
            "write",
            "stage-zero",
            "zero",
            "resize",
            "incarnation",
            "delete",
            "replace",
            "format",
        ] {
            let file = pool.create_file(event, 0).unwrap();
            seed_cu(&pool, file.id, 0, &vec![1; CU]);
            warm(&pool, file.id, 0, 1);
            let generation = pool.with(|state| Ok(state.cu_mapping_gen)).unwrap();
            match event {
                "write" => {
                    pool.write_at(file.id, 7, &[9]).unwrap();
                }
                "stage-zero" => {
                    pool.write_at(file.id, 0, &vec![0; CU]).unwrap();
                }
                "zero" => pool.zero_range(file.id, 0, CU as u64).unwrap(),
                "resize" => {
                    pool.set_file_size(file.id, 0).unwrap();
                }
                "incarnation" => {
                    pool.set_file_times_and_attrs(
                        file.id,
                        None,
                        Some(file.created_ns + 1),
                        None,
                        None,
                    )
                    .unwrap();
                }
                "delete" => pool.delete_path(event).unwrap(),
                "replace" => {
                    pool.create_file("source", 0).unwrap();
                    pool.rename("source", event, true).unwrap();
                }
                "format" => pool.format_contents().unwrap(),
                _ => unreachable!(),
            }
            assert_eq!(cache_bytes(&pool), 0, "{event}");
            assert_ne!(
                pool.with(|state| Ok(state.cu_mapping_gen)).unwrap(),
                generation,
                "{event}"
            );
        }
        reuse_file_id(&pool, 2);
        let reused = pool.create_file("reused", 0).unwrap().id;
        assert_eq!(reused, 2);
        seed_cu(&pool, reused, 0, &vec![8; CU]);
        warm(&pool, reused, 0, 8);
    }

    fn move_cached_cu(state: &mut State, file: u64) -> Result<()> {
        let source = run_at(state, file, 0).slab_id;
        let mut allocator = state.allocator()?;
        state.create_slab(&mut allocator, SlabKind::Small)?;
        assert_eq!(state.compact_small_batch(source, 100)?, (1, false));
        assert_ne!(run_at(state, file, 0).slab_id, source);
        Ok(())
    }

    #[test]
    fn p2_t2_wb_cancellation_and_slab_reclaim_drop_both_indexes() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("file", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![1; CU]);
        warm(&pool, file, 0, 1);
        pool.with(|state| {
            let run = run_at(state, file, 0);
            state.wb_extents.entry(file).or_default().insert(0, run);
            state.finish_cancel_wb_file(file, &[])?;
            assert_eq!(state.cu_cache.bytes(), 0);
            Ok(())
        })
        .unwrap();
        warm(&pool, file, 0, 1);
        pool.with(|state| move_cached_cu(state, file)).unwrap();
        assert_eq!(cache_bytes(&pool), 0);
        warm(&pool, file, 0, 1);
        let (slab, key) = pool
            .with(|state| {
                let (key, _) = state.cu_cache.entries.peek_lru().unwrap();
                Ok((key.slab_id, *key))
            })
            .unwrap();
        pool.delete_path("file").unwrap();
        // Reintroduce a stale entry to exercise the slab index independently of file removal.
        pool.with(|state| {
            state.cu_cache.insert(key, vec![1; CU].into_boxed_slice());
            assert_eq!(state.compact_small_batch(slab, 100)?.0, 1);
            Ok(())
        })
        .unwrap();
        assert_eq!(cache_bytes(&pool), 0);
    }

    fn reuse_file_id(pool: &V6Pool, file: u64) {
        pool.with(|state| {
            state.commit(|tx| {
                tx.execute("UPDATE pool_state SET next_file_id=?1 WHERE id=1", [file])?;
                Ok(())
            })
        })
        .unwrap();
    }

    #[test]
    fn p2_t3_delayed_decode_rejects_mutation_format_and_shutdown() {
        for event in ["write", "delete", "slab", "format", "shutdown"] {
            let fixture = CowFixture::new();
            let pool = Arc::new(fixture.init());
            let file = pool.create_file("delayed", 0).unwrap().id;
            seed_cu(&pool, file, 0, &vec![1; CU]);
            BEFORE_FINISH_DECODE.with(|hook| {
                let pool = Arc::clone(&pool);
                hook.replace(Some(Box::new(move || {
                    assert_ne!(pool.inner.ram_budget.lock_ledger().read, 0);
                    match event {
                        "write" => {
                            pool.write_at(file, 0, &[5; 127]).unwrap();
                        }
                        "delete" => pool.delete_path("delayed").unwrap(),
                        "slab" => pool.with(|state| move_cached_cu(state, file)).unwrap(),
                        "format" => {
                            pool.format_contents().unwrap();
                            reuse_file_id(&pool, file);
                            assert_eq!(pool.create_file("new", 0).unwrap().id, file);
                            seed_cu(&pool, file, 0, &vec![8; CU]);
                        }
                        "shutdown" => pool.shutdown(false).unwrap(),
                        _ => unreachable!(),
                    }
                })));
            });
            warm(&pool, file, 0, 1);
            assert_eq!(pool.inner.ram_budget.lock_ledger().read, 0, "{event}");
            if event != "shutdown" {
                assert_eq!(cache_bytes(&pool), 0, "{event}");
            }
        }
    }

    #[test]
    fn p2_t3_transfer_rechecks_each_generation_and_state_predicate() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("conditions", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![1; CU]);
        pool.with(|state| {
            let budget = Arc::clone(&state.ram_budget);
            let limit = state.ram_cache_bytes;
            for condition in [
                "pending",
                "fault",
                "shutdown",
                "cancel",
                "cap",
                "format",
                "mapping",
                "content",
                "incarnation",
                "missing",
            ] {
                let ReadChunk::Ready {
                    cus,
                    mut reservation,
                    ..
                } = state.read_chunk(file, 0, &mut [0], &mut None)?
                else {
                    panic!("expected a cold CU");
                };
                let cu = cus.into_iter().next().unwrap();
                let mut decoded = DecodedCu {
                    key: cu.key,
                    expected_mapping_gen: cu.expected_mapping_gen,
                    raw: vec![1; CU].into_boxed_slice(),
                };
                let cancel = AtomicBool::new(condition == "cancel");
                match condition {
                    "pending" => state.pending = true,
                    "fault" => state.fatal_fault = true,
                    "shutdown" => budget.shutting_down.store(true, Ordering::Release),
                    "cap" => state.ram_cache_bytes = 8 * MIB,
                    "format" => decoded.key.pool_format_gen ^= 1,
                    "mapping" => decoded.expected_mapping_gen ^= 1,
                    "content" => decoded.key.file_content_gen ^= 1,
                    "incarnation" => decoded.key.file_incarnation ^= 1,
                    "missing" => decoded.key.file_id = u64::from(u32::MAX),
                    "cancel" => {}
                    _ => unreachable!(),
                }
                assert!(state
                    .finish_read_decode(vec![decoded], &mut reservation, &cancel)
                    .is_none());
                assert_eq!(state.cu_cache.bytes(), 0, "{condition}");
                assert_eq!(budget.lock_ledger().read, 0, "{condition}");
                state.ram_cache_bytes = limit;
                state.pending = false;
                state.fatal_fault = false;
                budget.shutting_down.store(false, Ordering::Release);
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn p2_t3_transfer_panics_release_once_and_leave_state_usable() {
        for point in 1..=3 {
            let fixture = CowFixture::new();
            let pool = fixture.init();
            let file = pool.create_file("panic", 0).unwrap().id;
            seed_cu(&pool, file, 0, &vec![1; CU]);
            seed_cu(&pool, file, CU_CLUSTERS, &vec![2; CU]);
            warm(&pool, file, 0, 1);
            FINISH_DECODE_PANIC.with(|hook| hook.set(point));
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                pool.read_at(file, CU as u64, &mut [0; 1])
            }));
            assert!(result.is_err(), "{point}");
            assert_eq!(cache_bytes(&pool), 0);
            assert!(pool.with(|state| Ok(state.fatal_fault)).unwrap());
            let budget = &pool.inner.ram_budget;
            assert_eq!(budget.ledger.is_poisoned(), point == 1);
            let ledger = budget.lock_ledger();
            assert_eq!(ledger.read, 0);
            let generation = ledger.generation;
            drop(ledger);
            budget.notify_all();
            budget
                .wait_for_change(generation, &pool.inner.io_cancel, false)
                .unwrap();
            pool.shutdown(false).unwrap();
        }
    }

    #[test]
    fn p2_t4_chunk_copies_hits_before_eviction_and_preserves_output_suffix() {
        let mut dense = vec![0; CU];
        let mut seed = 17u32;
        for byte in &mut dense[..14 * CLUSTER_SIZE + 512] {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            *byte = (seed >> 16) as u8;
        }
        for free in [400 * KIB, 0] {
            let fixture = CowFixture::new();
            let pool = fixture.init();
            let file = pool.create_file("budget", 0).unwrap().id;
            if free == 0 {
                seed_cu(&pool, file, 0, &vec![1; CU]);
            } else {
                seed_cu_with_slots(&pool, file, 0, &dense, 15);
            }
            seed_cu_with_slots(&pool, file, CU_CLUSTERS, &dense, 15);
            if free == 0 {
                seed_cu(&pool, file, 2 * CU_CLUSTERS, &vec![3; CU]);
                warm(&pool, file, 2 * CU as u64, 3);
            }
            warm(&pool, file, 0, if free == 0 { 1 } else { dense[0] });
            pool.with(|state| {
                let first_overlay = if free == 0 { CU_CLUSTERS } else { 0 };
                for logical in first_overlay..first_overlay + CU_CLUSTERS - 1 {
                    state.stage.stage_write(
                        file,
                        state.tx_seq,
                        &[(logical, vec![5; CLUSTER_SIZE])],
                    )?;
                }
                state.ram_cache_bytes = 16 * MIB;
                let released = {
                    let mut ledger = state.ram_budget.lock_ledger();
                    let bytes = state.read_ram_available(&ledger)? - free;
                    ledger.read += bytes;
                    bytes
                };
                let _pressure = RamReservationGuard {
                    budget: Arc::clone(&state.ram_budget),
                    work: RamWork::Read,
                    bytes: released,
                    active: true,
                };
                let mut out = vec![0xcc; 3 * CU];
                let ReadChunk::Ready {
                    len,
                    cus,
                    reservation,
                } = state.read_chunk(file, 0, &mut out, &mut None)?
                else {
                    panic!("leading hit must permit forward progress");
                };
                assert_eq!(len, if free == 0 { CU } else { 2 * CU });
                if free == 0 {
                    assert!(out[..CU].iter().all(|&byte| byte == 1));
                } else {
                    assert!(out[..CU - CLUSTER_SIZE].iter().all(|&byte| byte == 5));
                    assert_eq!(out[CU - CLUSTER_SIZE..CU], dense[CU - CLUSTER_SIZE..]);
                }
                assert!(out[len..].iter().all(|&byte| byte == 0xcc));
                if free == 0 {
                    assert!(cus.is_empty() && reservation.is_none());
                    assert_eq!(state.cu_cache.bytes(), 512 * KIB);
                    let mut sentinel = [0xcc; 7];
                    assert!(matches!(
                        state.read_chunk(file, CU as u64, &mut sentinel, &mut None)?,
                        ReadChunk::Wait(_)
                    ));
                    assert_eq!(sentinel, [0xcc; 7]);
                    assert_eq!(state.cu_cache.bytes(), 0);
                } else {
                    assert_eq!(cus.len(), 1);
                    assert_eq!(reservation.unwrap().bytes, 512 * KIB);
                    assert_eq!(state.cu_cache.bytes(), 0);
                }
                Ok(())
            })
            .unwrap();
        }
    }

    #[test]
    fn p2_t4_wb_evicts_before_spilling_and_busy_keeps_existing_budgets() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let cached = pool.create_file("cached", 0).unwrap().id;
        let stream = pool.create_file("stream", 0).unwrap().id;
        pool.override_cache(Some(CacheMode::WriteBack), Some(16 * MIB), None)
            .unwrap();
        for index in 0..8 {
            seed_cu(&pool, cached, index * CU_CLUSTERS, &vec![1; CU]);
        }
        for index in 0..8 {
            warm(&pool, cached, index * CU as u64, 1);
        }
        assert_eq!(cache_bytes(&pool), 2 * MIB);
        pool.with(|state| {
            let threshold = state.ram_limit_for_background()? * 85 / 100;
            state
                .streams
                .append(stream, 0, &[4; CLUSTER_SIZE], now_ns());
            state.open_files.insert(stream, 1);
            state.assembly_reserved_bytes = threshold - KIB - state.ram_base_without_cache();
            assert!(state.wb_ram_used() > threshold);
            state.make_wb_headroom(None)?;
            assert!(state.streams.get(stream).is_some());
            assert!(!state.stage.has_file(stream));
            assert!(state.wb_ram_used() < threshold);
            state.assembly_reserved_bytes = 0;
            state.streams.forget(stream);
            state.open_files.remove(&stream);
            Ok(())
        })
        .unwrap();

        pool.override_cache(None, Some(128 * MIB), None).unwrap();
        warm(&pool, cached, 0, 1);
        let bytes = cache_bytes(&pool);
        let reservation = pool
            .with(|state| {
                state.ram_budget.lock_ledger().read += 17 * MIB;
                Ok(RamReservationGuard {
                    budget: Arc::clone(&state.ram_budget),
                    work: RamWork::Read,
                    bytes: 17 * MIB,
                    active: true,
                })
            })
            .unwrap();
        let slots = pool.inner.ram_budget.zstd_decoders.reserved_slots();
        let max = pool.with(|state| Ok(state.config.max_cache_bytes)).unwrap();
        assert!(matches!(
            pool.override_cache(Some(CacheMode::WriteThrough), Some(16 * MIB), Some(1)),
            Err(PoolError::Busy)
        ));
        assert_eq!(cache_bytes(&pool), bytes);
        assert_eq!(pool.inner.ram_budget.zstd_decoders.reserved_slots(), slots);
        pool.with(|state| {
            assert_eq!(state.ram_cache_bytes, 128 * MIB);
            assert_eq!(state.config.max_cache_bytes, max);
            assert_eq!(state.cache_mode, CacheMode::WriteBack);
            assert!(!state.wb_transitioning);
            Ok(())
        })
        .unwrap();
        drop(reservation);
        pool.override_cache(Some(CacheMode::WriteThrough), Some(16 * MIB), None)
            .unwrap();
        pool.with(|state| {
            let ledger = state.ram_budget.lock_ledger();
            assert!(
                state.ram_base() + state.codec_context_bytes() + ledger.read + ledger.compress
                    <= 16 * MIB
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn p2_t4_resize_accounts_for_decoder_acquires_after_preflight() {
        use super::super::writeback::BEFORE_DECODER_RESIZE;
        use crate::v6::compression::encode_cu;
        use std::sync::Barrier;

        let fixture = CowFixture::new();
        let pool = fixture.init();
        pool.override_cache(None, Some(128 * MIB), None).unwrap();
        let (meta, stored) = encode_cu(CompressionCodec::Zstd, &vec![7; CU])
            .unwrap()
            .unwrap();
        pool.with(|state| {
            state.decoder_reserved = true;
            state.ram_budget.zstd_decoders.resize(4);
            state.assembly_reserved_bytes = 16 * MIB - 4 * DECODER_SLOT_BYTES + 1;
            Ok(())
        })
        .unwrap();
        assert!(matches!(
            pool.override_cache(None, Some(16 * MIB), None),
            Err(PoolError::Busy)
        ));
        assert_eq!(pool.inner.ram_budget.zstd_decoders.reserved_slots(), 4);
        pool.with(|state| {
            state.assembly_reserved_bytes -= 1;
            Ok(())
        })
        .unwrap();

        let budget = Arc::clone(&pool.inner.ram_budget);
        let start = Arc::new(Barrier::new(5));
        let stop = AtomicBool::new(false);
        let completed = std::sync::atomic::AtomicUsize::new(0);
        thread::scope(|scope| {
            for _ in 0..4 {
                let start = Arc::clone(&start);
                let budget = &budget;
                let stored = &stored;
                let stop = &stop;
                let completed = &completed;
                scope.spawn(move || {
                    start.wait();
                    while !stop.load(Ordering::Acquire) {
                        decode_cu_pooled(&budget.zstd_decoders, meta, stored).unwrap();
                        completed.fetch_add(1, Ordering::Release);
                    }
                });
            }
            // Signal the readers at precisely the boundary between admission and resize.
            let concurrent = Arc::new(AtomicBool::new(false));
            let observed = Arc::clone(&concurrent);
            let all_readers = Arc::clone(&start);
            let probe_budget = Arc::clone(&budget);
            BEFORE_DECODER_RESIZE.with(|hook| {
                hook.replace(Some(Box::new(move |decoders| {
                    all_readers.wait();
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while Instant::now() < deadline {
                        if decoders.active_slots() == 4 {
                            observed.store(true, Ordering::Release);
                            break;
                        }
                        std::hint::spin_loop();
                    }
                    assert_eq!(probe_budget.zstd_decoders.reserved_slots(), 4);
                })));
            });
            let result = pool.override_cache(None, Some(16 * MIB), None);
            stop.store(true, Ordering::Release);
            result.unwrap();
            if thread::available_parallelism().is_ok_and(|cpu| cpu.get() >= 4) {
                assert!(concurrent.load(Ordering::Acquire));
            }
            pool.with(|state| {
                let ledger = state.ram_budget.lock_ledger();
                assert!(
                    state.ram_base() + state.codec_context_bytes() + ledger.read + ledger.compress
                        <= 16 * MIB
                );
                Ok(())
            })
            .unwrap();
        });
        assert!(completed.load(Ordering::Acquire) > 0);
        assert!(budget.zstd_decoders.reserved_slots() <= 2);
    }

    #[test]
    fn p2_t5_verification_and_cow_do_not_serve_cached_data() {
        let fixture = CowFixture::new();
        let pool = fixture.init();
        let file = pool.create_file("verify", 0).unwrap().id;
        seed_cu(&pool, file, 0, &vec![3; CU]);
        warm(&pool, file, 0, 3);
        let (path, slot) = pool
            .with(|state| {
                let run = run_at(state, file, 0);
                let path = state.roots[&0]
                    .location
                    .root
                    .join(DATA_DIR_NAME)
                    .join(slab_bin_name(run.slab_id));
                Ok((path, run.slab_slot_start))
            })
            .unwrap();
        let mut raw = fs::OpenOptions::new().write(true).open(path).unwrap();
        raw.seek(SeekFrom::Start(u64::from(slot) * CLUSTER))
            .unwrap();
        raw.write_all(&[0xff]).unwrap();
        raw.sync_all().unwrap();
        drop(raw);
        warm(&pool, file, 0, 3);
        let lost = pool.verify_logical_extents().unwrap();
        assert_eq!(lost.len(), 1);
        assert_eq!(
            (lost[0].file_id, lost[0].offset, lost[0].len),
            (file, 0, CU as u64)
        );
        assert_eq!(cache_bytes(&pool), CU as u64);
        assert!(pool.zero_range(file, 1, CLUSTER - 1).is_err());
    }
}
