use super::*;

#[derive(Debug, Default, Clone, Eq, PartialEq, serde::Serialize)]
pub struct ScrubReport {
    pub stripes_checked: u64,
    pub stripes_corrupt: u64,
    pub stripes_repaired: u64,
    pub packs_checked: u64,
    pub packs_corrupt: u64,
    pub packs_repaired: u64,
    pub parity_checked: u64,
    pub parity_corrupt: u64,
    pub parity_repaired: u64,
    pub errors: Vec<String>,
}

impl PoolEngine {
    /// Verify the on-member data and repair single-copy damage when redundancy permits.
    pub fn scrub(&self) -> Result<ScrubReport> {
        self.scrub_with_repair(true)
    }

    /// Verify committed on-member data, optionally repairing damaged copies.
    pub fn scrub_with_repair(&self, repair: bool) -> Result<ScrubReport> {
        let _mutation = self.shared.mutations.lock().unwrap();
        let mut state = if repair {
            self.shared.lock_write()?
        } else {
            self.shared.lock_open()?
        };
        while !state.in_flight.is_empty() || state.compacting.is_some() || state.parity_compacting
            || !state.pending_deletes.is_empty()
        {
            self.shared.ensure_healthy()?;
            state = self.shared.changed.wait(state).unwrap();
            if state.closing {
                return Err(closed());
            }
        }
        self.shared.ensure_healthy()?;
        if repair {
            self.shared.commit_destaged(&mut state)?;
        }
        let mut report = ScrubReport::default();
        for (id, offset, len) in state.meta().all_lost_ranges() {
            report.stripes_corrupt += 1;
            report.errors.push(format!(
                "file {id} has unrecovered lost data in range {offset}..{}",
                offset + len
            ));
        }
        let extents: Vec<_> = state.meta().all_extents().collect();
        for (key, extent) in extents {
            report.stripes_checked += 1;
            if extent.codec == StoredCodec::Zero {
                continue;
            }
            if let Err(error) = self.shared.read_checked_stripe(key, extent) {
                report.stripes_corrupt += 1;
                if !repair {
                    report.errors.push(format!("stripe {key:?}: {error}"));
                    continue;
                }
                match self.shared.repair_stripe(&mut state, key, extent) {
                    Ok(true) => report.stripes_repaired += 1,
                    Ok(false) => report.errors.push(format!("stripe {key:?}: {error}")),
                    Err(repair) => report
                        .errors
                        .push(format!("stripe {key:?}: {error}; repair: {repair}")),
                }
            }
        }
        if self.shared.raid_mode == RaidMode::Raid5 {
            for group in parity::all_groups(&state.meta().conn)? {
                report.parity_checked += 1;
                let result = self
                    .shared
                    .backend
                    .read_parity(group.disk, group.offset, parity::HEADER_LEN + group.size)
                    .and_then(|frame| group.decode(frame, self.shared.payload_mask));
                if let Err(error) = result {
                    report.parity_corrupt += 1;
                    if repair {
                        match self.shared.repair_parity(&mut state, group) {
                            Ok(()) => report.parity_repaired += 1,
                            Err(repair) => report
                                .errors
                                .push(format!("parity: {error}; repair: {repair}")),
                        }
                    } else {
                        report
                            .errors
                            .push(format!("parity group {}: {error}", group.id));
                    }
                }
            }
        }
        self.shared.scrub_packs(&mut state, &mut report, repair)?;
        if repair && self.shared.raid_mode == RaidMode::Raid5 {
            drop(self.shared.reclaim_parity_space(state, true)?);
        }
        Ok(report)
    }
}

pub(super) struct PendingRaidRead {
    key: StripeKey,
    extent: StripeExtent,
    within: usize,
    buf_offset: usize,
    count: usize,
    read: Result<FrameRead>,
}

struct FrameRead {
    pending: PendingIo,
    len: usize,
}

struct PendingReconstruction {
    group: Group,
    parity: FrameRead,
    stripes: Vec<(StripeKey, StripeExtent, FrameRead)>,
}

impl FrameRead {
    fn finish(self) -> Result<Vec<u8>> {
        let mut frame = vec![0; self.len];
        self.pending.read_into(&mut frame)?;
        Ok(frame)
    }
}

impl Shared {
    pub(super) fn queue_raid_stripe(
        &self,
        state: &mut State,
        key: StripeKey,
        within: usize,
        buf_offset: usize,
        output: &mut [u8],
    ) -> Result<Option<PendingRaidRead>> {
        if state.compaction_failed == Some(key.0) {
            return Err(PoolError::InvalidPoolState(
                "USB shard replacement needs recovery".into(),
            ));
        }
        let Some(extent) = state.extent(key.0, key.1).filter(|e| e.codec != StoredCodec::Zero)
        else {
            output.fill(0);
            return Ok(None);
        };
        if let Some((cached_extent, plain)) = state.raid5_cache.get(&key) {
            if *cached_extent == extent {
                output.copy_from_slice(&plain[within..][..output.len()]);
                return Ok(None);
            }
        }
        Ok(Some(PendingRaidRead {
            key, extent, within, buf_offset, count: output.len(),
            read: self.dispatch_stripe_frame(key, extent),
        }))
    }

    pub(super) fn finish_raid_reads(&self, reads: Vec<PendingRaidRead>, buf: &mut [u8]) -> Result<()> {
        if reads.is_empty() {
            return Ok(());
        }
        let mut cache = Vec::with_capacity(reads.len());
        for mut read in reads {
            let output = &mut buf[read.buf_offset..][..read.count];
            loop {
                let key = read.key;
                let extent = read.extent;
                let plain = match read.read.and_then(|read| self.decode_stripe_frame(key, extent, read)) {
                    Ok(plain) => plain,
                    Err(error) => {
                        let mut state = self.lock_open()?;
                        if state.extent(key.0, key.1) != Some(extent) {
                            if self.read_cached_stripe(&mut state, key, read.within, output)? {
                                break;
                            }
                            let Some(retry) = self.queue_raid_stripe(
                                &mut state, key, read.within, read.buf_offset, output,
                            )? else {
                                break;
                            };
                            read = retry;
                            continue;
                        }
                        let group = match state.pending_parity.iter()
                            .find(|group| group.stripes.contains(&(key, extent)))
                        {
                            Some(group) => group.clone(),
                            None => parity::find(&state.meta().conn, key, extent)?.ok_or(error)?,
                        };
                        // Queue all operands while their offsets are current. A replacement
                        // queued later must not change the version read at any of these offsets.
                        let reconstruction = self.dispatch_reconstruction(group, key)?;
                        drop(state);
                        self.reconstruct(reconstruction)?
                    }
                };
                output.copy_from_slice(&plain[read.within..][..read.count]);
                cache.push((key, extent, Arc::new(plain)));
                break;
            }
        }
        let mut state = self.state.lock().unwrap();
        if !state.closing {
            for (key, extent, plain) in cache {
                if state.extent(key.0, key.1) == Some(extent) {
                    state.raid5_cache.put(key, (extent, plain));
                }
            }
        }
        Ok(())
    }

    fn dispatch_stripe_frame(&self, key: StripeKey, extent: StripeExtent) -> Result<FrameRead> {
        let invalid = || PoolError::InvalidPoolState(format!("invalid stripe extent {key:?}"));
        let offset = extent.disk_offset.checked_sub(STRIPE_HEADER_LEN as u64).ok_or_else(invalid)?;
        if extent.stored_len == 0 || extent.stored_len > self.stripe() as usize {
            return Err(invalid());
        }
        let len = STRIPE_HEADER_LEN + extent.stored_len;
        let end = offset.checked_add(len as u64).ok_or_else(invalid)?;
        let op = DiskReadOp {
            disk_idx: extent.disk_idx,
            shard_offset: offset,
            buf_offset: 0,
            len,
        };
        let pending = self.backend.dispatch_extent_reads(
            key.0, &[op], len, &BTreeMap::from([(extent.disk_idx, end)]),
        )?;
        Ok(FrameRead { pending, len })
    }

    fn decode_stripe_frame(
        &self, key: StripeKey, extent: StripeExtent, read: FrameRead,
    ) -> Result<Vec<u8>> {
        let mut frame = read.finish()?;
        shard_frame::verify_extent_frame(
            &frame, key.0, key.1, extent, self.payload_mask.is_some(),
        )?;
        let payload = &mut frame[STRIPE_HEADER_LEN..];
        if let Some(mask) = self.payload_mask {
            mask.apply(DOMAIN_STRIPE, key.0, key.1, 0, payload);
        }
        let size = self.stripe() as usize;
        let mut plain = vec![0; size];
        compress::decompress_stripe(extent.codec, payload, size, &mut plain)?;
        Ok(plain)
    }

    fn read_checked_stripe(&self, key: StripeKey, extent: StripeExtent) -> Result<Vec<u8>> {
        if extent.codec == StoredCodec::Zero {
            return Ok(vec![0; self.stripe() as usize]);
        }
        self.decode_stripe_frame(key, extent, self.dispatch_stripe_frame(key, extent)?)
    }

    fn dispatch_reconstruction(&self, group: Group, missing: StripeKey) -> Result<PendingReconstruction> {
        let mut members = BTreeSet::from([group.disk as usize]);
        if group.size as u64 != self.stripe()
            || group.stripes.iter().filter(|(key, _)| *key == missing).count() != 1
            || group.stripes.iter().any(|(_, extent)| !members.insert(extent.disk_idx))
        {
            return Err(PoolError::InvalidPoolState(format!("invalid parity group {}", group.id)));
        }
        let len = parity::HEADER_LEN + group.size;
        let pending = self.backend.dispatch_parity_read(group.disk, group.offset, len)?;
        let stripes = group.stripes.iter().copied().filter(|(key, _)| *key != missing)
            .map(|(key, extent)| Ok((key, extent, self.dispatch_stripe_frame(key, extent)?)))
            .collect::<Result<_>>()?;
        Ok(PendingReconstruction { group, parity: FrameRead { pending, len }, stripes })
    }

    fn reconstruct(&self, pending: PendingReconstruction) -> Result<Vec<u8>> {
        let mut output = pending.group.decode(pending.parity.finish()?, self.payload_mask)?;
        for (key, extent, read) in pending.stripes {
            parity::xor_into(&mut output, &self.decode_stripe_frame(key, extent, read)?);
        }
        Ok(output)
    }

    fn repair_parity(&self, state: &mut State, mut group: Group) -> Result<()> {
        let mut members = BTreeSet::from([group.disk as usize]);
        if group.size as u64 != self.stripe()
            || group.stripes.is_empty()
            || group
                .stripes
                .iter()
                .any(|(_, extent)| !members.insert(extent.disk_idx))
        {
            return Err(PoolError::InvalidPoolState(format!(
                "invalid parity group {}",
                group.id
            )));
        }
        let mut xor = vec![0; group.size];
        for &(key, extent) in &group.stripes {
            let plain = self.read_checked_stripe(key, extent)?;
            parity::xor_into(&mut xor, &plain);
        }
        let old_id = group.id;
        group.id = state.meta_mut().allocate_parity_group_id()?;
        let frame = group.frame(xor, self.payload_mask);
        group.offset = self.backend.append_parity(group.disk, frame)?;
        state.meta_mut().replace_parity_group(old_id, &group)
    }

    fn repair_stripe(
        &self,
        state: &mut State,
        key: StripeKey,
        extent: StripeExtent,
    ) -> Result<bool> {
        let Some(group) = parity::find(&state.meta().conn, key, extent)? else {
            return Ok(false);
        };
        let group_id = group.id;
        let plain = self.reconstruct(self.dispatch_reconstruction(group, key)?)?;
        let new_extent = self.append_stripe_repair(state, key, extent.disk_idx, &plain)?;
        state
            .meta_mut()
            .publish_repair(group_id, key, extent, new_extent)?;
        state.compact.insert((key.0, extent.disk_idx), None);
        self.changed.notify_all();
        state.raid5_cache.pop(&key);
        state.reads.pop(&key.0);
        Ok(true)
    }

    fn append_stripe_repair(
        &self,
        state: &mut State,
        (id, idx): StripeKey,
        disk: usize,
        plain: &[u8],
    ) -> Result<StripeExtent> {
        let entry = state.meta().entry(id)?;
        let skip = entry.incompressible || compress::compressed_extension(&entry.name);
        let mut failures = 0;
        let (codec, payload) = compress::encode(
            plain,
            self.compression,
            self.compression_level,
            skip,
            &mut failures,
        )?;
        // A repaired extent remains a physical operand in its existing parity group.
        let (codec, payload) = if codec == StoredCodec::Zero {
            (StoredCodec::Raw, Cow::Borrowed(plain))
        } else {
            (codec, payload)
        };
        let mut placement = self.placement.lock().unwrap();
        self.refresh_placement(&mut placement)?;
        let mut next = placement.capacity.clone();
        let offset = self.shard_len(id, disk)?;
        let mut frame = if offset == 0 {
            shard_frame::encode_hint(id, &self.shard_hint(state, entry)?)?
        } else {
            Vec::new()
        };
        let header_start = frame.len();
        let payload_start = header_start + STRIPE_HEADER_LEN;
        let disk_offset = offset + payload_start as u64;
        next.debit(disk as u32, (payload_start + payload.len()) as u64)?;
        let gen = state.meta_mut().allocate_write_gens(1)?;
        self.prepare_usb_write(state, id)?;
        frame.resize(payload_start, 0);
        frame.extend_from_slice(&payload);
        if let Some(mask) = self.payload_mask {
            mask.apply(DOMAIN_STRIPE, id, idx, 0, &mut frame[payload_start..]);
        }
        let header = shard_frame::encode_stripe_header(
            id,
            idx,
            gen,
            codec,
            self.payload_mask.is_some(),
            &frame[payload_start..],
        );
        frame[header_start..payload_start].copy_from_slice(&header);
        let op = DiskWriteOp {
            disk_idx: disk,
            shard_offset: offset,
            buf_offset: 0,
            len: frame.len(),
        };
        self.backend.write_owned(id, &[op], Arc::new(frame))?;
        self.backend.flush_file(id)?;
        placement.capacity = next;
        Ok(StripeExtent {
            disk_idx: disk,
            disk_offset,
            stored_len: payload.len(),
            codec,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom, Write};

    const STRIPE: usize = 4096;

    fn stop_destager(pool: &PoolEngine) {
        {
            let mut state = pool.shared.state.lock().unwrap();
            state.stop = true;
            pool.shared.changed.notify_all();
        }
        if let Some(worker) = pool.lifecycle.lock().unwrap().worker.take() {
            worker.join().unwrap();
        }
        let mut state = pool.shared.state.lock().unwrap();
        state.stop = false;
        pool.shared.changed.notify_all();
    }

    #[test]
    fn raid5_scrub_repairs_compressed_stripe_and_queues_stale_frame() {
        // M-05 contract: scrub must reconstruct a damaged compressed RAID5 stripe,
        // store the repair using the pool compression policy, and queue its stale
        // physical frame for compaction so the replaced copy can be reclaimed.
        let dir = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..3)
            .map(|index| dir.path().join(format!("member-{index}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid5,
                cache_mode: CacheMode::WriteBack,
                max_cache_bytes: 0,
                compression: CompressionCodec::Zstd,
                reserve_percent: 0,
                meta_dir: Some(dir.path().join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();

        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        let id = pool.create_file("compressed.bin", 0).unwrap().id;
        let expected = vec![0x5a; STRIPE];
        assert_eq!(pool.write_at(id, 0, &expected).unwrap(), STRIPE);
        pool.flush_file(id).unwrap();

        let old_extent = {
            let state = pool.shared.lock_open().unwrap();
            state.meta().extent((id, 0)).unwrap()
        };
        assert_eq!(old_extent.codec, StoredCodec::Zstd);
        let shard_root = pool
            .members
            .iter()
            .find(|(member_id, _, _)| *member_id as usize == old_extent.disk_idx)
            .unwrap()
            .1
            .clone();
        let shard = crate::io::shard_path(&shard_root, id);
        pool.shutdown().unwrap();

        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&shard)
            .unwrap();
        let corrupt_at = old_extent.disk_offset + (old_extent.stored_len / 2) as u64;
        file.seek(SeekFrom::Start(corrupt_at)).unwrap();
        let mut byte = [0];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xff;
        file.seek(SeekFrom::Start(corrupt_at)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        stop_destager(&pool);

        let report = pool.scrub().unwrap();
        assert_eq!(report.stripes_corrupt, 1);
        assert_eq!(report.stripes_repaired, 1);
        assert!(report.errors.is_empty(), "scrub errors: {:?}", report.errors);

        {
            let state = pool.shared.lock_open().unwrap();
            let repaired = state.meta().extent((id, 0)).unwrap();
            assert_eq!(repaired.codec, StoredCodec::Zstd);
            assert_ne!(repaired.disk_offset, old_extent.disk_offset);
            assert!(
                state.compact.contains_key(&(id, old_extent.disk_idx)),
                "replaced stripe frame was not queued for compaction"
            );
        }

        let mut actual = vec![0; STRIPE];
        assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), STRIPE);
        assert_eq!(actual, expected);
        pool.shutdown_with_mode(false).unwrap();
    }
}
