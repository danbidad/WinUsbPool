use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use lru::LruCache;
use serde::Serialize;

use super::codec::{digest, BlockRecord, Group};
use super::member_io::{MemberIoRuntime, MemberRuntimeMetrics};
use super::placement::MemberSpace;
use super::replay::{ReplicaStatus, RetiredBackings, Scan, View};
use super::writer::{member_error, plain_directory, remove_shard};
use super::{hex, invalid};
use crate::common::flight::{IoTraceEvent, IoTracePhase};
use crate::mask::DOMAIN_STRIPE;
use crate::common::model::StripeExtent;
use crate::common::parity::{self, xor_into};
use crate::common::frame::{self, STRIPE_HEADER_LEN};
use crate::{LostRange, LostRangeKind, PayloadMask, PoolError, PoolManifest, Result};

pub(super) struct Storage {
    pub roots: BTreeMap<u32, PathBuf>,
    pub stripe: usize,
    pub mask: Option<PayloadMask>,
    pub fingerprint: frame::PoolFingerprint,
    pub free_override: Mutex<BTreeMap<u32, u64>>,
    pub hub_groups: Mutex<BTreeMap<u32, u32>>,
    #[cfg(any(test, debug_assertions))]
    pub metrics_override: Mutex<BTreeMap<u32, MemberRuntimeMetrics>>,
    pub publication: Arc<super::publication::Publication>,
    pub io: Option<Arc<MemberIoRuntime>>,
    read_handles: Mutex<LruCache<PathBuf, Arc<Mutex<File>>>>,
    plaintext: Mutex<PlaintextCache>,
}

const PLAINTEXT_CACHE_BYTES: usize = 32 * 1024 * 1024;

struct PlaintextCache {
    entries: LruCache<u64, Arc<Vec<u8>>>,
    bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum VerificationState {
    Unverified,
    Verified,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum RecoveryStatus {
    Complete,
    Degraded,
    Incomplete,
    Conflict,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct VerificationReport {
    pub head_seq: u64,
    pub head_hash: String,
    pub replica_status: [ReplicaStatus; 2],
    pub uncertain_tail: bool,
    pub ignored_tail_bytes: [u64; 2],
    pub missing_members: Vec<u32>,
    pub recovered_stripes: u64,
    pub unprotected_groups: Vec<u64>,
    pub inconsistent_parity: Vec<u64>,
    pub lost_ranges: Vec<LostRange>,
    pub lost_bytes: u64,
    pub verification_state: VerificationState,
    pub status: RecoveryStatus,
    pub hidden_imports: u64,
    pub hidden_import_bytes: u64,
    pub directory_sync_verified: bool,
}

pub(super) const DIRECTORY_SYNC_VERIFIED: bool = cfg!(unix);
pub(super) fn pack_path(root: &Path, id: u64) -> PathBuf {
    root.join("data")
        .join("packs")
        .join(format!("v5-{id:016x}.bin"))
}

pub(super) fn parity_frame_id(fingerprint: frame::PoolFingerprint, group: u64) -> u64 {
    let mut identity = [0; 8];
    identity[..fingerprint.len()].copy_from_slice(&fingerprint);
    group ^ u64::from_le_bytes(identity)
}

pub(super) fn pack_id(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let id = u64::from_str_radix(name.strip_prefix("v5-")?.strip_suffix(".bin")?, 16).ok()?;
    (id > 0 && name == format!("v5-{id:016x}.bin")).then_some(id)
}

pub(super) type BackingCursors = BTreeMap<(u32, PathBuf), u64>;

pub(super) struct GroupCheck {
    pub target: Option<Vec<u8>>,
    pub(super) missing: BTreeSet<u64>,
    pub(super) recovered: Option<u64>,
    pub unprotected: bool,
    inconsistent: bool,
}

impl Storage {
    pub fn new(manifest: &PoolManifest, roots: BTreeMap<u32, PathBuf>) -> Result<Self> {
        Ok(Self {
            publication: Arc::new(super::publication::Publication::new(roots.keys().copied())),
            roots,
            stripe: manifest.stripe_size,
            mask: manifest
                .payload_mask_key
                .as_deref()
                .map(PayloadMask::from_hex)
                .transpose()?,
            fingerprint: frame::pool_fingerprint(&manifest.pool_id),
            free_override: Mutex::new(BTreeMap::new()),
            hub_groups: Mutex::new(BTreeMap::new()),
            #[cfg(any(test, debug_assertions))]
            metrics_override: Mutex::new(BTreeMap::new()),
            io: None,
            plaintext: Mutex::new(PlaintextCache { entries: LruCache::unbounded(), bytes: 0 }),
            read_handles: Mutex::new(LruCache::new(NonZeroUsize::new(64).unwrap())),
        })
    }

    pub fn member_space(
        &self,
        reserve: u8,
        through_worker: bool,
    ) -> Result<BTreeMap<u32, MemberSpace>> {
        let overrides = self.free_override.lock().unwrap().clone();
        self.roots
            .iter()
            .map(|(&id, root)| {
                let (total, free) = match &self.io {
                    Some(io) if through_worker => io.space(id)?,
                    _ => crate::common::durable_fs::disk_space(root).map_err(|err| {
                        crate::common::flight::member_io_with_context(id, crate::MemberOp::Space, err)
                    })?,
                };
                Ok((
                    id,
                    MemberSpace::new(total, free, reserve, overrides.get(&id).copied()),
                ))
            })
            .collect()
    }

    pub fn cached_member_space(&self, reserve: u8) -> Result<BTreeMap<u32, MemberSpace>> {
        let overrides = self.free_override.lock().unwrap();
        let io = self.io.as_ref().expect("v5 member runtime");
        self.roots
            .keys()
            .map(|&id| {
                let override_free = overrides.get(&id).copied();
                let (total, free) = io
                    .cached_space(id, override_free)
                    .ok_or_else(|| invalid("missing v5 space sample"))?;
                Ok((
                    id,
                    MemberSpace::new(total, free, reserve, override_free.map(|_| free)),
                ))
            })
            .collect()
    }

    pub fn placement_metrics(&self) -> BTreeMap<u32, MemberRuntimeMetrics> {
        let metrics: BTreeMap<_, _> = self
            .io
            .iter()
            .flat_map(|io| {
                self.roots
                    .keys()
                    .filter_map(|&id| io.member_metrics(id).map(|m| (id, m)))
            })
            .collect();
        #[cfg(any(test, debug_assertions))]
        let metrics = {
            let mut metrics = metrics;
            metrics.extend(
                self.metrics_override
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(&id, &m)| (id, m)),
            );
            metrics
        };
        metrics
    }

    pub fn has_unmeasured_member(&self) -> bool {
        self.placement_metrics()
            .values()
            .any(|m| m.effective_write_bps == 0)
    }

    pub fn placement_hubs(&self) -> BTreeMap<u32, u32> {
        let mut hubs = self
            .io
            .as_ref()
            .map_or_else(BTreeMap::new, |io| io.limits().member_hubs);
        hubs.extend(
            self.hub_groups
                .lock()
                .unwrap()
                .iter()
                .map(|(&id, &hub)| (id, hub)),
        );
        hubs
    }

    fn evict_read_handle(&self, path: &Path) {
        self.read_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop(path);
    }

    pub fn unlink_retired(&self, retired: RetiredBackings) -> Result<()> {
        let mut paths = BTreeMap::<u32, Vec<PathBuf>>::new();
        for (member, pack) in retired.packs {
            let member = u32::from(member);
            paths
                .entry(member)
                .or_default()
                .push(pack_path(self.root(member)?, pack));
        }
        std::thread::scope(|scope| {
            let jobs = paths
                .into_iter()
                .map(|(member, paths)| {
                    std::thread::Builder::new()
                        .spawn_scoped(scope, move || self.unlink_retired_member(member, paths))
                })
                .collect::<Vec<_>>();
            let mut result = Ok(());
            for job in jobs {
                let completed = job.map_err(crate::PoolError::from).and_then(|handle| {
                    handle
                        .join()
                        .map_err(|_| invalid("v5 reclaim worker stopped"))?
                });
                result = result.and(completed);
            }
            result
        })
    }

    fn unlink_retired_member(&self, member: u32, paths: Vec<PathBuf>) -> Result<()> {
        let io = self.io.as_ref().expect("writable member runtime");
        for path in &paths {
            self.evict_read_handle(path);
        }
        // Close cached member handles on their owning worker. The filesystem
        // removals below run independently of that worker's log and data I/O.
        io.evict_backings(member, paths.clone())?;
        let mut event = IoTraceEvent::new(member as usize, None);
        event.op = "v5_reclaim";
        event.priority = "bg";
        event.op_count = paths.len();
        event.phase = IoTracePhase::Start;
        self.publication.flight.record(event.clone());
        let start = Instant::now();
        let result = (|| {
            if !plain_directory(&self.root(member)?.join("data"))? {
                return Err(invalid("missing data directory during v5 reclaim"));
            }
            for path in paths {
                if plain_directory(path.parent().expect("backing directory"))? {
                    #[cfg(test)]
                    let _ = self.publication.fault(super::publication::Event {
                        target: super::publication::Target::Reclaim,
                        point: super::publication::Point::Clean,
                        member: Some(member),
                        path: Some(&path),
                        offset: 0,
                        len: 0,
                    });
                    self.publication.sub_physical_bytes(remove_shard(&path)?);
                }
            }
            Ok(())
        })()
        .map_err(|error| member_error(member, "v5_reclaim", false, error));
        event.io_ms = start.elapsed().as_millis() as u64;
        event.phase = if result.is_ok() {
            IoTracePhase::Done
        } else {
            IoTracePhase::Error
        };
        event.detail = result.as_ref().err().map(ToString::to_string);
        self.publication.flight.record(event);
        // A subsequent append can use the newly freed space immediately.
        let _ = io.space(member);
        result
    }

    pub fn clear_read_handles(&self) {
        {
            let mut cache = self.plaintext.lock().unwrap_or_else(|e| e.into_inner());
            cache.entries.clear();
            cache.bytes = 0;
        }
        self.read_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    fn read_cached(&self, member: u32, path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
        if let Some(io) = &self.io {
            return io.read(member, path, offset, len);
        }
        let member_error = |source| {
            crate::common::flight::member_io_with_context(member, crate::MemberOp::Read, source)
        };
        let cached = self
            .read_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(path)
            .cloned();
        let handle = match cached {
            Some(file) => file,
            None => {
                if !fs::symlink_metadata(path).map_err(member_error)?.is_file() {
                    return Err(member_error(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "expected regular v5 backing file",
                    )));
                }
                let file = Arc::new(Mutex::new(File::open(path).map_err(member_error)?));
                self.read_handles
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .put(path.to_path_buf(), Arc::clone(&file));
                file
            }
        };
        let mut guard = handle.lock().unwrap_or_else(|e| e.into_inner());
        guard.seek(SeekFrom::Start(offset)).map_err(member_error)?;
        let mut buf = vec![0; len];
        if let Err(err) = guard.read_exact(&mut buf) {
            drop(guard);
            self.evict_read_handle(path);
            return Err(member_error(err));
        }
        Ok(buf)
    }

    pub fn root(&self, id: u32) -> Result<&Path> {
        self.roots
            .get(&id)
            .map(PathBuf::as_path)
            .ok_or_else(|| PoolError::MissingMembers { member_ids: vec![id] })
    }

    pub fn read_plaintext_cached(&self, block: &BlockRecord) -> Result<Arc<Vec<u8>>> {
        if let Some(plain) = self.plaintext.lock().unwrap_or_else(|e| e.into_inner())
            .entries.get(&block.block_id)
        {
            return Ok(Arc::clone(plain));
        }
        let plain = Arc::new(self.read_block(block)?);
        self.cache_block(block.block_id, Arc::clone(&plain));
        Ok(plain)
    }

    pub fn cache_block(&self, block_id: u64, plain: Arc<Vec<u8>>) {
        let mut cache = self.plaintext.lock().unwrap_or_else(|e| e.into_inner());
        cache.bytes += plain.len();
        if let Some(old) = cache.entries.put(block_id, plain) {
            cache.bytes -= old.len();
        }
        while cache.bytes > PLAINTEXT_CACHE_BYTES {
            let (_, old) = cache.entries.pop_lru().expect("charged cache entry");
            cache.bytes -= old.len();
        }
    }

    // Maintenance verifies the physical frame independently of the client cache.
    pub fn read_block(&self, block: &BlockRecord) -> Result<Vec<u8>> {
        let member = u32::from(block.member_id);
        let path = pack_path(self.root(member)?, block.pack_id);
        let len = block.stored_len as usize;
        let mut frame = self.read_cached(
            member, &path, block.payload_offset - STRIPE_HEADER_LEN as u64,
            STRIPE_HEADER_LEN + len,
        )?;
        if frame[..2] != *b"U3"
            || frame[2..8] != self.fingerprint
            || frame[8] != 3
            || digest(&frame) != block.frame_hash
        {
            return Err(invalid("block frame hash or identity mismatch"));
        }
        let extent = StripeExtent {
            write_gen: block.write_gen,
            stored_len: len,
            codec: block.codec,
        };
        frame::verify_extent_frame(&frame, block.block_id, 0, extent, self.mask.is_some())?;
        let payload = &mut frame[STRIPE_HEADER_LEN..];
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_STRIPE, block.block_id, 0, 0, payload);
        }
        let plain = self.decode_payload(block.codec, payload, block.valid_len as usize)?;
        if digest(&plain) != block.plain_hash {
            return Err(invalid("block plaintext hash mismatch"));
        }
        Ok(plain)
    }

    fn decode_payload(&self, codec: crate::StoredCodec, payload: &[u8], len: usize) -> Result<Vec<u8>> {
        let mut plain = vec![0; len];
        if codec == crate::StoredCodec::Zstd {
            let mut decoder = zstd::bulk::Decompressor::new()?;
            decoder.window_log_max(self.stripe.next_power_of_two().ilog2())?;
            if decoder.decompress_to_buffer(payload, plain.as_mut_slice())? != len {
                return Err(invalid("incorrect decoded Zstd payload length"));
            }
        } else {
            crate::compress::decompress_stripe(codec, payload, len, &mut plain)?;
        }
        Ok(plain)
    }

    fn read_parity(&self, group: &Group) -> Result<Vec<u8>> {
        let member = group.parity_member;
        let len = group.parity_stored_len as usize;
        let frame = self.read_cached(
            member, &pack_path(self.root(member)?, group.parity_pack_id()), group.parity_offset,
            parity::HEADER_LEN + len,
        )?;
        if digest(&frame) != group.parity_frame_hash {
            return Err(invalid("parity frame hash mismatch"));
        }
        let parity = parity::Group {
            id: parity_frame_id(self.fingerprint, group.group_id), size: len,
            crc: u32::from_le_bytes(crate::common::frame::field(&frame, 28)),
        };
        let encoded = parity.decode(frame, self.mask)?;
        if group.parity_codec == crate::StoredCodec::Raw {
            Ok(encoded)
        } else {
            let len = group.blocks.iter().map(|block| block.valid_len).max().unwrap() as usize;
            self.decode_payload(group.parity_codec, &encoded, len)
        }
    }

    pub fn check_group(&self, group: &Group, target: Option<u64>) -> GroupCheck {
        let mut check = GroupCheck {
            target: None, missing: BTreeSet::new(), recovered: None,
            unprotected: false, inconsistent: false,
        };
        let has_parity = group.parity_member != super::codec::NO_PARITY_MEMBER;
        let mut parity = has_parity.then(|| self.read_parity(group)).and_then(std::result::Result::ok);
        let max_len = group.blocks.iter().map(|block| block.valid_len).max().unwrap() as usize;
        if let Some(bytes) = parity.as_mut() {
            if bytes.len() > max_len {
                check.inconsistent = true;
            } else {
                bytes.resize(max_len, 0);
            }
        }
        let mut absent = None;
        for block in &group.blocks {
            match self.read_block(block) {
                Ok(plain) => {
                    if let Some(xor) = parity.as_mut() {
                        xor_into(&mut xor[..plain.len()], &plain);
                    }
                    if target == Some(block.block_id) {
                        check.target = Some(plain);
                    }
                }
                Err(_) => {
                    check.missing.insert(block.block_id);
                    absent = Some(block);
                }
            }
        }
        check.unprotected = (has_parity && parity.is_none()) || !check.missing.is_empty();
        if let Some(mut xor) = parity {
            if let Some(block) = absent.filter(|_| check.missing.len() == 1) {
                let len = block.valid_len as usize;
                if !check.inconsistent && xor[len..].iter().all(|&byte| byte == 0)
                    && digest(&xor[..len]) == block.plain_hash
                {
                    check.missing.clear();
                    check.recovered = Some(block.block_id);
                    if target == Some(block.block_id) {
                        xor.truncate(len);
                        check.target = Some(xor);
                    }
                }
            } else if check.missing.is_empty() && xor.iter().any(|&byte| byte != 0) {
                check.inconsistent = true;
            }
        }
        check.unprotected |= check.inconsistent;
        check
    }

    pub fn unlogged_packs(&self, view: &View) -> Result<Vec<super::replay::PackKey>> {
        let mut unlogged = Vec::new();
        for (&member, root) in &self.roots {
            let dir = root.join("data").join("packs");
            if !super::writer::plain_directory(&dir)? {
                continue;
            }
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let path = entry.path();
                let Some(id) = pack_id(&path) else { continue };
                let member = member as u16;
                if view.knows_pack(member, id) || !entry.file_type()?.is_file() {
                    continue;
                }
                // Only a recognizable frame belonging to this pool proves
                // ownership when there is no log record for the container.
                let mut prefix = Vec::with_capacity(16);
                File::open(&path)?.take(16).read_to_end(&mut prefix)?;
                let parity_id = parity_frame_id(self.fingerprint, id).to_le_bytes();
                let data_frame = frame::has_stripe_prefix(&prefix)
                    && prefix.get(2..8) == Some(&self.fingerprint);
                let parity_frame = prefix.starts_with(b"USBPAR1\0") && prefix.get(8..16) == Some(&parity_id);
                if data_frame || parity_frame {
                    unlogged.push((member, id));
                }
            }
        }
        Ok(unlogged)
    }

    pub fn backing_inventory(&self) -> io::Result<(u64, BackingCursors)> {
        let mut total = 0u64;
        let mut cursors = BTreeMap::new();
        for (&member, root) in &self.roots {
            for entry in fs::read_dir(root)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if (name == super::LOG_NAME || name.starts_with("commit.v5-tail-"))
                    && entry.file_type()?.is_file()
                {
                    total = total.saturating_add(entry.metadata()?.len());
                }
            }
            let packs = root.join("data/packs");
            if !plain_directory(&packs).map_err(io::Error::other)? {
                continue;
            }
            for entry in fs::read_dir(packs)? {
                let entry = entry?;
                let path = entry.path();
                if entry.file_type()?.is_file() && pack_id(&path).is_some() {
                    let len = entry.metadata()?.len();
                    total = total.saturating_add(len);
                    cursors.insert((member, path), len);
                }
            }
        }
        Ok((total, cursors))
    }

    pub fn report(&self, scan: &Scan, verify: bool) -> Result<VerificationReport> {
        let head = scan.head();
        let mut report = VerificationReport {
            head_seq: head.seq,
            head_hash: hex(&head.hash),
            replica_status: scan.replicas.each_ref().map(|r| r.status.clone()),
            uncertain_tail: !scan.missing.is_empty()
                || scan.replicas.iter().any(|r| {
                    matches!(
                        r.status,
                        ReplicaStatus::TornTail
                            | ReplicaStatus::Damaged(_)
                            | ReplicaStatus::MissingMember
                    )
                }),
            ignored_tail_bytes: scan
                .replicas
                .each_ref()
                .map(|r| r.len.saturating_sub(r.end())),
            missing_members: scan.missing.clone(),
            recovered_stripes: 0,
            unprotected_groups: Vec::new(),
            inconsistent_parity: Vec::new(),
            lost_ranges: Vec::new(),
            lost_bytes: 0,
            verification_state: if verify {
                VerificationState::Verified
            } else {
                VerificationState::Unverified
            },
            status: RecoveryStatus::Degraded,
            hidden_imports: 0,
            hidden_import_bytes: 0,
            directory_sync_verified: DIRECTORY_SYNC_VERIFIED,
        };
        if let Some(incoming) = scan.view.incoming() {
            for node in scan
                .view
                .nodes
                .values()
                .filter(|node| node.parent_id == incoming)
            {
                report.hidden_imports += 1;
                report.hidden_import_bytes = report.hidden_import_bytes.saturating_add(node.size);
            }
        }
        if !verify {
            return Ok(report);
        }
        let mut missing = BTreeSet::new();
        for group in scan.view.groups.values() {
            let group_check = self.check_group(group, None);
            if group_check.recovered.is_some_and(|id| scan.view.block_live_bytes[&id] != 0) {
                report.recovered_stripes += 1;
            }
            if group_check.unprotected {
                report.unprotected_groups.push(group.group_id);
            }
            if group_check.inconsistent {
                report.inconsistent_parity.push(group.group_id);
            }
            missing.extend(group_check.missing);
        }
        if !missing.is_empty() {
            for (&file_id, ranges) in &scan.view.maps {
                if scan.view.hidden(file_id) {
                    continue;
                }
                for (&offset, mapping) in ranges {
                    if !missing.contains(&mapping.block_id) {
                        continue;
                    }
                    let len = mapping.end - offset;
                    report.lost_bytes = report.lost_bytes.checked_add(len)
                        .ok_or_else(|| invalid("loss bytes overflow"))?;
                    report.lost_ranges.push(LostRange {
                        file_id, path: scan.view.path(file_id)?, offset, len,
                        kind: LostRangeKind::Missing,
                    });
                }
            }
        }
        report.lost_ranges.sort_by_key(|r| (r.file_id, r.offset));
        let mut merged: Vec<LostRange> = Vec::new();
        for range in report.lost_ranges.drain(..) {
            if let Some(last) = merged.last_mut().filter(|last| {
                last.file_id == range.file_id && last.offset + last.len == range.offset
            }) {
                last.len += range.len;
            } else {
                merged.push(range);
            }
        }
        report.lost_ranges = merged;
        report.status = if report.lost_bytes > 0 {
            RecoveryStatus::Incomplete
        } else if report.uncertain_tail || !report.unprotected_groups.is_empty() {
            RecoveryStatus::Degraded
        } else {
            RecoveryStatus::Complete
        };
        Ok(report)
    }
}
