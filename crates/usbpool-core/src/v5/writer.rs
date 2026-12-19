use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use uuid::Uuid;

use super::codec::{self, BlockRecord, Extent, Group, Operation};
use super::index;
use super::member_io::{HubWriteLimits, MemberIoRuntime, Reclaim, WriteAppend};
use super::placement::{
    PlacementInputs, SpaceLedger, V5Placement, GROUP_LOG_BYTES, STRIPE_LOG_BYTES,
};
use super::publication::Target;
use super::replay::{CommitPlan, Index, RetiredBackings, Scan, View};
use super::storage::{pack_path, parity_frame_id, BackingCursors, Storage};
use super::{invalid, LOG_NAME};
use crate::compress::{encode_nonzero, v5_compressed_extension, CONSECUTIVE_FAILURE_LIMIT};
use crate::common::durable_fs::{write_atomic};
use crate::common::flight::{member_io_with_context, PoolFaultInfo};
use crate::mask::DOMAIN_STRIPE;
use crate::common::parity;
use crate::common::frame::{encode_pool_stripe_header, STRIPE_HEADER_LEN};
use crate::{CompressionCodec, PoolError, PoolManifest, RaidMode, Result, StoredCodec};

pub(super) const BATCH_BYTES: usize = 4 * 1024 * 1024;
pub(super) const DEFAULT_DESTAGE_BATCH_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn destage_batch_bytes() -> usize {
    std::env::var("WINUSBPOOL_DESTAGE_BATCH_MIB")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&mib| (4..=64).contains(&mib))
        .map_or(DEFAULT_DESTAGE_BATCH_BYTES, |mib| mib * 1024 * 1024)
}

pub(super) struct Writer {
    pub head: Index,
    pub index: Connection,
    pub blocked: bool,
    pub unknown: Option<Uuid>,
    pub last_fault: Option<PoolFaultInfo>,
    pub placement: V5Placement,
}

pub(super) type Stripes = BTreeMap<u64, Arc<Vec<u8>>>;
#[derive(Default)]
pub(super) struct FileStripes {
    aligned: BTreeMap<u64, Stripes>,
    pub fragments: BTreeMap<u64, Stripes>,
    pub raw_files: BTreeSet<u64>,
}

impl FileStripes {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn extend_aligned(&mut self, other: Self) {
        debug_assert!(other.fragments.is_empty() && other.raw_files.is_empty());
        for (file, mut stripes) in other.aligned {
            self.aligned.entry(file).or_default().append(&mut stripes);
        }
    }
}

impl std::ops::Deref for FileStripes {
    type Target = BTreeMap<u64, Stripes>;

    fn deref(&self) -> &Self::Target {
        &self.aligned
    }
}

impl std::ops::DerefMut for FileStripes {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.aligned
    }
}

struct PendingBlock {
    id: u64,
    plain: Arc<Vec<u8>>,
    compression: CompressionCodec,
    file_for_probe: Option<u64>,
}

#[derive(Default)]
struct PackLane {
    id: u64,
    bytes: Vec<u8>,
}

impl PackLane {
    fn finish(&mut self, blocks: &mut Vec<PendingBlock>, compression: CompressionCodec) {
        if !self.bytes.is_empty() {
            blocks.push(PendingBlock {
                id: self.id,
                plain: Arc::new(std::mem::take(&mut self.bytes)),
                compression,
                file_for_probe: None,
            });
        }
    }
}

pub(super) struct Append {
    pub member: u32,
    pub offset: u64,
    pub cursor: u64,
    pub bytes: Vec<u8>,
}

pub(super) type Appends = BTreeMap<PathBuf, Append>;
type PackAppends = BTreeMap<(u32, PathBuf), (Target, Append)>;

/// Pack writes and completion operations prepared against a planned view.
#[allow(dead_code)] // Track B consumes this interface.
pub(super) struct PreparedEpochData {
    pub ops: Vec<Operation>,
    pub writes: BTreeMap<u32, Vec<WriteAppend>>,
    pub raw_streaks: BTreeMap<u64, u8>,
    pub placement: V5Placement,
    pub group_id: u64,
    pub next_pack_id: u64,
}

impl PreparedEpochData {
    #[allow(dead_code)]
    pub fn plan(
        &mut self,
        storage: &Storage,
        manifest: &PoolManifest,
        view: &View,
    ) -> Result<CommitPlan> {
        let record = codec::Record::unpublished(std::mem::take(&mut self.ops));
        let plan = view.plan(
            &record,
            storage.stripe as u64,
            storage.roots.len(),
            manifest.raid_mode,
        );
        let codec::Body::Commit(ops) = record.body else {
            unreachable!()
        };
        self.ops = ops;
        plan
    }
}

struct PreparedPacks {
    ops: Vec<Operation>,
    packs: PackAppends,
    raw_streaks: BTreeMap<u64, u8>,
    placement: V5Placement,
    group_id: u64,
}

enum EncodedFrame {
    Data(EncodedBlock),
    Parity {
        stored_len: u32,
        hash: codec::Hash,
        frame: Vec<u8>,
    },
}

struct EncodedBlock {
    record: BlockRecord,
    frame: Vec<u8>,
}

fn parallel_map<T: Send>(len: usize, work: impl Fn(usize) -> Result<T> + Sync) -> Result<Vec<T>> {
    let workers = thread::available_parallelism()
        .map_or(1, |cores| cores.get())
        .min(8)
        .min(len);
    if workers == 1 || len <= 1 {
        return (0..len).map(work).collect();
    }
    thread::scope(|scope| {
        let work = &work;
        let mut jobs = Vec::new();
        for start in 0..workers {
            jobs.push(scope.spawn(move || {
                (start..len)
                    .step_by(workers)
                    .map(work)
                    .collect::<Result<Vec<_>>>()
            }));
        }
        let mut results = (0..len).map(|_| None).collect::<Vec<_>>();
        for (start, job) in jobs.into_iter().enumerate() {
            for (index, value) in (start..len).step_by(workers).zip(job.join().unwrap()?) {
                results[index] = Some(value);
            }
        }
        Ok(results.into_iter().map(Option::unwrap).collect())
    })
}

fn incompressible_pack(bytes: &[u8]) -> bool {
    const SAMPLE: usize = 1024;
    // Check several regions before skipping compression for a mixed-file pack.
    bytes.len() >= 16 * SAMPLE
        && [0, (bytes.len() - SAMPLE) / 2, bytes.len() - SAMPLE]
            .into_iter()
            .all(|start| lz4_flex::block::compress(&bytes[start..start + SAMPLE]).len() >= SAMPLE)
}

impl Writer {
    pub fn block(&mut self, storage: &Storage, error: &PoolError) {
        self.blocked = true;
        if self.last_fault.is_none() {
            storage.publication.flight.capture_fault(&error.to_string());
            self.last_fault = Some(PoolFaultInfo::from_error(error));
        }
    }

    pub fn commit(
        &mut self,
        storage: &Storage,
        manifest: &PoolManifest,
        view: &RwLock<View>,
        tx: Uuid,
        mut ops: Vec<Operation>,
        file_stripes: FileStripes,
        raw_streaks: &BTreeMap<u64, u8>,
        timeout: Duration,
        before_log: impl FnOnce(codec::Hash) -> Result<()>,
    ) -> Result<(
        BTreeMap<u64, u8>,
        BackingCursors,
        BTreeSet<super::replay::PackKey>,
        u64,
    )> {
        if self.blocked {
            return Err(PoolError::PoolFaulted(
                "v5 publisher requires reopening".into(),
            ));
        }
        self.require_members(storage, timeout)?;
        let prepared = {
            let guard = view.read().unwrap_or_else(|e| e.into_inner());
            Self::prepare(
                storage,
                manifest,
                &guard,
                self.head,
                &self.placement,
                tx,
                &mut ops,
                file_stripes,
                raw_streaks,
                None,
                0,
            )
        };
        let (record, bytes, plan, data, parity, updated_raw_streaks, placement) = prepared
            .inspect_err(|error| {
                if PoolFaultInfo::from_error(error).member_id.is_some() {
                    self.block(storage, error);
                }
            })?;
        let io = runtime(storage);
        let hubs = io.limits();
        let mut cursors = BTreeMap::new();
        if !data.is_empty() || !parity.is_empty() {
            let timeout = append_timeout(
                timeout,
                &hubs,
                data.values()
                    .chain(parity.values())
                    .map(|append| (append.member, append.bytes.len())),
            );
            let mut by_member = BTreeMap::<u32, Vec<WriteAppend>>::new();
            for (target, appends) in [(Target::Data, data), (Target::Parity, parity)] {
                for (path, append) in appends {
                    cursors.insert((append.member, path.clone()), append.cursor);
                    by_member
                        .entry(append.member)
                        .or_default()
                        .push(WriteAppend {
                            target,
                            path,
                            expected_offset: append.offset,
                            bytes: append.bytes,
                        });
                }
            }
            let tickets = by_member
                .into_iter()
                .map(|(member, writes)| io.write_batch(member, writes));
            if let Err(error) = io.wait_all(tickets, timeout) {
                let reason = PoolError::NotCommitted(Box::new(error.reason));
                if error.unfinished || PoolFaultInfo::from_error(&reason).member_id.is_some() {
                    self.block(storage, &reason);
                }
                return Err(reason);
            }
        }
        self.require_members(storage, timeout)?;
        if let Err(error) = before_log(self.head.hash) {
            self.block(storage, &error);
            return Err(error);
        }
        let retired_packs = plan.retired_packs.clone();
        let committed_bytes = self.publish(storage, view, tx, record, bytes, plan, timeout)?;
        self.placement = placement;
        Ok((updated_raw_streaks, cursors, retired_packs, committed_bytes))
    }

    pub fn publish(
        &mut self,
        storage: &Storage,
        view: &RwLock<View>,
        tx: Uuid,
        record: codec::Record,
        bytes: Vec<u8>,
        plan: CommitPlan,
        timeout: Duration,
    ) -> Result<u64> {
        let io = runtime(storage);
        let hubs = io.limits();
        let log_end = codec::end(self.head.end, bytes.len() as u64)?;
        let entry = Index {
            start: self.head.end,
            end: log_end,
            seq: record.header.seq,
            tx_id: tx,
            hash: record.hash,
        };
        let log_ids = super::log_members(storage.roots.len());
        let offset = self.head.end;
        let timeout = append_timeout(timeout, &hubs, log_ids.iter().map(|&id| (id, bytes.len())));
        let bytes = Arc::new(bytes);
        let tickets = log_ids.iter().map(|&id| {
            io.log(
                id,
                storage.root(id)?.join(LOG_NAME),
                offset,
                Arc::clone(&bytes),
            )
        });
        let result = io
            .wait_all(tickets, timeout)
            .map_err(|error| error.reason)
            .and_then(|()| {
                let guard = view.read().unwrap_or_else(|e| e.into_inner());
                storage.publication.sqlite(Target::Index, || {
                    index::publish_plan(&mut self.index, &record, entry, &guard, &plan)
                })
            });
        if let Err(source) = result {
            self.unknown = Some(tx);
            let error = PoolError::OutcomeUnknown {
                tx_id: tx,
                source: Box::new(source),
            };
            self.block(storage, &error);
            return Err(error);
        }
        self.head = entry;
        view
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .apply_plan(plan);
        storage.publication.published();
        // Extents describe logical payload, including partial and zero writes.
        // A cleared range has no extents and contributes no bytes.
        let codec::Body::Commit(ops) = &record.body else {
            unreachable!("writer publishes only commit records");
        };
        let committed_bytes = ops
            .iter()
            .filter_map(|op| match op {
                Operation::SetExtents { extents, .. } => Some(extents),
                _ => None,
            })
            .flatten()
            .map(|extent| extent.len)
            .sum();
        Ok(committed_bytes)
    }

    // Called after both completion logs and the local index agree.
    // On reopen, re-sync even apparently clean logs: the previous process may
    // have exited after write but before sync.
    pub fn reclaim(
        &mut self,
        storage: &Storage,
        retired: RetiredBackings,
        timeout: Duration,
    ) -> Result<()> {
        if retired.is_empty() {
            return Ok(());
        }
        self.require_members(storage, timeout)?;
        let io = runtime(storage);
        let started = Instant::now();
        let result = (|| {
            // Every recovery replica must be durable before any member reclaims
            // storage that the prior committed view might still reference.
            let tickets = super::log_members(storage.roots.len()).iter()
                .map(|&id| io.reclaim(id, Reclaim::SyncLog { end: self.head.end }));
            io.wait_all(tickets, timeout)?;
            let mut by_member = BTreeMap::<u32, Vec<u64>>::new();
            for (member, pack) in retired.packs {
                by_member.entry(u32::from(member)).or_default().push(pack);
            }
            let tickets = by_member.into_iter().map(|(id, packs)| io.reclaim(id, Reclaim::Backings { packs }));
            io.wait_all(tickets, timeout.saturating_sub(started.elapsed()))
        })();
        if let Err(error) = result {
            // The deletion is already committed. Never let a late truncate
            // race another append. Reopen replays the same idempotent work.
            self.block(storage, &error.reason);
            return Err(PoolError::PoolFaulted(format!(
                "v5 deletion committed, space reclaim incomplete: {}",
                error.reason
            )));
        }
        Ok(())
    }

    pub fn require_members(&mut self, storage: &Storage, timeout: Duration) -> Result<()> {
        let io = runtime(storage);
        let tickets = storage.roots.keys().map(|&id| io.check(id));
        let check_timeout = if timeout >= Duration::from_secs(5)
            && storage.roots.keys().any(|&id| io.is_syncing(id))
        {
            timeout.max(Duration::from_secs(60))
        } else {
            timeout
        };
        if let Err(failure) = io.wait_all(tickets, check_timeout) {
            let error = PoolError::NotCommitted(Box::new(failure.reason));
            self.block(storage, &error);
            return Err(error);
        }
        Ok(())
    }

    pub fn prepare(
        storage: &Storage,
        manifest: &PoolManifest,
        view: &View,
        head: Index,
        placement: &V5Placement,
        tx: Uuid,
        ops: &mut Vec<Operation>,
        file_stripes: FileStripes,
        raw_streaks: &BTreeMap<u64, u8>,
        cursors: Option<&BackingCursors>,
        unpublished_logs: u64,
    ) -> Result<(
        codec::Record,
        Vec<u8>,
        CommitPlan,
        Appends,
        Appends,
        BTreeMap<u64, u8>,
        V5Placement,
    )> {
        let PreparedPacks {
            ops: prepared_ops,
            packs,
            raw_streaks,
            placement,
            ..
        } = Self::prepare_data(
            storage,
            manifest,
            view,
            placement,
            std::mem::take(ops),
            file_stripes,
            raw_streaks,
            cursors,
            unpublished_logs,
        )?;
        *ops = prepared_ops;
        let seq = codec::end(head.seq, 1)?;
        let pool_id =
            Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
        let bytes = codec::encode_commit(pool_id, seq, tx, head.hash, ops, storage.mask)?;
        codec::end(head.end, bytes.len() as u64)?;
        let record = codec::decode(&bytes, storage.mask)?;
        let count = storage.roots.len();
        let plan = view.plan(&record, storage.stripe as u64, count, manifest.raid_mode)?;
        for &id in super::log_members(count)
            .iter()
            .filter(|_| cursors.is_none())
        {
            let path = storage.root(id)?.join(LOG_NAME);
            if runtime(storage).backing_len(id, &path, "v5_log")? != head.end {
                return Err(member_error(
                    id,
                    "v5_log",
                    false,
                    invalid("log length changed before publication"),
                ));
            }
        }
        let mut data = Appends::new();
        let mut parity = Appends::new();
        // A mixed pack uses its first frame's I/O target for the write and sync.
        for ((_, path), (target, append)) in packs {
            match target {
                Target::Data => data.insert(path, append),
                Target::Parity => parity.insert(path, append),
                _ => unreachable!(),
            };
        }
        Ok((record, bytes, plan, data, parity, raw_streaks, placement))
    }

    /// Prepare WriteBack data and completion operations before the log head is known.
    #[allow(dead_code)] // Called by the Track B epoch coordinator.
    pub fn prepare_epoch_data(
        storage: &Storage,
        manifest: &PoolManifest,
        view: &View,
        placement: &V5Placement,
        ops: Vec<Operation>,
        file_stripes: FileStripes,
        raw_streaks: &BTreeMap<u64, u8>,
        cursors: &BackingCursors,
        unpublished_logs: u64,
    ) -> Result<PreparedEpochData> {
        let PreparedPacks {
            ops,
            packs,
            raw_streaks,
            placement,
            group_id,
        } = Self::prepare_data(
            storage,
            manifest,
            view,
            placement,
            ops,
            file_stripes,
            raw_streaks,
            Some(cursors),
            unpublished_logs,
        )?;
        let mut writes = BTreeMap::<_, Vec<_>>::new();
        for ((member, path), (target, append)) in packs {
            writes.entry(member).or_default().push(WriteAppend {
                target,
                path,
                expected_offset: append.offset,
                bytes: append.bytes,
            });
        }
        Ok(PreparedEpochData {
            ops,
            writes,
            raw_streaks,
            placement,
            group_id,
            next_pack_id: group_id + 1,
        })
    }

    fn prepare_data(
        storage: &Storage,
        manifest: &PoolManifest,
        view: &View,
        placement: &V5Placement,
        mut ops: Vec<Operation>,
        file_stripes: FileStripes,
        raw_streaks: &BTreeMap<u64, u8>,
        cursors: Option<&BackingCursors>,
        unpublished_logs: u64,
    ) -> Result<PreparedPacks> {
        let count = storage.roots.len();
        let is_raid0 = manifest.raid_mode == RaidMode::Raid0;
        let mut placement = placement.clone();
        let mut ledger = SpaceLedger {
            members: if cursors.is_some() {
                storage.cached_member_space(manifest.reserve_percent)?
            } else {
                storage.member_space(manifest.reserve_percent, true)?
            },
            log_budget: 0,
        };
        for &id in super::log_members(count) {
            ledger
                .members
                .get_mut(&id)
                .unwrap()
                .charge_unpublished_logs(unpublished_logs);
        }
        let mut packs = PackAppends::new();
        let mut group_id = view.max_group;
        let mut updated_raw_streaks = BTreeMap::new();
        let mut fragments = file_stripes.fragments;
        for (file, stripes) in file_stripes.aligned {
            let file_fragments = fragments.entry(file).or_default();
            for (idx, plain) in stripes {
                let offset = idx
                    .checked_mul(storage.stripe as u64)
                    .ok_or_else(|| invalid("file offset overflow"))?;
                if file_fragments.insert(offset, plain).is_some() {
                    return Err(invalid("duplicate prepared extent"));
                }
            }
        }
        if !fragments.is_empty() {
            let nodes: BTreeMap<_, _> = ops
                .iter()
                .filter_map(|op| match op {
                    Operation::Node(node) => Some((node.id, (node.name.clone(), node.size))),
                    _ => None,
                })
                .collect();
            let node_for = |file| {
                nodes
                    .get(&file)
                    .map(|(name, size)| (name.as_str(), *size))
                    .or_else(|| {
                        view.nodes
                            .get(&file)
                            .map(|node| (node.name.as_str(), node.size))
                    })
                    .ok_or_else(|| invalid("prepared extent without file"))
            };
            let mut blocks = Vec::new();
            let mut lanes = [PackLane::default(), PackLane::default()];
            let mut block_id = view.max_block;
            for (file, pieces) in fragments {
                let (name, size) = node_for(file)?;
                let lane_idx = usize::from(
                    v5_compressed_extension(name) || file_stripes.raw_files.contains(&file),
                );
                let compression = if lane_idx == 0 {
                    manifest.compression
                } else {
                    CompressionCodec::None
                };
                for (offset, mut plain) in pieces {
                    let valid = size.saturating_sub(offset).min(plain.len() as u64) as usize;
                    if valid == 0 || valid > storage.stripe {
                        return Err(invalid("invalid prepared extent length"));
                    }
                    let mut extents = Vec::new();
                    if plain[..valid].iter().any(|&byte| byte != 0) {
                        if valid == storage.stripe {
                            block_id = codec::end(block_id, 1)?;
                            blocks.push(PendingBlock {
                                id: block_id,
                                plain,
                                compression,
                                file_for_probe: Some(file)
                                    .filter(|_| compression != CompressionCodec::None),
                            });
                            extents.push(Extent {
                                file_offset: offset,
                                len: valid as u64,
                                block_id,
                                offset_in_block: 0,
                            });
                        } else {
                            Arc::make_mut(&mut plain).truncate(valid);
                            let lane = &mut lanes[lane_idx];
                            let mut written = 0;
                            while written < valid {
                                if lane.bytes.is_empty() {
                                    block_id = codec::end(block_id, 1)?;
                                    lane.id = block_id;
                                }
                                let in_block = lane.bytes.len();
                                let len = (storage.stripe - in_block).min(valid - written);
                                lane.bytes.extend_from_slice(&plain[written..written + len]);
                                extents.push(Extent {
                                    file_offset: offset + written as u64,
                                    len: len as u64,
                                    block_id: lane.id,
                                    offset_in_block: in_block as u32,
                                });
                                written += len;
                                if lane.bytes.len() == storage.stripe {
                                    lane.finish(&mut blocks, compression);
                                }
                            }
                        }
                    } else {
                        extents.push(Extent {
                            file_offset: offset,
                            len: valid as u64,
                            block_id: 0,
                            offset_in_block: 0,
                        });
                    }
                    ops.push(Operation::SetExtents {
                        file_id: file,
                        range_start: offset,
                        range_end: codec::end(offset, valid as u64)?,
                        extents,
                    });
                }
            }
            lanes[0].finish(&mut blocks, manifest.compression);
            lanes[1].finish(&mut blocks, CompressionCodec::None);
            blocks.sort_unstable_by_key(|block| block.id);
            let metadata_bytes = if ops.is_empty() {
                codec::OVERHEAD
            } else {
                codec::commit_len(&ops)?
            };
            ledger.log_budget = metadata_bytes as u64
                + blocks.len() as u64 * (GROUP_LOG_BYTES + STRIPE_LOG_BYTES + 12);
            let mut inputs = PlacementInputs::new(
                manifest.raid_mode,
                storage.stripe as u64,
                storage.placement_metrics(),
                storage.placement_hubs(),
            );
            let commit_pack_id = codec::end(group_id, 1)?;
            let mut groups = Vec::new();
            let mut start = 0;
            while start < blocks.len() {
                let selected = placement.select(&mut ledger, &mut inputs, blocks.len() - start)?;
                group_id = codec::end(group_id, 1)?;
                let end = start + selected.data.len();
                groups.push((group_id, selected, start..end));
                start = end;
            }
            codec::end(view.max_generation, blocks.len() as u64)?;

            let level = if cursors.is_some() {
                1
            } else {
                manifest.compression_level
            };
            let compressed = parallel_map(blocks.len(), |idx| {
                let block = &blocks[idx];
                let known_raw = block.file_for_probe.is_some_and(|file| {
                    raw_streaks.get(&file).copied().unwrap_or(0) >= CONSECUTIVE_FAILURE_LIMIT
                });
                let skip = known_raw
                    || (cursors.is_some()
                        && block.file_for_probe.is_none()
                        && block.compression != CompressionCodec::None
                        && incompressible_pack(&block.plain));
                let mut failures = 0;
                let (codec, bytes) =
                    encode_nonzero(&block.plain, block.compression, level, skip, &mut failures)?;
                Ok((
                    codec,
                    match bytes {
                        Cow::Borrowed(_) => None,
                        Cow::Owned(bytes) => Some(bytes),
                    },
                ))
            })?;
            // Reconcile the speculative compressions in block order to preserve each file's backoff.
            let compressed = blocks
                .iter()
                .zip(compressed)
                .map(|(block, result)| {
                    let Some(file) = block.file_for_probe else {
                        return result;
                    };
                    let streak = updated_raw_streaks
                        .entry(file)
                        .or_insert_with(|| raw_streaks.get(&file).copied().unwrap_or(0));
                    if *streak >= CONSECUTIVE_FAILURE_LIMIT {
                        return (StoredCodec::Raw, None);
                    }
                    *streak = if result.1.is_some() { 0 } else { *streak + 1 };
                    result
                })
                .collect::<Vec<_>>();

            let parity_work = if is_raid0 { 0 } else { groups.len() };
            let mut encoded = parallel_map(blocks.len() + parity_work, |idx| {
                if idx >= blocks.len() {
                    let (id, _, range) = &groups[idx - blocks.len()];
                    let mut plain = Vec::new();
                    for block in &blocks[range.clone()] {
                        plain.resize(plain.len().max(block.plain.len()), 0);
                        parity::xor_into(&mut plain[..block.plain.len()], &block.plain);
                    }
                    let trimmed = plain.iter().rposition(|&b| b != 0).map_or(0, |idx| idx + 1);
                    plain.truncate(trimmed);
                    let frame = parity::Group {
                        id: parity_frame_id(storage.fingerprint, *id),
                        size: trimmed,
                        crc: 0,
                    }
                    .frame(plain, storage.mask);
                    return Ok(EncodedFrame::Parity {
                        stored_len: trimmed as u32,
                        hash: codec::digest(&frame),
                        frame,
                    });
                }

                let block = &blocks[idx];
                let (stored_codec, compressed) = &compressed[idx];
                let payload = compressed.as_deref().unwrap_or(&block.plain);
                let stored_len = payload.len();
                let generation = view.max_generation + idx as u64 + 1;
                let mut frame = Vec::with_capacity(STRIPE_HEADER_LEN + stored_len);
                frame.resize(STRIPE_HEADER_LEN, 0);
                frame.extend_from_slice(payload);
                if let Some(mask) = storage.mask {
                    mask.apply(
                        DOMAIN_STRIPE,
                        block.id,
                        0,
                        0,
                        &mut frame[STRIPE_HEADER_LEN..],
                    );
                }
                let header = encode_pool_stripe_header(
                    storage.fingerprint,
                    block.id,
                    0,
                    generation,
                    *stored_codec,
                    storage.mask.is_some(),
                    &frame[STRIPE_HEADER_LEN..],
                );
                frame[..STRIPE_HEADER_LEN].copy_from_slice(&header);
                Ok(EncodedFrame::Data(EncodedBlock {
                    record: BlockRecord {
                        block_id: block.id,
                        write_gen: generation,
                        member_id: 0,
                        pack_id: commit_pack_id,
                        codec: *stored_codec,
                        valid_len: block.plain.len() as u32,
                        stored_len: stored_len as u32,
                        payload_offset: 0,
                        frame_hash: codec::digest(&frame),
                        plain_hash: codec::digest(&block.plain),
                    },
                    frame,
                }))
            })?;

            let mut parity_frames = encoded.split_off(blocks.len()).into_iter();
            let mut data_frames = encoded.into_iter();
            for (group_id, selected, _) in groups {
                let mut entries = Vec::with_capacity(selected.data.len());
                for (member, frame) in selected.data.into_iter().zip(data_frames.by_ref()) {
                    let EncodedFrame::Data(EncodedBlock { mut record, frame }) = frame else {
                        unreachable!()
                    };
                    let append = get_append(
                        storage,
                        &mut packs,
                        pack_path(storage.root(member)?, commit_pack_id),
                        member,
                        Target::Data,
                        cursors,
                    )?;
                    record.member_id = member as u16;
                    record.payload_offset = codec::end(append.cursor, STRIPE_HEADER_LEN as u64)?;
                    append.cursor = codec::end(append.cursor, frame.len() as u64)?;
                    append.bytes.extend(frame);
                    entries.push(record);
                }
                let (parity_offset, parity_stored_len, parity_frame_hash) = if is_raid0 {
                    (0, 0, [0; 32])
                } else {
                    let Some(EncodedFrame::Parity {
                        stored_len,
                        hash,
                        frame,
                    }) = parity_frames.next()
                    else {
                        unreachable!()
                    };
                    let member = selected.parity;
                    let append = get_append(
                        storage,
                        &mut packs,
                        pack_path(storage.root(member)?, commit_pack_id),
                        member,
                        Target::Parity,
                        cursors,
                    )?;
                    let offset = append.cursor;
                    append.cursor = codec::end(offset, frame.len() as u64)?;
                    append.bytes.extend(frame);
                    (offset, stored_len, hash)
                };
                ops.push(Operation::Group(Group {
                    group_id,
                    parity_member: selected.parity,
                    parity_offset,
                    parity_codec: StoredCodec::Raw,
                    parity_stored_len,
                    parity_frame_hash,
                    blocks: entries,
                }));
            }
        }
        ops.sort_by_key(Operation::order_key);
        ledger.settle(
            codec::commit_len(&ops)? as u64,
            packs
                .values()
                .map(|(_, append)| (append.member, append.cursor - append.offset)),
        )?;
        Ok(PreparedPacks {
            ops,
            packs,
            raw_streaks: updated_raw_streaks,
            placement,
            group_id,
        })
    }
}

fn runtime(storage: &Storage) -> &MemberIoRuntime {
    storage
        .io
        .as_deref()
        .expect("v5 writer requires live member workers")
}

fn initial_cursor(
    storage: &Storage,
    path: &Path,
    member: u32,
    op: &'static str,
    cursors: Option<&BackingCursors>,
) -> Result<u64> {
    match cursors {
        Some(cursors) => Ok(cursors
            .get(&(member, path.to_path_buf()))
            .copied()
            .unwrap_or(0)),
        None => runtime(storage).backing_len(member, path, op),
    }
}

fn get_append<'a>(
    storage: &Storage,
    appends: &'a mut PackAppends,
    path: PathBuf,
    member: u32,
    target: Target,
    cursors: Option<&BackingCursors>,
) -> Result<&'a mut Append> {
    use std::collections::btree_map::Entry;
    let entry = match appends.entry((member, path)) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => {
            let op = match target {
                Target::Data => "v5_data",
                Target::Parity => "v5_parity",
                _ => unreachable!(),
            };
            let offset = initial_cursor(storage, &entry.key().1, member, op, cursors)?;
            entry.insert((target, Append {
                member,
                offset,
                cursor: offset,
                bytes: Vec::new(),
            }))
        }
    };
    Ok(&mut entry.1)
}

pub(super) fn plain_directory(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(info) if info.is_dir() => {
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
                if info.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    return Err(invalid("unexpected reparse point during v5 reclaim"));
                }
            }
            Ok(true)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Ok(_) => Err(invalid("invalid v5 backing directory")),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn remove_shard(path: &Path) -> Result<u64> {
    match fs::symlink_metadata(path) {
        Ok(info) if info.is_file() => {
            let len = info.len();
            fs::remove_file(path)?;
            Ok(len)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
        Ok(_) => Err(invalid("invalid v5 shard file")),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn backing_len(path: &Path) -> io::Result<u64> {
    match fs::symlink_metadata(path) {
        Ok(info) if info.is_file() => Ok(info.len()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected regular v5 backing file",
        )),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(err),
    }
}

pub(super) fn append_timeout(
    base: Duration,
    hubs: &HubWriteLimits,
    appends: impl Iterator<Item = (u32, usize)>,
) -> Duration {
    if base < Duration::from_secs(5) {
        return base;
    }
    let mut work = BTreeMap::<u32, u64>::new();
    for (member, bytes) in appends {
        // Allow one second per file plus one second per MiB written by a member.
        *work.entry(member).or_default() += 1 + (bytes as u64).div_ceil(1024 * 1024);
    }
    let mut hub_work = BTreeMap::<u32, u64>::new();
    let mut extra = 0;
    for (member, seconds) in work {
        extra = extra.max(seconds);
        if let Some(hub) = hubs
            .member_hubs
            .get(&member)
            .filter(|hub| hubs.limits.contains_key(hub))
        {
            *hub_work.entry(*hub).or_default() += seconds;
        }
    }
    for (hub, seconds) in hub_work {
        extra = extra.max(seconds.div_ceil(hubs.limits[&hub].max(1) as u64));
    }
    base.max(Duration::from_secs(45))
        .saturating_add(Duration::from_secs(extra))
        .min(Duration::from_secs(120))
}

pub(super) fn member_error(member: u32, op: &str, sync: bool, error: PoolError) -> PoolError {
    use crate::MemberOp;

    let operation = match op {
        _ if sync => MemberOp::Sync,
        "v5_read" => MemberOp::Read,
        "v5_member_check" => MemberOp::Probe,
        "v5_data" | "v5_parity" | "v5_log" => MemberOp::Write,
        "v5_reclaim" => MemberOp::Directory,
        _ => MemberOp::Other,
    };
    let error = match error {
        error @ PoolError::MemberIo { .. } => return error,
        PoolError::Io(source) if source.raw_os_error().is_some() => {
            #[cfg(windows)]
            if source.raw_os_error()
                == Some(windows_sys::Win32::Foundation::ERROR_MEDIA_CHANGED as i32)
            {
                return PoolError::MemberIo {
                    member_id: member,
                    op: operation,
                    disconnected: true,
                    source,
                };
            }
            return member_io_with_context(member, operation, source);
        }
        error => error,
    };
    let kind = error.io_error().map_or(io::ErrorKind::Other, io::Error::kind);
    let op = op.replace('_', " ");
    let phase = if sync { " sync" } else { "" };
    member_io_with_context(
        member,
        operation,
        io::Error::new(kind, format!("{op}{phase}: {error}")),
    )
}

pub(super) fn repair(scan: &Scan) -> Result<()> {
    if !scan.repairable() {
        return Err(PoolError::InvalidPoolState("repair damaged completion logs".into()));
    }
    let source_id = scan.selected;
    let source = &scan.replicas[source_id];
    let destination = &scan.replicas[1 - source_id];
    let single_replica = source.path == destination.path;
    let mut originals = Vec::new();
    let targets: &[&super::replay::Replica] = if single_replica {
        &[source]
    } else {
        &[source, destination]
    };
    for &replica in targets {
        let mut original = replica.len.to_le_bytes().to_vec();
        if replica.len > replica.end() {
            let mut file = File::open(&replica.path)?;
            file.seek(SeekFrom::Start(replica.end()))?;
            file.take(replica.len - replica.end())
                .read_to_end(&mut original)?;
        }
        originals.push((
            replica
                .path
                .with_extension(format!("v5-tail-{}", Uuid::new_v4())),
            original,
        ));
    }
    for (path, data) in originals {
        write_atomic(&path, &data, false)?;
    }
    if !single_replica {
        if destination.len != source.end() || destination.end() != source.end() {
            let mut source_file = File::open(&source.path)?;
            source_file.seek(SeekFrom::Start(destination.end()))?;
            let mut output = OpenOptions::new().write(true).open(&destination.path)?;
            output.set_len(destination.end())?;
            output.seek(SeekFrom::Start(destination.end()))?;
            let copied = io::copy(
                &mut source_file.take(source.end() - destination.end()),
                &mut output,
            )?;
            if copied != source.end() - destination.end() {
                return Err(invalid("short replica copy"));
            }
            output.sync_all()?;
            output.seek(SeekFrom::Start(0))?;
            let mut original = File::open(&source.path)?.take(source.end());
            let mut verified = File::open(&destination.path)?;
            let mut bytes = [0; 65536];
            let mut copy = [0; 65536];
            loop {
                let len = original.read(&mut bytes)?;
                if len == 0 {
                    break;
                }
                verified.read_exact(&mut copy[..len])?;
                if bytes[..len] != copy[..len] {
                    return Err(invalid("replica verification failed"));
                }
            }
        } else {
            // A previously complete destination must be durable before truncating the source.
            OpenOptions::new()
                .write(true)
                .open(&destination.path)?
                .sync_all()?;
        }
    }
    if source.len != source.end() {
        let output = OpenOptions::new().write(true).open(&source.path)?;
        output.set_len(source.end())?;
        output.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod speed_tests {
    use super::*;
    #[test]
    fn append_deadline_scales_and_preserves_short_overrides() {
        // Production deadlines allow a slow USB sync while test overrides
        // still fence a stuck worker on the exact requested deadline.
        let hubs = HubWriteLimits::default();
        let append = Append {
            member: 0,
            offset: 0,
            cursor: 0,
            bytes: vec![0; 1024],
        };
        let appends = || std::iter::repeat_n((append.member, append.bytes.len()), 32);
        assert_eq!(
            append_timeout(Duration::from_millis(150), &hubs, appends()),
            Duration::from_millis(150)
        );
        assert_eq!(
            append_timeout(Duration::from_secs(15), &hubs, appends()),
            Duration::from_secs(109)
        );
        assert_eq!(
            append_timeout(Duration::from_secs(5), &hubs, std::iter::empty()),
            Duration::from_secs(45)
        );
        assert_eq!(
            append_timeout(Duration::from_secs(15), &hubs, appends().chain(appends())),
            Duration::from_secs(120)
        );
        assert!(
            append_timeout(
                Duration::from_secs(15),
                &hubs,
                std::iter::once((append.member, append.bytes.len()))
            ) > Duration::from_secs(15)
        );
    }
}
