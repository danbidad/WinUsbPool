//! Coordination of the local metadata, stage, and per-member storage workers.
pub mod diagnostics;
mod lifecycle;
mod namespace;
mod read;
mod snapshot;
mod space;
mod write_drain;
mod writeback;

pub(crate) use lifecycle::{open_lock, remove_db};
pub(crate) use snapshot::restore_snapshot;

#[cfg(all(test, windows))]
use lifecycle::{block_setting, UsbEvidence, EVIDENCE_KEY, REPLACEMENT_KEY};
use namespace::NodeCache;
use write_drain::{queue_cleanup, queue_size_cleanup};
use space::{change_mask, release_runs};
use diagnostics::{BatchSize, TimingRow, Timings};

use super::{
    allocator::{
        layout, slab_row_mask, MemberCapacity, Slab, SlabAllocator, SlabKind, SlabLayout, SlabState,
    },
    compaction::V6ScrubReport,
    invalid,
    member_spill::{MemberWriteScheduler, PendingPiece, PieceStorage, RowKey, SpillStore},
    meta_db::{self, ExtentRun, MetaDb, Node, SyncMode, META_DB_FILE},
    redo::{
        RedoJournal, RedoKind, RedoMemberWrite, RedoRecord, REDO_FILE,
        REDO_FLAG_MIRROR_SCRUB_REPAIR,
    },
    seq_writer::SequentialStreamTracker,
    slab_io::{
        Completion, HubWriteLimiter, IoPriority, SlabIoRuntime, SlabMember, DEFAULT_HANDLE_CACHE,
    },
    stage::{DirtyCluster, StageStore, STAGE_FILE},
    superblock::{member_uuids_hash, MemberRoot, SuperblockV6},
    CLUSTER_SIZE, META_SNAPSHOT_FILE, SLAB_DISK_BYTES, SLAB_STRIPES, SUPERBLOCK_FILE,
};
use crate::{
    common::{
        durable_fs::{
            canonicalize, check_meta_dir_overlap, disk_space, rename_durable, sync_parent,
        },
        flight::{IoFlightRecorder, IoFlightSnapshot, IoTraceEvent, IoTracePhase, PoolFaultInfo},
        model::{name_key, now_ns, path_parts, remove_if_present, valid_name},
        space::{MemberSpace, SpaceReservation, SpaceReservationGuard, SpaceReservationLedger},
    },
    CacheMode, FileEntry, MemberOp, NodeKind, PoolError, PoolStatsSnapshot, RaidMode, Result,
    ShutdownReport, VolumeSpace,
};
use rusqlite::{params, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io,
    num::NonZeroUsize,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Condvar, Mutex, MutexGuard, Weak,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const WB_INTENT_WINDOW: usize = 64;
const WB_ADMISSION_ROWS: usize = 4;
const WB_SMALL_DEADLINE: Duration = Duration::from_millis(500);
const WB_ASSEMBLY_HEADROOM: u64 = 2 * super::STRIPE_SIZE as u64;
const WB_EPOCH_BLOCK: u64 = 10_000;
const WB_FLUSH_BYTES: u64 = 16 * 1024 * 1024;
const WB_FLUSH_IDLE: Duration = Duration::from_secs(2);
const WB_IO_TIMEOUT: Duration = Duration::from_secs(30);

const CLUSTER: u64 = CLUSTER_SIZE as u64;
const ROOT: u64 = 1;
const SLOTS_PER_ROW: u32 = 128;
const SQLITE_END: u64 = i64::MAX as u64;
const DRAIN_IDLE: Duration = Duration::from_secs(4);
const WT_DRAIN_BATCH_BYTES: u64 = 4 * 1024 * 1024;
const WT_DRAIN_BACKPRESSURE_BYTES: u64 = 8 * 1024 * 1024;
const WT_DRAIN_IDLE: Duration = Duration::from_millis(500);
const WT_DRAIN_POLL: Duration = Duration::from_millis(100);
const DRAIN_CLUSTER_LIMIT: usize = WT_DRAIN_BATCH_BYTES as usize / CLUSTER_SIZE;
const FLUSH_BATCH_ROWS: usize = 16;
const MAX_UNFLUSHED_ROWS: usize = 64;
const BACKUP_INTERVAL: Duration = Duration::from_secs(15 * 60);
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct V6PoolConfig {
    pub pool_name: String,
    pub raid_mode: RaidMode,
    pub member_quota_bytes: Option<u64>,
    #[serde(default)]
    pub member_quotas_bytes: BTreeMap<u32, u64>,
    pub max_cache_bytes: u64,
}

impl Default for V6PoolConfig {
    fn default() -> Self {
        Self {
            pool_name: "USB Pool".into(),
            raid_mode: RaidMode::Raid5,
            member_quota_bytes: None,
            member_quotas_bytes: BTreeMap::new(),
            max_cache_bytes: 256 * 1024 * 1024,
        }
    }
}

impl V6PoolConfig {
    fn member_quota(&self, member_id: u32) -> Option<u64> {
        self.member_quotas_bytes
            .get(&member_id)
            .copied()
            .or(self.member_quota_bytes)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct V6OpenOptions {
    pub read_only: bool,
    pub auto_backup_snapshot: bool,
}

pub struct V6Pool {
    inner: Arc<Inner>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    shutdown: Mutex<()>,
}

struct Inner {
    timings: Option<Arc<Timings>>,
    state: Mutex<Option<State>>,
    scheduler: Arc<MemberWriteScheduler>,
    drain_lock: Mutex<()>,
    drain_done: Condvar,
    drain_wake: (Mutex<bool>, Condvar),
    flight: Arc<IoFlightRecorder>,
    foreground_writes: AtomicUsize,
}

struct ForegroundWrite<'a>(&'a AtomicUsize);

impl Drop for ForegroundWrite<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

type DiagnosticMounts = BTreeMap<(String, PathBuf), Weak<Inner>>;
static DIAGNOSTIC_MOUNTS: Mutex<DiagnosticMounts> = Mutex::new(BTreeMap::new());

#[derive(Serialize)]
pub struct DiagnosticSnapshot {
    pub cache_mode: CacheMode,
    pub staged_bytes: u64,
    pub dirty_write_intent_rows: u64,
    pub unflushed_rows: usize,
    pub inflight_rows: usize,
    pub flushing_files: usize,
    pub draining_files: usize,
    pub redo_in_flight: bool,
    pub pending: bool,
    pub operations: Vec<TimingRow>,
}

/// Read the mounted pool's gauges without issuing a drain or waiting on USB completions.
pub fn diagnostic_snapshot(pool_id: &str, meta_dir: &Path) -> Result<Option<DiagnosticSnapshot>> {
    if !diagnostics::enabled() {
        return Ok(None);
    }
    let inner = DIAGNOSTIC_MOUNTS
        .lock()
        .unwrap()
        .get(&(pool_id.to_owned(), meta_dir.to_path_buf()))
        .and_then(Weak::upgrade);
    let Some(inner) = inner else { return Ok(None) };
    let guard = inner.state()?;
    let Some(state) = guard.as_ref() else {
        return Ok(None);
    };
    let dirty_write_intent_rows = state.db.connection().query_row(
        "SELECT count(*) FROM (SELECT DISTINCT slab_id,stripe_idx FROM write_intent_bitmap)",
        [],
        |row| row.get(0),
    )?;
    Ok(Some(DiagnosticSnapshot {
        cache_mode: state.cache_mode,
        staged_bytes: state.pending_stage_bytes()?,
        dirty_write_intent_rows,
        unflushed_rows: state.unflushed_rows,
        inflight_rows: state.inflight_rows.len() + state.detached_drain_rows,
        flushing_files: state.flushing_files.len(),
        draining_files: state.draining_files.len(),
        redo_in_flight: state.redo_in_flight,
        pending: state.pending,
        operations: state.timings.as_ref().unwrap().snapshot(),
    }))
}

pub(crate) struct State {
    timings: Option<Arc<Timings>>,
    pub db: MetaDb,
    pub config: V6PoolConfig,
    cache_mode: CacheMode,
    ram_cache_bytes: u64,
    assembly_reserved_bytes: u64,
    reserve_percent: u8,
    reservations: Arc<Mutex<SpaceReservationLedger>>,
    device_identities: BTreeMap<PathBuf, crate::MemberDeviceIdentity>,
    resolved_identities: RefCell<BTreeMap<u32, (PathBuf, usize, crate::MemberDeviceIdentity)>>,
    pub(crate) compacted_slabs: u64,
    open_files: BTreeMap<u64, u64>,
    nodes: RefCell<NodeCache>,
    // Only files created in this session and never published can enter this set.
    extent_free_files: HashSet<u64>,
    pub io: Arc<SlabIoRuntime>,
    pub(crate) scheduler: Arc<MemberWriteScheduler>,
    wb_rows: BTreeMap<RowKey, WbRow>,
    wb_extents: BTreeMap<u64, BTreeMap<u64, ExtentRun>>,
    wb_epochs: Range<u64>,
    wb_reserved: BTreeMap<RowKey, u64>,
    wb_flush_requests: usize,
    wb_sealed_tails: BTreeSet<u64>,
    quarantine_rows: BTreeMap<RowKey, QuarantineEntry>,
    quarantine_fifo: VecDeque<RowKey>,
    quarantine_slots: BTreeMap<RowKey, u128>,
    wb_transitioning: bool,
    admitting_rows: BTreeSet<RowKey>,
    conservative_small_writable: Option<u64>,
    draining_files: BTreeSet<u64>,
    flushing_files: BTreeSet<u64>,
    unflushed_files: BTreeSet<u64>,
    pub roots: BTreeMap<u32, SlabMember>,
    pub stale: BTreeSet<u32>,
    flight: Arc<IoFlightRecorder>,
    fault: Option<PoolFaultInfo>,
    blocks: BTreeMap<u32, SuperblockV6>,
    expected: BTreeMap<u32, (String, [u8; 16], u64)>,
    nearby: BTreeMap<u32, SlabMember>,
    stage: StageStore,
    streams: SequentialStreamTracker,
    redo: RedoJournal,
    inflight_rows: VecDeque<InflightRow>,
    // The drain lock serializes batches that wait outside the state lock.
    detached_drain_rows: usize,
    unflushed_rows: usize,
    diagnostic_unflushed_clusters: u64,
    pub(crate) slab_cache: BTreeMap<u32, Slab>,
    committed_slabs: BTreeMap<u32, u64>,
    pub(crate) stripe_masks_cache: BTreeMap<(u32, u8), u128>,
    pub(crate) free_rows_fifo: VecDeque<(u32, u8)>,
    pub(crate) disk_free_cache: Option<(Instant, BTreeMap<PathBuf, u64>)>,
    has_pending_stage_cleanup: bool,
    has_pending_range_cleanup: bool,
    pending_size_cleanup: BTreeSet<u64>,
    completed_size_cleanup: BTreeSet<u64>,
    completed_range_cleanup: BTreeSet<StageRange>,
    last_root_probe: Option<Instant>,
    unflushed_members: BTreeSet<u32>,
    pool_id: [u8; 16],
    generation: u64,
    tx_seq: u64,
    next_seq: u64,
    redo_in_flight: bool,
    read_only: bool,
    pending: bool,
    limiter: Arc<HubWriteLimiter>,
    last_activity: Instant,
    wt_drain_grace: Option<WtDrainGrace>,
    auto_backup_snapshot: bool,
    backup_at: Instant,
    backed_up_tx: Option<u64>,
    maintained_tx: u64,
    _lock: File,
}

// Store committed nodes only. Size and mtime overlays are applied at stat time.
struct InflightRow {
    slab: u32,
    row: u8,
    members: Vec<(u32, Completion<()>)>,
}

pub(crate) type RowWork = (u32, u8, RedoKind, Vec<RedoMemberWrite>, Publish);

struct DrainBatch {
    rows: Vec<RowWork>,
    sparse: Vec<(DirtyCluster, (u64, u64, i64))>,
    consumed: Vec<(u64, usize, bool)>,
    allocation_error: Option<PoolError>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainSelection {
    All,
    ClosedOnly,
    PreferClosed,
}

struct WtDrainGrace {
    deadline: Instant,
    file_closed: bool,
}

enum DrainAction {
    None,
    Wake,
    Drain(Option<u64>, &'static str),
}

enum WriteStep {
    Progress { len: usize, create_large_slab: bool },
    FlushQueued,
    DrainStage,
    Done(FileEntry, DrainAction),
}

struct PreparedRow {
    record: RedoRecord,
    publish: Publish,
    missing: BTreeSet<u32>,
    mirror: bool,
}

#[derive(Default)]
struct QuarantineEntry {
    intent_cleared: bool,
    db_synced: bool,
}

struct WbRow {
    tx_seq: u64,
    files: BTreeSet<u64>,
    epoch: u64,
    members: Vec<u32>,
    usb_durable: BTreeSet<u32>,
    required: usize,
    prepared: Option<PreparedRow>,
}

struct RowWriteOutcome {
    tx_seq: u64,
    slab_id: u32,
    stripe_idx: u8,
    member_id: u32,
    write_ok: bool,
    flush_ok: bool,
}

struct BatchWriteResults {
    rows: Vec<RowWriteOutcome>,
    errors: Vec<(u32, PoolError)>,
}

#[cfg(test)]
pub(crate) mod mirror_crash_hooks {
    use super::*;
    use std::cell::Cell;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) enum Fault {
        WriteDisconnect,
        FlushDisconnect,
        Flush,
        FullCommit,
    }

    thread_local! {
        pub(super) static FAULT: Cell<Option<Fault>> = const { Cell::new(None) };
    }

    pub(crate) fn at(point: &str) -> bool {
        std::env::var("USBPOOL_TEST_MIRROR_CRASH_POINT").is_ok_and(|value| value == point)
    }

    pub(crate) fn crash(point: &str) {
        if at(point) {
            std::process::exit(86);
        }
    }

    pub(super) fn member_fault(id: u32, op: MemberOp) -> Option<PoolError> {
        if id != 1 {
            return None;
        }
        let disconnected = match (op, FAULT.get()) {
            (MemberOp::Write, Some(Fault::WriteDisconnect))
            | (MemberOp::Sync, Some(Fault::FlushDisconnect)) => true,
            (MemberOp::Sync, Some(Fault::Flush)) => false,
            _ => return None,
        };
        Some(PoolError::MemberIo {
            member_id: id,
            op,
            disconnected,
            source: io::Error::other("injected mirror member failure"),
        })
    }

    pub(super) fn fail_full_commit() -> Result<()> {
        if FAULT.get() == Some(Fault::FullCommit) {
            return Err(io::Error::other("injected FULL commit failure").into());
        }
        Ok(())
    }
}

#[derive(Default)]
struct MaskChanges(Vec<((u32, u8), u128, u128)>);

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) struct Address {
    pub slab: u32,
    pub row: u8,
    pub slot: u8,
}

impl Address {
    fn from_run(run: ExtentRun, logical: u64) -> Self {
        let slot = run.slab_slot_start + (logical - run.logical_cluster) as u32;
        Self {
            slab: run.slab_id,
            row: (slot / SLOTS_PER_ROW) as u8,
            slot: (slot % SLOTS_PER_ROW) as u8,
        }
    }

    fn run(self, file: u64, logical: u64, len: u32) -> ExtentRun {
        ExtentRun {
            file_id: file,
            logical_cluster: logical,
            cluster_len: len,
            slab_id: self.slab,
            slab_slot_start: u32::from(self.row) * SLOTS_PER_ROW + u32::from(self.slot),
            flags: 0,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Publish {
    pub mappings: Vec<(u64, u64, Address, u32)>,
    pub clear_stage: Vec<(u64, u64, u64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clear_stage_max_seq: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extend: Option<(u64, u64, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extends: Vec<(u64, u64, i64)>,
}

type StageRange = (u64, u64, u64, u64);
const ALL_STAGE_GENERATIONS: u64 = i64::MAX as u64;

impl Publish {
    fn all_extends(&self) -> impl Iterator<Item = (u64, u64, i64)> + '_ {
        self.extend.into_iter().chain(self.extends.iter().copied())
    }

    fn stage_ranges(&self) -> Result<impl Iterator<Item = StageRange> + '_> {
        if !self.clear_stage_max_seq.is_empty()
            && self.clear_stage_max_seq.len() != self.clear_stage.len()
        {
            return Err(invalid(
                "publication stage range and generation counts disagree",
            ));
        }
        Ok(self
            .clear_stage
            .iter()
            .enumerate()
            .map(|(index, &(file, start, end))| {
                (
                    file,
                    start,
                    end,
                    self.clear_stage_max_seq
                        .get(index)
                        .copied()
                        .unwrap_or(ALL_STAGE_GENERATIONS),
                )
            }))
    }

    fn clear_range(&mut self, file: u64, start: u64, end: u64, generation: u64) {
        self.clear_stage_max_seq
            .resize(self.clear_stage.len(), ALL_STAGE_GENERATIONS);
        self.clear_stage.push((file, start, end));
        self.clear_stage_max_seq.push(generation);
    }

    fn remove_file(&mut self, file: u64) {
        self.mappings.retain(|&(id, ..)| id != file);
        self.extend = self.extend.filter(|&(id, ..)| id != file);
        self.extends.retain(|&(id, ..)| id != file);
        let mut index = 0;
        self.clear_stage.retain(|&(id, ..)| {
            let keep = id != file;
            if !self.clear_stage_max_seq.is_empty() {
                if keep {
                    index += 1;
                } else {
                    self.clear_stage_max_seq.remove(index);
                }
            }
            keep
        });
    }
}

fn merge_file_extends(
    extends: impl IntoIterator<Item = (u64, u64, i64)>,
) -> BTreeMap<u64, (u64, i64)> {
    let mut merged = BTreeMap::new();
    for (file, size, modified) in extends {
        let previous: &mut (u64, i64) = merged.entry(file).or_insert((size, modified));
        *previous = (previous.0.max(size), modified);
    }
    merged
}

fn capture(flight: &IoFlightRecorder, member: u32, error: &PoolError) {
    let mut event = IoTraceEvent::new(member as usize, None);
    event.phase = IoTracePhase::Error;
    event.detail = Some(error.to_string());
    flight.record(event);
    flight.capture_fault(&error.to_string());
}

impl V6Pool {
    fn with<T>(&self, op: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        self.inner.with(op)
    }

    pub fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        self.inner.flight.snapshot()
    }

    pub(crate) fn member_io_bytes(&self) -> (u64, u64) {
        self.inner.flight.member_io_bytes()
    }

    pub fn last_fault(&self) -> Option<PoolFaultInfo> {
        self.inner
            .state
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|s| s.fault.clone())
    }
}

impl Inner {
    fn state(&self) -> Result<MutexGuard<'_, Option<State>>> {
        let guard = self.state.lock().unwrap();
        if guard.is_none() {
            return Err(PoolError::NotWritable);
        }
        Ok(guard)
    }

    fn with<T>(&self, op: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        let mut guard = self.state()?;
        let state = guard.as_mut().unwrap();
        let result = op(state);
        if let Err(error @ PoolError::MemberIo { .. }) = &result {
            state.remember(error);
        }
        result
    }

    fn with_file<T>(&self, file: u64, op: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        self.with_paths(|_| Ok([Some(file), None]), op)
    }

    fn with_paths<T>(
        &self,
        files: impl Fn(&State) -> Result<[Option<u64>; 2]>,
        op: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        self.with_paths_access(files, false, op)
    }

    fn with_file_for_write<T>(
        &self,
        file: u64,
        op: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        self.foreground_writes.fetch_add(1, Ordering::AcqRel);
        let _foreground = ForegroundWrite(&self.foreground_writes);
        self.with_paths_access(|_| Ok([Some(file), None]), true, op)
    }

    fn with_paths_access<T>(
        &self,
        files: impl Fn(&State) -> Result<[Option<u64>; 2]>,
        writing: bool,
        op: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        let mut guard = self.state()?;
        loop {
            let state = guard.as_mut().ok_or(PoolError::NotWritable)?;
            let ids = files(state)?;
            if ids.into_iter().flatten().all(|id| {
                !state.draining_files.contains(&id)
                    && (writing || !state.flushing_files.contains(&id))
            }) {
                if !writing
                    && ids
                        .into_iter()
                        .flatten()
                        .any(|id| state.unflushed_files.contains(&id))
                {
                    drop(guard);
                    self.flush_queued_rows_unlocked()?;
                    guard = self.state()?;
                    continue;
                }
                let result = op(state);
                if let Err(error @ PoolError::MemberIo { .. }) = &result {
                    state.remember(error);
                }
                return result;
            }
            let _timer = diagnostics::time(&self.timings, "v6.drain.file_gate_wait", None);
            guard = self.drain_done.wait(guard).unwrap();
        }
    }

    fn wake_drain(&self) {
        *self.drain_wake.0.lock().unwrap() = true;
        self.drain_wake.1.notify_one();
    }

    fn lock_drain(&self, reason: &'static str) -> MutexGuard<'_, ()> {
        let _timer = diagnostics::time(&self.timings, "v6.drain.lock_wait", Some(reason));
        self.drain_lock.lock().unwrap()
    }
}

impl State {
    pub(crate) fn observe<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(
            e @ PoolError::MemberIo {
                member_id,
                disconnected,
                ..
            },
        ) = &result
        {
            if *disconnected
                || self
                    .roots
                    .get(member_id)
                    .is_some_and(|r| !r.location.root.exists())
            {
                self.invalidate_capacity();
                self.disk_free_cache = None;
                self.last_root_probe = None;
                self.roots.remove(member_id);
                self.stale.insert(*member_id);
                let _ = self.scheduler.mark_stale(*member_id);
            }
            self.remember(e);
        }
        result
    }

    fn remember(&mut self, error: &PoolError) {
        if let Some(id) = error.member_ids().first() {
            capture(&self.flight, *id, error);
        } else {
            self.flight.capture_fault(&error.to_string());
        }
        let fault = PoolFaultInfo::from_error(error);
        if self.fault.as_ref().is_none_or(|existing| {
            existing.member_id.is_none() && fault.member_id.is_some()
        }) {
            self.fault = Some(fault);
        }
    }

    pub(crate) fn member_failure(&mut self, id: u32, op: MemberOp, reason: String) -> PoolError {
        let root = self
            .nearby
            .get(&id)
            .map(|m| m.location.clone())
            .unwrap_or_else(|| MemberRoot {
                member_id: id,
                label: self
                    .expected
                    .get(&id)
                    .map_or_else(String::new, |v| v.0.clone()),
                root: PathBuf::new(),
            });
        let error = root.error(op, io::Error::other(reason));
        self.remember(&error);
        error
    }

    pub(crate) fn writable(&self) -> Result<()> {
        if self.read_only {
            return Err(PoolError::NotWritable);
        }
        if self.pending {
            return Err(PoolError::PoolFaulted(
                "pending Redo must be replayed on reopen".into(),
            ));
        }
        Ok(())
    }

}

impl V6Pool {
    pub(crate) fn is_faulted(&self) -> bool {
        self.with(|s| {
            Ok(s.pending
                || s.missing_ids().len() > usize::from(s.config.raid_mode == RaidMode::Raid5))
        })
        .unwrap_or(false)
    }

    pub(crate) fn set_io_flight_member_labels(&self, labels: BTreeMap<u32, String>) {
        let _ = self.with(|s| {
            for (id, label) in labels {
                if let Some(root) = s.nearby.get_mut(&id) {
                    root.location.label = label.clone();
                }
                if let Some(root) = s.roots.get_mut(&id) {
                    root.location.label = label.clone();
                }
                if let Some(entry) = s.expected.get_mut(&id) {
                    entry.0 = label;
                }
            }
            s.restore_flight_labels();
            Ok(())
        });
    }

    pub fn compact_slabs(&self, threshold_percent: u8) -> Result<u64> {
        let ids = {
            let _drain = self.inner.lock_drain("compact_slabs");
            self.inner.drain_locked(None, "compact")?;
            self.with(|s| {
                s.checkpoint_released_rows()?;
                Ok(s.slab_cache
                    .values()
                    .rev()
                    .filter(|slab| slab.kind == SlabKind::Small)
                    .map(|slab| slab.slab_id)
                    .collect::<Vec<_>>())
            })?
        };
        let mut deleted = 0;
        for id in ids {
            loop {
                while self.inner.foreground_writes.load(Ordering::Acquire) != 0 {
                    thread::sleep(Duration::from_millis(1));
                }
                let (count, more) = {
                    let _drain = self.inner.lock_drain("compact_slabs");
                    self.with(|s| s.compact_small_batch(id, threshold_percent))?
                };
                deleted += count;
                if !more {
                    break;
                }
            }
        }
        let _drain = self.inner.lock_drain("compact_slabs");
        self.with(|s| Ok(deleted + s.reclaim_empty_large_slabs()?))
    }

    pub fn scrub(&self, repair: bool, cancel: &AtomicBool) -> Result<V6ScrubReport> {
        let repair = repair && !self.is_read_only();
        let _drain = self.inner.lock_drain("scrub");
        let mut report = V6ScrubReport::default();
        if cancel.load(std::sync::atomic::Ordering::Relaxed) {
            report.cancelled = true;
            return Ok(report);
        }
        if repair {
            self.inner.drain_locked(None, "scrub_repair")?;
            self.with(|s| s.checkpoint_released_rows())?;
        }
        let rows: Vec<(u32,u8)> = self.with(|s| {
            s.flush_pending_usb_batch()?;
            let mut stmt = s.db.connection().prepare(
                "SELECT slab_id,stripe_idx FROM stripe_alloc WHERE live_clusters>0 ORDER BY slab_id,stripe_idx",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?,r.get(1)?)))?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })?;
        for (slab, row) in rows {
            if cancel.load(std::sync::atomic::Ordering::Relaxed) {
                report.cancelled = true;
                break;
            }
            self.with(|s| {
                s.flush_pending_usb_batch()?;
                let repair = repair
                    && !s.general_busy_row(RowKey {
                        slab_id: slab,
                        stripe_idx: row,
                    });
                s.scrub_row(slab, row, repair, &mut report)
            })?;
        }
        Ok(report)
    }
}

#[cfg(all(test, windows))]
mod tests;
