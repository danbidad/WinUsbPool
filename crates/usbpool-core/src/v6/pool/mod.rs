//! Coordination of the local metadata, stage, and per-member storage workers.
pub mod diagnostics;
mod lifecycle;
mod namespace;
mod read;
mod snapshot;
mod space;
mod write_drain;
mod writeback;

pub(crate) use lifecycle::{open_lock, remove_db, watch_zombie, zombie_worker_count};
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
        Arc, Condvar, Mutex, MutexGuard, RwLock, Weak,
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
const RUNTIME_SWAP_TIMEOUT: Duration = Duration::from_secs(5);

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
    summary: Arc<RwLock<CachedEngineSummary>>,
    runtime: RwLock<Weak<SlabIoRuntime>>,
    runtime_swap_lock: TimedLock,
    wb_quiesce: (Mutex<WbQuiesceState>, Condvar),
    wb_flush_requests: AtomicUsize,
    has_quarantine: AtomicBool,
    io_cancel: AtomicBool,
    meta_dir: PathBuf,
    limiter: RwLock<Arc<HubWriteLimiter>>,
    scheduler: Arc<MemberWriteScheduler>,
    drain_lock: TimedLock,
    drain_done: Condvar,
    resync_done: Condvar,
    online_resync: Mutex<()>,
    drain_wake: (Mutex<bool>, Condvar),
    flight: Arc<IoFlightRecorder>,
    foreground_writes: AtomicUsize,
}

#[derive(Default)]
struct TimedLock {
    locked: Mutex<bool>,
    cv: Condvar,
}

struct TimedLockGuard<'a>(&'a TimedLock);

impl TimedLock {
    fn lock(&self) -> std::sync::LockResult<TimedLockGuard<'_>> {
        let locked = self.locked.lock().unwrap_or_else(|e| e.into_inner());
        let result = self.cv.wait_while(locked, |locked| *locked);
        match result {
            Ok(mut locked) => {
                *locked = true;
                Ok(TimedLockGuard(self))
            }
            Err(error) => {
                *error.into_inner() = true;
                Err(std::sync::PoisonError::new(TimedLockGuard(self)))
            }
        }
    }

    fn try_lock(&self) -> Option<TimedLockGuard<'_>> {
        let mut locked = self.locked.try_lock().ok()?;
        if *locked {
            return None;
        }
        *locked = true;
        Some(TimedLockGuard(self))
    }

    fn lock_until(&self, deadline: Instant, cancel: &AtomicBool) -> Result<TimedLockGuard<'_>> {
        let locked = self.locked.lock().unwrap();
        let (mut locked, _) = self.cv.wait_timeout_while(
            locked,
            deadline.saturating_duration_since(Instant::now()),
            |locked| *locked && !cancel.load(Ordering::Acquire),
        ).unwrap();
        time_remaining(deadline, cancel, "waiting for the I/O coordination lock")?;
        *locked = true;
        Ok(TimedLockGuard(self))
    }

    fn notify_all(&self) {
        // Serialize with the predicate check before waking cancelled waiters.
        let _locked = self.locked.lock().unwrap();
        self.cv.notify_all();
    }
}

impl Drop for TimedLockGuard<'_> {
    fn drop(&mut self) {
        let mut locked = self.0.locked.lock().unwrap_or_else(|e| e.into_inner());
        *locked = false;
        self.0.cv.notify_all();
    }
}

fn time_remaining(deadline: Instant, cancel: &AtomicBool, action: &str) -> Result<Duration> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::NotWritable);
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(io::Error::new(io::ErrorKind::TimedOut, format!("timed out {action}")).into());
    }
    Ok(remaining)
}

#[derive(Default)]
struct WbQuiesceState {
    pausing: bool,
    active_writers: usize,
}

struct WbWriter<'a>(&'a Inner);

impl Drop for WbWriter<'_> {
    fn drop(&mut self) {
        let mut state = self.0.wb_quiesce.0.lock().unwrap();
        state.active_writers -= 1;
        if state.active_writers == 0 {
            self.0.wb_quiesce.1.notify_all();
        }
    }
}

struct WbPause<'a>(&'a Inner);

impl Drop for WbPause<'_> {
    fn drop(&mut self) {
        self.0.wb_quiesce.0.lock().unwrap().pausing = false;
        self.0.wb_quiesce.1.notify_all();
        self.0.scheduler.wb_wake.notify();
    }
}

#[derive(Default)]
pub(crate) struct CachedEngineSummary {
    pub is_faulted: bool,
    pub degraded_resync_needed: bool,
    pub read_only: bool,
    pub pool_gen: Option<u64>,
    pub reserve_percent: u8,
    pub member_statuses: Vec<crate::MemberStatus>,
    pub missing_members: Vec<u32>,
    pub last_fault: Option<PoolFaultInfo>,
    pub last_member_error: Option<PoolFaultInfo>,
    pub stats_snapshot: PoolStatsSnapshot,
}

impl CachedEngineSummary {
    fn from_state(state: &State) -> Self {
        Self {
            stats_snapshot: state
                .stats_summary()
                .unwrap_or_else(|error| PoolStatsSnapshot {
                    stats_incomplete: true,
                    last_stats_error: Some(error.to_string()),
                    ..Default::default()
                }),
            ..Self::health_from_state(state)
        }
    }

    fn health_from_state(state: &State) -> Self {
        let is_faulted = state.basic_fault() || state.cached_row_tolerance_exceeded.get();
        let missing_members = state
            .missing_ids()
            .into_iter()
            .chain(state.stale.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        Self {
            is_faulted,
            degraded_resync_needed: !is_faulted && !missing_members.is_empty(),
            read_only: state.read_only,
            pool_gen: Some(state.generation),
            reserve_percent: state.reserve_percent,
            member_statuses: state.member_statuses(),
            missing_members,
            last_fault: state
                .last_member_error
                .clone()
                .or_else(|| state.fault.clone()),
            last_member_error: state.last_member_error.clone(),
            stats_snapshot: PoolStatsSnapshot::default(),
        }
    }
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
    summary: Arc<RwLock<CachedEngineSummary>>,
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
    quarantine_owner: Weak<Inner>,
    wb_sealed_tails: BTreeSet<u64>,
    quarantine_rows: BTreeMap<RowKey, QuarantineEntry>,
    quarantine_fifo: VecDeque<RowKey>,
    quarantine_slots: BTreeMap<RowKey, u128>,
    wb_transitioning: bool,
    admitting_rows: BTreeSet<RowKey>,
    resyncing_row: Option<RowKey>,
    conservative_small_writable: Option<u64>,
    draining_files: BTreeSet<u64>,
    flushing_files: BTreeSet<u64>,
    unflushed_files: BTreeSet<u64>,
    pub roots: BTreeMap<u32, SlabMember>,
    hub_assignments: BTreeMap<u32, u32>,
    hub_policy_applied: bool,
    pub stale: BTreeSet<u32>,
    flight: Arc<IoFlightRecorder>,
    fault: Option<PoolFaultInfo>,
    last_member_error: Option<PoolFaultInfo>,
    fatal_fault: bool,
    cached_row_tolerance_exceeded: std::cell::Cell<bool>,
    synced_runtime_gen: BTreeMap<u32, u64>,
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
    _lock: Arc<File>,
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
    WaitResync(RowKey),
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

fn capture(
    flight: &IoFlightRecorder,
    member: u32,
    hub_id: Option<u32>,
    error: &PoolError,
    fatal: bool,
) {
    let mut event = IoTraceEvent::new(member as usize, hub_id);
    event.phase = IoTracePhase::Error;
    event.detail = Some(error.to_string());
    if fatal {
        flight.record(event);
        flight.capture_fault(&error.to_string());
    } else if matches!(error, PoolError::MemberIo { .. }) {
        flight.record_member_error(event);
    } else {
        flight.record(event);
    }
}

impl V6Pool {
    fn with<T>(&self, op: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        self.inner.with(op)
    }

    #[cfg(all(test, windows))]
    pub(crate) fn with_state_lock_for_test<T>(&self, op: impl FnOnce() -> T) -> T {
        let _guard = self.inner.state.lock().unwrap();
        op()
    }

    #[cfg(all(test, windows))]
    pub(crate) fn with_scheduler_lock_for_test<T>(&self, op: impl FnOnce() -> T) -> T {
        self.inner.scheduler.with_lock_for_test(op)
    }

    pub(crate) fn with_summary<T>(&self, read: impl FnOnce(&CachedEngineSummary) -> T) -> T {
        read(&self.inner.summary.read().unwrap())
    }

    pub fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        self.inner.flight.snapshot()
    }

    #[cfg(all(test, windows))]
    pub(crate) fn member_hub_for_test(&self, id: u32) -> Option<u32> {
        self.with(|s| Ok(s.roots.get(&id).unwrap().hub_id)).unwrap()
    }

    pub fn take_diagnostic_snapshot_if_due(
        &self,
        min_interval: Duration,
        max_dumps: usize,
    ) -> Option<IoFlightSnapshot> {
        self.inner
            .flight
            .take_diagnostic_snapshot_if_due(min_interval, max_dumps)
    }

    pub fn last_member_error(&self) -> Option<PoolFaultInfo> {
        self.inner
            .state
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|s| s.last_member_error.clone())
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
            .and_then(|s| s.last_member_error.clone().or_else(|| s.fault.clone()))
    }
}

impl Inner {
    fn enter_wb_writer(&self) -> Option<WbWriter<'_>> {
        let mut state = self.wb_quiesce.0.lock().unwrap();
        if state.pausing {
            return None;
        }
        state.active_writers += 1;
        Some(WbWriter(self))
    }

    fn replace_io_runtime_safely<T>(
        &self,
        replace: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        self.replace_io_runtime_safely_with_timeout(RUNTIME_SWAP_TIMEOUT, replace)
    }

    fn replace_io_runtime_safely_with_timeout<T>(
        &self,
        timeout: Duration,
        replace: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        self.replace_io_runtime_safely_until(Instant::now() + timeout, replace)
    }

    fn replace_io_runtime_safely_until<T>(
        &self,
        deadline: Instant,
        replace: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        let _swap = self.runtime_swap_lock.lock_until(deadline, &self.io_cancel)?;
        let pause = WbPause(self);
        {
            let mut state = self.wb_quiesce.0.lock().unwrap();
            state.pausing = true;
            let (_state, wait) = self
                .wb_quiesce
                .1
                .wait_timeout_while(
                    state,
                    deadline.saturating_duration_since(Instant::now()),
                    |state| state.active_writers != 0 && !self.io_cancel.load(Ordering::Acquire),
                )
                .unwrap();
            if self.io_cancel.load(Ordering::Acquire) {
                return Err(PoolError::NotWritable);
            }
            if wait.timed_out() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out waiting for writeback writers before replacing the I/O runtime",
                )
                .into());
            }
        }
        let (io, members) = self.with_until(deadline, |state| {
            let members = state.roots.keys().copied()
                .filter(|id| !state.stale.contains(id))
                .collect::<Vec<_>>();
            Ok((Arc::clone(&state.io), members))
        })?;
        io.flush_dirty_members_timeout(members.iter().copied(), deadline, &self.io_cancel)?;
        let result = self.with_until(deadline, |state| {
            for member in members {
                state.synced_runtime_gen.insert(member, io.generation());
            }
            replace(state)
        });
        drop(io);
        drop(pause);
        result
    }

    fn replace_io_runtime(&self, state: &mut State, io: SlabIoRuntime) {
        let io = Arc::new(io.with_wb_wake(Arc::clone(&state.scheduler.wb_wake)));
        let previous = std::mem::replace(&mut state.io, Arc::clone(&io));
        *self.runtime.write().unwrap() = Arc::downgrade(&io);
        if self.io_cancel.load(Ordering::Acquire) {
            io.cancel_pending();
        }
        drop(previous);
    }

    fn state(&self) -> Result<MutexGuard<'_, Option<State>>> {
        debug_assert_eq!(super::slab_io::active_hub_permits(), 0);
        let guard = self.state.lock().unwrap();
        if guard.is_none() || self.io_cancel.load(Ordering::Acquire) {
            return Err(PoolError::NotWritable);
        }
        Ok(guard)
    }

    fn with<T>(&self, op: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        let mut guard = self.state()?;
        Self::apply_state_op(guard.as_mut().unwrap(), op)
    }

    fn state_until(&self, deadline: Instant) -> Result<MutexGuard<'_, Option<State>>> {
        debug_assert_eq!(super::slab_io::active_hub_permits(), 0);
        loop {
            let remaining = time_remaining(deadline, &self.io_cancel, "waiting for pool state")?;
            match self.state.try_lock() {
                Ok(guard) => {
                    time_remaining(deadline, &self.io_cancel, "waiting for pool state")?;
                    return if guard.is_some() { Ok(guard) } else { Err(PoolError::NotWritable) };
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    thread::sleep(remaining.min(Duration::from_millis(5)));
                }
                Err(std::sync::TryLockError::Poisoned(error)) => panic!("{error}"),
            }
        }
    }

    fn with_until<T>(
        &self,
        deadline: Instant,
        op: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<T> {
        let mut guard = self.state_until(deadline)?;
        Self::apply_state_op(guard.as_mut().unwrap(), op)
    }

    fn apply_state_op<T>(state: &mut State, op: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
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
            if self.io_cancel.load(Ordering::Acquire) {
                return Err(PoolError::NotWritable);
            }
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

    fn lock_drain(&self, reason: &'static str) -> TimedLockGuard<'_> {
        loop {
            let drain = self.lock_drain_during_resync(reason);
            if self.online_resync.try_lock().is_ok() {
                return drain;
            }
            let state = self.state.lock().unwrap();
            if state.as_ref().is_none_or(|s| s.resyncing_row.is_none())
                || self.io_cancel.load(Ordering::Acquire)
            {
                return drain;
            }
            drop(drain);
            drop(
                self.resync_done
                    .wait_while(state, |guard| {
                        guard.as_ref().is_some_and(|s| s.resyncing_row.is_some())
                            && !self.io_cancel.load(Ordering::Acquire)
                    })
                    .unwrap(),
            );
        }
    }

    fn lock_drain_until(&self, reason: &'static str, deadline: Instant) -> Result<TimedLockGuard<'_>> {
        debug_assert_eq!(super::slab_io::active_hub_permits(), 0);
        let _timer = diagnostics::time(&self.timings, "v6.drain.lock_wait", Some(reason));
        loop {
            let drain = self.drain_lock.lock_until(deadline, &self.io_cancel)?;
            if self.online_resync.try_lock().is_ok() {
                return Ok(drain);
            }
            let mut state = self.state_until(deadline)?;
            if state.as_ref().unwrap().resyncing_row.is_none() {
                return Ok(drain);
            }
            drop(drain);
            // A condvar wait on state could block past the deadline reacquiring it.
            while state.as_ref().unwrap().resyncing_row.is_some() {
                drop(state);
                let remaining = time_remaining(deadline, &self.io_cancel, "waiting for resync")?;
                thread::sleep(remaining.min(Duration::from_millis(5)));
                state = self.state_until(deadline)?;
            }
        }
    }

    // Foreground and background drains plan against admitting_rows.
    fn lock_drain_during_resync(&self, reason: &'static str) -> TimedLockGuard<'_> {
        debug_assert_eq!(super::slab_io::active_hub_permits(), 0);
        let _timer = diagnostics::time(&self.timings, "v6.drain.lock_wait", Some(reason));
        self.drain_lock.lock().unwrap()
    }

    fn wait_resync_row(&self, key: RowKey) -> Result<()> {
        debug_assert_eq!(super::slab_io::active_hub_permits(), 0);
        let guard = self.state()?;
        drop(
            self.resync_done
                .wait_while(guard, |guard| {
                    guard.as_ref().is_some_and(|s| s.resyncing_row == Some(key))
                        && !self.io_cancel.load(Ordering::Acquire)
                })
                .unwrap(),
        );
        Ok(())
    }
}

impl State {
    fn publish_health_summary(&self) {
        let mut health = CachedEngineSummary::health_from_state(self);
        let mut cached = self.summary.write().unwrap();
        health.stats_snapshot = std::mem::take(&mut cached.stats_snapshot);
        *cached = health;
    }

    pub(crate) fn observe<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(error @ PoolError::MemberIo { .. }) = &result {
            self.record_member_io(error);
        }
        result
    }

    pub(crate) fn record_member_io(&mut self, error: &PoolError) {
        let PoolError::MemberIo {
            member_id,
            disconnected,
            ..
        } = error
        else {
            return;
        };
        self.last_member_error
            .get_or_insert_with(|| PoolFaultInfo::from_error(error));
        self.capture_member(*member_id, error, false);
        if *disconnected
            || self
                .roots
                .get(member_id)
                .is_some_and(|root| !root.location.root.exists())
        {
            self.invalidate_capacity();
            self.disk_free_cache = None;
            self.last_root_probe = None;
            self.roots.remove(member_id);
            self.stale.insert(*member_id);
            let _ = self.scheduler.mark_stale(*member_id);
        }
        self.publish_health_summary();
    }

    fn capture_member(&self, id: u32, error: &PoolError, fatal: bool) {
        let hub_id = self
            .nearby
            .get(&id)
            .or_else(|| self.roots.get(&id))
            .and_then(|m| m.hub_id);
        capture(&self.flight, id, hub_id, error, fatal);
    }

    pub(crate) fn remember(&mut self, error: &PoolError) {
        if matches!(error, PoolError::MemberIo { .. }) {
            self.record_member_io(error);
            if !self.pending {
                return;
            }
        } else if !self.pending
            && !matches!(
                error,
                PoolError::MemberFailures { .. } | PoolError::PoolFaulted(_)
            )
        {
            return;
        }
        if let Some(id) = error.member_ids().first() {
            self.capture_member(*id, error, true);
        } else {
            self.flight.capture_fault(&error.to_string());
        }
        self.fatal_fault = true;
        self.fault
            .get_or_insert_with(|| PoolFaultInfo::from_error(error));
        self.publish_health_summary();
    }

    // Derive row health from current membership and intents, including after
    // mutations performed by the writeback scheduler and recovery.
    fn row_tolerance_exceeded(&self) -> Result<bool> {
        if self.roots.len() == self.expected.len() && self.stale.is_empty() {
            return Ok(false);
        }
        for (&slab_id, slab) in &self.slab_cache {
            let layout = layout(self.config.raid_mode, slab.kind);
            let unavailable = slab
                .members
                .iter()
                .filter(|id| {
                    !self.roots.contains_key(id)
                        || (layout == SlabLayout::Mirror2 && self.stale.contains(id))
                })
                .count();
            if unavailable > usize::from(layout != SlabLayout::Stripe)
                && self
                    .stripe_masks_cache
                    .range((slab_id, 0)..=(slab_id, u8::MAX))
                    .any(|(_, &mask)| mask != 0)
            {
                return Ok(true);
            }
        }
        let mut stmt = self.db.connection().prepare_cached(
            "SELECT slab_id, stripe_idx, member_id FROM write_intent_bitmap
             ORDER BY slab_id, stripe_idx",
        )?;
        let mut rows = stmt
            .query_map([], |row| {
                Ok((
                    (row.get::<_, u32>(0)?, row.get::<_, u8>(1)?),
                    row.get::<_, u32>(2)?,
                ))
            })?
            .peekable();
        while let Some((key, first_member)) = rows.next().transpose()? {
            let mut dirty = BTreeSet::from([first_member]);
            while rows
                .peek()
                .is_some_and(|row| row.as_ref().is_ok_and(|(next_key, _)| *next_key == key))
            {
                let (_, member) = rows.next().unwrap()?;
                dirty.insert(member);
            }
            if self
                .stripe_masks_cache
                .get(&key)
                .is_none_or(|&live| live == 0)
            {
                continue;
            }
            let slab = &self.slab_cache[&key.0];
            let slab_layout = layout(self.config.raid_mode, slab.kind);
            let allowed = usize::from(slab_layout != SlabLayout::Stripe);
            let mut unavailable = 0;
            for &id in &slab.members {
                if (dirty.contains(&id)
                    || !self.roots.contains_key(&id)
                    || (slab_layout == SlabLayout::Mirror2 && self.stale.contains(&id)))
                    && !self.scheduler.has_member_row(
                        id,
                        RowKey {
                            slab_id: key.0,
                            stripe_idx: key.1,
                        },
                    )
                {
                    unavailable += 1;
                    if unavailable > allowed {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    fn basic_fault(&self) -> bool {
        let allowed = usize::from(self.config.raid_mode == RaidMode::Raid5);
        self.pending || self.fatal_fault || self.missing_ids().len() > allowed
    }

    fn is_faulted(&self) -> Result<bool> {
        if self.basic_fault() {
            return Ok(true);
        }
        let exceeded = self.row_tolerance_exceeded()?;
        self.cached_row_tolerance_exceeded.set(exceeded);
        Ok(exceeded)
    }

    fn rearm_fault_capture_if_recovered(&mut self) -> Result<()> {
        if !self.pending
            && self.stale.is_empty()
            && self.missing_ids().is_empty()
            && !self.row_tolerance_exceeded()?
        {
            self.cached_row_tolerance_exceeded.set(false);
            self.fatal_fault = false;
            self.fault = None;
            self.flight.clear_fault_freeze();
            self.publish_health_summary();
        }
        Ok(())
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
    pub fn is_faulted(&self) -> bool {
        self.inner.state().is_ok_and(|state| {
            state
                .as_ref()
                .is_some_and(|state| state.is_faulted().unwrap_or(true))
        })
    }

    pub fn degraded_resync_needed(&self) -> bool {
        self.with(|s| Ok((!s.stale.is_empty() || !s.missing_ids().is_empty()) && !s.is_faulted()?))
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

#[cfg(test)]
mod fault_state_tests {
    use super::*;

    fn fixture() -> (tempfile::TempDir, V6Pool, Vec<SlabMember>, u64) {
        let dir = tempfile::tempdir().unwrap();
        let members = (0..3)
            .map(|id| {
                let root = dir.path().join(format!("member-{id}"));
                fs::create_dir(&root).unwrap();
                SlabMember {
                    location: MemberRoot {
                        member_id: id,
                        label: format!("member-{id}"),
                        root,
                    },
                    hub_id: Some(20 + id),
                }
            })
            .collect::<Vec<_>>();
        let pool = V6Pool::init(
            members.clone(),
            &dir.path().join("local"),
            V6PoolConfig {
                raid_mode: RaidMode::Raid5,
                member_quota_bytes: Some(4 * SLAB_DISK_BYTES),
                ..V6PoolConfig::default()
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
        let file = pool.create_file("data", 0).unwrap().id;
        let data = vec![0x5a; 4 * super::super::STRIPE_SIZE];
        pool.write_at(file, 0, &data).unwrap();
        pool.flush_all().unwrap();
        (dir, pool, members, file)
    }

    #[test]
    fn hub_update_times_out_on_drain_and_preserves_policy() {
        let (_dir, pool, _, _) = fixture();
        let timeout = Duration::from_millis(30);
        let original = pool.with(|s| {
            Ok((
                s.roots.iter().map(|(&id, root)| (id, root.hub_id)).collect::<BTreeMap<_, _>>(),
                Arc::clone(&s.limiter),
                Arc::clone(&s.io),
                s.hub_assignments.clone(),
                meta_db::load_write_intents_with_epoch(s.db.connection())?,
            ))
        }).unwrap();
        thread::scope(|scope| {
            let drain = pool.inner.drain_lock.lock().unwrap();
            let (send, receive) = std::sync::mpsc::channel();
            let pool = &pool;
            scope.spawn(move || {
                send.send(pool.update_hub_runtime_with_timeout(timeout, BTreeMap::new(), |_| {
                    panic!("policy update ran while drain was locked")
                })).unwrap();
            });
            let result = receive.recv_timeout(Duration::from_secs(1));
            drop(drain);
            assert!(matches!(result.unwrap(), Err(PoolError::Io(error)) if error.kind() == io::ErrorKind::TimedOut));
        });
        pool.with(|s| {
            let roots = s.roots.iter().map(|(&id, root)| (id, root.hub_id)).collect::<BTreeMap<_, _>>();
            assert_eq!(roots, original.0);
            assert!(Arc::ptr_eq(&s.limiter, &original.1));
            assert!(Arc::ptr_eq(&s.io, &original.2));
            assert_eq!(s.hub_assignments, original.3);
            assert!(!s.hub_policy_applied);
            assert_eq!(meta_db::load_write_intents_with_epoch(s.db.connection())?, original.4);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn hub_update_times_out_on_state_and_restores_pause() {
        let (_dir, pool, _, _) = fixture();
        for direct_swap in [false, true] {
            thread::scope(|scope| {
                let state = pool.inner.state.lock().unwrap();
                let (send, receive) = std::sync::mpsc::channel();
                let pool = &pool;
                scope.spawn(move || {
                    let timeout = Duration::from_millis(30);
                    let result = if direct_swap {
                        pool.inner.replace_io_runtime_safely_until(Instant::now() + timeout, |_| -> Result<()> {
                            panic!("runtime replacement ran while state was locked")
                        })
                    } else {
                        pool.update_hub_runtime_with_timeout(timeout, BTreeMap::new(), |_| {
                            panic!("policy update ran while state was locked")
                        })
                    };
                    send.send(result).unwrap();
                });
                let result = receive.recv_timeout(Duration::from_secs(1));
                drop(state);
                assert!(matches!(result.unwrap(), Err(PoolError::Io(error)) if error.kind() == io::ErrorKind::TimedOut));
                assert!(!pool.inner.wb_quiesce.0.lock().unwrap().pausing);
            });
        }
    }

    #[test]
    fn timed_drain_wait_wakes_on_cancel() {
        let (_dir, pool, _, _) = fixture();
        let drain = pool.inner.drain_lock.lock().unwrap();
        thread::scope(|scope| {
            let (started, waiting) = std::sync::mpsc::channel();
            let (send, receive) = std::sync::mpsc::channel();
            let pool = &pool;
            scope.spawn(move || {
                let deadline = Instant::now() + Duration::from_secs(3);
                started.send(()).unwrap();
                let result = pool.inner.lock_drain_until("cancel_test", deadline).map(drop);
                send.send(result).unwrap();
            });
            waiting.recv().unwrap();
            assert!(matches!(receive.recv_timeout(Duration::from_millis(30)), Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
            pool.signal_io_cancel();
            assert!(matches!(receive.recv_timeout(Duration::from_secs(1)), Ok(Err(PoolError::NotWritable))));
        });
        drop(drain);
    }

    #[test]
    fn runtime_swap_times_out_with_active_writer_and_restores_pause() {
        let (_dir, pool, _, _) = fixture();
        let old_io = pool.with(|s| Ok(Arc::clone(&s.io))).unwrap();
        let _writer = pool.inner.enter_wb_writer().unwrap();

        let result = pool
            .inner
            .replace_io_runtime_safely_with_timeout(Duration::from_millis(20), |_| -> Result<()> {
                panic!("runtime replacement ran with an active writer")
            });

        assert!(matches!(
            result,
            Err(PoolError::Io(error)) if error.kind() == io::ErrorKind::TimedOut
        ));
        assert!(!pool.inner.wb_quiesce.0.lock().unwrap().pausing);
        pool.with(|s| {
            assert!(Arc::ptr_eq(&s.io, &old_io));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn runtime_swap_flush_timeout_preserves_runtime_generation_and_write_intents() {
        let (_dir, pool, _, _) = fixture();
        pool.stop_workers();
        for worker in std::mem::take(&mut *pool.threads.lock().unwrap()) {
            worker.join().unwrap();
        }
        pool.set_hub_write_limits(BTreeMap::from([(1, 21)]), BTreeMap::from([(21, 1)]))
            .unwrap();
        let (old_io, limiter, synced, intents) = pool
            .with(|s| {
                s.commit(|tx| meta_db::set_write_intent_with_epoch(tx, 0, 0, 1, 17))?;
                Ok((
                    Arc::clone(&s.io),
                    Arc::clone(&s.limiter),
                    s.synced_runtime_gen.clone(),
                    meta_db::load_write_intents_with_epoch(s.db.connection())?,
                ))
            })
            .unwrap();
        assert_eq!(intents.get(&(0, 0, 1)), Some(&17));

        let permit = limiter.acquire(Some(21));
        let result = pool
            .inner
            .replace_io_runtime_safely_with_timeout(Duration::from_millis(100), |_| -> Result<()> {
                panic!("runtime replacement ran before dirty handles were flushed")
            });
        drop(permit);

        assert!(matches!(
            result,
            Err(PoolError::Io(error))
                if error.kind() == io::ErrorKind::TimedOut
                    && error.to_string().contains("flushing dirty handles")
        ));
        assert!(!pool.inner.wb_quiesce.0.lock().unwrap().pausing);
        pool.with(|s| {
            assert!(Arc::ptr_eq(&s.io, &old_io));
            assert_eq!(s.synced_runtime_gen, synced);
            assert_eq!(
                meta_db::load_write_intents_with_epoch(s.db.connection())?,
                intents
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn online_resync_waits_for_same_row_write_and_allows_other_rows() {
        let (_dir, pool, members, file) = fixture();
        let second_offset = 2 * super::super::STRIPE_SIZE as u64;
        let addr = pool
            .with(|s| {
                let addr = s.locate(file, 0)?.unwrap();
                let other = s.locate(file, second_offset / CLUSTER)?.unwrap();
                assert_ne!((addr.slab, addr.row), (other.slab, other.row));
                // A stale but CRC-valid target image must be replaced by the survivors' data.
                s.io.apply_redo(
                    addr.slab,
                    addr.row,
                    IoPriority::Meta,
                    crate::v6::degraded::redo_image(
                        0,
                        u16::MAX,
                        &vec![0xa5; super::super::STRIPE_SIZE],
                    ),
                )?;
                s.io.flush_member(0)?;
                s.commit(|tx| meta_db::set_write_intent(tx, addr.slab, addr.row, 0, true))?;
                s.stale.insert(0);
                Ok(addr)
            })
            .unwrap();

        thread::scope(|scope| {
            let (paused, pause) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel();
            let pool_ref = &pool;
            let recovery = scope.spawn(move || {
                pool_ref.resync_incremental(members, 1, &AtomicBool::new(false), |key| {
                    assert_eq!((key.slab_id, key.stripe_idx), (addr.slab, addr.row));
                    paused.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(5)).unwrap();
                })
            });
            pause.recv_timeout(Duration::from_secs(5)).unwrap();
            let (same_done, same_result) = std::sync::mpsc::channel();
            scope.spawn(move || {
                same_done
                    .send(pool_ref.write_at(file, 0, &[0x31; 512]))
                    .unwrap()
            });
            let (other_done, other_result) = std::sync::mpsc::channel();
            scope.spawn(move || {
                other_done
                    .send(pool_ref.write_at(file, second_offset, &[0x42; 512]))
                    .unwrap()
            });
            let other = other_result.recv_timeout(Duration::from_secs(2));
            let same = same_result.recv_timeout(Duration::from_millis(50));
            release.send(()).unwrap();
            assert_eq!(other.unwrap().unwrap(), 512);
            assert!(matches!(
                same,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ));
            assert_eq!(
                same_result
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .unwrap(),
                512
            );
            assert!(recovery.join().unwrap().unwrap().complete);
        });
        pool.flush_all().unwrap();
        let mut expected = vec![0x5a; 4 * super::super::STRIPE_SIZE];
        expected[..512].fill(0x31);
        expected[second_offset as usize..second_offset as usize + 512].fill(0x42);
        let mut actual = vec![0; expected.len()];
        assert_eq!(pool.read_at(file, 0, &mut actual).unwrap(), expected.len());
        assert_eq!(actual, expected);
    }

    #[test]
    fn online_resync_preserves_new_epochs_and_resumes_after_cancel() {
        let (_dir, pool, members, file) = fixture();
        let first = pool
            .with(|s| {
                let first = s.locate(file, 0)?.unwrap();
                let second = s
                    .locate(file, 2 * super::super::STRIPE_CLUSTERS as u64)?
                    .unwrap();
                assert!((first.slab, first.row) < (second.slab, second.row));
                s.commit(|tx| {
                    meta_db::set_write_intent(tx, first.slab, first.row, 0, true)?;
                    meta_db::set_write_intent(tx, second.slab, second.row, 0, true)
                })?;
                s.stale.insert(0);
                Ok(first)
            })
            .unwrap();
        let cancel = AtomicBool::new(false);
        let mut attempts = 0;
        let report = pool
            .resync_incremental(members.clone(), 1, &cancel, |key| {
                if (key.slab_id, key.stripe_idx) == (first.slab, first.row) && attempts == 0 {
                    // Simulate a newer intent published after the repair selected epoch zero.
                    pool.with(|s| {
                        s.commit(|tx| {
                            meta_db::set_write_intent_with_epoch(
                                tx,
                                key.slab_id,
                                key.stripe_idx,
                                0,
                                17,
                            )
                        })
                    })
                    .unwrap();
                } else if attempts == 2 {
                    cancel.store(true, Ordering::Release);
                }
                attempts += 1;
            })
            .unwrap();
        assert_eq!(report.completed_rows, 1);
        assert_eq!(report.remaining_dirty_rows, 1);
        assert!(!report.complete);
        assert_eq!(
            pool.with(|s| meta_db::load_write_intents_with_epoch(s.db.connection()))
                .unwrap(),
            BTreeMap::from([((first.slab, first.row, 0), 17)])
        );
        cancel.store(false, Ordering::Release);
        let finished = pool.resync_member_incremental(members, 1, &cancel).unwrap();
        assert_eq!(finished.completed_rows, 1);
        assert_eq!(finished.remaining_dirty_rows, 0);
        assert!(finished.complete);
        assert!(!pool.degraded_resync_needed());
        let expected = vec![0x5a; 4 * super::super::STRIPE_SIZE];
        let mut actual = vec![0; expected.len()];
        assert_eq!(pool.read_at(file, 0, &mut actual).unwrap(), expected.len());
        assert_eq!(actual, expected);
    }

    #[test]
    fn recovering_dirty_rows_preserves_the_unfrozen_recorder() {
        let (_dir, pool, _members, file) = fixture();
        pool.with(|s| {
            let addr = s.locate(file, 0)?.unwrap();
            let slab = s.slab(addr.slab)?;
            assert_eq!(
                layout(s.config.raid_mode, slab.kind),
                SlabLayout::RotatingParity
            );
            s.commit(|tx| meta_db::set_write_intent_with_epoch(tx, addr.slab, addr.row, 0, 1))?;
            assert_eq!(s.row_images(&slab, addr.row)?.recovered, Some(0));
            s.recover_wb_intents()?;
            assert!(meta_db::write_intents(s.db.connection(), 0)?.is_empty());

            s.commit(|tx| meta_db::set_write_intent(tx, addr.slab, addr.row, 1, true))?;
            let report = s.synchronize_member_rows(1, |key| key == (addr.slab, addr.row))?;
            assert_eq!(report.completed_rows, 1);
            assert!(report.complete);
            Ok(())
        })
        .unwrap();

        assert_eq!(pool.last_fault(), None);
        assert!(pool.io_flight_snapshot().fault_reason.is_none());
        assert!(pool
            .take_diagnostic_snapshot_if_due(Duration::from_secs(30), 5)
            .is_none());
        let mut data = vec![0; 4 * super::super::STRIPE_SIZE];
        assert_eq!(pool.read_at(file, 0, &mut data).unwrap(), data.len());
        assert!(data.iter().all(|&byte| byte == 0x5a));
    }

    #[test]
    fn runtime_member_io_provides_a_live_diagnostic_with_the_member_hub() {
        use std::io::{Seek, SeekFrom, Write};

        let (_dir, pool, members, file) = fixture();
        let (addr, id) = pool
            .with(|s| {
                let addr = s.locate(file, 0)?.unwrap();
                let slab = s.slab(addr.slab)?;
                let id = super::super::degraded::data_member(
                    s.config.raid_mode,
                    &slab,
                    addr.row,
                    addr.slot.into(),
                );
                Ok((addr, id))
            })
            .unwrap();
        let path = members[id as usize]
            .location
            .root
            .join(super::super::DATA_DIR_NAME)
            .join(super::super::slab_bin_name(addr.slab));
        let mut slab_file = File::options().write(true).open(path).unwrap();
        let cluster = usize::from(addr.slot) % super::super::STRIPE_CLUSTERS;
        slab_file
            .seek(SeekFrom::Start(
                (usize::from(addr.row) * super::super::STRIPE_SIZE + cluster * CLUSTER_SIZE) as u64,
            ))
            .unwrap();
        slab_file.write_all(&[0xff]).unwrap();
        drop(slab_file);

        let mut data = vec![0; CLUSTER_SIZE];
        assert_eq!(pool.read_at(file, 0, &mut data).unwrap(), data.len());
        assert_eq!(data, vec![0x5a; CLUSTER_SIZE]);
        assert_eq!(pool.last_member_error().unwrap().member_id, Some(id));
        assert!(!pool.is_faulted());
        let snapshot = pool
            .take_diagnostic_snapshot_if_due(Duration::from_secs(30), 5)
            .unwrap();
        assert!(snapshot.fault_reason.is_none());
        assert!(snapshot.events.iter().any(|event| {
            event.member_id == id as usize
                && event.hub_id == Some(20 + id)
                && event.phase == IoTracePhase::Error
                && event.op == "other"
                && event
                    .detail
                    .as_deref()
                    .is_some_and(|detail| detail.contains("CRC32C mismatch"))
        }));
        assert!(pool
            .take_diagnostic_snapshot_if_due(Duration::from_secs(30), 5)
            .is_none());
    }

    #[test]
    fn stale_members_only_exceed_tolerance_when_their_dirty_rows_overlap() {
        let (_dir, pool, members, file) = fixture();
        let first = pool
            .with(|s| {
                let first = s.locate(file, 0)?.unwrap();
                let second = s
                    .locate(file, (2 * super::super::STRIPE_CLUSTERS) as u64)?
                    .unwrap();
                assert_ne!((first.slab, first.row), (second.slab, second.row));
                s.commit(|tx| {
                    meta_db::set_write_intent(tx, first.slab, first.row, 0, true)?;
                    meta_db::set_write_intent(tx, second.slab, second.row, 1, true)
                })?;
                s.stale.extend([0, 1]);
                Ok(first)
            })
            .unwrap();
        assert!(pool.degraded_resync_needed());
        assert!(!pool.is_faulted());
        pool.with(|s| s.commit(|tx| meta_db::set_write_intent(tx, first.slab, first.row, 1, true)))
            .unwrap();
        assert!(pool.is_faulted());
        assert!(!pool.degraded_resync_needed());
        assert!(matches!(
            pool.with(|s| {
                let slab = s.slab(first.slab)?;
                s.row_images(&slab, first.row).map(|_| ())
            }),
            Err(PoolError::MemberFailures { .. })
        ));
        assert!(pool.io_flight_snapshot().fault_reason.is_some());

        // An externally restored source makes the row reconstructible again.
        pool.with(|s| {
            s.commit(|tx| meta_db::set_write_intent(tx, first.slab, first.row, 1, false))
        })
        .unwrap();
        let report = pool.resync_members_report(members).unwrap();
        assert!(report.complete);
        assert_eq!(report.completed_rows, 2);
        assert!(!pool.is_faulted());
        assert!(!pool.degraded_resync_needed());
        assert!(pool.io_flight_snapshot().fault_reason.is_none());
    }
}
