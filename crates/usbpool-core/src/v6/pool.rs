//! Coordination of the local metadata, stage, and per-member storage workers.
pub mod diagnostics;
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
const WB_POLL: Duration = Duration::from_millis(5);

const CLUSTER: u64 = CLUSTER_SIZE as u64;
const ROOT: u64 = 1;
const NODE_CACHE_LIMIT: usize = 65_536;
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
const EVIDENCE_KEY: &str = "v6_degraded_evidence";
const REPLACEMENT_KEY: &str = "v6_replacement";

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
struct UsbEvidence {
    epoch: u64,
    active: Option<meta_db::DegradedEvidence>,
}

fn block_setting<T: serde::de::DeserializeOwned>(
    block: &SuperblockV6,
    name: &str,
) -> Result<Option<T>> {
    let mut config: serde_json::Value = serde_json::from_str(&block.config_json)?;
    config
        .as_object_mut()
        .and_then(|object| object.remove(name))
        .map(serde_json::from_value)
        .transpose()
        .map_err(Into::into)
}

fn set_block_setting<T: Serialize>(block: &mut SuperblockV6, name: &str, value: T) -> Result<()> {
    let mut config: serde_json::Value = serde_json::from_str(&block.config_json)?;
    config[name] = serde_json::to_value(value)?;
    block.config_json = config.to_string();
    Ok(())
}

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
    admitting_rows: BTreeSet<RowKey>,
    capacity_gen: u64,
    cached_small_writable: Option<(u64, u64)>,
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
#[derive(Default)]
struct NodeCache {
    dentries: HashMap<(u64, String), u64>,
    by_id: HashMap<u64, Node>,
}

impl NodeCache {
    fn insert(&mut self, node: Node) {
        if self.by_id.len() >= NODE_CACHE_LIMIT {
            *self = Self::default();
        }
        self.remove(node.file_id);
        if node.file_id != ROOT {
            self.dentries
                .insert((node.parent_id, node.name_folded.clone()), node.file_id);
        }
        self.by_id.insert(node.file_id, node);
    }

    fn remove(&mut self, id: u64) {
        if let Some(node) = self.by_id.remove(&id) {
            self.dentries.remove(&(node.parent_id, node.name_folded));
        }
    }
}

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

impl BatchWriteResults {
    fn wait(io: &SlabIoRuntime, pending: Vec<(RowWriteOutcome, Result<Completion<()>>)>) -> Self {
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

fn raid_number(mode: RaidMode) -> u8 {
    match mode {
        RaidMode::Raid0 => 0,
        RaidMode::Raid5 => 5,
    }
}

pub(crate) fn open_lock(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("pool_v6.lock"))?;
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => PoolError::Busy,
        std::fs::TryLockError::Error(error) => error.into(),
    })?;
    Ok(file)
}

pub(crate) fn remove_db(dir: &Path, name: &str) -> Result<()> {
    for suffix in ["", "-wal", "-shm", "-journal"] {
        remove_if_present(&dir.join(format!("{name}{suffix}")))?;
    }
    Ok(())
}

fn io_runtime(
    roots: &BTreeMap<u32, SlabMember>,
    limiter: Arc<HubWriteLimiter>,
    flight: Arc<IoFlightRecorder>,
) -> Result<SlabIoRuntime> {
    SlabIoRuntime::with_recorder(
        roots.values().cloned().collect(),
        NonZeroUsize::new(DEFAULT_HANDLE_CACHE).unwrap(),
        limiter,
        flight,
    )
}

fn supplied_members(members: Vec<SlabMember>, dir: &Path) -> Result<BTreeMap<u32, SlabMember>> {
    let mut roots = BTreeMap::<u32, SlabMember>::new();
    let mut unique = BTreeSet::new();
    for mut member in members {
        let id = member.location.member_id;
        member.location.root = match canonicalize(&member.location.root) {
            Ok(root) => root,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                std::path::absolute(&member.location.root)?
            }
            Err(e) => return Err(member.location.error(MemberOp::Probe, e)),
        };
        if !unique.insert(member.location.root.clone()) {
            return Err(invalid("member paths must refer to distinct directories"));
        }
        if let Some(previous) = roots.insert(id, member) {
            return Err(PoolError::DuplicateMember {
                member_id: id,
                paths: vec![previous.location.root, roots[&id].location.root.clone()],
            });
        }
    }
    check_meta_dir_overlap(
        dir,
        &roots
            .values()
            .map(|m| m.location.root.clone())
            .collect::<Vec<_>>(),
    )?;
    Ok(roots)
}

fn extension_schema(db: &mut MetaDb) -> Result<()> {
    db.run_tx(SyncMode::Full, |tx| {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS v6_member_labels (member_id INTEGER PRIMARY KEY,label TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_member_perf (member_id INTEGER PRIMARY KEY, ewma_kib_s INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_stage_size_cleanup (file_id INTEGER PRIMARY KEY);
         CREATE TABLE IF NOT EXISTS v6_pending_row (tx_seq INTEGER PRIMARY KEY, body TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_replacement_identity (member_id INTEGER PRIMARY KEY, token BLOB NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_stage_cleanup (file_id INTEGER NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL, max_dirty_seq INTEGER NOT NULL DEFAULT 9223372036854775807);
         CREATE INDEX IF NOT EXISTS v6_free_rows_fifo ON free_rows(freed_tx,slab_id,stripe_idx);",
    )?;
    let has_generation: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('v6_stage_cleanup') WHERE name='max_dirty_seq')",
        [], |row| row.get(0),
    )?;
    if !has_generation {
        tx.execute_batch(
            "ALTER TABLE v6_stage_cleanup ADD COLUMN max_dirty_seq INTEGER NOT NULL DEFAULT 9223372036854775807",
        )?;
    }
    Ok(())
    })
}

fn store_member_write_speeds(tx: &Transaction<'_>, speeds: &BTreeMap<u32, u64>) -> Result<()> {
    if !speeds.is_empty() {
        let mut stmt = tx.prepare("INSERT OR REPLACE INTO v6_member_perf VALUES (?1, ?2)")?;
        for (&id, &speed) in speeds {
            stmt.execute(params![id, speed])?;
        }
    }
    Ok(())
}

fn capture(flight: &IoFlightRecorder, member: u32, error: &PoolError) {
    let mut event = IoTraceEvent::new(member as usize, None);
    event.phase = IoTracePhase::Error;
    event.detail = Some(error.to_string());
    flight.record(event);
    flight.capture_fault(&error.to_string());
}

fn scan(
    nearby: &BTreeMap<u32, SlabMember>,
    flight: &IoFlightRecorder,
) -> Result<BTreeMap<u32, SuperblockV6>> {
    let mut blocks = BTreeMap::<u32, SuperblockV6>::new();
    for (&id, member) in nearby {
        match SuperblockV6::read_from_root(&member.location) {
            Ok(block) => {
                if let Some(first) = blocks.values().next() {
                    if !block.same_membership(first) {
                        let err = member.location.format_error(
                            MemberOp::Manifest,
                            invalid("superblock belongs to a different membership"),
                        );
                        capture(flight, id, &err);
                        return Err(err);
                    }
                }
                blocks.insert(id, block);
            }
            Err(
                e @ PoolError::MemberIo {
                    disconnected: true, ..
                },
            ) => capture(flight, id, &e),
            Err(e)
                if e.io_error()
                    .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) =>
            {
                capture(flight, id, &e)
            }
            Err(e) => {
                capture(flight, id, &e);
                return Err(e);
            }
        }
    }
    Ok(blocks)
}

/// Stage and validate a USB snapshot before publishing it over local state.
pub(crate) fn restore_snapshot(
    dir: &Path,
    nearby: &BTreeMap<u32, SlabMember>,
    blocks: &BTreeMap<u32, SuperblockV6>,
    missing_members: &[u32],
    options: &crate::RebuildOptions,
) -> Result<crate::RebuildReport> {
    let sidecars = [
        "meta_core.db-wal",
        "meta_core.db-shm",
        "meta_core.db-journal",
        STAGE_FILE,
        "stage_v6.db-wal",
        "stage_v6.db-shm",
        "stage_v6.db-journal",
        REDO_FILE,
    ];
    let target = dir.join(META_DB_FILE);
    if !options.dry_run && !options.force {
        for path in
            std::iter::once(target.clone()).chain(sidecars.iter().map(|name| dir.join(name)))
        {
            if path.try_exists()? {
                return Err(PoolError::AlreadyExists);
            }
        }
    }
    let parent = if options.dry_run {
        std::env::temp_dir()
    } else {
        dir.to_path_buf()
    };
    let temp = parent.join(format!("usbpool-rebuild-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&temp)?;
    let staged = temp.join(META_DB_FILE);
    let result = (|| {
        let mut candidates: Vec<_> = blocks
            .values()
            .filter(|block| block.meta_snapshot_gen > 0)
            .collect();
        candidates
            .sort_by_key(|block| (std::cmp::Reverse(block.meta_snapshot_gen), block.member_id));
        let usb_gen = blocks
            .values()
            .map(|block| block.pool_gen)
            .max()
            .ok_or(PoolError::NotFound)?;
        let mut warnings = Vec::new();
        let mut last = None;
        for block in candidates {
            let root = &nearby[&block.member_id].location;
            let snapshot = root.root.join(META_SNAPSHOT_FILE);
            let result = (|| {
                let db = MetaDb::restore_from_zst(&snapshot, &staged, block.meta_snapshot_sha256)?;
                validate_snapshot(db.connection(), block, usb_gen, blocks)?;
                Ok(db)
            })();
            let mut db = match result {
                Ok(db) => db,
                Err(error) => {
                    let error = root.format_error(MemberOp::Read, error);
                    warnings.push(error.to_string());
                    last = Some(error);
                    remove_db(&temp, META_DB_FILE)?;
                    continue;
                }
            };
            let unavailable = restore_degraded_evidence(&mut db, blocks, missing_members)?;
            let mut report =
                snapshot_recovery_report(db.connection(), block.raid_mode, &unavailable)?;
            verify_snapshot_mirrors(db.connection(), nearby, blocks, &unavailable, &mut report)?;
            drop(db);
            report.estimated_meta_bytes = fs::metadata(&staged)?.len();
            report.dry_run = options.dry_run;
            warnings.append(&mut report.warnings);
            report.warnings = warnings;
            if !options.dry_run {
                publish_rebuilt_metadata(&staged, &target, &sidecars, options.force)?;
            }
            return Ok(report);
        }
        Err(last.unwrap_or_else(|| invalid("no USB metadata snapshot available")))
    })();
    // A failed rollback can leave the former sidecars here for manual recovery.
    let _ = remove_db(&temp, META_DB_FILE);
    let _ = fs::remove_dir(&temp);
    result
}

fn restore_degraded_evidence(
    db: &mut MetaDb,
    blocks: &BTreeMap<u32, SuperblockV6>,
    missing: &[u32],
) -> Result<Vec<u32>> {
    let (db_epoch, db_active) = meta_db::degraded_evidence(db.connection())?;
    let markers: BTreeMap<_, _> = blocks
        .iter()
        .map(|(&id, block)| {
            Ok((
                id,
                block_setting::<UsbEvidence>(block, EVIDENCE_KEY)?.unwrap_or_default(),
            ))
        })
        .collect::<Result<_>>()?;
    let latest = markers
        .values()
        .max_by_key(|marker| marker.epoch)
        .copied()
        .unwrap_or_default();
    if latest.epoch < db_epoch {
        return Err(invalid(
            "snapshot degraded evidence is newer than the connected USB evidence",
        ));
    }
    let mut unavailable: BTreeSet<_> = missing.iter().copied().collect();
    for (&id, block) in blocks {
        if block.member_gen == 0 && block_setting::<[u8; 16]>(block, REPLACEMENT_KEY)?.is_some() {
            unavailable.insert(id);
        }
    }
    let target = latest.active.map(|e| e.missing_member_id);
    if let Some(evidence) = latest.active {
        let expected: [u8; 16] = db.connection().query_row(
            "SELECT member_uuid FROM members WHERE member_id=?1",
            [evidence.missing_member_id],
            |row| row.get(0),
        )?;
        if expected != evidence.missing_member_uuid
            || evidence.epoch != latest.epoch
            || unavailable.iter().any(|id| Some(*id) != target)
            || (db_epoch == latest.epoch && db_active != latest.active)
        {
            return Err(invalid(
                "degraded evidence cannot identify an authoritative survivor",
            ));
        }
        unavailable.insert(evidence.missing_member_id);
    }
    let generation = blocks
        .values()
        .map(|block| block.pool_gen)
        .max()
        .unwrap_or_default();
    if markers.iter().any(|(&id, marker)| {
        if Some(id) == target {
            marker.epoch >= latest.epoch && marker != &latest
        } else {
            marker != &latest || (target.is_some() && blocks[&id].member_gen != generation)
        }
    }) {
        return Err(invalid(
            "conflicting USB evidence or member generations require manual recovery",
        ));
    }
    let seq =
        db.connection()
            .query_row("SELECT last_tx_seq FROM pool_state WHERE id=1", [], |row| {
                row.get(0)
            })?;
    let mut dirt = Vec::new();
    if let Some(id) = target {
        let mut stmt = db.connection().prepare(
            "SELECT slab_id,kind,k,members_blob,state,stripe_idx
             FROM slabs JOIN stripe_alloc USING (slab_id)",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let slab = decode_slab(row)?;
            if slab.members.contains(&id) {
                dirt.push((slab.slab_id, row.get::<_, u8>(5)?, id));
            }
        }
    }
    db.commit_full(seq, |tx| {
        if db_active.is_some() && db_active != latest.active {
            meta_db::clear_degraded_evidence(tx, db_epoch)?;
        }
        if let Some(evidence) = latest.active {
            meta_db::record_degraded_evidence(tx, evidence)?;
        } else if latest.epoch > db_epoch {
            tx.execute(
                "UPDATE degraded_evidence SET epoch=?1 WHERE id=1",
                [latest.epoch],
            )?;
        }
        for (slab, row, id) in dirt {
            meta_db::set_write_intent(tx, slab, row, id, true)?;
        }
        Ok(())
    })?;
    Ok(unavailable.into_iter().collect())
}

fn verify_snapshot_mirrors(
    db: &rusqlite::Connection,
    nearby: &BTreeMap<u32, SlabMember>,
    blocks: &BTreeMap<u32, SuperblockV6>,
    unavailable: &[u32],
    report: &mut crate::RebuildReport,
) -> Result<()> {
    if !blocks
        .values()
        .any(|block| block.raid_mode == RaidMode::Raid5)
    {
        return Ok(());
    }
    let roots = nearby
        .iter()
        .filter(|(id, _)| blocks.contains_key(id))
        .map(|(&id, member)| (id, member.clone()))
        .collect();
    let io = io_runtime(&roots, Arc::default(), Arc::default())?;
    let mut stmt = db.prepare(
        "SELECT slab_id,kind,k,members_blob,state,stripe_idx
         FROM slabs JOIN stripe_alloc USING (slab_id) WHERE kind=1 AND live_clusters>0",
    )?;
    let mut rows = stmt.query([])?;
    let initial_losses = report.lost_ranges.len();
    while let Some(row) = rows.next()? {
        let slab = decode_slab(row)?;
        let stripe = row.get(5)?;
        let live = meta_db::stripe_mask(db, slab.slab_id, stripe)?.unwrap_or(0) as u16;
        let sources: Vec<_> = slab
            .members
            .iter()
            .copied()
            .filter(|id| !unavailable.contains(id))
            .collect();
        if sources.is_empty() {
            continue;
        }
        let mut full = Vec::new();
        let mut fallback = false;
        for &id in &sources {
            match io.read_clusters(id, slab.slab_id, stripe, live) {
                Ok(bytes) => full.push(bytes),
                Err(PoolError::MemberIo { .. }) => fallback = true,
                Err(error) => return Err(error),
            }
        }
        if !fallback && full.windows(2).all(|pair| pair[0] == pair[1]) {
            continue;
        }
        let mut lost = 0u128;
        for slot in 0..super::STRIPE_CLUSTERS {
            let bit = 1 << slot;
            if live & bit == 0 {
                continue;
            }
            let mut good = None;
            for &id in &sources {
                match io.read_clusters(id, slab.slab_id, stripe, bit) {
                    Ok(bytes) if good.as_ref().is_some_and(|copy| copy != &bytes) => {
                        return Err(invalid(format!("mirror copies disagree at slab {}, row {stripe}, slot {slot}; no authoritative source", slab.slab_id)));
                    }
                    Ok(bytes) => good = Some(bytes),
                    Err(PoolError::MemberIo { .. }) => {}
                    Err(error) => return Err(error),
                }
            }
            if good.is_none() {
                lost |= u128::from(bit);
            }
        }
        if lost != 0 {
            report.recovered_stripes = report.recovered_stripes.saturating_sub(1);
            let ranges = row_lost_ranges(db, slab.slab_id, stripe, lost)?;
            report.lost_bytes += ranges.iter().map(|range| range.len).sum::<u64>();
            report.lost_ranges.extend(ranges);
        }
    }
    if report.lost_ranges.len() != initial_losses {
        report
            .lost_ranges
            .sort_by_key(|range| (range.file_id, range.offset));
        let mut files = BTreeMap::<u64, u64>::new();
        for range in &report.lost_ranges {
            *files.entry(range.file_id).or_default() += range.len;
        }
        let total: u64 =
            db.query_row("SELECT count(*) FROM nodes WHERE kind=0", [], |r| r.get(0))?;
        report.recovered_files = total.saturating_sub(files.len() as u64);
        report.partial_files = 0;
        report.unrecoverable_files = 0;
        for (file, bytes) in files {
            let size: u64 =
                db.query_row("SELECT size FROM nodes WHERE file_id=?1", [file], |r| {
                    r.get(0)
                })?;
            report.partial_files += u64::from(bytes < size);
            report.unrecoverable_files += u64::from(bytes >= size);
        }
    }
    Ok(())
}

fn snapshot_recovery_report(
    db: &rusqlite::Connection,
    raid_mode: RaidMode,
    missing_members: &[u32],
) -> Result<crate::RebuildReport> {
    let file_count: u64 =
        db.query_row("SELECT count(*) FROM nodes WHERE kind=0", [], |r| r.get(0))?;
    let recovered_stripes = db.query_row(
        "SELECT count(*) FROM stripe_alloc WHERE live_clusters>0",
        [],
        |r| r.get(0),
    )?;
    let mut report = crate::RebuildReport {
        recovered_files: file_count,
        recovered_stripes,
        missing_members: missing_members.to_vec(),
        ..Default::default()
    };
    if missing_members.is_empty() {
        return Ok(report);
    }

    let allowed = usize::from(raid_mode == RaidMode::Raid5);
    let missing_set: BTreeSet<_> = missing_members.iter().copied().collect();
    let mut slabs = db.prepare("SELECT slab_id,kind,k,members_blob,state FROM slabs")?;
    let mut live_stripes =
        db.prepare("SELECT count(*) FROM stripe_alloc WHERE slab_id=?1 AND live_clusters>0")?;
    let mut extents = db.prepare(
        "SELECT n.file_id,n.size,e.logical_cluster,e.cluster_len
         FROM file_extents e JOIN nodes n ON n.file_id=e.file_id
         WHERE e.slab_id=?1 AND n.kind=0",
    )?;
    let mut file_losses = BTreeMap::new();
    let mut slab_rows = slabs.query([])?;
    while let Some(row) = slab_rows.next()? {
        let slab = decode_slab(row)?;
        let missing = slab
            .members
            .iter()
            .filter(|id| missing_set.contains(id))
            .count();
        if missing == 1 && allowed == 1 {
            report.unprotected_stripes +=
                live_stripes.query_row([slab.slab_id], |r| r.get::<_, u64>(0))?;
        }
        if missing <= allowed {
            continue;
        }
        report.recovered_stripes -=
            live_stripes.query_row([slab.slab_id], |r| r.get::<_, u64>(0))?;
        let mut rows = extents.query([slab.slab_id])?;
        while let Some(row) = rows.next()? {
            let file_id: u64 = row.get(0)?;
            let size: u64 = row.get(1)?;
            let offset = row.get::<_, u64>(2)?.saturating_mul(CLUSTER);
            let len = row
                .get::<_, u64>(3)?
                .saturating_mul(CLUSTER)
                .min(size.saturating_sub(offset));
            if len == 0 {
                continue;
            }
            let (file_lost, _, path) = match file_losses.entry(file_id) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((0, size, snapshot_file_path(db, file_id)?))
                }
            };
            *file_lost += len;
            report.lost_bytes += len;
            report.lost_ranges.push(crate::LostRange {
                file_id,
                path: path.clone(),
                offset,
                len,
                kind: crate::LostRangeKind::Missing,
            });
        }
    }
    report
        .lost_ranges
        .sort_unstable_by_key(|range| (range.file_id, range.offset));
    if !file_losses.is_empty() {
        report.partial_files = file_losses
            .values()
            .filter(|(lost, size, _)| lost < size)
            .count() as u64;
        report.unrecoverable_files = file_losses.len() as u64 - report.partial_files;
        report.recovered_files -= file_losses.len() as u64;
        report
            .warnings
            .push("missing member count exceeds RAID fault tolerance".into());
    }
    Ok(report)
}

fn snapshot_file_path(db: &rusqlite::Connection, mut id: u64) -> Result<String> {
    let mut parts = Vec::new();
    let mut seen = BTreeSet::new();
    while id != ROOT {
        if !seen.insert(id) {
            return Err(invalid("cycle in snapshot file path"));
        }
        let node =
            meta_db::get_node(db, id)?.ok_or_else(|| invalid("missing snapshot path node"))?;
        parts.push(node.name);
        id = node.parent_id;
    }
    parts.reverse();
    Ok(parts.join("/"))
}

fn validate_snapshot(
    db: &rusqlite::Connection,
    block: &SuperblockV6,
    usb_gen: u64,
    blocks: &BTreeMap<u32, SuperblockV6>,
) -> Result<()> {
    let (pool_id, raid, generation, snapshot_gen, config_json) = db.query_row(
        "SELECT pool_id,raid_mode,pool_gen,last_backup_gen,config_json FROM pool_state WHERE id=1",
        [],
        |r| {
            Ok((
                r.get::<_, [u8; 16]>(0)?,
                r.get::<_, u8>(1)?,
                r.get::<_, u64>(2)?,
                r.get::<_, u64>(3)?,
                r.get::<_, String>(4)?,
            ))
        },
    )?;
    if generation > usb_gen {
        return Err(PoolError::FencingMismatch {
            local_gen: generation,
            usb_gen,
        });
    }
    let mut stmt = db.prepare("SELECT member_id,member_uuid FROM members ORDER BY member_id")?;
    let ids = stmt
        .query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, [u8; 16]>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let config: V6PoolConfig = serde_json::from_str(&config_json)?;
    if pool_id != block.pool_id
        || raid != raid_number(block.raid_mode)
        || config.raid_mode != block.raid_mode
        || snapshot_gen != block.meta_snapshot_gen
        || ids.len() != block.member_count as usize
        || member_uuids_hash(&ids) != block.member_uuids_hash
        || blocks
            .iter()
            .any(|(&id, b)| ids.binary_search(&(id, b.member_uuid)).is_err())
    {
        return Err(PoolError::MemberMismatch(
            "snapshot identity, generation or membership does not match USB superblocks".into(),
        ));
    }
    validate_storage_layout(db, block.raid_mode, |id| {
        ids.binary_search_by_key(&id, |&(id, _)| id).is_ok()
    })?;
    Ok(())
}

fn publish_rebuilt_metadata(
    staged: &Path,
    target: &Path,
    sidecars: &[&str],
    force: bool,
) -> Result<()> {
    let parent = target.parent().unwrap();
    let staging = staged.parent().unwrap();
    let mut moved = Vec::new();
    let result = (|| {
        for name in sidecars {
            let source = parent.join(name);
            if source.try_exists()? {
                if !force {
                    return Err(PoolError::AlreadyExists);
                }
                let backup = staging.join(format!("old-{name}"));
                rename_durable(&source, &backup, false)?;
                moved.push((source, backup));
            }
        }
        if force {
            rename_durable(staged, target, true)?;
        } else {
            fs::hard_link(staged, target)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        for (source, backup) in moved.into_iter().rev() {
            rename_durable(&backup, &source, false)?;
        }
        return Err(error);
    }
    for (_, backup) in moved {
        crate::common::model::remove_if_present(&backup)?;
    }
    sync_parent(target)?;
    Ok(())
}

impl V6Pool {
    pub fn init(members: Vec<SlabMember>, meta_dir: &Path, config: V6PoolConfig) -> Result<Self> {
        Self::init_registered(
            members,
            meta_dir,
            config,
            *uuid::Uuid::new_v4().as_bytes(),
            CacheMode::WriteBack,
            crate::DEFAULT_RAM_CACHE_BYTES,
            0,
        )
    }

    pub(crate) fn init_registered(
        members: Vec<SlabMember>,
        meta_dir: &Path,
        config: V6PoolConfig,
        pool_id: [u8; 16],
        cache_mode: CacheMode,
        ram_cache_bytes: u64,
        reserve_percent: u8,
    ) -> Result<Self> {
        let roots = supplied_members(members, meta_dir)?;
        let minimum = if config.raid_mode == RaidMode::Raid5 {
            2
        } else {
            1
        };
        if roots.len() < minimum || config.pool_name.trim().is_empty() {
            return Err(PoolError::InvalidConfig(
                "invalid v6 pool name or member count".into(),
            ));
        }
        let lock = open_lock(meta_dir)?;
        if meta_dir.join(META_DB_FILE).try_exists()? {
            return Err(PoolError::AlreadyExists);
        }
        let flight = Arc::new(IoFlightRecorder::default());
        let limiter = Arc::new(HubWriteLimiter::default());
        for member in roots.values() {
            let root = &member.location;
            for name in [SUPERBLOCK_FILE, META_SNAPSHOT_FILE] {
                if root
                    .root
                    .join(name)
                    .try_exists()
                    .map_err(|e| root.error(MemberOp::Probe, e))?
                {
                    return Err(PoolError::AlreadyExists);
                }
            }
        }
        let io = io_runtime(&roots, Arc::clone(&limiter), Arc::clone(&flight))?;
        let ids: Vec<_> = roots
            .keys()
            .map(|&id| (id, *uuid::Uuid::new_v4().as_bytes()))
            .collect();
        let hash = member_uuids_hash(&ids);
        let mut json = serde_json::to_value(&config)?;
        json["meta_dir"] = serde_json::to_value(meta_dir)?;
        json["cache_mode"] = serde_json::to_value(cache_mode)?;
        json["ram_cache_bytes"] = ram_cache_bytes.into();
        json["reserve_percent"] = reserve_percent.into();
        let json = serde_json::to_string(&json)?;
        let mut sizes = BTreeMap::new();
        for (&id, member) in &roots {
            let (size, _) = disk_space(&member.location.root)
                .map_err(|e| member.location.error(MemberOp::Space, e))?;
            let capacity = size.min(config.member_quota(id).unwrap_or(u64::MAX));
            sizes.insert(id, capacity);
        }
        let mut blocks = BTreeMap::new();
        let mut db = MetaDb::open(&meta_dir.join(META_DB_FILE))?;
        extension_schema(&mut db)?;
        db.commit_full(0, |tx| {
            tx.execute(
                "INSERT INTO pool_state VALUES (1,?1,?2,?3,1,2,1,0,0,?4)",
                params![
                    pool_id,
                    config.pool_name,
                    raid_number(config.raid_mode),
                    json
                ],
            )?;
            meta_db::upsert_node(tx, &new_node(ROOT, 0, "", NodeKind::Directory, 0x10))?;
            for &(id, uuid) in &ids {
                tx.execute(
                    "INSERT INTO members VALUES (?1,?2,1,?3,1)",
                    params![id, uuid, sizes[&id]],
                )?;
                tx.execute(
                    "INSERT INTO v6_member_labels VALUES (?1,?2)",
                    params![id, roots[&id].location.label],
                )?;
                blocks.insert(
                    id,
                    SuperblockV6 {
                        flags: 0,
                        pool_id,
                        pool_name: config.pool_name.clone(),
                        raid_mode: config.raid_mode,
                        member_id: id,
                        member_uuid: uuid,
                        member_count: roots.len() as u32,
                        member_uuids_hash: hash,
                        pool_gen: 1,
                        member_gen: 1,
                        meta_snapshot_gen: 0,
                        meta_snapshot_sha256: [0; 32],
                        config_json: json.clone(),
                    },
                );
            }
            Ok(())
        })?;
        let mut state = State::assemble(
            db,
            meta_dir,
            roots,
            blocks,
            Some(io),
            limiter,
            flight,
            lock,
            V6OpenOptions::default(),
        )?;
        state.snapshot()?;
        state
            .stage
            .set_sync_full(state.cache_mode == CacheMode::WriteThrough)?;
        Self::start(state, meta_dir)
    }

    pub fn open(members: Vec<SlabMember>, meta_dir: &Path, options: V6OpenOptions) -> Result<Self> {
        Self::open_with_device_identities(members, meta_dir, options, BTreeMap::new())
    }

    /// Open with session-only physical identity overrides for member paths.
    pub fn open_with_device_identities(
        members: Vec<SlabMember>,
        meta_dir: &Path,
        options: V6OpenOptions,
        device_identities: BTreeMap<PathBuf, crate::MemberDeviceIdentity>,
    ) -> Result<Self> {
        let nearby = supplied_members(members, meta_dir)?;
        let lock = open_lock(meta_dir)?;
        let flight = Arc::new(IoFlightRecorder::default());
        let blocks = scan(&nearby, &flight)?;
        let latest = blocks
            .values()
            .max_by_key(|b| b.pool_gen)
            .ok_or(PoolError::NotFound)?
            .clone();
        let local_path = meta_dir.join(META_DB_FILE);
        let mut local = None;
        let mut stale_generation = None;
        if local_path.try_exists()? {
            let db = MetaDb::open(&local_path)?;
            let identity = db
                .connection()
                .query_row(
                    "SELECT pool_id,pool_gen FROM pool_state WHERE id=1",
                    [],
                    |r| Ok((r.get::<_, [u8; 16]>(0)?, r.get::<_, u64>(1)?)),
                )
                .optional()?;
            match identity {
                Some((id, _)) if id != latest.pool_id => {
                    return Err(PoolError::MemberMismatch(
                        "local metadata belongs to another pool".into(),
                    ));
                }
                Some((_, generation)) if generation == latest.pool_gen => local = Some(db),
                Some((_, generation)) if generation > latest.pool_gen => {
                    return Err(PoolError::FencingMismatch {
                        local_gen: generation,
                        usb_gen: latest.pool_gen,
                    });
                }
                Some((_, generation)) => stale_generation = Some(generation),
                None => {}
            }
        }
        let matched = local.is_some();
        let mut db = if let Some(db) = local {
            db
        } else {
            if let Some(local_gen) = stale_generation {
                if blocks.values().all(|block| block.meta_snapshot_gen == 0) {
                    return Err(PoolError::FencingMismatch {
                        local_gen,
                        usb_gen: latest.pool_gen,
                    });
                }
            }
            let missing_members: Vec<_> = latest
                .member_ids()
                .into_iter()
                .filter(|id| !blocks.contains_key(id))
                .collect();
            restore_snapshot(
                meta_dir,
                &nearby,
                &blocks,
                &missing_members,
                &crate::RebuildOptions {
                    force: true,
                    dry_run: false,
                },
            )?;
            MetaDb::open(&local_path)?
        };
        extension_schema(&mut db)?;
        let limiter = Arc::new(HubWriteLimiter::default());
        let mut state = State::assemble(
            db, meta_dir, nearby, blocks, None, limiter, flight, lock, options,
        )?;
        state.device_identities = device_identities;
        if state.pool_id != latest.pool_id {
            return Err(invalid(
                "snapshot pool ID differs from the member superblocks",
            ));
        }
        if matched && options.read_only {
            let pending = state.redo.replay_pending(state.pool_id, state.generation)?;
            if !pending.is_empty() {
                return Err(PoolError::PoolFaulted(
                    "pending Redo requires a writable open".into(),
                ));
            }
        } else if matched {
            state.replay_member_spill(meta_dir)?;
            state.replay()?;
            state.recover_wb_intents()?;
        }
        if !options.read_only {
            state.scheduler.discard_old_segments()?;
            state.purge_orphan_stage()?;
            if matched {
                state.restore_staged_sizes()?;
            }
            state.advance_generation()?;
            state
                .stage
                .set_sync_full(state.cache_mode == CacheMode::WriteThrough)?;
        }
        Self::start(state, meta_dir)
    }

    fn start(state: State, meta_dir: &Path) -> Result<Self> {
        let timings = state.timings.clone();
        let pool_id = uuid::Uuid::from_bytes(state.pool_id).to_string();
        let flight = Arc::clone(&state.flight);
        let read_only = state.read_only;
        let is_write_through = state.cache_mode == CacheMode::WriteThrough;
        let members = state.expected.keys().copied().collect::<Vec<_>>();
        if !read_only {
            for &id in &members {
                if !state.roots.contains_key(&id) || state.stale.contains(&id) {
                    state.scheduler.mark_stale(id)?;
                }
            }
        }
        let pool = Self {
            inner: Arc::new(Inner {
                timings,
                scheduler: Arc::clone(&state.scheduler),
                state: Mutex::new(Some(state)),
                drain_lock: Mutex::default(),
                drain_done: Condvar::new(),
                drain_wake: (Mutex::default(), Condvar::new()),
                flight,
                foreground_writes: AtomicUsize::new(0),
            }),
            threads: Mutex::default(),
            stop: Arc::new((Mutex::new(false), Condvar::new())),
            shutdown: Mutex::default(),
        };
        if !read_only {
            for id in members {
                let inner = Arc::clone(&pool.inner);
                let stop = Arc::clone(&pool.stop);
                let worker = thread::Builder::new()
                    .name(format!("v6-wb-{id}"))
                    .spawn(move || inner.member_writer(id, &stop))?;
                pool.threads.lock().unwrap().push(worker);
            }
            for (name, maintenance) in [("v6-drain", false), ("v6-maintenance", true)] {
                let inner = Arc::clone(&pool.inner);
                let stop = Arc::clone(&pool.stop);
                let worker = thread::Builder::new()
                    .name(name.into())
                    .spawn(move || loop {
                        if maintenance {
                            let (done, _) = stop
                                .1
                                .wait_timeout_while(
                                    stop.0.lock().unwrap(),
                                    Duration::from_secs(1),
                                    |done| !*done,
                                )
                                .unwrap();
                            if *done {
                                break;
                            }
                        } else {
                            let poll = if is_write_through {
                                WT_DRAIN_POLL
                            } else {
                                Duration::from_secs(1)
                            };
                            let timeout = inner
                                .with(|state| {
                                    let poll = state
                                        .wb_small_wait(Instant::now())
                                        .map_or(poll, |wait| poll.min(wait));
                                    Ok(state.wt_drain_grace.as_ref().map_or(poll, |grace| {
                                        poll.min(
                                            grace
                                                .deadline
                                                .saturating_duration_since(Instant::now()),
                                        )
                                    }))
                                })
                                .unwrap_or(poll);
                            let (mut wake, _) = inner
                                .drain_wake
                                .1
                                .wait_timeout_while(
                                    inner.drain_wake.0.lock().unwrap(),
                                    timeout,
                                    |wake| !*wake,
                                )
                                .unwrap();
                            *wake = false;
                        }
                        if *stop.0.lock().unwrap() {
                            break;
                        }
                        let result = if maintenance {
                            if inner.foreground_writes.load(Ordering::Acquire) != 0 {
                                continue;
                            }
                            let Ok(_drain) = inner.drain_lock.try_lock() else {
                                continue;
                            };
                            inner.with(|state| {
                                if inner.foreground_writes.load(Ordering::Acquire) == 0 {
                                    state.background_maintenance()?;
                                }
                                Ok(())
                            })
                        } else {
                            let _drain = inner.lock_drain("background_poll");
                            inner.background_drain()
                        };
                        if let Err(error) = result {
                            let _ = inner.with(|state| {
                                state.remember(&error);
                                Ok(())
                            });
                        }
                    })?;
                pool.threads.lock().unwrap().push(worker);
            }
        }
        if pool.inner.timings.is_some() {
            let mut mounts = DIAGNOSTIC_MOUNTS.lock().unwrap();
            mounts.retain(|_, inner| inner.strong_count() != 0);
            mounts.insert(
                (pool_id, meta_dir.to_path_buf()),
                Arc::downgrade(&pool.inner),
            );
        }
        Ok(pool)
    }

    fn with<T>(&self, op: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        self.inner.with(op)
    }

    pub fn is_read_only(&self) -> bool {
        self.inner
            .state
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|s| s.read_only)
    }

    pub fn reserve_percent(&self) -> u8 {
        self.with(|s| Ok(s.reserve_percent)).unwrap_or(0)
    }

    pub fn set_reserve_percent(&self, percent: u8, persist: bool) -> Result<()> {
        if percent > 50 {
            return Err(PoolError::InvalidConfig(
                "reserve percent must be 0 through 50".into(),
            ));
        }
        self.with(|s| {
            if persist {
                s.writable()?;
                let changed = s.commit_meta_full(s.tx_seq, |tx| {
                    let raw: String =
                        tx.query_row("SELECT config_json FROM pool_state WHERE id=1", [], |row| {
                            row.get(0)
                        })?;
                    let mut config: serde_json::Value = serde_json::from_str(&raw)?;
                    if config["reserve_percent"].as_u64() == Some(u64::from(percent)) {
                        return Ok(false);
                    }
                    config["reserve_percent"] = percent.into();
                    tx.execute(
                        "UPDATE pool_state SET config_json=?1 WHERE id=1",
                        [config.to_string()],
                    )?;
                    Ok(true)
                })?;
                if changed {
                    s.backed_up_tx = None;
                }
            }
            s.invalidate_capacity();
            s.reserve_percent = percent;
            Ok(())
        })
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

    pub fn set_auto_backup_snapshot(&self, enabled: bool) -> Result<()> {
        self.with(|s| {
            s.auto_backup_snapshot = enabled;
            Ok(())
        })
    }

    pub fn shutdown(&self, drain: bool) -> Result<()> {
        self.shutdown_report(drain, false).map(|_| ())
    }

    pub(crate) fn shutdown_report(
        &self,
        drain: bool,
        backup_snapshot: bool,
    ) -> Result<ShutdownReport> {
        let _serial = self.shutdown.lock().unwrap();
        let mut report = ShutdownReport {
            local_synced: true,
            ..Default::default()
        };
        {
            let _drain = self.inner.lock_drain("shutdown");
            let mut guard = self.inner.state.lock().unwrap();
            if drain {
                while let Some(state) = guard.as_ref() {
                    if state.read_only {
                        break;
                    }
                    state.writable()?;
                    if state.pending_stage_bytes()? == 0 && state.wb_rows.is_empty() {
                        break;
                    }
                    drop(guard);
                    self.inner.wait_wb_usb()?;
                    self.inner.drain_locked(None, "shutdown")?;
                    guard = self.inner.state.lock().unwrap();
                }
            }
            if let Some(state) = guard.as_mut() {
                if !state.read_only {
                    state.writable()?;
                    if !drain && state.cache_mode == CacheMode::WriteBack {
                        state.sync_wb_locally(None)?;
                    }
                    state.clear_wb_reservations()?;
                    state.flush_pending_usb_batch()?;
                    state.clean_stage()?;
                }
                if drain && !state.read_only {
                    state.advance_generation()?;
                    if backup_snapshot && state.roots.len() >= state.expected.len().min(3) {
                        state.snapshot()?;
                        report.snapshot_backed_up = true;
                    }
                } else if !state.read_only {
                    for id in state.streams.ids() {
                        state.stage_stream_tail(id, false, SyncMode::Full)?;
                        state.streams.forget(id);
                    }
                    if state.cache_mode == CacheMode::WriteThrough {
                        state.stage.flush_durable()?;
                    }
                    state.flush_size_cleanup(None, SyncMode::Full)?;
                    state.flush_range_cleanup(None, SyncMode::Full)?;
                    state.persist_member_write_speeds_on_close()?;
                }
                state.flush_write_back_databases()?;
                report.pending_stage_bytes = state.pending_stage_bytes()?;
                guard.take();
            }
        }
        *self.stop.0.lock().unwrap() = true;
        self.stop.1.notify_all();
        self.inner.wake_drain();
        for worker in self.threads.lock().unwrap().drain(..) {
            worker
                .join()
                .map_err(|_| invalid("v6 background worker panicked"))?;
        }
        Ok(report)
    }
}

impl Inner {
    fn member_writer(&self, id: u32, stop: &(Mutex<bool>, Condvar)) {
        let mut writes = VecDeque::<(RowKey, u64, Instant, Completion<()>)>::new();
        let mut flush = None::<(BTreeMap<RowKey, u64>, Instant, Completion<()>)>;
        loop {
            if *stop.0.lock().unwrap() {
                break;
            }
            let result = (|| {
                while let Some((key, epoch, started, completion)) = writes.front_mut() {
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
                    let (key, epoch) = (*key, *epoch);
                    writes.pop_front();
                    self.scheduler
                        .complete_inflight(id, key, epoch, result.is_ok())?;
                    result?;
                    self.with(|state| {
                        state.release_quarantine(false);
                        Ok(())
                    })?;
                }
                if let Some((_, started, completion)) = &mut flush {
                    if let Some(result) = completion.try_wait() {
                        let (rows, _, _) = flush.take().unwrap();
                        if let Err(error) = result {
                            self.scheduler.complete_flush(id, &rows, false)?;
                            return Err(error);
                        }
                        self.with(|state| state.finish_wb_member_flush(id, &rows))?;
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
                let (io, force) =
                    self.with(|state| Ok((Arc::clone(&state.io), state.wb_flush_requests != 0)))?;
                if flush.is_none() {
                    let age = if force { Duration::ZERO } else { WB_FLUSH_IDLE };
                    if let Some(rows) =
                        self.scheduler
                            .take_unflushed_if_due(id, WB_FLUSH_BYTES, age)
                    {
                        let priority = if self.scheduler.is_straggler(id) {
                            IoPriority::StragglerDrain
                        } else {
                            IoPriority::FastWrite
                        };
                        flush =
                            Some((rows, Instant::now(), io.enqueue_flush_member(id, priority)?));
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
                        Ok(completion) => {
                            writes.push_back((key, epoch, Instant::now(), completion))
                        }
                        Err(error) => {
                            self.scheduler.complete_inflight(id, key, epoch, false)?;
                            return Err(error);
                        }
                    }
                }
                Ok(())
            })();
            if let Err(error) = result {
                let _ = self.scheduler.mark_stale(id);
                let _ = self.with(|state| {
                    if matches!(error, PoolError::MemberIo { .. }) {
                        state.stale.insert(id);
                        state.invalidate_capacity();
                        state.disk_free_cache = None;
                        let _ = state.observe(Err::<(), _>(error));
                    } else {
                        state.remember(&error);
                        state.pending = true;
                    }
                    Ok(())
                });
            }
            let (done, _) = stop
                .1
                .wait_timeout_while(stop.0.lock().unwrap(), WB_POLL, |done| !*done)
                .unwrap();
            if *done {
                break;
            }
        }
    }

    fn wait_wb_usb(&self) -> Result<()> {
        self.with(|state| {
            state.wb_flush_requests += 1;
            Ok(())
        })?;
        let deadline = Instant::now() + WB_IO_TIMEOUT;
        let result = (|| loop {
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
            thread::sleep(WB_POLL);
        })();
        let _ = self.with(|state| {
            state.wb_flush_requests -= 1;
            Ok(())
        });
        result
    }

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

    fn run_drain_action(&self, action: DrainAction) -> Result<()> {
        match action {
            DrainAction::None => Ok(()),
            DrainAction::Wake => {
                self.wake_drain();
                Ok(())
            }
            DrainAction::Drain(file, reason) => self.drain_unlocked(file, reason),
        }
    }

    fn lock_drain(&self, reason: &'static str) -> MutexGuard<'_, ()> {
        let _timer = diagnostics::time(&self.timings, "v6.drain.lock_wait", Some(reason));
        self.drain_lock.lock().unwrap()
    }

    fn drain_unlocked(&self, file: Option<u64>, reason: &'static str) -> Result<()> {
        let _drain = self.lock_drain(reason);
        self.drain_locked(file, reason)
    }

    fn create_large_slab_unlocked(&self, file: u64) -> Result<()> {
        let _drain = self.lock_drain("create_large_slab");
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

    fn background_drain(&self) -> Result<()> {
        self.with(|state| {
            state.writable()?;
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

    fn flush_queued_rows_unlocked(&self) -> Result<()> {
        let _drain = self.lock_drain("foreground_queued_rows");
        self.flush_queued_rows_locked("foreground_queued_rows")
    }

    fn flush_queued_rows_locked(&self, reason: &'static str) -> Result<()> {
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

    fn drain_locked(&self, file: Option<u64>, reason: &'static str) -> Result<()> {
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

impl Drop for V6Pool {
    fn drop(&mut self) {
        *self.stop.0.lock().unwrap() = true;
        self.stop.1.notify_all();
        self.inner.wake_drain();
        for worker in self.threads.get_mut().unwrap().drain(..) {
            let _ = worker.join();
        }
    }
}

impl State {
    fn assemble(
        db: MetaDb,
        dir: &Path,
        nearby: BTreeMap<u32, SlabMember>,
        blocks: BTreeMap<u32, SuperblockV6>,
        init_io: Option<SlabIoRuntime>,
        limiter: Arc<HubWriteLimiter>,
        flight: Arc<IoFlightRecorder>,
        lock: File,
        options: V6OpenOptions,
    ) -> Result<Self> {
        let V6OpenOptions {
            read_only,
            auto_backup_snapshot,
        } = options;
        let (pool_id, local_gen, tx_seq, json, raid) = db.connection().query_row(
            "SELECT pool_id,pool_gen,last_tx_seq,config_json,raid_mode FROM pool_state WHERE id=1",
            [],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get::<_, u64>(1)?,
                    r.get(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, u8>(4)?,
                ))
            },
        )?;
        let config = serde_json::from_str::<V6PoolConfig>(&json)?;
        if raid != raid_number(config.raid_mode) {
            return Err(invalid(
                "metadata RAID mode does not match its configuration",
            ));
        }
        let settings: serde_json::Value = serde_json::from_str(&json)?;
        let cache_mode = serde_json::from_value(settings["cache_mode"].clone()).unwrap_or_default();
        let ram_cache_bytes = settings["ram_cache_bytes"]
            .as_u64()
            .unwrap_or(crate::DEFAULT_RAM_CACHE_BYTES);
        let reserve_percent = settings["reserve_percent"].as_u64().unwrap_or(0).min(50) as u8;
        let reserve_backed_up = blocks.values().all(|block| {
            serde_json::from_str::<serde_json::Value>(&block.config_json).is_ok_and(|config| {
                config["reserve_percent"].as_u64().unwrap_or(0).min(50)
                    == u64::from(reserve_percent)
            })
        });
        let expected: BTreeMap<_, _> = {
            let mut stmt = db.connection().prepare(
                "SELECT member_id,COALESCE(label,''),member_uuid,capacity_bytes FROM members
                 LEFT JOIN v6_member_labels USING (member_id)",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    (
                        r.get::<_, String>(1)?,
                        r.get::<_, [u8; 16]>(2)?,
                        r.get::<_, u64>(3)?,
                    ),
                ))
            })?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let hash = member_uuids_hash(
            &expected
                .iter()
                .map(|(&id, v)| (id, v.1))
                .collect::<Vec<_>>(),
        );
        for (&id, b) in &blocks {
            if expected.get(&id).is_none_or(|v| v.1 != b.member_uuid)
                || hash != b.member_uuids_hash
                || b.member_count as usize != expected.len()
                || b.pool_id != pool_id
                || b.raid_mode != config.raid_mode
            {
                let error = nearby[&id].location.format_error(
                    MemberOp::Manifest,
                    invalid("superblock does not match local membership"),
                );
                capture(&flight, id, &error);
                return Err(error);
            }
        }
        let allocation = validate_storage_layout(db.connection(), config.raid_mode, |id| {
            expected.contains_key(&id)
        })?;
        let generation = blocks
            .values()
            .map(|b| b.pool_gen)
            .max()
            .unwrap_or(local_gen);
        let stale = blocks
            .iter()
            .filter_map(|(&id, b)| (b.member_gen < generation).then_some(id))
            .collect();
        let roots = nearby
            .iter()
            .filter(|(id, _)| blocks.contains_key(id))
            .map(|(&id, m)| (id, m.clone()))
            .collect();
        let io = match init_io {
            Some(io) => io,
            None => io_runtime(&roots, Arc::clone(&limiter), Arc::clone(&flight))?,
        };
        flight.set_member_labels(
            expected
                .iter()
                .map(|(&id, (label, _, _))| {
                    (
                        id,
                        nearby
                            .get(&id)
                            .map_or_else(|| label.clone(), |m| m.location.label.clone()),
                    )
                })
                .collect(),
        );
        let timings = diagnostics::enabled().then(Arc::default);
        let mut db = db;
        db.timings = timings.clone();
        let mut stage = StageStore::open_for_pool(dir, pool_id)?;
        stage.timings = timings.clone();
        let scheduler = Arc::new(MemberWriteScheduler::new(
            SpillStore::new(dir, pool_id, generation)?,
            ram_cache_bytes,
            config.max_cache_bytes,
        ));
        scheduler.register_members(expected.keys().copied());
        let mut state = Self {
            scheduler,
            wb_rows: BTreeMap::new(),
            wb_extents: BTreeMap::new(),
            wb_epochs: 0..0,
            wb_reserved: BTreeMap::new(),
            wb_flush_requests: 0,
            wb_sealed_tails: BTreeSet::new(),
            quarantine_rows: BTreeMap::new(),
            admitting_rows: BTreeSet::new(),
            capacity_gen: 0,
            cached_small_writable: None,
            timings,
            db,
            config,
            cache_mode,
            ram_cache_bytes,
            assembly_reserved_bytes: 0,
            reserve_percent,
            reservations: Arc::default(),
            device_identities: BTreeMap::new(),
            resolved_identities: RefCell::new(BTreeMap::new()),
            compacted_slabs: 0,
            open_files: BTreeMap::new(),
            nodes: RefCell::default(),
            extent_free_files: HashSet::new(),
            roots,
            nearby,
            blocks,
            expected,
            stale,
            io: Arc::new(io),
            draining_files: BTreeSet::new(),
            flushing_files: BTreeSet::new(),
            unflushed_files: BTreeSet::new(),
            flight,
            limiter,
            _lock: lock,
            generation,
            pool_id,
            tx_seq,
            next_seq: tx_seq,
            redo_in_flight: false,
            read_only,
            pending: false,
            fault: None,
            stage,
            streams: SequentialStreamTracker::default(),
            redo: RedoJournal::open(dir)?,
            inflight_rows: VecDeque::new(),
            detached_drain_rows: 0,
            unflushed_rows: 0,
            diagnostic_unflushed_clusters: 0,
            slab_cache: allocation.slabs,
            stripe_masks_cache: allocation.masks,
            free_rows_fifo: allocation.free_rows,
            disk_free_cache: None,
            has_pending_stage_cleanup: false,
            has_pending_range_cleanup: false,
            pending_size_cleanup: BTreeSet::new(),
            completed_size_cleanup: BTreeSet::new(),
            completed_range_cleanup: BTreeSet::new(),
            last_root_probe: None,
            unflushed_members: BTreeSet::new(),
            last_activity: Instant::now(),
            wt_drain_grace: None,
            auto_backup_snapshot,
            backup_at: Instant::now(),
            backed_up_tx: reserve_backed_up.then_some(tx_seq),
            maintained_tx: tx_seq,
        };
        {
            let mut stmt = state
                .db
                .connection()
                .prepare("SELECT member_id, ewma_kib_s FROM v6_member_perf")?;
            let persisted = stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<BTreeMap<u32, u64>>>()?;
            state.io.seed_member_write_speeds(&persisted);
        }
        state.reload_stage_cleanup()?;
        state.load_recovery_targets()?;
        if !state.read_only {
            state.advance_next_slab_id_past_existing()?;
        }
        for id in state.missing_ids() {
            state.member_failure(id, MemberOp::Open, "member is offline".to_owned());
        }
        Ok(state)
    }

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
        self.fault = Some(PoolFaultInfo::from_error(error));
    }

    fn restore_flight_labels(&self) {
        self.flight.set_member_labels(
            self.expected
                .iter()
                .map(|(&id, (label, _, _))| {
                    (
                        id,
                        self.nearby
                            .get(&id)
                            .map_or_else(|| label.clone(), |m| m.location.label.clone()),
                    )
                })
                .collect(),
        );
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

    fn missing_ids(&self) -> Vec<u32> {
        self.expected
            .keys()
            .filter(|id| !self.roots.contains_key(id))
            .copied()
            .collect()
    }

    fn validate_replacement_devices(&self, blocks: &BTreeMap<u32, SuperblockV6>) -> Result<()> {
        let conn = self.db.connection();
        let pending: BTreeMap<_, _> = meta_db::pending_rebuilds(conn)?.into_iter().collect();
        let mut stmt = conn.prepare("SELECT member_id,token FROM v6_replacement_identity")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id: u32 = row.get(0)?;
            let token: [u8; 16] = row.get(1)?;
            if let Some(block) = blocks.get(&id) {
                let found = block_setting::<[u8; 16]>(block, REPLACEMENT_KEY)?;
                // An initial block can be durable before its rebuild transaction.
                let initial_rebuild =
                    !pending.contains_key(&id) && block.member_gen == 0 && found.is_some();
                if found != Some(token) && !initial_rebuild {
                    return Err(invalid(format!(
                        "member {id} is not the registered replacement device"
                    )));
                }
            }
        }
        Ok(())
    }

    fn load_recovery_targets(&mut self) -> Result<()> {
        self.validate_replacement_devices(&self.blocks)?;
        let pending: BTreeMap<_, _> = meta_db::pending_rebuilds(self.db.connection())?
            .into_iter()
            .collect();
        let replacements: Vec<_> = self
            .blocks
            .iter()
            .filter(|(_, block)| block.member_gen == 0)
            .filter_map(|(&id, block)| {
                block_setting::<[u8; 16]>(block, REPLACEMENT_KEY)
                    .transpose()
                    .map(|setting| setting.map(|uuid| (id, uuid)))
            })
            .collect::<Result<_>>()?;
        for (id, token) in replacements {
            self.invalidate_capacity();
            self.stale.insert(id);
            match pending.get(&id) {
                Some(expected) if *expected == token => {}
                Some(_) => {
                    return Err(invalid("replacement identity differs from pending rebuild"))
                }
                None if !self.read_only => self.initialize_rebuild(id, token)?,
                None => {}
            }
        }
        self.stale
            .extend(pending.into_keys().filter(|id| self.roots.contains_key(id)));
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        if let Some(evidence) = self.newer_usb_evidence(epoch, active)?.or(active) {
            self.stale.insert(evidence.missing_member_id);
        }
        let mut stmt = self
            .db
            .connection()
            .prepare("SELECT DISTINCT member_id FROM write_intent_bitmap WHERE expected_epoch=0")?;
        let dirty = stmt
            .query_map([], |row| row.get::<_, u32>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        self.invalidate_capacity();
        for id in dirty {
            if self.roots.contains_key(&id) {
                self.stale.insert(id);
            }
        }
        Ok(())
    }

    fn initialize_rebuild(&mut self, id: u32, token: [u8; 16]) -> Result<()> {
        let rows: Vec<_> = self
            .stripe_masks_cache
            .keys()
            .copied()
            .filter(|(slab, _)| self.slab_cache[slab].members.contains(&id))
            .collect();
        self.commit(|tx| {
            meta_db::set_pending_rebuild(tx, id, Some(token))?;
            tx.execute(
                "INSERT OR REPLACE INTO v6_replacement_identity VALUES (?1,?2)",
                params![id, token],
            )?;
            for (slab, row) in rows {
                meta_db::set_write_intent(tx, slab, row, id, true)?;
            }
            Ok(())
        })
    }

    fn persist_degraded_evidence(&mut self) -> Result<Option<meta_db::DegradedEvidence>> {
        if self.config.raid_mode != RaidMode::Raid5 {
            return Ok(None);
        }
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        let unavailable: BTreeSet<_> = self
            .missing_ids()
            .into_iter()
            .chain(self.stale.iter().copied())
            .collect();
        if unavailable.is_empty() && active.is_none() {
            return Ok(None);
        }
        let published = self.newer_usb_evidence(epoch, active)?;
        let Some(id) = active
            .map(|e| e.missing_member_id)
            .or_else(|| published.map(|e| e.missing_member_id))
            .or_else(|| unavailable.first().copied())
        else {
            return Ok(None);
        };
        if unavailable.iter().any(|&candidate| candidate != id) {
            return Err(PoolError::MissingMembers {
                member_ids: unavailable.into_iter().collect(),
            });
        }
        let evidence = active.or(published).unwrap_or(meta_db::DegradedEvidence {
            epoch: epoch
                .checked_add(1)
                .filter(|&next| next < SQLITE_END)
                .ok_or_else(|| invalid("degraded evidence epoch exhausted"))?,
            missing_member_id: id,
            missing_member_uuid: self.expected[&id].1,
        });
        let marker = UsbEvidence {
            epoch: evidence.epoch,
            active: Some(evidence),
        };
        self.publish_usb_evidence(marker, Some(id))?;
        Ok(Some(evidence))
    }

    fn newer_usb_evidence(
        &self,
        epoch: u64,
        active: Option<meta_db::DegradedEvidence>,
    ) -> Result<Option<meta_db::DegradedEvidence>> {
        let mut published = None;
        for (&id, block) in &self.blocks {
            let Some(stored) = block_setting::<UsbEvidence>(block, EVIDENCE_KEY)? else {
                continue;
            };
            if stored.epoch == epoch && stored.active.is_some() && stored.active != active {
                return Err(invalid(
                    "USB degraded evidence conflicts with local metadata",
                ));
            }
            if stored.epoch <= epoch {
                continue;
            }
            let Some(evidence) = stored.active else {
                return Err(invalid(
                    "USB recovery completion is ahead of local metadata",
                ));
            };
            if active.is_some()
                || evidence.epoch != stored.epoch
                || evidence.missing_member_id == id
                || !self
                    .expected
                    .get(&evidence.missing_member_id)
                    .is_some_and(|(_, uuid, _)| *uuid == evidence.missing_member_uuid)
                || published.is_some_and(|previous| previous != evidence)
            {
                return Err(invalid("USB degraded evidence conflicts"));
            }
            published = Some(evidence);
        }
        Ok(published)
    }

    fn publish_usb_evidence(&mut self, marker: UsbEvidence, exclude: Option<u32>) -> Result<()> {
        let roots: Vec<_> = self
            .roots
            .values()
            .map(|member| member.location.clone())
            .collect();
        for root in roots.iter().filter(|root| Some(root.member_id) != exclude) {
            let mut block = self.blocks[&root.member_id].clone();
            if block_setting::<UsbEvidence>(&block, EVIDENCE_KEY)? == Some(marker) {
                continue;
            }
            set_block_setting(&mut block, EVIDENCE_KEY, marker)?;
            self.observe(block.write_atomic(root))?;
            self.blocks.insert(root.member_id, block);
            #[cfg(test)]
            if marker.active.is_some() {
                mirror_crash_hooks::crash("partial-evidence");
                mirror_crash_hooks::crash("partial-evidence-before-redo");
            }
        }
        Ok(())
    }

    pub(crate) fn check_recovery_evidence(&self) -> Result<()> {
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        for (&id, block) in &self.blocks {
            if !self.roots.contains_key(&id) {
                continue;
            }
            let marker = block_setting::<UsbEvidence>(block, EVIDENCE_KEY)?.unwrap_or_default();
            let conflicts = marker.epoch > epoch
                || (marker.epoch == epoch && marker.active.is_some() && marker.active != active);
            let stale_survivor =
                active.is_some_and(|e| e.missing_member_id != id && marker.epoch < epoch);
            if conflicts || stale_survivor {
                return Err(invalid(format!(
                    "member {id} has conflicting or incomplete degraded evidence"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn finish_member_recovery(&mut self, id: u32) -> Result<()> {
        #[cfg(test)]
        mirror_crash_hooks::crash("last-bitmap");
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        if active.is_some_and(|e| e.missing_member_id == id)
            && self.roots.len() != self.expected.len()
        {
            return Err(PoolError::MissingMembers {
                member_ids: self.missing_ids(),
            });
        }
        let replacement = meta_db::pending_rebuilds(self.db.connection())?
            .iter()
            .any(|&(member, _)| member == id);
        if replacement && self.blocks[&id].member_gen == 0 {
            self.advance_generation()?;
        }
        self.publish_member_generation(id)?;
        if active.is_some_and(|e| e.missing_member_id == id) {
            self.publish_usb_evidence(
                UsbEvidence {
                    epoch,
                    active: None,
                },
                None,
            )?;
        }
        self.commit(|tx| {
            meta_db::set_pending_rebuild(tx, id, None)?;
            if active.is_some_and(|e| e.missing_member_id == id) {
                meta_db::clear_degraded_evidence(tx, epoch)?;
            }
            Ok(())
        })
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

    fn can_write(&mut self) -> Result<()> {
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

    fn check_write_members(&mut self) -> Result<()> {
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

    fn probe_roots(&mut self) {
        self.last_root_probe = Some(Instant::now());
        let offline: Vec<_> = self
            .roots
            .iter()
            .filter_map(|(&id, root)| (!root.location.root.exists()).then_some(id))
            .collect();
        for id in offline {
            self.invalidate_capacity();
            self.disk_free_cache = None;
            self.roots.remove(&id);
            self.invalidate_capacity();
            self.stale.insert(id);
            let _ = self.scheduler.mark_stale(id);
            self.member_failure(id, MemberOp::Write, "member root disappeared".into());
        }
    }

    pub(crate) fn commit<T>(
        &mut self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.commit_with_sync(SyncMode::Full, operation)
    }

    fn foreground_sync(&self) -> SyncMode {
        match self.cache_mode {
            CacheMode::WriteThrough => SyncMode::Full,
            CacheMode::WriteBack => SyncMode::Normal,
        }
    }

    fn commit_foreground<T>(
        &mut self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.commit_with_sync(self.foreground_sync(), operation)
    }

    fn commit_with_sync<T>(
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
            self.slab_cache = load_slabs(self.db.connection())?;
        }
        Ok(value)
    }

    fn commit_meta_full<T>(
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

    fn next_tx(&self) -> Result<u64> {
        self.next_seq
            .checked_add(1)
            .filter(|&seq| seq < SQLITE_END)
            .ok_or_else(|| invalid("metadata transaction counter exhausted"))
    }

    fn alloc_seq(&mut self) -> Result<u64> {
        self.next_seq = self.next_tx()?;
        Ok(self.next_seq)
    }

    fn persist_member_write_speeds_on_close(&mut self) -> Result<()> {
        let speeds = self.io.member_write_speeds();
        if speeds.is_empty() {
            return Ok(());
        }
        self.db
            .run_tx(SyncMode::Full, |tx| store_member_write_speeds(tx, &speeds))?;
        Ok(())
    }

    fn flush_write_back_databases(&mut self) -> Result<()> {
        if !self.read_only && self.cache_mode == CacheMode::WriteBack {
            self.db.flush_durable()?;
            self.release_quarantine(true);
            self.stage.flush_durable()?;
        }
        Ok(())
    }

    pub(crate) fn publish_member_generation(&mut self, id: u32) -> Result<()> {
        let generation = self.generation;
        let mut block = self.blocks[&id].clone();
        block.member_gen = generation;
        block.pool_gen = generation;
        let result = block.write_atomic(&self.roots[&id].location);
        self.observe(result)?;
        self.blocks.insert(id, block);
        self.commit(|tx| {
            tx.execute(
                "UPDATE members SET member_gen=?1,is_online=1 WHERE member_id=?2",
                params![generation, id],
            )?;
            Ok(())
        })?;
        if self.stale.remove(&id) {
            self.invalidate_capacity();
            self.disk_free_cache = None;
            self.scheduler.reactivate(id);
        }
        Ok(())
    }

    fn advance_generation(&mut self) -> Result<()> {
        self.writable()?;
        let generation = self
            .generation
            .checked_add(1)
            .filter(|&g| g < SQLITE_END)
            .ok_or_else(|| invalid("pool generation exhausted"))?;
        let online: Vec<_> = self.roots.keys().copied().collect();
        for id in online {
            let mut block = self.blocks[&id].clone();
            block.pool_gen = generation;
            if !self.stale.contains(&id) {
                block.member_gen = generation;
            }
            let result = block.write_atomic(&self.roots[&id].location);
            self.observe(result)?;
            self.blocks.insert(id, block);
        }
        let speeds = self.io.member_write_speeds();
        self.commit(|tx| {
            tx.execute("UPDATE pool_state SET pool_gen=?1 WHERE id=1", [generation])?;
            store_member_write_speeds(tx, &speeds)
        })?;
        self.generation = generation;
        self.scheduler.set_generation(generation);
        Ok(())
    }

    fn snapshot(&mut self) -> Result<()> {
        self.flush_pending_usb_batch()?;
        if self.pending
            || self.stage.used_bytes()? != 0
            || !self.streams.ids().is_empty()
            || !self.wb_rows.is_empty()
        {
            return Err(invalid(
                "metadata snapshot requires a clean stage and Redo journal",
            ));
        }
        let roots: Vec<_> = self.roots.values().map(|m| m.location.clone()).collect();
        let required = self.expected.len().min(3);
        if roots.len() < required {
            return Err(PoolError::MissingMembers {
                member_ids: self.missing_ids(),
            });
        }
        self.clean_stage()?;
        self.flush_size_cleanup(None, SyncMode::Full)?;
        self.flush_range_cleanup(None, SyncMode::Full)?;
        self.clear_wb_reservations()?;
        self.flush_write_back_databases()?;
        let (snapshot_gen, sha, compressed) = self.db.prepare_snapshot()?;
        let raw: String = self.db.connection().query_row(
            "SELECT config_json FROM pool_state WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        let settings: serde_json::Value = serde_json::from_str(&raw)?;
        for root in roots {
            // Publish the matching superblock before replacing another member's snapshot.
            let result = crate::common::durable_fs::write_atomic(
                &root.root.join(META_SNAPSHOT_FILE),
                &compressed,
                true,
            )
            .map_err(|error| root.error(MemberOp::Write, error));
            self.observe(result)?;
            let mut block = self.blocks[&root.member_id].clone();
            let mut config: serde_json::Value = serde_json::from_str(&block.config_json)?;
            config["reserve_percent"] = settings["reserve_percent"].clone();
            block.config_json = config.to_string();
            block.meta_snapshot_gen = snapshot_gen;
            block.meta_snapshot_sha256 = sha;
            let result = block.write_atomic(&root);
            self.observe(result)?;
            self.blocks.insert(root.member_id, block);
        }
        self.backed_up_tx = Some(self.tx_seq);
        self.backup_at = Instant::now();
        Ok(())
    }

    pub(crate) fn row_lost_ranges(
        &self,
        slab: u32,
        row: u8,
        mask: u128,
    ) -> Result<Vec<crate::LostRange>> {
        row_lost_ranges(self.db.connection(), slab, row, mask)
    }
}

fn row_lost_ranges(
    conn: &rusqlite::Connection,
    slab: u32,
    row: u8,
    mask: u128,
) -> Result<Vec<crate::LostRange>> {
    let start = u32::from(row) * SLOTS_PER_ROW;
    let end = start + SLOTS_PER_ROW;
    let mut stmt = conn.prepare_cached(
        "SELECT file_id,logical_cluster,cluster_len,slab_slot_start,size
             FROM file_extents JOIN nodes USING (file_id)
             WHERE slab_id=?1 AND slab_slot_start<?3 AND slab_slot_start+cluster_len>?2",
    )?;
    let mut rows = stmt.query(params![slab, start, end])?;
    let mut lost = Vec::new();
    while let Some(run) = rows.next()? {
        let file_id = run.get(0)?;
        let logical: u64 = run.get(1)?;
        let count: u32 = run.get(2)?;
        let slot: u32 = run.get(3)?;
        let size: u64 = run.get(4)?;
        for physical in slot.max(start)..(slot + count).min(end) {
            if mask & (1 << (physical - start)) == 0 {
                continue;
            }
            let offset = (logical + u64::from(physical - slot)) * CLUSTER;
            let len = size.saturating_sub(offset).min(CLUSTER);
            if len != 0 {
                lost.push(crate::LostRange {
                    file_id,
                    path: snapshot_file_path(conn, file_id)?,
                    offset,
                    len,
                    kind: crate::LostRangeKind::Missing,
                });
            }
        }
    }
    Ok(lost)
}

impl State {
    fn reconnect(&mut self, members: Vec<SlabMember>) -> Result<()> {
        self.writable()?;
        self.clear_wb_reservations()?;
        self.flush_pending_usb_batch()?;
        let mut nearby = self.nearby.clone();
        nearby.extend(members.into_iter().map(|m| (m.location.member_id, m)));
        let blocks = scan(&nearby, &self.flight)?;
        for (&id, b) in &blocks {
            if b.pool_id != self.pool_id
                || b.pool_gen > self.generation
                || self.expected.get(&id).is_none_or(|m| m.1 != b.member_uuid)
            {
                return Err(nearby[&id].location.format_error(
                    MemberOp::Manifest,
                    invalid("unexpected or newer member returned"),
                ));
            }
        }
        self.validate_replacement_devices(&blocks)?;
        let roots = nearby
            .iter()
            .filter(|(id, _)| blocks.contains_key(id))
            .map(|(&id, m)| (id, m.clone()))
            .collect();
        let io = io_runtime(&roots, Arc::clone(&self.limiter), Arc::clone(&self.flight))?;
        io.seed_member_write_speeds(&self.io.member_write_speeds());
        self.roots = roots;
        self.resolved_identities.get_mut().clear();
        self.invalidate_capacity();
        self.disk_free_cache = None;
        self.last_root_probe = None;
        self.io = Arc::new(io);
        self.stale = blocks
            .iter()
            .filter_map(|(&id, b)| (b.member_gen < self.generation).then_some(id))
            .collect();
        self.blocks = blocks;
        self.nearby = nearby;
        self.load_recovery_targets()?;
        for id in self.expected.keys() {
            if self.scheduler.is_stale(*id) {
                self.stale.insert(*id);
            }
        }
        self.restore_flight_labels();
        Ok(())
    }

    fn reload_allocation_cache(&mut self) -> Result<()> {
        let allocation = StoredLayout::load(self.db.connection())?;
        self.invalidate_capacity();
        self.slab_cache = allocation.slabs;
        self.stripe_masks_cache = allocation.masks;
        self.free_rows_fifo = allocation.free_rows;
        self.free_rows_fifo.retain(|&(slab_id, stripe_idx)| {
            let key = RowKey {
                slab_id,
                stripe_idx,
            };
            !self.wb_rows.contains_key(&key) && !self.quarantine_rows.contains_key(&key)
        });
        self.reload_stage_cleanup()
    }

    fn reload_stage_cleanup(&mut self) -> Result<()> {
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

    pub(crate) fn slabs(&self) -> Result<Vec<Slab>> {
        Ok(self.slab_cache.values().cloned().collect())
    }

    pub(crate) fn slab(&self, id: u32) -> Result<Slab> {
        self.slab_cache
            .get(&id)
            .cloned()
            .ok_or_else(|| invalid(format!("unknown slab {id}")))
    }

    fn apply_mask_changes(&mut self, changes: MaskChanges) {
        // The FIFO uses slab and row order to break ties within one commit.
        let mut freed = BTreeSet::new();
        let mut removed = BTreeSet::new();
        for (key, old, new) in changes.0 {
            self.stripe_masks_cache.insert(key, new);
            if new != 0 {
                removed.insert(key);
                freed.remove(&key);
            } else if old != 0 {
                freed.insert(key);
            }
        }
        if !freed.is_empty() || !removed.is_empty() {
            self.invalidate_capacity();
        }
        if !removed.is_empty() {
            self.free_rows_fifo.retain(|key| !removed.contains(key));
        }
        if self.cache_mode == CacheMode::WriteBack {
            for (slab_id, stripe_idx) in freed {
                let key = RowKey {
                    slab_id,
                    stripe_idx,
                };
                self.quarantine_rows.insert(
                    key,
                    QuarantineEntry {
                        intent_cleared: true,
                        db_synced: false,
                    },
                );
                if self.wb_rows.remove(&key).is_some() {
                    if let Err(error) = self.scheduler.cancel_row(key) {
                        self.remember(&error);
                    }
                }
            }
        } else {
            self.free_rows_fifo.extend(freed);
        }
    }

    fn sparse_commitments(&self) -> BTreeMap<PathBuf, Vec<PathBuf>> {
        let mut paths = BTreeMap::new();
        for slab in self.slab_cache.values() {
            for id in &slab.members {
                if let Some(member) = self.roots.get(id).filter(|_| !self.stale.contains(id)) {
                    let root = &member.location.root;
                    let files: &mut Vec<PathBuf> = paths.entry(root.clone()).or_default();
                    let data = root.join(super::DATA_DIR_NAME);
                    files.push(data.join(super::slab_bin_name(slab.slab_id)));
                    files.push(data.join(super::slab_crc_name(slab.slab_id)));
                }
            }
        }
        paths
    }

    fn refresh_disk_free(&mut self) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.space.refresh_disk_free.inclusive", None);
        let commitments = self.sparse_commitments();
        let mut disk = BTreeMap::new();
        for root in self.roots.values().cloned().collect::<Vec<_>>() {
            if !disk.contains_key(&root.location.root)
                && !self.stale.contains(&root.location.member_id)
            {
                let value = placement_disk_space(
                    &root.location.root,
                    commitments.get(&root.location.root).map(Vec::as_slice),
                )
                .map_err(|e| root.location.error(MemberOp::Space, e));
                let (_, free) = self.observe(value)?;
                disk.insert(root.location.root, free);
            }
        }
        self.invalidate_capacity();
        self.disk_free_cache = Some((Instant::now(), disk));
        Ok(())
    }

    pub(crate) fn allocator(&mut self) -> Result<SlabAllocator> {
        let _timer = diagnostics::time(&self.timings, "v6.space.allocator.inclusive", None);
        if self
            .disk_free_cache
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= Duration::from_secs(2))
        {
            self.refresh_disk_free()?;
        }
        self.allocator_from_disk_cache()
    }

    fn allocator_from_disk_cache(&self) -> Result<SlabAllocator> {
        let disk = &self.disk_free_cache.as_ref().unwrap().1;
        let speeds = self.io.member_write_speeds();
        let mut capacities = Vec::new();
        for (&id, &(_, _, capacity)) in &self.expected {
            let quota = self.config.member_quota(id);
            let capacity = capacity.min(quota.unwrap_or(u64::MAX));
            let root = self.roots.get(&id);
            let online = root.is_some() && !self.stale.contains(&id);
            let available = root
                .filter(|_| online)
                .and_then(|r| disk.get(&r.location.root))
                .copied()
                .unwrap_or(0);
            capacities.push(MemberCapacity {
                member_id: id,
                hub_id: root.and_then(|r| r.hub_id),
                write_speed_kib_s: speeds.get(&id).copied(),
                capacity_bytes: capacity,
                available_bytes: available,
                committed_slabs: self
                    .slab_cache
                    .values()
                    .filter(|s| s.members.contains(&id))
                    .count() as u64,
                reserve_bytes: crate::common::durable_fs::reserved(capacity, self.reserve_percent),
                quota_bytes: quota,
                online,
            });
        }
        self.apply_placement_eligibility(&mut capacities);
        let mut allocator = SlabAllocator::new(self.config.raid_mode, capacities)?;
        allocator.set_hub_limits(self.limiter.limits_snapshot());
        for slab in self.slab_cache.values() {
            let mut masks = [0; SLAB_STRIPES];
            for (&(_, row), &mask) in self
                .stripe_masks_cache
                .range((slab.slab_id, 0)..=(slab.slab_id, u8::MAX))
            {
                *masks
                    .get_mut(row as usize)
                    .ok_or_else(|| invalid("row outside slab"))? = mask;
            }
            allocator.load_slab(slab.clone(), &masks)?;
        }
        allocator.order_free_rows(self.free_rows_fifo.clone());
        allocator.exclude_rows(
            self.wb_rows
                .keys()
                .chain(self.quarantine_rows.keys())
                .chain(self.wb_reserved.keys())
                .chain(&self.admitting_rows)
                .map(|key| (key.slab_id, key.stripe_idx)),
        );
        Ok(allocator)
    }

    fn placement_members(&self) -> BTreeSet<u32> {
        let mut accepted = Vec::new();
        let mut eligible = BTreeSet::new();
        for (&id, member) in &self.roots {
            if self.stale.contains(&id) || self.scheduler.is_stale(id) {
                continue;
            }
            if self.config.raid_mode == RaidMode::Raid5 {
                let overrides_len = self.device_identities.len();
                let identity = {
                    let mut cache = self.resolved_identities.borrow_mut();
                    match cache.get(&id) {
                        Some((cached_root, cached_len, cached_id))
                            if *cached_len == overrides_len
                                && cached_root == &member.location.root =>
                        {
                            cached_id.clone()
                        }
                        _ => {
                            let resolved = crate::device_id::resolve_member_identity(
                                &member.location.root,
                                &self.device_identities,
                            );
                            cache.insert(
                                id,
                                (
                                    member.location.root.clone(),
                                    overrides_len,
                                    resolved.clone(),
                                ),
                            );
                            resolved
                        }
                    }
                };
                if !identity.is_verified()
                    || !accepted.iter().all(|peer| identity.is_independent_of(peer))
                {
                    continue;
                }
                accepted.push(identity);
            }
            eligible.insert(id);
        }
        eligible
    }

    fn apply_placement_eligibility(&self, capacities: &mut [MemberCapacity]) {
        let eligible = self.placement_members();
        let speeds = self.io.member_write_speeds();
        for cap in capacities {
            cap.online = eligible.contains(&cap.member_id);
            cap.write_speed_kib_s = speeds.get(&cap.member_id).copied();
        }
    }

    fn max_existing_slab_id(&self) -> Result<Option<u32>> {
        let mut max_id: Option<u32> = None;
        for (&member_id, member) in &self.roots {
            let data_dir = member.location.root.join(super::DATA_DIR_NAME);
            let entries = match fs::read_dir(&data_dir) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(member
                        .location
                        .format_error(MemberOp::Probe, PoolError::Io(error)));
                }
            };
            for entry in entries {
                let entry = entry.map_err(|error| {
                    member
                        .location
                        .format_error(MemberOp::Probe, PoolError::Io(error))
                })?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                if let Some(id) = super::parse_slab_file_id(name) {
                    max_id = Some(max_id.map_or(id, |current| current.max(id)));
                }
            }
            let _ = member_id;
        }
        Ok(max_id)
    }

    fn advance_next_slab_id_past_existing(&mut self) -> Result<()> {
        let Some(max_id) = self.max_existing_slab_id()? else {
            return Ok(());
        };
        let next_min = max_id
            .checked_add(1)
            .ok_or_else(|| invalid("slab id space exhausted"))?;
        let current: u32 = self.db.connection().query_row(
            "SELECT next_slab_id FROM pool_state WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if next_min > current {
            self.commit(|tx| {
                tx.execute(
                    "UPDATE pool_state SET next_slab_id=?1 WHERE id=1",
                    [next_min],
                )?;
                Ok(())
            })?;
        }
        Ok(())
    }

    fn ensure_slab_id_unused(&mut self, slab: &Slab) -> Result<()> {
        for &id in &slab.members {
            let Some(member) = self.roots.get(&id) else {
                return Err(self.member_failure(
                    id,
                    MemberOp::Write,
                    "member offline while creating slab".into(),
                ));
            };
            let data_dir = member.location.root.join(super::DATA_DIR_NAME);
            for file_name in [
                super::slab_bin_name(slab.slab_id),
                super::slab_crc_name(slab.slab_id),
            ] {
                let path = data_dir.join(file_name);
                match path.try_exists() {
                    Ok(true) => {
                        return Err(member.location.format_error(
                            MemberOp::Write,
                            PoolError::Io(io::Error::new(
                                io::ErrorKind::AlreadyExists,
                                format!("slab file already exists: {}", path.display()),
                            )),
                        ));
                    }
                    Ok(false) => {}
                    Err(error) => {
                        return Err(member
                            .location
                            .format_error(MemberOp::Probe, PoolError::Io(error)));
                    }
                }
            }
        }
        Ok(())
    }

    fn create_slab(&mut self, allocator: &mut SlabAllocator, kind: SlabKind) -> Result<Slab> {
        let (io, slab) = self.begin_create_slab(allocator, kind)?;
        let results = io.ensure_slab_members(slab.members.iter().copied(), slab.slab_id, true);
        self.complete_creating(&slab, true, results)?;
        Ok(slab)
    }

    fn begin_create_slab(
        &mut self,
        allocator: &mut SlabAllocator,
        kind: SlabKind,
    ) -> Result<(Arc<SlabIoRuntime>, Slab)> {
        let id = self.db.connection().query_row(
            "SELECT next_slab_id FROM pool_state WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        self.probe_roots();
        self.check_write_members()?;
        let speeds = self.io.member_write_speeds();
        self.apply_placement_eligibility(allocator.members_mut());
        let slab = match allocator.allocate_slab(id, kind) {
            Ok(slab) => slab,
            Err(PoolError::OutOfSpace(_)) => {
                self.refresh_disk_free()?;
                let disk = &self.disk_free_cache.as_ref().unwrap().1;
                for capacity in allocator.members_mut() {
                    capacity.available_bytes = self
                        .roots
                        .get(&capacity.member_id)
                        .and_then(|member| disk.get(&member.location.root))
                        .copied()
                        .unwrap_or(0);
                }
                self.apply_placement_eligibility(allocator.members_mut());
                allocator.allocate_slab(id, kind)?
            }
            Err(error) => return Err(error),
        };
        if kind == SlabKind::Large
            && allocator.small_writable_bytes() < self.pending_write_bytes(None, None)?
        {
            return Err(PoolError::OutOfSpace(
                "large slab would consume space promised to small writes".into(),
            ));
        }
        self.ensure_slab_id_unused(&slab)?;
        let members: Vec<_> = slab
            .members
            .iter()
            .flat_map(|id| id.to_le_bytes())
            .collect();
        self.commit(|tx| {
            tx.execute(
                "UPDATE pool_state SET next_slab_id=next_slab_id+1 WHERE id=1",
                [],
            )?;
            tx.execute(
                "INSERT INTO slabs VALUES (?1,?2,?3,?4,2)",
                params![id, kind_number(kind), slab.members.len(), members],
            )?;
            store_member_write_speeds(tx, &speeds)
        })?;
        self.invalidate_capacity();
        self.slab_cache.insert(
            id,
            Slab {
                state: SlabState::Draining,
                ..slab.clone()
            },
        );
        if let Some((_, disk)) = &mut self.disk_free_cache {
            for id in &slab.members {
                if let Some(free) = disk.get_mut(&self.roots[id].location.root) {
                    *free = free.saturating_sub(SLAB_DISK_BYTES);
                }
            }
        }
        self.check_creating_members(&slab)?;
        Ok((Arc::clone(&self.io), slab))
    }

    fn check_creating_members(&mut self, slab: &Slab) -> Result<()> {
        for &id in &slab.members {
            if !self.roots.contains_key(&id) {
                return Err(self.member_failure(
                    id,
                    MemberOp::Write,
                    "member offline while creating slab".into(),
                ));
            }
        }
        Ok(())
    }

    fn finish_creating(&mut self, slab: &Slab, create_new: bool) -> Result<()> {
        self.check_creating_members(slab)?;
        let results =
            self.io
                .ensure_slab_members(slab.members.iter().copied(), slab.slab_id, create_new);
        self.complete_creating(slab, create_new, results)
    }

    fn complete_creating(
        &mut self,
        slab: &Slab,
        create_new: bool,
        results: Vec<Result<()>>,
    ) -> Result<()> {
        if create_new {
            let any_already_exists = results.iter().any(|res| {
                matches!(res, Err(PoolError::MemberIo { source, .. }) if source.kind() == io::ErrorKind::AlreadyExists)
            });
            let any_succeeded = results.iter().any(Result::is_ok);
            if any_already_exists && !any_succeeded {
                let _ = self.commit(|tx| {
                    tx.execute(
                        "DELETE FROM slabs WHERE slab_id=?1 AND state=2",
                        [slab.slab_id],
                    )?;
                    Ok(())
                });
                self.invalidate_capacity();
                self.slab_cache.remove(&slab.slab_id);
            }
        }
        self.observe_member_results(results)?;
        let seq = self.next_tx()?;
        self.commit(|tx| {
            tx.execute("UPDATE slabs SET state=0 WHERE slab_id=?1", [slab.slab_id])?;
            for row in 0..SLAB_STRIPES as u8 {
                tx.execute(
                    "INSERT OR IGNORE INTO free_rows VALUES (?1,?2,?3)",
                    params![slab.slab_id, row, seq],
                )?;
            }
            Ok(())
        })?;
        self.invalidate_capacity();
        self.slab_cache.get_mut(&slab.slab_id).unwrap().state = SlabState::Active;
        self.free_rows_fifo
            .extend((0..SLAB_STRIPES as u8).map(|row| (slab.slab_id, row)));
        Ok(())
    }

    fn locate(&self, file: u64, logical: u64) -> Result<Option<Address>> {
        if let Some(addr) = self.locate_wb(file, logical) {
            return Ok(Some(addr));
        }
        let result = self
            .db
            .connection()
            .query_row(
                "SELECT logical_cluster,cluster_len,slab_id,slab_slot_start,flags FROM file_extents
             WHERE file_id=?1 AND logical_cluster<=?2 ORDER BY logical_cluster DESC LIMIT 1",
                params![file, logical],
                |r| {
                    Ok(ExtentRun {
                        file_id: file,
                        logical_cluster: r.get(0)?,
                        cluster_len: r.get(1)?,
                        slab_id: r.get(2)?,
                        slab_slot_start: r.get(3)?,
                        flags: r.get(4)?,
                    })
                },
            )
            .optional()?;
        Ok(result
            .filter(|r| logical - r.logical_cluster < u64::from(r.cluster_len))
            .map(|r| Address::from_run(r, logical)))
    }
}

fn kind_number(kind: SlabKind) -> u8 {
    match kind {
        SlabKind::Large => 0,
        SlabKind::Small => 1,
    }
}

fn decode_slab(row: &rusqlite::Row<'_>) -> Result<Slab> {
    let k: usize = row.get(2)?;
    let blob: Vec<u8> = row.get(3)?;
    if !(1..=super::K_MAX).contains(&k) || blob.len() != k * 4 {
        return Err(invalid("invalid slab membership"));
    }
    let members = blob
        .chunks_exact(4)
        .map(|b| u32::from_le_bytes(b.try_into().unwrap()))
        .collect();
    Ok(Slab {
        slab_id: row.get(0)?,
        kind: match row.get::<_, u8>(1)? {
            0 => SlabKind::Large,
            1 => SlabKind::Small,
            _ => return Err(invalid("unknown stored slab kind")),
        },
        members,
        state: match row.get::<_, u8>(4)? {
            0 => SlabState::Active,
            // Draining, creating and reclaiming are all excluded from placement.
            1..=3 => SlabState::Draining,
            _ => return Err(invalid("unknown stored slab state")),
        },
    })
}

fn load_slabs(db: &rusqlite::Connection) -> Result<BTreeMap<u32, Slab>> {
    let mut stmt =
        db.prepare("SELECT slab_id,kind,k,members_blob,state FROM slabs ORDER BY slab_id")?;
    let mut rows = stmt.query([])?;
    let mut slabs = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let slab = decode_slab(row)?;
        slabs.insert(slab.slab_id, slab);
    }
    Ok(slabs)
}

struct StoredLayout {
    slabs: BTreeMap<u32, Slab>,
    masks: BTreeMap<(u32, u8), u128>,
    free_rows: VecDeque<(u32, u8)>,
}

impl StoredLayout {
    fn load(db: &rusqlite::Connection) -> Result<Self> {
        let slabs = load_slabs(db)?;
        let mut stmt =
            db.prepare("SELECT slab_id,stripe_idx,used_mask,live_clusters FROM stripe_alloc")?;
        let mut rows = stmt.query([])?;
        let mut masks = BTreeMap::new();
        while let Some(row) = rows.next()? {
            let key = (row.get(0)?, row.get(1)?);
            let mask = u128::from_le_bytes(row.get(2)?);
            if mask.count_ones() != row.get::<_, u32>(3)? {
                return Err(invalid(format!(
                    "invalid live cluster count for row {key:?}"
                )));
            }
            masks.insert(key, mask);
        }
        let mut stmt = db.prepare(
            "SELECT slab_id,stripe_idx FROM free_rows ORDER BY freed_tx,slab_id,stripe_idx",
        )?;
        let free_rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            slabs,
            masks,
            free_rows,
        })
    }
}

fn validate_storage_layout(
    db: &rusqlite::Connection,
    mode: RaidMode,
    registered: impl Fn(u32) -> bool,
) -> Result<StoredLayout> {
    let allocation = StoredLayout::load(db)?;
    let mut row_layouts = BTreeMap::new();
    for (&id, slab) in &allocation.slabs {
        let mask = slab_row_mask(mode, slab)?;
        if slab.members.iter().any(|&member| !registered(member)) {
            return Err(invalid(format!("unregistered member for slab {id}")));
        }
        row_layouts.insert(id, (mask, 0_usize));
    }
    let mut stmt = db.prepare("SELECT slab_id,state FROM slabs WHERE state IN (2,3)")?;
    let transitions = stmt
        .query_map([], |row| Ok((row.get::<_, u32>(0)?, row.get::<_, u8>(1)?)))?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    for (&(id, row), &mask) in &allocation.masks {
        let (allowed, accounted) = row_layouts
            .get_mut(&id)
            .ok_or_else(|| invalid(format!("allocation references unknown slab {id}")))?;
        if usize::from(row) >= SLAB_STRIPES
            || mask & !*allowed != 0
            || transitions.get(&id) == Some(&2)
            || (transitions.get(&id) == Some(&3) && mask != 0)
        {
            return Err(invalid(format!(
                "invalid stripe allocation for slab {id}, row {row}"
            )));
        }
        *accounted += usize::from(mask != 0);
    }
    for &(id, row) in &allocation.free_rows {
        let (_, accounted) = row_layouts
            .get_mut(&id)
            .ok_or_else(|| invalid(format!("free row references unknown slab {id}")))?;
        let mask = allocation.masks.get(&(id, row)).copied();
        // Fresh rows have no stripe_alloc entry. Reclaim removes the FIFO entries,
        // but format_contents can requeue explicit zero masks before deletion resumes.
        if usize::from(row) >= SLAB_STRIPES
            || mask.unwrap_or(0) != 0
            || transitions.get(&id) == Some(&2)
            || (transitions.get(&id) == Some(&3) && mask.is_none())
        {
            return Err(invalid(format!(
                "invalid free row for slab {id}, row {row}"
            )));
        }
        *accounted += 1;
    }
    for (&id, &(_, accounted)) in &row_layouts {
        if !transitions.contains_key(&id) && accounted != SLAB_STRIPES {
            return Err(invalid(format!("incomplete allocation for slab {id}")));
        }
    }
    let mut stmt = db.prepare("SELECT slab_id,stripe_idx,member_id FROM write_intent_bitmap")?;
    let mut intents = stmt.query([])?;
    while let Some(intent) = intents.next()? {
        let id: u32 = intent.get(0)?;
        let row: u8 = intent.get(1)?;
        let member: u32 = intent.get(2)?;
        if usize::from(row) >= SLAB_STRIPES
            || allocation
                .slabs
                .get(&id)
                .is_none_or(|slab| !slab.members.contains(&member))
        {
            return Err(invalid(format!(
                "invalid write intent for slab {id}, row {row}"
            )));
        }
    }
    validate_extent_mappings(db, &allocation.masks)?;
    Ok(allocation)
}

fn validate_extent_mappings(
    db: &rusqlite::Connection,
    masks: &BTreeMap<(u32, u8), u128>,
) -> Result<()> {
    let mut remaining = masks.clone();
    let mut stmt = db.prepare(
        "SELECT e.file_id,e.logical_cluster,e.cluster_len,e.slab_id,e.slab_slot_start,n.kind
         FROM file_extents e LEFT JOIN nodes n USING(file_id)
         ORDER BY e.file_id,e.logical_cluster",
    )?;
    let mut rows = stmt.query([])?;
    let mut previous = None;
    while let Some(row) = rows.next()? {
        let file: u64 = row.get(0)?;
        let logical: u64 = row.get(1)?;
        let len: u32 = row.get(2)?;
        let slab: u32 = row.get(3)?;
        let mut start: u32 = row.get(4)?;
        let file_kind: Option<u8> = row.get(5)?;
        let logical_end = logical + u64::from(len);
        if len == 0
            || logical_end > SQLITE_END.div_ceil(CLUSTER)
            || start
                .checked_add(len)
                .is_none_or(|end| end > SLAB_STRIPES as u32 * SLOTS_PER_ROW)
            || file_kind != Some(0)
            || previous.is_some_and(|(id, end)| file == id && logical < end)
        {
            return Err(invalid(format!(
                "invalid extent range for file {file}, cluster {logical}"
            )));
        }
        previous = Some((file, logical_end));
        let end = start + len;
        while start < end {
            let row = (start / SLOTS_PER_ROW) as u8;
            let slot = start % SLOTS_PER_ROW;
            let count = (end - start).min(SLOTS_PER_ROW - slot);
            let bits = (u128::MAX >> (SLOTS_PER_ROW - count)) << slot;
            let Some(mask) = remaining
                .get_mut(&(slab, row))
                .filter(|mask| **mask & bits == bits)
            else {
                return Err(invalid(format!(
                    "invalid extent slots for slab {slab}, row {row}"
                )));
            };
            *mask &= !bits;
            start += count;
        }
    }
    if let Some((key, _)) = remaining.into_iter().find(|(_, mask)| *mask != 0) {
        return Err(invalid(format!(
            "allocated slots without extents for row {key:?}"
        )));
    }
    Ok(())
}

fn update_size(tx: &Transaction<'_>, file: u64, size: u64, modified: Option<i64>) -> Result<()> {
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

fn queue_size_cleanup(tx: &Transaction<'_>, file: u64) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO v6_stage_size_cleanup VALUES (?1)",
        [file],
    )?;
    Ok(())
}

fn queue_cleanup(tx: &Transaction<'_>, ranges: &[StageRange]) -> Result<()> {
    for &(file, start, end, generation) in ranges {
        tx.execute(
            "INSERT INTO v6_stage_cleanup(file_id, start, end, max_dirty_seq) VALUES (?1,?2,?3,?4)",
            params![file, start, end, generation],
        )?;
    }
    Ok(())
}

fn change_mask(
    tx: &Transaction<'_>,
    changes: &mut MaskChanges,
    id: u32,
    row: u8,
    bits: u128,
    set: bool,
    seq: u64,
) -> Result<()> {
    let old = meta_db::stripe_mask(tx, id, row)?.unwrap_or(0);
    let new = if set { old | bits } else { old & !bits };
    meta_db::set_stripe_mask(tx, id, row, new)?;
    changes.0.push(((id, row), old, new));
    if new != 0 {
        tx.execute(
            "DELETE FROM free_rows WHERE slab_id=?1 AND stripe_idx=?2",
            params![id, row],
        )?;
    } else if old != 0 {
        tx.execute(
            "INSERT OR IGNORE INTO free_rows VALUES (?1,?2,?3)",
            params![id, row, seq],
        )?;
        tx.execute(
            "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2
             AND (expected_epoch<>0 OR EXISTS(
                 SELECT 1 FROM slabs,pool_state WHERE slab_id=?1 AND kind=1 AND raid_mode=5))",
            params![id, row],
        )?;
    }
    Ok(())
}

fn release_runs(
    tx: &Transaction<'_>,
    changes: &mut MaskChanges,
    runs: &[ExtentRun],
    seq: u64,
) -> Result<()> {
    for run in runs {
        let mut first = run.slab_slot_start;
        let mut len = run.cluster_len;
        while len != 0 {
            let row = (first / SLOTS_PER_ROW) as u8;
            let slot = first % SLOTS_PER_ROW;
            let count = len.min(SLOTS_PER_ROW - slot);
            let mask = (u128::MAX >> (128 - count)) << slot;
            change_mask(tx, changes, run.slab_id, row, mask, false, seq)?;
            first += count;
            len -= count;
        }
    }
    Ok(())
}

impl State {
    fn commit_with_size_cleanup(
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

    fn purge_orphan_stage(&mut self) -> Result<()> {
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

    fn restore_staged_sizes(&mut self) -> Result<()> {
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
        if let Err(error) = self.stage.remove_ranges(&ranges) {
            self.pending = true;
            return Err(error);
        }
        self.completed_range_cleanup.extend(ranges);
        self.has_pending_range_cleanup = false;
        self.has_pending_stage_cleanup = !self.pending_size_cleanup.is_empty();
        Ok(())
    }

    fn clean_stage(&mut self) -> Result<()> {
        if !self.has_pending_stage_cleanup {
            return Ok(());
        }
        let _timer = diagnostics::time(&self.timings, "v6.stage.cleanup.inclusive", None);
        self.clean_stage_ranges()?;
        if !self.pending_size_cleanup.is_empty() {
            let sizes: Vec<_> = self.pending_size_cleanup.iter().copied().collect();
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

    fn flush_range_cleanup(&mut self, file: Option<u64>, mode: SyncMode) -> Result<()> {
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

    fn flush_size_cleanup(&mut self, file: Option<u64>, mode: SyncMode) -> Result<()> {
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

    fn row_member_dirty(&self, record: &RedoRecord, id: u32) -> Result<bool> {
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

    fn publish_rows(&mut self, rows: &[PreparedRow]) -> Result<()> {
        self.publish_rows_with_stage_sizes(rows, true)
    }

    fn publish_rows_with_stage_sizes(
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

    fn finish_prepared_batch(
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

    fn locate_wb(&self, file: u64, logical: u64) -> Option<Address> {
        let (_, run) = self.wb_extents.get(&file)?.range(..=logical).next_back()?;
        (logical - run.logical_cluster < u64::from(run.cluster_len))
            .then(|| Address::from_run(*run, logical))
    }

    fn clear_wb_reservations(&mut self) -> Result<()> {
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
        self.invalidate_capacity();
        Ok(())
    }

    pub(crate) fn invalidate_capacity(&mut self) {
        self.capacity_gen = self.capacity_gen.wrapping_add(1);
        self.cached_small_writable = None;
    }

    pub(crate) fn general_busy_row(&self, key: RowKey) -> bool {
        self.wb_rows.contains_key(&key)
            || self.quarantine_rows.contains_key(&key)
            || self.wb_reserved.contains_key(&key)
            || self.admitting_rows.contains(&key)
    }

    fn valid_wb_reservation(&self, key: RowKey, kind: SlabKind) -> bool {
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

    fn allocate_wb_fresh_row(&mut self, kind: SlabKind) -> Result<RowKey> {
        if let Some(&key) = self
            .wb_reserved
            .keys()
            .find(|&&key| self.valid_wb_reservation(key, kind))
        {
            return Ok(key);
        }
        let eligible = self.placement_members();
        for &(slab_id, stripe_idx) in &self.free_rows_fifo {
            let key = RowKey {
                slab_id,
                stripe_idx,
            };
            let slab = &self.slab_cache[&slab_id];
            if !self.general_busy_row(key)
                && slab.kind == kind
                && slab.state == SlabState::Active
                && slab.members.iter().all(|id| eligible.contains(id))
            {
                return Ok(key);
            }
        }
        let mut allocator = self.allocator()?;
        let slab = self.create_slab(&mut allocator, kind)?;
        Ok(RowKey {
            slab_id: slab.slab_id,
            stripe_idx: 0,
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
        self.wb_reserved.extend(reservations);
        self.invalidate_capacity();
        Ok(())
    }

    fn queue_wb_rows(&mut self, rows: Vec<RowWork>) -> Result<()> {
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
        self.admitting_rows.extend(&keys);
        self.invalidate_capacity();
        let mut window = Vec::with_capacity(rows.len());
        let queued = (|| {
            for (slab_id, stripe_idx, kind, writes, publish) in rows {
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
                    .map(|&(file, ..)| file)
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
                self.quarantine_rows.insert(key, QuarantineEntry::default());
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
        for (key, row, _) in window {
            for &(file, logical, addr, len) in &row.prepared.as_ref().unwrap().publish.mappings {
                self.wb_extents
                    .entry(file)
                    .or_default()
                    .insert(logical, addr.run(file, logical, len));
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

    fn publish_durable_wb_rows(&mut self) -> Result<()> {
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
                for (file, logical, _, _) in row.publish.mappings {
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
        let count = self.wb_rows.len();
        self.wb_rows
            .retain(|_, row| row.prepared.is_some() || row.usb_durable.len() < row.members.len());
        if self.wb_rows.len() != count {
            self.invalidate_capacity();
        }
        Ok(())
    }

    fn finish_wb_member_flush(&mut self, member: u32, rows: &BTreeMap<RowKey, u64>) -> Result<()> {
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
        self.invalidate_capacity();
        Ok(())
    }

    pub(crate) fn checkpoint_released_rows(&mut self) -> Result<()> {
        if !self.quarantine_rows.is_empty() {
            self.db.flush_durable()?;
            self.release_quarantine(true);
        }
        Ok(())
    }

    fn release_quarantine(&mut self, synced: bool) {
        let count = self.quarantine_rows.len();
        self.quarantine_rows.retain(|key, entry| {
            entry.db_synced |= synced;
            if entry.intent_cleared && entry.db_synced && !self.scheduler.has_pending_row(*key) {
                let row = (key.slab_id, key.stripe_idx);
                if !self.free_rows_fifo.contains(&row) {
                    self.free_rows_fifo.push_back(row);
                }
                false
            } else {
                true
            }
        });
        if self.quarantine_rows.len() != count {
            self.invalidate_capacity();
        }
    }

    fn cancel_wb_file(&mut self, file: u64) -> Result<()> {
        self.wb_sealed_tails.remove(&file);
        for row in self.wb_rows.values_mut() {
            if row.files.len() > 1 && row.files.remove(&file) {
                if let Some(prepared) = &mut row.prepared {
                    prepared.publish.remove_file(file);
                }
            }
        }
        self.wb_extents.remove(&file);
        let keys: Vec<_> = self
            .wb_rows
            .iter()
            .filter_map(|(&key, row)| row.files.contains(&file).then_some(key))
            .collect();
        if keys.is_empty() {
            return Ok(());
        }
        self.commit(|tx| {
            for key in &keys {
                tx.execute(
                    "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2",
                    params![key.slab_id, key.stripe_idx],
                )?;
            }
            Ok(())
        })?;
        for key in keys {
            self.wb_rows.remove(&key);
            self.quarantine_rows.insert(
                key,
                QuarantineEntry {
                    intent_cleared: true,
                    db_synced: false,
                },
            );
            self.invalidate_capacity();
            self.scheduler.cancel_row(key)?;
        }
        Ok(())
    }

    fn sync_wb_locally(&mut self, file: Option<u64>) -> Result<()> {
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
            let seq = self.alloc_seq()?;
            if self.db.ensure_wal_synced(seq)? {
                self.tx_seq = seq;
                self.release_quarantine(true);
            }
        }
        Ok(())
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

    fn reap_inflight(&mut self) -> Result<()> {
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

    fn flush_pending_usb_batch(&mut self) -> Result<()> {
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

    fn truncate_redo_if_idle(&mut self) -> Result<()> {
        if !self.redo_in_flight && self.unflushed_rows == 0 && !self.pending {
            if let Err(error) = self.redo.truncate_after_commit() {
                self.pending = true;
                return Err(error);
            }
        }
        Ok(())
    }

    fn prepare_records(&mut self, rows: Vec<RowWork>) -> Result<Vec<PreparedRow>> {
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
        if self.cache_mode == CacheMode::WriteBack && self.config.max_cache_bytes != 0 {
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

    fn begin_drain_rows(&mut self, rows: Vec<RowWork>, flags: u8) -> Result<Vec<PreparedRow>> {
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

    fn replay_member_spill(&mut self, meta_dir: &Path) -> Result<()> {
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
            row.usb_durable.insert(id);
            if row.usb_durable.len() == row.members.len() && row.prepared.is_none() {
                self.invalidate_capacity();
                self.wb_rows.remove(&key);
            }
        }
    }

    fn recover_wb_intents(&mut self) -> Result<()> {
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

    fn replay(&mut self) -> Result<()> {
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

    fn cluster(&mut self, file: u64, logical: u64) -> Result<Vec<u8>> {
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
        } else if let Some(addr) = self.locate_wb(file, logical) {
            self.read_address(addr)?
        } else if self.extent_free_files.contains(&file) {
            vec![0; CLUSTER_SIZE]
        } else if let Some(addr) = self.locate(file, logical)? {
            self.read_address(addr)?
        } else {
            vec![0; CLUSTER_SIZE]
        };
        if let Some((offset, buffered)) = buffered {
            data[offset..offset + buffered.len()].copy_from_slice(&buffered);
        }
        Ok(data)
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
        let writes = super::degraded::prepare_mirror_writes(slab, changes)?;
        self.commit_row(
            slab.slab_id,
            row,
            RedoKind::Rmw,
            writes.into(),
            Publish::default(),
        )
    }

    fn stage_bytes(
        &mut self,
        file: u64,
        offset: u64,
        data: &[u8],
        touch_mtime: bool,
    ) -> Result<()> {
        self.stage_bytes_with_sync(
            file,
            offset,
            data,
            touch_mtime.then(now_ns),
            self.foreground_sync(),
        )
    }

    fn stage_bytes_with_sync(
        &mut self,
        file: u64,
        offset: u64,
        data: &[u8],
        modified: Option<i64>,
        mode: SyncMode,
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
        let (staged_size, staged_mtime) = if self.pending_size_cleanup.contains(&file) {
            (0, None)
        } else {
            self.stage.staged_size(file).unwrap_or_default()
        };
        let stage_gen = self.stage.generation();
        let mut masks = MaskChanges::default();
        self.commit(|tx| {
            for &(first, last) in &zero {
                let detached = meta_db::remove_extent_range(tx, file, first, last - first)?;
                release_runs(tx, &mut masks, &detached, seq)?;
                queue_cleanup(tx, &[(file, first, last, stage_gen)])?;
            }
            update_size(tx, file, end.max(staged_size), modified.or(staged_mtime))?;
            queue_size_cleanup(tx, file)?;
            Ok(())
        })?;
        self.nodes.get_mut().remove(file);
        self.apply_mask_changes(masks);
        self.has_pending_range_cleanup = true;
        self.has_pending_stage_cleanup = true;
        self.pending_size_cleanup.insert(file);
        self.clean_stage()?;
        if !write.is_empty() {
            self.flush_range_cleanup(Some(file), mode)?;
            self.stage.set_sync_full(mode == SyncMode::Full)?;
        }
        self.stage.stage_write(file, seq, &write)
    }

    fn spill_stream(&mut self, file: u64) -> Result<()> {
        self.stage_stream_tail(file, false, self.foreground_sync())?;
        self.streams.forget(file);
        Ok(())
    }

    fn stage_stream_tail(&mut self, file: u64, _touch_mtime: bool, mode: SyncMode) -> Result<()> {
        if let Some(stream) = self.streams.get(file) {
            if stream.staged_until < stream.offset + stream.bytes.len() as u64 {
                let start = stream.staged_until / CLUSTER * CLUSTER;
                let data = stream.bytes[(start - stream.offset) as usize..].to_vec();
                let end = stream.offset + stream.bytes.len() as u64;
                let modified = stream.last_write_ns;
                self.stage_bytes_with_sync(file, start, &data, Some(modified), mode)?;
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
            let wb = self.cache_mode == CacheMode::WriteBack && self.config.max_cache_bytes != 0;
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
                    if self.free_rows_fifo.is_empty() && !self.quarantine_rows.is_empty() {
                        self.db.flush_durable()?;
                        self.release_quarantine(true);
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
                } else {
                    self.commit(|tx| {
                        update_size(tx, file, size, modified)?;
                        queue_cleanup(tx, &[(range.0, range.1, range.2, stage_gen)])
                    })?;
                    self.nodes.get_mut().remove(file);
                    self.has_pending_stage_cleanup = true;
                    self.has_pending_range_cleanup = true;
                    self.clean_stage()?;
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
        if budget < super::STRIPE_SIZE as u64 {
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
        let wb = self.cache_mode == CacheMode::WriteBack && self.config.max_cache_bytes != 0;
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
        while prefix.len() + data.len() - position >= super::STRIPE_SIZE {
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

    fn wb_enabled(&self) -> bool {
        self.cache_mode == CacheMode::WriteBack
            && self.config.max_cache_bytes != 0
            && !self.read_only
    }

    fn wb_ram_used(&self) -> u64 {
        self.streams.buffered_bytes() as u64
            + self.scheduler.ram_usage()
            + self.assembly_reserved_bytes
    }

    fn make_wb_headroom(&mut self, exclude: Option<u64>) -> Result<()> {
        while self.streams.non_empty_count() != 0 {
            let used = self.wb_ram_used();
            if u128::from(used) * 100 < u128::from(self.ram_cache_bytes) * 85
                && used.saturating_add(WB_ASSEMBLY_HEADROOM) < self.ram_cache_bytes
            {
                break;
            }
            let candidate = self
                .streams
                .ids()
                .into_iter()
                .filter(|id| Some(*id) != exclude && self.open_files.contains_key(id))
                .max_by_key(|&id| self.streams.get(id).unwrap().bytes.len())
                .or_else(|| self.streams.closed_files().find(|&id| Some(id) != exclude));
            let Some(candidate) = candidate else { break };
            self.spill_stream(candidate)?;
        }
        Ok(())
    }

    fn wb_small_wait(&self, now: Instant) -> Option<Duration> {
        if !self.wb_enabled() {
            return None;
        }
        let closed_at = self.streams.oldest_closed_at()?;
        let width = match self.config.raid_mode {
            RaidMode::Raid5 => super::STRIPE_CLUSTERS,
            RaidMode::Raid0 => self
                .slab_cache
                .values()
                .find(|slab| slab.kind == SlabKind::Small && slab.state == SlabState::Active)
                .map_or(super::STRIPE_CLUSTERS * self.expected.len(), |slab| {
                    slab.row_clusters(self.config.raid_mode)
                }),
        };
        if self.streams.closed_clusters() >= width as u64
            || u128::from(self.wb_ram_used()) * 100 >= u128::from(self.ram_cache_bytes) * 70
        {
            Some(Duration::ZERO)
        } else {
            Some((closed_at + WB_SMALL_DEADLINE).saturating_duration_since(now))
        }
    }

    fn assemble_wb_small_row(&mut self) -> Result<()> {
        self.make_wb_headroom(None)?;
        if self.streams.oldest_closed_at().is_none() {
            return Ok(());
        }

        // Leading sparse-only streams need neither a slab nor a scheduler entry.
        let sparse: Vec<_> = self
            .streams
            .closed_files()
            .take(super::STRIPE_CLUSTERS)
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
            return Ok(());
        }

        let key = self.allocate_wb_fresh_row(SlabKind::Small)?;
        let slab = self.slab(key.slab_id)?;
        let width = slab.row_clusters(self.config.raid_mode);
        let copies = if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
            2
        } else {
            1
        };
        let headroom = (width * copies * CLUSTER_SIZE) as u64;
        if self.wb_ram_used().saturating_add(headroom) > self.ram_cache_bytes {
            let file = self.streams.closed_files().next().unwrap();
            return self.spill_stream(file);
        }
        self.assembly_reserved_bytes += headroom;
        let result = self.submit_wb_small_row(key, &slab, width, None);
        self.assembly_reserved_bytes -= headroom;
        result
    }

    fn admit_wb_file_for_flush(&mut self, file: u64) -> Result<()> {
        if self.config.raid_mode == RaidMode::Raid0 && self.expected.len() > 1 {
            return Ok(());
        }
        while let Some(stream) = self.streams.get(file) {
            if stream.bytes.is_empty()
                || stream.staged_until > stream.offset
                || stream.bytes.iter().all(|&byte| byte == 0)
                || self.wb_ram_used().saturating_add(WB_ASSEMBLY_HEADROOM) > self.ram_cache_bytes
            {
                break;
            }
            let key = match self.allocate_wb_fresh_row(SlabKind::Small) {
                Ok(key) => key,
                Err(PoolError::OutOfSpace(_) | PoolError::MissingMembers { .. }) => break,
                Err(error) => return Err(error),
            };
            let slab = self.slab(key.slab_id)?;
            let width = slab.row_clusters(self.config.raid_mode);
            let headroom = (width * CLUSTER_SIZE * 2) as u64;
            if self.wb_ram_used().saturating_add(headroom) > self.ram_cache_bytes {
                break;
            }
            self.assembly_reserved_bytes += headroom;
            let result = self.submit_wb_small_row(key, &slab, width, Some(file));
            self.assembly_reserved_bytes -= headroom;
            result?;
        }
        Ok(())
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
            let len = stream.bytes.len().min(remaining * CLUSTER_SIZE);
            let logical = stream.offset / CLUSTER;
            for (index, bytes) in stream.bytes[..len].chunks(CLUSTER_SIZE).enumerate() {
                if bytes.iter().all(|&byte| byte == 0) {
                    continue;
                }
                let slot = changes.len() as u8;
                let mut data = vec![0; CLUSTER_SIZE];
                data[..bytes.len()].copy_from_slice(bytes);
                changes.push((slot, data));
                publish.mappings.push((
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
            super::degraded::RowPreparation::FreshZero,
            RedoKind::Rmw,
        )?;
        let all_members = slab
            .members
            .iter()
            .all(|&id| writes.iter().any(|write| write.member_id == id));
        let row = (key.slab_id, key.stripe_idx, kind, writes, publish);
        if all_members {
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
                self.invalidate_capacity();
            }
            self.commit_drain_rows(vec![row])?;
        }
        for (file, len, done) in consumed {
            if done {
                self.streams.forget(file);
            } else {
                self.streams.consume(file, len);
            }
        }
        Ok(())
    }

    fn write(&mut self, file: u64, offset: u64, data: &[u8]) -> Result<WriteStep> {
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
                        .map_or(super::STRIPE_CLUSTERS, |(slab, _)| {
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
                    FLUSH_BATCH_ROWS * super::K_MAX * super::STRIPE_SIZE
                };
                let len = (data.len() - cursor).min(max_batch).min(budget as usize);
                if len == 0 {
                    self.spill_stream(file)?;
                    self.stage_bytes(file, fragment_offset, &data[cursor..], true)?;
                    cursor = data.len();
                    break;
                }
                let bytes = &data[cursor..cursor + len];
                let probation = !wb
                    && !self.streams.is_promoted(file)
                    && self.streams.get(file).map_or(0, |s| s.bytes.len()) + bytes.len()
                        < super::STRIPE_SIZE;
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
                    .is_some_and(|s| s.bytes.len() >= super::K_MAX * super::STRIPE_SIZE)
                {
                    self.spill_stream(file)?;
                    self.stage_bytes(file, offset + cursor as u64, &data[cursor..], true)?;
                    cursor = data.len();
                    break;
                }
                if wb {
                    break;
                }
            }
        } else {
            self.spill_stream(file)?;
            self.stage_bytes(file, offset, data, true)?;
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

    pub(crate) fn allocate_small(
        &mut self,
        allocator: &mut SlabAllocator,
        allow_new: bool,
    ) -> Result<Address> {
        let slot = match allocator.allocate_clusters(SlabKind::Small, 1) {
            Ok(slot) => slot,
            Err(PoolError::OutOfSpace(_)) if allow_new => {
                self.create_slab(allocator, SlabKind::Small)?;
                allocator.allocate_clusters(SlabKind::Small, 1)?
            }
            Err(error) => return Err(error),
        };
        Ok(Address {
            slab: slot.slab_id,
            row: slot.stripe_idx,
            slot: slot.cluster_mask.trailing_zeros() as u8,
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
        let mut allocator = None;
        if !self.wb_reserved.is_empty()
            && self.allocator()?.small_writable_bytes()
                < (clusters.len() as u64).saturating_mul(CLUSTER)
        {
            self.clear_wb_reservations()?;
        }
        let mut physical = BTreeMap::<(u32, u8), Vec<_>>::new();
        let mut sparse = Vec::new();
        let mut allocation_error = None;
        for ((id, logical), (dirty, extend)) in clusters {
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
                continue;
            }
            if existing.is_none() && extend.is_some() && dirty.data.iter().all(|&byte| byte == 0) {
                sparse.push((dirty, extend.unwrap()));
                continue;
            }
            let addr = match existing {
                Some(addr) => addr,
                None => {
                    if allocation_error.is_some() {
                        continue;
                    }
                    if allocator.is_none() {
                        allocator = Some(self.allocator()?);
                    }
                    match self.allocate_small(allocator.as_mut().unwrap(), true) {
                        Ok(addr) => addr,
                        Err(error @ PoolError::OutOfSpace(_)) => {
                            allocation_error = Some(error);
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
            };
            physical.entry((addr.slab, addr.row)).or_default().push((
                addr,
                dirty,
                existing.is_none(),
                extend,
            ));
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
            use super::degraded::RowPreparation;
            let data_columns =
                slab.members.len() - usize::from(self.config.raid_mode == RaidMode::Raid5);
            let preparation = match self.stripe_masks_cache.get(&(id, row)) {
                None => RowPreparation::FreshZero,
                Some(0) if changes.len() == data_columns * super::STRIPE_CLUSTERS => {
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

    fn background_maintenance(&mut self) -> Result<()> {
        self.writable()?;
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
                    if more || deleted != 0 {
                        return Ok(());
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
        Ok(())
    }

    fn drain_idle(&self) -> Duration {
        if self.cache_mode == CacheMode::WriteThrough {
            WT_DRAIN_IDLE
        } else {
            DRAIN_IDLE
        }
    }
}

fn new_node(id: u64, parent: u64, name: &str, kind: NodeKind, attrs: u32) -> Node {
    let now = now_ns();
    Node {
        file_id: id,
        parent_id: parent,
        name: name.into(),
        name_folded: name_key(name),
        kind: u8::from(kind == NodeKind::Directory),
        size: 0,
        attrs,
        created_ns: now,
        modified_ns: now,
        accessed_ns: now,
    }
}

fn entry(node: Node) -> FileEntry {
    let mut entry = FileEntry::new(
        node.file_id,
        node.parent_id,
        node.name,
        if node.kind == 0 {
            NodeKind::File
        } else {
            NodeKind::Directory
        },
        node.attrs,
    );
    entry.size = node.size;
    entry.created_ns = node.created_ns;
    entry.modified_ns = node.modified_ns;
    entry.accessed_ns = node.accessed_ns;
    entry
}

impl State {
    fn clear_lookup_caches(&mut self) {
        *self.nodes.get_mut() = NodeCache::default();
        self.extent_free_files.clear();
    }

    fn node_by_id(&self, id: u64) -> Result<Node> {
        if let Some(node) = self.nodes.borrow().by_id.get(&id) {
            return Ok(node.clone());
        }
        let node = meta_db::get_node(self.db.connection(), id)?.ok_or(PoolError::NotFound)?;
        self.nodes.borrow_mut().insert(node.clone());
        Ok(node)
    }

    fn stat_id(&self, id: u64) -> Result<FileEntry> {
        self.stat_node(self.node_by_id(id)?).map(entry)
    }

    fn stat_node(&self, mut node: Node) -> Result<Node> {
        let id = node.file_id;
        if let Some((size, modified)) = self.stage.staged_size(id) {
            let invalidated = self.pending_size_cleanup.contains(&id);
            if !invalidated {
                node.size = node.size.max(size);
                node.modified_ns = modified.unwrap_or(node.modified_ns);
            }
        }
        if let Some(rows) = self.wb_extents.get(&id) {
            if let Some((_, run)) = rows.last_key_value() {
                if let Some((size, modified)) = self.wb_rows[&RowKey {
                    slab_id: run.slab_id,
                    stripe_idx: (run.slab_slot_start / SLOTS_PER_ROW) as u8,
                }]
                    .prepared
                    .as_ref()
                    .and_then(|row| {
                        merge_file_extends(
                            row.publish.all_extends().filter(|&(file, ..)| file == id),
                        )
                        .remove(&id)
                    })
                {
                    node.size = node.size.max(size);
                    node.modified_ns = modified;
                }
            }
        }
        if let Some(stream) = self.streams.get(id) {
            node.size = node.size.max(stream.offset + stream.bytes.len() as u64);
            if !stream.bytes.is_empty() || stream.preserve_mtime {
                node.modified_ns = stream.last_write_ns;
            }
        }
        Ok(node)
    }

    fn require_file(&self, id: u64) -> Result<FileEntry> {
        let e = self.stat_id(id)?;
        crate::common::model::require_file(&e)?;
        Ok(e)
    }

    fn child_node(&self, parent: u64, name: &str) -> Result<Node> {
        let key = (parent, name_key(name));
        {
            let cache = self.nodes.borrow();
            if let Some(id) = cache.dentries.get(&key) {
                return Ok(cache.by_id[id].clone());
            }
        }
        if self.node_by_id(parent)?.kind == 0 {
            return Err(PoolError::NotADirectory);
        }
        let node =
            meta_db::get_child(self.db.connection(), parent, &key.1)?.ok_or(PoolError::NotFound)?;
        self.nodes.borrow_mut().insert(node.clone());
        Ok(node)
    }

    fn stat_child(&self, parent: u64, name: &str) -> Result<FileEntry> {
        self.stat_node(self.child_node(parent, name)?).map(entry)
    }

    fn walk_node(&self, paths: &[&str]) -> Result<Node> {
        let mut node = self.node_by_id(ROOT)?;
        for &name in paths {
            if node.kind == 0 {
                return Err(PoolError::NotADirectory);
            }
            node = self.child_node(node.file_id, name)?;
        }
        Ok(node)
    }

    fn walk(&self, paths: &[&str]) -> Result<FileEntry> {
        self.stat_node(self.walk_node(paths)?).map(entry)
    }

    fn parent_name<'a>(&self, path: &'a str) -> Result<(u64, &'a str)> {
        let parts = path_parts(path)?;
        let (&leaf, parents) = parts.split_last().ok_or(PoolError::InvalidPath)?;
        if !valid_name(leaf) {
            return Err(PoolError::InvalidPath);
        }
        let parent = self.walk_node(parents)?;
        if parent.kind == 0 {
            return Err(PoolError::NotADirectory);
        }
        Ok((parent.file_id, leaf))
    }

    fn create(&mut self, path: &str, kind: NodeKind, attrs: u32) -> Result<FileEntry> {
        self.can_write()?;
        let (parent, name) = self.parent_name(path)?;
        match self.child_node(parent, name) {
            Ok(_) => return Err(PoolError::AlreadyExists),
            Err(PoolError::NotFound) => {}
            Err(error) => return Err(error),
        }
        let node = self.commit_foreground(|tx| {
            let id = tx.query_row("UPDATE pool_state SET next_file_id=next_file_id+1 WHERE id=1 RETURNING next_file_id-1",[],|r| r.get(0))?;
            let attrs = match kind { NodeKind::Directory => attrs|0x10, NodeKind::File => attrs & !0x10 };
            let node = new_node(id,parent,name,kind,attrs);
            meta_db::upsert_node(tx,&node)?;
            Ok(node)
        })?;
        if kind == NodeKind::File {
            if self.extent_free_files.len() >= NODE_CACHE_LIMIT {
                self.extent_free_files.clear();
            }
            self.extent_free_files.insert(node.file_id);
        }
        self.nodes.get_mut().insert(node.clone());
        Ok(entry(node))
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
            let mut stmt = self.db.connection().prepare_cached(
                "SELECT logical_cluster,cluster_len,slab_id,slab_slot_start,flags FROM file_extents
                 WHERE file_id=?1 AND logical_cluster>=COALESCE((
                     SELECT max(logical_cluster) FROM file_extents WHERE file_id=?1 AND logical_cluster<=?2
                 ), ?2) AND logical_cluster<?3 ORDER BY logical_cluster",
            )?;
            let rows = stmt.query_map(params![file, first, last], |row| {
                Ok(ExtentRun {
                    file_id: file,
                    logical_cluster: row.get(0)?,
                    cluster_len: row.get(1)?,
                    slab_id: row.get(2)?,
                    slab_slot_start: row.get(3)?,
                    flags: row.get(4)?,
                })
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
                let mut member = super::degraded::data_member(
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
                *mask |= 1 << (usize::from(addr.slot) % super::STRIPE_CLUSTERS);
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
                Ok(completion) => self.observe(completion.wait().map(|(bytes, _)| bytes)),
                Err(error) => Err(error),
            };
            match result {
                Ok(bytes) => {
                    for (logical, addr) in targets {
                        let bit = 1 << (usize::from(addr.slot) % super::STRIPE_CLUSTERS);
                        let from = (mask & (bit - 1)).count_ones() as usize * CLUSTER_SIZE;
                        copy_cluster(output, logical, &bytes[from..from + CLUSTER_SIZE]);
                    }
                }
                Err(PoolError::MemberIo { .. }) => {
                    let first = targets[0].1;
                    let slab = self.slab(first.slab)?;
                    if layout(self.config.raid_mode, slab.kind) == SlabLayout::Mirror2 {
                        let inspection = self.inspect_mirror(&slab, first.row, mask)?;
                        if inspection.lost != 0 {
                            return Err(PoolError::MemberFailures {
                                member_ids: slab.members,
                                detail: format!(
                                    "slab {}, row {}: no unambiguous mirror data in slots {:#x}",
                                    first.slab, first.row, inspection.lost
                                ),
                            });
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
                Err(error) => return Err(error),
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

    fn zero(&mut self, file: u64, start: u64, end: u64, new_size: Option<u64>) -> Result<()> {
        self.can_write()?;
        if self.wb_enabled() && self.wb_rows.values().any(|row| row.files.contains(&file)) {
            self.sync_wb_locally(Some(file))?;
        }
        let size = self.require_file(file)?.size;
        if end < start {
            return Err(PoolError::InvalidPath);
        }
        let end = end.min(size);
        if start >= end {
            if let Some(size) = new_size {
                self.commit_with_size_cleanup(file, |tx| {
                    tx.execute(
                        "UPDATE nodes SET size=?1,modified_ns=?2 WHERE file_id=?3",
                        params![size, now_ns(), file],
                    )?;
                    Ok(())
                })?;
                self.nodes.get_mut().remove(file);
            }
            return Ok(());
        }
        self.flush_pending_usb_batch()?;
        self.spill_stream(file)?;
        let mut ranges = Vec::new();
        let mut staged = Vec::new();
        if start < end {
            let first_full = start.div_ceil(CLUSTER);
            let last_full = end / CLUSTER;
            if first_full < last_full {
                ranges.push((first_full, last_full));
            }
            let edges = BTreeSet::from([start / CLUSTER, (end - 1) / CLUSTER]);
            for logical in edges {
                let base = logical * CLUSTER;
                let lo = start.saturating_sub(base) as usize;
                let hi = (end - base).min(CLUSTER) as usize;
                if (lo == 0 && hi == CLUSTER_SIZE) || lo >= hi {
                    continue;
                }
                let mut image = self.cluster(file, logical)?;
                image[lo..hi].fill(0);
                if image.iter().all(|&b| b == 0) {
                    ranges.push((logical, logical + 1));
                } else {
                    staged.push((logical, image));
                }
            }
        }
        let seq = self.next_tx()?;
        // The partial edge writes and any released physical slots must survive
        // together with the committed shrink or punch.
        if !staged.is_empty() {
            self.flush_range_cleanup(Some(file), SyncMode::Full)?;
            self.stage.set_sync_full(true)?;
            self.stage.stage_write(file, seq, &staged)?;
        }
        let stage_gen = self.stage.generation();
        let mut masks = MaskChanges::default();
        let mode = if ranges.is_empty() && staged.is_empty() {
            self.foreground_sync()
        } else {
            SyncMode::Full
        };
        self.commit_with_sync(mode, |tx| {
            for &(lo, hi) in &ranges {
                release_runs(
                    tx,
                    &mut masks,
                    &meta_db::remove_extent_range(tx, file, lo, hi - lo)?,
                    seq,
                )?;
                queue_cleanup(tx, &[(file, lo, hi, stage_gen)])?;
            }
            if let Some(size) = new_size {
                tx.execute(
                    "UPDATE nodes SET size=?1,modified_ns=?2 WHERE file_id=?3",
                    params![size, now_ns(), file],
                )?;
                queue_size_cleanup(tx, file)?;
            }
            Ok(())
        })?;
        self.apply_mask_changes(masks);
        if new_size.is_some() {
            self.nodes.get_mut().remove(file);
            self.pending_size_cleanup.insert(file);
        }
        self.has_pending_range_cleanup |= !ranges.is_empty();
        self.has_pending_stage_cleanup |= new_size.is_some() || !ranges.is_empty();
        self.clean_stage()
    }

    fn deletable(&self, id: u64) -> Result<()> {
        if id == ROOT {
            return Err(PoolError::InvalidPath);
        }
        let children = self.db.connection().query_row(
            "SELECT EXISTS(SELECT 1 FROM nodes WHERE parent_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )?;
        if children {
            return Err(PoolError::NotEmpty);
        }
        Ok(())
    }

    fn delete(&mut self, path: &str) -> Result<()> {
        self.can_write()?;
        self.flush_pending_usb_batch()?;
        let id = self.walk(&path_parts(path)?)?.id;
        self.deletable(id)?;
        let seq = self.next_tx()?;
        let stage_gen = self.stage.generation();
        let mut masks = MaskChanges::default();
        let mode = if self.stage.has_file(id)
            || self.stage.staged_size(id).is_some()
            || self.db.connection().query_row(
                "SELECT EXISTS(SELECT 1 FROM file_extents WHERE file_id=?1)",
                [id],
                |row| row.get::<_, bool>(0),
            )? {
            SyncMode::Full
        } else {
            self.foreground_sync()
        };
        self.commit_with_sync(mode, |tx| {
            release_runs(tx, &mut masks, &meta_db::delete_node(tx, id)?, seq)?;
            queue_size_cleanup(tx, id)?;
            queue_cleanup(tx, &[(id, 0, SQLITE_END, stage_gen)])
        })?;
        self.apply_mask_changes(masks);
        self.cancel_wb_file(id)?;
        self.has_pending_stage_cleanup = true;
        self.has_pending_range_cleanup = true;
        self.pending_size_cleanup.insert(id);
        self.nodes.get_mut().remove(id);
        self.extent_free_files.remove(&id);
        self.streams.forget(id);
        self.clean_stage()
    }

    fn rename(&mut self, old: &str, new: &str, replace: bool) -> Result<()> {
        self.can_write()?;
        self.flush_pending_usb_batch()?;
        let mut node = self.walk_node(&path_parts(old)?)?;
        let source = entry(node.clone());
        if source.id == ROOT {
            return Err(PoolError::InvalidPath);
        }
        let (parent, name) = self.parent_name(new)?;
        let mut ancestor = parent;
        while ancestor != ROOT {
            if ancestor == source.id {
                return Err(PoolError::InvalidPath);
            }
            ancestor = self.stat_id(ancestor)?.parent_id;
        }
        let target = match self.stat_child(parent, name) {
            Ok(e) if e.id == source.id => None,
            Ok(_) if !replace => return Err(PoolError::AlreadyExists),
            Ok(e) => {
                if e.kind != source.kind {
                    return Err(if e.kind == NodeKind::Directory {
                        PoolError::IsADirectory
                    } else {
                        PoolError::NotADirectory
                    });
                }
                self.deletable(e.id)?;
                Some(e.id)
            }
            Err(PoolError::NotFound) => None,
            Err(error) => return Err(error),
        };
        let seq = self.next_tx()?;
        let stage_gen = self.stage.generation();
        let mut masks = MaskChanges::default();
        let mode = if target.is_some() {
            SyncMode::Full
        } else {
            self.foreground_sync()
        };
        self.commit_with_sync(mode, |tx| {
            if let Some(id) = target {
                release_runs(tx, &mut masks, &meta_db::delete_node(tx, id)?, seq)?;
                queue_size_cleanup(tx, id)?;
                queue_cleanup(tx, &[(id, 0, SQLITE_END, stage_gen)])?;
            }
            tx.execute(
                "UPDATE nodes SET parent_id=?1,name=?2,name_folded=?3 WHERE file_id=?4",
                params![parent, name, name_key(name), source.id],
            )?;
            Ok(())
        })?;
        self.apply_mask_changes(masks);
        if let Some(id) = target {
            self.cancel_wb_file(id)?;
            self.nodes.get_mut().remove(id);
            self.extent_free_files.remove(&id);
            self.has_pending_stage_cleanup = true;
            self.has_pending_range_cleanup = true;
            self.pending_size_cleanup.insert(id);
            self.streams.forget(id);
        }
        node.parent_id = parent;
        node.name = name.into();
        node.name_folded = name_key(name);
        self.nodes.get_mut().insert(node);
        self.clean_stage()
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

    fn wt_drain_selection(&mut self, now: Instant) -> Result<Option<DrainSelection>> {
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

    fn after_write(&self, file: u64) -> Result<DrainAction> {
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

    fn pending_stage_bytes(&self) -> Result<u64> {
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

    fn active_disk_roots(&self) -> BTreeMap<u32, PathBuf> {
        self.roots
            .iter()
            .filter(|(id, _)| !self.stale.contains(id))
            .map(|(&id, member)| (id, member.location.root.clone()))
            .collect()
    }

    fn consume_reservation(&self, file: u64, offset: u64, len: usize) {
        if len != 0 {
            self.reservations.lock().unwrap().consume(
                file,
                offset / CLUSTER..(offset + len as u64).div_ceil(CLUSTER),
            );
        }
    }

    fn pending_write_bytes(
        &self,
        except: Option<u64>,
        requested: Option<(Option<u64>, &[Range<u64>])>,
    ) -> Result<u64> {
        let _timer = diagnostics::time(&self.timings, "v6.space.pending_write_bytes", None);
        let mut pending = BTreeMap::<u64, Vec<Range<u64>>>::new();
        self.stage.append_cluster_ranges(&mut pending);
        for file in self.streams.ids() {
            let stream = self.streams.get(file).unwrap();
            let end = stream.offset + stream.bytes.len() as u64;
            let start = stream.offset.max(stream.staged_until);
            if start < end {
                let bytes = &stream.bytes[(start - stream.offset) as usize..];
                let mut offset = start;
                let mut bytes = bytes;
                while !bytes.is_empty() {
                    let len = (CLUSTER_SIZE - (offset % CLUSTER) as usize).min(bytes.len());
                    if bytes[..len].iter().any(|&byte| byte != 0) {
                        let logical = offset / CLUSTER;
                        pending.entry(file).or_default().push(logical..logical + 1);
                    }
                    offset += len as u64;
                    bytes = &bytes[len..];
                }
            }
        }
        let mut anonymous = 0u64;
        let mut add = |file, ranges: &[Range<u64>]| {
            if let Some(file) = file {
                pending.entry(file).or_default().extend_from_slice(ranges);
            } else {
                for range in ranges {
                    anonymous = anonymous.saturating_add(range.end - range.start);
                }
            }
        };
        for (&id, entry) in &self.reservations.lock().unwrap().entries {
            if Some(id) != except {
                add(entry.file, &entry.ranges);
            }
        }
        if let Some((file, ranges)) = requested {
            add(file, ranges);
        }
        let mut clusters = anonymous;
        for (file, mut ranges) in pending {
            let extent_free = self.extent_free_files.contains(&file);
            if !extent_free
                && !self.nodes.borrow().by_id.contains_key(&file)
                && meta_db::get_node(self.db.connection(), file)?.is_none()
            {
                continue;
            }
            ranges.sort_unstable_by_key(|range| range.start);
            let runs = if extent_free {
                Vec::new()
            } else {
                meta_db::extents(self.db.connection(), file)?
            };
            let mut mapped = runs.iter().peekable();
            let mut previous_end = 0;
            for range in ranges {
                let mut first = range.start.max(previous_end);
                previous_end = previous_end.max(range.end);
                while first < range.end {
                    let Some(run) = mapped.peek().filter(|run| run.logical_cluster < range.end)
                    else {
                        clusters = clusters.saturating_add(range.end - first);
                        break;
                    };
                    clusters = clusters.saturating_add(run.logical_cluster.saturating_sub(first));
                    first = first.max(run.logical_cluster + u64::from(run.cluster_len));
                    if first <= range.end {
                        mapped.next();
                    }
                }
            }
        }
        Ok(clusters.saturating_mul(CLUSTER))
    }

    fn small_writable_cached(&mut self) -> Result<u64> {
        if self
            .disk_free_cache
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= Duration::from_secs(2))
        {
            self.refresh_disk_free()?;
        }
        if let Some((_, bytes)) = self
            .cached_small_writable
            .filter(|&(gen, _)| gen == self.capacity_gen)
        {
            return Ok(bytes);
        }
        let mut bytes = self.allocator_from_disk_cache()?.small_writable_bytes();
        if self.wb_enabled() {
            for key in self
                .wb_reserved
                .keys()
                .copied()
                .filter(|&key| self.valid_wb_reservation(key, SlabKind::Small))
            {
                bytes = bytes.saturating_add(
                    self.slab_cache[&key.slab_id].row_clusters(self.config.raid_mode) as u64
                        * CLUSTER,
                );
            }
        }
        self.cached_small_writable = Some((self.capacity_gen, bytes));
        Ok(bytes)
    }

    fn ensure_write_space(
        &mut self,
        file: Option<u64>,
        except: Option<u64>,
        ranges: &[Range<u64>],
    ) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.space.ensure_write_space", None);
        let upper = self.stage.used_bytes()?.saturating_add(
            self.streams
                .unstaged_clusters_upper_bound()
                .saturating_add(
                    self.reservations
                        .lock()
                        .unwrap()
                        .total_clusters_except(except),
                )
                .saturating_add(ranges.iter().fold(0u64, |sum, range| {
                    sum.saturating_add(range.end - range.start)
                }))
                .saturating_mul(CLUSTER),
        );
        let writable = self.small_writable_cached()?;
        if upper <= writable {
            return Ok(());
        }
        let requested = self.pending_write_bytes(except, Some((file, ranges)))?;
        if requested <= writable || requested <= self.pending_write_bytes(except, None)? {
            return Ok(());
        }
        self.refresh_disk_free()?;
        if requested <= self.small_writable_cached()? {
            return Ok(());
        }
        Err(PoolError::OutOfSpace(
            "insufficient placement capacity for write".into(),
        ))
    }

    fn volume_space(&self) -> Result<VolumeSpace> {
        let mut allocator = self.allocator_from_disk_cache()?;
        let stat = allocator.statfs();
        let mut members = Vec::new();
        let mut total = 0u64;
        let mut free = 0u64;
        let mut reserved = 0u64;
        for cap in allocator.members_mut() {
            let root = self
                .nearby
                .get(&cap.member_id)
                .map_or_else(PathBuf::new, |m| m.location.root.clone());
            let usable_free = cap.free_slabs().saturating_mul(SLAB_DISK_BYTES);
            let usable_total = cap.capacity_bytes.saturating_sub(cap.reserve_bytes);
            let free_bytes = match cap.quota_bytes {
                Some(_) => cap.available_bytes.min(
                    cap.capacity_bytes
                        .saturating_sub(cap.committed_slabs.saturating_mul(SLAB_DISK_BYTES)),
                ),
                None => cap.available_bytes,
            };
            total = total.saturating_add(usable_total);
            reserved = reserved.saturating_add(cap.reserve_bytes);
            free = free.saturating_add(usable_free);
            members.push(MemberSpace {
                member_id: cap.member_id,
                state: crate::MemberState::Active,
                root,
                total_bytes: cap.capacity_bytes,
                free_bytes,
                reserved_bytes: cap.reserve_bytes,
                usable_total_bytes: usable_total,
                usable_free_bytes: usable_free,
            });
        }
        let staged = self.pending_write_bytes(None, None)?;
        let available = stat.effective_free_bytes.saturating_sub(staged);
        Ok(VolumeSpace {
            effective_total_bytes: stat.effective_total_bytes,
            effective_free_bytes: available,
            theoretical_free_bytes: stat.effective_free_bytes,
            reserved_write_bytes: staged,
            physical_reserved_write_bytes: staged.saturating_mul(
                if self.config.raid_mode == RaidMode::Raid5 {
                    2
                } else {
                    1
                },
            ),
            small_writable_bytes: stat.small_writable_bytes,
            large_writable_bytes: stat.large_writable_bytes,
            conservative_writable_bytes: available,
            physical_usable_total_bytes: total,
            physical_usable_free_bytes: free,
            reserved_total_bytes: reserved,
            members,
        })
    }
}

fn placement_disk_space(root: &Path, commitments: Option<&[PathBuf]>) -> io::Result<(u64, u64)> {
    let mut unallocated = 0u64;
    for path in commitments.into_iter().flatten() {
        let expected = if path.extension().is_some_and(|ext| ext == "crc") {
            super::SLAB_CRC_BYTES
        } else {
            super::SLAB_BYTES
        };
        let allocated = match allocated_file_bytes(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        unallocated = unallocated.saturating_add(expected.saturating_sub(allocated));
    }
    let (total, free) = disk_space(root)?;
    Ok((total, free.saturating_sub(unallocated)))
}

#[cfg(windows)]
fn allocated_file_bytes(path: &Path) -> io::Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::{
        Foundation::GetLastError, Storage::FileSystem::GetCompressedFileSizeW,
    };

    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    let mut high = 0;
    // The NUL-terminated path and high-word output are valid for this call.
    let low = unsafe { GetCompressedFileSizeW(path.as_ptr(), &mut high) };
    if low == u32::MAX {
        let error = unsafe { GetLastError() };
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error as i32));
        }
    }
    Ok((u64::from(high) << 32) | u64::from(low))
}

#[cfg(unix)]
fn allocated_file_bytes(path: &Path) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(fs::metadata(path)?.blocks().saturating_mul(512))
}

impl V6Pool {
    pub(crate) fn member_statuses(&self) -> Vec<crate::MemberStatus> {
        self.with(|s| {
            Ok(s.expected
                .keys()
                .map(|&member_id| crate::MemberStatus {
                    member_id,
                    connected: s.roots.contains_key(&member_id),
                    stale: s.stale.contains(&member_id),
                    member_gen: s.blocks.get(&member_id).map(|b| b.member_gen),
                    pool_gen: s.generation,
                })
                .collect())
        })
        .unwrap_or_default()
    }

    pub(crate) fn missing_members(&self) -> Vec<u32> {
        self.with(|s| {
            Ok(s.missing_ids()
                .into_iter()
                .chain(s.stale.iter().copied())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect())
        })
        .unwrap_or_default()
    }

    pub(crate) fn member_roots_with_ids(&self) -> Vec<(u32, PathBuf)> {
        self.with(|s| {
            Ok(s.roots
                .iter()
                .map(|(&id, root)| (id, root.location.root.clone()))
                .collect())
        })
        .unwrap_or_default()
    }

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

    pub(crate) fn override_cache(
        &self,
        mode: Option<CacheMode>,
        ram_bytes: Option<u64>,
        max_bytes: Option<u64>,
    ) -> Result<()> {
        if mode == Some(CacheMode::WriteThrough) {
            self.inner.wait_wb_usb()?;
        }
        self.with(|s| {
            if let Some(mode) = mode {
                if mode == CacheMode::WriteThrough {
                    s.clear_wb_reservations()?;
                }
                s.stage.set_sync_full(mode == CacheMode::WriteThrough)?;
                if mode == CacheMode::WriteThrough {
                    s.db.set_sync_mode(SyncMode::Full)?;
                }
                s.cache_mode = mode;
                s.invalidate_capacity();
            }
            if let Some(bytes) = ram_bytes {
                s.ram_cache_bytes = bytes;
            }
            if let Some(bytes) = max_bytes {
                s.config.max_cache_bytes = bytes;
                s.invalidate_capacity();
            }
            s.scheduler
                .set_budgets(s.ram_cache_bytes, s.config.max_cache_bytes);
            Ok(())
        })
    }

    pub(crate) fn note_file_opened(&self, id: u64) {
        let _ = self.with(|s| {
            *s.open_files.entry(id).or_default() += 1;
            s.streams.reopen(id);
            Ok(())
        });
    }

    pub(crate) fn note_file_closed(&self, id: u64) {
        let action = self.inner.with_file(id, |s| {
            if let Some(count) = s.open_files.get_mut(&id) {
                *count -= 1;
                if *count == 0 {
                    s.open_files.remove(&id);
                    s.writable()?;
                    if s.wb_enabled() {
                        s.streams.close(id, Instant::now());
                        return Ok(DrainAction::Wake);
                    }
                    if let Err(error) = s.spill_stream(id) {
                        s.remember(&error);
                        return Err(error);
                    }
                    if let Some(grace) = &mut s.wt_drain_grace {
                        grace.file_closed = true;
                    }
                    // after_write wakes the existing worker when the WT threshold is met.
                    return s.after_write(id);
                }
            }
            Ok(DrainAction::None)
        });
        if let Ok(action) = action {
            if let Err(error) = self.inner.run_drain_action(action) {
                let _ = self.with(|s| {
                    s.remember(&error);
                    Ok(())
                });
            }
        }
    }

    pub(crate) fn stats(&self) -> Result<PoolStatsSnapshot> {
        self.stats_with_wait(true)
    }

    pub(crate) fn stats_nonblocking(&self) -> Result<PoolStatsSnapshot> {
        self.stats_with_wait(false)
    }

    fn stats_with_wait(&self, wait: bool) -> Result<PoolStatsSnapshot> {
        if wait {
            let _drain = self.inner.lock_drain("stats");
            self.inner.flush_queued_rows_locked("stats")?;
            self.inner.wait_wb_usb()?;
            let files = self.with(|s| Ok(s.wb_sealed_tails.iter().copied().collect::<Vec<_>>()))?;
            for file in files {
                self.inner.drain_locked(Some(file), "stats")?;
                self.with(|s| {
                    if !s.stage.has_file(file) {
                        s.wb_sealed_tails.remove(&file);
                    }
                    Ok(())
                })?;
            }
        }
        self.with(|s| {
            s.reap_inflight()?;
            let db = s.db.connection();
            let (slabs_large, slabs_small, physical_usb_bytes): (u64, u64, u64) = db.query_row(
                "SELECT count(CASE WHEN kind=0 THEN 1 END),count(CASE WHEN kind=1 THEN 1 END),COALESCE(sum(k),0)*?1 FROM slabs WHERE state<>2",
                [SLAB_DISK_BYTES], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            let (large_used_bytes, small_used_bytes): (u64, u64) = db.query_row(
                "SELECT COALESCE(sum(CASE WHEN s.kind=0 THEN sa.live_clusters ELSE 0 END),0)*?1,
                        COALESCE(sum(CASE WHEN s.kind=1 THEN sa.live_clusters ELSE 0 END),0)*?1
                 FROM stripe_alloc sa
                 JOIN slabs s ON s.slab_id = sa.slab_id
                 WHERE s.state<>2",
                [CLUSTER], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let logical_usb_bytes = db.query_row("SELECT COALESCE(sum(cluster_len),0)*?1 FROM file_extents",
                [CLUSTER], |r| r.get(0))?;
            let dirty_write_intent_rows = db.query_row("SELECT count(*) FROM
                (SELECT DISTINCT slab_id,stripe_idx FROM write_intent_bitmap AS i
                 WHERE expected_epoch=0 OR EXISTS (SELECT 1 FROM stripe_alloc AS s
                 WHERE s.slab_id=i.slab_id AND s.stripe_idx=i.stripe_idx AND s.live_clusters>0))",
                [], |r| r.get(0))?;
            Ok(PoolStatsSnapshot {
                staged_bytes: {
                    let wb = s.scheduler.stats();
                    s.pending_stage_bytes()?.saturating_add(wb.ram_bytes).saturating_add(wb.spill_bytes)
                }, slabs_large, slabs_small,
                large_used_bytes, small_used_bytes,
                dirty_write_intent_rows, compacted_slabs: s.compacted_slabs,
                logical_usb_bytes, physical_usb_bytes,
                disks: s.flight.disk_stats(s.expected.keys().copied()),
                ..Default::default()
            })
        })
    }

    pub(crate) fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        self.with(|s| {
            let entry = s.walk(&path_parts(path)?)?;
            *s.open_files.entry(entry.id).or_default() += 1;
            s.streams.reopen(entry.id);
            Ok(entry)
        })
    }

    pub(crate) fn create_file_opened(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.with(|s| {
            let entry = s.create(path, NodeKind::File, attrs)?;
            s.open_files.insert(entry.id, 1);
            Ok(entry)
        })
    }

    pub(crate) fn member_generations(&self, id: u32) -> Result<(u64, u64)> {
        self.with(|s| {
            Ok((
                s.generation,
                s.blocks.get(&id).map_or(0, |block| block.member_gen),
            ))
        })
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        self.with(|s| s.walk(&path_parts(path)?))
    }
    pub(crate) fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        self.with(|s| {
            let node = s.walk_node(&path_parts(path)?)?;
            let kind = if node.kind == 0 {
                NodeKind::File
            } else {
                NodeKind::Directory
            };
            Ok((kind, node.attrs))
        })
    }

    pub fn stat_child(&self, parent: u64, name: &str) -> Result<FileEntry> {
        self.with(|s| s.stat_child(parent, name))
    }
    pub fn stat_id(&self, file: u64) -> Result<FileEntry> {
        self.with(|s| s.stat_id(file))
    }

    pub fn list_dir_by_id(&self, dir: u64) -> Result<Vec<FileEntry>> {
        self.with(|s| {
            if s.stat_id(dir)?.kind != NodeKind::Directory {
                return Err(PoolError::NotADirectory);
            }
            let mut stmt = s.db.connection().prepare_cached(
                "SELECT file_id FROM nodes WHERE parent_id=?1 ORDER BY name_folded",
            )?;
            let ids = stmt.query_map([dir], |r| r.get(0))?;
            ids.map(|id| s.stat_id(id?)).collect()
        })
    }

    pub fn create_file(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.with(|s| s.create(path, NodeKind::File, attrs))
    }

    pub fn create_dir(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.with(|s| s.create(path, NodeKind::Directory, attrs))
    }

    pub fn read_at(&self, file: u64, offset: u64, output: &mut [u8]) -> Result<usize> {
        self.inner.with_file(file, |s| s.read(file, offset, output))
    }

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
                if s.cache_mode != CacheMode::WriteBack || s.config.max_cache_bytes == 0 {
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
                        s.write(file, position, remaining)?;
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
                let step = s.write(file, position, remaining)?;
                if s.unflushed_rows >= FLUSH_BATCH_ROWS {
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
            })?;
            match step {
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

    pub fn drain_all(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("drain_all");
        self.with(|state| state.writable())?;
        self.inner.wait_wb_usb()?;
        self.inner.drain_locked(None, "drain_all")?;
        self.finish_durable_flush()
    }

    pub fn zero_range(&self, file: u64, start: u64, end: u64) -> Result<()> {
        self.inner
            .with_file(file, |s| s.zero(file, start, end, None))
    }

    pub fn set_file_size(&self, file: u64, size: u64) -> Result<FileEntry> {
        if size > SQLITE_END {
            return Err(PoolError::InvalidPath);
        }
        self.inner.with_file(file, |s| {
            let old = s.require_file(file)?.size;
            s.zero(file, size, size.max(old), Some(size))?;
            s.stat_id(file)
        })
    }

    pub fn set_file_times_and_attrs(
        &self,
        file: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        self.inner.with_file(file, |s| {
            s.can_write()?;
            if s.wb_extents.contains_key(&file) {
                s.sync_wb_locally(Some(file))?;
            }
            let node = s.node_by_id(file)?;
            let mut node = s.stat_node(node)?;
            let old = (
                node.attrs,
                node.created_ns,
                node.modified_ns,
                node.accessed_ns,
            );
            if let Some(attrs) = attrs {
                node.attrs = (attrs & !0x10) | if node.kind == 1 { 0x10 } else { 0 };
            }
            node.created_ns = created.unwrap_or(node.created_ns);
            node.modified_ns = modified.unwrap_or(node.modified_ns);
            node.accessed_ns = accessed.unwrap_or(node.accessed_ns);
            let new = (
                node.attrs,
                node.created_ns,
                node.modified_ns,
                node.accessed_ns,
            );
            if old != new {
                s.commit_with_size_cleanup(file, |tx| meta_db::upsert_node(tx, &node))?;
                s.nodes.get_mut().insert(node.clone());
            }
            if modified.is_some() {
                if let Some(stream) = s.streams.get_mut(file) {
                    stream.preserve_mtime = true;
                    stream.last_write_ns = node.modified_ns;
                }
            }
            Ok(entry(node))
        })
    }

    pub fn rename(&self, old: &str, new: &str, replace: bool) -> Result<()> {
        self.inner.with_paths(
            |s| {
                let source = s.walk(&path_parts(old)?)?.id;
                let (parent, name) = s.parent_name(new)?;
                let target = match s.stat_child(parent, name) {
                    Ok(entry) => Some(entry.id),
                    Err(PoolError::NotFound) => None,
                    Err(error) => return Err(error),
                };
                Ok([Some(source), target])
            },
            |s| s.rename(old, new, replace),
        )
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        self.with(|s| s.deletable(s.walk(&path_parts(path)?)?.id))
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        self.inner.with_paths(
            |s| Ok([Some(s.walk(&path_parts(path)?)?.id), None]),
            |s| s.delete(path),
        )
    }

    pub(crate) fn reserve_write_space(
        &self,
        file: Option<u64>,
        previous: Option<&SpaceReservationGuard>,
        additional: u64,
    ) -> Result<SpaceReservationGuard> {
        self.with(|state| {
            state.can_write()?;
            let previous_id = previous.map(|guard| guard.id);
            let file = if let Some(guard) = previous {
                if !guard.ledger.ptr_eq(&Arc::downgrade(&state.reservations)) {
                    return Err(invalid("reservation belongs to another pool"));
                }
                state.reservations.lock().unwrap().entries[&guard.id].file
            } else {
                file
            };
            let offset = file
                .map(|id| state.require_file(id).map(|node| node.size))
                .transpose()?
                .unwrap_or(0);
            let end = offset
                .checked_add(additional)
                .filter(|&end| end <= SQLITE_END)
                .ok_or_else(|| PoolError::OutOfSpace("reservation range is too large".into()))?;
            let ranges = if additional == 0 {
                Vec::new()
            } else {
                vec![offset / CLUSTER..end.div_ceil(CLUSTER)]
            };
            state.ensure_write_space(file, previous_id, &ranges)?;
            let physical_bytes = ranges
                .iter()
                .map(|r| (r.end - r.start) * CLUSTER)
                .sum::<u64>()
                .saturating_mul(if state.config.raid_mode == RaidMode::Raid5 {
                    2
                } else {
                    1
                });
            let mut ledger = state.reservations.lock().unwrap();
            let id = ledger.next_id;
            ledger.next_id += 1;
            if let Some(previous) = previous_id {
                ledger.remove(previous);
            }
            ledger.insert(id, SpaceReservation { file, ranges });
            Ok(SpaceReservationGuard {
                ledger: Arc::downgrade(&state.reservations),
                id,
                logical_bytes: additional,
                physical_bytes,
            })
        })
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        self.volume_space_snapshot(Duration::ZERO)
    }

    pub(crate) fn volume_space_snapshot(&self, refresh: Duration) -> Result<VolumeSpace> {
        if refresh != Duration::ZERO {
            let cached = self.with(|state| {
                if state
                    .disk_free_cache
                    .as_ref()
                    .is_some_and(|(at, _)| at.elapsed() <= refresh)
                {
                    state.volume_space().map(Some)
                } else {
                    Ok(None)
                }
            })?;
            if let Some(space) = cached {
                return Ok(space);
            }
        }
        let _timer = diagnostics::time(&self.inner.timings, "v6.space.volume.inclusive", None);
        loop {
            let (roots, previous_cache, commitments) = self.with(|state| {
                Ok((
                    state.active_disk_roots(),
                    state.disk_free_cache.clone(),
                    state.sparse_commitments(),
                ))
            })?;
            let mut spaces = BTreeMap::new();
            for root in roots.values() {
                spaces.entry(root.clone()).or_insert_with(|| {
                    placement_disk_space(root, commitments.get(root).map(Vec::as_slice))
                });
            }
            let space = self.with(|state| {
                // Do not replace free space debited by a concurrent slab reservation.
                if state.active_disk_roots() != roots
                    || state.disk_free_cache != previous_cache
                    || state.sparse_commitments() != commitments
                {
                    return Ok(None);
                }
                let mut disk = BTreeMap::new();
                for (id, root) in roots {
                    if let Some(space) = spaces.remove(&root) {
                        let result = space.map_err(|error| {
                            state.roots[&id].location.error(MemberOp::Space, error)
                        });
                        let (_, free) = state.observe(result)?;
                        disk.insert(root, free);
                    }
                }
                state.invalidate_capacity();
                state.disk_free_cache = Some((Instant::now(), disk));
                state.volume_space().map(Some)
            })?;
            if let Some(space) = space {
                return Ok(space);
            }
        }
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

    pub fn resync_members(&self, members: Vec<SlabMember>) -> Result<u64> {
        self.resync_members_report(members)?.completed_count()
    }

    pub fn resync_members_report(&self, members: Vec<SlabMember>) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("resync_members");
        self.with(|s| {
            s.reconnect(members)?;
            let mut total = crate::ResyncReport {
                complete: true,
                ..Default::default()
            };
            for id in s
                .stale
                .iter()
                .filter(|id| s.roots.contains_key(id))
                .copied()
                .collect::<Vec<_>>()
            {
                let mut report = s.synchronize_member(id)?;
                total.completed_rows += report.completed_rows;
                total.remaining_dirty_rows += report.remaining_dirty_rows;
                total.failed_rows += report.failed_rows;
                total.lost_ranges.append(&mut report.lost_ranges);
                total.faults.append(&mut report.faults);
                total.complete &= report.complete;
            }
            for id in s.missing_ids() {
                let count = meta_db::write_intents(s.db.connection(), id)?.len() as u64;
                total.remaining_dirty_rows += count;
                total.complete = false;
                total.faults.push(format!("member {id} is offline"));
            }
            Ok(total)
        })
    }

    pub fn resync_member(&self, member: SlabMember) -> Result<u64> {
        self.resync_member_report(member)?.completed_count()
    }

    pub fn resync_member_report(&self, member: SlabMember) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("resync_member");
        self.with(|s| {
            let id = member.location.member_id;
            s.reconnect(vec![member])?;
            s.synchronize_member(id)
        })
    }

    pub fn rebuild_replaced_member(&self, member: SlabMember) -> Result<u64> {
        self.rebuild_replaced_member_report(member)?
            .completed_count()
    }

    pub fn rebuild_replaced_member_report(
        &self,
        member: SlabMember,
    ) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("rebuild_replaced_member");
        self.with(|s| {
            s.writable()?;
            s.flush_pending_usb_batch()?;
            s.clear_lookup_caches();
            let id = member.location.member_id;
            let expected = s.expected.get(&id).ok_or(PoolError::NotFound)?;
            if s.config.raid_mode != RaidMode::Raid5 {
                return Err(PoolError::UnsupportedRaidMode(s.config.raid_mode));
            }
            let pending = meta_db::pending_rebuilds(s.db.connection())?
                .into_iter()
                .find_map(|(target, token)| (target == id).then_some(token));
            if member.location.root.join(SUPERBLOCK_FILE).try_exists()? {
                let existing = SuperblockV6::read_member_root(&member.location.root)?;
                let token = block_setting::<[u8; 16]>(&existing, REPLACEMENT_KEY)?;
                if existing.pool_id != s.pool_id
                    || existing.member_id != id
                    || existing.member_uuid != expected.1
                    || token.is_none()
                    || pending.is_some_and(|pending| Some(pending) != token)
                    || (pending.is_none() && existing.member_gen != 0)
                {
                    return Err(PoolError::AlreadyExists);
                }
                s.reconnect(vec![member])?;
                return s.synchronize_member(id);
            }
            if s.roots.contains_key(&id) || pending.is_some() {
                return Err(PoolError::AlreadyExists);
            }
            let mut block = s.blocks.values().next().ok_or(PoolError::NotFound)?.clone();
            block.member_id = id;
            block.member_uuid = expected.1;
            block.member_gen = 0;
            block.meta_snapshot_gen = 0;
            block.meta_snapshot_sha256 = [0; 32];
            let token = *uuid::Uuid::new_v4().as_bytes();
            set_block_setting(&mut block, REPLACEMENT_KEY, token)?;
            let mut roots = s.roots.clone();
            roots.insert(id, member.clone());
            let io = io_runtime(&roots, Arc::clone(&s.limiter), Arc::clone(&s.flight))?;
            io.seed_member_write_speeds(&s.io.member_write_speeds());
            s.observe(block.write_atomic(&member.location))?;
            s.initialize_rebuild(id, token)?;
            s.roots = roots;
            s.invalidate_capacity();
            s.disk_free_cache = None;
            s.last_root_probe = None;
            s.io = Arc::new(io);
            s.stale.insert(id);
            s.blocks.insert(id, block);
            s.nearby.insert(id, member);
            s.restore_flight_labels();
            s.synchronize_member(id)
        })
    }

    pub fn backup_metadata_snapshot(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("backup_metadata_snapshot");
        self.inner.wait_wb_usb()?;
        self.inner.drain_locked(None, "backup")?;
        self.with(|s| s.snapshot())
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

    pub fn format_contents(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("format_contents");
        self.inner.wait_wb_usb()?;
        self.with(|s| {
            s.can_write()?;
            s.probe_roots();
            if s.roots.len() != s.expected.len() {
                return Err(PoolError::MissingMembers {
                    member_ids: s.missing_ids(),
                });
            }
            s.flush_pending_usb_batch()?;
            s.clear_wb_reservations()?;
            let seq = s.next_tx()?;
            s.commit(|tx| {
                tx.execute(
                    "INSERT INTO v6_stage_cleanup(file_id, start, end, max_dirty_seq)
                     SELECT file_id, 0, ?1, ?2 FROM nodes WHERE file_id<>1",
                    params![SQLITE_END, ALL_STAGE_GENERATIONS],
                )?;
                tx.execute("DELETE FROM file_extents",[])?;
                tx.execute("INSERT OR IGNORE INTO free_rows SELECT slab_id,stripe_idx,?1 FROM stripe_alloc", [seq])?;
                tx.execute("UPDATE stripe_alloc SET used_mask=zeroblob(16),live_clusters=0",[])?;
                tx.execute("INSERT OR IGNORE INTO v6_stage_size_cleanup SELECT file_id FROM nodes WHERE file_id<>1", [])?;
                tx.execute("DELETE FROM nodes WHERE file_id<>1",[])?;
                tx.execute("DELETE FROM write_intent_bitmap", [])?;
                Ok(())
            })?;
            s.clear_lookup_caches();
            s.reload_allocation_cache()?;
            s.invalidate_capacity();
        s.disk_free_cache = None;
            s.streams = SequentialStreamTracker::default();
            s.wb_sealed_tails.clear();
            s.clean_stage()?;
            s.compact_small_slabs(0)?;
            s.reclaim_empty_large_slabs()?;
            for id in s.roots.keys().copied().collect::<Vec<_>>() {
                let result = s.io.flush_member(id);
                s.observe(result)?;
                s.publish_member_generation(id)?;
            }
            Ok(())
        })
    }

    pub fn set_hub_write_limits(
        &self,
        hubs: BTreeMap<u32, u32>,
        limits: BTreeMap<u32, usize>,
    ) -> Result<()> {
        let _drain = self.inner.drain_lock.lock().unwrap();
        self.with(|s| {
            let mut roots = s.roots.clone();
            for (&id, root) in &mut roots {
                root.hub_id = hubs.get(&id).copied();
            }
            let io = io_runtime(&roots, Arc::clone(&s.limiter), Arc::clone(&s.flight))?;
            io.seed_member_write_speeds(&s.io.member_write_speeds());
            s.limiter.set_limits(limits);
            for (&id, member) in &mut s.nearby {
                member.hub_id = hubs.get(&id).copied();
            }
            s.roots = roots;
            s.io = Arc::new(io);
            s.restore_flight_labels();
            Ok(())
        })
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use crate::v6::{slab_bin_name, slab_crc_name, DATA_DIR_NAME};
    use sha2::{Digest, Sha256};
    use std::io::{Seek, SeekFrom, Write};

    const ROW: usize = 2 * super::super::STRIPE_SIZE;

    struct Fixture {
        dir: tempfile::TempDir,
        members: Vec<SlabMember>,
    }

    fn test_identities(members: &[SlabMember]) -> BTreeMap<PathBuf, crate::MemberDeviceIdentity> {
        members
            .iter()
            .map(|member| {
                let root = member.location.root.clone();
                let label = root.to_string_lossy().into_owned();
                (
                    root,
                    crate::MemberDeviceIdentity {
                        volume_id: Some(label.clone()),
                        physical_disk_id: Some(member.location.member_id),
                        transport: crate::device_id::StorageTransport::Usb {
                            device_id: label,
                            hub_id: "test-hub".into(),
                        },
                    },
                )
            })
            .collect()
    }

    fn attach_test_identities(pool: &V6Pool, members: &[SlabMember]) {
        pool.with(|s| {
            s.device_identities.extend(test_identities(members));
            Ok(())
        })
        .unwrap();
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_member_count(3)
        }

        fn with_member_count(count: u32) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let members = (0..count)
                .map(|id| {
                    let root = dir.path().join(format!("usb-{id}"));
                    fs::create_dir(&root).unwrap();
                    SlabMember {
                        location: MemberRoot {
                            member_id: id,
                            label: format!("WUP{id}"),
                            root,
                        },
                        hub_id: None,
                    }
                })
                .collect();
            Self { dir, members }
        }

        fn init(&self) -> V6Pool {
            self.init_with_mode(RaidMode::Raid5)
        }

        fn init_with_mode(&self, raid_mode: RaidMode) -> V6Pool {
            let pool = V6Pool::init(
                self.members.clone(),
                &self.dir.path().join("local"),
                V6PoolConfig {
                    raid_mode,
                    member_quota_bytes: Some(4 * SLAB_DISK_BYTES),
                    ..V6PoolConfig::default()
                },
            )
            .unwrap();
            attach_test_identities(&pool, &self.members);
            pool
        }

        fn open(&self, meta: &str, missing: Option<u32>) -> V6Pool {
            let members: Vec<_> = self
                .members
                .iter()
                .filter(|m| Some(m.location.member_id) != missing)
                .cloned()
                .collect();
            V6Pool::open_with_device_identities(
                members.clone(),
                &self.dir.path().join(meta),
                V6OpenOptions::default(),
                test_identities(&members),
            )
            .unwrap()
        }

        fn bin(&self, id: u32, slab: u32) -> PathBuf {
            self.members[id as usize]
                .location
                .root
                .join(DATA_DIR_NAME)
                .join(slab_bin_name(slab))
        }

        fn assert_removed(&self, slab: u32) {
            for member in &self.members {
                let data = member.location.root.join(DATA_DIR_NAME);
                assert!(!data.join(slab_bin_name(slab)).exists());
                assert!(!data.join(slab_crc_name(slab)).exists());
            }
        }
    }

    fn make(pool: &V6Pool, path: &str) -> u64 {
        pool.create_file(path, 0).unwrap().id
    }

    fn read(pool: &V6Pool, file: u64) -> Vec<u8> {
        let mut buf = vec![0; pool.stat_id(file).unwrap().size as usize];
        assert_eq!(pool.read_at(file, 0, &mut buf).unwrap(), buf.len());
        buf
    }

    // A warmed lookup must track the committed namespace, including folded keys and attrs.
    // Replacing a name must retire the destination ID as well as the source name.
    #[test]
    fn dentry_cache_follows_namespace_mutations() {
        let fx = Fixture::new();
        let pool = fx.init();
        let dir = pool.create_dir("Docs", 0).unwrap().id;
        let source = pool.create_file("Docs/Élan", 0x20).unwrap().id;
        let target = pool.create_file("Target", 0x04).unwrap().id;

        assert_eq!(pool.stat_child(dir, "éLAN").unwrap().id, source);
        assert_eq!(
            pool.stat_security_path("docs/éLAN").unwrap(),
            (NodeKind::File, 0x20)
        );
        pool.set_file_times_and_attrs(source, Some(0x02), None, None, None)
            .unwrap();
        assert_eq!(
            pool.stat_security_path("DOCS/ÉLAN").unwrap(),
            (NodeKind::File, 0x02)
        );

        pool.rename("docs/élan", "DOCS/éLAN", false).unwrap();
        assert_eq!(pool.stat_path("docs/Élan").unwrap().name, "éLAN");
        pool.rename("docs/élan", "target", true).unwrap();
        assert_eq!(pool.stat_path("TARGET").unwrap().id, source);
        assert!(matches!(pool.stat_id(target), Err(PoolError::NotFound)));
        assert!(matches!(
            pool.stat_path("Docs/Élan"),
            Err(PoolError::NotFound)
        ));
        pool.delete_path("DoCs").unwrap();
        pool.delete_path("TARGET").unwrap();
        assert!(matches!(pool.stat_path("docs"), Err(PoolError::NotFound)));
        assert!(matches!(pool.stat_path("target"), Err(PoolError::NotFound)));

        let replacement = pool.create_file("TARGET", 0x20).unwrap().id;
        assert_ne!(replacement, source);
        assert_eq!(pool.stat_path_opened("target").unwrap().id, replacement);
        pool.note_file_closed(replacement);
    }

    // On a transaction error, rebuild lookup facts from the committed database.
    #[test]
    fn metadata_rollback_clears_lookup_caches() {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "original");
        pool.with(|s| {
            assert!(s.nodes.borrow().by_id.contains_key(&file));
            assert!(s.extent_free_files.contains(&file));
            let failed = s.commit::<()>(|tx| {
                tx.execute("UPDATE nodes SET name='other' WHERE file_id=?1", [file])?;
                Err(PoolError::InvalidPath)
            });
            assert!(matches!(failed, Err(PoolError::InvalidPath)));
            assert!(s.nodes.borrow().by_id.is_empty());
            assert!(s.nodes.borrow().dentries.is_empty());
            assert!(s.extent_free_files.is_empty());
            Ok(())
        })
        .unwrap();
        assert_eq!(pool.stat_path("original").unwrap().name, "original");
    }

    // A partial WT write preserves bytes from stage before publication and from
    // the member extent afterward. The first published mapping retires the hint.
    #[test]
    fn extent_free_hint_preserves_staged_and_published_bytes() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(Some(CacheMode::WriteThrough), Some(0), None)
            .unwrap();
        let file = pool.create_file_opened("file", 0).unwrap().id;
        let extent_free = || {
            pool.with(|s| Ok(s.extent_free_files.contains(&file)))
                .unwrap()
        };

        pool.write_at(file, 0, b"abcd").unwrap();
        assert!(extent_free());
        pool.write_at(file, 1, b"X").unwrap();
        assert!(extent_free());
        assert_eq!(read(&pool, file), b"aXcd");

        pool.flush_file(file).unwrap();
        assert!(!extent_free());
        assert!(pool.with(|s| Ok(s.locate(file, 0)?.is_some())).unwrap());
        pool.write_at(file, 2, b"Y").unwrap();
        assert_eq!(read(&pool, file), b"aXYd");
        pool.note_file_closed(file);
    }

    fn wait_for_state(pool: &V6Pool, condition: impl Fn(&State) -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(guard) = pool.inner.state.try_lock() {
                if condition(guard.as_ref().unwrap()) {
                    return true;
                }
            }
            thread::sleep(Duration::from_millis(5));
        }
        false
    }

    fn check_lookup(pool: &V6Pool, other: u64) {
        assert_eq!(pool.stat_path("other").unwrap().id, other);
        assert_eq!(pool.stat_id(other).unwrap().name, "other");
        assert!(pool
            .list_dir_by_id(ROOT)
            .unwrap()
            .iter()
            .any(|entry| entry.id == other));
        assert!(pool.volume_space().unwrap().effective_total_bytes > 0);
    }

    #[test]
    fn slow_member_does_not_block_lookups_or_followup_full_rows() {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "copy");
        let other = make(&pool, "other");
        pool.set_hub_write_limits(BTreeMap::from([(0, 1)]), BTreeMap::from([(1, 1)]))
            .unwrap();
        pool.write_at(file, 0, &vec![0x31; ROW]).unwrap();
        pool.flush_all().unwrap();

        let limiter = pool.with(|s| Ok(Arc::clone(&s.limiter))).unwrap();
        let permit = limiter.acquire(Some(1));
        let data = vec![0x52; 40 * ROW];
        let (send, receive) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| {
                send.send(pool.write_at(file, ROW as u64, &data)).unwrap();
            });
            let result = receive.recv_timeout(Duration::from_secs(10));
            if result.is_err() {
                drop(permit);
                panic!("fast member progress stalled");
            }
            assert_eq!(result.unwrap().unwrap(), data.len());
            check_lookup(&pool, other);
            assert!(pool.inner.scheduler.is_straggler(0));
            assert!(wait_for_state(&pool, |s| s
                .wb_rows
                .values()
                .all(|row| row.prepared.is_none())));
            assert_eq!(pool.inner.scheduler.stats().spill_bytes, 0);
            let mut expected = vec![0x31; ROW];
            expected.extend_from_slice(&data);
            assert_eq!(read(&pool, file), expected);
            drop(permit);
        });
        pool.flush_all().unwrap();
    }

    #[test]
    fn wb_shared_row_publication_waits_for_transitive_predecessors() {
        // T1: R2 links A and B, so durable R3(B) must wait for R1(A).
        // Drive durability in reverse order without depending on USB worker timing.
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let a = make(&pool, "a");
        let b = make(&pool, "b");
        let a_data = vec![0x41; 17 * CLUSTER_SIZE];
        let b_data = vec![0x42; 17 * CLUSTER_SIZE];
        for (file, bytes) in [(a, &a_data), (b, &b_data)] {
            pool.note_file_opened(file);
            pool.write_at(file, 0, bytes).unwrap();
            pool.note_file_closed(file);
        }
        pool.with(|state| {
            for _ in 0..3 {
                state.assemble_wb_small_row()?;
            }
            let mut rows: Vec<_> = state
                .wb_rows
                .iter()
                .map(|(&key, row)| (row.tx_seq, key, row.files.clone()))
                .collect();
            rows.sort_unstable();
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0].2, BTreeSet::from([a]));
            assert_eq!(rows[1].2, BTreeSet::from([a, b]));
            assert_eq!(rows[2].2, BTreeSet::from([b]));
            for (_, key, _) in rows.into_iter().skip(1).rev() {
                state.scheduler.spill_rows_durable(|row| row == key)?;
                state.publish_durable_wb_rows()?;
                assert!(meta_db::extents(state.db.connection(), a)?.is_empty());
                assert!(meta_db::extents(state.db.connection(), b)?.is_empty());
            }
            Ok(())
        })
        .unwrap();

        pool.flush_file(b).unwrap();
        assert_eq!(read(&pool, a), a_data);
        assert_eq!(read(&pool, b), b_data);
        drop(pool);
        let pool = fx.open("local", None);
        assert_eq!(read(&pool, a), a_data);
        assert_eq!(read(&pool, b), b_data);
    }

    #[test]
    fn wb_spill_replay_uses_the_exact_epoch() {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let file = make(&pool, "spill");
        let bytes = vec![0x46; ROW];
        pool.write_at(file, 0, &bytes).unwrap();
        assert_eq!(read(&pool, file), bytes);
        let (key, epoch, pool_id, generation) = pool
            .with(|state| {
                assert!(meta_db::extents(state.db.connection(), file)?.is_empty());
                let (&key, row) = state.wb_rows.first_key_value().unwrap();
                Ok((key, row.epoch, state.pool_id, state.generation))
            })
            .unwrap();
        pool.flush_file(file).unwrap();
        assert!(pool.inner.scheduler.stats().spill_bytes > 0);
        drop(pool);

        let mut store = SpillStore::new(&fx.dir.path().join("local"), pool_id, generation).unwrap();
        store
            .append(
                1,
                &PendingPiece {
                    key,
                    epoch: epoch + WB_EPOCH_BLOCK,
                    cluster_mask: u16::MAX,
                    row_crcs: [0; 16],
                    storage: PieceStorage::Ram(Arc::new(vec![0; super::super::STRIPE_SIZE])),
                    durable: false,
                },
            )
            .unwrap();
        store.sync_active().unwrap();
        drop(store);

        let reopened = fx.open("local", None);
        assert_eq!(read(&reopened, file), bytes);
        assert_parity(&reopened, key.slab_id, key.stripe_idx);
        assert_eq!(reopened.inner.scheduler.stats().spill_bytes, 0);
    }

    #[test]
    fn wb_reconstructs_one_lost_ram_piece_after_usb_quorum() {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let file = make(&pool, "published");
        let bytes = vec![0x71; ROW];
        pool.write_at(file, 0, &bytes).unwrap();
        let (key, epoch, io) = pool
            .with(|state| {
                let (&key, row) = state.wb_rows.first_key_value().unwrap();
                Ok((key, row.epoch, Arc::clone(&state.io)))
            })
            .unwrap();
        for id in [1, 2] {
            let scheduler = &pool.inner.scheduler;
            let piece = scheduler.pop_next_submittable(id).unwrap();
            let data = scheduler.piece_payload(id, &piece).unwrap();
            io.apply_redo(
                key.slab_id,
                key.stripe_idx,
                IoPriority::FastWrite,
                RedoMemberWrite {
                    member_id: id,
                    cluster_mask: piece.cluster_mask,
                    row_crcs: piece.row_crcs,
                    data_bytes: Arc::unwrap_or_clone(data),
                },
            )
            .unwrap();
            scheduler.complete_inflight(id, key, epoch, true).unwrap();
            let rows = scheduler
                .take_unflushed_if_due(id, 0, Duration::ZERO)
                .unwrap();
            io.flush_member(id).unwrap();
            pool.with(|state| state.finish_wb_member_flush(id, &rows))
                .unwrap();
            assert_eq!(
                pool.with(|state| Ok(state.wb_rows[&key].prepared.is_none()))
                    .unwrap(),
                id == 2
            );
        }
        assert_eq!(pool.inner.scheduler.stats().spill_bytes, 0);
        drop(io);
        drop(pool);

        let reopened = fx.open("local", None);
        assert_eq!(read(&reopened, file), bytes);
        assert_parity(&reopened, key.slab_id, key.stripe_idx);
    }

    #[test]
    fn wb_raid0_reports_a_stale_lane() {
        let fx = Fixture::new();
        let pool = fx.init_with_mode(RaidMode::Raid0);
        stop_cleanup_workers(&pool);
        let file = make(&pool, "stripe");
        let row_bytes = fx.members.len() * super::super::STRIPE_SIZE;
        pool.write_at(file, 0, &vec![0x45; row_bytes]).unwrap();
        pool.inner.scheduler.mark_stale(0).unwrap();
        assert!(matches!(
            pool.flush_file(file),
            Err(PoolError::MissingMembers { .. })
        ));
        assert!(matches!(
            pool.write_at(file, row_bytes as u64, &[0x46; CLUSTER_SIZE]),
            Err(PoolError::MissingMembers { member_ids }) if member_ids == [0]
        ));
    }

    #[test]
    fn wb_deleted_row_stays_quarantined_until_full_sync_and_completion() {
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let file = make(&pool, "deleted");
        pool.write_at(file, 0, &vec![0x51; ROW]).unwrap();
        let flight = pool.inner.scheduler.pop_next_submittable(0).unwrap();
        let key = flight.key;
        pool.delete_path("deleted").unwrap();
        pool.with(|state| {
            let slot = (key.slab_id, key.stripe_idx);
            assert!(!state.free_rows_fifo.contains(&slot));
            assert!(!state.quarantine_rows[&key].db_synced);
            state.checkpoint_released_rows()?;
            assert!(!state.free_rows_fifo.contains(&slot));
            assert!(state.quarantine_rows[&key].db_synced);
            state
                .scheduler
                .complete_inflight(0, key, flight.epoch, true)?;
            state.release_quarantine(false);
            assert!(state.free_rows_fifo.contains(&slot));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn large_slab_creation_wait_releases_state() {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "copy");
        let other = make(&pool, "other");
        pool.set_hub_write_limits(BTreeMap::from([(0, 1)]), BTreeMap::from([(1, 1)]))
            .unwrap();
        let limiter = pool.with(|s| Ok(Arc::clone(&s.limiter))).unwrap();
        thread::scope(|scope| {
            let permit = limiter.acquire(Some(1));
            let writer = scope.spawn(|| pool.write_at(file, 0, &vec![0x42; ROW]));
            let creating = wait_for_state(&pool, |s| {
                s.slab_cache
                    .values()
                    .any(|slab| slab.kind == SlabKind::Large && slab.state == SlabState::Draining)
            });
            let (done, result) = std::sync::mpsc::channel();
            let pool = &pool;
            scope.spawn(move || {
                check_lookup(pool, other);
                done.send(()).unwrap();
            });
            let lookup = result.recv_timeout(Duration::from_secs(10));
            drop(permit);
            assert!(
                creating,
                "slab reservation was not visible during the USB wait"
            );
            lookup.expect("lookups blocked behind slab creation");
            assert_eq!(writer.join().unwrap().unwrap(), ROW);
        });
        pool.drain_all().unwrap();
        assert_eq!(read(&pool, file), vec![0x42; ROW]);
    }

    #[test]
    fn wt_wakes_after_close_and_keeps_a_fixed_grace_deadline() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(
            Some(CacheMode::WriteThrough),
            Some(0),
            Some(2 * WT_DRAIN_BACKPRESSURE_BYTES),
        )
        .unwrap();
        let closed = make(&pool, "closed");
        let open = make(&pool, "open");
        let serial = pool.inner.lock_drain("test");
        pool.note_file_opened(open);
        pool.write_at(
            closed,
            0,
            &vec![1; (DRAIN_CLUSTER_LIMIT - 1) * CLUSTER_SIZE],
        )
        .unwrap();
        pool.write_at(open, 0, &[2; CLUSTER_SIZE]).unwrap();

        let now = Instant::now();
        pool.with(|s| {
            let last_activity = s.last_activity;
            assert!(s.wt_drain_selection(now)?.is_none());
            assert!(s.wt_drain_selection(now + WT_DRAIN_POLL / 2)?.is_none());
            assert_eq!(
                s.wt_drain_grace.as_ref().unwrap().deadline,
                now + WT_DRAIN_POLL
            );
            assert_eq!(s.last_activity, last_activity);
            assert!(
                s.wt_drain_selection(now + WT_DRAIN_POLL)? == Some(DrainSelection::PreferClosed)
            );
            assert!(s.wt_drain_selection(now + WT_DRAIN_POLL)?.is_none());
            Ok(())
        })
        .unwrap();
        pool.note_file_closed(open);
        pool.with(|s| {
            assert!(s.wt_drain_grace.as_ref().unwrap().file_closed);
            assert!(s.wt_drain_selection(now + WT_DRAIN_POLL)? == Some(DrainSelection::ClosedOnly));
            assert!(s.wt_drain_grace.is_none());
            Ok(())
        })
        .unwrap();
        drop(serial);
        pool.drain_all().unwrap();
    }

    #[test]
    fn wt_wakes_at_four_mib_and_waits_at_eight_mib() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(
            Some(CacheMode::WriteThrough),
            Some(0),
            Some(2 * WT_DRAIN_BACKPRESSURE_BYTES),
        )
        .unwrap();
        let first = make(&pool, "first");
        let second = make(&pool, "second");
        let data = vec![0x5a; WT_DRAIN_BATCH_BYTES as usize];
        let (done, result) = std::sync::mpsc::channel();
        let ready = thread::scope(|scope| {
            let serial = pool.inner.drain_lock.lock().unwrap();
            pool.write_at(first, 0, &data).unwrap();
            assert_eq!(
                pool.with(|s| s.stage.used_bytes()).unwrap(),
                WT_DRAIN_BATCH_BYTES
            );
            let pool = &pool;
            let data = &data;
            scope.spawn(move || done.send(pool.write_at(second, 0, data)).unwrap());
            let deadline = Instant::now() + Duration::from_secs(5);
            let blocked = loop {
                if pool.with(|s| s.stage.used_bytes()).unwrap() >= WT_DRAIN_BACKPRESSURE_BYTES {
                    break matches!(result.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty));
                }
                if Instant::now() >= deadline {
                    break false;
                }
                thread::sleep(Duration::from_millis(5));
            };
            drop(serial);
            blocked
        });
        assert!(ready);
        assert_eq!(result.recv().unwrap().unwrap(), data.len());
        assert_eq!(read(&pool, first), data);
        assert_eq!(read(&pool, second), data);
    }

    #[test]
    fn replay_watermark_stays_fixed_after_publishing_an_older_pending_row() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(Some(CacheMode::WriteThrough), None, None)
            .unwrap();
        let file = make(&pool, "pending");
        pool.write_at(file, 0, &[0x11; CLUSTER_SIZE]).unwrap();
        pool.flush_file(file).unwrap();
        let stripe = make(&pool, "stripe");
        pool.write_at(stripe, 0, &vec![0x22; ROW]).unwrap();
        pool.flush_file(stripe).unwrap();
        let slab_id = address(&pool, stripe, 0).slab;
        let unused_row = (SLAB_STRIPES - 1) as u8;
        leave_redo(&pool, file, 0x33, false);
        pool.with(|s| {
            // Mirror an unrelated commit during the pending drain, without removing its marker.
            s.alloc_seq()?;
            s.commit(|_| Ok(()))?;
            let slab = s.slab(slab_id)?;
            let (kind, writes) = s.prepare_row(
                &slab,
                unused_row,
                &[(0, vec![0x44; CLUSTER_SIZE])],
                true,
                RedoKind::FullStripe,
            )?;
            let abandoned = s.prepare_records(vec![(
                slab_id,
                unused_row,
                kind,
                writes,
                Publish::default(),
            )])?;
            s.redo.append_and_sync(&abandoned[0].record)?;
            Ok(())
        })
        .unwrap();
        drop(pool);

        let reopened = fx.open("local", None);
        assert_eq!(read(&reopened, file), vec![0x33; CLUSTER_SIZE]);
        reopened
            .with(|s| {
                for member in s.slab(slab_id)?.members {
                    assert_eq!(
                        s.io.read_clusters(member, slab_id, unused_row, 1)?,
                        vec![0; CLUSTER_SIZE]
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn reopen_skips_unpublished_full_stripe_batch() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(Some(CacheMode::WriteThrough), None, None)
            .unwrap();
        let file = make(&pool, "published");
        let data = vec![0x5a; ROW];
        pool.write_at(file, 0, &data).unwrap();
        pool.flush_file(file).unwrap();
        let slab_id = address(&pool, file, 0).slab;
        pool.with(|s| {
            let slab = s.slab(slab_id)?;
            let mut rows = Vec::new();
            for row in [1, 2] {
                let changes = [(0, vec![row; CLUSTER_SIZE])];
                let (kind, writes) =
                    s.prepare_row(&slab, row, &changes, true, RedoKind::FullStripe)?;
                rows.push((slab_id, row, kind, writes, Publish::default()));
            }
            for row in s.prepare_records(rows)? {
                s.redo.append_and_sync(&row.record)?;
            }
            Ok(())
        })
        .unwrap();
        drop(pool);

        let reopened = fx.open("local", None);
        assert_eq!(read(&reopened, file), data);
        reopened
            .with(|s| {
                assert!(s.redo.replay_pending(s.pool_id, s.generation)?.is_empty());
                for member in s.slab(slab_id)?.members {
                    for row in [1, 2] {
                        assert_eq!(
                            s.io.read_clusters(member, slab_id, row, 1)?,
                            vec![0; CLUSTER_SIZE]
                        );
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    const CLEANUP_MTIME: i64 = 1_612_325_106_000_000_000;
    const CLEANUP_ATTRS: u32 = 0x20;

    fn stop_cleanup_workers(pool: &V6Pool) {
        *pool.stop.0.lock().unwrap() = true;
        pool.stop.1.notify_all();
        pool.inner.wake_drain();
        for worker in pool.threads.lock().unwrap().drain(..) {
            worker.join().unwrap();
        }
    }

    fn assert_sqlite_sync(pool: &V6Pool, expected: i64) {
        pool.with(|state| {
            // The PRAGMA is connection-local. Query the live writer connections.
            for conn in [state.db.connection(), state.stage.connection()] {
                let mode =
                    conn.pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))?;
                assert_eq!(mode, expected);
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn wt_foreground_commits_keep_both_databases_full() {
        // WT acknowledges the stage write and metadata updates as durable.
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        pool.override_cache(Some(CacheMode::WriteThrough), Some(0), None)
            .unwrap();
        let file = make(&pool, "target");
        assert_sqlite_sync(&pool, 2);
        assert_eq!(pool.write_at(file, 0, b"wt").unwrap(), 2);
        assert_sqlite_sync(&pool, 2);
        set_cleanup_test_info(&pool, file);
        assert_sqlite_sync(&pool, 2);
    }

    #[test]
    fn wb_foreground_normal_and_durable_boundaries_full() {
        // WB can defer foreground WAL sync. Publishing a drained row must
        // sync metadata before dropping Redo, and explicit boundaries must
        // sync both databases, including writes that never reached a slab.
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        pool.override_cache(None, Some(0), None).unwrap();
        let file = make(&pool, "target");
        assert_sqlite_sync(&pool, 1);
        assert_eq!(pool.write_at(file, 0, b"first").unwrap(), 5);
        assert_sqlite_sync(&pool, 1);
        set_cleanup_test_info(&pool, file);
        assert_sqlite_sync(&pool, 1);
        pool.flush_file(file).unwrap();
        assert_sqlite_sync(&pool, 2);
        pool.with(|state| {
            assert!(state
                .stage
                .read_staged_cluster(file, 0)?
                .unwrap()
                .starts_with(b"first"));
            assert!(!state.db.has_unsynced_normal());
            assert!(state
                .redo
                .replay_pending(state.pool_id, state.generation)?
                .is_empty());
            Ok(())
        })
        .unwrap();

        pool.drain_all().unwrap();
        let snapshot_file = make(&pool, "snapshot");
        pool.write_at(snapshot_file, 0, b"snapshot contents")
            .unwrap();
        assert_sqlite_sync(&pool, 1);
        {
            let _drain = pool.inner.lock_drain("wb_boundary_test");
            // Observe publication before an explicit flush can change either PRAGMA.
            pool.inner
                .drain_locked(Some(snapshot_file), "wb_boundary_test")
                .unwrap();
            assert_sqlite_sync(&pool, 2);
        }
        set_cleanup_test_info(&pool, snapshot_file);
        pool.backup_metadata_snapshot().unwrap();
        assert_sqlite_sync(&pool, 2);

        let staged = make(&pool, "shutdown");
        pool.write_at(staged, 0, b"local stage").unwrap();
        assert_sqlite_sync(&pool, 1);
        let report = pool.shutdown_report(false, false).unwrap();
        assert!(report.local_synced && report.pending_stage_bytes > 0);
        let reopened = fx.open("local", None);
        stop_cleanup_workers(&reopened);
        assert_eq!(read(&reopened, file), b"first");
        assert_eq!(reopened.stat_id(file).unwrap().modified_ns, CLEANUP_MTIME);
        assert_eq!(read(&reopened, snapshot_file), b"snapshot contents");
        assert_eq!(read(&reopened, staged), b"local stage");
        reopened.shutdown(false).unwrap();

        let restored = fx.open("restored", None);
        stop_cleanup_workers(&restored);
        assert_eq!(read(&restored, file), b"first");
        assert_eq!(read(&restored, snapshot_file), b"snapshot contents");
        assert_eq!(
            restored.stat_id(snapshot_file).unwrap().modified_ns,
            CLEANUP_MTIME
        );
        restored.shutdown(false).unwrap();
    }

    #[test]
    fn wb_open_purges_orphans_before_reusing_a_file_id() {
        // Model an independently lost metadata WAL suffix. The stage retains
        // both data and size while the metadata allocator can issue that ID again.
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        let id: u64 = pool
            .with(|state| {
                Ok(state.db.connection().query_row(
                    "SELECT next_file_id FROM pool_state WHERE id=1",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        pool.shutdown(false).unwrap();
        let dir = fx.dir.path().join("local");
        let mut stage = StageStore::open(&dir).unwrap();
        stage
            .stage_write_with_size_and_clear(
                id,
                1,
                &[(0, vec![0x5a; CLUSTER_SIZE])],
                CLUSTER,
                Some(CLEANUP_MTIME),
                &[],
            )
            .unwrap();
        stage.flush_durable().unwrap();
        drop(stage);

        let reopened = fx.open("local", None);
        stop_cleanup_workers(&reopened);
        reopened.with(|state| {
            assert!(state.stage.staged_file_ids().is_empty());
            assert_eq!(state.stage.used_bytes()?, 0);
            let rows: u64 = state.stage.connection().query_row(
                "SELECT (SELECT count(*) FROM staged_clusters) + (SELECT count(*) FROM staged_sizes)",
                [], |row| row.get(0),
            )?;
            assert_eq!(rows, 0);
            Ok(())
        })
        .unwrap();
        let new_file = reopened.create_file("replacement", 0).unwrap();
        assert_eq!((new_file.id, new_file.size), (id, 0));
        reopened.set_file_size(id, CLUSTER).unwrap();
        assert_eq!(read(&reopened, id), vec![0; CLUSTER_SIZE]);
        reopened.shutdown(false).unwrap();
    }

    fn cleanup_marker_counts(pool: &V6Pool, file: u64) -> (u64, u64) {
        pool.with(|s| {
            Ok(s.db.connection().query_row(
                "SELECT (SELECT count(*) FROM v6_stage_size_cleanup WHERE file_id=?1),
                        (SELECT count(*) FROM v6_stage_cleanup WHERE file_id=?1)",
                [file],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
        .unwrap()
    }

    fn set_cleanup_test_info(pool: &V6Pool, file: u64) {
        pool.set_file_times_and_attrs(file, Some(CLEANUP_ATTRS), None, Some(CLEANUP_MTIME), None)
            .unwrap();
    }

    #[test]
    fn wt_defers_size_cleanup_and_merges_range_marker_retirement() {
        // Contract: committed metadata overrides the invalidated stage size immediately.
        // The marker keeps recovery safe until the next stage write can delete the old row.
        let fx = Fixture::new();
        let pool = fx.init();
        stop_cleanup_workers(&pool);
        pool.override_cache(Some(CacheMode::WriteThrough), None, None)
            .unwrap();
        let first = make(&pool, "first");
        assert_eq!(pool.write_at(first, 0, b"first").unwrap(), 5);
        set_cleanup_test_info(&pool, first);
        let entry = pool.stat_id(first).unwrap();
        assert_eq!(
            (entry.size, entry.attributes, entry.modified_ns),
            (5, CLEANUP_ATTRS, CLEANUP_MTIME)
        );
        let stage = rusqlite::Connection::open(
            fx.dir
                .path()
                .join("local")
                .join(super::super::stage::STAGE_FILE),
        )
        .unwrap();
        let staged = |file| {
            stage.query_row(
                "SELECT size FROM staged_sizes WHERE file_id=?1",
                [file],
                |row| row.get::<_, u64>(0),
            )
        };
        assert_eq!(staged(first).unwrap(), 5);
        assert_eq!(cleanup_marker_counts(&pool, first), (1, 0));

        let second = make(&pool, "second");
        assert_eq!(pool.write_at(second, 0, b"second").unwrap(), 6);
        assert!(matches!(
            staged(first),
            Err(rusqlite::Error::QueryReturnedNoRows)
        ));
        assert_eq!(staged(second).unwrap(), 6);
        assert_eq!(cleanup_marker_counts(&pool, first), (1, 0));
        make(&pool, "third");
        assert_eq!(cleanup_marker_counts(&pool, first), (0, 0));

        // Stage deletion precedes marker retirement, which shares the next metadata commit.
        assert_eq!(
            pool.write_at(second, 0, &vec![0x5a; CLUSTER_SIZE]).unwrap(),
            CLUSTER_SIZE
        );
        pool.zero_range(second, 0, CLUSTER).unwrap();
        pool.with(|s| {
            assert!(s
                .completed_range_cleanup
                .iter()
                .any(|&(file, start, end, _)| (file, start, end) == (second, 0, 1)));
            assert!(!s.stage.contains_cluster(second, 0));
            Ok(())
        })
        .unwrap();
        assert_eq!(cleanup_marker_counts(&pool, second), (0, 1));
        make(&pool, "fourth");
        assert_eq!(cleanup_marker_counts(&pool, second), (0, 0));
    }

    #[test]
    fn wt_cleanup_crash_recovery_preserves_metadata_and_rewrites() {
        // Contract: a successful WT return survives process termination. Recovery must
        // clear invalidated sizes idempotently and must never erase newly staged content.
        for point in [
            "after-info",
            "pending-size",
            "completed-size",
            "completed-range",
        ] {
            let fx = Fixture::new();
            let pool = fx.init();
            stop_cleanup_workers(&pool);
            make(&pool, "target");
            make(&pool, "other");
            pool.shutdown(false).unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "v6::pool::tests::wt_cleanup_crash_child",
                    "--nocapture",
                ])
                .env("USBPOOL_TEST_WT_CLEANUP_ROOT", fx.dir.path())
                .env("USBPOOL_TEST_WT_CLEANUP_POINT", point)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{point}: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let expected: &[u8] = if point == "after-info" {
                b"old"
            } else {
                b"new content"
            };
            for _ in 0..2 {
                let reopened = fx.open("local", None);
                stop_cleanup_workers(&reopened);
                let entry = reopened.stat_path("target").unwrap();
                assert_eq!(entry.size, expected.len() as u64, "{point}");
                assert_eq!(read(&reopened, entry.id), expected, "{point}");
                if point == "after-info" {
                    assert_eq!(
                        (entry.attributes, entry.modified_ns),
                        (CLEANUP_ATTRS, CLEANUP_MTIME)
                    );
                }
                reopened
                    .with(|s| {
                        assert!(s.stage.staged_size(entry.id).is_none());
                        Ok(())
                    })
                    .unwrap();
                // Reopen again without orderly cleanup of completed markers.
                drop(reopened);
            }
        }
    }

    #[test]
    fn wt_cleanup_crash_child() {
        let Some(root) = std::env::var_os("USBPOOL_TEST_WT_CLEANUP_ROOT").map(PathBuf::from) else {
            return;
        };
        let point = std::env::var("USBPOOL_TEST_WT_CLEANUP_POINT").unwrap();
        let members = (0..3)
            .map(|id| SlabMember {
                location: MemberRoot {
                    root: root.join(format!("usb-{id}")),
                    member_id: id,
                    label: format!("WUP{id}"),
                },
                hub_id: None,
            })
            .collect();
        let pool = mirror_crash_open(&root, members).unwrap();
        stop_cleanup_workers(&pool);
        pool.override_cache(Some(CacheMode::WriteThrough), None, None)
            .unwrap();
        let file = pool.stat_path("target").unwrap().id;
        if point == "completed-range" {
            pool.write_at(file, 0, &vec![0x5a; CLUSTER_SIZE]).unwrap();
            pool.set_file_size(file, 0).unwrap();
            assert_eq!(cleanup_marker_counts(&pool, file), (1, 1));
        } else {
            pool.write_at(file, 0, b"old").unwrap();
            set_cleanup_test_info(&pool, file);
            if point == "completed-size" {
                let other = pool.stat_path("other").unwrap().id;
                pool.write_at(other, 0, b"other").unwrap();
            }
            assert_eq!(cleanup_marker_counts(&pool, file), (1, 0));
            pool.with(|s| {
                assert_eq!(
                    s.pending_size_cleanup.contains(&file),
                    point != "completed-size"
                );
                assert_eq!(
                    s.completed_size_cleanup.contains(&file),
                    point == "completed-size"
                );
                Ok(())
            })
            .unwrap();
        }
        if point != "after-info" {
            assert_eq!(pool.write_at(file, 0, b"new content").unwrap(), 11);
            assert_eq!(cleanup_marker_counts(&pool, file), (0, 0));
        }
        // Exit without running SQLite connection or pool destructors.
        std::process::exit(86);
    }

    #[test]
    fn explicit_modified_time_survives_shutdown_and_reopen() {
        let explicit_ns = 1_612_325_106_000_000_000;
        for drain in [false, true] {
            let fx = Fixture::new();
            let pool = fx.init();
            let mut files = Vec::new();
            for (path, size) in [("small.bin", 64 * 1024), ("large.bin", 320 * 1024)] {
                let file = make(&pool, path);
                let data = vec![0x5a; size];
                assert_eq!(pool.write_at(file, 0, &data).unwrap(), size);
                pool.set_file_times_and_attrs(file, None, None, Some(explicit_ns), None)
                    .unwrap();
                files.push((path, file, data));
            }

            pool.shutdown(drain).unwrap();
            let reopened = fx.open("local", None);
            for (path, file, data) in files {
                assert_eq!(
                    reopened.stat_id(file).unwrap().modified_ns,
                    explicit_ns,
                    "{path}, drain={drain}"
                );
                assert_eq!(read(&reopened, file), data, "{path}, drain={drain}");
            }
        }
    }

    fn address(pool: &V6Pool, file: u64, logical: u64) -> Address {
        pool.with(|s| Ok(s.locate(file, logical)?.unwrap()))
            .unwrap()
    }

    fn assert_parity(pool: &V6Pool, id: u32, row: u8) {
        pool.with(|s| {
            let slab = s.slab(id)?;
            let images = s.row_images(&slab, row)?;
            assert_eq!(images.recovered, None);
            let mut sum = vec![0; super::super::STRIPE_SIZE];
            for image in images.images.values() {
                for (a, b) in sum.iter_mut().zip(image) {
                    *a ^= b;
                }
            }
            assert!(sum.iter().all(|&b| b == 0));
            Ok(())
        })
        .unwrap();
    }

    fn corrupt(fx: &Fixture, id: u32, addr: Address) {
        set_cluster_first_byte(fx, id, addr, 0xff);
    }

    fn set_cluster_first_byte(fx: &Fixture, id: u32, addr: Address, byte: u8) {
        let mut f = OpenOptions::new()
            .write(true)
            .open(fx.bin(id, addr.slab))
            .unwrap();
        f.seek(SeekFrom::Start(
            u64::from(addr.row) * super::super::STRIPE_SIZE as u64
                + u64::from(addr.slot % 16) * CLUSTER,
        ))
        .unwrap();
        f.write_all(&[byte]).unwrap();
        f.sync_all().unwrap();
    }

    fn mirror_crash_seed(count: u32, clusters: usize) -> (Fixture, u64, Address) {
        let fx = Fixture::with_member_count(count);
        let pool = fx.init();
        let file = make(&pool, "crash-data");
        pool.write_at(file, 0, &vec![0x51; clusters * CLUSTER_SIZE])
            .unwrap();
        pool.flush_all().unwrap();
        let addr = address(&pool, file, 0);
        pool.shutdown(false).unwrap();
        (fx, file, addr)
    }

    fn mirror_crash_row(s: &mut State, addr: Address, byte: u8) -> Result<RowWork> {
        let slab = s.slab(addr.slab)?;
        let writes = super::super::degraded::prepare_mirror_writes(
            &slab,
            &[(addr.slot, vec![byte; CLUSTER_SIZE])],
        )?;
        Ok((
            addr.slab,
            addr.row,
            RedoKind::Rmw,
            writes.into(),
            Publish::default(),
        ))
    }

    fn mirror_crash_overwrite(pool: &V6Pool, addr: Address) -> Result<()> {
        let _drain = pool.inner.lock_drain("crash_test");
        pool.with(|s| {
            let row = mirror_crash_row(s, addr, 0x52)?;
            s.commit_drain_rows(vec![row])
        })
    }

    fn mirror_crash_copy(fx: &Fixture, id: u32, addr: Address, byte: u8) {
        use super::super::{crc32c::nonzero_crc32c, SLAB_CRC_ROW_BYTES, STRIPE_SIZE};
        use std::io::Read;

        let mut bin = File::open(fx.bin(id, addr.slab)).unwrap();
        bin.seek(SeekFrom::Start(
            addr.row as u64 * STRIPE_SIZE as u64 + addr.slot as u64 * CLUSTER,
        ))
        .unwrap();
        let mut bytes = vec![0; CLUSTER_SIZE];
        bin.read_exact(&mut bytes).unwrap();
        assert_eq!(bytes, vec![byte; CLUSTER_SIZE]);
        let mut crc = File::open(
            fx.bin(id, addr.slab)
                .with_file_name(slab_crc_name(addr.slab)),
        )
        .unwrap();
        crc.seek(SeekFrom::Start(
            addr.row as u64 * SLAB_CRC_ROW_BYTES as u64 + addr.slot as u64 * 4,
        ))
        .unwrap();
        let mut stored = [0; 4];
        crc.read_exact(&mut stored).unwrap();
        assert_eq!(u32::from_le_bytes(stored), nonzero_crc32c(&bytes));
    }

    fn mirror_crash_open(root: &Path, members: Vec<SlabMember>) -> Result<V6Pool> {
        let identities = test_identities(&members);
        V6Pool::open_with_device_identities(
            members,
            &root.join("local"),
            V6OpenOptions::default(),
            identities,
        )
    }

    fn mirror_crash_db(fx: &Fixture) -> rusqlite::Connection {
        rusqlite::Connection::open(fx.dir.path().join("local").join(META_DB_FILE)).unwrap()
    }

    fn mirror_crash_journal(fx: &Fixture) -> PathBuf {
        fx.dir
            .path()
            .join("local")
            .join(super::super::redo::REDO_FILE)
    }

    fn mirror_crash_replacement(root: &Path, name: &str) -> SlabMember {
        SlabMember {
            location: MemberRoot {
                root: root.join(name),
                member_id: 1,
                label: name.into(),
            },
            hub_id: None,
        }
    }

    fn mirror_crash_run(fx: &Fixture, point: &str) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "v6::pool::tests::mirror_crash_child",
                "--nocapture",
            ])
            .env("USBPOOL_TEST_MIRROR_CRASH_POINT", point)
            .env("USBPOOL_TEST_MIRROR_CRASH_ROOT", fx.dir.path())
            .env(
                "USBPOOL_TEST_MIRROR_CRASH_MEMBERS",
                fx.members.len().to_string(),
            )
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{point}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn mirror_crash_child() {
        use mirror_crash_hooks::{Fault, FAULT};

        let Some(root) = std::env::var_os("USBPOOL_TEST_MIRROR_CRASH_ROOT").map(PathBuf::from)
        else {
            return;
        };
        let count: u32 = std::env::var("USBPOOL_TEST_MIRROR_CRASH_MEMBERS")
            .unwrap()
            .parse()
            .unwrap();
        let point = std::env::var("USBPOOL_TEST_MIRROR_CRASH_POINT").unwrap();
        let members: Vec<_> = (0..count)
            .map(|id| SlabMember {
                location: MemberRoot {
                    root: root.join(format!("usb-{id}")),
                    member_id: id,
                    label: format!("WUP{id}"),
                },
                hub_id: None,
            })
            .collect();
        let online = members
            .iter()
            .filter(|member| {
                !matches!(
                    point.as_str(),
                    "replacement-row" | "partial-evidence-before-redo"
                ) || member.location.member_id != 1
            })
            .cloned()
            .collect();
        let pool = mirror_crash_open(&root, online).unwrap();
        match point.as_str() {
            "replacement-row" => {
                let replacement = mirror_crash_replacement(&root, "replacement");
                pool.rebuild_replaced_member_report(replacement).unwrap();
            }
            "last-bitmap" => {
                pool.resync_member_report(members[1].clone()).unwrap();
            }
            "move-before-publish" | "move-published" | "reclaim-member" => {
                pool.compact_slabs(30).unwrap();
            }
            _ => {
                let file = pool.stat_path("crash-data").unwrap().id;
                if point == "partial-evidence" {
                    assert!(pool.missing_members().is_empty());
                    FAULT.set(Some(Fault::WriteDisconnect));
                }
                mirror_crash_overwrite(&pool, address(&pool, file, 0)).unwrap();
            }
        }
        panic!("crash point was not reached: {point}");
    }

    #[test]
    fn mirror_crash_a17_journal_sync_and_first_copy() {
        for point in [
            "torn-before-sync",
            "before-sync",
            "after-sync",
            "first-copy",
        ] {
            let (fx, file, addr) = mirror_crash_seed(2, 1);
            mirror_crash_run(&fx, point);
            assert!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len() > 0);
            mirror_crash_copy(
                &fx,
                0,
                addr,
                if point == "first-copy" { 0x52 } else { 0x51 },
            );
            mirror_crash_copy(&fx, 1, addr, 0x51);
            // Process exit leaves complete unsynced bytes visible in the OS cache.
            let expected = if point == "torn-before-sync" {
                0x51
            } else {
                0x52
            };
            for _ in 0..2 {
                let pool = fx.open("local", None);
                assert_eq!(read(&pool, file), vec![expected; CLUSTER_SIZE]);
                assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
                for id in 0..2 {
                    mirror_crash_copy(&fx, id, addr, expected);
                }
                pool.shutdown(false).unwrap();
            }
        }
    }

    #[test]
    fn mirror_crash_a18_flush_and_full_commit_failures_keep_redo() {
        use mirror_crash_hooks::{Fault, FAULT};
        for fault in [Fault::Flush, Fault::FullCommit] {
            let (fx, file, addr) = mirror_crash_seed(2, 1);
            let pool = fx.open("local", None);
            pool.override_cache(Some(CacheMode::WriteThrough), None, None).unwrap();
            let db = mirror_crash_db(&fx);
            let seq = || {
                db.query_row("SELECT last_tx_seq FROM pool_state", [], |r| {
                    r.get::<_, u64>(0)
                })
                .unwrap()
            };
            let before = seq();
            FAULT.set(Some(fault));
            let err = mirror_crash_overwrite(&pool, addr).unwrap_err();
            FAULT.set(None);
            assert!(
                err.to_string().contains(if fault == Fault::Flush {
                    "injected mirror member"
                } else {
                    "injected FULL commit"
                }),
                "{err:?}"
            );
            assert_eq!(seq(), before);
            assert!(matches!(
                pool.shutdown(true),
                Err(PoolError::PoolFaulted(_))
            ));
            let journal = mirror_crash_journal(&fx);
            assert!(fs::metadata(&journal).unwrap().len() > 0);
            assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
            drop(pool);
            let pool = fx.open("local", None);
            assert_eq!(read(&pool, file), vec![0x52; CLUSTER_SIZE]);
            assert_eq!(fs::metadata(journal).unwrap().len(), 0);
            for id in 0..2 {
                mirror_crash_copy(&fx, id, addr, 0x52);
            }
        }
    }

    #[test]
    fn mirror_crash_a19_replay_restarts_and_rejects_complete_crc_damage() {
        let (fx, file, first) = mirror_crash_seed(2, 2);
        let pool = fx.open("local", None);
        let second = address(&pool, file, 1);
        pool.with(|s| {
            let rows = vec![
                mirror_crash_row(s, first, 0x52)?,
                mirror_crash_row(s, second, 0x53)?,
            ];
            s.begin_drain_rows(rows, 0)?;
            Ok(())
        })
        .unwrap();
        drop(pool);
        let journal = mirror_crash_journal(&fx);
        let valid = fs::read(&journal).unwrap();
        let mut corrupt = valid.clone();
        let crc_index = corrupt.len() - 8;
        corrupt[crc_index] ^= 1;
        fs::write(&journal, &corrupt).unwrap();
        let db = mirror_crash_db(&fx);
        let seq = || {
            db.query_row("SELECT last_tx_seq FROM pool_state", [], |r| {
                r.get::<_, u64>(0)
            })
            .unwrap()
        };
        let before = seq();
        for _ in 0..2 {
            let err = mirror_crash_open(fx.dir.path(), fx.members.clone())
                .err()
                .unwrap();
            assert!(err.to_string().contains("redo record checksum"), "{err:?}");
            assert_eq!(fs::read(&journal).unwrap(), corrupt);
            assert_eq!(seq(), before);
            for id in 0..2 {
                mirror_crash_copy(&fx, id, first, 0x51);
                mirror_crash_copy(&fx, id, second, 0x51);
            }
        }
        fs::write(&journal, &valid).unwrap();
        mirror_crash_run(&fx, "replay-row");
        assert!(seq() > before);
        assert_eq!(fs::read(&journal).unwrap(), valid);
        for id in 0..2 {
            mirror_crash_copy(&fx, id, first, 0x52);
            mirror_crash_copy(&fx, id, second, 0x51);
        }
        for _ in 0..2 {
            let pool = fx.open("local", None);
            assert_eq!(
                read(&pool, file),
                [vec![0x52; CLUSTER_SIZE], vec![0x53; CLUSTER_SIZE]].concat()
            );
            assert_eq!(fs::metadata(&journal).unwrap().len(), 0);
            for id in 0..2 {
                mirror_crash_copy(&fx, id, first, 0x52);
                mirror_crash_copy(&fx, id, second, 0x53);
            }
        }
    }

    #[test]
    fn mirror_crash_a21_compaction_move_and_member_reclaim_restart() {
        for point in ["move-before-publish", "move-published", "reclaim-member"] {
            let (fx, first, destination) = mirror_crash_seed(2, 1);
            let pool = fx.open("local", None);
            pool.with(|s| {
                s.commit(|tx| {
                    tx.execute(
                        "UPDATE slabs SET state=1 WHERE slab_id=?1",
                        [destination.slab],
                    )?;
                    Ok(())
                })
            })
            .unwrap();
            let moved = make(&pool, "moving");
            pool.write_at(moved, 0, &vec![0x61; CLUSTER_SIZE]).unwrap();
            pool.flush_all().unwrap();
            let source = address(&pool, moved, 0).slab;
            assert_ne!(source, destination.slab);
            pool.with(|s| {
                s.commit(|tx| {
                    tx.execute(
                        "UPDATE slabs SET state=0 WHERE slab_id=?1",
                        [destination.slab],
                    )?;
                    Ok(())
                })
            })
            .unwrap();
            pool.shutdown(false).unwrap();
            mirror_crash_run(&fx, point);
            assert_eq!(fx.bin(0, source).exists(), point != "reclaim-member");
            assert!(fx.bin(1, source).exists());
            assert_eq!(
                fs::metadata(mirror_crash_journal(&fx)).unwrap().len() > 0,
                point == "move-before-publish"
            );
            let pool = fx.open("local", None);
            assert_eq!(address(&pool, moved, 0).slab, destination.slab);
            assert_eq!(pool.compact_slabs(30).unwrap(), 1);
            fx.assert_removed(source);
            assert_eq!(read(&pool, first), vec![0x51; CLUSTER_SIZE]);
            assert_eq!(read(&pool, moved), vec![0x61; CLUSTER_SIZE]);
            for id in 0..2 {
                mirror_crash_copy(&fx, id, address(&pool, moved, 0), 0x61);
            }
        }
    }

    #[test]
    fn mirror_crash_a21_no_destination_preserves_source() {
        let (fx, file, addr) = mirror_crash_seed(2, 1);
        let pool = fx.open("local", None);
        pool.with(|s| {
            s.config.member_quota_bytes = Some(SLAB_DISK_BYTES);
            s.invalidate_capacity();
            s.disk_free_cache = None;
            Ok(())
        })
        .unwrap();
        assert_eq!(pool.compact_slabs(30).unwrap(), 0);
        assert_eq!(address(&pool, file, 0).slab, addr.slab);
        let db = mirror_crash_db(&fx);
        assert_eq!(
            db.query_row(
                "SELECT state FROM slabs WHERE slab_id=?1",
                [addr.slab],
                |r| r.get::<_, u8>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
        pool.shutdown(false).unwrap();
        assert_eq!(
            read(&fx.open("local", None), file),
            vec![0x51; CLUSTER_SIZE]
        );
        for id in 0..2 {
            mirror_crash_copy(&fx, id, addr, 0x51);
        }
    }

    #[test]
    fn mirror_crash_a30_disconnect_during_write_and_flush() {
        use mirror_crash_hooks::{Fault, FAULT};
        for fault in [Fault::WriteDisconnect, Fault::FlushDisconnect] {
            let (fx, file, addr) = mirror_crash_seed(2, 1);
            let pool = fx.open("local", None);
            assert!(pool.missing_members().is_empty());
            FAULT.set(Some(fault));
            let result = mirror_crash_overwrite(&pool, addr);
            FAULT.set(None);
            result.unwrap();
            assert_eq!(pool.missing_members(), [1]);
            let db = mirror_crash_db(&fx);
            assert_eq!(
                meta_db::write_intents(&db, 1).unwrap(),
                [(addr.slab, addr.row)]
            );
            assert_eq!(
                meta_db::degraded_evidence(&db)
                    .unwrap()
                    .1
                    .unwrap()
                    .missing_member_id,
                1
            );
            assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
            pool.shutdown(false).unwrap();
            let pool = fx.open("local", None);
            assert_eq!(read(&pool, file), vec![0x52; CLUSTER_SIZE]);
            assert!(
                pool.resync_member_report(fx.members[1].clone())
                    .unwrap()
                    .complete
            );
            mirror_crash_copy(&fx, 1, addr, 0x52);
        }
    }

    #[test]
    fn mirror_crash_partial_usb_evidence_replays_with_returned_member() {
        for (point, has_redo) in [
            ("partial-evidence-before-redo", false),
            ("partial-evidence", true),
        ] {
            let (fx, file, addr) = mirror_crash_seed(3, 1);
            mirror_crash_run(&fx, point);
            let markers: Vec<_> = fx
                .members
                .iter()
                .map(|member| {
                    let block = SuperblockV6::read_member_root(&member.location.root).unwrap();
                    block_setting::<UsbEvidence>(&block, EVIDENCE_KEY)
                        .unwrap()
                        .unwrap_or_default()
                })
                .collect();
            assert_eq!(markers[0].active.unwrap().missing_member_id, 1);
            assert!(markers[1..].iter().all(|marker| marker.active.is_none()));
            let db = mirror_crash_db(&fx);
            assert!(meta_db::degraded_evidence(&db).unwrap().1.is_none());
            assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
            assert_eq!(
                fs::metadata(mirror_crash_journal(&fx)).unwrap().len() > 0,
                has_redo
            );
            let pool = fx.open("local", None);
            let expected = if has_redo { 0x52 } else { 0x51 };
            let dirty: Vec<_> = has_redo
                .then_some((addr.slab, addr.row))
                .into_iter()
                .collect();
            assert_eq!(meta_db::write_intents(&db, 1).unwrap(), dirty);
            assert_eq!(
                meta_db::degraded_evidence(&db).unwrap().1,
                markers[0].active
            );
            assert_eq!(read(&pool, file), vec![expected; CLUSTER_SIZE]);
            mirror_crash_copy(&fx, 1, addr, 0x51);
            assert!(
                pool.resync_member_report(fx.members[1].clone())
                    .unwrap()
                    .complete
            );
            mirror_crash_copy(&fx, 1, addr, expected);
            assert_eq!(fs::metadata(mirror_crash_journal(&fx)).unwrap().len(), 0);
        }
    }

    #[test]
    fn mirror_crash_last_bitmap_precedes_member_generation() {
        let (fx, file, addr) = mirror_crash_seed(2, 1);
        let degraded = fx.open("local", Some(1));
        mirror_crash_overwrite(&degraded, addr).unwrap();
        degraded.shutdown(false).unwrap();
        let block = || SuperblockV6::read_member_root(&fx.members[1].location.root).unwrap();
        let before = block().member_gen;
        let db = mirror_crash_db(&fx);
        assert_eq!(
            meta_db::write_intents(&db, 1).unwrap(),
            [(addr.slab, addr.row)]
        );
        mirror_crash_run(&fx, "last-bitmap");
        assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
        assert!(meta_db::degraded_evidence(&db).unwrap().1.is_some());
        assert_eq!(block().member_gen, before);
        mirror_crash_copy(&fx, 1, addr, 0x52);
        let pool = fx.open("local", None);
        let report = pool.resync_member_report(fx.members[1].clone()).unwrap();
        assert!(report.complete, "{report:?}");
        assert_eq!(report.completed_rows, 0);
        assert!(block().member_gen > before);
        assert_eq!(block().member_gen, block().pool_gen);
        assert!(meta_db::degraded_evidence(&db).unwrap().1.is_none());
        assert_eq!(read(&pool, file), vec![0x52; CLUSTER_SIZE]);
    }

    #[test]
    fn mirror_crash_partial_replacement_requires_the_same_device() {
        let fx = Fixture::with_member_count(2);
        let pool = fx.init();
        let mut files = Vec::new();
        for index in 0..=super::super::STRIPE_CLUSTERS {
            let file = make(&pool, &format!("replacement-{index}"));
            pool.write_at(file, 0, &vec![0x75; CLUSTER_SIZE]).unwrap();
            files.push(file);
        }
        pool.flush_all().unwrap();
        let first = address(&pool, files[0], 0);
        let last = address(&pool, *files.last().unwrap(), 0);
        assert_ne!(first.row, last.row);
        pool.shutdown(false).unwrap();
        let replacement = mirror_crash_replacement(fx.dir.path(), "replacement");
        let wrong = mirror_crash_replacement(fx.dir.path(), "wrong");
        fs::create_dir(&replacement.location.root).unwrap();
        fs::create_dir(&wrong.location.root).unwrap();
        mirror_crash_run(&fx, "replacement-row");
        let db = mirror_crash_db(&fx);
        let pending = meta_db::pending_rebuilds(&db).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(
            meta_db::write_intents(&db, 1).unwrap(),
            [(last.slab, last.row)]
        );
        let block = SuperblockV6::read_member_root(&replacement.location.root).unwrap();
        assert_eq!(block.member_gen, 0);
        assert_eq!(
            block_setting::<[u8; 16]>(&block, REPLACEMENT_KEY).unwrap(),
            Some(pending[0].1)
        );
        assert!(mirror_crash_open(fx.dir.path(), fx.members.clone()).is_err());
        let members = vec![fx.members[0].clone(), replacement.clone()];
        let pool = mirror_crash_open(fx.dir.path(), members).unwrap();
        assert!(matches!(
            pool.rebuild_replaced_member_report(wrong.clone()),
            Err(PoolError::AlreadyExists)
        ));
        assert!(!wrong.location.root.join(SUPERBLOCK_FILE).exists());
        assert_eq!(meta_db::pending_rebuilds(&db).unwrap(), pending);
        let report = pool
            .rebuild_replaced_member_report(replacement.clone())
            .unwrap();
        assert!(report.complete, "{report:?}");
        assert_eq!(report.completed_rows, 1);
        assert!(meta_db::pending_rebuilds(&db).unwrap().is_empty());
        assert!(meta_db::write_intents(&db, 1).unwrap().is_empty());
        for addr in [first, last] {
            pool.with(|s| {
                assert_eq!(
                    s.checked_member_row(addr.slab, addr.row, 1, 1 << addr.slot)?,
                    vec![0x75; CLUSTER_SIZE]
                );
                Ok(())
            })
            .unwrap();
        }
    }

    #[test]
    fn mirror_crash_a32_dirty_cross_damage_keeps_unverifiable_row_pending() {
        let (fx, file, changed) = mirror_crash_seed(2, 2);
        let pool = fx.open("local", Some(1));
        let unchanged = address(&pool, file, 1);
        assert_eq!((changed.slab, changed.row), (unchanged.slab, unchanged.row));
        mirror_crash_overwrite(&pool, changed).unwrap();
        pool.shutdown(false).unwrap();
        corrupt(&fx, 1, changed);
        corrupt(&fx, 0, unchanged);
        let pool = fx.open("local", None);
        let db = mirror_crash_db(&fx);
        let before = meta_db::degraded_evidence(&db).unwrap();
        let dirty = [(changed.slab, changed.row)];
        assert_eq!(meta_db::write_intents(&db, 1).unwrap(), dirty);
        let report = pool.resync_member_report(fx.members[1].clone()).unwrap();
        assert!(!report.complete);
        assert_eq!(
            (
                report.failed_rows,
                report.completed_rows,
                report.remaining_dirty_rows
            ),
            (1, 0, 1)
        );
        assert_eq!(report.lost_ranges[0].file_id, file);
        assert_eq!(meta_db::write_intents(&db, 1).unwrap(), dirty);
        assert_eq!(meta_db::degraded_evidence(&db).unwrap(), before);
        pool.shutdown(false).unwrap();
        set_cluster_first_byte(&fx, 0, unchanged, 0x51);
        let pool = fx.open("local", None);
        let report = pool.resync_member_report(fx.members[1].clone()).unwrap();
        assert!(report.complete, "{report:?}");
        assert_eq!(report.completed_rows, 1);
        for id in 0..2 {
            mirror_crash_copy(&fx, id, changed, 0x52);
            mirror_crash_copy(&fx, id, unchanged, 0x51);
        }
    }

    #[test]
    fn mirror_snapshot_restores_same_generation_degraded_overwrite() {
        let fx = Fixture::with_member_count(2);
        let pool = fx.init();
        let file = make(&pool, "mirror");
        pool.write_at(file, 0, &vec![1; CLUSTER_SIZE]).unwrap();
        pool.shutdown_report(true, true).unwrap();
        let pool = fx.open("local", None);
        pool.with(|s| {
            s.roots.remove(&1);
            s.stale.insert(1);
            Ok(())
        })
        .unwrap();
        pool.write_at(file, 0, &vec![2; CLUSTER_SIZE]).unwrap();
        pool.drain_all().unwrap();
        pool.shutdown(false).unwrap();
        let restored = fx.open("restored", None);
        assert_eq!(restored.missing_members(), [1]);
        assert!(read(&restored, file).iter().all(|&byte| byte == 2));
        let report = restored.resync_members_report(fx.members.clone()).unwrap();
        assert!(report.complete, "{report:?}");
        assert_eq!(report.completed_rows, 1);
        assert!(restored.missing_members().is_empty());
        restored.shutdown(false).unwrap();
        let restored_again = fx.open("restored-again", None);
        assert!(read(&restored_again, file).iter().all(|&byte| byte == 2));
    }

    #[test]
    fn mirror_cross_damage_reads_in_read_only_mode_and_scrub_repairs_each_copy() {
        let fx = Fixture::with_member_count(2);
        let pool = fx.init();
        let file = make(&pool, "mirror");
        pool.write_at(file, 0, &vec![7; 2 * CLUSTER_SIZE]).unwrap();
        pool.drain_all().unwrap();
        let first = address(&pool, file, 0);
        let second = address(&pool, file, 1);
        pool.shutdown(false).unwrap();
        corrupt(&fx, 0, first);
        corrupt(&fx, 1, second);
        let readonly = V6Pool::open(
            fx.members.clone(),
            &fx.dir.path().join("local"),
            V6OpenOptions {
                read_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(read(&readonly, file).iter().all(|&byte| byte == 7));
        let check = readonly.scrub(true, &AtomicBool::new(false)).unwrap();
        assert_eq!(
            (
                check.mirror_checked,
                check.mirror_corrupt,
                check.mirror_repaired,
                check.mirror_unrecoverable
            ),
            (1, 1, 0, 0)
        );
        readonly.shutdown(false).unwrap();
        let writable = fx.open("local", None);
        let repair = writable.scrub(true, &AtomicBool::new(false)).unwrap();
        assert_eq!((repair.mirror_repaired, repair.parity_checked), (1, 0));
        assert_eq!(
            writable
                .scrub(false, &AtomicBool::new(false))
                .unwrap()
                .mirror_corrupt,
            0
        );
        corrupt(&fx, 0, first);
        corrupt(&fx, 1, first);
        writable.write_at(file, 0, &vec![9; CLUSTER_SIZE]).unwrap();
        writable.drain_all().unwrap();
        let data = read(&writable, file);
        assert!(data[..CLUSTER_SIZE].iter().all(|&byte| byte == 9));
        assert!(data[CLUSTER_SIZE..].iter().all(|&byte| byte == 7));
    }

    #[test]
    fn mirror_batch_publishes_dirty_only_after_definite_survivor_flush() {
        let fx = Fixture::with_member_count(2);
        let pool = fx.init();
        let file = make(&pool, "mirror");
        pool.write_at(file, 0, &vec![1; CLUSTER_SIZE]).unwrap();
        pool.drain_all().unwrap();
        let addr = address(&pool, file, 0);
        let _drain = pool.inner.lock_drain("test");
        pool.with(|s| {
            let slab = s.slab(addr.slab)?;
            let writes = super::super::degraded::prepare_mirror_writes(
                &slab,
                &[(addr.slot, vec![2; CLUSTER_SIZE])],
            )?;
            let mut rows = s.begin_drain_rows(
                vec![(
                    addr.slab,
                    addr.row,
                    RedoKind::Rmw,
                    writes.into(),
                    Publish::default(),
                )],
                0,
            )?;
            let record = rows[0].record.clone();
            let result = |flush_ok| BatchWriteResults {
                rows: [0, 1]
                    .into_iter()
                    .map(|member_id| RowWriteOutcome {
                        tx_seq: record.tx_seq,
                        slab_id: addr.slab,
                        stripe_idx: addr.row,
                        member_id,
                        write_ok: true,
                        flush_ok: member_id == 0 && flush_ok,
                    })
                    .collect(),
                errors: Vec::new(),
            };
            s.roots.remove(&1);
            s.stale.insert(1);
            assert!(s.finish_prepared_batch(&mut rows, result(false)).is_err());
            assert!(!s.row_member_dirty(&record, 1)?);
            s.io.enqueue_mirror_patch(
                addr.slab,
                addr.row,
                IoPriority::Meta,
                record
                    .member_writes
                    .iter()
                    .find(|write| write.member_id == 0)
                    .unwrap()
                    .clone(),
                true,
            )?
            .wait()?;
            s.finish_prepared_batch(&mut rows, result(true))?;
            s.publish_rows(&rows)?;
            assert!(s.row_member_dirty(&record, 1)?);
            assert_eq!(
                meta_db::degraded_evidence(s.db.connection())?
                    .1
                    .unwrap()
                    .missing_member_id,
                1
            );
            s.redo_in_flight = false;
            s.truncate_redo_if_idle()?;
            Ok(())
        })
        .unwrap();
        assert!(read(&pool, file).iter().all(|&byte| byte == 2));
    }

    #[test]
    fn mirror_replacement_reports_partial_progress_and_resumes_after_reopen() {
        let fx = Fixture::with_member_count(2);
        let pool = fx.init();
        let mut files = Vec::new();
        for index in 0..=super::super::STRIPE_CLUSTERS {
            let file = make(&pool, &format!("mirror-{index}"));
            pool.write_at(file, 0, &vec![7; CLUSTER_SIZE]).unwrap();
            files.push(file);
        }
        pool.flush_all().unwrap();
        let bad = address(&pool, files[0], 0);
        let good = address(&pool, *files.last().unwrap(), 0);
        assert_ne!(bad.row, good.row);
        pool.shutdown(false).unwrap();
        corrupt(&fx, 0, bad);
        let replacement = SlabMember {
            location: MemberRoot {
                root: fx.dir.path().join("replacement"),
                ..fx.members[1].location.clone()
            },
            hub_id: None,
        };
        fs::create_dir(&replacement.location.root).unwrap();
        let pool = fx.open("local", Some(1));
        attach_test_identities(&pool, std::slice::from_ref(&replacement));
        let partial = pool
            .rebuild_replaced_member_report(replacement.clone())
            .unwrap();
        assert_eq!(
            (
                partial.complete,
                partial.completed_rows,
                partial.failed_rows,
                partial.remaining_dirty_rows
            ),
            (false, 1, 1, 1)
        );
        assert_eq!(partial.lost_ranges[0].file_id, files[0]);
        pool.shutdown(false).unwrap();
        let mut original = OpenOptions::new()
            .write(true)
            .open(fx.bin(0, bad.slab))
            .unwrap();
        original
            .seek(SeekFrom::Start(
                u64::from(bad.row) * super::super::STRIPE_SIZE as u64
                    + u64::from(bad.slot) * CLUSTER,
            ))
            .unwrap();
        original.write_all(&[7]).unwrap();
        original.sync_all().unwrap();
        drop(original);
        let members = vec![fx.members[0].clone(), replacement.clone()];
        let pool = V6Pool::open_with_device_identities(
            members.clone(),
            &fx.dir.path().join("local"),
            V6OpenOptions::default(),
            test_identities(&members),
        )
        .unwrap();
        let resumed = pool.rebuild_replaced_member_report(replacement).unwrap();
        assert!(resumed.complete, "{resumed:?}");
        assert_eq!(resumed.completed_rows, 1);
        assert!(pool.missing_members().is_empty());
        assert!(pool.resync_members_report(fx.members.clone()).is_err());
        assert!(pool.missing_members().is_empty());
    }

    #[test]
    fn legacy_quota_applies_to_members_without_an_override() {
        let mut config: V6PoolConfig =
            serde_json::from_str(r#"{"member_quota_bytes":1024}"#).unwrap();
        assert!(config.member_quotas_bytes.is_empty());
        assert_eq!(config.member_quota(0), Some(1024));
        config.member_quotas_bytes.insert(0, 0);
        assert_eq!(config.member_quota(0), Some(0));
        assert_eq!(config.member_quota(1), Some(1024));
    }

    #[test]
    fn heterogeneous_member_quotas_survive_reopen_and_snapshot_restore() {
        let fx = Fixture::with_member_count(8);
        let quotas: BTreeMap<_, _> = [15, 15, 15, 30, 57, 57, 57, 57]
            .into_iter()
            .enumerate()
            .map(|(id, slabs)| (id as u32, slabs * SLAB_DISK_BYTES))
            .collect();
        let pool = V6Pool::init(
            fx.members.clone(),
            &fx.dir.path().join("local"),
            V6PoolConfig {
                member_quota_bytes: Some(4 * SLAB_DISK_BYTES),
                member_quotas_bytes: quotas.clone(),
                ..V6PoolConfig::default()
            },
        )
        .unwrap();

        attach_test_identities(&pool, &fx.members);
        let initial = pool.volume_space().unwrap();
        assert_eq!(initial.members.len(), quotas.len());
        for member in &initial.members {
            let quota = quotas[&member.member_id];
            assert_eq!(member.total_bytes, quota);
            assert_eq!(member.free_bytes, quota);
            assert_eq!(member.usable_total_bytes, quota);
            assert_eq!(member.usable_free_bytes, quota);
        }
        assert_eq!(
            initial.physical_usable_total_bytes,
            quotas.values().sum::<u64>()
        );
        assert_eq!(initial.effective_total_bytes, initial.effective_free_bytes);
        assert!(initial.effective_total_bytes > 0);
        assert!(initial.effective_total_bytes < initial.physical_usable_total_bytes);

        let file = make(&pool, "quota.bin");
        pool.write_at(file, 0, b"quota").unwrap();
        pool.drain_all().unwrap();
        let addr = address(&pool, file, 0);
        let slab = pool.with(|s| s.slab(addr.slab)).unwrap();
        assert_eq!(slab.kind, SlabKind::Small);
        assert_eq!(slab.members.len(), 2);
        let allocated = pool.volume_space().unwrap();
        for member in &allocated.members {
            let committed = u64::from(slab.members.contains(&member.member_id));
            let free = quotas[&member.member_id] - committed * SLAB_DISK_BYTES;
            assert_eq!(member.free_bytes, free);
            assert_eq!(member.usable_free_bytes, free);
        }
        pool.shutdown_report(true, true).unwrap();

        for member in &fx.members {
            let block = SuperblockV6::read_member_root(&member.location.root).unwrap();
            let config: V6PoolConfig = serde_json::from_str(&block.config_json).unwrap();
            assert_eq!(config.member_quotas_bytes, quotas);
        }
        for meta in ["local", "restored"] {
            let reopened = fx.open(meta, None);
            assert_eq!(reopened.volume_space().unwrap(), allocated);
            reopened.shutdown(true).unwrap();
        }
    }

    #[test]
    fn sequential_rows_bypass_stage_reuse_fifo_and_delete_full_slab() {
        let fx = Fixture::new();
        let pool = fx.init();
        let first = make(&pool, "file");
        let bytes = vec![0xa7; 3 * ROW];
        for (idx, chunk) in bytes.chunks(4096).enumerate() {
            pool.write_at(first, (idx * 4096) as u64, chunk).unwrap();
        }
        pool.flush_all().unwrap();
        pool.with(|s| {
            assert_eq!(s.stage.used_bytes()?, 0);
            assert_eq!(s.streams.ids(), Vec::<u64>::new());
            Ok(())
        })
        .unwrap();
        let trace = pool.io_flight_snapshot();
        assert!(!trace.events.iter().any(|e| e.op == "read"));
        assert_eq!(read(&pool, first), bytes);
        let addr = address(&pool, first, 0);
        assert_eq!(addr.row, 0);
        assert_eq!(
            address(&pool, first, (2 * ROW / CLUSTER_SIZE) as u64).row,
            2
        );
        for row in 3..SLAB_STRIPES {
            pool.write_at(first, (row * ROW) as u64, &bytes[..ROW])
                .unwrap();
        }
        assert_eq!(
            address(
                &pool,
                first,
                ((SLAB_STRIPES - 1) * ROW / CLUSTER_SIZE) as u64
            )
            .row,
            127
        );
        pool.flush_all().unwrap();
        pool.delete_path("file").unwrap();
        let second = make(&pool, "file2");
        pool.write_at(second, 0, &bytes[..ROW]).unwrap();
        let reused = address(&pool, second, 0);
        assert_eq!(reused.slab, addr.slab);
        assert_eq!(reused.row, 0);
        pool.write_at(second, ROW as u64, &bytes[..ROW]).unwrap();
        assert_eq!(address(&pool, second, (ROW / CLUSTER_SIZE) as u64).row, 1);
        pool.flush_all().unwrap();
        pool.delete_path("file2").unwrap();
        assert_eq!(pool.compact_slabs(30).unwrap(), 1);
        fx.assert_removed(addr.slab);
    }

    #[test]
    fn staged_partial_writes_repair_crc_before_updating_parity() {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "small");
        let mut expected = vec![0x12; CLUSTER_SIZE];
        pool.write_at(file, 0, &expected).unwrap();
        pool.drain_all().unwrap();
        let addr = address(&pool, file, 0);
        let member = pool
            .with(|s| {
                let slab = s.slab(addr.slab)?;
                Ok(super::super::degraded::data_member(
                    s.config.raid_mode,
                    &slab,
                    addr.row,
                    addr.slot as usize,
                ))
            })
            .unwrap();
        corrupt(&fx, member, addr);
        assert_eq!(read(&pool, file), expected);
        for i in [19, 77, 137] {
            expected[i..i + 3].copy_from_slice(&[3, 7, 9]);
            pool.write_at(file, i as u64, &[3, 7, 9]).unwrap();
        }
        assert_eq!(pool.with(|s| s.stage.used_bytes()).unwrap(), CLUSTER);
        assert_eq!(read(&pool, file), expected);
        pool.flush_all().unwrap();
        assert_parity(&pool, addr.slab, addr.row);
        assert_eq!(read(&pool, file), expected);
        let fault = pool.last_fault().unwrap();
        assert_eq!(fault.member_id, Some(member));
        assert!(fault.reason.contains("CRC32C mismatch"));
        assert!(fault.reason.contains(&format!("WUP{member}")));
        corrupt(&fx, member, addr);
        let report = pool.scrub(true, &AtomicBool::new(false)).unwrap();
        assert_eq!(report.repaired_rows, 1);
        assert_parity(&pool, addr.slab, addr.row);
    }

    fn leave_redo(pool: &V6Pool, file: u64, value: u8, partial: bool) -> Address {
        let addr = address(pool, file, 0);
        pool.with(|s| {
            let slab = s.slab(addr.slab)?;
            let (kind, writes) = s.prepare_row(
                &slab,
                addr.row,
                &[(addr.slot, vec![value; CLUSTER_SIZE])],
                false,
                RedoKind::Rmw,
            )?;
            let record = RedoRecord {
                kind,
                flags: 0,
                tx_seq: s.next_tx()?,
                pool_id: s.pool_id,
                pool_gen: s.generation,
                slab_id: addr.slab,
                stripe_idx: addr.row,
                member_writes: writes,
            };
            let publish = Publish {
                clear_stage: vec![(file, 0, 1)],
                ..Publish::default()
            };
            s.db.connection().execute(
                "INSERT INTO v6_pending_row VALUES (?1,?2)",
                params![record.tx_seq, serde_json::to_string(&publish)?],
            )?;
            s.redo.append_and_sync(&record)?;
            if partial {
                let write = record.member_writes[0].clone();
                let id = write.member_id;
                s.io.apply_redo(addr.slab, addr.row, IoPriority::Meta, write)?;
                s.io.flush_member(id)?;
            }
            s.pending = true;
            Ok(())
        })
        .unwrap();
        addr
    }

    #[test]
    fn power_loss_replays_before_usb_after_partial_and_with_a_member_missing() {
        for (partial, missing) in [(false, None), (true, None), (true, Some(1))] {
            let fx = Fixture::new();
            let pool = fx.init();
            let file = make(&pool, "redo");
            pool.write_at(file, 0, &vec![11; CLUSTER_SIZE]).unwrap();
            pool.drain_all().unwrap();
            let addr = leave_redo(&pool, file, 88, partial);
            drop(pool);
            let reopened = fx.open("local", missing);
            assert_eq!(read(&reopened, file), vec![88; CLUSTER_SIZE]);
            assert_eq!(
                fs::metadata(fx.dir.path().join("local").join(REDO_FILE))
                    .unwrap()
                    .len(),
                0
            );
            if missing.is_some() {
                assert_eq!(reopened.resync_members(fx.members.clone()).unwrap(), 1);
            }
            assert_parity(&reopened, addr.slab, addr.row);
            drop(reopened);
            let reopened = fx.open("local", None);
            assert_eq!(read(&reopened, file), vec![88; CLUSTER_SIZE]);
        }
    }

    #[test]
    fn committed_replay_intent_preserves_following_uncommitted_publish() {
        let fx = Fixture::with_member_count(2);
        let pool = fx.init();
        pool.override_cache(Some(CacheMode::WriteThrough), None, None)
            .unwrap();
        let patched = make(&pool, "patched");
        pool.write_at(patched, 0, &vec![11; CLUSTER_SIZE]).unwrap();
        pool.drain_all().unwrap();

        let batched = make(&pool, "batched");
        pool.write_at(batched, 0, &vec![34; super::super::STRIPE_SIZE])
            .unwrap();
        let batched_addr = address(&pool, batched, 0);
        pool.with(|s| {
            let seq = s.next_tx()?;
            s.stage
                .stage_write(patched, seq, &[(0, vec![88; CLUSTER_SIZE])])
        })
        .unwrap();
        let patched_addr = leave_redo(&pool, patched, 88, false);
        pool.with(|s| {
            let records = s.redo.replay_pending(s.pool_id, s.generation)?;
            assert_eq!(records.len(), 2);
            assert!(records[0].tx_seq < s.tx_seq);
            assert_eq!(records[1].tx_seq, s.tx_seq + 1);
            Ok(())
        })
        .unwrap();
        drop(pool);

        let missing = 1;
        let reopened = fx.open("local", Some(missing));
        reopened
            .with(|s| {
                // USB replay alone does not publish the uncommitted row's stage cleanup.
                assert!(s.stage.read_staged_cluster(patched, 0)?.is_none());
                assert!(meta_db::write_intents(s.db.connection(), missing)?
                    .contains(&(batched_addr.slab, batched_addr.row)));
                Ok(())
            })
            .unwrap();
        assert_eq!(read(&reopened, patched), vec![88; CLUSTER_SIZE]);
        assert_eq!(
            read(&reopened, batched),
            vec![34; super::super::STRIPE_SIZE]
        );
        assert_eq!(reopened.resync_members(fx.members.clone()).unwrap(), 2);
        assert_parity(&reopened, patched_addr.slab, patched_addr.row);
        assert_parity(&reopened, batched_addr.slab, batched_addr.row);
    }

    #[test]
    fn committed_replay_preserves_redo_when_missing_members_exceed_tolerance() {
        for (mode, missing) in [(RaidMode::Raid0, &[0][..]), (RaidMode::Raid5, &[0, 1][..])] {
            let fx = Fixture::new();
            let pool = fx.init_with_mode(mode);
            pool.override_cache(Some(CacheMode::WriteThrough), None, None)
                .unwrap();
            let width = fx.members.len() - usize::from(mode == RaidMode::Raid5);
            let file = make(&pool, "unflushed");
            let data = vec![41; width * super::super::STRIPE_SIZE];
            pool.write_at(file, 0, &data).unwrap();
            drop(pool);

            let meta = fx.dir.path().join("local");
            let redo = meta.join(REDO_FILE);
            let before = fs::read(&redo).unwrap();
            assert!(!before.is_empty());
            let survivors = fx
                .members
                .iter()
                .filter(|member| !missing.contains(&member.location.member_id))
                .cloned()
                .collect();
            let result = V6Pool::open(survivors, &meta, V6OpenOptions::default());
            assert!(
                matches!(result, Err(PoolError::MissingMembers { member_ids })
                if member_ids == missing)
            );
            assert_eq!(fs::read(redo).unwrap(), before);
            assert_eq!(read(&fx.open("local", None), file), data);
        }
    }

    #[test]
    fn degraded_overwrite_both_parity_positions_resync_and_lower_width() {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "old");
        let mut expected = vec![21; 2 * ROW];
        pool.write_at(file, 0, &expected).unwrap();
        pool.flush_all().unwrap();
        let a = address(&pool, file, 0);
        assert_eq!(a.row, 0);
        drop(pool);
        let degraded = fx.open("local", Some(0));
        assert_eq!(read(&degraded, file), expected);
        for (offset, byte) in [(0, 54), (ROW, 55)] {
            expected[offset..offset + CLUSTER_SIZE].fill(byte);
            degraded
                .write_at(
                    file,
                    offset as u64,
                    &expected[offset..offset + CLUSTER_SIZE],
                )
                .unwrap();
        }
        degraded.drain_all().unwrap();
        assert_eq!(
            degraded
                .with(|s| meta_db::write_intents(s.db.connection(), 0))
                .unwrap(),
            vec![(a.slab, 0), (a.slab, 1)]
        );
        assert_eq!(read(&degraded, file), expected);
        let new = make(&degraded, "new");
        degraded.write_at(new, 0, b"survivors").unwrap();
        degraded.drain_all().unwrap();
        let new_slab = address(&degraded, new, 0).slab;
        assert_eq!(
            degraded.with(|s| Ok(s.slab(new_slab)?.members)).unwrap(),
            vec![1, 2]
        );
        assert_eq!(degraded.resync_members(fx.members.clone()).unwrap(), 2);
        assert_eq!(read(&degraded, file), expected);
        assert_parity(&degraded, a.slab, 0);
        assert_parity(&degraded, a.slab, 1);
        assert_eq!(read(&degraded, new), b"survivors");
    }

    #[test]
    fn newer_pc_fences_old_redo_and_stage() {
        let fx = Fixture::new();
        let a = fx.init();
        let file = make(&a, "travels");
        a.write_at(file, 0, &vec![1; CLUSTER_SIZE]).unwrap();
        a.backup_metadata_snapshot().unwrap();
        a.write_at(file, 0, b"stale stage").unwrap();
        leave_redo(&a, file, 2, false);
        drop(a);
        let b = fx.open("other", None);
        let expected = vec![3; CLUSTER_SIZE];
        b.write_at(file, 0, &expected).unwrap();
        b.shutdown_report(true, true).unwrap();
        let a = fx.open("local", None);
        assert_eq!(read(&a, file), expected);
        assert_eq!(a.with(|s| s.stage.used_bytes()).unwrap(), 0);
        assert_eq!(
            fs::metadata(fx.dir.path().join("local").join(REDO_FILE))
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn replacement_rebuilds_released_physical_slots_and_reuses_them() {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "retained");
        let bytes = vec![9; 2 * CLUSTER_SIZE];
        pool.write_at(file, 0, &bytes).unwrap();
        pool.flush_all().unwrap();
        let slab = address(&pool, file, 0).slab;
        pool.zero_range(file, 0, 2 * CLUSTER).unwrap();
        drop(pool);

        let degraded = fx.open("local", Some(1));
        let root = fx.dir.path().join("replacement");
        fs::create_dir(&root).unwrap();
        let replacement = SlabMember {
            location: MemberRoot {
                member_id: 1,
                label: "WUP1-replacement".into(),
                root,
            },
            hub_id: None,
        };
        attach_test_identities(&degraded, std::slice::from_ref(&replacement));
        assert_eq!(degraded.rebuild_replaced_member(replacement).unwrap(), 1);
        assert_parity(&degraded, slab, 0);
        degraded.write_at(file, 0, &bytes).unwrap();
        degraded.drain_all().unwrap();
        assert_eq!(read(&degraded, file), bytes);
        assert_eq!(address(&degraded, file, 0).slab, slab);
        assert_parity(&degraded, slab, 1);
    }

    #[test]
    fn accepted_mirror_write_preserves_the_last_pair_against_large_slab_creation() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.with(|s| {
            s.config.member_quota_bytes = Some(SLAB_DISK_BYTES);
            Ok(())
        })
        .unwrap();
        let small = make(&pool, "accepted");
        let large = make(&pool, "sequential");
        let bytes = vec![0x37; CLUSTER_SIZE];
        let row = vec![0x52; ROW];
        thread::scope(|scope| {
            let (accepted, ready) = std::sync::mpsc::sync_channel(1);
            let pool = &pool;
            let mirror = &bytes;
            let writer = scope.spawn(move || {
                let result = pool.write_at(small, 0, mirror);
                accepted.send(()).unwrap();
                result
            });
            ready.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(writer.join().unwrap().unwrap(), CLUSTER_SIZE);
            assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, CLUSTER);
            assert_eq!(
                scope
                    .spawn(|| pool.write_at(large, 0, &row))
                    .join()
                    .unwrap()
                    .unwrap(),
                ROW
            );
        });
        pool.drain_all().unwrap();
        pool.with(|s| {
            assert_eq!(s.slab_cache.len(), 1);
            assert_eq!(s.slab_cache.values().next().unwrap().kind, SlabKind::Small);
            Ok(())
        })
        .unwrap();
        assert_eq!(read(&pool, small), bytes);
        assert_eq!(read(&pool, large), row);
    }

    #[test]
    fn compaction_yields_to_a_waiting_foreground_write_after_a_partial_batch() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.override_cache(Some(CacheMode::WriteBack), Some(0), None)
            .unwrap();
        let foreground = make(&pool, "foreground");
        pool.write_at(foreground, 0, &vec![0x35; CLUSTER_SIZE])
            .unwrap();
        pool.drain_all().unwrap();
        let destination = address(&pool, foreground, 0).slab;
        let slab_state = |state, value| {
            pool.with(|s| {
                s.commit(|tx| {
                    tx.execute(
                        "UPDATE slabs SET state=?1 WHERE slab_id=?2",
                        params![value, destination],
                    )?;
                    Ok(())
                })?;
                s.slab_cache.get_mut(&destination).unwrap().state = state;
                Ok(())
            })
            .unwrap()
        };
        slab_state(SlabState::Draining, 1);

        let moved = make(&pool, "moving");
        let bytes = vec![0x73; 10 * super::super::STRIPE_SIZE];
        pool.write_at(moved, 0, &bytes).unwrap();
        pool.drain_all().unwrap();
        let source = address(&pool, moved, 0).slab;
        assert_ne!(source, destination);
        slab_state(SlabState::Active, 0);
        assert_eq!(
            pool.with(|s| s.compact_small_batch(source, 30)).unwrap(),
            (0, true)
        );
        assert_eq!(address(&pool, moved, 0).slab, destination);
        assert_eq!(
            address(&pool, moved, 9 * super::super::STRIPE_CLUSTERS as u64).slab,
            source
        );

        pool.with(|s| {
            s.draining_files.insert(foreground);
            Ok(())
        })
        .unwrap();
        let patch = vec![0x46; CLUSTER_SIZE];
        thread::scope(|scope| {
            let writer = scope.spawn(|| pool.write_at(foreground, 0, &patch));
            let queued = wait_for_state(&pool, |_| {
                pool.inner.foreground_writes.load(Ordering::Acquire) > 0
            });
            let (done, completion) = std::sync::mpsc::channel();
            let pool = &pool;
            let compaction = scope.spawn(move || {
                done.send(pool.compact_slabs(30)).unwrap();
            });
            let early = completion.recv_timeout(Duration::from_millis(200));
            pool.with(|s| {
                s.draining_files.remove(&foreground);
                Ok(())
            })
            .unwrap();
            pool.inner.drain_done.notify_all();
            assert_eq!(writer.join().unwrap().unwrap(), CLUSTER_SIZE);
            assert!(queued, "foreground write did not reach the file gate");
            assert!(
                matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
                "compaction completed while a foreground write was queued: {early:?}"
            );
            assert_eq!(
                completion
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap()
                    .unwrap(),
                1
            );
            compaction.join().unwrap();
        });
        pool.drain_all().unwrap();
        fx.assert_removed(source);
        assert_eq!(read(&pool, moved), bytes);
        assert_eq!(read(&pool, foreground), patch);
    }

    #[test]
    fn compact_sparse_small_slabs_moves_live_files_and_recovers_physical_space() {
        let fx = Fixture::new();
        let pool = fx.init();
        let mut files = Vec::new();
        for i in 0..8 {
            if i == 4 {
                pool.flush_all().unwrap();
                pool.with(|s| {
                    s.commit(|tx| {
                        tx.execute("UPDATE slabs SET state=1", [])?;
                        Ok(())
                    })
                })
                .unwrap();
                pool.with(|s| {
                    for slab in s.slab_cache.values_mut() {
                        slab.state = SlabState::Draining;
                    }
                    Ok(())
                })
                .unwrap();
            }
            let file = make(&pool, &format!("f{i}"));
            pool.write_at(file, 0, &vec![i as u8 + 1; CLUSTER_SIZE])
                .unwrap();
            files.push(file);
        }
        pool.flush_all().unwrap();
        let old = address(&pool, files[0], 0).slab;
        let new = address(&pool, files[4], 0).slab;
        assert_ne!(old, new);
        pool.with(|s| {
            s.commit(|tx| {
                tx.execute("UPDATE slabs SET state=0", [])?;
                Ok(())
            })?;
            s.slab_cache.get_mut(&old).unwrap().state = SlabState::Active;
            Ok(())
        })
        .unwrap();
        for i in [1, 2, 3, 5, 6, 7] {
            pool.delete_path(&format!("f{i}")).unwrap();
        }
        let before = pool.volume_space().unwrap();
        assert_eq!(pool.compact_slabs(30).unwrap(), 1);
        fx.assert_removed(new);
        assert_eq!(address(&pool, files[4], 0).slab, old);
        assert_eq!(read(&pool, files[4]), vec![5; CLUSTER_SIZE]);
        assert_eq!(read(&pool, files[0]), vec![1; CLUSTER_SIZE]);
        let after = pool.volume_space().unwrap();
        assert!(after.physical_usable_free_bytes > before.physical_usable_free_bytes);
    }

    #[test]
    fn rebuild_snapshot_reports_loss_beyond_raid5_tolerance() {
        let fx = Fixture::with_member_count(4);
        let pool = fx.init();
        // Keep two snapshot carriers with no data quota so losing both
        // members of the single eligible mirror pair can be replayed.
        pool.with(|s| {
            s.config.member_quotas_bytes.extend([(2, 0), (3, 0)]);
            Ok(())
        })
        .unwrap();
        pool.create_dir("Docs", 0).unwrap();
        let full = make(&pool, "Docs/full");
        let partial = make(&pool, "partial");
        make(&pool, "empty");
        pool.write_at(full, 0, b"full loss").unwrap();
        pool.write_at(partial, CLUSTER, b"tail").unwrap();
        pool.shutdown_report(true, true).unwrap();

        let rebuild = |missing: &[u32]| {
            let roots = fx
                .members
                .iter()
                .filter(|m| !missing.contains(&m.location.member_id))
                .map(|m| m.location.root.clone())
                .collect::<Vec<_>>();
            crate::rebuild_meta_with_options(
                &roots,
                &fx.dir.path().join("rebuild"),
                crate::RebuildOptions {
                    force: false,
                    dry_run: true,
                },
            )
            .unwrap()
        };
        let degraded = rebuild(&[1]);
        assert_eq!(degraded.missing_members, [1]);
        assert_eq!(degraded.recovered_files, 3);
        assert_eq!(degraded.lost_bytes, 0);
        assert_eq!(degraded.unrecoverable_files, 0);
        assert!(degraded.unprotected_stripes > 0);
        assert_eq!(degraded.unprotected_stripes, degraded.recovered_stripes);

        let damaged = rebuild(&[0, 1]);
        assert_eq!(damaged.missing_members, [0, 1]);
        assert_eq!(damaged.recovered_files, 1);
        assert_eq!(damaged.partial_files, 1);
        assert_eq!(damaged.unrecoverable_files, 1);
        assert_eq!(damaged.unprotected_stripes, 0);
        assert_eq!(damaged.lost_bytes, 13);
        assert_eq!(
            damaged.lost_ranges,
            [
                crate::LostRange {
                    file_id: full,
                    path: "Docs/full".into(),
                    offset: 0,
                    len: 9,
                    kind: crate::LostRangeKind::Missing,
                },
                crate::LostRange {
                    file_id: partial,
                    path: "partial".into(),
                    offset: CLUSTER,
                    len: 4,
                    kind: crate::LostRangeKind::Missing,
                },
            ]
        );
        assert!(damaged
            .warnings
            .iter()
            .any(|warning| { warning == "missing member count exceeds RAID fault tolerance" }));
    }

    #[test]
    fn idle_snapshot_follows_the_runtime_setting() {
        let fx = Fixture::new();
        let pool = fx.init();
        let snapshot_generation = |s: &State| s.blocks[&0].meta_snapshot_gen;
        let initial = pool.with(|s| Ok(snapshot_generation(s))).unwrap();
        let idle_maintenance = || {
            pool.with(|s| {
                let now = Instant::now();
                s.last_activity = now - DRAIN_IDLE;
                s.backup_at = now - BACKUP_INTERVAL;
                s.background_maintenance()?;
                Ok(snapshot_generation(s))
            })
            .unwrap()
        };

        pool.create_file("first", 0).unwrap();
        assert_eq!(idle_maintenance(), initial);

        pool.set_auto_backup_snapshot(true).unwrap();
        let backed_up = idle_maintenance();
        assert!(backed_up > initial);
        assert_eq!(idle_maintenance(), backed_up);

        pool.set_auto_backup_snapshot(false).unwrap();
        pool.create_file("second", 0).unwrap();
        assert_eq!(idle_maintenance(), backed_up);
    }

    #[test]
    fn safe_removal_metadata_snapshot_restores_all_file_hashes() {
        let fx = Fixture::new();
        let pool = fx.init();
        pool.create_dir("Docs", 0).unwrap();
        let a = make(&pool, "Docs/alpha");
        let b = make(&pool, "beta");
        let c = make(&pool, "Docs/sparse");
        pool.write_at(a, 0, b"small").unwrap();
        pool.write_at(b, 0, &vec![204; ROW + 19]).unwrap();
        pool.set_file_size(c, 12345).unwrap();
        let wanted: Vec<_> = [a, b, c]
            .iter()
            .map(|&id| Sha256::digest(read(&pool, id)))
            .collect();
        pool.shutdown_report(true, true).unwrap();
        let clean = fx.open("empty", None);
        assert_eq!(clean.stat_path("docs/ALPHA").unwrap().id, a);
        for (id, hash) in [a, b, c].into_iter().zip(wanted) {
            assert_eq!(Sha256::digest(read(&clean, id)), hash);
        }
    }

    #[test]
    fn zero_range_releases_logical_slots_keeps_parity_and_deletes_only_empty_slab() {
        let fx = Fixture::new();
        let pool = fx.init();
        let file = make(&pool, "sparse");
        pool.write_at(file, 0, &vec![0; CLUSTER_SIZE]).unwrap();
        pool.drain_all().unwrap();
        assert_eq!(read(&pool, file), vec![0; CLUSTER_SIZE]);
        assert!(pool
            .with(|s| Ok(s.locate(file, 0)?.is_none() && s.slabs()?.is_empty()))
            .unwrap());

        let original = vec![7; 3 * CLUSTER_SIZE];
        pool.write_at(file, 0, &original).unwrap();
        pool.drain_all().unwrap();
        let addr = address(&pool, file, 0);
        let before = pool.volume_space().unwrap();
        pool.zero_range(file, 19, 2 * CLUSTER + 11).unwrap();
        let mut expected = original;
        expected[19..2 * CLUSTER_SIZE + 11].fill(0);
        assert_eq!(read(&pool, file), expected);
        assert!(pool.with(|s| Ok(s.locate(file, 1)?.is_none())).unwrap());
        let mask = pool
            .with(|s| meta_db::stripe_mask(s.db.connection(), addr.slab, addr.row))
            .unwrap()
            .unwrap();
        assert_eq!(mask.count_ones(), 2);
        assert!(pool.volume_space().unwrap().effective_free_bytes > before.effective_free_bytes);
        pool.flush_all().unwrap();
        assert!(fx.bin(0, addr.slab).exists());
        drop(pool);

        let degraded = fx.open("local", Some(1));
        assert_eq!(read(&degraded, file), expected);
        degraded.resync_members(fx.members.clone()).unwrap();
        assert_parity(&degraded, addr.slab, addr.row);
        let reuse = make(&degraded, "reuse");
        degraded.write_at(reuse, 0, &vec![8; CLUSTER_SIZE]).unwrap();
        degraded.drain_all().unwrap();
        let occupied = address(&degraded, reuse, 0);
        assert_eq!(
            (occupied.slab, occupied.row, occupied.slot),
            (addr.slab, addr.row, addr.slot + 1)
        );
        assert_parity(&degraded, addr.slab, addr.row);
        degraded.delete_path("reuse").unwrap();
        degraded.zero_range(file, 0, 3 * CLUSTER).unwrap();
        assert_eq!(read(&degraded, file), vec![0; 3 * CLUSTER_SIZE]);
        assert_eq!(degraded.compact_slabs(30).unwrap(), 1);
        fx.assert_removed(addr.slab);
    }

    // 계약: s-{hex}.bin/.crc 파일명만 슬랩 ID로 파싱한다.
    // 이유: 스냅샷 복원 후 디스크의 기존 슬랩 파일을 건너뛰기 위한 max_existing_slab_id 기준.
    // 근거: 2026-12-20 WUP5 slab 3 재사용 및 CRC32C 불일치 장애 분석.
    #[test]
    fn parse_slab_file_id_accepts_only_valid_hex_names() {
        assert_eq!(super::super::parse_slab_file_id("s-0001.bin"), Some(1));
        assert_eq!(super::super::parse_slab_file_id("s-000a.crc"), Some(0x0a));
        assert_eq!(super::super::parse_slab_file_id("s-1a2b.bin"), Some(0x1a2b));
        assert_eq!(super::super::parse_slab_file_id("s-.bin"), None);
        assert_eq!(super::super::parse_slab_file_id("s-000g.bin"), None);
        assert_eq!(super::super::parse_slab_file_id("s-0001.tmp"), None);
        assert_eq!(super::super::parse_slab_file_id("other.bin"), None);
    }

    // 계약: 디스크 data/에 기존 슬랩 파일(s-0001/s-0003)이 남아 있고 DB의 next_slab_id가 1일 때,
    //       재오픈 시 next_slab_id를 max_existing_slab_id + 1 이상으로 끌어올려 기존 파일을 보존한다.
    // 이유: 과거 스냅샷 복원 직후 FreshZero가 기존 슬랩을 덮어써 CRC32C mismatch 및 데이터 손상을 일으키는 문제 방지.
    // 근거: 2026-12-20 WUP5(m4) slab 3, row 4/40 조사 결과.
    #[test]
    fn reopen_advances_next_slab_id_past_existing_slab_files() {
        let fx = Fixture::new();
        let pool = fx.init();
        drop(pool);

        // Simulate leftover s-0001 and s-0003 files with non-zero bytes on member 0.
        let data0 = fx.members[0]
            .location
            .root
            .join(super::super::DATA_DIR_NAME);
        fs::create_dir_all(&data0).unwrap();
        let sentinel_bin = vec![0xA5u8; 64];
        let sentinel_crc = vec![0x5Au8; 16];
        fs::write(data0.join(slab_bin_name(1)), &sentinel_bin).unwrap();
        fs::write(data0.join(slab_crc_name(1)), &sentinel_crc).unwrap();
        fs::write(data0.join(slab_bin_name(3)), &sentinel_bin).unwrap();
        fs::write(data0.join(slab_crc_name(3)), &sentinel_crc).unwrap();

        let reopened = fx.open("local", None);
        let next_id: u32 = reopened
            .with(|s| {
                Ok(s.db.connection().query_row(
                    "SELECT next_slab_id FROM pool_state WHERE id=1",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert!(next_id >= 4, "expected next_slab_id >= 4, got {next_id}");

        let f = make(&reopened, "after_rollback");
        reopened.write_at(f, 0, &vec![3u8; CLUSTER_SIZE]).unwrap();
        reopened.flush_all().unwrap();
        let addr = address(&reopened, f, 0);
        assert!(addr.slab >= 4, "reused existing slab id {}", addr.slab);
        assert_eq!(
            fs::read(data0.join(slab_bin_name(1))).unwrap(),
            sentinel_bin
        );
        assert_eq!(
            fs::read(data0.join(slab_crc_name(1))).unwrap(),
            sentinel_crc
        );
        assert_eq!(
            fs::read(data0.join(slab_bin_name(3))).unwrap(),
            sentinel_bin
        );
        assert_eq!(
            fs::read(data0.join(slab_crc_name(3))).unwrap(),
            sentinel_crc
        );
    }

    // 계약: (1) ensure_slab_members(create_new=true)는 기존 파일을 AlreadyExists로 거부하고 내용을 보존한다.
    //       (2) ensure_slab_members(create_new=false)는 크기가 맞는 기존 파일을 계속 열어 중단된 생성 복구를 허용한다.
    //       (3) create_slab 사전 충돌 검사 실패 시 DB slabs 테이블에 state=2(Creating) 행을 남기지 않는다.
    // 이유: 재오픈 시 state=2 행이 남아 기존 파일을 활성화하는 회귀 구멍을 완전히 차단.
    // 근거: 2026-12-20 WUP5 CRC32C 수정 설계 검토(zjpw).
    #[test]
    fn ensure_slab_rejects_existing_on_create_new_and_leaves_no_creating_row() {
        let fx = Fixture::new();
        let pool = fx.init();

        // Create valid-sized existing files for slab 9 on member 0 with a non-zero marker.
        let data0 = fx.members[0]
            .location
            .root
            .join(super::super::DATA_DIR_NAME);
        fs::create_dir_all(&data0).unwrap();
        let bin9 = data0.join(slab_bin_name(9));
        let crc9 = data0.join(slab_crc_name(9));
        {
            let mut f = fs::File::create(&bin9).unwrap();
            f.set_len(crate::v6::SLAB_BYTES).unwrap();
            use std::io::Write;
            f.write_all(&[0xCC; 16]).unwrap();
        }
        {
            let mut f = fs::File::create(&crc9).unwrap();
            f.set_len(crate::v6::SLAB_CRC_BYTES).unwrap();
            use std::io::Write;
            f.write_all(&[0xDD; 8]).unwrap();
        }

        // (1) create_new=true must fail with AlreadyExists.
        let err = pool
            .with(|s| {
                let res = s.io.ensure_slab_members([0u32], 9, true);
                Ok(res.into_iter().next().unwrap())
            })
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(err, PoolError::MemberIo { ref source, .. } if source.kind() == io::ErrorKind::AlreadyExists),
            "unexpected error: {err:?}"
        );
        // Verify sentinel bytes intact.
        {
            use std::io::Read;
            let mut buf = [0u8; 16];
            fs::File::open(&bin9).unwrap().read_exact(&mut buf).unwrap();
            assert_eq!(buf, [0xCC; 16]);
        }

        // (2) create_new=false continues to open existing valid-sized files.
        pool.with(|s| {
            let res = s.io.ensure_slab_members([0u32], 9, false);
            for item in res {
                item?;
            }
            Ok(())
        })
        .unwrap();

        // (3) ensure_slab_id_unused rejects slab 9 before any DB insert, leaving no state=2 row.
        let precheck_err = pool
            .with(|s| {
                let slab = Slab {
                    slab_id: 9,
                    kind: SlabKind::Large,
                    members: vec![0, 1, 2],
                    state: SlabState::Draining,
                };
                s.ensure_slab_id_unused(&slab)
            })
            .unwrap_err();
        assert!(
            matches!(precheck_err, PoolError::MemberIo { member_id: 0, .. })
                && precheck_err
                    .to_string()
                    .contains("slab file already exists"),
            "unexpected precheck error: {precheck_err:?}"
        );
        let creating_rows: u32 = pool
            .with(|s| {
                Ok(s.db.connection().query_row(
                    "SELECT COUNT(*) FROM slabs WHERE slab_id=9 AND state=2",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(creating_rows, 0);
    }
}
