//! Per-member blocking I/O workers and shard storage.

use std::collections::{btree_map::Entry, BTreeMap, BTreeSet, HashSet, VecDeque};
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc, Arc, Condvar, Mutex, Weak,
};
use std::thread::{self, JoinHandle};

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lru::LruCache;

use crate::device_id::{data_directory_identity, DataDirectoryIdentity};
use crate::pool::{read_manifest, MANIFEST_NAME};
use crate::config::{
    default_retry_delays, DEFAULT_MEMBER_IO_TIMEOUT_MS, DEFAULT_USB_SPEED_COOL_DELAY_MS, DEFAULT_USB_SPEED_FULL_GRACE_MS,
    DEFAULT_USB_SPEED_LIMIT_PERCENT, DEFAULT_USB_SPEED_RAMP_MS,
};

use crate::error::member_io;
use crate::layout::{DiskReadOp, DiskWriteOp};
use crate::meta::remove_if_present;
use crate::pack::pack_path;
use crate::stats::{DiskStats, PoolStats, PoolStatsSnapshot};
use crate::{MemberState, PoolError, Result};

pub trait DiskBackend: Send + Sync {
    fn execute_reads(&self, file_id: u64, ops: &[DiskReadOp], buf: &mut [u8]) -> Result<()>;
    fn execute_writes(&self, file_id: u64, ops: &[DiskWriteOp], buf: &[u8]) -> Result<()>;
    fn truncate_shards(&self, file_id: u64, sizes: &[u64]) -> Result<()>;
    fn delete_shards(&self, file_id: u64) -> Result<()>;
    fn flush_file(&self, file_id: u64) -> Result<()>;
    fn flush_all(&self) -> Result<()>;
    fn shutdown(&self) -> Result<()>;
}

/// The first error that caused an open pool to become faulted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolFaultInfo {
    pub member_id: Option<u32>,
    pub reason: String,
}

impl PoolFaultInfo {
    pub(crate) fn from_error(error: &PoolError) -> Self {
        let (member_id, reason) = match error {
            PoolError::NotCommitted(source) => return Self::from_error(source),
            PoolError::OutcomeUnknown { tx_id, source } => {
                let fault = Self::from_error(source);
                (
                    fault.member_id,
                    format!(
                        "USB completion outcome is unknown for transaction {tx_id}: {}",
                        fault.reason
                    ),
                )
            }
            PoolError::MemberDisconnected { member_index, source } => {
                (Some(*member_index as u32), source.to_string())
            }
            PoolError::Io(source) => source
                .get_ref()
                .and_then(|source| source.downcast_ref::<MemberIoError>())
                .map_or_else(
                    || (None, source.to_string()),
                    |context| (Some(context.id as u32), context.source.to_string()),
                ),
            _ => (None, error.to_string()),
        };
        Self { member_id, reason }
    }
}

const HANDLE_CACHE_SIZE: NonZeroUsize = NonZeroUsize::new(64).unwrap();
pub const DEFAULT_MAX_CONSECUTIVE_REALTIME: usize = 4;
pub const DEFAULT_MAX_BACKGROUND_WAIT: Duration = Duration::from_millis(25);
pub const UNPOWERED_HUB_MAX_CONCURRENT_WRITES: usize = 2;
pub const DEFAULT_IO_FLIGHT_CAPACITY: usize = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoTracePhase {
    Enqueue,
    HubWaitStart,
    HubWaitDone,
    Start,
    Done,
    Retry,
    Error,
    Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IoTraceEvent {
    pub seq: u64,
    pub unix_ms: u64,
    pub member_id: usize,
    pub hub_id: Option<u32>,
    pub phase: IoTracePhase,
    pub priority: &'static str,
    pub op: &'static str,
    pub file_id: Option<u64>,
    pub offset: Option<u64>,
    pub bytes: usize,
    pub op_count: usize,
    pub sync: bool,
    pub pending_ops: usize,
    pub queue_wait_ms: u64,
    pub hub_wait_ms: u64,
    pub throttle_ms: u64,
    pub io_ms: u64,
    pub active_members_mask: u64,
    pub hub_active_members_mask: u64,
    pub detail: Option<String>,
}

impl IoTraceEvent {
    pub(crate) fn new(member_id: usize, hub_id: Option<u32>) -> Self {
        Self {
            seq: 0,
            unix_ms: 0,
            member_id,
            hub_id,
            phase: IoTracePhase::Enqueue,
            priority: "bg",
            op: "other",
            file_id: None,
            offset: None,
            bytes: 0,
            op_count: 0,
            sync: false,
            pending_ops: 0,
            queue_wait_ms: 0,
            hub_wait_ms: 0,
            throttle_ms: 0,
            io_ms: 0,
            active_members_mask: 0,
            hub_active_members_mask: 0,
            detail: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InFlightIoSnapshot {
    pub member_id: usize,
    pub hub_id: Option<u32>,
    pub priority: &'static str,
    pub op: &'static str,
    pub file_id: Option<u64>,
    pub offset: Option<u64>,
    pub bytes: usize,
    pub op_count: usize,
    pub sync: bool,
    pub started_unix_ms: u64,
    pub elapsed_ms: u64,
    pub queue_wait_ms: u64,
    pub hub_wait_ms: u64,
    pub throttle_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IoFlightSnapshot {
    pub captured_unix_ms: u64,
    pub fault_reason: Option<String>,
    pub in_flight: Vec<InFlightIoSnapshot>,
    pub events: Vec<IoTraceEvent>,
    pub member_labels: BTreeMap<u32, String>,
}

#[derive(Default)]
struct IoMemberSummary {
    completed: usize,
    completed_jobs: usize,
    errors: usize,
    timeouts: usize,
    io_total_ms: u128,
    io_max_ms: u64,
    hub_max_ms: u64,
    queue_max_ms: u64,
    read_bytes: u128,
    write_bytes: u128,
}

impl IoFlightSnapshot {
    pub fn format_text(&self) -> String {
        let mut output = String::new();
        let _ = writeln!(
            output,
            "capture_unix_ms={} (UTC) fault={:?} events={}",
            self.captured_unix_ms,
            self.fault_reason,
            self.events.len()
        );
        if !self.member_labels.is_empty() {
            output.push_str("\n[MEMBER LABELS]\n");
            for (id, label) in &self.member_labels {
                let _ = writeln!(output, "member={id} label={label:?}");
            }
        }
        output.push_str("\n[IN-FLIGHT AT FAULT]\n");
        for io in &self.in_flight {
            let _ = writeln!(output,
                "member={} hub={:?} priority={} op={} file_id={:?} offset={:?} bytes={} op_count={} sync={} started_unix_ms={} elapsed_ms={} q_ms={} hub_ms={} thr_ms={}",
                io.member_id, io.hub_id, io.priority, io.op, io.file_id, io.offset, io.bytes,
                io.op_count, io.sync, io.started_unix_ms, io.elapsed_ms, io.queue_wait_ms,
                io.hub_wait_ms, io.throttle_ms);
        }
        if self.in_flight.is_empty() {
            output.push_str("(none)\n");
        }

        let mut summaries = BTreeMap::<usize, IoMemberSummary>::new();
        for event in &self.events {
            let summary = summaries.entry(event.member_id).or_default();
            summary.io_max_ms = summary.io_max_ms.max(event.io_ms);
            summary.hub_max_ms = summary.hub_max_ms.max(event.hub_wait_ms);
            summary.queue_max_ms = summary.queue_max_ms.max(event.queue_wait_ms);
            match event.phase {
                IoTracePhase::Done => {
                    summary.completed += event.op_count;
                    summary.completed_jobs += 1;
                    summary.io_total_ms += u128::from(event.io_ms);
                    match event.op {
                        "read" | "pack_read" | "parity_read" => {
                            summary.read_bytes += event.bytes as u128
                        }
                        "write"
                        | "pack_write"
                        | "parity_append"
                        | "parity_append_batch"
                        | "parity_compact"
                        | "v5_data"
                        | "v5_log"
                        | "v5_parity" => {
                            summary.write_bytes += event.bytes as u128;
                        }
                        "compact" => {
                            summary.read_bytes += event.bytes as u128;
                            summary.write_bytes += event.bytes as u128;
                        }
                        _ => {}
                    }
                }
                IoTracePhase::Error => summary.errors += 1,
                IoTracePhase::Timeout => summary.timeouts += 1,
                _ => {}
            }
        }
        output.push_str("\n[MEMBER SUMMARY]\n");
        for (id, summary) in summaries {
            let _ = writeln!(output,
                "member={id} completed_ops={} errors={} timeouts={} avg_io_ms={} max_io_ms={} max_hub_wait_ms={} max_queue_wait_ms={} read_bytes={} write_bytes={}",
                summary.completed, summary.errors, summary.timeouts,
                summary.io_total_ms / summary.completed_jobs.max(1) as u128, summary.io_max_ms,
                summary.hub_max_ms, summary.queue_max_ms, summary.read_bytes, summary.write_bytes);
        }

        output.push_str("\n[RECENT EVENTS]\n");
        for event in &self.events {
            let _ = write!(output,
                "seq={} unix_ms={} member={} hub={:?} phase={:?} priority={} op={} file_id={:?} offset={:?} bytes={} op_count={} sync={} pending={} q_ms={} hub_ms={} thr_ms={} io_ms={} active=",
                event.seq, event.unix_ms, event.member_id, event.hub_id, event.phase, event.priority,
                event.op, event.file_id, event.offset, event.bytes, event.op_count, event.sync,
                event.pending_ops, event.queue_wait_ms, event.hub_wait_ms, event.throttle_ms, event.io_ms);
            format_member_mask(&mut output, event.active_members_mask);
            output.push_str(" hub_active=");
            format_member_mask(&mut output, event.hub_active_members_mask);
            let _ = writeln!(output, " detail={:?}", event.detail);
        }
        output
    }
}

fn format_member_mask(output: &mut String, mut mask: u64) {
    output.push('[');
    while mask != 0 {
        let _ = write!(output, "m{}", mask.trailing_zeros());
        mask &= mask - 1;
        if mask != 0 {
            output.push(',');
        }
    }
    output.push(']');
}

fn milliseconds(duration: Duration) -> u64 {
    duration.as_millis().min(u64::MAX.into()) as u64
}

fn unix_ms() -> u64 {
    milliseconds(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

struct InFlightIo {
    event: IoTraceEvent,
    started_at: Instant,
}

impl InFlightIo {
    fn snapshot(&self, now: Instant) -> InFlightIoSnapshot {
        let event = &self.event;
        InFlightIoSnapshot {
            member_id: event.member_id,
            hub_id: event.hub_id,
            priority: event.priority,
            op: event.op,
            file_id: event.file_id,
            offset: event.offset,
            bytes: event.bytes,
            op_count: event.op_count,
            sync: event.sync,
            started_unix_ms: event.unix_ms,
            elapsed_ms: milliseconds(now.saturating_duration_since(self.started_at)),
            queue_wait_ms: event.queue_wait_ms,
            hub_wait_ms: event.hub_wait_ms,
            throttle_ms: event.throttle_ms,
        }
    }
}

pub(crate) struct IoFlightRecorder {
    capacity: usize,
    state: Mutex<IoFlightState>,
}

// The ring stores an index into this sorted list and compact optional fields.
// Public snapshots reconstruct the full field types.
const TRACE_OPS: &[&str] = &[
    "compact",
    "delete",
    "delete_batch",
    "flush",
    "flush_all",
    "other",
    "pack_delete",
    "pack_read",
    "pack_scan",
    "pack_write",
    "parity_append",
    "parity_append_batch",
    "parity_compact",
    "parity_delete",
    "parity_len",
    "parity_read",
    "read",
    "truncate",
    "v5_data",
    "v5_log",
    "v5_member_check",
    "v5_parity",
    "v5_read",
    "v5_reclaim",
    "write",
];

struct StoredIoTraceEvent {
    seq: u64,
    unix_ms: u64,
    member_id: usize,
    hub_id: Option<u32>,
    phase: IoTracePhase,
    file_id: u64,
    offset: u64,
    bytes: usize,
    op_count: usize,
    sync: bool,
    pending_ops: usize,
    queue_wait_ms: u64,
    hub_wait_ms: u64,
    throttle_ms: u64,
    io_ms: u64,
    active_members_mask: u64,
    hub_active_members_mask: u64,
    detail: Option<Box<str>>,
    op: u8,
    realtime: bool,
    has_file_id: bool,
    has_offset: bool,
}

impl From<IoTraceEvent> for StoredIoTraceEvent {
    fn from(event: IoTraceEvent) -> Self {
        Self {
            seq: event.seq,
            unix_ms: event.unix_ms,
            member_id: event.member_id,
            hub_id: event.hub_id,
            phase: event.phase,
            file_id: event.file_id.unwrap_or_default(),
            offset: event.offset.unwrap_or_default(),
            bytes: event.bytes,
            op_count: event.op_count,
            sync: event.sync,
            pending_ops: event.pending_ops,
            queue_wait_ms: event.queue_wait_ms,
            hub_wait_ms: event.hub_wait_ms,
            throttle_ms: event.throttle_ms,
            io_ms: event.io_ms,
            active_members_mask: event.active_members_mask,
            hub_active_members_mask: event.hub_active_members_mask,
            detail: event.detail.map(String::into_boxed_str),
            op: TRACE_OPS.binary_search(&event.op).expect("known trace operation") as u8,
            realtime: event.priority == "rt",
            has_file_id: event.file_id.is_some(),
            has_offset: event.offset.is_some(),
        }
    }
}

impl StoredIoTraceEvent {
    fn snapshot(&self) -> IoTraceEvent {
        IoTraceEvent {
            seq: self.seq,
            unix_ms: self.unix_ms,
            member_id: self.member_id,
            hub_id: self.hub_id,
            phase: self.phase,
            file_id: self.has_file_id.then_some(self.file_id),
            offset: self.has_offset.then_some(self.offset),
            bytes: self.bytes,
            op_count: self.op_count,
            sync: self.sync,
            pending_ops: self.pending_ops,
            queue_wait_ms: self.queue_wait_ms,
            hub_wait_ms: self.hub_wait_ms,
            throttle_ms: self.throttle_ms,
            io_ms: self.io_ms,
            active_members_mask: self.active_members_mask,
            hub_active_members_mask: self.hub_active_members_mask,
            detail: self.detail.as_deref().map(str::to_owned),
            priority: if self.realtime { "rt" } else { "bg" },
            op: TRACE_OPS[usize::from(self.op)],
        }
    }
}

struct IoFlightState {
    events: VecDeque<StoredIoTraceEvent>,
    in_flight: BTreeMap<usize, InFlightIo>,
    frozen: Option<IoFaultCapture>,
    member_labels: BTreeMap<u32, String>,
}

struct IoFaultCapture {
    captured_unix_ms: u64,
    fault_reason: String,
    in_flight: Vec<InFlightIoSnapshot>,
}

static IO_TRACE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

impl Default for IoFlightRecorder {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_IO_FLIGHT_CAPACITY)
    }
}

impl IoFlightRecorder {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::new(IoFlightState {
                events: VecDeque::with_capacity(capacity),
                in_flight: BTreeMap::new(),
                frozen: None,
                member_labels: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn record(&self, event: IoTraceEvent) {
        let mut state = self.state.lock().unwrap();
        self.record_locked(&mut state, event, Instant::now(), unix_ms());
    }

    fn record_locked(
        &self,
        state: &mut IoFlightState,
        mut event: IoTraceEvent,
        now: Instant,
        utc: u64,
    ) {
        if state.frozen.is_some() {
            return;
        }
        event.seq = IO_TRACE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        event.unix_ms = utc;
        match event.phase {
            IoTracePhase::Start => {
                state.in_flight.insert(
                    event.member_id,
                    InFlightIo {
                        event: event.clone(),
                        started_at: now,
                    },
                );
            }
            IoTracePhase::Done | IoTracePhase::Retry | IoTracePhase::Error => {
                if let Some(io) = state.in_flight.remove(&event.member_id) {
                    event.io_ms = milliseconds(now.saturating_duration_since(io.started_at));
                }
            }
            _ => {}
        }
        for (&member, active) in state.in_flight.range(..64) {
            event.active_members_mask |= 1u64 << member;
            if event.hub_id.is_some() && active.event.hub_id == event.hub_id {
                event.hub_active_members_mask |= 1u64 << member;
            }
        }
        if self.capacity != 0 {
            if state.events.len() == self.capacity {
                state.events.pop_front();
            }
            state.events.push_back(event.into());
        }
    }

    fn record_timeout(
        &self,
        state: &mut IoFlightState,
        timeout: TimeoutTrace<'_>,
        reason: &str,
        now: Instant,
        utc: u64,
    ) {
        let mut event = state.in_flight.get(&timeout.member_id).map_or_else(
            || IoTraceEvent::new(timeout.member_id, timeout.hub_id),
            |io| {
                let mut event = io.event.clone();
                event.io_ms = milliseconds(now.saturating_duration_since(io.started_at));
                event
            },
        );
        event.phase = IoTracePhase::Timeout;
        event.pending_ops = timeout.disk.pending_ops.load(Ordering::Relaxed) as usize;
        event.detail = Some(reason.to_owned());
        timeout.unresponsive.store(true, Ordering::Release);
        self.record_locked(state, event, now, utc);
    }

    fn timeout_without_fault(&self, timeout: TimeoutTrace<'_>, reason: &str) {
        let mut state = self.state.lock().unwrap();
        self.record_timeout(&mut state, timeout, reason, Instant::now(), unix_ms());
    }

    fn freeze_on_fault(&self, reason: &str, timeout: Option<TimeoutTrace<'_>>) {
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        let utc = unix_ms();
        if let Some(timeout) = timeout {
            self.record_timeout(&mut state, timeout, reason, now, utc);
        }
        if state.frozen.is_none() {
            state.frozen = Some(IoFaultCapture {
                captured_unix_ms: utc,
                fault_reason: reason.to_owned(),
                in_flight: state
                    .in_flight
                    .values()
                    .map(|io| io.snapshot(now))
                    .collect(),
            });
            state.in_flight.clear();
        }
    }

    pub(crate) fn capture_fault(&self, reason: &str) {
        self.freeze_on_fault(reason, None);
    }

    pub(crate) fn capture_wait_failure(&self, reason: &str, phase: IoTracePhase) {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return;
        }
        let now = Instant::now();
        let utc = unix_ms();
        let capture = IoFaultCapture {
            captured_unix_ms: utc,
            fault_reason: reason.to_owned(),
            in_flight: state.in_flight.values().map(|io| io.snapshot(now)).collect(),
        };
        let events: Vec<_> = state.in_flight.values().map(|io| {
            let mut event = io.event.clone();
            event.phase = phase;
            event.io_ms = milliseconds(now.saturating_duration_since(io.started_at));
            event.detail = Some(reason.to_owned());
            event
        }).collect();
        for event in events {
            self.record_locked(&mut state, event, now, utc);
        }
        state.frozen = Some(capture);
        state.in_flight.clear();
    }

    pub(crate) fn set_member_labels(&self, labels: BTreeMap<u32, String>) {
        self.state.lock().unwrap().member_labels = labels;
    }

    pub(crate) fn snapshot(&self) -> IoFlightSnapshot {
        let state = self.state.lock().unwrap();
        let (captured_unix_ms, fault_reason, in_flight) = if let Some(frozen) = &state.frozen {
            (
                frozen.captured_unix_ms,
                Some(frozen.fault_reason.clone()),
                frozen.in_flight.clone(),
            )
        } else {
            let now = Instant::now();
            let in_flight = state.in_flight.values().map(|io| io.snapshot(now)).collect();
            (unix_ms(), None, in_flight)
        };
        IoFlightSnapshot {
            captured_unix_ms,
            fault_reason,
            in_flight,
            events: state.events.iter().map(StoredIoTraceEvent::snapshot).collect(),
            member_labels: state.member_labels.clone(),
        }
    }
}

struct TimeoutTrace<'a> {
    member_id: usize,
    hub_id: Option<u32>,
    disk: &'a DiskStats,
    unresponsive: &'a AtomicBool,
}

/// Longest enqueue-to-dequeue waits and the number of times background work
/// was selected while realtime work was also waiting.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiskQueueWaitSnapshot {
    pub realtime_max_wait_ns: u64,
    pub background_max_wait_ns: u64,
    pub background_yields: u64,
}

#[derive(Default)]
struct DiskQueueMetrics {
    realtime_max_wait_ns: AtomicU64,
    background_max_wait_ns: AtomicU64,
    background_yields: AtomicU64,
}

impl DiskQueueMetrics {
    fn snapshot(&self) -> DiskQueueWaitSnapshot {
        DiskQueueWaitSnapshot {
            realtime_max_wait_ns: self.realtime_max_wait_ns.load(Ordering::Relaxed),
            background_max_wait_ns: self.background_max_wait_ns.load(Ordering::Relaxed),
            background_yields: self.background_yields.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
type MemberReadHook = Arc<dyn Fn(usize, u64) + Send + Sync>;

#[cfg(test)]
type MemberWriteHook = Arc<dyn Fn(u32, u64) + Send + Sync>;

#[cfg(test)]
pub(crate) type PackWriteTestHook = Arc<dyn Fn(usize, u64) -> Option<io::ErrorKind> + Send + Sync>;

#[cfg(test)]
type ParityBatchWriteHook = Arc<dyn Fn(usize, usize) -> io::Result<()> + Send + Sync>;

#[cfg(test)]
pub(crate) type SpeedLimitTestHook = Arc<dyn Fn(usize, SpeedLimitTestEvent) + Send + Sync>;

#[cfg(test)]
pub(crate) enum SpeedLimitTestEvent {
    Read,
    Write,
    Throttle(Duration),
}

type FaultCallback = Arc<dyn Fn() + Send + Sync>;

struct MemberIoState {
    unresponsive: Vec<Arc<AtomicBool>>,
    io_timeout: Duration,
    degraded: bool,
    faulted: Arc<AtomicBool>,
    retry_control: Arc<RetryControl>,
    hub_write_limiter: Arc<HubWriteLimiter>,
    stats: Arc<PoolStats>,
}

pub struct FsDiskBackend {
    io: Arc<MemberIoState>,
    workers: Mutex<Option<Vec<WorkerHandle>>>,
    member_ids: Vec<usize>,
    worker_indices: BTreeMap<usize, usize>,
    writable: Vec<bool>,
    missing_members: BTreeSet<u32>,
    queue_metrics: Vec<Arc<DiskQueueMetrics>>,
    retry_delays: Arc<Vec<Duration>>,
    #[cfg(test)]
    pub(crate) read_test_hook: Arc<Mutex<Option<MemberReadHook>>>,
    #[cfg(test)]
    pub(crate) write_test_hook: Arc<Mutex<Option<MemberWriteHook>>>,
    #[cfg(test)]
    pack_write_test_hook: Mutex<Option<PackWriteTestHook>>,
    #[cfg(test)]
    parity_batch_write_hook: Mutex<Option<ParityBatchWriteHook>>,
    #[cfg(test)]
    pub(crate) speed_limit_test_hook: Arc<Mutex<Option<SpeedLimitTestHook>>>,
}

#[derive(Default)]
struct HubWriteLimiter {
    state: Mutex<HubWriteLimiterState>,
    changed: Condvar,
}

#[derive(Default)]
struct HubWriteLimiterState {
    member_hubs: BTreeMap<usize, u32>,
    hub_limits: BTreeMap<u32, usize>,
    in_flight: BTreeMap<u32, usize>,
    // One worker per member. Include unrestricted writes so a new limit can count them.
    active_members: BTreeSet<usize>,
}

impl HubWriteLimiterState {
    fn limited_hub(&self, member_id: usize) -> Option<(u32, usize)> {
        let &hub_id = self.member_hubs.get(&member_id)?;
        let &limit = self.hub_limits.get(&hub_id)?;
        (limit != 0 && limit != usize::MAX).then_some((hub_id, limit))
    }
}

impl HubWriteLimiter {
    fn member_hub(&self, member_id: usize) -> Option<u32> {
        self.state
            .lock()
            .unwrap()
            .member_hubs
            .get(&member_id)
            .copied()
    }

    fn begin_write(
        &self,
        member_id: usize,
        faulted: &AtomicBool,
        unresponsive: &AtomicBool,
        on_wait: impl FnOnce(u32),
    ) -> Option<HubWritePermit<'_>> {
        let mut state = self.state.lock().unwrap();
        let mut on_wait = Some(on_wait);
        loop {
            if unresponsive.load(Ordering::Acquire)
                || (on_wait.is_none() && faulted.load(Ordering::Acquire))
            {
                return None;
            }
            let Some((hub_id, limit)) = state.limited_hub(member_id) else {
                state.active_members.insert(member_id);
                return Some(HubWritePermit {
                    limiter: self,
                    member_id,
                });
            };
            if state.in_flight.get(&hub_id).copied().unwrap_or(0) < limit {
                *state.in_flight.entry(hub_id).or_default() += 1;
                state.active_members.insert(member_id);
                return Some(HubWritePermit {
                    limiter: self,
                    member_id,
                });
            }
            if faulted.load(Ordering::Acquire) {
                return None;
            }
            if let Some(on_wait) = on_wait.take() {
                on_wait(hub_id);
            }
            (state, _) = self
                .changed
                .wait_timeout(state, Duration::from_millis(50))
                .unwrap();
        }
    }

    fn set_limits(&self, member_hubs: BTreeMap<u32, u32>, hub_limits: BTreeMap<u32, usize>) {
        let mut state = self.state.lock().unwrap();
        state.member_hubs = member_hubs
            .into_iter()
            .map(|(member, hub)| (member as usize, hub))
            .collect();
        state.hub_limits = hub_limits;
        // Group IDs may change when a hub's separate power setting changes.
        let mut in_flight = BTreeMap::new();
        for &member_id in &state.active_members {
            if let Some((hub_id, _)) = state.limited_hub(member_id) {
                *in_flight.entry(hub_id).or_default() += 1;
            }
        }
        state.in_flight = in_flight;
        self.changed.notify_all();
    }
}

struct HubWritePermit<'a> {
    limiter: &'a HubWriteLimiter,
    member_id: usize,
}

impl Drop for HubWritePermit<'_> {
    fn drop(&mut self) {
        let mut state = self.limiter.state.lock().unwrap();
        state.active_members.remove(&self.member_id);
        if let Some((hub_id, _)) = state.limited_hub(self.member_id) {
            if let Entry::Occupied(mut count) = state.in_flight.entry(hub_id) {
                *count.get_mut() -= 1;
                if *count.get() == 0 {
                    count.remove();
                }
            }
        }
        self.limiter.changed.notify_all();
    }
}

enum JobPriority {
    Realtime,
    Background,
}

type MemberQueue = Arc<(Mutex<WorkerQueue>, Condvar)>;

struct QueueFairnessConfig {
    max_consecutive_realtime: usize,
    max_background_wait: Duration,
}

impl Default for QueueFairnessConfig {
    fn default() -> Self {
        Self {
            max_consecutive_realtime: DEFAULT_MAX_CONSECUTIVE_REALTIME,
            max_background_wait: DEFAULT_MAX_BACKGROUND_WAIT,
        }
    }
}

#[derive(Default)]
struct WorkerQueue {
    realtime: VecDeque<Job>,
    background: VecDeque<Job>,
    closed: bool,
    next_seq: u64,
    consecutive_realtime: usize,
    fairness: QueueFairnessConfig,
    metrics: Arc<DiskQueueMetrics>,
}

impl WorkerQueue {
    fn push(
        &mut self,
        command: Command,
        reply: mpsc::Sender<Result<Vec<ReadChunk>>>,
        now: Instant,
    ) {
        let job = Job {
            command,
            reply,
            enqueued_seq: self.next_seq,
            enqueued_at: now,
        };
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .expect("worker queue sequence exhausted");
        match job.command.priority() {
            JobPriority::Realtime => self.realtime.push_back(job),
            JobPriority::Background => self.background.push_back(job),
        }
    }

    fn pop_at(&mut self, now: Instant) -> Option<Job> {
        let (take_background, keep_streak) = match (self.realtime.front(), self.background.front())
        {
            (None, _) => (true, false),
            (Some(_), None) => (false, false),
            (Some(rt), Some(bg)) => {
                let should_yield = self.consecutive_realtime
                    >= self.fairness.max_consecutive_realtime
                    || now.saturating_duration_since(bg.enqueued_at)
                        >= self.fairness.max_background_wait;
                // Keep the streak while draining reads that would have been overtaken.
                let keep_streak = should_yield
                    && bg.command.is_read_barrier()
                    && rt.enqueued_seq < bg.enqueued_seq;
                (should_yield && !keep_streak, keep_streak)
            }
        };

        if take_background {
            let job = self.background.pop_front()?;
            self.consecutive_realtime = 0;
            Self::record_wait(&self.metrics.background_max_wait_ns, &job, now);
            if !self.realtime.is_empty() {
                self.metrics
                    .background_yields
                    .fetch_add(1, Ordering::Relaxed);
            }
            Some(job)
        } else {
            let job = self.realtime.pop_front()?;
            self.consecutive_realtime = self
                .consecutive_realtime
                .saturating_add(usize::from(!keep_streak));
            Self::record_wait(&self.metrics.realtime_max_wait_ns, &job, now);
            Some(job)
        }
    }

    fn record_wait(max_wait: &AtomicU64, job: &Job, now: Instant) {
        let wait_ns = now.saturating_duration_since(job.enqueued_at).as_nanos();
        max_wait.fetch_max(wait_ns.min(u64::MAX.into()) as u64, Ordering::Relaxed);
    }
}

struct QueueReceiver(MemberQueue);

impl QueueReceiver {
    fn next(&self) -> Option<Job> {
        let (queue, ready) = &*self.0;
        let mut queue = queue.lock().unwrap();
        loop {
            if let Some(job) = queue.pop_at(Instant::now()) {
                return Some(job);
            }
            if queue.closed {
                return None;
            }
            queue = ready.wait(queue).unwrap();
        }
    }
}

impl Drop for QueueReceiver {
    fn drop(&mut self) {
        let (queue, _) = &*self.0;
        let mut queue = queue.lock().unwrap();
        queue.closed = true;
        queue.realtime.clear();
        queue.background.clear();
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct UsbSpeedLimitConfig {
    pub target_percent: u8,
    pub full_speed_grace: Duration,
    pub ramp_down_duration: Duration,
    pub idle_cool_delay: Duration,
}

impl Default for UsbSpeedLimitConfig {
    fn default() -> Self {
        Self {
            target_percent: DEFAULT_USB_SPEED_LIMIT_PERCENT,
            full_speed_grace: Duration::from_millis(DEFAULT_USB_SPEED_FULL_GRACE_MS),
            ramp_down_duration: Duration::from_millis(DEFAULT_USB_SPEED_RAMP_MS),
            idle_cool_delay: Duration::from_millis(DEFAULT_USB_SPEED_COOL_DELAY_MS),
        }
    }
}

struct UsbSpeedLimiter {
    config: UsbSpeedLimitConfig,
    enabled: bool,
    heat: Duration,
    pending_pause: Duration,
}

impl UsbSpeedLimiter {
    fn new(config: UsbSpeedLimitConfig, enabled: bool) -> Self {
        Self {
            config,
            enabled,
            heat: Duration::ZERO,
            pending_pause: Duration::ZERO,
        }
    }

    fn is_enabled(&self) -> bool {
        self.enabled && self.config.target_percent < 100
    }

    fn cool_for_idle(&mut self, idle: Duration) {
        self.heat = self
            .heat
            .saturating_sub(idle.saturating_sub(self.config.idle_cool_delay));
        if self.heat.is_zero() {
            self.pending_pause = Duration::ZERO;
        }
    }

    fn current_fraction(&self) -> f64 {
        if !self.is_enabled() || self.heat <= self.config.full_speed_grace {
            return 1.0;
        }
        let target = (f64::from(self.config.target_percent) / 100.0).clamp(0.01, 1.0);
        let past_grace = self.heat - self.config.full_speed_grace;
        if past_grace >= self.config.ramp_down_duration {
            return target;
        }
        let progress = past_grace.as_secs_f64() / self.config.ramp_down_duration.as_secs_f64();
        1.0 - progress * (1.0 - target)
    }

    fn record_io(&mut self, io_elapsed: Duration) -> Duration {
        if !self.is_enabled() {
            return Duration::ZERO;
        }
        self.heat = self.heat.saturating_add(io_elapsed);
        let fraction = self.current_fraction();
        if fraction < 1.0 && !io_elapsed.is_zero() {
            let extra = io_elapsed.mul_f64((1.0 - fraction) / fraction);
            self.pending_pause = self.pending_pause.saturating_add(extra);
        }
        if self.pending_pause >= Duration::from_millis(5) {
            std::mem::take(&mut self.pending_pause)
        } else {
            Duration::ZERO
        }
    }

    fn record_sleep(&mut self, actual_sleep: Duration) {
        self.heat = self.heat.saturating_add(actual_sleep);
    }
}

#[derive(Default)]
struct RetryControl {
    recorder: Arc<IoFlightRecorder>,
    #[cfg(test)]
    before_retry: Option<Box<dyn Fn() + Send + Sync>>,
    closing: Mutex<bool>,
    identity_faults: Mutex<BTreeSet<usize>>,
    last_fault: Mutex<Option<PoolFaultInfo>>,
    on_fault: Mutex<Option<FaultCallback>>,
    changed: Condvar,
}

impl RetryControl {
    fn cancel(&self) {
        *self.closing.lock().unwrap() = true;
        self.changed.notify_all();
    }

    fn mark_faulted_with_reason(
        &self,
        faulted: &AtomicBool,
        member_id: Option<u32>,
        reason: impl Into<String>,
    ) {
        self.mark_fault(faulted, member_id, reason, None);
    }

    fn mark_fault(
        &self,
        faulted: &AtomicBool,
        member_id: Option<u32>,
        reason: impl Into<String>,
        timeout: Option<TimeoutTrace<'_>>,
    ) {
        {
            let _closing = self.closing.lock().unwrap();
            let mut last_fault = self.last_fault.lock().unwrap();
            if last_fault.is_none() {
                let reason = reason.into();
                self.recorder.freeze_on_fault(&reason, timeout);
                *last_fault = Some(PoolFaultInfo { member_id, reason });
            } else if let Some(timeout) = timeout {
                timeout.unresponsive.store(true, Ordering::Release);
            }
            faulted.store(true, Ordering::Release);
            self.changed.notify_all();
        }
        if let Some(notify) = self.on_fault.lock().unwrap().as_ref() {
            notify();
        }
    }

    fn wait(&self, delay: Duration, faulted: &AtomicBool) -> bool {
        let closing = self.closing.lock().unwrap();
        let (_closing, elapsed) = self
            .changed
            .wait_timeout_while(closing, delay, |closing| {
                !*closing && !faulted.load(Ordering::Acquire)
            })
            .unwrap();
        elapsed.timed_out()
    }

    fn wait_throttle(&self, delay: Duration, faulted: &AtomicBool) -> Duration {
        let closing = self.closing.lock().unwrap();
        let started = Instant::now();
        let (_closing, _) = self
            .changed
            .wait_timeout_while(closing, delay, |closing| {
                !*closing && !faulted.load(Ordering::Acquire)
            })
            .unwrap();
        started.elapsed()
    }
}

struct WorkerHandle {
    queue: MemberQueue,
    thread: JoinHandle<()>,
    done: mpsc::Receiver<()>,
}

struct Job {
    command: Command,
    reply: mpsc::Sender<Result<Vec<ReadChunk>>>,
    enqueued_seq: u64,
    enqueued_at: Instant,
}

pub(crate) struct CompactRange {
    pub offset: u64,
    pub len: u64,
    pub payload_crc: Option<u32>,
    pub write_gen: Option<u64>,
}

enum Command {
    Read(u64, Vec<DiskReadOp>, u64),
    Write(u64, Vec<DiskWriteOp>, Arc<Vec<u8>>, bool),
    Truncate(u64, u64),
    Delete(u64),
    DeleteBatch(Arc<[u64]>),
    Flush(u64),
    FlushAll,
    PrepareCompact(u64, Vec<CompactRange>, Arc<AtomicBool>),
    OpenCompact(u64, mpsc::Sender<CompactFiles>),
    InstallCompact(u64, u64),
    DiscardCompact(u64),
    PackRead(u64),
    PackWrite(u64, Arc<Vec<u8>>, bool),
    ParityAppend(Vec<u8>, mpsc::Sender<u64>),
    ParityAppendBatch {
        frames: Vec<Vec<u8>>,
        reply: mpsc::Sender<Vec<u64>>,
        #[cfg(test)]
        write_hook: Option<(usize, ParityBatchWriteHook)>,
    },
    ParityRead(u64, usize),
    ParityLen(mpsc::Sender<u64>),
    ParityDelete,
    ParityWriteCompact(Vec<u8>),
    ParityInstallCompact,
    ParityDiscardCompact,
    ParityUseCompact,
    UsePendingCompaction(u64, u64),
    PackDelete(u64),
    PackScan(mpsc::Sender<PackScan>),
}

impl Command {
    fn trace_event(&self, member_id: usize, hub_id: Option<u32>) -> IoTraceEvent {
        let mut event = IoTraceEvent::new(member_id, hub_id);
        event.priority = match self.priority() {
            JobPriority::Realtime => "rt",
            JobPriority::Background => "bg",
        };
        event.op_count = 1;
        event.op = match self {
            Self::Read(id, ops, _) => {
                event.file_id = Some(*id);
                event.offset = ops.first().map(|op| op.shard_offset);
                event.bytes = ops.iter().map(|op| op.len).sum();
                event.op_count = ops.len();
                "read"
            }
            Self::Write(id, ops, _, flush) => {
                event.file_id = Some(*id);
                event.offset = ops.first().map(|op| op.shard_offset);
                event.bytes = ops.iter().map(|op| op.len).sum();
                event.op_count = ops.len();
                event.sync = *flush;
                "write"
            }
            Self::Truncate(id, size) => {
                event.file_id = Some(*id);
                event.offset = Some(*size);
                "truncate"
            }
            Self::DeleteBatch(_) => {
                event.sync = true;
                "delete_batch"
            }
            Self::Delete(id) | Self::Flush(id) | Self::PackDelete(id) => {
                event.file_id = Some(*id);
                event.sync = true;
                match self {
                    Self::Delete(_) => "delete",
                    Self::Flush(_) => "flush",
                    _ => "pack_delete",
                }
            }
            Self::FlushAll => {
                event.sync = true;
                "flush_all"
            }
            Self::PackRead(id) => {
                event.file_id = Some(*id);
                event.offset = Some(0);
                "pack_read"
            }
            Self::PackWrite(id, data, _) => {
                event.file_id = Some(*id);
                event.offset = Some(0);
                event.bytes = data.len();
                event.sync = true;
                "pack_write"
            }
            Self::PackScan(_) => "pack_scan",
            Self::ParityAppend(data, _) => {
                event.bytes = data.len();
                event.sync = true;
                "parity_append"
            }
            Self::ParityAppendBatch { frames, .. } => {
                event.bytes = frames.iter().map(Vec::len).sum();
                event.op_count = frames.len();
                event.sync = true;
                "parity_append_batch"
            }
            Self::ParityRead(offset, len) => {
                event.offset = Some(*offset);
                event.bytes = *len;
                "parity_read"
            }
            Self::ParityLen(_) => "parity_len",
            Self::ParityDelete => {
                event.sync = true;
                "parity_delete"
            }
            Self::ParityWriteCompact(data) => {
                event.offset = Some(0);
                event.bytes = data.len();
                event.sync = true;
                "parity_compact"
            }
            Self::ParityInstallCompact | Self::ParityDiscardCompact | Self::ParityUseCompact => {
                event.sync = !matches!(self, Self::ParityUseCompact);
                "parity_compact"
            }
            Self::PrepareCompact(id, ranges, _) => {
                event.file_id = Some(*id);
                event.offset = ranges.first().map(|range| range.offset);
                event.bytes = ranges.iter().fold(0usize, |bytes, range| {
                    bytes.saturating_add(usize::try_from(range.len).unwrap_or(usize::MAX))
                });
                event.op_count = ranges.len();
                event.sync = true;
                "compact"
            }
            Self::OpenCompact(id, _)
            | Self::InstallCompact(id, _)
            | Self::DiscardCompact(id)
            | Self::UsePendingCompaction(id, _) => {
                event.file_id = Some(*id);
                event.sync = matches!(self, Self::InstallCompact(..) | Self::DiscardCompact(..));
                "compact"
            }
        };
        event
    }

    fn is_write_io(&self) -> bool {
        matches!(
            self,
            Self::Write(..)
                | Self::PackWrite(..)
                | Self::ParityAppend(..)
                | Self::ParityAppendBatch { .. }
                | Self::ParityWriteCompact(..)
                | Self::PrepareCompact(..)
                | Self::Flush(..)
                | Self::FlushAll
        )
    }

    fn is_data_io(&self) -> bool {
        matches!(
            self,
            Self::Read(..)
                | Self::Write(..)
                | Self::PackRead(..)
                | Self::PackWrite(..)
                | Self::ParityAppend(..)
                | Self::ParityAppendBatch { .. }
                | Self::ParityRead(..)
                | Self::ParityWriteCompact(..)
                | Self::PrepareCompact(..)
                | Self::OpenCompact(..)
                | Self::Flush(..)
                | Self::FlushAll
        )
    }

    fn priority(&self) -> JobPriority {
        match self {
            Self::Read(..) | Self::PackRead(..) | Self::ParityRead(..) => JobPriority::Realtime,
            _ => JobPriority::Background,
        }
    }

    fn is_read_barrier(&self) -> bool {
        matches!(
            self,
            Self::InstallCompact(..)
                | Self::ParityInstallCompact
                | Self::DiscardCompact(..)
                | Self::ParityDiscardCompact
                | Self::ParityUseCompact
                | Self::UsePendingCompaction(..)
                | Self::Delete(..)
                | Self::DeleteBatch(..)
                | Self::PackDelete(..)
                | Self::ParityDelete
        )
    }

    fn retryable(&self) -> bool {
        !matches!(
            self,
            Self::PrepareCompact(..)
                | Self::OpenCompact(..)
                | Self::InstallCompact(..)
                | Self::DiscardCompact(..)
                | Self::ParityAppend(..)
                | Self::ParityAppendBatch { .. }
                | Self::ParityWriteCompact(..)
        )
    }
}

pub(crate) struct PackScan {
    pub ids: Vec<u64>,
    pub temporary: Vec<PathBuf>,
}

struct ReadChunk {
    buf_offset: usize,
    data: Vec<u8>,
}

struct IoJobTrace<'a> {
    recorder: &'a IoFlightRecorder,
    disk: &'a DiskStats,
    event: IoTraceEvent,
}

impl IoJobTrace<'_> {
    fn record(&self, phase: IoTracePhase, detail: Option<String>) {
        let mut event = self.event.clone();
        event.phase = phase;
        event.detail = detail;
        event.pending_ops = self.disk.pending_ops.load(Ordering::Relaxed) as usize;
        self.recorder.record(event);
    }

    fn finish(&mut self, result: &Result<Vec<ReadChunk>>) {
        match result {
            Ok(chunks) => {
                if self.event.priority == "rt" {
                    self.event.bytes = chunks.iter().map(|chunk| chunk.data.len()).sum();
                }
                self.record(IoTracePhase::Done, None);
            }
            Err(error) => self.record(IoTracePhase::Error, Some(error.to_string())),
        }
    }
}

struct IoReply {
    member_id: usize,
    worker_index: usize,
    receiver: mpsc::Receiver<Result<Vec<ReadChunk>>>,
}

pub(crate) struct PendingIo {
    io: Arc<MemberIoState>,
    replies: Vec<IoReply>,
    dispatch_error: Option<PoolError>,
}

impl PendingIo {
    pub(crate) fn finish_write(self) -> Result<()> {
        self.finish(|_| {})
    }

    fn finish(self, mut consume: impl FnMut(ReadChunk)) -> Result<()> {
        let mut result = self.dispatch_error.map_or(Ok(()), Err);
        let started = Instant::now();
        for reply in self.replies {
            let remaining = self.io.io_timeout.saturating_sub(started.elapsed());
            match self.io.receive(reply.member_id, reply.worker_index, reply.receiver, remaining).and_then(|result| result) {
                Ok(chunks) => chunks.into_iter().for_each(&mut consume),
                Err(err)
                    if result.is_ok() || is_member_timeout(&err)
                        || (matches!(err, PoolError::MemberDisconnected { .. })
                            && !result.as_ref().err().is_some_and(is_member_timeout)) =>
                {
                    result = Err(err);
                }
                Err(_) => {}
            }
        }
        result
    }

    pub(crate) fn read_into(self, buf: &mut [u8]) -> Result<()> {
        self.finish(|chunk| {
            buf[chunk.buf_offset..chunk.buf_offset + chunk.data.len()].copy_from_slice(&chunk.data);
        })
    }
}

fn update_ewma(counter: &AtomicU64, sample: u128) {
    let old = counter.load(Ordering::Relaxed);
    let ewma = if old == 0 {
        sample
    } else {
        (u128::from(old) * 7 + sample) / 8
    };
    counter.store(ewma as u64, Ordering::Relaxed);
}

impl MemberIoState {
    fn mark_unresponsive(&self, member_id: usize, index: usize, reason: &str) {
        let timeout = TimeoutTrace {
            member_id,
            hub_id: self.hub_write_limiter.member_hub(member_id),
            disk: &self.stats.disks[index],
            unresponsive: &self.unresponsive[index],
        };
        if self.degraded {
            self.retry_control
                .recorder
                .timeout_without_fault(timeout, reason);
        } else {
            self.retry_control.mark_fault(
                &self.faulted,
                Some(member_id as u32),
                reason,
                Some(timeout),
            );
        }
    }

    fn receive<T>(
        &self,
        member_id: usize,
        worker_index: usize,
        receive: mpsc::Receiver<T>,
        timeout: Duration,
    ) -> Result<T> {
        match receive.recv_timeout(timeout) {
            Ok(value) => Ok(value),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let reason = "member I/O timed out";
                self.mark_unresponsive(member_id, worker_index, reason);
                Err(member_timeout(member_id, reason))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                if self.unresponsive[worker_index].load(Ordering::Acquire) {
                    Err(member_timeout(member_id, "member I/O unresponsive"))
                } else {
                    Err(worker_stopped())
                }
            }
        }
    }

}

impl FsDiskBackend {
    pub fn new(member_roots: &[PathBuf]) -> Result<Self> {
        Self::new_with_retry_delays(member_roots, default_retry_delays())
    }

    /// Open workers with a custom disconnect retry schedule.
    pub fn new_with_retry_delays(
        member_roots: &[PathBuf],
        retry_delays: Vec<Duration>,
    ) -> Result<Self> {
        let members: Vec<_> = member_roots
            .iter()
            .enumerate()
            .map(|(id, root)| (id as u32, root.clone(), MemberState::Active))
            .collect();
        Self::with_members_and_retries(&members, Arc::new(AtomicBool::new(false)), retry_delays, BTreeSet::new())
    }

    /// Shard operation indices are member IDs. Shard size slices follow input order.
    pub fn new_with_members(members: &[(u32, PathBuf)]) -> Result<Self> {
        let members: Vec<_> = members
            .iter()
            .map(|(id, root)| (*id, root.clone(), MemberState::Active))
            .collect();
        Self::with_members(&members, Arc::new(AtomicBool::new(false)))
    }

    pub(crate) fn with_members(
        members: &[(u32, PathBuf, MemberState)],
        faulted: Arc<AtomicBool>,
    ) -> Result<Self> {
        Self::with_members_and_retries(members, faulted, default_retry_delays(), BTreeSet::new())
    }

    pub(crate) fn with_members_and_retries(
        members: &[(u32, PathBuf, MemberState)],
        faulted: Arc<AtomicBool>,
        retry_delays: Vec<Duration>,
        missing_members: BTreeSet<u32>,
    ) -> Result<Self> {
        Self::with_members_and_speed_limit(
            members,
            faulted,
            retry_delays,
            missing_members,
            vec![false; members.len()],
            UsbSpeedLimitConfig::default(),
            None,
            Duration::from_millis(DEFAULT_MEMBER_IO_TIMEOUT_MS),
            &[],
        )
    }

    pub(crate) fn with_members_and_speed_limit(
        members: &[(u32, PathBuf, MemberState)],
        faulted: Arc<AtomicBool>,
        retry_delays: Vec<Duration>,
        missing_members: BTreeSet<u32>,
        usb3_members: Vec<bool>,
        speed_limit: UsbSpeedLimitConfig,
        pool_id: Option<&str>,
        io_timeout: Duration,
        member_locks: &[Weak<File>],
    ) -> Result<Self> {
        if members.is_empty() {
            return Err(PoolError::InvalidConfig("no members".into()));
        }
        if usb3_members.len() != members.len() {
            return Err(PoolError::InvalidConfig(
                "USB 3 member flags must match the member count".into(),
            ));
        }
        let member_ids: Vec<_> = members.iter().map(|(id, _, _)| *id as usize).collect();
        let worker_indices: BTreeMap<_, _> = member_ids
            .iter()
            .copied()
            .enumerate()
            .map(|(index, id)| (id, index))
            .collect();
        if worker_indices.len() != members.len() {
            return Err(PoolError::InvalidConfig("duplicate member ID".into()));
        }
        let mut backend = Self {
            io: Arc::new(MemberIoState {
                unresponsive: members.iter().map(|_| Arc::new(AtomicBool::new(false))).collect(),
                io_timeout,
                degraded: !missing_members.is_empty(),
                faulted,
                retry_control: Arc::new(RetryControl::default()),
                hub_write_limiter: Arc::new(HubWriteLimiter::default()),
                stats: Arc::new(PoolStats::new(members.len())),
            }),
            member_ids,
            worker_indices,
            missing_members,
            writable: members
                .iter()
                .map(|(_, _, state)| *state == MemberState::Active)
                .collect(),
            workers: Mutex::new(Some(Vec::new())),
            queue_metrics: Vec::with_capacity(members.len()),
            retry_delays: Arc::new(retry_delays),
            #[cfg(test)]
            read_test_hook: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            write_test_hook: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            pack_write_test_hook: Mutex::new(None),
            #[cfg(test)]
            parity_batch_write_hook: Mutex::new(None),
            #[cfg(test)]
            speed_limit_test_hook: Arc::new(Mutex::new(None)),
        };
        for (idx, (id, root, _)) in members.iter().enumerate() {
            let id = *id as usize;
            let queue = WorkerQueue::default();
            backend.queue_metrics.push(Arc::clone(&queue.metrics));
            let queue = Arc::new((Mutex::new(queue), Condvar::new()));
            let receive = QueueReceiver(Arc::clone(&queue));
            let retry_delays = Arc::clone(&backend.retry_delays);
            let retry_control = Arc::clone(&backend.io.retry_control);
            let stats = Arc::clone(&backend.io.stats);
            let faulted = Arc::clone(&backend.io.faulted);
            let hub_write_limiter = Arc::clone(&backend.io.hub_write_limiter);
            let degraded = !backend.missing_members.is_empty();
            let mut limiter = UsbSpeedLimiter::new(speed_limit, usb3_members[idx]);
            #[cfg(test)]
            let read_test_hook = Arc::clone(&backend.read_test_hook);
            #[cfg(test)]
            let write_test_hook = Arc::clone(&backend.write_test_hook);
            #[cfg(test)]
            let speed_limit_test_hook = Arc::clone(&backend.speed_limit_test_hook);
            let identity = MemberIdentity::capture(root, id as u32, pool_id)?;
            let mut worker = Worker {
                root: root.clone(),
                data_root: root.join("data"),
                frame_pool: identity.as_ref().map(|identity| crate::shard_frame::pool_fingerprint(&identity.pool_id)),
                identity,
                identity_fault: None,
                reconnect_pending: false,
                files: LruCache::new(HANDLE_CACHE_SIZE),
                dirty: HashSet::new(),
                degraded,
                compact_reads: HashSet::new(),
            compact_parity: false,
            };
            let unresponsive = Arc::clone(&backend.io.unresponsive[idx]);
            let member_lock = member_locks.get(idx).cloned();
            let (finished, done) = mpsc::channel();
            let thread = thread::Builder::new()
                .name(format!("usbpool-member-{id}"))
                .spawn(move || {
                    let mut last_active_end = None;
                    let mut last_throttle: Option<(Instant, Instant)> = None;
                    while let Some(Job { command, reply, enqueued_at, .. }) = receive.next() {
                        let disk = &stats.disks[idx];
                        let queue_wait_ms = milliseconds(enqueued_at.elapsed());
                        let mut trace = IoJobTrace {
                            recorder: &retry_control.recorder,
                            disk,
                            event: command.trace_event(id, hub_write_limiter.member_hub(id)),
                        };
                        trace.event.queue_wait_ms = queue_wait_ms;
                        // The speed limiter sleeps after I/O. Attribute only the portion
                        // of that sleep during which this job was queued.
                        if let Some((start, end)) = last_throttle.take() {
                            trace.event.throttle_ms =
                                milliseconds(end.saturating_duration_since(start.max(enqueued_at)));
                        }
                        if unresponsive.load(Ordering::Acquire) {
                            let error = member_timeout(id, "member I/O unresponsive");
                            trace.record(IoTracePhase::Error, Some(error.to_string()));
                            disk.pending_ops.fetch_sub(1, Ordering::Relaxed);
                            let _ = reply.send(Err(error));
                            continue;
                        }
                        // A timed-out write may still be running in the kernel.
                        // Keep its member locked against another pool open.
                        let _member_lock = member_lock.as_ref().and_then(Weak::upgrade);
                        let telemetry = match command {
                            Command::Read(..) | Command::PackRead(..) => Some((
                                &disk.read_latency_ewma_us,
                                &disk.read_throughput_ewma_bps,
                                &disk.bytes_read,
                            )),
                            Command::Write(..) | Command::PackWrite(..) => Some((
                                &disk.write_latency_ewma_us,
                                &disk.write_throughput_ewma_bps,
                                &disk.bytes_written,
                            )),
                            _ => None,
                        };
                        let throttled = limiter.is_enabled() && command.is_data_io();
                        if throttled {
                            if let Some(end) = last_active_end {
                                limiter.cool_for_idle(Instant::now().saturating_duration_since(end));
                            }
                        }
                        let hub_write_permit = if command.is_write_io() {
                            let mut hub_wait_started = None;
                            let permit = hub_write_limiter.begin_write(
                                id,
                                &faulted,
                                &unresponsive,
                                |hub_id| {
                                    hub_wait_started = Some(Instant::now());
                                    trace.event.hub_id = Some(hub_id);
                                    trace.record(IoTracePhase::HubWaitStart, None);
                                },
                            );
                            trace.event.hub_id = hub_write_limiter.member_hub(id);
                            if let Some(started) = hub_wait_started {
                                trace.event.hub_wait_ms = milliseconds(started.elapsed());
                                trace.record(IoTracePhase::HubWaitDone, None);
                            }
                            let error = if unresponsive.load(Ordering::Acquire) {
                                Some(member_timeout(id, "member I/O unresponsive"))
                            } else if permit.is_none() {
                                Some(PoolError::PoolFaulted(
                                    "pool faulted while waiting to write".into(),
                                ))
                            } else {
                                None
                            };
                            if let Some(error) = error {
                                trace.record(IoTracePhase::Error, Some(error.to_string()));
                                disk.pending_ops.fetch_sub(1, Ordering::Relaxed);
                                let _ = reply.send(Err(error));
                                continue;
                            }
                            permit
                        } else {
                            None
                        };
                        let measurement = telemetry.map(|(latency, throughput, bytes)| {
                            let before = bytes.load(Ordering::Relaxed);
                            (latency, throughput, bytes, before, Instant::now())
                        });
                        trace.record(IoTracePhase::Start, None);
                        #[cfg(test)]
                        match &command {
                            Command::Read(file, ..) => {
                                let hook = read_test_hook.lock().unwrap().clone();
                                if let Some(hook) = hook {
                                    hook(id, *file);
                                }
                            }
                            Command::Write(file, ..) => {
                                let hook = write_test_hook.lock().unwrap().clone();
                                if let Some(hook) = hook {
                                    hook(id as u32, *file);
                                }
                            }
                            _ => {}
                        }
                        let io_started = throttled.then(Instant::now);
                        #[cfg(test)]
                        let speed_hook = speed_limit_test_hook.lock().unwrap().clone();
                        #[cfg(test)]
                        if let Some(hook) = &speed_hook {
                            match &command {
                                Command::Read(..) => hook(id, SpeedLimitTestEvent::Read),
                                Command::Write(..) => hook(id, SpeedLimitTestEvent::Write),
                                _ => {}
                            }
                        }
                        let result = worker.run_with_retry(
                            &command,
                            &mut trace,
                            &faulted,
                            &retry_control,
                            if degraded { &[] } else { &retry_delays },
                        );
                        let io_elapsed = io_started.map(|start| start.elapsed());
                        drop(hub_write_permit);
                        if let Some((latency, throughput, bytes, before, started)) = measurement {
                            let elapsed_us = started.elapsed().as_micros().max(1);
                            update_ewma(latency, elapsed_us.min(u64::MAX.into()));
                            // The same member worker updates both byte counters and EWMAs.
                            let delta_bytes = bytes.load(Ordering::Relaxed).wrapping_sub(before);
                            if delta_bytes > 0 {
                                let sample_bps = (u128::from(delta_bytes) * 1_000_000 / elapsed_us)
                                    .clamp(1, u64::MAX.into());
                                update_ewma(throughput, sample_bps);
                            }
                        }
                        if let Some(io_elapsed) = io_elapsed {
                            let pause = limiter.record_io(io_elapsed);
                            if !pause.is_zero() {
                                #[cfg(test)]
                                if let Some(hook) = &speed_hook {
                                    hook(id, SpeedLimitTestEvent::Throttle(pause));
                                }
                                let started = Instant::now();
                                let slept = retry_control.wait_throttle(pause, &faulted);
                                last_throttle = Some((started, started + slept));
                                limiter.record_sleep(slept);
                            }
                            last_active_end = Some(Instant::now());
                        }
                        disk.pending_ops.fetch_sub(1, Ordering::Relaxed);
                        let _ = reply.send(result);
                    }
                    drop(worker);
                    drop(receive);
                    let _ = finished.send(());
                })?;
            backend
                .workers
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .push(WorkerHandle { queue, thread, done });
        }
        Ok(backend)
    }

    pub(crate) fn member_ids(&self) -> &[usize] {
        &self.member_ids
    }

    /// Replace the configured per-hub write limits and wake waiting workers.
    pub fn set_hub_write_limits(
        &self,
        member_hubs: BTreeMap<u32, u32>,
        hub_limits: BTreeMap<u32, usize>,
    ) {
        self.io.hub_write_limiter.set_limits(member_hubs, hub_limits);
    }

    fn worker_index(&self, id: usize) -> Result<usize> {
        if u32::try_from(id).is_ok_and(|id| self.missing_members.contains(&id)) {
            return Err(member_io(id, ErrorKind::NotConnected.into()));
        }
        self.worker_indices
            .get(&id)
            .copied()
            .ok_or_else(|| PoolError::InvalidConfig(format!("unknown member ID {id}")))
    }

    pub(crate) fn is_writable(&self, id: usize) -> bool {
        self.worker_indices
            .get(&id)
            .is_some_and(|&index| self.writable[index])
            && !self.member_identity_faulted(id)
    }

    pub(crate) fn member_identity_faulted(&self, id: usize) -> bool {
        self.io.retry_control.identity_faults.lock().unwrap().contains(&id)
    }

    fn writable_index(&self, id: usize) -> Result<usize> {
        let index = self.worker_index(id)?;
        if !self.writable[index] {
            return Err(PoolError::InvalidPoolState(format!(
                "member {id} is read-only"
            )));
        }
        Ok(index)
    }

    pub(crate) fn cancel_retries(&self) {
        self.io.retry_control.cancel();
    }

    pub(crate) fn mark_faulted_with_error(&self, error: &PoolError) {
        let PoolFaultInfo { member_id, reason } = PoolFaultInfo::from_error(error);
        self.io.retry_control.mark_faulted_with_reason(&self.io.faulted, member_id, reason);
    }

    pub(crate) fn mark_faulted(&self) {
        self.io.retry_control.mark_faulted_with_reason(&self.io.faulted, None, "pool faulted");
    }

    pub fn last_fault(&self) -> Option<PoolFaultInfo> {
        self.io.retry_control.last_fault.lock().unwrap().clone()
    }

    pub(crate) fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        self.io.retry_control.recorder.snapshot()
    }

    pub(crate) fn set_on_fault(&self, on_fault: FaultCallback) {
        *self.io.retry_control.on_fault.lock().unwrap() = Some(on_fault);
    }

    pub(crate) fn io_timeout(&self) -> Duration {
        self.io.io_timeout
    }

    pub(crate) fn shutdown_timeout(&self) -> Duration {
        self.io.io_timeout.min(Duration::from_secs(3))
    }

    pub(crate) fn member_unresponsive(&self, id: usize) -> bool {
        self.worker_indices.get(&id)
            .is_some_and(|&index| self.io.unresponsive[index].load(Ordering::Acquire))
    }

    pub(crate) fn mark_member_unresponsive(&self, id: usize, reason: &str) {
        if let Some(&index) = self.worker_indices.get(&id) {
            self.io.mark_unresponsive(id, index, reason);
        }
    }

    fn receive_aux<T>(&self, id: usize, receive: mpsc::Receiver<T>) -> Result<T> {
        self.io.receive(id, self.worker_index(id)?, receive, self.io_timeout())
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.io.stats.snapshot()
    }

    pub(crate) fn stats_counters(&self) -> &PoolStats {
        &self.io.stats
    }

    /// Return lifetime queue wait metrics in the member order given at construction.
    /// The counters remain available after shutdown.
    pub fn queue_wait_stats(&self) -> Vec<DiskQueueWaitSnapshot> {
        self.queue_metrics
            .iter()
            .map(|metrics| metrics.snapshot())
            .collect()
    }

    fn dispatch(&self, commands: impl IntoIterator<Item = (usize, Command)>) -> Result<PendingIo> {
        let workers = self.workers.lock().unwrap();
        let workers = workers.as_ref().ok_or_else(worker_stopped)?;
        let mut pending = PendingIo {
            io: Arc::clone(&self.io),
            replies: Vec::new(),
            dispatch_error: None,
        };
        let commands: Vec<_> = commands.into_iter().collect();
        for (idx, _) in &commands {
            if self.io.unresponsive[*idx].load(Ordering::Acquire) {
                return Err(member_timeout(self.member_ids[*idx], "member I/O unresponsive"));
            }
        }
        for (idx, command) in commands {
            let (reply, receive) = mpsc::channel();
            let (queue, ready) = &*workers[idx].queue;
            let mut queue = queue.lock().unwrap();
            if queue.closed {
                pending.dispatch_error = Some(worker_stopped());
            } else {
                let id = self.member_ids[idx];
                let mut event = command.trace_event(id, self.io.hub_write_limiter.member_hub(id));
                let enqueued_at = Instant::now();
                let prior_pending = self.io.stats.disks[idx]
                    .pending_ops
                    .fetch_add(1, Ordering::Relaxed);
                event.pending_ops = prior_pending as usize + 1;
                self.io.retry_control.recorder.record(event);
                queue.push(command, reply, enqueued_at);
                pending.replies.push(IoReply {
                    member_id: self.member_ids[idx],
                    worker_index: idx,
                    receiver: receive,
                });
                ready.notify_one();
            }
        }
        Ok(pending)
    }

    pub(crate) fn dispatch_reads(
        &self,
        file_id: u64,
        ops: &[DiskReadOp],
        buf_len: usize,
    ) -> Result<PendingIo> {
        self.dispatch_reads_impl(file_id, ops, buf_len, &BTreeMap::new())
    }

    pub(crate) fn dispatch_extent_reads(
        &self,
        file_id: u64,
        ops: &[DiskReadOp],
        buf_len: usize,
        disk_ends: &BTreeMap<usize, u64>,
    ) -> Result<PendingIo> {
        self.dispatch_reads_impl(file_id, ops, buf_len, disk_ends)
    }

    fn dispatch_reads_impl(
        &self,
        file_id: u64,
        ops: &[DiskReadOp],
        buf_len: usize,
        disk_ends: &BTreeMap<usize, u64>,
    ) -> Result<PendingIo> {
        let mut by_disk = vec![Vec::new(); self.io.stats.disks.len()];
        for op in ops {
            validate_op(op.buf_offset, op.len, buf_len, op.shard_offset)?;
            by_disk[self.worker_index(op.disk_idx)?].push(*op);
        }
        self.dispatch(by_disk.into_iter().enumerate().filter_map(|(idx, ops)| {
            (!ops.is_empty()).then_some((
                idx,
                Command::Read(
                    file_id,
                    ops,
                    disk_ends.get(&self.member_ids[idx]).copied().unwrap_or(0),
                ),
            ))
        }))
    }

    pub(crate) fn write_owned(
        &self,
        file_id: u64,
        ops: &[DiskWriteOp],
        data: Arc<Vec<u8>>,
    ) -> Result<()> {
        self.write_batch([(file_id, ops)], data)
    }

    pub(crate) fn dispatch_write_owned_flushed(
        &self,
        file_id: u64,
        ops: &[DiskWriteOp],
        data: Arc<Vec<u8>>,
    ) -> Result<PendingIo> {
        self.dispatch_write_batch([(file_id, ops)], data, true)
    }

    pub(crate) fn write_batch<'a>(
        &self,
        writes: impl IntoIterator<Item = (u64, &'a [DiskWriteOp])>,
        data: Arc<Vec<u8>>,
    ) -> Result<()> {
        self.dispatch_write_batch(writes, data, false)?.finish(|_| {})
    }

    fn dispatch_write_batch<'a>(
        &self,
        writes: impl IntoIterator<Item = (u64, &'a [DiskWriteOp])>,
        data: Arc<Vec<u8>>,
        flush: bool,
    ) -> Result<PendingIo> {
        let mut by_disk = vec![Vec::new(); self.io.stats.disks.len()];
        for (file_id, ops) in writes {
            for op in ops {
                validate_op(op.buf_offset, op.len, data.len(), op.shard_offset)?;
                let jobs: &mut Vec<(u64, Vec<DiskWriteOp>)> =
                    &mut by_disk[self.writable_index(op.disk_idx)?];
                if let Some((_, ops)) = jobs.last_mut().filter(|(id, _)| *id == file_id) {
                    ops.push(*op);
                } else {
                    jobs.push((file_id, vec![*op]));
                }
            }
        }
        self.dispatch(by_disk.into_iter().enumerate().flat_map(|(idx, ops)| {
            let data = &data;
            ops.into_iter()
                .map(move |(id, ops)| (idx, Command::Write(id, ops, Arc::clone(data), flush)))
        }))
    }

    pub(crate) fn delete_shard_batch(&self, ids: &[u64]) -> Result<()> {
        // Limit each worker turn to keep reads responsive and bound I/O timeouts.
        for chunk in ids.chunks(16) {
            if let [id] = chunk {
                self.delete_shards(*id)?;
            } else {
                let batch: Arc<[u64]> = Arc::from(chunk);
                self.all(|_| Command::DeleteBatch(Arc::clone(&batch)))?;
            }
        }
        Ok(())
    }

    pub(crate) fn delete_shard(&self, id: u64, disk: usize) -> Result<()> {
        self.dispatch([(self.writable_index(disk)?, Command::Delete(id))])?
            .finish(|_| {})
    }

    pub(crate) fn truncate_shard(&self, id: u64, disk: usize, size: u64) -> Result<()> {
        if size == 0 {
            return self.delete_shard(id, disk);
        }
        self.dispatch([(self.writable_index(disk)?, Command::Truncate(id, size))])?
            .finish(|_| {})
    }

    pub(crate) fn prepare_compact(
        &self,
        id: u64,
        disk: usize,
        ranges: Vec<CompactRange>,
        cancel: Arc<AtomicBool>,
    ) -> Result<()> {
        self.dispatch([(
            self.writable_index(disk)?,
            Command::PrepareCompact(id, ranges, cancel),
        )])?
        .finish(|_| {})
    }

    pub(crate) fn install_compact(&self, id: u64, disk: usize, expected: u64) -> Result<()> {
        self.dispatch([(
            self.writable_index(disk)?,
            Command::InstallCompact(id, expected),
        )])?
        .finish(|_| {})
    }

    /// Offline maintenance owns the shard exclusively. Copy on the caller's
    /// thread so the copy loop can borrow its cancellation token directly.
    pub(crate) fn prepare_compact_offline(
        &self,
        id: u64,
        disk: usize,
        ranges: &[CompactRange],
        cancel: &AtomicBool,
    ) -> Result<()> {
        check_compact_ranges(ranges)?;
        let index = self.writable_index(disk)?;
        let (send, receive) = mpsc::channel();
        self.dispatch([(index, Command::OpenCompact(id, send))])?
            .finish(|_| {})?;
        self.receive_aux(disk, receive)?
            .copy(ranges, &self.io.stats.disks[index], cancel)
            .map_err(|error| member_io(disk, error))
    }

    pub(crate) fn use_pending_compaction(&self, id: u64, disk: usize, expected: u64) -> Result<()> {
        self.dispatch([(self.worker_index(disk)?, Command::UsePendingCompaction(id, expected))])?
            .finish(|_| {})
    }

    pub(crate) fn discard_compact(&self, id: u64, disk: usize) -> Result<()> {
        self.dispatch([(self.writable_index(disk)?, Command::DiscardCompact(id))])?
            .finish(|_| {})
    }

    pub(crate) fn read_pack(&self, disk: u32, id: u64) -> Result<Vec<u8>> {
        let mut data = Vec::new();
        self.dispatch([(self.worker_index(disk as usize)?, Command::PackRead(id))])?
            .finish(|chunk| data = chunk.data)?;
        Ok(data)
    }

    pub(crate) fn append_parity(&self, disk: u32, bytes: Vec<u8>) -> Result<u64> {
        let (send, receive) = mpsc::channel();
        self.dispatch([(self.writable_index(disk as usize)?, Command::ParityAppend(bytes, send))])?
            .finish(|_| {})?;
        self.receive_aux(disk as usize, receive)
    }

    /// Append nonempty frames in input order and return their offsets after all workers sync.
    /// Empty member batches are skipped. Repeated member IDs are combined in input order.
    /// A failed batch can leave bytes in its parity files. Offsets are returned only on success.
    pub(crate) fn append_parity_batch(
        &self,
        batches: Vec<(usize, Vec<Vec<u8>>)>,
    ) -> Result<BTreeMap<usize, Vec<u64>>> {
        let mut by_member = BTreeMap::<_, Vec<_>>::new();
        for (id, frames) in batches {
            if frames.is_empty() {
                continue;
            }
            if frames.iter().any(Vec::is_empty) {
                return Err(PoolError::InvalidConfig(format!(
                    "empty parity frame for member {id}"
                )));
            }
            match by_member.entry(id) {
                Entry::Vacant(entry) => {
                    entry.insert(frames);
                }
                Entry::Occupied(mut entry) => entry.get_mut().extend(frames),
            }
        }
        if by_member.is_empty() {
            return Ok(BTreeMap::new());
        }

        #[cfg(test)]
        let write_hook = self.parity_batch_write_hook.lock().unwrap().clone();
        let mut commands = Vec::with_capacity(by_member.len());
        let mut receivers = Vec::with_capacity(by_member.len());
        for (id, frames) in by_member {
            let index = self.writable_index(id)?;
            let (reply, receive) = mpsc::channel();
            commands.push((
                index,
                Command::ParityAppendBatch {
                    frames,
                    reply,
                    #[cfg(test)]
                    write_hook: write_hook.clone().map(|hook| (id, hook)),
                },
            ));
            receivers.push((id, receive));
        }

        self.dispatch(commands)?.finish(|_| {})?;
        receivers
            .into_iter()
            .map(|(id, receive)| {
                let offsets = self.receive_aux(id, receive)?;
                Ok((id, offsets))
            })
            .collect()
    }

    pub(crate) fn read_parity(&self, disk: u32, offset: u64, len: usize) -> Result<Vec<u8>> {
        let mut data = Vec::new();
        self.dispatch_parity_read(disk, offset, len)?
            .finish(|chunk| data = chunk.data)?;
        Ok(data)
    }

    pub(crate) fn dispatch_parity_read(&self, disk: u32, offset: u64, len: usize) -> Result<PendingIo> {
        self.dispatch([(self.worker_index(disk as usize)?, Command::ParityRead(offset, len))])
    }

    pub(crate) fn parity_len(&self, disk: u32) -> Result<u64> {
        let (send, recv) = mpsc::channel();
        self.parity_command(disk, Command::ParityLen(send))?;
        self.receive_aux(disk as usize, recv)
    }

    pub(crate) fn delete_parity(&self, disk: u32) -> Result<()> {
        self.parity_command(disk, Command::ParityDelete)
    }

    pub(crate) fn write_parity_compact(&self, disk: u32, bytes: Vec<u8>) -> Result<()> {
        self.parity_command(disk, Command::ParityWriteCompact(bytes))
    }

    pub(crate) fn install_parity_compact(&self, disk: u32) -> Result<()> {
        self.parity_command(disk, Command::ParityInstallCompact)
    }

    pub(crate) fn discard_parity_compact(&self, disk: u32) -> Result<()> {
        self.parity_command(disk, Command::ParityDiscardCompact)
    }

    pub(crate) fn use_pending_parity_compaction(&self, disk: u32) -> Result<()> {
        self.dispatch([(self.worker_index(disk as usize)?, Command::ParityUseCompact)])?
            .finish(|_| {})
    }

    fn parity_command(&self, disk: u32, command: Command) -> Result<()> {
        self.dispatch([(self.writable_index(disk as usize)?, command)])?
            .finish(|_| {})
    }

    pub(crate) fn write_pack(&self, disk: u32, id: u64, data: Arc<Vec<u8>>) -> Result<()> {
        #[cfg(test)]
        if let Some(kind) = self
            .pack_write_test_hook
            .lock()
            .unwrap()
            .clone()
            .and_then(|hook| hook(disk as usize, id))
        {
            return Err(PoolError::Io(io::Error::new(kind, "injected pack write failure")));
        }
        self.store_pack(disk, id, data, false)
    }

    #[cfg(test)]
    pub(crate) fn set_pack_write_test_hook(&self, hook: Option<PackWriteTestHook>) {
        *self.pack_write_test_hook.lock().unwrap() = hook;
    }

    pub(crate) fn repair_pack(&self, disk: u32, id: u64, data: Vec<u8>) -> Result<()> {
        self.store_pack(disk, id, Arc::new(data), true)
    }

    fn store_pack(&self, disk: u32, id: u64, data: Arc<Vec<u8>>, replace: bool) -> Result<()> {
        self.dispatch([(
            self.writable_index(disk as usize)?,
            Command::PackWrite(id, data, replace),
        )])?
        .finish(|_| {})
    }

    pub(crate) fn delete_pack(&self, disk: u32, id: u64) -> Result<()> {
        self.dispatch([(self.worker_index(disk as usize)?, Command::PackDelete(id))])?
            .finish(|_| {})
    }

    pub(crate) fn scan_packs(&self, disk: u32) -> Result<PackScan> {
        let (send, receive) = mpsc::channel();
        self.dispatch([(self.worker_index(disk as usize)?, Command::PackScan(send))])?
            .finish(|_| {})?;
        self.receive_aux(disk as usize, receive)
    }

    fn all(&self, command: impl Fn(usize) -> Command) -> Result<()> {
        self.dispatch(
            (0..self.io.stats.disks.len())
                .filter(|&idx| self.writable[idx])
                .map(|idx| (idx, command(idx))),
        )?
        .finish(|_| {})
    }
}

impl DiskBackend for FsDiskBackend {
    fn execute_reads(&self, file_id: u64, ops: &[DiskReadOp], buf: &mut [u8]) -> Result<()> {
        self.dispatch_reads(file_id, ops, buf.len())?.read_into(buf)
    }

    fn execute_writes(&self, file_id: u64, ops: &[DiskWriteOp], buf: &[u8]) -> Result<()> {
        self.write_owned(file_id, ops, Arc::new(buf.to_vec()))
    }

    fn truncate_shards(&self, file_id: u64, sizes: &[u64]) -> Result<()> {
        if sizes.len() != self.io.stats.disks.len() {
            return Err(PoolError::InvalidConfig(
                "incorrect number of shard sizes".into(),
            ));
        }
        self.all(|idx| {
            if sizes[idx] == 0 {
                Command::Delete(file_id)
            } else {
                Command::Truncate(file_id, sizes[idx])
            }
        })
    }

    fn delete_shards(&self, file_id: u64) -> Result<()> {
        self.all(|_| Command::Delete(file_id))
    }

    fn flush_file(&self, file_id: u64) -> Result<()> {
        self.all(|_| Command::Flush(file_id))
    }

    fn flush_all(&self) -> Result<()> {
        self.all(|_| Command::FlushAll)
    }

    fn shutdown(&self) -> Result<()> {
        self.cancel_retries();
        let handles = self.workers.lock().unwrap().take().unwrap_or_default();
        for WorkerHandle { queue, .. } in &handles {
            let (queue, ready) = &**queue;
            queue.lock().unwrap().closed = true;
            ready.notify_one();
        }
        let mut result = Ok(());
        let started = Instant::now();
        for (index, WorkerHandle { thread, done, .. }) in handles.into_iter().enumerate() {
            if self.io.unresponsive[index].load(Ordering::Acquire) {
                continue;
            }
            let remaining = self.shutdown_timeout().saturating_sub(started.elapsed());
            match done.recv_timeout(remaining) {
                Ok(()) => {
                    if thread.join().is_err() && result.is_ok() {
                        result = Err(worker_stopped());
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    if thread.is_finished() {
                        let _ = thread.join();
                    }
                    if result.is_ok() {
                        result = Err(worker_stopped());
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let id = self.member_ids[index];
                    let reason = "disk worker shutdown timed out";
                    self.mark_member_unresponsive(id, reason);
                    if result.as_ref().err().is_none_or(|error| !is_member_timeout(error)) {
                        result = Err(member_timeout(id, reason));
                    }
                }
            }
        }
        result
    }
}

impl Drop for FsDiskBackend {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

pub(crate) fn member_timeout(member_index: usize, reason: &str) -> PoolError {
    PoolError::MemberDisconnected {
        member_index,
        source: io::Error::new(ErrorKind::TimedOut, reason),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("member {id} I/O error: {source}")]
struct MemberIoError {
    id: usize,
    source: io::Error,
}

pub(crate) fn member_io_with_context(id: usize, source: io::Error) -> PoolError {
    match member_io(id, source) {
        PoolError::Io(source) => PoolError::Io(io::Error::new(
            source.kind(),
            MemberIoError { id, source },
        )),
        error => error,
    }
}

pub(crate) fn is_member_timeout(error: &PoolError) -> bool {
    matches!(error, PoolError::MemberDisconnected { source, .. } if source.kind() == ErrorKind::TimedOut)
}

fn worker_stopped() -> PoolError {
    PoolError::InvalidPoolState("disk worker is stopped".into())
}

fn validate_op(start: usize, len: usize, buf_len: usize, offset: u64) -> Result<()> {
    if start.checked_add(len).is_none_or(|end| end > buf_len)
        || offset.checked_add(len as u64).is_none()
    {
        return Err(PoolError::InvalidConfig("invalid shard operation".into()));
    }
    Ok(())
}

pub fn shard_path(root: &Path, file_id: u64) -> PathBuf {
    path_in_data(&root.join("data"), file_id)
}

fn path_in_data(data_root: &Path, file_id: u64) -> PathBuf {
    data_root
        .join(format!("{:02x}", file_id & 0xff))
        .join(format!("{file_id:016x}.shd"))
}

struct CachedShard {
    file: File,
    writable: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct MemberIdentity {
    pool_id: String,
    member_id: u32,
    data: DataDirectoryIdentity,
}

impl MemberIdentity {
    fn capture(root: &Path, id: u32, pool_id: Option<&str>) -> Result<Option<Self>> {
        let manifest = match File::open(root.join(MANIFEST_NAME)) {
            Ok(file) => read_manifest(file)?,
            Err(error) if pool_id.is_none() && error.kind() == ErrorKind::NotFound => {
                // The low-level backend also serves standalone, manifest-free callers.
                return Ok(None);
            }
            Err(error) => return Err(member_io_with_context(id as usize, error)),
        };
        if manifest.member_id != id || pool_id.is_some_and(|pool| pool != manifest.pool_id) {
            return Err(PoolError::MemberMismatch(format!(
                "expected pool_id {pool_id:?}, member_id {id}; observed pool_id {:?}, member_id {}",
                manifest.pool_id, manifest.member_id
            )));
        }
        Ok(Some(Self {
            pool_id: manifest.pool_id,
            member_id: manifest.member_id,
            data: data_directory_identity(&root.join("data"))
                .map_err(|error| member_io_with_context(id as usize, error))?,
        }))
    }

    fn observe(root: &Path, data_root: &Path) -> Result<Self> {
        // File::open requests only read access and shares read/write on Windows.
        let manifest = read_manifest(File::open(root.join(MANIFEST_NAME))?)?;
        Ok(Self {
            pool_id: manifest.pool_id,
            member_id: manifest.member_id,
            data: data_directory_identity(data_root)?,
        })
    }
}

fn identity_failure(id: usize, message: &str) -> PoolError {
    PoolError::MemberDisconnected {
        member_index: id,
        source: io::Error::new(ErrorKind::InvalidData, message.to_owned()),
    }
}

struct Worker {
    root: PathBuf,
    data_root: PathBuf,
    identity: Option<MemberIdentity>,
    frame_pool: Option<crate::shard_frame::PoolFingerprint>,
    identity_fault: Option<String>,
    reconnect_pending: bool,
    files: LruCache<u64, CachedShard>,
    dirty: HashSet<u64>,
    degraded: bool,
    compact_reads: HashSet<u64>,
    compact_parity: bool,
}

impl Worker {
    fn file(&mut self, id: u64, writable: bool, create: bool) -> io::Result<&File> {
        let reusable = self
            .files
            .peek(&id)
            .is_some_and(|cached| !writable || cached.writable);
        if !reusable {
            let mut path = path_in_data(&self.data_root, id);
            if !writable && self.compact_reads.contains(&id) {
                path.set_extension("shd.compact");
            }
            if create {
                // The existing data root is required even when creating the fan-out directory.
                match fs::create_dir(path.parent().unwrap()) {
                    Ok(()) => sync_parent(path.parent().unwrap())?,
                    Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                    Err(err) => {
                        self.check_data_root()?;
                        return Err(err);
                    }
                }
            }
            let opened = OpenOptions::new()
                .read(true)
                .write(writable)
                .create(create)
                .open(path);
            let file = match opened {
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    self.check_data_root()?;
                    return Err(err);
                }
                result => result?,
            };
            self.files.put(id, CachedShard { file, writable });
        }
        Ok(&self.files.get(&id).unwrap().file)
    }

    fn run_with_retry(
        &mut self,
        command: &Command,
        trace: &mut IoJobTrace<'_>,
        faulted: &AtomicBool,
        control: &RetryControl,
        delays: &[Duration],
    ) -> Result<Vec<ReadChunk>> {
        let id = trace.event.member_id;
        let stats = trace.disk;
        if let Some(reason) = &self.identity_fault {
            let result = Err(identity_failure(id, reason));
            trace.finish(&result);
            return result;
        }
        let mut result = if self.reconnect_pending {
            Err(member_io(id, ErrorKind::NotConnected.into()))
        } else {
            self.run(command, stats, false)
                .map_err(|error| self.map_error(id, error))
        };
        let mut delays = delays.iter();
        while let Err(PoolError::MemberDisconnected { source, .. }) = &result {
            self.reconnect_pending = self.identity.is_some();
            self.files.clear();
            // Reopen handles on recovery and preserve the IDs awaiting sync.
            let dirty = std::mem::take(&mut self.dirty);
            let retry = command.retryable()
                && delays.next().is_some_and(|&delay| {
                    trace.record(IoTracePhase::Retry, Some(source.to_string()));
                    control.wait(delay, faulted)
                });
            self.dirty = dirty;
            if !retry {
                trace.finish(&result);
                if !self.degraded {
                    control.mark_faulted_with_reason(faulted, Some(id as u32), source.to_string());
                }
                return result;
            }
            trace.record(IoTracePhase::Start, None);
            #[cfg(test)]
            if let Some(hook) = &control.before_retry {
                hook();
            }
            if !fs::metadata(&self.data_root).is_ok_and(|meta| meta.is_dir()) {
                continue;
            }
            if let Some(expected) = &self.identity {
                let observed = MemberIdentity::observe(&self.root, &self.data_root);
                match observed {
                    Ok(ref identity) if identity == expected => {}
                    Err(PoolError::Io(ref error))
                        if error.kind() == ErrorKind::NotConnected
                            || crate::error::is_device_disconnect(error) =>
                    {
                        continue;
                    }
                    observed => {
                        let reason = format!(
                            "member identity changed after disconnect: expected {expected:?}, observed {observed:?}"
                        );
                        self.identity_fault = Some(reason.clone());
                        control.identity_faults.lock().unwrap().insert(id);
                        let result = Err(identity_failure(id, &reason));
                        trace.finish(&result);
                        control.mark_faulted_with_reason(faulted, Some(id as u32), reason.as_str());
                        return result;
                    }
                }
            }
            self.reconnect_pending = false;
            result = self
                .run(command, stats, true)
                .map_err(|error| self.map_error(id, error));
        }
        trace.finish(&result);
        result
    }

    fn map_error(&self, id: usize, error: io::Error) -> PoolError {
        if error.kind() == ErrorKind::InvalidData {
            PoolError::InvalidPoolState(error.to_string())
        } else if error.kind() == ErrorKind::NotFound && self.check_data_root().is_err() {
            member_io(id, io::Error::new(ErrorKind::NotConnected, error))
        } else {
            member_io_with_context(id, error)
        }
    }

    fn run(
        &mut self,
        command: &Command,
        stats: &DiskStats,
        retrying: bool,
    ) -> io::Result<Vec<ReadChunk>> {
        match command {
            Command::Read(id, ops, end) => return self.read(*id, ops, stats, *end),
            Command::UsePendingCompaction(id, expected) => {
                self.check_data_root()?;
                let path = path_in_data(&self.data_root, *id);
                let temp = path.with_extension("shd.compact");
                if temp.try_exists()? {
                    if fs::metadata(&temp)?.len() != *expected {
                        return Err(invalid_extent());
                    }
                    self.compact_reads.insert(*id);
                    self.files.pop(id);
                }
            }
            Command::PackRead(id) => {
                let id = *id;
                self.check_data_root()?;
                let data = fs::read(pack_path(&self.root, id))?;
                stats
                    .bytes_read
                    .fetch_add(data.len() as u64, Ordering::Relaxed);
                stats.read_ops.fetch_add(1, Ordering::Relaxed);
                return Ok(vec![ReadChunk {
                    buf_offset: 0,
                    data,
                }]);
            }
            Command::ParityAppend(data, reply) => {
                self.check_data_root()?;
                let offset = append_parity_frame(&self.data_root.join("parity.par"), data)?;
                let _ = reply.send(offset);
            }
            Command::ParityAppendBatch {
                frames,
                reply,
                #[cfg(test)]
                write_hook,
            } => {
                self.check_data_root()?;
                let path = self.data_root.join("parity.par");
                let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
                let mut offset = file.metadata()?.len();
                let mut offsets = Vec::with_capacity(frames.len());
                for frame in frames {
                    #[cfg(test)]
                    if let Some((id, hook)) = write_hook {
                        hook(*id, offsets.len())?;
                    }
                    let end = offset
                        .checked_add(frame.len() as u64)
                        .ok_or(ErrorKind::InvalidInput)?;
                    let started = Instant::now();
                    file.write_all(frame)?;
                    stats
                        .parity_write_us
                        .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                    offsets.push(offset);
                    offset = end;
                }
                let started = Instant::now();
                file.sync_all()?;
                stats
                    .parity_sync_us
                    .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                stats.parity_sync_count.fetch_add(1, Ordering::Relaxed);
                // A previous failed append may have created the file before syncing its parent.
                sync_parent(&path)?;
                let _ = reply.send(offsets);
            }
            Command::ParityRead(offset, len) => {
                self.check_data_root()?;
                let name = if self.compact_parity {
                    "parity.par.compact"
                } else {
                    "parity.par"
                };
                let mut file = File::open(self.data_root.join(name))?;
                file.seek(SeekFrom::Start(*offset))?;
                let mut data = vec![0; *len];
                file.read_exact(&mut data)?;
                return Ok(vec![ReadChunk {
                    buf_offset: 0,
                    data,
                }]);
            }
            Command::ParityLen(reply) => {
                self.check_data_root()?;
                let len = match self.data_root.join("parity.par").metadata() {
                    Ok(meta) => meta.len(),
                    Err(err) if err.kind() == ErrorKind::NotFound => 0,
                    Err(err) => return Err(err),
                };
                let _ = reply.send(len);
            }
            Command::ParityDelete | Command::ParityDiscardCompact => {
                self.check_data_root()?;
                let name = if matches!(command, Command::ParityDelete) {
                    "parity.par"
                } else {
                    "parity.par.compact"
                };
                let path = self.data_root.join(name);
                if path.try_exists()? || retrying {
                    remove_if_present(&path)?;
                    sync_parent(&path)?;
                }
                self.compact_parity = false;
            }
            Command::ParityWriteCompact(data) => {
                self.check_data_root()?;
                let path = self.data_root.join("parity.par.compact");
                let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
                file.write_all(data)?;
                file.sync_all()?;
                sync_parent(&path)?;
            }
            Command::ParityInstallCompact => {
                self.check_data_root()?;
                let path = self.data_root.join("parity.par");
                let compact = self.data_root.join("parity.par.compact");
                if compact.try_exists()? {
                    rename_durable(&compact, &path, true)?;
                }
                sync_parent(&path)?;
                self.compact_parity = false;
            }
            Command::ParityUseCompact => {
                self.check_data_root()?;
                self.compact_parity = self.data_root.join("parity.par.compact").try_exists()?;
            }
            Command::PackWrite(id, data, replace) => {
                let id = *id;
                self.check_data_root()?;
                let path = pack_path(&self.root, id);
                match write_atomic(&path, data, *replace) {
                    Err(err) if retrying && err.kind() == ErrorKind::AlreadyExists => {
                        // The replacement may have reached its final path before
                        // the disconnect interrupted the directory sync.
                        if fs::read(&path)?.as_slice() != data.as_slice() {
                            return Err(err);
                        }
                        sync_atomic_parents(&path)?;
                    }
                    result => result?,
                }
                stats
                    .bytes_written
                    .fetch_add(data.len() as u64, Ordering::Relaxed);
                stats.write_ops.fetch_add(1, Ordering::Relaxed);
            }
            Command::PackDelete(id) => {
                let id = *id;
                self.check_data_root()?;
                let path = pack_path(&self.root, id);
                if path.try_exists()? {
                    remove_if_present(&path)?;
                    sync_parent(&path)?;
                } else if retrying && path.parent().unwrap().try_exists()? {
                    sync_parent(&path)?;
                }
            }
            Command::PackScan(send) => {
                self.check_data_root()?;
                let _ = send.send(scan_pack_files(&self.root)?);
            }
            Command::PrepareCompact(id, ranges, cancel) => {
                check_compact_ranges(ranges)?;
                self.open_compact(*id)?.copy(ranges, stats, cancel)?
            }
            Command::OpenCompact(id, send) => {
                let _ = send.send(self.open_compact(*id)?);
            }
            Command::InstallCompact(id, expected) => self.install_compact(*id, *expected)?,
            Command::DiscardCompact(id) => {
                let id = *id;
                self.check_data_root()?;
                if self.compact_reads.contains(&id) {
                    self.files.pop(&id);
                }
                let temp = path_in_data(&self.data_root, id).with_extension("shd.compact");
                if temp.try_exists()? {
                    remove_if_present(&temp)?;
                    sync_parent(&temp)?;
                }
                self.compact_reads.remove(&id);
            }
            Command::Write(id, ops, data, flush) => {
                let id = *id;
                self.check_data_root()?;
                self.dirty.insert(id);
                let file = self.file(id, true, true)?;
                for op in ops {
                    let mut data = &data[op.buf_offset..op.buf_offset + op.len];
                    let mut offset = op.shard_offset;
                    while !data.is_empty() {
                        let started = Instant::now();
                        let n = match write_positioned(file, data, offset) {
                            Ok(0) => return Err(ErrorKind::WriteZero.into()),
                            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                            result => result?,
                        };
                        stats
                            .shard_write_us
                            .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                        stats.bytes_written.fetch_add(n as u64, Ordering::Relaxed);
                        stats.write_ops.fetch_add(1, Ordering::Relaxed);
                        offset += n as u64;
                        data = &data[n..];
                    }
                }
                if *flush {
                    self.flush(id, stats)?;
                }
            }
            Command::Truncate(id, size) => {
                let id = *id;
                self.check_data_root()?;
                match self.file(id, true, false) {
                    Ok(file) => {
                        // Never extend a sparse backing shard during logical shrink.
                        if file.metadata()?.len() > *size {
                            let truncated = file.set_len(*size);
                            self.dirty.insert(id);
                            truncated?;
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(err),
                }
            }
            Command::Delete(id) => {
                self.check_data_root()?;
                self.delete_local_shard(*id, retrying)?;
            }
            Command::DeleteBatch(ids) => {
                self.check_data_root()?;
                for &id in ids.iter() {
                    self.delete_local_shard(id, retrying)?;
                }
                // A detached volume can otherwise look like a batch of missing files.
                self.check_data_root()?;
            }
            Command::Flush(id) => {
                self.check_data_root()?;
                self.flush(*id, stats)?;
            }
            Command::FlushAll => {
                self.check_data_root()?;
                let ids: Vec<_> = self.dirty.iter().copied().collect();
                for id in ids {
                    self.flush(id, stats)?;
                }
            }
        }
        Ok(Vec::new())
    }

    fn delete_local_shard(&mut self, id: u64, retrying: bool) -> io::Result<()> {
        self.files.pop(&id);
        let path = path_in_data(&self.data_root, id);
        if path.try_exists()? {
            remove_if_present(&path)?;
            sync_parent(&path)?;
        } else if retrying && path.parent().unwrap().try_exists()? {
            sync_parent(&path)?;
        }
        self.dirty.remove(&id);
        Ok(())
    }

    fn check_data_root(&self) -> io::Result<()> {
        fs::metadata(&self.data_root).map(|_| ()).map_err(|err| {
            if err.kind() == ErrorKind::NotFound {
                io::Error::new(ErrorKind::NotConnected, err)
            } else {
                err
            }
        })
    }

    fn flush(&mut self, id: u64, stats: &DiskStats) -> io::Result<()> {
        if self.dirty.contains(&id) {
            let file = self.file(id, true, false)?;
            let started = Instant::now();
            file.sync_all()?;
            stats
                .shard_sync_us
                .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
            stats.shard_sync_count.fetch_add(1, Ordering::Relaxed);
            sync_parent(&path_in_data(&self.data_root, id))?;
            self.dirty.remove(&id);
        }
        Ok(())
    }

    fn read(
        &mut self,
        id: u64,
        ops: &[DiskReadOp],
        stats: &DiskStats,
        required_end: u64,
    ) -> io::Result<Vec<ReadChunk>> {
        self.check_data_root()?;
        let frame_pool = self.frame_pool;
        let file = match self.file(id, false, false) {
            Ok(file) => Some(file),
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(err),
        };
        let exact = required_end != 0;
        if exact
            && file
                .map(File::metadata)
                .transpose()?
                .is_none_or(|info| info.len() < required_end)
        {
            return Err(invalid_extent());
        }
        let mut chunks = Vec::with_capacity(ops.len());
        for op in ops {
            let mut data = vec![0; op.len];
            if let Some(file) = file {
                let mut filled = 0;
                while filled < data.len() {
                    let count = match read_positioned(
                        file,
                        &mut data[filled..],
                        op.shard_offset + filled as u64,
                    ) {
                        Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                        result => result?,
                    };
                    stats.read_ops.fetch_add(1, Ordering::Relaxed);
                    stats.bytes_read.fetch_add(count as u64, Ordering::Relaxed);
                    if count == 0 {
                        break;
                    }
                    filled += count;
                }
                if exact && filled != data.len() {
                    return Err(invalid_extent());
                }
                if let Some(pool) = frame_pool.filter(|_| exact) {
                    crate::shard_frame::check_frame_pool(&data, id, pool)?;
                }
            }
            chunks.push(ReadChunk {
                buf_offset: op.buf_offset,
                data,
            });
        }
        Ok(chunks)
    }
    fn open_compact(&self, id: u64) -> io::Result<CompactFiles> {
        self.check_data_root()?;
        let path = path_in_data(&self.data_root, id);
        let temp = path.with_extension("shd.compact");
        let source = File::open(&path)?;
        let target = File::create(&temp)?;
        Ok(CompactFiles { source, target, temp })
    }

    fn install_compact(&mut self, id: u64, expected: u64) -> io::Result<()> {
        self.check_data_root()?;
        self.files.pop(&id);
        let path = path_in_data(&self.data_root, id);
        let temp = path.with_extension("shd.compact");
        if temp.try_exists()? {
            if fs::metadata(&temp)?.len() != expected {
                return Err(invalid_extent());
            }
            rename_durable(&temp, &path, true)?;
        }
        if fs::metadata(&path)?.len() != expected {
            return Err(invalid_extent());
        }
        OpenOptions::new().write(true).open(&path)?.sync_all()?;
        sync_parent(&path)?;
        self.compact_reads.remove(&id);
        Ok(())
    }
}

struct CompactFiles {
    source: File,
    target: File,
    temp: PathBuf,
}

fn check_compact_ranges(ranges: &[CompactRange]) -> io::Result<()> {
    let header_len = crate::shard_frame::STRIPE_HEADER_LEN as u64;
    if ranges.iter().any(|range| {
        let framed = range.payload_crc.is_some() || range.write_gen.is_some();
        (framed && range.len < header_len)
            || (range.write_gen.is_some() && range.payload_crc.is_none())
    }) {
        return Err(invalid_extent());
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    pub(crate) static COMPACT_CHUNK_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        std::cell::RefCell::new(None);
}

impl CompactFiles {
    fn copy(
        mut self,
        ranges: &[CompactRange],
        stats: &DiskStats,
        cancel: &AtomicBool,
    ) -> io::Result<()> {
        let header_len = crate::shard_frame::STRIPE_HEADER_LEN;
        let mut buffer = vec![0; 256 * 1024];
        // The CRC covers the stored payload, so changing the generation leaves it valid.
        for range in ranges {
            let mut prefix = if range.payload_crc.is_some() {
                header_len
            } else {
                0
            };
            self.source.seek(SeekFrom::Start(range.offset))?;
            let mut remaining = range.len;
            let mut crc = !0;
            while remaining != 0 {
                if cancel.load(Ordering::Acquire) {
                    return Err(ErrorKind::Interrupted.into());
                }
                let count = remaining.min(buffer.len() as u64) as usize;
                if count < prefix {
                    return Err(invalid_extent());
                }
                let chunk = &mut buffer[..count];
                self.source.read_exact(chunk)?;
                if prefix != 0 {
                    if let Some(gen) = range.write_gen {
                        crate::shard_frame::set_header_write_gen(&mut chunk[..prefix], gen);
                    }
                }
                self.target.write_all(chunk)?;
                if range.payload_crc.is_some() {
                    crc = crate::pack::crc32_update(crc, &chunk[prefix..]);
                }
                prefix = 0;
                stats.bytes_read.fetch_add(count as u64, Ordering::Relaxed);
                stats
                    .bytes_written
                    .fetch_add(count as u64, Ordering::Relaxed);
                stats.read_ops.fetch_add(1, Ordering::Relaxed);
                stats.write_ops.fetch_add(1, Ordering::Relaxed);
                remaining -= count as u64;
                #[cfg(test)]
                COMPACT_CHUNK_HOOK.with_borrow_mut(|hook| {
                    if let Some(hook) = hook {
                        hook();
                    }
                });
            }
            if range.payload_crc.is_some_and(|expected| expected != !crc) {
                return Err(io::Error::new(ErrorKind::InvalidData, "stripe CRC32 mismatch"));
            }
        }
        self.target.sync_all()?;
        sync_parent(&self.temp)
    }
}

fn invalid_extent() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "missing or truncated USB extent")
}

fn scan_pack_files(root: &Path) -> io::Result<PackScan> {
    let mut scan = PackScan {
        ids: Vec::new(),
        temporary: Vec::new(),
    };
    let buckets = match fs::read_dir(root.join("packs")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(scan),
        Err(error) => return Err(error),
    };
    for bucket in buckets {
        let bucket = bucket?;
        if !bucket.file_type()?.is_dir() {
            continue;
        }
        for file in fs::read_dir(bucket.path())? {
            let file = file?;
            if !file.file_type()?.is_file() {
                continue;
            }
            let name = file.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.ends_with(".pak.tmp") {
                scan.temporary.push(file.path());
            } else if let Some(id) = name
                .strip_suffix(".pak")
                .and_then(|stem| u64::from_str_radix(stem, 16).ok())
                .filter(|&id| file.path() == pack_path(root, id))
            {
                scan.ids.push(id);
            }
        }
    }
    Ok(scan)
}

pub(crate) fn append_parity_frame(path: &Path, data: &[u8]) -> io::Result<u64> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    let offset = file.metadata()?.len();
    file.write_all(data)?;
    file.sync_all()?;
    sync_parent(path)?;
    Ok(offset)
}

pub(crate) fn write_atomic(path: &Path, data: &[u8], replace: bool) -> io::Result<()> {
    let parent = path.parent().unwrap();
    fs::create_dir_all(parent)?;
    if !replace && path.try_exists()? {
        return Err(ErrorKind::AlreadyExists.into());
    }
    let mut temp = path.as_os_str().to_os_string();
    temp.push(".tmp");
    let temp = PathBuf::from(temp);
    remove_if_present(&temp)?;
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        file.write_all(data)?;
        file.sync_all()?;
        drop(file);
        rename_durable(&temp, path, replace)?;
        sync_atomic_parents(path)
    })();
    if result.is_err() {
        let _ = remove_if_present(&temp);
    }
    result
}

fn sync_atomic_parents(path: &Path) -> io::Result<()> {
    let parent = path.parent().unwrap();
    sync_parent(path)?;
    sync_parent(parent)?;
    if let Some(grandparent) = parent.parent().filter(|p| p.parent().is_some()) {
        sync_parent(grandparent)?;
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(path.parent().unwrap())?.sync_all()
}

#[cfg(windows)]
pub(crate) fn sync_parent(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) fn rename_durable(from: &Path, to: &Path, _replace: bool) -> io::Result<()> {
    fs::rename(from, to)
}

#[cfg(windows)]
pub(crate) fn rename_durable(from: &Path, to: &Path, replace: bool) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    };
    let from: Vec<_> = from.as_os_str().encode_wide().chain([0]).collect();
    let to: Vec<_> = to.as_os_str().encode_wide().chain([0]).collect();
    let flags = MOVEFILE_WRITE_THROUGH
        | if replace {
            MOVEFILE_REPLACE_EXISTING
        } else {
            0
        };
    // Both paths stay in the same directory and their buffers are NUL-terminated.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), flags) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) fn read_positioned(file: &File, data: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_read(data, offset)
}

#[cfg(windows)]
pub(crate) fn write_positioned(file: &File, data: &[u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_write(data, offset)
}

#[cfg(unix)]
pub(crate) fn read_positioned(file: &File, data: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.read_at(data, offset)
}

#[cfg(unix)]
pub(crate) fn write_positioned(file: &File, data: &[u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.write_at(data, offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flight_recorder_overwrites_oldest_events_in_order() {
        let recorder = IoFlightRecorder::with_capacity(3);
        for id in 0..5 {
            recorder.record(IoTraceEvent::new(id, None));
        }
        let snapshot = recorder.snapshot();
        assert!(snapshot.events.iter().map(|event| event.member_id).eq(2..5));
        assert!(snapshot
            .events
            .windows(2)
            .all(|events| events[0].seq < events[1].seq));
        assert_eq!(DEFAULT_IO_FLIGHT_CAPACITY, 65_536);
        #[cfg(target_pointer_width = "64")]
        assert!((8..=10).contains(
            &(DEFAULT_IO_FLIGHT_CAPACITY * std::mem::size_of::<StoredIoTraceEvent>() / (1024 * 1024))
        ));
    }

    #[test]
    fn flight_recorder_traces_member_write_and_read() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("data")).unwrap();
        let backend = FsDiskBackend::new_with_members(&[(3, dir.path().to_path_buf())]).unwrap();
        backend.set_hub_write_limits(BTreeMap::from([(3, 9)]), BTreeMap::from([(9, 1)]));
        backend
            .dispatch_write_owned_flushed(
                5,
                &[DiskWriteOp {
                    disk_idx: 3,
                    shard_offset: 10,
                    buf_offset: 0,
                    len: 2,
                }],
                Arc::new(vec![1, 2]),
            )
            .unwrap()
            .finish_write()
            .unwrap();
        let mut buf = [0; 2];
        backend
            .execute_reads(
                5,
                &[DiskReadOp {
                    disk_idx: 3,
                    shard_offset: 10,
                    buf_offset: 0,
                    len: 2,
                }],
                &mut buf,
            )
            .unwrap();
        assert_eq!(buf, [1, 2]);

        let snapshot = backend.io_flight_snapshot();
        assert!(snapshot.in_flight.is_empty());
        assert_eq!(snapshot.events.len(), 6);
        for (events, op, priority, sync) in [
            (&snapshot.events[..3], "write", "bg", true),
            (&snapshot.events[3..], "read", "rt", false),
        ] {
            let [enqueue, start, done] = events else {
                unreachable!()
            };
            assert_eq!(
                [enqueue.phase, start.phase, done.phase],
                [
                    IoTracePhase::Enqueue,
                    IoTracePhase::Start,
                    IoTracePhase::Done
                ]
            );
            assert_eq!(
                [
                    enqueue.active_members_mask,
                    start.active_members_mask,
                    done.active_members_mask
                ],
                [0, 1 << 3, 0]
            );
            assert_eq!(
                [
                    enqueue.hub_active_members_mask,
                    start.hub_active_members_mask,
                    done.hub_active_members_mask
                ],
                [0, 1 << 3, 0]
            );
            for event in events {
                assert_eq!(
                    (event.member_id, event.hub_id, event.op, event.priority),
                    (3, Some(9), op, priority)
                );
                assert_eq!(
                    (
                        event.file_id,
                        event.offset,
                        event.bytes,
                        event.op_count,
                        event.sync
                    ),
                    (Some(5), Some(10), 2, 1, sync)
                );
                assert_eq!(event.pending_ops, 1);
                assert!(event.detail.is_none());
            }
        }
        let text = snapshot.format_text();
        assert!(text.contains("[IN-FLIGHT AT FAULT]"));
        assert!(text.contains("[MEMBER SUMMARY]"));
        assert!(text.contains("[RECENT EVENTS]"));
        assert!(text.contains("completed_ops=2 errors=0 timeouts=0"));
        assert!(text.contains("read_bytes=2 write_bytes=2"));
        assert!(text.contains("active=[m3] hub_active=[m3]"));
    }

    #[test]
    fn flight_recorder_freezes_timed_out_member_before_worker_returns() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("data")).unwrap();
        let faulted = Arc::new(AtomicBool::new(false));
        let backend = FsDiskBackend::with_members_and_speed_limit(
            &[(3, dir.path().to_path_buf(), MemberState::Active)],
            Arc::clone(&faulted),
            vec![],
            BTreeSet::new(),
            vec![false],
            UsbSpeedLimitConfig::default(),
            None,
            Duration::from_millis(50),
            &[],
        )
        .unwrap();
        backend.set_hub_write_limits(BTreeMap::from([(3, 9)]), BTreeMap::new());
        let (started, entered) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let blocked = Mutex::new(blocked);
        *backend.write_test_hook.lock().unwrap() = Some(Arc::new(move |_, _| {
            started.send(()).unwrap();
            let _ = blocked.lock().unwrap().recv_timeout(Duration::from_secs(5));
        }));
        let pending = backend
            .dispatch_write_owned_flushed(
                5,
                &[DiskWriteOp {
                    disk_idx: 3,
                    shard_offset: 10,
                    buf_offset: 0,
                    len: 2,
                }],
                Arc::new(vec![1, 2]),
            )
            .unwrap();
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(is_member_timeout(&pending.finish_write().unwrap_err()));
        assert!(faulted.load(Ordering::Acquire));
        let frozen = backend.io_flight_snapshot();
        assert_eq!(frozen.fault_reason.as_deref(), Some("member I/O timed out"));
        assert!(frozen.events.iter().map(|event| event.phase).eq([
            IoTracePhase::Enqueue,
            IoTracePhase::Start,
            IoTracePhase::Timeout,
        ]));
        let timeout = frozen.events.last().unwrap();
        assert_eq!(timeout.detail.as_deref(), frozen.fault_reason.as_deref());
        assert_eq!(timeout.active_members_mask, 1 << 3);
        assert_eq!(timeout.hub_active_members_mask, 1 << 3);
        let [io] = frozen.in_flight.as_slice() else {
            panic!("one blocked write expected")
        };
        assert_eq!(
            (io.member_id, io.hub_id, io.file_id, io.offset, io.bytes),
            (3, Some(9), Some(5), Some(10), 2)
        );
        assert_eq!(io.elapsed_ms, timeout.io_ms);
        assert!(io.elapsed_ms > 0);
        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while backend.stats().disks[0].pending_ops != 0 {
            assert!(
                Instant::now() < deadline,
                "worker did not complete released I/O"
            );
            thread::sleep(Duration::from_millis(1));
        }
        backend.mark_faulted();
        assert_eq!(backend.io_flight_snapshot(), frozen);
    }

    fn run_test_worker(
        worker: &mut Worker,
        id: usize,
        command: &Command,
        disk: &DiskStats,
        faulted: &AtomicBool,
        control: &RetryControl,
        delays: &[Duration],
    ) -> Result<Vec<ReadChunk>> {
        let mut trace = IoJobTrace {
            recorder: &control.recorder,
            disk,
            event: command.trace_event(id, None),
        };
        trace.record(IoTracePhase::Start, None);
        worker.run_with_retry(command, &mut trace, faulted, control, delays)
    }

    fn with_hub_writes(
        groups: BTreeMap<u32, u32>,
        limits: BTreeMap<u32, usize>,
        check: impl FnOnce(&FsDiskBackend, &mpsc::Receiver<u32>, &BTreeMap<u32, mpsc::Sender<()>>),
    ) {
        let ids = [3, 8, 13, 21, 34];
        let dir = tempfile::tempdir().unwrap();
        let members = ids.map(|id| {
            let root = dir.path().join(id.to_string());
            fs::create_dir_all(root.join("data")).unwrap();
            (id, root)
        });
        let backend = FsDiskBackend::new_with_members(&members).unwrap();
        backend.set_hub_write_limits(groups, limits);

        let (entered, entries) = mpsc::channel();
        let mut resume = BTreeMap::new();
        let mut pauses = BTreeMap::new();
        for id in ids {
            let (sender, receiver) = mpsc::channel();
            resume.insert(id, sender);
            pauses.insert(id, Mutex::new(receiver));
        }
        *backend.write_test_hook.lock().unwrap() = Some(Arc::new(move |id, _| {
            let _ = entered.send(id);
            let _ = pauses[&id].lock().unwrap().recv_timeout(Duration::from_secs(10));
        }));

        let ops = ids.map(|id| DiskWriteOp {
            disk_idx: id as usize,
            shard_offset: 0,
            buf_offset: 0,
            len: 1,
        });
        let pending = backend
            .dispatch_write_owned_flushed(1, &ops, Arc::new(vec![7]))
            .unwrap();
        check(&backend, &entries, &resume);
        drop(resume);
        pending.finish(|_| {}).unwrap();
        backend.shutdown().unwrap();
    }

    fn next_hub_write(entries: &mpsc::Receiver<u32>) -> u32 {
        entries.recv_timeout(Duration::from_secs(3)).unwrap()
    }

    fn assert_no_more_hub_writes(entries: &mpsc::Receiver<u32>) {
        assert_eq!(
            entries.recv_timeout(Duration::from_millis(150)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
    }

    #[test]
    fn hub_write_limits_four_members_and_allows_direct_member() {
        with_hub_writes(
            BTreeMap::from([(3, 1), (8, 1), (13, 1), (21, 1)]),
            BTreeMap::from([(1, UNPOWERED_HUB_MAX_CONCURRENT_WRITES)]),
            |backend, entries, resume| {
                let mut active: BTreeSet<_> = (0..3).map(|_| next_hub_write(entries)).collect();
                assert!(active.remove(&34), "direct member must be able to write");
                assert_eq!(active.len(), 2);
                assert_no_more_hub_writes(entries);

                let deadline = Instant::now() + Duration::from_secs(3);
                let waiting = loop {
                    let waiting: Vec<_> = backend
                        .io_flight_snapshot()
                        .events
                        .into_iter()
                        .filter(|event| event.phase == IoTracePhase::HubWaitStart)
                        .collect();
                    if waiting.len() == 2 {
                        break waiting;
                    }
                    assert!(Instant::now() < deadline, "missing hub wait events");
                    thread::sleep(Duration::from_millis(1));
                };
                let same_hub_mask = active.iter().fold(0, |mask, &id| mask | (1u64 << id));
                for event in waiting {
                    assert_eq!(event.hub_active_members_mask, same_hub_mask);
                    assert_eq!(event.active_members_mask & !(1 << 34), same_hub_mask);
                }

                resume[&active.pop_first().unwrap()].send(()).unwrap();
                let resumed = next_hub_write(entries);
                assert!(active.insert(resumed));
                let snapshot = backend.io_flight_snapshot();
                assert!(snapshot.events.iter().any(|event| {
                    event.member_id == resumed as usize && event.phase == IoTracePhase::HubWaitDone
                }));
                assert_no_more_hub_writes(entries);

                resume[&active.pop_first().unwrap()].send(()).unwrap();
                assert!(active.insert(next_hub_write(entries)));
            },
        );
    }

    #[test]
    fn hub_write_limits_are_independent_between_hubs() {
        with_hub_writes(
            BTreeMap::from([(3, 1), (8, 1), (13, 2), (21, 2)]),
            BTreeMap::from([(1, 2), (2, 2)]),
            |_, entries, _| {
                let active: BTreeSet<_> = (0..5).map(|_| next_hub_write(entries)).collect();
                assert_eq!(active, BTreeSet::from([3, 8, 13, 21, 34]));
            },
        );
    }

    #[test]
    fn hub_write_waiters_resume_when_runtime_limits_are_cleared() {
        with_hub_writes(
            BTreeMap::from([(3, 1), (8, 1), (13, 1), (21, 1)]),
            BTreeMap::from([(1, 2)]),
            |backend, entries, _| {
                let mut active: BTreeSet<_> = (0..3).map(|_| next_hub_write(entries)).collect();
                assert!(active.contains(&34));
                assert_no_more_hub_writes(entries);

                backend.set_hub_write_limits(BTreeMap::new(), BTreeMap::new());
                active.insert(next_hub_write(entries));
                active.insert(next_hub_write(entries));
                assert_eq!(active, BTreeSet::from([3, 8, 13, 21, 34]));
            },
        );
    }

    #[test]
    fn hub_write_limits_recount_active_members_after_reconfiguration() {
        let limiter = HubWriteLimiter::default();
        let faulted = AtomicBool::new(false);
        let unresponsive = AtomicBool::new(false);
        limiter.set_limits(BTreeMap::from([(3, 1)]), BTreeMap::from([(1, 2)]));
        let first = limiter.begin_write(3, &faulted, &unresponsive, |_| {}).unwrap();
        let previously_unlimited = limiter.begin_write(8, &faulted, &unresponsive, |_| {}).unwrap();

        limiter.set_limits(
            BTreeMap::from([(3, 2), (8, 2), (13, 1), (21, 2)]),
            BTreeMap::from([(1, 1), (2, 2)]),
        );
        assert_eq!(limiter.state.lock().unwrap().in_flight, BTreeMap::from([(2, 2)]));
        let other_hub = limiter.begin_write(13, &faulted, &unresponsive, |_| {}).unwrap();
        drop(first);
        let new_write = limiter.begin_write(21, &faulted, &unresponsive, |_| {}).unwrap();
        assert_eq!(limiter.state.lock().unwrap().in_flight, BTreeMap::from([(1, 1), (2, 2)]));
        drop((previously_unlimited, other_hub, new_write));
        assert!(limiter.state.lock().unwrap().in_flight.is_empty());
    }

    #[test]
    fn parity_batch_appends_on_three_members_in_parallel() {
        let dirs = [(); 3].map(|_| {
            let dir = tempfile::tempdir().unwrap();
            fs::create_dir(dir.path().join("data")).unwrap();
            dir
        });
        let backend = FsDiskBackend::new_with_retry_delays(
            &dirs.each_ref().map(|dir| dir.path().to_path_buf()),
            vec![],
        )
        .unwrap();
        let delays = [450, 250, 250].map(Duration::from_millis);
        *backend.parity_batch_write_hook.lock().unwrap() = Some(Arc::new(move |id, _| {
            thread::sleep(delays[id]);
            Ok(())
        }));

        let start = Instant::now();
        let offsets = backend
            .append_parity_batch(vec![(0, vec![vec![1]]), (1, vec![vec![2]]), (2, vec![vec![3]])])
            .unwrap();
        let elapsed = start.elapsed();
        let serial_delay: Duration = delays.into_iter().sum();
        eprintln!(
            "parity batch: {elapsed:.3?}, longest delay: {:?}, sequential delays: {serial_delay:?}",
            delays[0]
        );
        assert!(elapsed >= delays[0] && elapsed < serial_delay, "unexpected elapsed time {elapsed:?}");
        assert_eq!(
            offsets,
            BTreeMap::from([(0, vec![0]), (1, vec![0]), (2, vec![0])])
        );
        for (id, dir) in dirs.iter().enumerate() {
            assert_eq!(
                fs::read(dir.path().join("data/parity.par")).unwrap(),
                [id as u8 + 1]
            );
        }
    }

    #[test]
    fn parity_batch_preserves_frame_offsets_and_bytes() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("data")).unwrap();
        let backend = FsDiskBackend::new_with_members(&[(7, dir.path().to_path_buf())]).unwrap();

        assert_eq!(backend.append_parity(7, b"prior".to_vec()).unwrap(), 0);
        let offsets = backend
            .append_parity_batch(vec![
                (7, vec![b"abc".to_vec(), b"d".to_vec()]),
                (9, vec![]),
                (7, vec![b"ef".to_vec()]),
            ])
            .unwrap();
        assert_eq!(offsets, BTreeMap::from([(7, vec![5, 8, 9])]));
        assert!(matches!(
            backend.append_parity_batch(vec![(7, vec![b"extra".to_vec(), vec![]])]),
            Err(PoolError::InvalidConfig(_))
        ));
        assert_eq!(
            fs::read(dir.path().join("data/parity.par")).unwrap(),
            b"priorabcdef"
        );
    }

    #[test]
    fn parity_batch_returns_write_error_without_retrying_partial_batch() {
        let failed = tempfile::tempdir().unwrap();
        let healthy = tempfile::tempdir().unwrap();
        let roots = [failed.path().to_path_buf(), healthy.path().to_path_buf()];
        for root in &roots {
            fs::create_dir(root.join("data")).unwrap();
        }
        let backend = FsDiskBackend::new_with_retry_delays(&roots, vec![Duration::ZERO]).unwrap();
        *backend.parity_batch_write_hook.lock().unwrap() = Some(Arc::new(|id, frame_index| {
            if id == 0 && frame_index == 1 {
                return Err(io::Error::new(
                    ErrorKind::NotConnected,
                    "injected parity write failure",
                ));
            }
            Ok(())
        }));

        let result = backend.append_parity_batch(vec![
            (0, vec![b"first".to_vec(), b"fail".to_vec(), b"later".to_vec()]),
            (1, vec![b"healthy".to_vec()]),
        ]);
        assert!(matches!(
            result,
            Err(PoolError::MemberDisconnected {
                member_index: 0,
                ..
            })
        ));
        assert_eq!(fs::read(roots[0].join("data/parity.par")).unwrap(), b"first");
        assert_eq!(fs::read(roots[1].join("data/parity.par")).unwrap(), b"healthy");
    }

    #[test]
    fn pack_worker_samples_throughput_only_when_bytes_transfer() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("data")).unwrap();
        let backend = FsDiskBackend::new_with_retry_delays(&[dir.path().to_path_buf()], vec![])
            .unwrap();
        assert!(backend.read_pack(0, 1).is_err());
        assert_eq!(backend.stats().disks[0].read_throughput_ewma_bps, 0);
        let data = Arc::new(vec![0x57; 4096]);
        backend.write_pack(0, 1, Arc::clone(&data)).unwrap();
        assert_eq!(backend.read_pack(0, 1).unwrap(), *data);
        let stats = backend.stats();
        assert!(stats.disks[0].write_throughput_ewma_bps > 0);
        assert!(stats.disks[0].read_throughput_ewma_bps > 0);
        backend.shutdown().unwrap();
    }

    // A surviving mount folder can still return NotFound from pack I/O after its data root disappears.
    #[test]
    fn pack_commands_distinguish_a_missing_pack_from_a_missing_data_root() {
        let dir = tempfile::tempdir().unwrap();
        let mut worker = Worker {
            root: dir.path().to_path_buf(),
            data_root: dir.path().join("data"),
            identity: None,
            frame_pool: None,
            identity_fault: None,
            reconnect_pending: false,
            files: LruCache::unbounded(),
            dirty: HashSet::new(),
            degraded: false,
            compact_reads: HashSet::new(),
            compact_parity: false,
        };
        fs::create_dir(&worker.data_root).unwrap();
        let stats = DiskStats::default();
        let faulted = AtomicBool::new(false);
        let control = RetryControl::default();
        let read = Command::PackRead(1);
        let write = Command::PackWrite(1, Arc::new(vec![7]), false);
        assert!(matches!(
            run_test_worker(&mut worker, 2, &read, &stats, &faulted, &control, &[]),
            Err(PoolError::Io(error)) if error.kind() == ErrorKind::NotFound
        ));
        assert!(!faulted.load(Ordering::Acquire));

        // Hold the pack read's raw error until the data root vanishes, as in a mid-command detach.
        let Err(pack_error) = worker.run(&read, &stats, false) else {
            panic!("reading an absent pack must fail");
        };
        fs::remove_dir(&worker.data_root).unwrap();
        assert!(matches!(
            worker.map_error(2, pack_error),
            PoolError::MemberDisconnected { member_index: 2, source }
                if source.kind() == ErrorKind::NotConnected
        ));
        for command in [read, write] {
            assert!(matches!(
                run_test_worker(&mut worker, 2, &command, &stats, &faulted, &control, &[]),
                Err(PoolError::MemberDisconnected {
                    member_index: 2,
                    ..
                })
            ));
        }
        assert!(faulted.load(Ordering::Acquire));
        assert!(worker.root.is_dir());
    }

    #[derive(Clone, Copy)]
    enum ReconnectedMember {
        Original,
        OtherMember,
        ReplacedData,
    }

    fn check_reconnected_member(replacement: ReconnectedMember) {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("original"), dir.path().join("other")];
        let manifest = crate::PoolEngine::init(
            &roots,
            crate::PoolInitOptions {
                meta_dir: Some(dir.path().join("meta")),
                ..Default::default()
            },
        ).unwrap();
        let root = &roots[0];
        let id = read_manifest(File::open(root.join(MANIFEST_NAME)).unwrap()).unwrap().member_id;
        let observed_other = read_manifest(File::open(roots[1].join(MANIFEST_NAME)).unwrap()).unwrap();
        assert_ne!(observed_other.member_id, id);
        let root_data = root.join("data");
        let parked = dir.path().join("parked");
        let identity = MemberIdentity::capture(root, id, Some(&manifest.pool_id)).unwrap();
        let mut worker = Worker {
            root: root.clone(),
            data_root: root_data.clone(),
            identity,
            identity_fault: None,
            frame_pool: None,
            reconnect_pending: false,
            files: LruCache::unbounded(),
            dirty: HashSet::new(),
            degraded: false,
            compact_reads: HashSet::new(),
            compact_parity: false,
        };
        // Real reconnects reopen the manifest while the old lock handle is still held.
        let _lock = (!matches!(replacement, ReconnectedMember::OtherMember))
            .then(|| crate::pool::hold_manifest(&root.join(MANIFEST_NAME)).unwrap());
        fs::rename(&root_data, &parked).unwrap();
        let file = 47;
        let target = shard_path(root, file);
        let control = RetryControl {
            before_retry: Some(Box::new({
                let root = root.clone();
                let target = target.clone();
                let other = roots[1].clone();
                move || {
                    match replacement {
                        ReconnectedMember::Original => fs::rename(&parked, &root_data).unwrap(),
                        ReconnectedMember::OtherMember => {
                            fs::rename(&root, parked.with_extension("member")).unwrap();
                            fs::rename(&other, &root).unwrap();
                        }
                        ReconnectedMember::ReplacedData => fs::create_dir(&root_data).unwrap(),
                    }
                    fs::create_dir_all(target.parent().unwrap()).unwrap();
                    fs::write(&target, [5]).unwrap();
                }
            })),
            ..Default::default()
        };
        let op = DiskWriteOp { disk_idx: id as usize, shard_offset: 0, buf_offset: 0, len: 1 };
        let write = Command::Write(file, vec![op], Arc::new(vec![9]), false);
        let faulted = AtomicBool::new(false);
        let stats = DiskStats::default();
        let id = id as usize;
        let result = run_test_worker(&mut worker, id, &write, &stats, &faulted, &control, &[Duration::ZERO]);
        if matches!(replacement, ReconnectedMember::Original) {
            result.unwrap();
            assert!(!faulted.load(Ordering::Acquire));
            assert_eq!(stats.bytes_written.load(Ordering::Relaxed), 1);
            assert_eq!(fs::read(target).unwrap(), [9]);
            assert!(control.recorder.snapshot().events.iter().map(|event| event.phase).eq([
                IoTracePhase::Start, IoTracePhase::Retry, IoTracePhase::Start, IoTracePhase::Done,
            ]));
        } else {
            let message = result.err().expect("wrong member must fail").to_string();
            assert!(message.contains("expected MemberIdentity"), "{message}");
            assert!(message.contains("observed Ok(MemberIdentity"), "{message}");
            assert!(faulted.load(Ordering::Acquire));
            let fault = control.last_fault.lock().unwrap().clone().unwrap();
            assert_eq!(fault.member_id, Some(id as u32));
            assert!(fault.reason.contains("member identity changed after disconnect"));
            assert_eq!(stats.bytes_written.load(Ordering::Relaxed), 0);
            assert!(run_test_worker(&mut worker, id, &Command::Delete(file), &stats, &faulted, &control, &[]).is_err());
            assert_eq!(fs::read(target).unwrap(), [5]);
        }
    }

    #[test]
    fn retry_accepts_the_original_member() {
        check_reconnected_member(ReconnectedMember::Original);
    }

    #[test]
    fn retry_faults_on_a_different_member_without_writing() {
        check_reconnected_member(ReconnectedMember::OtherMember);
    }

    #[test]
    fn retry_faults_on_a_replaced_data_directory_without_writing() {
        check_reconnected_member(ReconnectedMember::ReplacedData);
    }

    #[test]
    fn member_io_context_keeps_the_member_and_underlying_error() {
        let error = member_io_with_context(7, io::Error::new(ErrorKind::PermissionDenied, "access denied"));
        assert_eq!(error.to_string(), "member 7 I/O error: access denied");
        assert_eq!(
            PoolFaultInfo::from_error(&error),
            PoolFaultInfo { member_id: Some(7), reason: "access denied".into() },
        );
    }

    #[test]
    fn queued_reads_and_pack_reads_run_before_background_jobs() {
        let queue = Arc::new((
            Mutex::new(WorkerQueue {
                fairness: QueueFairnessConfig {
                    max_background_wait: Duration::MAX,
                    ..QueueFairnessConfig::default()
                },
                ..WorkerQueue::default()
            }),
            Condvar::new(),
        ));
        let receive = QueueReceiver(Arc::clone(&queue));
        {
            let mut queue = queue.0.lock().unwrap();
            let mut enqueue = |command| {
                enqueue_at(&mut queue, command, Instant::now());
            };
            for id in 0..10 {
                enqueue(Command::Delete(id));
            }
            enqueue(Command::Read(1, Vec::new(), 0));
            enqueue(Command::PackRead(2));
            enqueue(Command::Read(3, Vec::new(), 0));
            queue.closed = true;
        }

        assert!(matches!(receive.next().unwrap().command, Command::Read(1, ..)));
        assert!(matches!(receive.next().unwrap().command, Command::PackRead(2)));
        assert!(matches!(receive.next().unwrap().command, Command::Read(3, ..)));
        for id in 0..10 {
            assert!(matches!(receive.next().unwrap().command, Command::Delete(file) if file == id));
        }
        assert!(receive.next().is_none());
    }

    fn enqueue_at(queue: &mut WorkerQueue, command: Command, now: Instant) {
        let (reply, _) = mpsc::channel();
        queue.push(command, reply, now);
    }

    #[test]
    fn realtime_budget_yields_to_same_file_write_and_flush_in_fifo_order() {
        let mut queue = WorkerQueue::default();
        let now = Instant::now();
        enqueue_at(&mut queue, Command::Write(1, vec![], Arc::new(vec![]), false), now);
        enqueue_at(&mut queue, Command::Flush(1), now);
        let budget = DEFAULT_MAX_CONSECUTIVE_REALTIME as u64;
        for _ in 0..2 * budget + 1 {
            enqueue_at(&mut queue, Command::Read(1, vec![], 0), now);
        }

        for seq in 2..2 + budget {
            assert_eq!(queue.pop_at(now).unwrap().enqueued_seq, seq);
        }
        assert!(matches!(
            queue.pop_at(now).unwrap().command,
            Command::Write(1, ..)
        ));
        assert_eq!(queue.consecutive_realtime, 0);
        for seq in 2 + budget..2 + 2 * budget {
            assert_eq!(queue.pop_at(now).unwrap().enqueued_seq, seq);
        }
        assert!(matches!(
            queue.pop_at(now).unwrap().command,
            Command::Flush(1)
        ));
        assert!(matches!(
            queue.pop_at(now).unwrap().command,
            Command::Read(1, ..)
        ));
        assert!(queue.pop_at(now).is_none());
        assert_eq!(queue.metrics.snapshot().background_yields, 2);
    }

    #[test]
    fn background_wait_limit_yields_before_the_realtime_budget_is_exhausted() {
        let mut queue = WorkerQueue::default();
        let start = Instant::now();
        let read_arrival = start + Duration::from_millis(5);
        let deadline = start + DEFAULT_MAX_BACKGROUND_WAIT;
        enqueue_at(&mut queue, Command::Flush(1), start);
        enqueue_at(&mut queue, Command::Read(1, vec![], 0), read_arrival);
        enqueue_at(&mut queue, Command::PackRead(2), read_arrival);
        assert!(matches!(
            queue
                .pop_at(deadline - Duration::from_nanos(1))
                .unwrap()
                .command,
            Command::Read(1, ..)
        ));
        assert!(matches!(
            queue.pop_at(deadline).unwrap().command,
            Command::Flush(1)
        ));
        assert!(matches!(
            queue.pop_at(deadline).unwrap().command,
            Command::PackRead(2)
        ));
        assert_eq!(
            queue.metrics.snapshot(),
            DiskQueueWaitSnapshot {
                realtime_max_wait_ns: (deadline - read_arrival).as_nanos() as u64,
                background_max_wait_ns: DEFAULT_MAX_BACKGROUND_WAIT.as_nanos() as u64,
                background_yields: 1,
            }
        );
    }

    #[test]
    fn read_barriers_drain_older_reads_then_overtake_newer_reads() {
        for barrier in [
            Command::InstallCompact(1, 1),
            Command::ParityInstallCompact,
            Command::DiscardCompact(1),
            Command::ParityDiscardCompact,
            Command::ParityUseCompact,
            Command::UsePendingCompaction(1, 1),
            Command::Delete(1),
            Command::DeleteBatch(Arc::from([1, 2])),
            Command::PackDelete(1),
            Command::ParityDelete,
        ] {
            let mut queue = WorkerQueue::default();
            let now = Instant::now();
            let older_reads = DEFAULT_MAX_CONSECUTIVE_REALTIME + 2;
            for _ in 0..older_reads {
                enqueue_at(&mut queue, Command::Read(1, vec![], 0), now);
            }
            enqueue_at(&mut queue, barrier, now);
            for seq in 0..older_reads as u64 {
                enqueue_at(&mut queue, Command::ParityRead(0, 1), now);
                assert_eq!(queue.pop_at(now).unwrap().enqueued_seq, seq);
            }
            assert_eq!(queue.consecutive_realtime, DEFAULT_MAX_CONSECUTIVE_REALTIME);
            assert_eq!(queue.metrics.snapshot().background_yields, 0);
            let next = queue.pop_at(now).unwrap();
            assert!(next.command.is_read_barrier());
            assert_eq!(next.enqueued_seq, older_reads as u64);
            assert_eq!(queue.metrics.snapshot().background_yields, 1);
            assert_eq!(
                queue.pop_at(now).unwrap().enqueued_seq,
                older_reads as u64 + 1
            );
        }
    }

    #[test]
    fn shutdown_drains_old_reads_before_shard_replacement_and_new_reads_after_it() {
        const FILE: u64 = 1;
        const GATE_FILE: u64 = 2;
        const OLD_OFFSET: u64 = 4096;
        const LIMIT: Duration = Duration::from_secs(10);
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("data")).unwrap();
        let backend = Arc::new(
            FsDiskBackend::new_with_retry_delays(&[dir.path().to_path_buf()], vec![]).unwrap(),
        );
        backend
            .execute_writes(
                FILE,
                &[DiskWriteOp {
                    disk_idx: 0,
                    shard_offset: OLD_OFFSET,
                    buf_offset: 0,
                    len: 1,
                }],
                &[0x57],
            )
            .unwrap();
        backend
            .prepare_compact(
                FILE,
                0,
                vec![CompactRange {
                    offset: OLD_OFFSET,
                    len: 1,
                    payload_crc: None,
                    write_gen: None,
                }],
                Arc::new(AtomicBool::new(false)),
            )
            .unwrap();

        let (entered, in_worker) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        *backend.read_test_hook.lock().unwrap() = Some(Arc::new(move |_, id| {
            if id == GATE_FILE {
                entered.send(()).unwrap();
                let _ = wait.lock().unwrap().recv_timeout(LIMIT);
            }
        }));
        let read = |id, offset, end| {
            let op = DiskReadOp {
                disk_idx: 0,
                shard_offset: offset,
                buf_offset: 0,
                len: 1,
            };
            backend
                .dispatch_extent_reads(id, &[op], 1, &BTreeMap::from([(0, end)]))
                .unwrap()
        };
        let gate_read = read(GATE_FILE, 0, 0);
        in_worker.recv_timeout(LIMIT).unwrap();
        let older_reads = (0..DEFAULT_MAX_CONSECUTIVE_REALTIME + 2)
            .map(|_| read(FILE, OLD_OFFSET, OLD_OFFSET + 1))
            .collect::<Vec<_>>();
        let install = backend
            .dispatch([(0, Command::InstallCompact(FILE, 1))])
            .unwrap();
        let newer_reads = (0..DEFAULT_MAX_CONSECUTIVE_REALTIME + 2)
            .map(|_| read(FILE, 0, 1))
            .collect::<Vec<_>>();

        let queue = Arc::clone(&backend.workers.lock().unwrap().as_ref().unwrap()[0].queue);
        let (stopped, shutdown) = mpsc::channel();
        let stopping = Arc::clone(&backend);
        let shutdown_thread = thread::spawn(move || stopped.send(stopping.shutdown()).unwrap());
        let deadline = Instant::now() + LIMIT;
        while !queue.0.lock().unwrap().closed {
            assert!(
                Instant::now() < deadline,
                "shutdown did not close the queue"
            );
            thread::sleep(Duration::from_millis(1));
        }
        release.send(()).unwrap();
        shutdown.recv_timeout(LIMIT).unwrap().unwrap();
        shutdown_thread.join().unwrap();

        gate_read.read_into(&mut [0]).unwrap();
        install.finish(|_| {}).unwrap();
        for pending in older_reads.into_iter().chain(newer_reads) {
            let mut data = [0];
            pending.read_into(&mut data).unwrap();
            assert_eq!(data, [0x57]);
        }
        assert_eq!(fs::read(shard_path(dir.path(), FILE)).unwrap(), [0x57]);
        assert_eq!(backend.queue_wait_stats()[0].background_yields, 1);
    }

    fn speed_limit_config(
        target_percent: u8,
        full_speed_grace: Duration,
        ramp_down_duration: Duration,
        idle_cool_delay: Duration,
    ) -> UsbSpeedLimitConfig {
        UsbSpeedLimitConfig {
            target_percent,
            full_speed_grace,
            ramp_down_duration,
            idle_cool_delay,
        }
    }

    fn assert_fraction(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 0.000_001,
            "expected fraction {expected}, got {actual}"
        );
    }

    // Contract: the default 100% setting and unflagged members are unlimited, so enabling this
    // feature cannot slow ordinary roots.
    #[test]
    fn usb_speed_limiter_default_and_unflagged_member_are_unlimited() {
        let mut default = UsbSpeedLimiter::new(UsbSpeedLimitConfig::default(), true);
        assert_eq!(default.config.target_percent, DEFAULT_USB_SPEED_LIMIT_PERCENT);
        assert!(!default.is_enabled());
        assert_eq!(default.current_fraction(), 1.0);
        assert_eq!(default.record_io(Duration::from_secs(1)), Duration::ZERO);
        assert_eq!(default.heat, Duration::ZERO);

        let mut unflagged = UsbSpeedLimiter::new(
            speed_limit_config(
                25,
                Duration::from_millis(20),
                Duration::from_millis(30),
                Duration::ZERO,
            ),
            false,
        );
        assert!(!unflagged.is_enabled());
        assert_eq!(unflagged.current_fraction(), 1.0);
        assert_eq!(unflagged.record_io(Duration::from_secs(1)), Duration::ZERO);
        assert_eq!(unflagged.heat, Duration::ZERO);
    }

    // Contract: full speed lasts through the configured grace interval, then the limiter begins
    // reducing the fraction smoothly.
    #[test]
    fn usb_speed_limiter_keeps_full_speed_during_grace() {
        let mut limiter = UsbSpeedLimiter::new(
            speed_limit_config(
                25,
                Duration::from_millis(20),
                Duration::from_millis(30),
                Duration::ZERO,
            ),
            true,
        );

        let grace_pause = limiter.record_io(Duration::from_millis(20));
        assert_eq!(grace_pause, Duration::ZERO);
        assert_fraction(limiter.current_fraction(), 1.0);
        let ramp_pause = limiter.record_io(Duration::from_millis(5));
        assert_eq!(ramp_pause, Duration::ZERO);
        assert_fraction(limiter.current_fraction(), 0.875);
    }

    // Contract: after grace, each equal interval must advance a linear ramp until the configured
    // target fraction is reached.
    #[test]
    fn usb_speed_limiter_ramps_smoothly_to_target() {
        let mut limiter = UsbSpeedLimiter::new(
            speed_limit_config(
                25,
                Duration::from_millis(20),
                Duration::from_millis(30),
                Duration::ZERO,
            ),
            true,
        );
        limiter.record_io(Duration::from_millis(20));

        for expected in [0.875, 0.75, 0.625, 0.5, 0.375, 0.25] {
            limiter.record_io(Duration::from_millis(5));
            assert_fraction(limiter.current_fraction(), expected);
        }
    }

    // Contract: after the ramp interval, more activity stays at the target instead of continuing
    // to slow without a bound.
    #[test]
    fn usb_speed_limiter_holds_steady_target_after_ramp() {
        let mut limiter = UsbSpeedLimiter::new(
            speed_limit_config(
                25,
                Duration::from_millis(20),
                Duration::from_millis(30),
                Duration::ZERO,
            ),
            true,
        );

        limiter.record_io(Duration::from_millis(50));
        assert_fraction(limiter.current_fraction(), 0.25);
        limiter.record_io(Duration::from_millis(10));
        assert_fraction(limiter.current_fraction(), 0.25);
    }

    // Contract: idle time cools accumulated heat only after its delay, and a fully cooled limiter
    // discards stale pending pause time.
    #[test]
    fn usb_speed_limiter_cools_only_after_idle_delay() {
        let mut limiter = UsbSpeedLimiter::new(
            speed_limit_config(
                25,
                Duration::from_millis(20),
                Duration::from_millis(30),
                Duration::from_millis(10),
            ),
            true,
        );
        limiter.record_io(Duration::from_millis(41));
        limiter.record_io(Duration::from_millis(1));
        assert_eq!(limiter.heat, Duration::from_millis(42));
        let pending_pause = limiter.pending_pause;
        assert!(!pending_pause.is_zero());

        limiter.cool_for_idle(Duration::from_millis(9));
        assert_eq!(limiter.heat, Duration::from_millis(42));
        limiter.cool_for_idle(Duration::from_millis(20));
        assert_eq!(limiter.heat, Duration::from_millis(32));
        assert_eq!(limiter.pending_pause, pending_pause);
        limiter.cool_for_idle(Duration::from_millis(100));
        assert_eq!(limiter.heat, Duration::ZERO);
        assert_eq!(limiter.pending_pause, Duration::ZERO);
    }
}
