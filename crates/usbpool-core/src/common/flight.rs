use crate::{error::is_device_disconnect, MemberOp, PoolError};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    collections::{BTreeMap, VecDeque},
    fmt::Write as _,
    io,
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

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
            PoolError::MemberIo { member_id, source, .. } => {
                (Some(*member_id), source.to_string())
            }
            _ => (None, error.to_string()),
        };
        Self { member_id, reason }
    }
}

pub const UNPOWERED_HUB_MAX_CONCURRENT_WRITES: usize = 1;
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
            op: TRACE_OPS
                .binary_search(&event.op)
                .expect("known trace operation") as u8,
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

    pub(crate) fn capture_fault(&self, reason: &str) {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_none() {
            let now = Instant::now();
            state.frozen = Some(IoFaultCapture {
                captured_unix_ms: unix_ms(),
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
            in_flight: state
                .in_flight
                .values()
                .map(|io| io.snapshot(now))
                .collect(),
        };
        let events: Vec<_> = state
            .in_flight
            .values()
            .map(|io| {
                let mut event = io.event.clone();
                event.phase = phase;
                event.io_ms = milliseconds(now.saturating_duration_since(io.started_at));
                event.detail = Some(reason.to_owned());
                event
            })
            .collect();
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
            let in_flight = state
                .in_flight
                .values()
                .map(|io| io.snapshot(now))
                .collect();
            (unix_ms(), None, in_flight)
        };
        IoFlightSnapshot {
            captured_unix_ms,
            fault_reason,
            in_flight,
            events: state
                .events
                .iter()
                .map(StoredIoTraceEvent::snapshot)
                .collect(),
            member_labels: state.member_labels.clone(),
        }
    }
}

pub(crate) fn member_io_with_context(member_id: u32, op: MemberOp, source: io::Error) -> PoolError {
    PoolError::MemberIo {
        member_id,
        op,
        disconnected: is_device_disconnect(&source) || source.kind() == io::ErrorKind::NotConnected,
        source,
    }
}
