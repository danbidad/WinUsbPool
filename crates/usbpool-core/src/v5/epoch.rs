use std::collections::{BTreeMap, BTreeSet};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::codec::{self, Operation};
use super::pool::OverlaySnapshot;
use super::member_io::Ticket;
use super::placement::V5Placement;
use super::replay::{Index, View};
use super::storage::BackingCursors;
use super::writer::FileStripes;
use crate::{FileEntry, MemberOp, PoolError, Result};

pub(super) const EPOCH_MAX_AGE: Duration = Duration::from_secs(3);
pub(super) const MAX_INFLIGHT_EPOCHS: usize = 4;
pub(super) const MAX_INFLIGHT_BYTES: u64 = 256 * 1024 * 1024;
pub(super) const STREAM_SLICE_BYTES: usize = 16 * 1024 * 1024;
pub(super) const EPOCH_MAX_OPS: usize = 32_768;
pub(super) const EPOCH_MAX_ESTIMATED_LOG: usize = 4 * 1024 * 1024;

pub(super) type Versions = Vec<(u64, u64, u64)>;

pub(super) enum EpochFailure {
    NotCommitted(Box<Self>),
    OutcomeUnknown(Uuid, Box<Self>),
    Io(std::io::ErrorKind, String),
    MemberIo {
        member_id: u32,
        op: MemberOp,
        disconnected: bool,
        kind: std::io::ErrorKind,
        raw_os_error: Option<i32>,
        message: String,
    },
    Fault(String),
}

impl EpochFailure {
    pub fn capture(error: &PoolError) -> Self {
        match error {
            PoolError::NotCommitted(source) => Self::NotCommitted(Box::new(Self::capture(source))),
            PoolError::OutcomeUnknown { tx_id, source } => {
                Self::OutcomeUnknown(*tx_id, Box::new(Self::capture(source)))
            }
            PoolError::Io(source) => Self::Io(source.kind(), source.to_string()),
            PoolError::MemberIo {
                member_id,
                op,
                disconnected,
                source,
            } => Self::MemberIo {
                member_id: *member_id,
                op: *op,
                disconnected: *disconnected,
                kind: source.kind(),
                raw_os_error: source.raw_os_error(),
                message: source.to_string(),
            },
            error => Self::Fault(error.to_string()),
        }
    }

    pub fn to_error(&self) -> PoolError {
        match self {
            Self::NotCommitted(source) => PoolError::NotCommitted(Box::new(source.to_error())),
            Self::OutcomeUnknown(tx_id, source) => PoolError::OutcomeUnknown {
                tx_id: *tx_id,
                source: Box::new(source.to_error()),
            },
            Self::Io(kind, message) => PoolError::Io(std::io::Error::new(*kind, message.clone())),
            Self::MemberIo {
                member_id,
                op,
                disconnected,
                kind,
                raw_os_error,
                message,
            } => PoolError::MemberIo {
                member_id: *member_id,
                op: *op,
                disconnected: *disconnected,
                source: raw_os_error.map_or_else(
                    || std::io::Error::new(*kind, message.clone()),
                    std::io::Error::from_raw_os_error,
                ),
            },
            Self::Fault(message) => PoolError::PoolFaulted(message.clone()),
        }
    }
}

pub(super) struct OpenEpoch {
    pub id: u64,
    pub tx: Uuid,
    pub started_at: Instant,
    pub data_bytes: u64,
    pub log_estimate: usize,
    pub ops: Vec<Operation>,
    pub nodes: Arc<BTreeMap<u64, FileEntry>>,
    pub stripes: FileStripes,
    pub staged: Versions,
    pub ram: Versions,
    pub snapshots: Vec<OverlaySnapshot>,
    pub members: BTreeMap<u32, usize>,
    pub files: BTreeSet<u64>,
    pub raw_streaks: BTreeMap<u64, u8>,
    pub placement: Option<V5Placement>,
}

impl OpenEpoch {
    pub fn new(id: u64) -> Self {
        Self {
            id,
            tx: Uuid::new_v4(),
            started_at: Instant::now(),
            data_bytes: 0,
            log_estimate: 0,
            ops: Vec::new(),
            nodes: Arc::default(),
            stripes: FileStripes::new(),
            staged: Vec::new(),
            ram: Vec::new(),
            snapshots: Vec::new(),
            members: BTreeMap::new(),
            files: BTreeSet::new(),
            raw_streaks: BTreeMap::new(),
            placement: None,
        }
    }

    pub fn should_close(&self, target: u64, max_age: Duration) -> bool {
        self.data_bytes >= target
            || self.started_at.elapsed() >= max_age
            || self.ops.len() + self.nodes.len() >= EPOCH_MAX_OPS
            || self.log_estimate >= EPOCH_MAX_ESTIMATED_LOG
    }

    pub fn extend_ops(&mut self, ops: Vec<Operation>, stripe_count: usize) {
        let op_len = |op: &Operation| {
            codec::commit_len(std::slice::from_ref(op)).unwrap_or(codec::MAX_RECORD_LEN)
                - codec::OVERHEAD
        };
        self.log_estimate = self.log_estimate.max(codec::OVERHEAD);
        self.log_estimate += stripe_count * 272;
        let nodes = Arc::make_mut(&mut self.nodes);
        for op in ops {
            self.log_estimate += op_len(&op);
            match op {
                Operation::Node(node) => {
                    if let Some(previous) = nodes.insert(node.id, node) {
                        self.log_estimate -= op_len(&Operation::Node(previous));
                    }
                }
                other => self.ops.push(other),
            }
        }
    }

    pub fn coalesce_ops(&mut self) -> Vec<Operation> {
        let mut ops = std::mem::take(&mut self.ops);
        let nodes = Arc::unwrap_or_clone(std::mem::take(&mut self.nodes));
        ops.extend(nodes.into_values().map(Operation::Node));
        ops.sort_by_key(Operation::order_key);
        ops
    }
}

pub(super) struct ClosingEpoch {
    pub epoch: OpenEpoch,
    pub tickets: Result<Vec<Result<Ticket<()>>>>,
}

pub(super) struct PipelineState {
    pub planned_view: Arc<View>,
    pub reserved_cursors: BackingCursors,
    pub placement: V5Placement,
    pub head: Index,
    pub open_epoch: Option<OpenEpoch>,
    pub next_id: u64,
    pub inflight_epochs: usize,
    pub inflight_bytes: u64,
    pub inflight_log_bytes: u64,
    pub inflight_files: BTreeMap<u64, usize>,
    pub inflight_ram_pins: BTreeMap<u64, BTreeMap<(u64, u64), u64>>,
    pub preparing_ram_pins: BTreeSet<(u64, u64, u64)>,
    pub inflight_stage_pins: BTreeMap<u64, BTreeSet<(u64, u64, u64)>>,
    pub raw_streaks: BTreeMap<u64, u8>,
    pub warmup_committed_bytes: u64,
    pub faulted: bool,
    pub stopping: bool,
    pub failure: Option<EpochFailure>,
}

pub(super) struct EpochCommitCoordinator {
    pub state: Mutex<PipelineState>,
    pub changed: Condvar,
    pub sender: Mutex<Option<mpsc::Sender<ClosingEpoch>>>,
}

impl PipelineState {
    pub fn usb_idle(&self) -> bool {
        // The open epoch is reserved in the pipeline but has not been sent to USB.
        self.inflight_epochs == usize::from(self.open_epoch.is_some())
    }

    pub fn release(&mut self, epoch: &OpenEpoch) {
        self.inflight_epochs -= 1;
        self.inflight_bytes -= epoch.data_bytes;
        self.inflight_log_bytes -= epoch.log_estimate as u64;
        self.inflight_ram_pins.remove(&epoch.id);
        self.inflight_stage_pins.remove(&epoch.id);
        for file in &epoch.files {
            let count = self.inflight_files.get_mut(file).unwrap();
            *count -= 1;
            if *count == 0 {
                self.inflight_files.remove(file);
            }
        }
    }
}
