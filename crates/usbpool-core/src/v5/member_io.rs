use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use lru::LruCache;

use super::invalid;
use super::publication::{Event, Point, Publication, Target};
use super::storage::pack_path;
use super::writer::{
    backing_len, member_error, plain_directory, remove_shard,
};
use crate::common::durable_fs::{sync_parent};
use crate::common::flight::{IoTraceEvent, IoTracePhase};
use crate::stats::{duration_us, DiskStats};
use crate::{PoolError, Result};

const WRITE_SLICE_BYTES: usize = 512 * 1024;
const MAX_PACE_LAG: Duration = Duration::from_millis(250);
const BULK_SAMPLE_BYTES: u64 = 256 * 1024;
const MAX_OPEN_FILES: usize = 256;
const SPACE_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
const MAX_REALTIME_BURST: u8 = 4;
const LOWER_QUEUE_MAX_WAIT: Duration = Duration::from_millis(25);
const MEMBER_AUTO_SYNC_BYTES: u64 = 128 * 1024 * 1024;
const MEMBER_AUTO_SYNC_IDLE: Duration = Duration::from_secs(2);

/// Test and benchmark limits for one member. Zero disables the corresponding limit.
#[derive(Clone, Copy, Debug, Default)]
pub struct MemberRateLimits {
    pub write_bytes_per_sec: u64,
    pub read_bytes_per_sec: u64,
    pub sync_delay: Duration,
}

impl MemberRateLimits {
    fn from_env() -> impl Fn(u32) -> Self {
        fn values(name: &str) -> Vec<u64> {
            std::env::var(name)
                .unwrap_or_default()
                .split(',')
                .map(|value| value.trim().parse().unwrap_or(0))
                .collect()
        }
        let write = values("WINUSBPOOL_TEST_MEMBER_WRITE_MBPS");
        let read = values("WINUSBPOOL_TEST_MEMBER_READ_MBPS");
        let sync = values("WINUSBPOOL_TEST_MEMBER_SYNC_MS");
        move |id| {
            let get = |values: &[u64]| values.get(id as usize).copied().unwrap_or(0);
            Self {
                write_bytes_per_sec: get(&write).saturating_mul(1_000_000),
                read_bytes_per_sec: get(&read).saturating_mul(1_000_000),
                sync_delay: Duration::from_millis(get(&sync)),
            }
        }
    }
}

fn pace(deadline: &mut Option<Instant>, start: Instant, bytes: usize, bytes_per_sec: u64) {
    if bytes_per_sec == 0 {
        *deadline = None;
        return;
    }
    let nanos = (bytes as u128 * 1_000_000_000)
        .div_ceil(u128::from(bytes_per_sec))
        .min(u128::from(u64::MAX)) as u64;
    let floor = start.checked_sub(MAX_PACE_LAG).unwrap_or(start);
    // Keep a recent deadline even after it passes so oversleep is carried forward.
    let base = match *deadline {
        Some(prev) if prev >= floor => prev,
        _ => start,
    };
    let target = base + Duration::from_nanos(nanos);
    if let Some(wait) = target.checked_duration_since(Instant::now()) {
        thread::sleep(wait);
    }
    *deadline = Some(target);
}

impl super::V5Pool {
    /// Replaces the simulation limits for one member of this open writable pool.
    pub fn set_member_rate_limits(&self, member: u32, limits: MemberRateLimits) -> Result<()> {
        self.storage
            .io
            .as_ref()
            .ok_or(PoolError::InvalidPoolState("simulate member I/O without workers".into()))?
            .set_member_rate_limits(member, limits)
    }
}

#[derive(Clone, Default)]
pub(super) struct HubWriteLimits {
    pub member_hubs: BTreeMap<u32, u32>,
    pub limits: BTreeMap<u32, usize>,
}

#[derive(Default)]
struct V5HubLimiter {
    limits: HubWriteLimits,
    writing: BTreeSet<u32>,
}

impl V5HubLimiter {
    fn available(&self, member: u32) -> bool {
        let Some(hub) = self.limits.member_hubs.get(&member) else {
            return true;
        };
        let Some(limit) = self.limits.limits.get(hub) else {
            return true;
        };
        self.writing
            .iter()
            .filter(|id| self.limits.member_hubs.get(id) == Some(hub))
            .count()
            < (*limit).max(1)
    }
}

#[derive(Clone, Copy, Debug, Default)]
#[allow(dead_code)] // Consumed by the Phase 2 placement policy.
pub(super) struct MemberRuntimeMetrics {
    pub queued_write_bytes: u64,
    pub dirty_unsynced_bytes: u64,
    pub inflight_sync: bool,
    pub sync_latency_ewma_us: u64,
    pub effective_write_bps: u64,
}

#[derive(Default)]
struct MemberQueue {
    queues: [VecDeque<Request>; 3],
    writes_cancelled: bool,
    stopped: bool,
    running: bool,
}

impl MemberQueue {
    fn stop(&mut self) {
        self.stopped = true;
        for queue in &mut self.queues {
            queue.clear();
        }
    }
}

#[derive(Default)]
struct Scheduler {
    members: BTreeMap<u32, MemberQueue>,
    hub: V5HubLimiter,
}

#[derive(Default)]
struct Shared {
    scheduler: Mutex<Scheduler>,
    changed: Condvar,
    completion: Arc<Completion>,
}

#[derive(Default)]
struct Completion {
    generation: Mutex<u64>,
    changed: Condvar,
}

#[derive(Default)]
struct Member {
    stats: Arc<DiskStats>,
    rate_limits: Mutex<MemberRateLimits>,
    queued_write_bytes: AtomicU64,
    dirty_unsynced_bytes: AtomicU64,
    last_progress_ms: AtomicU64,
    completed_ops: AtomicU64,
    inflight_sync: AtomicBool,
    sync_latency_ewma_us: AtomicU64,
    active: Mutex<Option<IoTraceEvent>>,
    unresponsive: AtomicBool,
    check_running: AtomicBool,
    space: Mutex<Option<SpaceSample>>,
}

#[derive(Clone, Copy)]
struct SpaceSample {
    total: u64,
    free: u64,
    applied_bytes: u64,
}

pub(super) struct MemberIoRuntime {
    shared: Arc<Shared>,
    publication: Arc<Publication>,
    members: BTreeMap<u32, Arc<Member>>,
    threads: Mutex<BTreeMap<u32, JoinHandle<()>>>,
    check_tx: Mutex<BTreeMap<u32, mpsc::Sender<Reply<()>>>>,
    check_threads: Mutex<BTreeMap<u32, JoinHandle<()>>>,
    timeout: Duration,
}

struct Reply<T> {
    sender: Option<mpsc::SyncSender<Result<T>>>,
    completion: Arc<Completion>,
}

impl<T> Reply<T> {
    fn send(self, result: Result<T>) {
        let _ = self.sender.as_ref().unwrap().send(result);
    }
}

impl<T> Drop for Reply<T> {
    fn drop(&mut self) {
        // Dropping a cancelled request must wake waiters too.
        drop(self.sender.take());
        let mut generation = self.completion.generation.lock().unwrap();
        *generation = generation.wrapping_add(1);
        self.completion.changed.notify_all();
    }
}

pub(super) struct Ticket<T> {
    member: u32,
    op: &'static str,
    priority: &'static str,
    reply: mpsc::Receiver<Result<T>>,
}

pub(super) struct RequestError {
    pub reason: PoolError,
    pub unfinished: bool,
}

struct WaitDeadline {
    next: Instant,
    limit: Instant,
    completed: u64,
}

impl WaitDeadline {
    fn new(member: &Member, start: Instant, timeout: Duration) -> Self {
        let limit = if timeout >= Duration::from_secs(5) {
            start + Duration::from_secs(180)
        } else {
            start + timeout
        };
        Self {
            next: (start + timeout).min(limit),
            limit,
            completed: member.completed_ops.load(Relaxed),
        }
    }

    fn extend(&mut self, member: &Member) -> bool {
        let completed = member.completed_ops.load(Relaxed);
        if self.next == self.limit || completed == self.completed {
            return false;
        }
        self.next = (self.next + Duration::from_secs(30)).min(self.limit);
        self.completed = completed;
        true
    }
}

struct Request {
    work: Work,
    since: Instant,
    cost: QueueCost,
}

struct QueueCost {
    member: Arc<Member>,
    bytes: u64,
}

impl QueueCost {
    fn written(&mut self, bytes: u64) {
        self.bytes -= bytes;
        self.member.queued_write_bytes.fetch_sub(bytes, Relaxed);
    }
}

impl Drop for QueueCost {
    fn drop(&mut self) {
        self.member
            .queued_write_bytes
            .fetch_sub(self.bytes, Relaxed);
        self.member.stats.pending_ops.fetch_sub(1, Relaxed);
    }
}

enum RealtimeOp {
    Read(PathBuf, u64, usize, Reply<Vec<u8>>),
    BackingLen(PathBuf, &'static str, Reply<u64>),
    Space(Reply<(u64, u64)>),
    EvictBackings(Vec<PathBuf>, Reply<()>),
}

struct LogOp {
    path: PathBuf,
    offset: u64,
    bytes: Arc<Vec<u8>>,
    reply: Reply<()>,
}

pub(super) struct WriteAppend {
    pub target: Target,
    pub path: PathBuf,
    pub expected_offset: u64,
    pub bytes: Vec<u8>,
}

struct ActiveWrite {
    op: WriteAppend,
    written: usize,
}

pub(super) enum Reclaim {
    SyncLog {
        end: u64,
    },
    Backings {
        packs: Vec<u64>,
    },
}

enum BackgroundOp {
    WriteAppend(ActiveWrite),
    SyncBarrier { urgent: bool, reply: Reply<()> },
    Reclaim(Reclaim, Reply<()>),
}

enum Work {
    Realtime(RealtimeOp),
    Log(LogOp),
    Background(BackgroundOp),
}

impl Work {
    fn lane(&self) -> usize {
        match self {
            Self::Realtime(_) => 0,
            Self::Log(_) => 1,
            Self::Background(_) => 2,
        }
    }

    fn background_trace_op(&self) -> &'static str {
        match self {
            Self::Log(_) => "v5_log",
            Self::Background(BackgroundOp::WriteAppend(write)) => target_op(write.op.target),
            Self::Background(BackgroundOp::SyncBarrier { .. }) => "v5_data",
            Self::Background(BackgroundOp::Reclaim(..)) => "v5_reclaim",
            Self::Realtime(_) => unreachable!(),
        }
    }
}

impl MemberIoRuntime {
    pub fn start(
        roots: &BTreeMap<u32, PathBuf>,
        publication: Arc<Publication>,
        member_locks: &Arc<Vec<File>>,
        timeout: Duration,
    ) -> Result<Self> {
        let mut runtime = Self {
            shared: Arc::new(Shared::default()),
            publication,
            members: BTreeMap::new(),
            threads: Mutex::default(),
            check_tx: Mutex::default(),
            check_threads: Mutex::default(),
            timeout,
        };
        let started = Instant::now();
        let rate_limits = MemberRateLimits::from_env();
        for (&id, root) in roots {
            let state = Arc::new(Member {
                stats: runtime.publication.member_stats(id),
                rate_limits: Mutex::new(rate_limits(id)),
                check_running: AtomicBool::new(true),
                ..Member::default()
            });
            runtime.members.insert(id, Arc::clone(&state));
            runtime.shared.scheduler.lock().unwrap().members.insert(
                id,
                MemberQueue {
                    running: true,
                    ..Default::default()
                },
            );
            let mut worker = Worker {
                id,
                root: root.clone(),
                state: Arc::clone(&state),
                publication: Arc::clone(&runtime.publication),
                writers: HashMap::new(),
                readers: LruCache::new(NonZeroUsize::new(MAX_OPEN_FILES).unwrap()),
                log: None,
                write_pace_deadline: None,
                read_pace_deadline: None,
                space_refresh_at: None,
                write_error: None,
                write_order: 0,
                dirty_bytes: 0,
                started,
                last_write_at: Instant::now(),
            };
            let shared = Arc::clone(&runtime.shared);
            let locks = Arc::clone(member_locks);
            let thread = thread::Builder::new()
                .name(format!("v5-member-{id}"))
                .spawn(move || {
                    let _exit = WorkerExit {
                        shared: &shared,
                        id,
                    };
                    worker.run(&shared);
                    drop(worker);
                    drop(locks);
                })?;
            runtime.threads.get_mut().unwrap().insert(id, thread);

            let (tx, rx) = mpsc::channel::<Reply<()>>();
            let check_root_path = root.clone();
            let check_shared = Arc::clone(&runtime.shared);
            let check_pub = Arc::clone(&runtime.publication);
            let check_member = Arc::clone(&state);
            let check_thread = thread::Builder::new()
                .name(format!("v5-check-{id}"))
                .spawn(move || {
                    let _exit = CheckExit {
                        shared: &check_shared,
                        member: &check_member,
                    };
                    while let Ok(reply) = rx.recv() {
                        let result = check_root(id, &check_root_path);
                        if let Err(error) = &result {
                            let hub = check_shared
                                .scheduler
                                .lock()
                                .unwrap()
                                .hub
                                .limits
                                .member_hubs
                                .get(&id)
                                .copied();
                            let mut event = IoTraceEvent::new(id as usize, hub);
                            event.op = "v5_member_check";
                            event.priority = "rt";
                            event.op_count = 1;
                            event.phase = IoTracePhase::Error;
                            event.detail = Some(error.to_string());
                            check_pub.flight.record(event);
                        }
                        reply.send(result);
                    }
                })?;
            runtime.check_tx.get_mut().unwrap().insert(id, tx);
            runtime
                .check_threads
                .get_mut()
                .unwrap()
                .insert(id, check_thread);
        }
        Ok(runtime)
    }

    pub fn set_member_rate_limits(&self, member: u32, limits: MemberRateLimits) -> Result<()> {
        let state = self
            .members
            .get(&member)
            .ok_or_else(|| PoolError::InvalidConfig(format!("unknown v5 member {member}")))?;
        *state.rate_limits.lock().unwrap() = limits;
        Ok(())
    }

    pub fn shutdown(&self) {
        let mut threads = self.threads.lock().unwrap();
        let mut check_threads = self.check_threads.lock().unwrap();
        self.check_tx.lock().unwrap().clear();
        {
            let mut scheduler = self.shared.scheduler.lock().unwrap();
            for state in scheduler.members.values_mut() {
                state.stop();
            }
            self.shared.changed.notify_all();
        }
        let deadline = Instant::now() + self.timeout;
        for (id, thread) in std::mem::take(&mut *threads) {
            // A concurrent read can reach its deadline after shutdown signals
            // the worker. Wait for exit or that deadline before calling join.
            let scheduler = self.shared.scheduler.lock().unwrap();
            let (scheduler, _) = self
                .shared
                .changed
                .wait_timeout_while(
                    scheduler,
                    deadline.saturating_duration_since(Instant::now()),
                    |scheduler| {
                        scheduler.members[&id].running
                            && !self.members[&id].unresponsive.load(Relaxed)
                    },
                )
                .unwrap();
            if scheduler.members[&id].running {
                self.members[&id].unresponsive.store(true, Relaxed);
            }
            drop(scheduler);
            if !self.members[&id].unresponsive.load(Relaxed) {
                let _ = thread.join();
            }
        }
        for (id, thread) in std::mem::take(&mut *check_threads) {
            let scheduler = self.shared.scheduler.lock().unwrap();
            let (scheduler, _) = self
                .shared
                .changed
                .wait_timeout_while(
                    scheduler,
                    deadline.saturating_duration_since(Instant::now()),
                    |_| {
                        self.members[&id].check_running.load(Relaxed)
                            && !self.members[&id].unresponsive.load(Relaxed)
                    },
                )
                .unwrap();
            let exited = !self.members[&id].check_running.load(Relaxed);
            drop(scheduler);
            if exited {
                let _ = thread.join();
            }
        }
    }

    pub fn limits(&self) -> HubWriteLimits {
        self.shared.scheduler.lock().unwrap().hub.limits.clone()
    }

    pub fn set_hub_write_limits(&self, limits: HubWriteLimits) {
        self.shared.scheduler.lock().unwrap().hub.limits = limits;
        self.shared.changed.notify_all();
    }

    #[allow(dead_code)] // Consumed by the Phase 2 placement policy.
    pub fn member_metrics(&self, id: u32) -> Option<MemberRuntimeMetrics> {
        let state = self.members.get(&id)?;
        Some(MemberRuntimeMetrics {
            queued_write_bytes: state.queued_write_bytes.load(Relaxed),
            dirty_unsynced_bytes: state.dirty_unsynced_bytes.load(Relaxed),
            inflight_sync: state.inflight_sync.load(Relaxed),
            sync_latency_ewma_us: state.sync_latency_ewma_us.load(Relaxed),
            effective_write_bps: match state.rate_limits.lock().unwrap().write_bytes_per_sec {
                0 => state.stats.write_throughput_ewma_bps.load(Relaxed),
                simulated => simulated,
            },
        })
    }

    pub fn seed_space(&self, id: u32, total: u64, free: u64) {
        *self.members[&id].space.lock().unwrap() = Some(SpaceSample {
            total,
            free,
            applied_bytes: 0,
        });
    }

    pub fn cached_space(&self, id: u32, free_override: Option<u64>) -> Option<(u64, u64)> {
        let member = &self.members[&id];
        member.space.lock().unwrap().map(|sample| {
            let reserved = sample
                .applied_bytes
                .saturating_add(member.queued_write_bytes.load(Relaxed));
            (
                sample.total,
                free_override
                    .unwrap_or(sample.free)
                    .saturating_sub(reserved),
            )
        })
    }

    fn enqueue<T>(
        &self,
        id: u32,
        op: &'static str,
        priority: &'static str,
        requests: impl IntoIterator<Item = (Work, u64)>,
        reply: mpsc::Receiver<Result<T>>,
    ) -> Result<Ticket<T>> {
        let mut scheduler = self.shared.scheduler.lock().unwrap();
        let hub = scheduler.hub.limits.member_hubs.get(&id).copied();
        let state = scheduler
            .members
            .get_mut(&id)
            .ok_or_else(|| invalid("missing v5 member worker"))?;
        let member = &self.members[&id];
        if state.stopped {
            let kind = if member.unresponsive.load(Relaxed) {
                io::ErrorKind::TimedOut
            } else {
                io::ErrorKind::BrokenPipe
            };
            return Err(member_error(
                id,
                op,
                false,
                io::Error::new(kind, "member I/O worker stopped").into(),
            ));
        }
        let since = Instant::now();
        for (work, bytes) in requests {
            if state.writes_cancelled
                && matches!(&work, Work::Background(BackgroundOp::WriteAppend(_)))
            {
                return Err(PoolError::PoolFaulted("v5 append queue cancelled".into()));
            }
            member.stats.pending_ops.fetch_add(1, Relaxed);
            member.queued_write_bytes.fetch_add(bytes, Relaxed);
            state.queues[work.lane()].push_back(Request {
                work,
                since,
                cost: QueueCost {
                    member: Arc::clone(member),
                    bytes,
                },
            });
        }
        let mut event = IoTraceEvent::new(id as usize, hub);
        event.op = op;
        event.priority = priority;
        event.pending_ops = member.stats.pending_ops.load(Relaxed) as usize;
        self.publication.flight.record(event);
        self.shared.changed.notify_all();
        Ok(Ticket {
            member: id,
            op,
            priority,
            reply,
        })
    }

    fn reply<T>(&self) -> (Reply<T>, mpsc::Receiver<Result<T>>) {
        let (sender, receiver) = mpsc::sync_channel(1);
        (
            Reply {
                sender: Some(sender),
                completion: Arc::clone(&self.shared.completion),
            },
            receiver,
        )
    }

    fn realtime<T>(
        &self,
        id: u32,
        op: &'static str,
        make: impl FnOnce(Reply<T>) -> RealtimeOp,
    ) -> Result<Ticket<T>> {
        let (tx, rx) = self.reply();
        self.enqueue(id, op, "rt", [(Work::Realtime(make(tx)), 0)], rx)
    }

    fn read_ticket(
        &self,
        id: u32,
        path: &Path,
        offset: u64,
        len: usize,
    ) -> Result<Ticket<Vec<u8>>> {
        self.realtime(id, "v5_read", |reply| {
            RealtimeOp::Read(path.to_path_buf(), offset, len, reply)
        })
    }

    pub fn read(&self, id: u32, path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
        let ticket = self.read_ticket(id, path, offset, len)?;
        self.wait(ticket, self.timeout).map_err(|err| err.reason)
    }

    pub fn backing_len(&self, id: u32, path: &Path, op: &'static str) -> Result<u64> {
        let ticket = self.realtime(id, op, |reply| {
            RealtimeOp::BackingLen(path.to_path_buf(), op, reply)
        })?;
        self.wait(ticket, self.timeout).map_err(|err| err.reason)
    }

    pub fn space(&self, id: u32) -> Result<(u64, u64)> {
        let ticket = self.realtime(id, "v5_member_check", RealtimeOp::Space)?;
        self.wait(ticket, self.timeout).map_err(|err| err.reason)
    }

    pub fn evict_backings(&self, id: u32, paths: Vec<PathBuf>) -> Result<()> {
        let ticket = self.realtime(id, "v5_reclaim", |reply| {
            RealtimeOp::EvictBackings(paths, reply)
        })?;
        self.wait(ticket, self.timeout).map_err(|err| err.reason)
    }

    pub fn is_syncing(&self, id: u32) -> bool {
        self.members
            .get(&id)
            .is_some_and(|member| member.inflight_sync.load(Relaxed))
    }

    pub fn check(&self, id: u32) -> Result<Ticket<()>> {
        let member = self
            .members
            .get(&id)
            .ok_or_else(|| invalid("unknown v5 member"))?;
        {
            let scheduler = self.shared.scheduler.lock().unwrap();
            let queue = scheduler
                .members
                .get(&id)
                .ok_or_else(|| invalid("unknown v5 member"))?;
            if queue.stopped || !queue.running || member.unresponsive.load(Relaxed) {
                return Err(member_error(
                    id,
                    "v5_member_check",
                    false,
                    io::Error::new(io::ErrorKind::BrokenPipe, "member I/O worker is stopped")
                        .into(),
                ));
            }
        }
        let (tx, rx) = self.reply();
        let sent = self
            .check_tx
            .lock()
            .unwrap()
            .get(&id)
            .is_some_and(|sender| sender.send(tx).is_ok());
        if !sent {
            return Err(member_error(
                id,
                "v5_member_check",
                false,
                io::Error::new(io::ErrorKind::BrokenPipe, "member check worker is stopped").into(),
            ));
        }
        Ok(Ticket {
            member: id,
            op: "v5_member_check",
            priority: "rt",
            reply: rx,
        })
    }

    pub fn write_batch(&self, id: u32, writes: Vec<WriteAppend>) -> Result<Ticket<()>> {
        let (tx, rx) = self.reply();
        self.enqueue(
            id,
            "v5_data",
            "bg",
            Self::write_requests(writes).chain([(
                Work::Background(BackgroundOp::SyncBarrier {
                    urgent: true,
                    reply: tx,
                }),
                0,
            )]),
            rx,
        )
    }

    fn write_requests(writes: Vec<WriteAppend>) -> impl Iterator<Item = (Work, u64)> {
        writes.into_iter().map(|op| {
            let bytes = op.bytes.len() as u64;
            (
                Work::Background(BackgroundOp::WriteAppend(ActiveWrite { op, written: 0 })),
                bytes,
            )
        })
    }

    pub fn enqueue_writes(&self, id: u32, writes: Vec<WriteAppend>) -> Result<()> {
        let (_tx, rx) = mpsc::sync_channel::<Result<()>>(1);
        self.enqueue(id, "v5_data", "bg", Self::write_requests(writes), rx)?;
        Ok(())
    }

    pub fn sync_barrier(&self, id: u32, urgent: bool) -> Result<Ticket<()>> {
        let (reply, rx) = self.reply();
        self.enqueue(
            id,
            "v5_data",
            "bg",
            [(
                Work::Background(BackgroundOp::SyncBarrier { urgent, reply }),
                0,
            )],
            rx,
        )
    }

    pub fn cancel_pending_writes(&self) {
        let mut scheduler = self.shared.scheduler.lock().unwrap();
        for state in scheduler.members.values_mut() {
            state.writes_cancelled = true;
            state.queues[2].retain(|request| {
                !matches!(
                    &request.work,
                    Work::Background(BackgroundOp::WriteAppend(_))
                )
            });
        }
        self.shared.changed.notify_all();
    }

    pub fn log(
        &self,
        id: u32,
        path: PathBuf,
        offset: u64,
        bytes: Arc<Vec<u8>>,
    ) -> Result<Ticket<()>> {
        let (tx, rx) = self.reply();
        let len = bytes.len() as u64;
        let op = LogOp {
            path,
            offset,
            bytes,
            reply: tx,
        };
        self.enqueue(id, "v5_log", "bg", [(Work::Log(op), len)], rx)
    }

    pub fn reclaim(&self, id: u32, op: Reclaim) -> Result<Ticket<()>> {
        let (tx, rx) = self.reply();
        self.enqueue(
            id,
            "v5_reclaim",
            "bg",
            [(Work::Background(BackgroundOp::Reclaim(op, tx)), 0)],
            rx,
        )
    }

    pub fn wait_all(
        &self,
        tickets: impl IntoIterator<Item = Result<Ticket<()>>>,
        timeout: Duration,
    ) -> std::result::Result<(), RequestError> {
        self.wait_batch(tickets, timeout, false)
    }

    pub fn wait_epoch(
        &self,
        tickets: Vec<Result<Ticket<()>>>,
        timeout: Duration,
    ) -> std::result::Result<(), RequestError> {
        self.wait_batch(tickets, timeout, true)
    }

    fn wait_batch(
        &self,
        tickets: impl IntoIterator<Item = Result<Ticket<()>>>,
        timeout: Duration,
        fail_fast: bool,
    ) -> std::result::Result<(), RequestError> {
        let start = Instant::now();
        let mut pending = Vec::new();
        let mut failure = None;
        for ticket in tickets {
            match ticket {
                Ok(ticket) => {
                    let deadline = WaitDeadline::new(&self.members[&ticket.member], start, timeout);
                    pending.push((ticket, deadline));
                }
                Err(reason) => {
                    let error = RequestError {
                        reason,
                        unfinished: false,
                    };
                    if fail_fast {
                        return Err(error);
                    }
                    failure.get_or_insert(error);
                }
            }
        }
        // Check all members against their own deadline before granting any
        // extension. Progress on one device cannot mask a stalled peer.
        while !pending.is_empty() {
            let completion = &self.shared.completion;
            let observed = *completion.generation.lock().unwrap();
            let now = Instant::now();
            let mut index = 0;
            while index < pending.len() {
                let (ticket, deadline) = &mut pending[index];
                let result = match ticket.reply.try_recv() {
                    Ok(result) => Ok(result),
                    Err(mpsc::TryRecvError::Disconnected) => {
                        Err(mpsc::RecvTimeoutError::Disconnected)
                    }
                    Err(mpsc::TryRecvError::Empty) => {
                        if now >= deadline.next && !deadline.extend(&self.members[&ticket.member]) {
                            Err(mpsc::RecvTimeoutError::Timeout)
                        } else {
                            index += 1;
                            continue;
                        }
                    }
                };
                let timed_out = matches!(result, Err(mpsc::RecvTimeoutError::Timeout));
                let (ticket, _) = pending.swap_remove(index);
                if let Err(error) = self.finish_wait(&ticket, result) {
                    if fail_fast && !timed_out && failure.is_none() {
                        return Err(error);
                    }
                    if failure
                        .as_ref()
                        .is_none_or(|old| !old.unfinished && error.unfinished)
                    {
                        failure = Some(error);
                    }
                }
            }
            if fail_fast && failure.is_some() {
                break;
            }
            if let Some(next) = pending.iter().map(|(_, deadline)| deadline.next).min() {
                let generation = completion.generation.lock().unwrap();
                drop(
                    completion
                        .changed
                        .wait_timeout_while(
                            generation,
                            next.saturating_duration_since(Instant::now()),
                            |generation| *generation == observed,
                        )
                        .unwrap(),
                );
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn wait<T>(
        &self,
        ticket: Ticket<T>,
        timeout: Duration,
    ) -> std::result::Result<T, RequestError> {
        let member = &self.members[&ticket.member];
        let mut deadline = WaitDeadline::new(member, Instant::now(), timeout);
        let result = loop {
            let result = ticket
                .reply
                .recv_timeout(deadline.next.saturating_duration_since(Instant::now()));
            if !matches!(result, Err(mpsc::RecvTimeoutError::Timeout)) || !deadline.extend(member) {
                break result;
            }
        };
        self.finish_wait(&ticket, result)
    }

    fn finish_wait<T>(
        &self,
        ticket: &Ticket<T>,
        result: std::result::Result<Result<T>, mpsc::RecvTimeoutError>,
    ) -> std::result::Result<T, RequestError> {
        match result {
            Ok(result) => result.map_err(|reason| RequestError {
                reason,
                unfinished: false,
            }),
            Err(error) => {
                let timed_out = error == mpsc::RecvTimeoutError::Timeout;
                let member = &self.members[&ticket.member];
                let mut scheduler = self.shared.scheduler.lock().unwrap();
                if timed_out {
                    member.unresponsive.store(true, Relaxed);
                }
                scheduler.members.get_mut(&ticket.member).unwrap().stop();
                self.shared.changed.notify_all();
                let active = member.active.lock().unwrap();
                let mut event = active.clone().unwrap_or_else(|| {
                    let hub = scheduler
                        .hub
                        .limits
                        .member_hubs
                        .get(&ticket.member)
                        .copied();
                    let mut event = IoTraceEvent::new(ticket.member as usize, hub);
                    event.op = ticket.op;
                    event.priority = ticket.priority;
                    event
                });
                let (kind, phase) = if timed_out {
                    (io::ErrorKind::TimedOut, IoTracePhase::Timeout)
                } else {
                    (io::ErrorKind::BrokenPipe, IoTracePhase::Error)
                };
                let reason = member_error(
                    ticket.member,
                    event.op,
                    event.sync,
                    io::Error::new(kind, error).into(),
                );
                event.phase = phase;
                event.detail = Some(reason.to_string());
                if active.is_none() {
                    self.publication.flight.record(event);
                }
                self.publication
                    .flight
                    .capture_wait_failure(&reason.to_string(), phase);
                Err(RequestError {
                    reason,
                    unfinished: true,
                })
            }
        }
    }
}

impl Drop for MemberIoRuntime {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct CheckExit<'a> {
    shared: &'a Shared,
    member: &'a Member,
}

impl Drop for CheckExit<'_> {
    fn drop(&mut self) {
        let _guard = self.shared.scheduler.lock().unwrap();
        self.member.check_running.store(false, Relaxed);
        self.shared.changed.notify_all();
    }
}

struct WorkerExit<'a> {
    shared: &'a Shared,
    id: u32,
}

impl Drop for WorkerExit<'_> {
    fn drop(&mut self) {
        let mut scheduler = self.shared.scheduler.lock().unwrap();
        scheduler.hub.writing.remove(&self.id);
        let member = scheduler.members.get_mut(&self.id).unwrap();
        member.running = false;
        member.stop();
        self.shared.changed.notify_all();
    }
}

struct OpenWriter {
    file: File,
    cursor: u64,
    synced_cursor: u64,
    dirty_bytes: u64,
    created_new: bool,
    target: Target,
    write_us: u64,
    order: u64,
}

struct Worker {
    id: u32,
    root: PathBuf,
    state: Arc<Member>,
    publication: Arc<Publication>,
    writers: HashMap<PathBuf, OpenWriter>,
    log: Option<File>,
    write_pace_deadline: Option<Instant>,
    read_pace_deadline: Option<Instant>,
    space_refresh_at: Option<Instant>,
    readers: LruCache<PathBuf, File>,
    write_error: Option<PoolError>,
    write_order: u64,
    dirty_bytes: u64,
    started: Instant,
    last_write_at: Instant,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.state
            .dirty_unsynced_bytes
            .fetch_sub(self.dirty_bytes, Relaxed);
        self.state.inflight_sync.store(false, Relaxed);
    }
}

impl Worker {
    fn run(&mut self, shared: &Shared) {
        let mut realtime_run = 0u8;
        let mut yielded = false;
        let mut hub_wait = None;
        let mut scheduler = shared.scheduler.lock().unwrap();
        loop {
            let can_write = scheduler.hub.available(self.id);
            let hub_id = scheduler.hub.limits.member_hubs.get(&self.id).copied();
            let state = scheduler.members.get_mut(&self.id).unwrap();
            if state.stopped {
                break;
            }
            let writes_cancelled = state.writes_cancelled;
            let [rt, log, bg] = &mut state.queues;
            let idle_remaining = MEMBER_AUTO_SYNC_IDLE.saturating_sub(self.last_write_at.elapsed());
            let barrier_next = matches!(
                bg.front().map(|request| &request.work),
                Some(Work::Background(BackgroundOp::SyncBarrier {
                    urgent: true,
                    ..
                }))
            );
            let auto_sync = can_write
                && rt.is_empty()
                && log.is_empty()
                && !barrier_next
                && !writes_cancelled
                && self.write_error.is_none()
                && (self.dirty_bytes >= MEMBER_AUTO_SYNC_BYTES
                    || (bg.is_empty() && self.dirty_bytes != 0 && idle_remaining.is_zero()));
            if auto_sync {
                scheduler.hub.writing.insert(self.id);
                drop(scheduler);
                self.write_error = self.sync_dirty(hub_id, Instant::now()).err();
                scheduler = shared.scheduler.lock().unwrap();
                scheduler.hub.writing.remove(&self.id);
                shared.changed.notify_all();
                continue;
            }
            if !can_write && hub_wait.is_none() {
                if let Some(request) = log.front().or_else(|| bg.front()) {
                    let mut event = self.event(
                        hub_id,
                        request.work.background_trace_op(),
                        "bg",
                        request.since,
                    );
                    event.phase = IoTracePhase::HubWaitStart;
                    self.publication.flight.record(event.clone());
                    hub_wait = Some((Instant::now(), event));
                }
            }
            let log_since = log.front().map(|req| req.since);
            let bg_since = bg.front().map(|req| req.since);
            let due = !yielded
                && (realtime_run >= MAX_REALTIME_BURST
                    || log_since
                        .into_iter()
                        .chain(bg_since)
                        .any(|since| since.elapsed() >= LOWER_QUEUE_MAX_WAIT));
            let next = if can_write && (due || rt.is_empty()) {
                log.pop_front().or_else(|| bg.pop_front())
            } else {
                None
            }
            .or_else(|| rt.pop_front());
            let Some(request) = next else {
                // Queue insertion and permit return both notify under this same
                // scheduling protocol. No permit or file lock is held here.
                scheduler = if can_write
                    && bg.is_empty()
                    && self.dirty_bytes != 0
                    && self.write_error.is_none()
                    && !idle_remaining.is_zero()
                {
                    shared
                        .changed
                        .wait_timeout(scheduler, idle_remaining)
                        .unwrap()
                        .0
                } else {
                    shared.changed.wait(scheduler).unwrap()
                };
                continue;
            };
            let writing = request.work.lane() != 0;
            if writing {
                if let Some((start, mut event)) = hub_wait.take() {
                    event.hub_id = hub_id;
                    event.phase = IoTracePhase::HubWaitDone;
                    event.hub_wait_ms = start.elapsed().as_millis() as u64;
                    self.publication.flight.record(event);
                }
                realtime_run = 0;
                yielded = true;
                scheduler.hub.writing.insert(self.id);
            } else {
                realtime_run = realtime_run.saturating_add(1);
                yielded = false;
            }
            drop(scheduler);

            let resume = self.execute(request, hub_id);

            scheduler = shared.scheduler.lock().unwrap();
            if writing {
                scheduler.hub.writing.remove(&self.id);
                shared.changed.notify_all();
            }
            let state = scheduler.members.get_mut(&self.id).unwrap();
            if let Some(request) = resume.filter(|_| !state.stopped && !state.writes_cancelled) {
                state.queues[2].push_front(request);
                // Give queued reads the next slice boundary even if a lower lane is overdue.
                yielded = true;
            }
        }
    }

    fn execute(
        &mut self,
        Request {
            work,
            since,
            mut cost,
        }: Request,
        hub: Option<u32>,
    ) -> Option<Request> {
        match work {
            Work::Realtime(op) => {
                let mut event = self.event(hub, "v5_member_check", "rt", since);
                match op {
                    RealtimeOp::Read(path, offset, len, reply) => {
                        event.op = "v5_read";
                        event.offset = Some(offset);
                        event.bytes = len;
                        let result =
                            self.run_traced(event, |worker| worker.read(&path, offset, len));
                        respond(cost, reply, result);
                    }
                    RealtimeOp::BackingLen(path, op, reply) => {
                        event.op = op;
                        let result = self.run_traced(event, |worker| {
                            Ok(match worker.writers.get(&path) {
                                Some(writer) => writer.cursor,
                                None => backing_len(&path)?,
                            })
                        });
                        respond(cost, reply, result);
                    }
                    RealtimeOp::Space(reply) => {
                        let result = self.run_traced(event, |worker| worker.sample_space());
                        respond(cost, reply, result);
                    }
                    RealtimeOp::EvictBackings(paths, reply) => {
                        for path in paths {
                            self.close_backing(&path);
                        }
                        respond(cost, reply, Ok(()));
                    }
                }
            }
            Work::Log(op) => {
                let event = self.event(hub, "v5_log", "bg", since);
                let result = self.append_log(event, &op, &mut cost);
                respond(cost, op.reply, result);
            }
            Work::Background(op) => match op {
                BackgroundOp::WriteAppend(mut write) => {
                    if self.write_error.is_none() {
                        let event = self.event(hub, target_op(write.op.target), "bg", since);
                        match self.write_chunk(event, &mut write, &mut cost) {
                            Ok(()) if write.written < write.op.bytes.len() => {
                                return Some(Request {
                                    work: Work::Background(BackgroundOp::WriteAppend(write)),
                                    since: Instant::now(),
                                    cost,
                                });
                            }
                            Ok(()) => {}
                            Err(error) => self.write_error = Some(error),
                        }
                    }
                }
                BackgroundOp::SyncBarrier { reply, .. } => {
                    let result = match self.write_error.take() {
                        Some(error) => Err(error),
                        None => self.sync_dirty(hub, since),
                    };
                    if result.is_ok() {
                        self.refresh_space();
                    }
                    respond(cost, reply, result);
                }
                BackgroundOp::Reclaim(op, reply) => {
                    let mut event = self.event(hub, "v5_reclaim", "bg", since);
                    event.sync = true;
                    let result = self.run_traced(event, |worker| worker.reclaim_backing(op));
                    let result = result.map(|released| {
                        if released {
                            // Reclaimed space is available to the next planner
                            // even when the previous cached sample was full.
                            self.space_refresh_at = None;
                            self.refresh_space();
                        }
                    });
                    respond(cost, reply, result);
                }
            },
        }
        None
    }

    fn refresh_space(&mut self) {
        let now = Instant::now();
        if self
            .space_refresh_at
            .is_some_and(|at| now.duration_since(at) < SPACE_REFRESH_INTERVAL)
        {
            return;
        }
        let _ = self.sample_space();
    }

    fn sample_space(&mut self) -> Result<(u64, u64)> {
        self.space_refresh_at = Some(Instant::now());
        let (total, free) = crate::common::durable_fs::disk_space(&self.root)
            .map_err(|source| {
                crate::common::flight::member_io_with_context(self.id, crate::MemberOp::Space, source)
            })?;
        *self.state.space.lock().unwrap() = Some(SpaceSample {
            total,
            free,
            applied_bytes: 0,
        });
        Ok((total, free))
    }

    fn account_written(&self, cost: &mut QueueCost, bytes: u64) {
        let mut sample = self.state.space.lock().unwrap();
        if let Some(sample) = sample.as_mut() {
            sample.applied_bytes = sample.applied_bytes.saturating_add(bytes);
        }
        cost.written(bytes);
    }

    fn event(
        &self,
        hub: Option<u32>,
        op: &'static str,
        priority: &'static str,
        since: Instant,
    ) -> IoTraceEvent {
        let mut event = IoTraceEvent::new(self.id as usize, hub);
        event.op = op;
        event.priority = priority;
        event.op_count = 1;
        event.queue_wait_ms = since.elapsed().as_millis() as u64;
        event.pending_ops = self.state.stats.pending_ops.load(Relaxed) as usize;
        event
    }

    fn run_traced<T>(
        &mut self,
        mut event: IoTraceEvent,
        run: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        event.phase = IoTracePhase::Start;
        {
            let mut active = self.state.active.lock().unwrap();
            *active = Some(event.clone());
            self.publication.flight.record(event.clone());
        }
        self.state.inflight_sync.store(event.sync, Relaxed);
        self.mark_progress();
        let start = Instant::now();
        let result = run(self).map_err(|error| member_error(self.id, event.op, event.sync, error));
        self.mark_progress();
        self.state.completed_ops.fetch_add(1, Relaxed);
        self.state.inflight_sync.store(false, Relaxed);
        event.io_ms = start.elapsed().as_millis() as u64;
        event.phase = if result.is_ok() {
            IoTracePhase::Done
        } else {
            IoTracePhase::Error
        };
        event.detail = result.as_ref().err().map(ToString::to_string);
        let mut active = self.state.active.lock().unwrap();
        self.publication.flight.record(event);
        *active = None;
        result
    }

    fn mark_progress(&self) {
        self.state
            .last_progress_ms
            .store(self.started.elapsed().as_millis() as u64, Relaxed);
    }

    fn read(&mut self, path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
        let start = Instant::now();
        let mut bytes = vec![0; len];
        let read = |file: &mut File, bytes: &mut [u8]| -> io::Result<()> {
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(bytes)
        };
        if let Some(writer) = self.writers.get_mut(path) {
            let result = read(&mut writer.file, &mut bytes);
            let restore = writer.file.seek(SeekFrom::Start(writer.cursor));
            result?;
            restore?;
        } else {
            if !self.readers.contains(path) {
                if !fs::symlink_metadata(path)?.is_file() {
                    return Err(invalid("expected regular v5 backing file"));
                }
                self.readers.put(path.to_path_buf(), File::open(path)?);
            }
            if let Err(error) = read(self.readers.get_mut(path).unwrap(), &mut bytes) {
                self.readers.pop(path);
                return Err(error.into());
            }
        }
        let rate = self.state.rate_limits.lock().unwrap().read_bytes_per_sec;
        pace(&mut self.read_pace_deadline, start, len, rate);
        let stats = &self.state.stats;
        stats.bytes_read.fetch_add(len as u64, Relaxed);
        stats.read_ops.fetch_add(1, Relaxed);
        let us = duration_us(start.elapsed()).max(1);
        ewma(&stats.read_latency_ewma_us, us);
        ewma(
            &stats.read_throughput_ewma_bps,
            bytes_per_second(len as u64, us),
        );
        Ok(bytes)
    }

    fn open_writer(&mut self, path: &Path, offset: u64, target: Target) -> Result<()> {
        if self.writers.contains_key(path) {
            return Ok(());
        }
        let parent = path
            .parent()
            .ok_or_else(|| invalid("backing path has no parent"))?;
        match fs::create_dir(parent) {
            Ok(()) => sync_parent(parent)?,
            Err(error)
                if error.kind() == io::ErrorKind::AlreadyExists
                    && fs::symlink_metadata(parent)?.is_dir() => {}
            Err(error) => return Err(error.into()),
        }
        let created_new = match fs::symlink_metadata(path) {
            Ok(info) if info.is_file() => false,
            Ok(_) => return Err(invalid("expected regular v5 backing file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => return Err(error.into()),
        };
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let cursor = file.seek(SeekFrom::End(0))?;
        if cursor != offset {
            return Err(invalid("v5 backing length changed before append"));
        }
        self.readers.pop(path);
        self.writers.insert(
            path.to_path_buf(),
            OpenWriter {
                file,
                cursor,
                synced_cursor: cursor,
                dirty_bytes: 0,
                // A previous failed append can leave an empty file whose
                // directory entry was never synced.
                created_new: created_new || cursor == 0,
                target,
                write_us: 0,
                order: self.write_order,
            },
        );
        Ok(())
    }

    fn write_chunk(
        &mut self,
        mut trace: IoTraceEvent,
        write: &mut ActiveWrite,
        cost: &mut QueueCost,
    ) -> Result<()> {
        let WriteAppend {
            path,
            expected_offset,
            target,
            bytes,
        } = &write.op;
        let offset = expected_offset + write.written as u64;
        let end = bytes.len().min(write.written + WRITE_SLICE_BYTES);
        let slice = &bytes[write.written..end];
        if !self.writers.contains_key(path) && self.writers.len() == MAX_OPEN_FILES {
            let oldest = self
                .writers
                .iter()
                .min_by_key(|(_, file)| file.order)
                .unwrap()
                .0
                .clone();
            self.sync_file(&oldest, trace.hub_id, Instant::now())?;
            self.writers.remove(&oldest);
        }
        trace.offset = Some(offset);
        trace.bytes = slice.len();
        self.run_traced(trace, |worker| {
            worker.open_writer(path, offset, *target)?;
            let writer = worker.writers.get_mut(path).unwrap();
            if writer.cursor != offset {
                return Err(invalid("v5 backing length changed before append"));
            }
            if worker.state.unresponsive.load(Relaxed) {
                return Err(
                    io::Error::new(io::ErrorKind::TimedOut, "member I/O deadline expired").into(),
                );
            }
            worker.write_order += 1;
            writer.order = worker.write_order;
            let start = Instant::now();
            worker.publication.write(
                Event {
                    target: *target,
                    point: Point::Write,
                    member: Some(worker.id),
                    path: Some(path),
                    offset,
                    len: slice.len(),
                },
                &mut writer.file,
                slice,
            )?;
            let rate = worker.state.rate_limits.lock().unwrap().write_bytes_per_sec;
            pace(&mut worker.write_pace_deadline, start, slice.len(), rate);
            let us = duration_us(start.elapsed()).max(1);
            match target {
                Target::Data => &worker.state.stats.shard_write_us,
                Target::Parity => &worker.state.stats.parity_write_us,
                _ => unreachable!(),
            }
            .fetch_add(us, Relaxed);
            writer.cursor += slice.len() as u64;
            writer.dirty_bytes += slice.len() as u64;
            worker.dirty_bytes += slice.len() as u64;
            worker
                .state
                .dirty_unsynced_bytes
                .fetch_add(slice.len() as u64, Relaxed);
            worker.last_write_at = Instant::now();
            writer.write_us += us;
            write.written = end;
            worker.account_written(cost, slice.len() as u64);
            Ok(())
        })
    }

    fn sync_dirty(&mut self, hub: Option<u32>, since: Instant) -> Result<()> {
        let mut paths: Vec<_> = self
            .writers
            .iter()
            .filter_map(|(path, writer)| {
                (writer.dirty_bytes > 0).then_some((writer.order, path.clone()))
            })
            .collect();
        paths.sort_unstable();
        for (_, path) in paths {
            self.sync_file(&path, hub, since)?;
            if self.state.unresponsive.load(Relaxed) {
                break;
            }
        }
        Ok(())
    }

    fn sync_file(&mut self, path: &Path, hub: Option<u32>, since: Instant) -> Result<()> {
        let writer = &self.writers[path];
        if writer.dirty_bytes == 0 {
            return Ok(());
        }
        let mut trace = self.event(hub, target_op(writer.target), "bg", since);
        trace.sync = true;
        trace.offset = Some(writer.synced_cursor);
        trace.bytes = writer.dirty_bytes as usize;
        self.run_traced(trace, |worker| {
            let writer = worker.writers.get_mut(path).unwrap();
            let start = Instant::now();
            let delay = worker.state.rate_limits.lock().unwrap().sync_delay;
            if !delay.is_zero() {
                thread::sleep(delay);
            }
            worker.publication.sync(
                Event {
                    target: writer.target,
                    point: Point::Sync,
                    member: Some(worker.id),
                    path: Some(path),
                    offset: writer.synced_cursor,
                    len: (writer.cursor - writer.synced_cursor) as usize,
                },
                &writer.file,
            )?;
            if writer.created_new {
                sync_parent(path)?;
                writer.created_new = false;
            }
            let us = duration_us(start.elapsed()).max(1);
            finish_write(&worker.state, writer.dirty_bytes, writer.write_us, us);
            worker.dirty_bytes -= writer.dirty_bytes;
            worker
                .state
                .dirty_unsynced_bytes
                .fetch_sub(writer.dirty_bytes, Relaxed);
            writer.synced_cursor = writer.cursor;
            writer.dirty_bytes = 0;
            writer.write_us = 0;
            Ok(())
        })
    }

    fn append_log(
        &mut self,
        mut trace: IoTraceEvent,
        op: &LogOp,
        cost: &mut QueueCost,
    ) -> Result<()> {
        let event = Event {
            target: Target::Log,
            point: Point::Write,
            member: Some(self.id),
            path: Some(&op.path),
            offset: op.offset,
            len: op.bytes.len(),
        };
        trace.offset = Some(op.offset);
        trace.bytes = op.bytes.len();
        let write_us = self.run_traced(trace.clone(), |worker| {
            let start = Instant::now();
            if worker.log.is_none() {
                let mut options = OpenOptions::new();
                options.append(true);
                #[cfg(windows)]
                {
                    use std::os::windows::fs::OpenOptionsExt;
                    use windows_sys::Win32::Storage::FileSystem::{
                        FILE_SHARE_READ, FILE_SHARE_WRITE,
                    };
                    options.share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
                }
                worker.log = Some(options.open(&op.path)?);
            }
            let file = worker.log.as_mut().unwrap();
            let info = file.metadata()?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let current = fs::symlink_metadata(&op.path)?;
                if !current.is_file() || (current.dev(), current.ino()) != (info.dev(), info.ino())
                {
                    return Err(invalid("log file changed before publication"));
                }
            }
            if info.len() != op.offset {
                return Err(invalid("log length changed before publication"));
            }
            worker.publication.write(event, file, &op.bytes)?;
            let rate = worker.state.rate_limits.lock().unwrap().write_bytes_per_sec;
            pace(&mut worker.write_pace_deadline, start, op.bytes.len(), rate);
            worker.account_written(cost, op.bytes.len() as u64);
            Ok(duration_us(start.elapsed()).max(1))
        })?;
        trace.sync = true;
        self.run_traced(trace, |worker| {
            let start = Instant::now();
            let delay = worker.state.rate_limits.lock().unwrap().sync_delay;
            if !delay.is_zero() {
                thread::sleep(delay);
            }
            worker.publication.sync(
                Event {
                    point: Point::Sync,
                    ..event
                },
                worker.log.as_ref().unwrap(),
            )?;
            finish_log_write(
                &worker.state,
                write_us,
                duration_us(start.elapsed()).max(1),
            );
            worker.refresh_space();
            Ok(())
        })
    }

    fn close_backing(&mut self, path: &Path) {
        if let Some(writer) = self.writers.remove(path) {
            self.dirty_bytes -= writer.dirty_bytes;
            self.state
                .dirty_unsynced_bytes
                .fetch_sub(writer.dirty_bytes, Relaxed);
        }
        self.readers.pop(path);
    }

    fn reclaim_backing(&mut self, op: Reclaim) -> Result<bool> {
        let packs = match op {
            Reclaim::SyncLog { end } => {
                let file = OpenOptions::new().write(true).open(self.root.join(super::LOG_NAME))?;
                if file.metadata()?.len() != end {
                    return Err(invalid("log length changed before reclaim"));
                }
                let delay = self.state.rate_limits.lock().unwrap().sync_delay;
                if !delay.is_zero() {
                    thread::sleep(delay);
                }
                file.sync_all()?;
                return Ok(false);
            }
            Reclaim::Backings { packs } => packs,
        };
        if !plain_directory(&self.root.join("data"))? {
            return Err(invalid("missing data directory during v5 reclaim"));
        }
        let mut released = false;
        if plain_directory(&self.root.join("data").join("packs"))? {
            for pack in packs {
                released |= self.reclaim_shard(&pack_path(&self.root, pack))?;
            }
        }
        Ok(released)
    }

    fn reclaim_shard(&mut self, path: &Path) -> Result<bool> {
        self.close_backing(path);
        let bytes = remove_shard(path)?;
        self.publication.sub_physical_bytes(bytes);
        Ok(bytes != 0)
    }
}

fn respond<T>(cost: QueueCost, reply: Reply<T>, result: Result<T>) {
    drop(cost);
    reply.send(result);
}

fn target_op(target: Target) -> &'static str {
    match target {
        Target::Data => "v5_data",
        Target::Parity => "v5_parity",
        _ => unreachable!(),
    }
}

fn ewma(counter: &AtomicU64, sample: u64) {
    let old = counter.load(Relaxed);
    let value = if old == 0 {
        sample
    } else {
        ((u128::from(old) * 7 + u128::from(sample)) / 8) as u64
    };
    counter.store(value, Relaxed);
}

fn bytes_per_second(bytes: u64, us: u64) -> u64 {
    (u128::from(bytes) * 1_000_000 / u128::from(us)).min(u128::from(u64::MAX)) as u64
}

fn finish_write(member: &Member, bytes: u64, write_us: u64, sync_us: u64) {
    let elapsed = write_us.saturating_add(sync_us);
    ewma(&member.sync_latency_ewma_us, sync_us);
    ewma(&member.stats.write_latency_ewma_us, elapsed);
    if bytes >= BULK_SAMPLE_BYTES {
        ewma(
            &member.stats.write_throughput_ewma_bps,
            bytes_per_second(bytes, elapsed),
        );
    }
}

fn finish_log_write(member: &Member, write_us: u64, sync_us: u64) {
    ewma(&member.stats.write_latency_ewma_us, write_us.saturating_add(sync_us));
}

fn check_root(id: u32, root: &Path) -> Result<()> {
    for (name, directory) in [(crate::common::manifest::MANIFEST_NAME, false), ("data", true)] {
        let info = fs::symlink_metadata(root.join(name)).and_then(|info| {
            if (directory && info.is_dir()) || (!directory && info.is_file()) {
                Ok(())
            } else {
                Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "unexpected backing type",
                ))
            }
        });
        if let Err(source) = info {
            return Err(PoolError::MemberIo {
                member_id: id,
                op: crate::MemberOp::Probe,
                disconnected: true,
                source: io::Error::new(
                    io::ErrorKind::NotConnected,
                    format!("v5 member backing is unavailable ({name}): {source}"),
                ),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use crate::v5::V5Pool;
    use crate::{
        CacheMode, NodeKind, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
    };

    const WAIT: Duration = Duration::from_secs(3);

    fn runtime(temp: &Path, count: u32) -> (MemberIoRuntime, BTreeMap<u32, PathBuf>) {
        let roots: BTreeMap<_, _> = (0..count)
            .map(|id| {
                let root = temp.join(id.to_string());
                fs::create_dir(&root).unwrap();
                (id, root)
            })
            .collect();
        let publication = Arc::new(Publication::new(roots.keys().copied()));
        let runtime =
            MemberIoRuntime::start(&roots, publication, &Arc::new(Vec::new()), WAIT).unwrap();
        (runtime, roots)
    }

    fn append(path: &Path, offset: u64, bytes: Vec<u8>) -> WriteAppend {
        WriteAppend {
            target: Target::Data,
            path: path.to_path_buf(),
            expected_offset: offset,
            bytes,
        }
    }

    fn receive<T>(runtime: &MemberIoRuntime, ticket: Ticket<T>) -> T {
        runtime
            .wait(ticket, WAIT)
            .unwrap_or_else(|err| panic!("{}", err.reason))
    }

    #[test]
    fn pace_offsets_oversleep_on_the_next_slice() {
        // Keep both simulated deadlines in the past so the test needs no real sleep.
        let start = Instant::now() - Duration::from_secs(1);
        let slice_time = Duration::from_nanos(26_214_400);
        let mut deadline = None;

        pace(&mut deadline, start, WRITE_SLICE_BYTES, 20_000_000);
        assert_eq!(deadline, Some(start + slice_time));

        let second_start = start + Duration::from_micros(31_250);
        pace(&mut deadline, second_start, WRITE_SLICE_BYTES, 20_000_000);
        let target = deadline.unwrap();
        assert_eq!(target, start + slice_time * 2);
        assert_eq!(target - second_start, Duration::from_nanos(21_178_800));
    }

    #[test]
    fn pace_resets_after_idle_or_when_unlimited() {
        let start = Instant::now() - Duration::from_secs(1);
        let floor = start - Duration::from_millis(250);
        let slice_time = Duration::from_nanos(26_214_400);
        let mut deadline = Some(floor);

        pace(&mut deadline, start, WRITE_SLICE_BYTES, 20_000_000);
        assert_eq!(deadline, Some(floor + slice_time));

        deadline = Some(floor - Duration::from_millis(1));
        pace(&mut deadline, start, WRITE_SLICE_BYTES, 20_000_000);
        assert_eq!(deadline, Some(start + slice_time));

        pace(&mut deadline, start, WRITE_SLICE_BYTES, 0);
        assert_eq!(deadline, None);
    }

    #[test]
    fn barrier_extends_when_a_slow_worker_finishes_the_first_sync() {
        // The production wait threshold is crossed while file two is in sync.
        // A completed file grants time, whereas starting a syscall alone does not.
        let temp = tempfile::tempdir().unwrap();
        let (io, roots) = runtime(temp.path(), 1);
        let (entered, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        *io.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.target == Target::Data && event.point == Point::Sync {
                entered.send(()).unwrap();
                gate.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(8))
                    .unwrap();
            }
            None
        }));
        io.enqueue_writes(
            0,
            vec![
                append(&roots[&0].join("first.shd"), 0, vec![1; 4096]),
                append(&roots[&0].join("second.shd"), 0, vec![2; 4096]),
            ],
        )
        .unwrap();
        let barrier = io.sync_barrier(0, true);
        started.recv_timeout(WAIT).unwrap();
        let in_sync = io.member_metrics(0).unwrap();
        assert_eq!(in_sync.queued_write_bytes, 0);
        assert_eq!(in_sync.dirty_unsynced_bytes, 8192);
        thread::scope(|scope| {
            let (done, outcome) = mpsc::channel();
            let io = &io;
            scope.spawn(move || {
                done.send(io.wait_epoch(vec![barrier], Duration::from_secs(5)))
                    .unwrap();
            });
            thread::sleep(Duration::from_millis(300));
            release.send(()).unwrap();
            started.recv_timeout(WAIT).unwrap();
            let before_release = outcome.recv_timeout(Duration::from_millis(5100));
            release.send(()).unwrap();
            assert!(matches!(
                before_release,
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            outcome
                .recv_timeout(WAIT)
                .unwrap()
                .unwrap_or_else(|err| panic!("{}", err.reason));
        });
        assert_eq!(io.member_metrics(0).unwrap().dirty_unsynced_bytes, 0);
        assert!(!io.members[&0].unresponsive.load(Relaxed));
    }

    #[test]
    fn shard_frame_is_written_without_a_separate_header_sized_tail() {
        let temp = tempfile::tempdir().unwrap();
        let (io, roots) = runtime(temp.path(), 1);
        let path = roots[&0].join("stripe.shd");
        let data = vec![0xa5; 256 * 1024 + 44];
        let (writes, seen) = mpsc::channel();
        *io.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.target == Target::Data && event.point == Point::Write {
                writes.send((event.offset, event.len)).unwrap();
            }
            None
        }));

        // A 256 KiB stripe plus its 44-byte frame overhead is one
        // publication write. A separate tail costs an extra device write.
        let ticket = io
            .write_batch(0, vec![append(&path, 0, data.clone())])
            .unwrap();
        receive(&io, ticket);
        assert_eq!(seen.try_iter().collect::<Vec<_>>(), [(0, data.len())]);
        assert_eq!(fs::read(path).unwrap(), data);
    }

    #[test]
    fn space_reservation_does_not_wait_for_member_five_sync() {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..6).map(|id| temp.path().join(id.to_string())).collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: RaidMode::Raid5,
                cache_mode: CacheMode::WriteBack,
                stripe_size: 4096,
                reserve_percent: 0,
                meta_dir: Some(temp.path().join("meta")),
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open_with_options(&roots, PoolOpenOptions::default()).unwrap();
        let storage = &pool.pool.storage;
        let io = storage.io.as_ref().unwrap();
        let path = storage.roots[&5].join("reservation-test.shd");

        let (entered, started) = mpsc::channel();
        let (release, permit) = mpsc::channel();
        let permit = Mutex::new(permit);
        *storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.member == Some(5) && event.target == Target::Data && event.point == Point::Sync
            {
                entered.send(()).unwrap();
                let _ = permit.lock().unwrap().recv_timeout(WAIT);
            }
            None
        }));
        io.enqueue_writes(5, vec![append(&path, 0, vec![5; 4096])])
            .unwrap();
        let barrier = io.sync_barrier(5, true).unwrap();
        started.recv_timeout(WAIT).unwrap();
        assert!(io.member_metrics(5).unwrap().inflight_sync);

        // Explorer's first allocation request must use the sample seeded on
        // open, even when member 5 cannot service any queued space requests.
        let start = Instant::now();
        let reservation = pool.try_reserve_space(None, 4096);
        let elapsed = start.elapsed();
        release.send(()).unwrap();
        receive(io, barrier);
        reservation.unwrap();
        assert!(
            elapsed < Duration::from_millis(100),
            "reservation took {elapsed:?}"
        );
        pool.shutdown().unwrap();
    }

    #[test]
    fn read_preempts_a_large_append_at_a_chunk_boundary() {
        let temp = tempfile::tempdir().unwrap();
        let (io, roots) = runtime(temp.path(), 1);
        let path = roots[&0].join("file.shd");
        let prefix = b"committed data";
        fs::write(&path, prefix).unwrap();
        let data: Vec<_> = (0..4 * WRITE_SLICE_BYTES)
            .map(|i| (i % 251) as u8)
            .collect();
        let (chunks, observed) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        let start = prefix.len() as u64;
        *io.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.point == Point::Write {
                chunks.send((event.offset, event.len)).unwrap();
                if event.offset < start + 2 * WRITE_SLICE_BYTES as u64 {
                    gate.lock().unwrap().recv_timeout(WAIT).unwrap();
                }
            }
            None
        }));

        // Hold the first slice, then queue the read on the same writer handle.
        // Keeping the second slice gated proves the read ran at the first boundary.
        let write = io
            .write_batch(0, vec![append(&path, start, data.clone())])
            .unwrap();
        assert_eq!(
            observed.recv_timeout(WAIT).unwrap(),
            (start, WRITE_SLICE_BYTES)
        );
        let read = io.read_ticket(0, &path, 0, prefix.len()).unwrap();
        resume.send(()).unwrap();
        assert_eq!(receive(&io, read), prefix);
        assert_eq!(
            observed.recv_timeout(WAIT).unwrap(),
            (start + WRITE_SLICE_BYTES as u64, WRITE_SLICE_BYTES)
        );
        assert!(matches!(
            write.reply.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        resume.send(()).unwrap();
        receive(&io, write);
        let remaining: Vec<_> = observed.try_iter().collect();
        assert_eq!(
            remaining,
            (2..data.len() / WRITE_SLICE_BYTES)
                .map(|chunk| (
                    start + (chunk * WRITE_SLICE_BYTES) as u64,
                    WRITE_SLICE_BYTES
                ))
                .collect::<Vec<_>>()
        );
        assert_eq!(fs::read(path).unwrap(), [prefix.as_slice(), &data].concat());
    }

    #[test]
    fn log_preempts_an_overdue_background_append() {
        let temp = tempfile::tempdir().unwrap();
        let (io, roots) = runtime(temp.path(), 1);
        let path = roots[&0].join("file.shd");
        let log = roots[&0].join("commit.v5");
        fs::write(&log, []).unwrap();
        let (writes, observed) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        *io.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.point == Point::Write {
                writes.send((event.target, event.offset)).unwrap();
                if event.target == Target::Data && event.offset == 0 {
                    gate.lock().unwrap().recv_timeout(WAIT).unwrap();
                }
            }
            None
        }));

        io.enqueue_writes(0, vec![append(&path, 0, vec![1; 4096])])
            .unwrap();
        assert_eq!(observed.recv_timeout(WAIT).unwrap(), (Target::Data, 0));
        io.enqueue_writes(0, vec![append(&path, 4096, vec![2; 4096])])
            .unwrap();
        // Age the queued write while the worker is gated to exercise the
        // overdue case without depending on thread scheduling or sleep.
        io.shared.scheduler.lock().unwrap().members.get_mut(&0).unwrap().queues[2]
            .front_mut()
            .unwrap()
            .since -= LOWER_QUEUE_MAX_WAIT;
        let log = io.log(0, log, 0, Arc::new(vec![3])).unwrap();
        let barrier = io.sync_barrier(0, true).unwrap();
        resume.send(()).unwrap();
        receive(&io, log);
        receive(&io, barrier);
        assert_eq!(
            observed.try_iter().collect::<Vec<_>>(),
            [(Target::Log, 0), (Target::Data, 4096)]
        );
    }

    #[test]
    fn read_does_not_wait_for_a_hub_write_permit() {
        assert_eq!(crate::UNPOWERED_HUB_MAX_CONCURRENT_WRITES, 1);
        let temp = tempfile::tempdir().unwrap();
        let (io, roots) = runtime(temp.path(), 2);
        io.set_hub_write_limits(HubWriteLimits {
            member_hubs: BTreeMap::from([(0, 7), (1, 7)]),
            limits: BTreeMap::from([(7, crate::UNPOWERED_HUB_MAX_CONCURRENT_WRITES)]),
        });
        let (entered, writing) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        *io.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.point == Point::Write {
                entered.send(event.member.unwrap()).unwrap();
                if event.member == Some(0) {
                    gate.lock().unwrap().recv_timeout(WAIT).unwrap();
                }
            }
            None
        }));
        let path = roots[&1].join("file.shd");
        fs::write(&path, b"x").unwrap();
        let first = io
            .write_batch(0, vec![append(&roots[&0].join("file.shd"), 0, vec![1])])
            .unwrap();
        assert_eq!(writing.recv_timeout(WAIT).unwrap(), 0);
        let second = io.write_batch(1, vec![append(&path, 1, vec![2])]).unwrap();
        assert_eq!(io.member_metrics(1).unwrap().queued_write_bytes, 1);
        let deadline = Instant::now() + WAIT;
        while !io
            .publication
            .flight
            .snapshot()
            .events
            .iter()
            .any(|event| event.member_id == 1 && event.phase == IoTracePhase::HubWaitStart)
        {
            assert!(
                Instant::now() < deadline,
                "member never reached the permit wait"
            );
            thread::sleep(Duration::from_millis(1));
        }
        // The peer still owns the only permit when the real-time read returns.
        assert_eq!(io.read(1, &path, 0, 1).unwrap(), b"x");
        assert!(matches!(writing.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert!(io.publication.flight.snapshot().events.iter().any(|event| {
            event.op == "v5_read"
                && event.priority == "rt"
                && event.hub_id == Some(7)
                && event.member_id == 1
                && event.phase == IoTracePhase::Done
        }));
        release.send(()).unwrap();
        receive(&io, first);
        receive(&io, second);
        assert_eq!(fs::read(path).unwrap(), [b'x', 2]);
    }

    #[test]
    fn slow_member_does_not_hold_free_slots_or_other_hubs() {
        let temp = tempfile::tempdir().unwrap();
        let (io, roots) = runtime(temp.path(), 4);
        io.set_hub_write_limits(HubWriteLimits {
            member_hubs: BTreeMap::from([(0, 0), (1, 0), (2, 0), (3, 1)]),
            limits: BTreeMap::from([(0, 2), (1, 1)]),
        });
        let (entered, writing) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        let active = AtomicUsize::new(0);
        *io.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.point == Point::Write {
                let member = event.member.unwrap();
                if member < 3 {
                    assert!(active.fetch_add(1, SeqCst) < 2);
                }
                if member == 0 {
                    entered.send(member).unwrap();
                    gate.lock().unwrap().recv_timeout(WAIT).unwrap();
                }
                if member < 3 {
                    active.fetch_sub(1, SeqCst);
                }
                if member != 0 {
                    entered.send(member).unwrap();
                }
            }
            None
        }));
        let submit = |member| {
            io.write_batch(
                member,
                vec![append(&roots[&member].join("file.shd"), 0, vec![1])],
            )
            .unwrap()
        };
        let blocked = submit(0);
        assert_eq!(writing.recv_timeout(WAIT).unwrap(), 0);
        let others: Vec<_> = (1..4).map(submit).collect();
        // A stalled write leaves one slot on its hub and every slot on the other hub usable.
        let observed: Vec<_> = (0..3).map(|_| writing.recv_timeout(WAIT)).collect();
        release.send(()).unwrap();
        receive(&io, blocked);
        for ticket in others {
            receive(&io, ticket);
        }
        assert_eq!(
            observed
                .into_iter()
                .collect::<std::result::Result<BTreeSet<_>, _>>()
                .unwrap(),
            BTreeSet::from([1, 2, 3])
        );
    }

    #[test]
    fn pool_stats_expose_measured_read_and_durable_write_rates() {
        const BULK: usize = BULK_SAMPLE_BYTES as usize;
        let temp = tempfile::tempdir().unwrap();
        let roots = vec![temp.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: RaidMode::Raid0,
                cache_mode: CacheMode::WriteThrough,
                stripe_size: BULK,
                compression: crate::CompressionCodec::None,
                reserve_percent: 0,
                meta_dir: Some(temp.path().join("meta")),
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
        let id = pool.create("file", NodeKind::File, 0, false).unwrap().id;
        let (sync_started, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.target == Target::Data && event.point == Point::Sync {
                sync_started.send(()).unwrap();
                gate.lock().unwrap().recv_timeout(WAIT).unwrap();
            }
            None
        }));
        let before = pool.stats().disks[0].clone();
        let io = pool.storage.io.as_ref().unwrap();
        let bytes = vec![5; BULK];
        thread::scope(|scope| {
            let write = scope.spawn(|| pool.write_at(id, 0, &bytes));
            started.recv_timeout(WAIT).unwrap();
            let during = pool.stats().disks[0].clone();
            let in_sync = io.member_metrics(0).unwrap();
            release.send(()).unwrap();
            write.join().unwrap().unwrap();
            // The write counters advance before durability. The rate changes
            // only after sync, and the in-flight barrier counts as pending work.
            assert!(in_sync.inflight_sync);
            assert_eq!(in_sync.queued_write_bytes, 0);
            assert!(during.bytes_written > before.bytes_written);
            assert!(during.pending_ops > 0);
            assert_eq!(
                during.write_throughput_ewma_bps,
                before.write_throughput_ewma_bps
            );
        });
        assert_eq!(before.write_throughput_ewma_bps, 0);
        let mut read = vec![0; BULK];
        assert_eq!(pool.read_at(id, 0, &mut read).unwrap(), read.len());
        assert_eq!(read, vec![5; BULK]);
        let stats = &pool.stats().disks[0];
        let metrics = io.member_metrics(0).unwrap();
        assert!(stats.read_ops > 0 && stats.bytes_read > 0);
        assert!(stats.write_ops > 0 && stats.bytes_written > 0);
        assert!(stats.shard_write_us > 0 && stats.shard_sync_us > 0 && stats.shard_sync_count > 0);
        assert!(stats.read_latency_ewma_us > 0 && stats.read_throughput_ewma_bps > 0);
        assert!(stats.write_latency_ewma_us > 0 && stats.write_throughput_ewma_bps > 0);
        assert_eq!(stats.write_throughput_ewma_bps, metrics.effective_write_bps);
        assert!(metrics.sync_latency_ewma_us > 0);
        assert_eq!(stats.pending_ops, 0);
        pool.create("metadata", NodeKind::File, 0, false).unwrap();
        assert_eq!(
            pool.stats().disks[0].write_throughput_ewma_bps,
            stats.write_throughput_ewma_bps
        );
        pool.set_member_rate_limits(
            0,
            MemberRateLimits {
                write_bytes_per_sec: 4_000_000,
                ..MemberRateLimits::default()
            },
        )
        .unwrap();
        assert_eq!(io.member_metrics(0).unwrap().effective_write_bps, 4_000_000);
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn rate_limit_is_visible_before_the_first_sync() {
        let temp = tempfile::tempdir().unwrap();
        let (io, _) = runtime(temp.path(), 1);
        let limits = MemberRateLimits {
            write_bytes_per_sec: 4_000_000,
            ..MemberRateLimits::default()
        };
        io.set_member_rate_limits(0, limits).unwrap();
        let metrics = io.member_metrics(0).unwrap();
        assert_eq!(metrics.sync_latency_ewma_us, 0);
        assert_eq!(metrics.effective_write_bps, 4_000_000);
        io.set_member_rate_limits(0, MemberRateLimits::default()).unwrap();
        assert_eq!(io.member_metrics(0).unwrap().effective_write_bps, 0);
    }

    #[test]
    fn member_check_does_not_wait_for_member_sync() {
        let temp = tempfile::tempdir().unwrap();
        let (io, roots) = runtime(temp.path(), 2);
        fs::write(roots[&1].join(crate::common::manifest::MANIFEST_NAME), b"{}").unwrap();
        fs::create_dir_all(roots[&1].join("data")).unwrap();
        let (sync_started, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        *io.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.member == Some(1) && event.target == Target::Data && event.point == Point::Sync
            {
                sync_started.send(()).unwrap();
                gate.lock().unwrap().recv_timeout(WAIT).unwrap();
            }
            None
        }));
        let shard = pack_path(&roots[&1], 9);
        let batch = io
            .write_batch(1, vec![append(&shard, 0, vec![0xab; 4096])])
            .unwrap();
        started.recv_timeout(WAIT).unwrap();
        assert!(io.is_syncing(1));
        let check = io.check(1).unwrap();
        io.wait_all([Ok(check)], Duration::from_millis(500))
            .unwrap_or_else(|err| panic!("{}", err.reason));
        release.send(()).unwrap();
        io.wait_all([Ok(batch)], WAIT)
            .unwrap_or_else(|err| panic!("{}", err.reason));
        io.shutdown();
    }
}
