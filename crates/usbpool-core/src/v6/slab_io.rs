use super::{
    crc32c::{decode_crc_row, encode_crc_row, verify_cluster_crc, verify_mirror_patch, CrcRow},
    degraded::cluster_crc, member_crc_dir, slab_bin_name, slab_crc_name,
    superblock::MemberRoot,
    CLUSTER_SIZE, DATA_DIR_NAME, SLAB_BYTES, SLAB_CRC_BYTES, SLAB_CRC_ROW_BYTES, SLAB_STRIPES,
    STRIPE_CLUSTERS, STRIPE_SIZE,
};
use crate::{
    common::flight::IoFlightRecorder, IoFlightSnapshot, IoTraceEvent, IoTracePhase, MemberOp,
    PoolError, Result, UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
};
use lru::LruCache;
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    marker::PhantomData,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc, Condvar, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub const DEFAULT_HANDLE_CACHE: usize = 256;

#[derive(Clone, Debug)]
pub struct SlabMember {
    pub location: MemberRoot,
    /// Set for members whose simultaneous writes must be limited on this hub.
    pub hub_id: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoPriority {
    Read,
    Meta,
    Background,
    FastWrite,
    StragglerDrain,
}

impl IoPriority {
    fn label(self) -> &'static str {
        match self {
            Self::Read => "rt",
            Self::Meta => "meta",
            Self::Background => "bg",
            Self::FastWrite => "fast",
            Self::StragglerDrain => "straggler",
        }
    }

    fn hub_priority(self) -> HubPriority {
        match self {
            Self::Read => HubPriority::Read,
            Self::Meta | Self::FastWrite => HubPriority::FastWrite,
            Self::Background | Self::StragglerDrain => HubPriority::StragglerDrain,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum HubPriority {
    Read = 0,
    FastWrite = 1,
    StragglerDrain = 2,
}

const PRIORITY_LEVELS: usize = 3;
const MAX_FAST_PASSES: usize = 4;
const MAX_STARVATION_WAIT: Duration = Duration::from_millis(500);
const BURST_TIME: Duration = Duration::from_millis(250);
const BURST_BYTES: usize = 4 * 1024 * 1024;
const BURST_OPS: usize = 16;
const CANCEL_POLL: Duration = Duration::from_millis(10);
const DEFAULT_COOLDOWN: Duration = Duration::from_millis(60);

thread_local! {
    static ACTIVE_HUB_PERMITS: Cell<usize> = const { Cell::new(0) };
}

pub(crate) fn active_hub_permits() -> usize {
    ACTIVE_HUB_PERMITS.get()
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum HubOpKind {
    Read,
    Write,
    Sync,
    Delete,
    Create,
    MetaWrite,
}

impl HubOpKind {
    fn label(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Sync => "flush",
            Self::Delete => "delete",
            Self::Create => "create",
            Self::MetaWrite => "superblock",
        }
    }
}

struct HubWaiter {
    ticket: u64,
    queued: Instant,
}

struct HeavyOp {
    member: u32,
    path: Option<PathBuf>,
    done_at: Instant,
    cooldown: Duration,
}

#[derive(Default)]
struct HubState {
    active: usize,
    next_ticket: u64,
    waiting: [VecDeque<HubWaiter>; PRIORITY_LEVELS],
    fast_passes: usize,
    limit: usize,
    cooldown: Duration,
    last_heavy: Option<HeavyOp>,
    last_flushed: Option<Instant>,
}

impl HubState {
    fn enqueue(&mut self, priority: HubPriority) -> u64 {
        let ticket = self.next_ticket;
        self.next_ticket = self.next_ticket.wrapping_add(1);
        self.waiting[priority as usize].push_back(HubWaiter {
            ticket,
            queued: Instant::now(),
        });
        ticket
    }

    fn select_queue(&self, now: Instant) -> Option<usize> {
        let oldest = self
            .waiting
            .iter()
            .enumerate()
            .filter_map(|(index, queue)| Some((index, queue.front()?)))
            .filter(|(_, waiter)| now.duration_since(waiter.queued) >= MAX_STARVATION_WAIT)
            .min_by_key(|(_, waiter)| (waiter.queued, waiter.ticket));
        if let Some((index, _)) = oldest {
            return Some(index);
        }
        let drain = HubPriority::StragglerDrain as usize;
        if !self.waiting[drain].is_empty() && self.fast_passes >= MAX_FAST_PASSES {
            return Some(drain);
        }
        self.waiting.iter().position(|queue| !queue.is_empty())
    }

    fn grant(&mut self, index: usize) {
        let drain = HubPriority::StragglerDrain as usize;
        if index == drain || self.waiting[drain].is_empty() {
            self.fast_passes = 0;
        } else {
            self.fast_passes += 1;
        }
        self.waiting[index].pop_front();
        self.active += 1;
    }

    #[cfg(test)]
    fn try_grant(
        &mut self,
        limit: usize,
        priority: HubPriority,
        ticket: u64,
        now: Instant,
    ) -> bool {
        let index = priority as usize;
        if self.active >= limit
            || self.select_queue(now) != Some(index)
            || self.waiting[index].front().map(|waiter| waiter.ticket) != Some(ticket)
        {
            return false;
        }
        self.grant(index);
        true
    }

    fn cooldown_until(&self, member: u32, op: HubOpKind) -> Option<Instant> {
        let last = self
            .last_heavy
            .as_ref()
            .filter(|last| last.member != member)?;
        let delay = if op == HubOpKind::Read {
            last.cooldown / 3
        } else {
            last.cooldown
        };
        last.done_at.checked_add(delay)
    }
}

type HubLock = Arc<(Mutex<HubState>, Condvar)>;

#[derive(Default)]
struct HubLimiterState {
    limits: BTreeMap<u32, usize>,
    cooldowns: BTreeMap<u32, u64>,
    hubs: BTreeMap<u32, HubLock>,
}

pub struct HubWriteLimiter {
    max: NonZeroUsize,
    state: Mutex<HubLimiterState>,
    cancelled: AtomicBool,
    protection_enabled: bool,
    flush_on_switch: bool,
}

impl Default for HubWriteLimiter {
    fn default() -> Self {
        Self::new(NonZeroUsize::new(UNPOWERED_HUB_MAX_CONCURRENT_WRITES).unwrap())
    }
}

impl HubWriteLimiter {
    pub fn new(max: NonZeroUsize) -> Self {
        Self {
            max,
            state: Mutex::default(),
            cancelled: AtomicBool::new(false),
            protection_enabled: true,
            flush_on_switch: false,
        }
    }

    pub(crate) fn with_policy(
        limits: BTreeMap<u32, usize>,
        cooldowns: BTreeMap<u32, u64>,
        protection_enabled: bool,
        flush_on_switch: bool,
    ) -> Self {
        let mut limiter = Self {
            protection_enabled,
            flush_on_switch,
            ..Self::default()
        };
        limiter.state.get_mut().unwrap().cooldowns = cooldowns;
        limiter.set_limits(limits);
        limiter
    }

    pub(crate) fn with_updated_limits(&self, limits: BTreeMap<u32, usize>) -> Self {
        Self::with_policy(
            limits,
            self.state.lock().unwrap().cooldowns.clone(),
            self.protection_enabled,
            self.flush_on_switch,
        )
    }

    fn hub(&self, id: u32) -> HubLock {
        let mut state = self.state.lock().unwrap();
        let limit = state.limits.get(&id).copied().unwrap_or(self.max.get());
        let cooldown = state
            .cooldowns
            .get(&id)
            .copied()
            .map(Duration::from_millis)
            .unwrap_or(DEFAULT_COOLDOWN);
        Arc::clone(state.hubs.entry(id).or_insert_with(|| {
            Arc::new((
                Mutex::new(HubState {
                    limit,
                    cooldown,
                    ..HubState::default()
                }),
                Condvar::new(),
            ))
        }))
    }

    pub fn acquire(&self, hub_id: Option<u32>) -> HubWritePermit {
        self.acquire_with_priority(hub_id, HubPriority::FastWrite)
    }

    pub fn acquire_with_priority(
        &self,
        hub_id: Option<u32>,
        priority: HubPriority,
    ) -> HubWritePermit {
        // The legacy API reserves capacity without performing a member operation.
        let mut permit = self
            .acquire_member_op(
                hub_id,
                u32::MAX,
                priority,
                HubOpKind::Write,
                &AtomicBool::new(false),
            )
            .unwrap();
        if permit.tracked {
            ACTIVE_HUB_PERMITS.set(active_hub_permits() - 1);
            permit.tracked = false;
        }
        permit
    }

    pub fn acquire_member_op(
        &self,
        hub_id: Option<u32>,
        member: u32,
        priority: HubPriority,
        op: HubOpKind,
        cancel: &AtomicBool,
    ) -> Option<HubWritePermit> {
        if self.cancelled.load(Ordering::Acquire) || cancel.load(Ordering::Acquire) {
            return None;
        }
        let Some(id) = hub_id else {
            return Some(HubWritePermit::default());
        };
        let hub = self.hub(id);
        let index = priority as usize;
        let mut state = hub.0.lock().unwrap();
        let ticket = state.enqueue(priority);
        let mut throttle = Duration::ZERO;
        loop {
            if self.cancelled.load(Ordering::Acquire) || cancel.load(Ordering::Acquire) {
                state.waiting[index].retain(|waiter| waiter.ticket != ticket);
                hub.1.notify_all();
                return None;
            }
            let now = Instant::now();
            if state.active < state.limit
                && state.select_queue(now) == Some(index)
                && state.waiting[index]
                    .front()
                    .is_some_and(|waiter| waiter.ticket == ticket)
            {
                if let Some(remaining) = self
                    .protection_enabled
                    .then(|| state.cooldown_until(member, op))
                    .flatten()
                    .and_then(|until| until.checked_duration_since(now))
                    .filter(|remaining| !remaining.is_zero())
                {
                    state = hub
                        .1
                        .wait_timeout(state, remaining.min(CANCEL_POLL))
                        .unwrap()
                        .0;
                    throttle += now.elapsed();
                    continue;
                }
                let flush = if self.protection_enabled && self.flush_on_switch && state.limit == 1 {
                    state
                        .last_heavy
                        .as_ref()
                        .filter(|last| {
                            last.member != member && Some(last.done_at) != state.last_flushed
                        })
                        .and_then(|last| {
                            Some((
                                last.done_at,
                                last.path.clone()?,
                                if op == HubOpKind::Read {
                                    last.cooldown / 3
                                } else {
                                    last.cooldown
                                },
                            ))
                        })
                } else {
                    None
                };
                state.grant(index);
                hub.1.notify_all();
                drop(state);
                ACTIVE_HUB_PERMITS.set(active_hub_permits() + 1);
                return Some(HubWritePermit {
                    hub: Some(hub),
                    member,
                    throttle,
                    flush,
                    path: None,
                    heavy: false,
                    extended: false,
                    tracked: true,
                    protection_enabled: self.protection_enabled,
                    thread_local: PhantomData,
                });
            }
            state = hub.1.wait_timeout(state, CANCEL_POLL).unwrap().0;
        }
    }

    pub(crate) fn cancel_all(&self) {
        self.cancelled.store(true, Ordering::Release);
        for hub in self.state.lock().unwrap().hubs.values() {
            let _guard = hub.0.lock().unwrap();
            hub.1.notify_all();
        }
    }

    fn wake(&self, hub_id: Option<u32>) {
        if let Some(id) = hub_id {
            let hub = self.hub(id);
            let _guard = hub.0.lock().unwrap();
            hub.1.notify_all();
        }
    }

    pub(crate) fn set_limits(&self, mut limits: BTreeMap<u32, usize>) {
        for limit in limits.values_mut() {
            *limit = (*limit).max(1);
        }
        let mut state = self.state.lock().unwrap();
        for (id, hub) in &state.hubs {
            hub.0.lock().unwrap().limit = limits.get(id).copied().unwrap_or(self.max.get());
            hub.1.notify_all();
        }
        state.limits = limits;
    }

    pub(crate) fn limits_snapshot(&self) -> BTreeMap<u32, usize> {
        self.state.lock().unwrap().limits.clone()
    }
}

#[derive(Default)]
pub struct HubWritePermit {
    hub: Option<HubLock>,
    member: u32,
    path: Option<PathBuf>,
    heavy: bool,
    extended: bool,
    throttle: Duration,
    flush: Option<(Instant, PathBuf, Duration)>,
    tracked: bool,
    protection_enabled: bool,
    thread_local: PhantomData<Rc<()>>,
}

impl HubWritePermit {
    fn protection_enabled(&self) -> bool {
        self.protection_enabled
    }

    fn should_yield(&self) -> bool {
        self.hub.as_ref().is_none_or(|hub| {
            let state = hub.0.lock().unwrap();
            state.limit != 1
                || !state.waiting[HubPriority::Read as usize].is_empty()
                || state
                    .waiting
                    .iter()
                    .filter_map(VecDeque::front)
                    .any(|waiter| waiter.queued.elapsed() >= BURST_TIME)
        })
    }

    fn flush_switch(&mut self, cancel: &AtomicBool) -> io::Result<()> {
        if let Some((done_at, path, cooldown)) = self.flush.take() {
            let volume = platform::volume_root(&path)?;
            if platform::flush_volume(&volume)? {
                let hub = self.hub.as_ref().unwrap();
                let started = Instant::now();
                let mut state = hub.0.lock().unwrap();
                if let Some(last) = state
                    .last_heavy
                    .as_mut()
                    .filter(|last| last.done_at == done_at)
                {
                    last.done_at = started;
                    state.last_flushed = Some(started);
                }
                while let Some(remaining) = cooldown.checked_sub(started.elapsed()) {
                    if cancel.load(Ordering::Acquire) {
                        return Err(io::ErrorKind::Interrupted.into());
                    }
                    state = hub
                        .1
                        .wait_timeout(state, remaining.min(CANCEL_POLL))
                        .unwrap()
                        .0;
                }
                self.throttle += started.elapsed();
            }
        }
        Ok(())
    }

    fn finish(&mut self, op: HubOpKind, elapsed: Duration, evicted_dirty: bool) {
        self.heavy |= op != HubOpKind::Read || evicted_dirty;
        self.extended |= elapsed >= Duration::from_millis(100)
            || matches!(op, HubOpKind::Create | HubOpKind::Delete);
    }
}

impl Drop for HubWritePermit {
    fn drop(&mut self) {
        if let Some(hub) = &self.hub {
            if self.tracked {
                ACTIVE_HUB_PERMITS.set(active_hub_permits() - 1);
            }
            let mut state = hub.0.lock().unwrap();
            if self.heavy {
                let cooldown = if self.extended && !state.cooldown.is_zero() {
                    state
                        .cooldown
                        .saturating_mul(2)
                        .min(Duration::from_millis(200))
                } else {
                    state.cooldown
                };
                state.last_heavy = Some(HeavyOp {
                    member: self.member,
                    path: self.path.take(),
                    done_at: Instant::now(),
                    cooldown,
                });
                state.last_flushed = None;
            }
            state.active -= 1;
            hub.1.notify_all();
        }
    }
}

pub(crate) fn member_op_gated<T>(
    limiter: &HubWriteLimiter,
    flight: &IoFlightRecorder,
    member: &SlabMember,
    kind: HubOpKind,
    bytes: usize,
    label: &'static str,
    cancel: &AtomicBool,
    apply: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let mut trace = IoTraceEvent::new(member.location.member_id as usize, member.hub_id);
    trace.op = label;
    trace.priority = IoPriority::Meta.label();
    trace.bytes = bytes;
    trace.op_count = 1;
    trace.sync = kind == HubOpKind::MetaWrite;
    flight.record(trace.clone());
    let waiting = Instant::now();
    let mut permit = limiter
        .acquire_member_op(
            member.hub_id,
            member.location.member_id,
            HubPriority::FastWrite,
            kind,
            cancel,
        )
        .ok_or_else(|| io::Error::from(io::ErrorKind::Interrupted))?;
    trace.hub_wait_ms = waiting.elapsed().as_millis() as u64;
    trace.throttle_ms = permit.throttle.as_millis() as u64;
    trace.phase = IoTracePhase::Start;
    flight.record(trace.clone());
    permit.path = Some(member.location.root.clone());
    let throttle = permit.throttle;
    let started = Instant::now();
    let result = permit
        .flush_switch(cancel)
        .map_err(|e| member.location.error(MemberOp::Sync, e))
        .and_then(|()| apply());
    let elapsed = started
        .elapsed()
        .saturating_sub(permit.throttle.saturating_sub(throttle));
    trace.throttle_ms = permit.throttle.as_millis() as u64;
    permit.finish(kind, elapsed, false);
    trace.io_ms = elapsed.as_millis() as u64;
    trace.phase = if result.is_ok() {
        IoTracePhase::Done
    } else {
        IoTracePhase::Error
    };
    trace.detail = result.as_ref().err().map(ToString::to_string);
    flight.record(trace);
    result
}

pub(crate) fn write_atomic_gated(
    limiter: &HubWriteLimiter,
    flight: &IoFlightRecorder,
    member: &SlabMember,
    target: &Path,
    bytes: &[u8],
    op_label: &'static str,
    cancel: &AtomicBool,
) -> Result<()> {
    let op = if op_label == "superblock" {
        MemberOp::Manifest
    } else {
        MemberOp::Write
    };
    member_op_gated(
        limiter,
        flight,
        member,
        HubOpKind::MetaWrite,
        bytes.len(),
        op_label,
        cancel,
        || {
            crate::common::durable_fs::write_atomic(target, bytes, true)
                .map_err(|error| member.location.error(op, error))
        },
    )
}

struct CachedFile {
    file: File,
    dirty: bool,
    writable: bool,
}

struct MemberFiles {
    read_only: bool,
    dir: PathBuf,
    volume: PathBuf,
    crc_dir: PathBuf,
    bin_handles: LruCache<u32, CachedFile>,
    crc_handles: LruCache<u32, CachedFile>,
    evicted_dirty: bool,
}

impl MemberFiles {
    fn paths(&self, slab: u32, crc: bool) -> PathBuf {
        if crc {
            self.crc_dir.join(slab_crc_name(slab))
        } else {
            self.dir.join(slab_bin_name(slab))
        }
    }

    fn get(&mut self, slab: u32, crc: bool, writing: bool) -> io::Result<&mut File> {
        let path = self.paths(slab, crc);
        let handles = if crc { &mut self.crc_handles } else { &mut self.bin_handles };
        if handles
            .peek(&slab)
            .is_none_or(|entry| writing && !entry.writable)
        {
            if writing && self.read_only {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "read-only slab runtime",
                ));
            }
            let mut options = OpenOptions::new();
            options.read(true).write(writing);
            #[cfg(windows)]
            if self.read_only {
                use std::os::windows::fs::OpenOptionsExt;
                use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
                options.share_mode(FILE_SHARE_READ);
            }
            let file = options.open(path)?;
            let length = if crc { SLAB_CRC_BYTES } else { SLAB_BYTES };
            if file.metadata()?.len() != length {
                return Err(bad_data("wrong slab file length"));
            }
            if !handles.contains(&slab) && handles.len() == handles.cap().get() {
                if let Some((_, entry)) = handles.peek_lru() {
                    if entry.dirty {
                        self.evicted_dirty |= !crc;
                        entry.file.sync_all()?;
                    }
                }
                handles.pop_lru();
            }
            handles.put(
                slab,
                CachedFile {
                    file,
                    dirty: false,
                    writable: writing,
                },
            );
        }
        let entry = handles.get_mut(&slab).unwrap();
        entry.dirty |= writing;
        Ok(&mut entry.file)
    }

    fn create(&mut self, slab: u32) -> io::Result<()> {
        let bin = self.paths(slab, false);
        let crc = self.paths(slab, true);
        create_sized_file(&bin, SLAB_BYTES, true)?;
        self.crc_handles.pop(&slab);
        if let Err(error) = crate::common::durable_fs::write_atomic(
            &crc,
            &[0; SLAB_CRC_BYTES as usize],
            true,
        ) {
            let _ = fs::remove_file(bin);
            return Err(error);
        }
        crate::common::durable_fs::sync_parent(&bin)
    }

    fn ensure_local_crc_backfilled(&mut self, slab: u32) -> io::Result<()> {
        debug_assert!(!self.read_only);
        let path = self.paths(slab, true);
        if self.crc_handles.contains(&slab) || path.try_exists()? {
            return Ok(());
        }
        let bin = self.get(slab, false, false)?;
        bin.seek(SeekFrom::Start(0))?;
        let mut row = vec![0; STRIPE_SIZE];
        let mut image = [0; SLAB_CRC_BYTES as usize];
        for encoded in image.chunks_exact_mut(SLAB_CRC_ROW_BYTES) {
            bin.read_exact(&mut row)?;
            encoded.copy_from_slice(&encode_crc_row(&compute_crc_row(&row, u16::MAX)));
        }
        crate::common::durable_fs::write_atomic(&path, &image, false)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_volume_and_handles(false).map(|_| ())
    }

    fn flush_volume_and_handles(&mut self, force_fallback: bool) -> io::Result<bool> {
        let volume_synced = if force_fallback { false } else { platform::flush_volume(&self.volume)? };
        self.flush_handles(volume_synced)?;
        Ok(volume_synced)
    }

    fn flush_handles(&mut self, volume_synced: bool) -> io::Result<()> {
        for (handles, already_synced) in [
            (&mut self.bin_handles, volume_synced),
            (&mut self.crc_handles, false),
        ] {
            for (_, entry) in handles.iter_mut() {
                if entry.dirty && !already_synced {
                    entry.file.sync_all()?;
                }
                entry.dirty = false;
            }
        }
        Ok(())
    }

    fn crc_row(&mut self, slab: u32, row: u8) -> io::Result<CrcRow> {
        validate_row(row)?;
        match self.stored_crc_row(slab, row) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let data = self.read_data_runs(slab, row, u16::MAX)?;
                Ok(compute_crc_row(&data, u16::MAX))
            }
            result => result,
        }
    }

    fn stored_crc_row(&mut self, slab: u32, row: u8) -> io::Result<CrcRow> {
        let file = self.get(slab, true, false)?;
        file.seek(SeekFrom::Start(u64::from(row) * SLAB_CRC_ROW_BYTES as u64))?;
        let mut bytes = [0; SLAB_CRC_ROW_BYTES];
        file.read_exact(&mut bytes)?;
        Ok(decode_crc_row(&bytes))
    }

    fn read(&mut self, slab: u32, row: u8, mask: u16) -> io::Result<Vec<u8>> {
        self.read_with_crcs(slab, row, mask).map(|(bytes, _)| bytes)
    }

    fn read_with_crcs(&mut self, slab: u32, row: u8, mask: u16) -> io::Result<(Vec<u8>, CrcRow)> {
        validate_row(row)?;
        let stored = self.stored_crc_row(slab, row);
        let crcs = match stored {
            Ok(crcs) => Some(crcs),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let output = self.read_data_runs(slab, row, mask)?;
        let Some(crcs) = crcs else {
            let crcs = compute_crc_row(&output, mask);
            return Ok((output, crcs));
        };
        for (cluster, buf) in mask_slots(mask).zip(output.chunks_exact(CLUSTER_SIZE)) {
            if !verify_cluster_crc(buf, crcs[cluster]) {
                return Err(bad_data(format!(
                    "CRC32C mismatch at slab {slab}, row {row}, cluster {cluster}"
                )));
            }
        }
        Ok((output, crcs))
    }

    fn read_data_runs(&mut self, slab: u32, row: u8, mask: u16) -> io::Result<Vec<u8>> {
        let file = self.get(slab, false, false)?;
        let mut output = vec![0; mask.count_ones() as usize * CLUSTER_SIZE];
        let mut packed = output.as_mut_slice();
        for (cluster, len) in mask_runs(mask) {
            let (run, rest) = packed.split_at_mut(len * CLUSTER_SIZE);
            file.seek(SeekFrom::Start(cluster_offset(row, cluster)))?;
            file.read_exact(run)?;
            packed = rest;
        }
        Ok(output)
    }

    fn write(
        &mut self,
        slab: u32,
        row: u8,
        mask: u16,
        data: &[u8],
        crcs: &CrcRow,
    ) -> io::Result<()> {
        self.write_image(slab, row, mask, data, crcs, true)
    }

    fn write_image(
        &mut self,
        slab: u32,
        row: u8,
        mask: u16,
        data: &[u8],
        crcs: &CrcRow,
        check_unchanged_crcs: bool,
    ) -> io::Result<()> {
        validate_row(row)?;
        if data.len() != mask.count_ones() as usize * CLUSTER_SIZE {
            return Err(bad_data("write length does not match cluster mask"));
        }
        self.ensure_local_crc_backfilled(slab)?;
        if (check_unchanged_crcs && mask != u16::MAX && {
            let old_crcs = self.crc_row(slab, row)?;
            (0..STRIPE_CLUSTERS).any(|i| mask & (1 << i) == 0 && old_crcs[i] != crcs[i])
        }) || mask_slots(mask)
            .zip(data.chunks_exact(CLUSTER_SIZE))
            .any(|(i, buf)| !verify_cluster_crc(buf, crcs[i]))
        {
            return Err(bad_data(format!(
                "inconsistent CRC row for slab {slab}, row {row}"
            )));
        }
        self.write_data_runs(slab, row, mask, data)?;
        let crc_file = self.get(slab, true, true)?;
        crc_file.seek(SeekFrom::Start(u64::from(row) * SLAB_CRC_ROW_BYTES as u64))?;
        crc_file.write_all(&encode_crc_row(crcs))
    }

    fn write_mirror_patch(
        &mut self,
        slab: u32,
        row: u8,
        mask: u16,
        data: &[u8],
        crcs: &CrcRow,
    ) -> io::Result<()> {
        validate_row(row)?;
        if !verify_mirror_patch(mask, data, crcs) {
            return Err(bad_data(format!(
                "invalid mirror patch mask, length or CRC for slab {slab}, row {row}"
            )));
        }

        self.ensure_local_crc_backfilled(slab)?;
        self.write_data_runs(slab, row, mask, data)?;

        let crc_file = self.get(slab, true, true)?;
        let row_offset = usize::from(row) * SLAB_CRC_ROW_BYTES;
        let encoded = encode_crc_row(crcs);
        for (cluster, len) in mask_runs(mask) {
            let start = cluster * 4;
            crc_file.seek(SeekFrom::Start((row_offset + start) as u64))?;
            crc_file.write_all(&encoded[start..start + len * 4])?;
        }
        Ok(())
    }

    fn write_data_runs(
        &mut self,
        slab: u32,
        row: u8,
        mask: u16,
        mut data: &[u8],
    ) -> io::Result<()> {
        let file = self.get(slab, false, true)?;
        for (cluster, len) in mask_runs(mask) {
            let (run, rest) = data.split_at(len * CLUSTER_SIZE);
            file.seek(SeekFrom::Start(cluster_offset(row, cluster)))?;
            file.write_all(run)?;
            data = rest;
        }
        Ok(())
    }
}

fn compute_crc_row(data: &[u8], mask: u16) -> CrcRow {
    let mut row = [0; STRIPE_CLUSTERS];
    for (slot, cluster) in mask_slots(mask).zip(data.chunks_exact(CLUSTER_SIZE)) {
        row[slot] = cluster_crc(cluster);
    }
    row
}

fn create_sized_file(path: &Path, size: u64, sparse: bool) -> io::Result<()> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    let result = (|| {
        platform::configure_file(&file, sparse)?;
        file.set_len(size)?;
        file.sync_all()
    })();
    drop(file);
    if result.is_err() {
        let _ = fs::remove_file(path);
    }
    result
}

fn validate_row(row: u8) -> io::Result<()> {
    if row as usize >= SLAB_STRIPES {
        return Err(bad_data("slab row out of range"));
    }
    Ok(())
}

fn mask_slots(mask: u16) -> impl Iterator<Item = usize> {
    (0..STRIPE_CLUSTERS).filter(move |&i| mask & (1 << i) != 0)
}

fn mask_runs(mask: u16) -> impl Iterator<Item = (usize, usize)> {
    let mut remaining = u32::from(mask);
    std::iter::from_fn(move || {
        if remaining == 0 {
            return None;
        }
        let first = remaining.trailing_zeros();
        let len = (remaining >> first).trailing_ones();
        remaining &= !(((1 << len) - 1) << first);
        Some((first as usize, len as usize))
    })
}

fn cluster_offset(row: u8, cluster: usize) -> u64 {
    (row as usize * STRIPE_SIZE + cluster * CLUSTER_SIZE) as u64
}

fn bad_data(detail: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, detail.into())
}

type ApplyJob =
    Box<dyn FnOnce(&mut MemberFiles, &mut HubWritePermit, Duration, &AtomicBool) + Send>;

struct Job {
    kind: HubOpKind,
    bytes: usize,
    apply: ApplyJob,
}

#[derive(Default)]
struct Queue {
    jobs: [VecDeque<Job>; PRIORITY_LEVELS],
    closed: bool,
    abandoned: bool,
}

struct Worker {
    member: SlabMember,
    queue: Arc<(Mutex<Queue>, Condvar)>,
    thread: Mutex<Option<JoinHandle<()>>>,
    cancel: Arc<AtomicBool>,
    limiter: Arc<HubWriteLimiter>,
}

impl Worker {
    fn abandon(&self) {
        {
            let mut queue = self.queue.0.lock().unwrap();
            queue.closed = true;
            queue.abandoned = true;
            self.cancel.store(true, Ordering::Release);
            queue.jobs.iter_mut().for_each(VecDeque::clear);
        }
        self.limiter.wake(self.member.hub_id);
        self.queue.1.notify_all();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.abandon();
        if let Some(thread) = self.thread.get_mut().unwrap().take() {
            let _ = thread.join();
        }
    }
}

#[cfg(windows)]
fn cancel_synchronous_io(thread: &JoinHandle<()>) {
    use std::os::windows::io::{AsRawHandle, RawHandle};

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CancelSynchronousIo(thread: RawHandle) -> i32;
    }

    // The JoinHandle owns this handle until the join or its drop.
    unsafe { CancelSynchronousIo(thread.as_raw_handle()) };
}

#[cfg(not(windows))]
fn cancel_synchronous_io(_: &JoinHandle<()>) {}

#[derive(Default)]
struct MemberPerf {
    window_bytes: u64,
    window_io_us: u64,
    ewma_kib_s: Option<u64>,
}

impl MemberPerf {
    const MIN_SPEED: u64 = 128;
    const MAX_SPEED: u64 = 512_000;

    fn record(&mut self, op: MemberOp, bytes: u64, io_us: u64) {
        match op {
            MemberOp::Write if bytes > 0 => {
                self.window_bytes += bytes;
                self.window_io_us += io_us.max(1);
            }
            MemberOp::Sync => self.window_io_us += io_us,
            _ => return,
        }
        if self.window_bytes >= 4 * 1024 * 1024
            || (op == MemberOp::Sync && self.window_bytes >= 256 * 1024)
        {
            let sample = (u128::from(self.window_bytes) * 1_000_000
                / u128::from(self.window_io_us.max(1))
                / 1024)
                .clamp(u128::from(Self::MIN_SPEED), u128::from(Self::MAX_SPEED))
                as u64;
            self.ewma_kib_s = Some(match self.ewma_kib_s {
                Some(previous) => (previous * 7 + sample * 3) / 10,
                None => sample,
            });
            self.window_bytes = 0;
            self.window_io_us = 0;
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct FlushOutcome {
    pub volume_synced: bool,
    pub runtime_gen: u64,
}

static NEXT_RUNTIME_GENERATION: AtomicU64 = AtomicU64::new(1);

pub struct SlabIoRuntime {
    read_only: bool,
    generation: u64,
    #[cfg(test)]
    force_flush_volume_fallback: AtomicBool,
    workers: BTreeMap<u32, Worker>,
    flight: Arc<IoFlightRecorder>,
    perf: Arc<Mutex<BTreeMap<u32, MemberPerf>>>,
    wb_wake: Option<Arc<super::member_spill::WbWake>>,
}

impl SlabIoRuntime {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    #[cfg(test)]
    pub(crate) fn force_flush_volume_fallback(&self) {
        self.force_flush_volume_fallback.store(true, Ordering::Relaxed);
    }

    pub fn open(members: Vec<SlabMember>, meta_dir: &Path) -> Result<Self> {
        Self::with_options(
            members,
            meta_dir,
            NonZeroUsize::new(DEFAULT_HANDLE_CACHE).unwrap(),
            Arc::default(),
        )
    }

    pub fn with_options(
        members: Vec<SlabMember>,
        meta_dir: &Path,
        handle_cache: NonZeroUsize,
        limiter: Arc<HubWriteLimiter>,
    ) -> Result<Self> {
        Self::with_recorder(members, meta_dir, handle_cache, limiter, Arc::default(), false)
    }

    pub(crate) fn with_recorder(
        members: Vec<SlabMember>,
        meta_dir: &Path,
        handle_cache: NonZeroUsize,
        limiter: Arc<HubWriteLimiter>,
        flight: Arc<IoFlightRecorder>,
        read_only: bool,
    ) -> Result<Self> {
        let mut workers = BTreeMap::new();
        let mut labels = BTreeMap::new();
        for member in members {
            let location = &member.location;
            let id = location.member_id;
            if labels.insert(id, location.label.clone()).is_some() {
                return Err(location.error(MemberOp::Open, bad_data("duplicate member ID")));
            }
            let volume = platform::volume_root(&location.root)
                .map_err(|e| location.error(MemberOp::Probe, e))?;
            let (label, filesystem) =
                platform::volume_info(&volume).map_err(|e| location.error(MemberOp::Probe, e))?;
            validate_filesystem(location, &label, &filesystem)?;
            let dir = location.root.join(DATA_DIR_NAME);
            let cancel = Arc::new(AtomicBool::new(false));
            if !dir.is_dir() && !read_only {
                let mut permit = limiter
                    .acquire_member_op(member.hub_id, id, HubPriority::FastWrite, HubOpKind::Create, &cancel)
                    .ok_or(PoolError::Cancelled)?;
                permit.path = Some(location.root.clone());
                let started = Instant::now();
                let result = permit.flush_switch(&cancel).and_then(|()| fs::create_dir_all(&dir));
                permit.finish(HubOpKind::Create, started.elapsed(), false);
                result.map_err(|e| location.error(MemberOp::Directory, e))?;
            }
            let data_volume = if read_only && !dir.try_exists()? {
                volume.clone()
            } else {
                platform::volume_root(&dir).map_err(|e| location.error(MemberOp::Probe, e))?
            };
            if data_volume != volume {
                return Err(location.error(
                    MemberOp::Directory,
                    bad_data("data directory resolves to a different volume"),
                ));
            }
            let mut files = MemberFiles {
                read_only,
                dir,
                volume,
                crc_dir: member_crc_dir(meta_dir, id),
                bin_handles: LruCache::new(handle_cache),
                crc_handles: LruCache::new(handle_cache),
                evicted_dirty: false,
            };
            let queue = Arc::new((Mutex::new(Queue::default()), Condvar::new()));
            let source = Arc::clone(&queue);
            let worker_cancel = Arc::clone(&cancel);
            let worker_limiter = Arc::clone(&limiter);
            let hub_id = member.hub_id;
            let root = location.root.clone();
            let thread = thread::Builder::new()
                .name(format!("v6-member-{id}"))
                .spawn(move || loop {
                    let mut pending = source
                        .1
                        .wait_while(source.0.lock().unwrap(), |queue| {
                            !queue.closed && queue.jobs.iter().all(VecDeque::is_empty)
                        })
                        .unwrap();
                    if pending.closed {
                        break;
                    }
                    let priority = pending
                        .jobs
                        .iter()
                        .position(|jobs| !jobs.is_empty())
                        .unwrap();
                    let mut job = pending.jobs[priority].pop_front().unwrap();
                    drop(pending);
                    let waiting = Instant::now();
                    let Some(mut permit) = worker_limiter.acquire_member_op(
                        hub_id,
                        id,
                        [
                            HubPriority::Read,
                            HubPriority::FastWrite,
                            HubPriority::StragglerDrain,
                        ][priority],
                        job.kind,
                        &worker_cancel,
                    ) else {
                        break;
                    };
                    permit.path = Some(root.clone());
                    let mut hub_wait = waiting.elapsed();
                    let mut burst_bytes = 0;
                    let mut burst_ops = 0;
                    let burst_started = Instant::now();
                    let mut priority = priority;
                    loop {
                        if worker_cancel.load(Ordering::Acquire) {
                            break;
                        }
                        burst_bytes += job.bytes;
                        burst_ops += 1;
                        (job.apply)(&mut files, &mut permit, hub_wait, &worker_cancel);
                        if !permit.protection_enabled()
                            || burst_bytes >= BURST_BYTES
                            || burst_ops >= BURST_OPS
                            || burst_started.elapsed() >= BURST_TIME
                            || permit.should_yield()
                        {
                            break;
                        }
                        let mut pending = source.0.lock().unwrap();
                        if pending.closed {
                            break;
                        }
                        let Some(next) = pending.jobs[..=priority]
                            .iter()
                            .position(|jobs| !jobs.is_empty())
                        else {
                            break;
                        };
                        if burst_bytes + pending.jobs[next][0].bytes > BURST_BYTES {
                            break;
                        }
                        job = pending.jobs[next].pop_front().unwrap();
                        priority = next;
                        hub_wait = Duration::ZERO;
                        permit.throttle = Duration::ZERO;
                    }
                })
                .map_err(|e| location.error(MemberOp::Open, e))?;
            workers.insert(
                id,
                Worker {
                    member,
                    queue,
                    thread: Mutex::new(Some(thread)),
                    cancel,
                    limiter: Arc::clone(&limiter),
                },
            );
        }
        flight.set_member_labels(labels);
        Ok(Self {
            read_only,
            generation: NEXT_RUNTIME_GENERATION.fetch_add(1, Ordering::Relaxed),
            #[cfg(test)]
            force_flush_volume_fallback: AtomicBool::new(false),
            workers,
            flight,
            perf: Arc::default(),
            wb_wake: None,
        })
    }

    pub(crate) fn cancel_pending(&self) {
        for worker in self.workers.values() {
            worker.abandon();
        }
        for worker in self.workers.values() {
            if let Some(thread) = worker.thread.lock().unwrap().as_ref() {
                cancel_synchronous_io(thread);
            }
        }
    }

    pub(crate) fn shutdown_bounded(
        &self,
        timeout: Duration,
        meta_dir: &Path,
        lock_file: Arc<impl Send + Sync + 'static>,
    ) -> usize {
        self.cancel_pending();
        let mut threads: Vec<_> = self
            .workers
            .values()
            .filter_map(|worker| worker.thread.lock().unwrap().take())
            .collect();
        let deadline = Instant::now() + timeout;
        while !threads.is_empty() {
            let mut index = 0;
            while index < threads.len() {
                if threads[index].is_finished() {
                    let _ = threads.swap_remove(index).join();
                } else {
                    index += 1;
                }
            }
            if threads.is_empty() || Instant::now() >= deadline {
                break;
            }
            for worker in &threads {
                cancel_synchronous_io(worker);
            }
            thread::sleep(
                Duration::from_millis(5).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
        let detached = threads.len();
        for worker in threads {
            crate::v6::pool::watch_zombie(meta_dir, Some(Arc::clone(&lock_file)), worker);
        }
        detached
    }

    pub(crate) fn with_wb_wake(mut self, wake: Arc<super::member_spill::WbWake>) -> Self {
        self.wb_wake = Some(wake);
        self
    }

    pub(crate) fn member_write_speeds(&self) -> BTreeMap<u32, u64> {
        self.perf
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(&id, perf)| perf.ewma_kib_s.map(|speed| (id, speed)))
            .collect()
    }

    pub(crate) fn seed_member_write_speeds(&self, speeds: &BTreeMap<u32, u64>) {
        let mut perf = self.perf.lock().unwrap();
        for (&id, &speed) in speeds {
            perf.entry(id).or_default().ewma_kib_s =
                Some(speed.clamp(MemberPerf::MIN_SPEED, MemberPerf::MAX_SPEED));
        }
    }

    pub fn flight_snapshot(&self) -> IoFlightSnapshot {
        self.flight.snapshot()
    }

    pub fn create_slab(&self, member: u32, slab: u32) -> Result<()> {
        self.enqueue_kind(
            member,
            IoPriority::Meta,
            MemberOp::Write,
            HubOpKind::Create,
            0,
            move |files| files.create(slab),
        )?
        .wait()
    }

    pub fn read_crc_row(&self, member: u32, slab: u32, row: u8) -> Result<CrcRow> {
        self.submit(
            member,
            IoPriority::Read,
            MemberOp::Read,
            SLAB_CRC_ROW_BYTES,
            move |files| {
                validate_row(row)?;
                files.crc_row(slab, row)
            },
        )
    }

    pub fn read_clusters(&self, member: u32, slab: u32, row: u8, mask: u16) -> Result<Vec<u8>> {
        self.enqueue_read_clusters(member, slab, row, mask)?.wait()
    }

    pub(crate) fn enqueue_read_clusters(
        &self,
        member: u32,
        slab: u32,
        row: u8,
        mask: u16,
    ) -> Result<Completion<Vec<u8>>> {
        self.enqueue(
            member,
            IoPriority::Read,
            MemberOp::Read,
            SLAB_CRC_ROW_BYTES + mask.count_ones() as usize * CLUSTER_SIZE,
            move |files| files.read(slab, row, mask),
        )
    }

    pub(crate) fn enqueue_read_clusters_with_crcs(
        &self,
        member: u32,
        slab: u32,
        row: u8,
        mask: u16,
    ) -> Result<Completion<(Vec<u8>, CrcRow)>> {
        self.enqueue(
            member,
            IoPriority::Read,
            MemberOp::Read,
            SLAB_CRC_ROW_BYTES + mask.count_ones() as usize * CLUSTER_SIZE,
            move |files| files.read_with_crcs(slab, row, mask),
        )
    }

    pub fn write_clusters(
        &self,
        member: u32,
        slab: u32,
        row: u8,
        priority: IoPriority,
        write: super::redo::RedoMemberWrite,
    ) -> Result<()> {
        self.submit(
            member,
            priority,
            MemberOp::Write,
            write.data_bytes.len() + SLAB_CRC_ROW_BYTES,
            move |files| {
                if write.member_id != member {
                    return Err(bad_data("write member ID differs from destination"));
                }
                files.write(
                    slab,
                    row,
                    write.cluster_mask,
                    &write.data_bytes,
                    &write.row_crcs,
                )
            },
        )
    }

    pub(crate) fn flush_member(&self, member: u32) -> Result<()> {
        self.enqueue_flush_member(member, IoPriority::Meta)?.wait()
    }

    pub(crate) fn enqueue_flush_member(
        &self,
        member: u32,
        priority: IoPriority,
    ) -> Result<Completion<()>> {
        self.enqueue(member, priority, MemberOp::Sync, 0, MemberFiles::flush)
    }

    pub(crate) fn enqueue_flush_member_outcome(
        &self,
        member: u32,
        priority: IoPriority,
    ) -> Result<Completion<FlushOutcome>> {
        let runtime_gen = self.generation();
        #[cfg(test)]
        let fallback = self.force_flush_volume_fallback.load(Ordering::Relaxed);
        #[cfg(not(test))]
        let fallback = false;
        self.enqueue(member, priority, MemberOp::Sync, 0, move |files| {
            Ok(FlushOutcome { volume_synced: files.flush_volume_and_handles(fallback)?, runtime_gen })
        })
    }

    #[cfg(all(test, windows))]
    pub(crate) fn has_dirty_handles_for_test(&self, member: u32) -> Result<bool> {
        self.enqueue(member, IoPriority::Meta, MemberOp::Read, 0, |files| {
            Ok(files.bin_handles.iter().chain(files.crc_handles.iter()).any(|(_, entry)| entry.dirty))
        })?.wait()
    }

    pub(crate) fn flush_dirty_members_timeout(
        &self,
        members: impl IntoIterator<Item = u32>,
        deadline: Instant,
        cancel: &AtomicBool,
    ) -> Result<()> {
        let remaining = || {
            if cancel.load(Ordering::Acquire) {
                return Err(PoolError::NotWritable);
            }
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out flushing dirty handles before replacing the I/O runtime",
                )
                .into());
            }
            Ok(timeout)
        };
        for member in members {
            remaining()?;
            let completion = self.enqueue(member, IoPriority::Meta, MemberOp::Sync, 0, |files| {
                files.flush_handles(false)
            })?;
            loop {
                if let Some(result) = completion.wait_timeout(remaining()?.min(CANCEL_POLL)) {
                    remaining()?;
                    result?;
                    break;
                }
            }
        }
        remaining().map(|_| ())
    }

    pub(crate) fn apply_redo(
        &self,
        slab: u32,
        row: u8,
        priority: IoPriority,
        write: super::redo::RedoMemberWrite,
    ) -> Result<()> {
        self.enqueue_member_piece(slab, row, priority, write)?
            .wait()
    }

    pub(crate) fn enqueue_member_piece(
        &self,
        slab: u32,
        row: u8,
        priority: IoPriority,
        write: crate::v6::redo::RedoMemberWrite,
    ) -> Result<Completion<()>> {
        self.enqueue_redo(slab, row, priority, write, false, false)
    }

    /// Enqueue a validated mirror record's member write for live I/O or replay.
    /// The completion includes the member flush when requested.
    pub(crate) fn enqueue_mirror_patch(
        &self,
        slab: u32,
        row: u8,
        priority: IoPriority,
        write: super::redo::RedoMemberWrite,
        flush: bool,
    ) -> Result<Completion<()>> {
        self.enqueue_redo(slab, row, priority, write, flush, true)
    }

    fn enqueue_redo(
        &self,
        slab: u32,
        row: u8,
        priority: IoPriority,
        write: super::redo::RedoMemberWrite,
        flush: bool,
        mirror: bool,
    ) -> Result<Completion<()>> {
        let crc_bytes = if mirror {
            write.cluster_mask.count_ones() as usize * 4
        } else {
            SLAB_CRC_ROW_BYTES
        };
        let write_member = if mirror {
            MemberFiles::write_mirror_patch
        } else {
            |files: &mut MemberFiles, slab, row, mask, data: &[u8], crcs: &CrcRow| {
                files.write_image(slab, row, mask, data, crcs, false)
            }
        };
        self.enqueue(
            write.member_id,
            priority,
            MemberOp::Write,
            write.data_bytes.len() + crc_bytes,
            move |files| {
                write_member(
                    files,
                    slab,
                    row,
                    write.cluster_mask,
                    &write.data_bytes,
                    &write.row_crcs,
                )?;
                if flush {
                    files.flush()?;
                }
                Ok(())
            },
        )
    }

    pub(crate) fn write_and_flush_row(
        &self,
        slab: u32,
        row: u8,
        priority: IoPriority,
        writes: impl IntoIterator<Item = super::redo::RedoMemberWrite>,
    ) -> Vec<Result<()>> {
        let pending: Vec<_> = writes
            .into_iter()
            .map(|w| self.enqueue_redo(slab, row, priority, w, true, false))
            .collect();
        pending.into_iter().map(|pending| pending?.wait()).collect()
    }

    pub(crate) fn enqueue_row_no_flush(
        &self,
        slab: u32,
        row: u8,
        priority: IoPriority,
        writes: impl IntoIterator<Item = super::redo::RedoMemberWrite>,
    ) -> Vec<Result<Completion<()>>> {
        writes
            .into_iter()
            .map(|write| self.enqueue_member_piece(slab, row, priority, write))
            .collect()
    }

    pub(crate) fn flush_members(&self, members: impl IntoIterator<Item = u32>) -> Vec<Result<()>> {
        let pending: Vec<_> = members
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|id| self.enqueue_flush_member(id, IoPriority::Meta))
            .collect();
        pending.into_iter().map(|pending| pending?.wait()).collect()
    }

    pub(crate) fn backfill_slab_crcs(&self, member: u32, slab: u32) -> Result<()> {
        self.enqueue_kind(member, IoPriority::Meta, MemberOp::Write, HubOpKind::Create, 0, move |files| {
            if files.paths(slab, false).try_exists()? {
                files.ensure_local_crc_backfilled(slab)?;
            }
            Ok(())
        })?.wait()
    }

    pub(crate) fn ensure_slab(&self, member: u32, slab: u32) -> Result<()> {
        self.enqueue_ensure_slab(member, slab, false)?.wait()
    }

    pub(crate) fn ensure_slab_members(
        &self,
        members: impl IntoIterator<Item = u32>,
        slab: u32,
        create_new: bool,
    ) -> Vec<Result<()>> {
        let pending: Vec<_> = members
            .into_iter()
            .map(|id| self.enqueue_ensure_slab(id, slab, create_new))
            .collect();
        pending.into_iter().map(|job| job?.wait()).collect()
    }

    pub(crate) fn enqueue_ensure_slab(
        &self,
        member: u32,
        slab: u32,
        create_new: bool,
    ) -> Result<Completion<()>> {
        self.enqueue_kind(
            member,
            IoPriority::Meta,
            MemberOp::Write,
            HubOpKind::Create,
            0,
            move |files| {
                if create_new || !files.paths(slab, false).try_exists()? {
                    files.create(slab)?;
                } else {
                    files.ensure_local_crc_backfilled(slab)?;
                }
                files.get(slab, false, false)?;
                files.get(slab, true, false)?;
                Ok(())
            },
        )
    }

    pub(crate) fn delete_slab_members(
        &self,
        members: impl IntoIterator<Item = u32>,
        slab: u32,
    ) -> Vec<Result<()>> {
        let pending: Vec<_> = members
            .into_iter()
            .map(|member| {
                self.enqueue_kind(
                    member,
                    IoPriority::Meta,
                    MemberOp::Write,
                    HubOpKind::Delete,
                    0,
                    move |files| {
                        files.bin_handles.pop(&slab);
                        files.crc_handles.pop(&slab);
                        for path in [
                            files.paths(slab, false),
                            files.paths(slab, true),
                            files.dir.join(slab_crc_name(slab)),
                        ] {
                            match fs::remove_file(&path) {
                                Ok(()) => crate::common::durable_fs::sync_parent(&path)?,
                                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                                Err(error) => return Err(error),
                            }
                        }
                        Ok(())
                    },
                )
            })
            .collect();
        pending.into_iter().map(|job| job?.wait()).collect()
    }

    fn submit<T: Send + 'static>(
        &self,
        id: u32,
        priority: IoPriority,
        op: MemberOp,
        bytes: usize,
        apply: impl FnOnce(&mut MemberFiles) -> io::Result<T> + Send + 'static,
    ) -> Result<T> {
        self.enqueue(id, priority, op, bytes, apply)?.wait()
    }

    fn enqueue<T: Send + 'static>(
        &self,
        id: u32,
        priority: IoPriority,
        op: MemberOp,
        bytes: usize,
        apply: impl FnOnce(&mut MemberFiles) -> io::Result<T> + Send + 'static,
    ) -> Result<Completion<T>> {
        let kind = match op {
            MemberOp::Read => HubOpKind::Read,
            MemberOp::Sync => HubOpKind::Sync,
            _ => HubOpKind::Write,
        };
        self.enqueue_kind(id, priority, op, kind, bytes, apply)
    }

    fn enqueue_kind<T: Send + 'static>(
        &self,
        id: u32,
        priority: IoPriority,
        op: MemberOp,
        kind: HubOpKind,
        bytes: usize,
        apply: impl FnOnce(&mut MemberFiles) -> io::Result<T> + Send + 'static,
    ) -> Result<Completion<T>> {
        if self.read_only && kind != HubOpKind::Read {
            return Err(PoolError::NotWritable);
        }
        let worker = self
            .workers
            .get(&id)
            .ok_or_else(|| PoolError::MissingMembers {
                member_ids: vec![id],
            })?;
        let member = &worker.member;
        let hub = member.hub_id;
        let (send, receive) = mpsc::sync_channel(1);
        let flight = Arc::clone(&self.flight);
        let perf = Arc::clone(&self.perf);
        let wb_wake = match op {
            MemberOp::Write | MemberOp::Sync => self.wb_wake.clone(),
            _ => None,
        };
        let mut trace = IoTraceEvent::new(id as usize, hub);
        trace.op = kind.label();
        trace.priority = priority.label();
        trace.sync = op == MemberOp::Sync;
        trace.op_count = 1;
        trace.bytes = bytes;
        let queued = Instant::now();
        self.flight.record(trace.clone());
        let apply = Box::new(
            move |files: &mut MemberFiles,
                  permit: &mut HubWritePermit,
                  hub_wait: Duration,
                  cancel: &AtomicBool| {
                trace.queue_wait_ms = queued.elapsed().saturating_sub(hub_wait).as_millis() as u64;
                trace.hub_wait_ms = hub_wait.as_millis() as u64;
                trace.throttle_ms = permit.throttle.as_millis() as u64;
                trace.phase = IoTracePhase::Start;
                flight.record(trace.clone());
                let throttle = permit.throttle;
                let started = Instant::now();
                files.evicted_dirty = false;
                let result = permit.flush_switch(cancel).and_then(|()| apply(files));
                let elapsed = started
                    .elapsed()
                    .saturating_sub(permit.throttle.saturating_sub(throttle));
                trace.throttle_ms = permit.throttle.as_millis() as u64;
                permit.finish(kind, elapsed, files.evicted_dirty);
                trace.sync |= files.evicted_dirty;
                trace.io_ms = elapsed.as_millis() as u64;
                if result.is_ok() && ((op == MemberOp::Write && bytes > 0) || op == MemberOp::Sync)
                {
                    perf.lock().unwrap().entry(id).or_default().record(
                        op,
                        bytes as u64,
                        elapsed.as_micros() as u64,
                    );
                }
                trace.phase = if result.is_ok() {
                    IoTracePhase::Done
                } else {
                    IoTracePhase::Error
                };
                trace.detail = result.as_ref().err().map(ToString::to_string);
                flight.record(trace);
                let _ = send.send(result);
                if let Some(wake) = wb_wake {
                    wake.notify();
                }
            },
        );
        let mut queue = worker.queue.0.lock().unwrap();
        if queue.closed || queue.abandoned || worker.limiter.cancelled.load(Ordering::Acquire) {
            return Err(member.location.error(op, io::Error::new(
                io::ErrorKind::Interrupted,
                "slab worker stopped",
            )));
        }
        queue.jobs[priority.hub_priority() as usize].push_back(Job {
            kind,
            bytes: if kind == HubOpKind::Write {
                bytes.min(STRIPE_SIZE)
            } else {
                bytes
            },
            apply,
        });
        worker.queue.1.notify_one();
        Ok(Completion {
            receive,
            location: member.location.clone(),
            op,
            read_only: self.read_only,
        })
    }
}

pub(crate) struct Completion<T> {
    receive: mpsc::Receiver<io::Result<T>>,
    location: MemberRoot,
    op: MemberOp,
    read_only: bool,
}

impl<T> Completion<T> {
    fn io_result(&self, result: io::Result<T>) -> Result<T> {
        result.map_err(|error| {
            if self.read_only && error.raw_os_error() == Some(32) {
                PoolError::Busy
            } else {
                self.location.error(self.op, error)
            }
        })
    }
    pub(crate) fn try_wait(&mut self) -> Option<Result<T>> {
        match self.receive.try_recv() {
            Ok(result) => Some(self.io_result(result)),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => Some(Err(self
                .location
                .error(self.op, io::Error::other("slab worker stopped")))),
        }
    }

    pub(crate) fn wait_timeout(&self, timeout: Duration) -> Option<Result<T>> {
        match self.receive.recv_timeout(timeout) {
            Ok(result) => Some(self.io_result(result)),
            Err(mpsc::RecvTimeoutError::Timeout) => None,
            Err(mpsc::RecvTimeoutError::Disconnected) => Some(Err(self
                .location
                .error(self.op, io::Error::other("slab worker stopped")))),
        }
    }

    pub(crate) fn wait(self) -> Result<T> {
        let result = self.receive.recv().map_err(|_| {
            self.location
                .error(self.op, io::Error::other("slab worker stopped"))
        })?;
        self.io_result(result)
    }
}

fn validate_filesystem(location: &MemberRoot, label: &str, filesystem: &str) -> Result<()> {
    if filesystem.eq_ignore_ascii_case("NTFS") {
        return Ok(());
    }
    Err(PoolError::UnsupportedFormat(format!(
        "member {}, volume {label:?} (configured {:?}), filesystem {filesystem}: NTFS required",
        location.member_id, location.label
    )))
}

#[cfg(windows)]
mod platform {
    use super::*;
    use crate::common::win_quiet::QuietVolumes;
    use std::{
        os::windows::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
            io::AsRawHandle,
        },
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::{
        Storage::FileSystem::{
            FlushFileBuffers, GetVolumeInformationW, GetVolumeNameForVolumeMountPointW,
            GetVolumePathNameW, COMPRESSION_FORMAT_NONE, FILE_ATTRIBUTE_COMPRESSED,
            FILE_SHARE_READ, FILE_SHARE_WRITE,
        },
        System::{
            Ioctl::{FSCTL_SET_COMPRESSION, FSCTL_SET_SPARSE},
            IO::DeviceIoControl,
        },
    };

    fn ok(value: i32) -> io::Result<()> {
        if value == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn wide(path: &Path) -> io::Result<Vec<u16>> {
        let mut wide: Vec<_> = path.as_os_str().encode_wide().collect();
        if wide.contains(&0) {
            return Err(bad_data("NUL in volume path"));
        }
        wide.push(0);
        Ok(wide)
    }

    fn end(buf: &[u16]) -> usize {
        buf.iter().position(|&c| c == 0).unwrap_or(buf.len())
    }

    pub(super) fn volume_root(path: &Path) -> io::Result<PathBuf> {
        use std::os::windows::ffi::OsStringExt;
        let _quiet = QuietVolumes::try_new()?;
        let path = wide(&fs::canonicalize(path)?)?;
        let mut root = vec![0; 32768];
        ok(unsafe { GetVolumePathNameW(path.as_ptr(), root.as_mut_ptr(), root.len() as u32) })?;
        Ok(std::ffi::OsString::from_wide(&root[..end(&root)]).into())
    }

    pub(super) fn volume_info(root: &Path) -> io::Result<(String, String)> {
        let _quiet = QuietVolumes::try_new()?;
        let root = wide(root)?;
        let mut label = [0u16; 256];
        let mut filesystem = [0u16; 64];
        ok(unsafe {
            GetVolumeInformationW(
                root.as_ptr(),
                label.as_mut_ptr(),
                label.len() as u32,
                null_mut(),
                null_mut(),
                null_mut(),
                filesystem.as_mut_ptr(),
                filesystem.len() as u32,
            )
        })?;
        Ok((
            String::from_utf16_lossy(&label[..end(&label)]),
            String::from_utf16_lossy(&filesystem[..end(&filesystem)]),
        ))
    }

    pub(super) fn configure_file(file: &File, sparse: bool) -> io::Result<()> {
        let _quiet = QuietVolumes::try_new()?;
        let mut returned = 0;
        // Clear inherited compression where it exists. Uncompressed volumes do not
        // need to implement this control code to host sparse slabs.
        if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_COMPRESSED != 0 {
            let compression = COMPRESSION_FORMAT_NONE;
            ok(unsafe {
                DeviceIoControl(
                    file.as_raw_handle().cast(),
                    FSCTL_SET_COMPRESSION,
                    (&compression as *const u16).cast(),
                    2,
                    null_mut(),
                    0,
                    &mut returned,
                    null_mut(),
                )
            })?;
        }
        if sparse {
            ok(unsafe {
                DeviceIoControl(
                    file.as_raw_handle().cast(),
                    FSCTL_SET_SPARSE,
                    null(),
                    0,
                    null_mut(),
                    0,
                    &mut returned,
                    null_mut(),
                )
            })?;
        }
        Ok(())
    }

    pub(super) fn flush_volume(root: &Path) -> io::Result<bool> {
        let _quiet = QuietVolumes::try_new()?;
        let mut guid = [0u16; 64];
        let root = wide(root)?;
        let result = (|| {
            ok(unsafe {
                GetVolumeNameForVolumeMountPointW(
                    root.as_ptr(),
                    guid.as_mut_ptr(),
                    guid.len() as u32,
                )
            })?;
            let guid = String::from_utf16_lossy(&guid[..end(&guid)]);
            let guid = guid
                .strip_prefix(r"\\?\")
                .and_then(|s| s.strip_suffix('\\'))
                .ok_or_else(|| bad_data("invalid Windows volume GUID path"))?;
            let device = format!(r"\\.\{guid}");
            let file = OpenOptions::new()
                .write(true)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .open(device)?;
            ok(unsafe { FlushFileBuffers(file.as_raw_handle().cast()) })
        })();
        match result {
            Ok(()) => Ok(true),
            Err(e) if matches!(e.raw_os_error(), Some(1 | 2 | 3 | 5 | 15 | 50)) => Ok(false),
            Err(e) => Err(e),
        }
    }
}

#[cfg(not(windows))]
mod platform {
    use super::*;

    pub(super) fn volume_root(path: &Path) -> io::Result<PathBuf> {
        Ok(path.into())
    }
    pub(super) fn volume_info(_: &Path) -> io::Result<(String, String)> {
        Ok((String::new(), "unsupported non-Windows platform".into()))
    }
    pub(super) fn configure_file(_: &File, _: bool) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub(super) fn flush_volume(_: &Path) -> io::Result<bool> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn disabled_protection_runs_each_job_with_a_fresh_permit() {
        let dir = tempfile::tempdir().unwrap();
        let limiter = HubWriteLimiter::with_policy(
            BTreeMap::from([(1, 1)]), BTreeMap::new(), false, false,
        );
        let runtime = SlabIoRuntime::with_options(
            vec![SlabMember {
                hub_id: Some(1),
                location: MemberRoot {
                    member_id: 0,
                    label: "member".into(),
                    root: dir.path().to_owned(),
                },
            }],
            dir.path(),
            NonZeroUsize::new(DEFAULT_HANDLE_CACHE).unwrap(),
            Arc::new(limiter),
        ).unwrap();
        let queue = &runtime.workers[&0].queue;
        let (send, receive) = std::sync::mpsc::channel();
        let mut pending = queue.0.lock().unwrap();
        for _ in 0..2 {
            let send = send.clone();
            pending.jobs[HubPriority::FastWrite as usize].push_back(Job {
                kind: HubOpKind::Read,
                bytes: 0,
                apply: Box::new(move |_, permit, _, _| {
                    send.send(permit.extended).unwrap();
                    permit.extended = true;
                }),
            });
        }
        drop(pending);
        queue.1.notify_one();
        for _ in 0..2 {
            assert!(!receive.recv_timeout(Duration::from_secs(2)).unwrap());
        }
    }

    #[test]
    fn hub_grants_read_then_fast_write_then_straggler_drain() {
        use HubPriority::*;
        let mut hub = HubState::default();
        let drain = hub.enqueue(StragglerDrain);
        let fast = hub.enqueue(FastWrite);
        let read = hub.enqueue(Read);
        let now = Instant::now();

        assert!(!hub.try_grant(1, StragglerDrain, drain, now));
        assert!(!hub.try_grant(1, FastWrite, fast, now));
        assert!(hub.try_grant(1, Read, read, now));
        assert!(!hub.try_grant(1, FastWrite, fast, now));
        hub.active -= 1;
        assert!(hub.try_grant(1, FastWrite, fast, now));
        hub.active -= 1;
        assert!(hub.try_grant(1, StragglerDrain, drain, now));
    }

    #[test]
    fn hub_forces_one_drain_slot_after_four_passes() {
        use HubPriority::*;
        let mut hub = HubState::default();
        let first_drain = hub.enqueue(StragglerDrain);
        let second_drain = hub.enqueue(StragglerDrain);
        let now = hub.waiting[StragglerDrain as usize][0].queued;
        for _ in 0..4 {
            let fast = hub.enqueue(FastWrite);
            assert!(!hub.try_grant(1, StragglerDrain, first_drain, now));
            assert!(hub.try_grant(1, FastWrite, fast, now));
            hub.active -= 1;
        }
        let read = hub.enqueue(Read);
        assert!(!hub.try_grant(1, Read, read, now));
        assert!(!hub.try_grant(1, StragglerDrain, second_drain, now));
        assert!(hub.try_grant(1, StragglerDrain, first_drain, now));
        hub.active -= 1;
        assert!(hub.try_grant(1, Read, read, now));
    }

    #[test]
    fn hub_forces_a_drain_slot_after_500_ms() {
        use HubPriority::*;
        let mut hub = HubState::default();
        let drain = hub.enqueue(StragglerDrain);
        let fast = hub.enqueue(FastWrite);
        let queued = hub.waiting[StragglerDrain as usize][0].queued;
        assert!(!hub.try_grant(
            1,
            StragglerDrain,
            drain,
            queued + Duration::from_millis(499)
        ));
        let deadline = queued + Duration::from_millis(500);
        assert!(!hub.try_grant(1, FastWrite, fast, deadline));
        assert!(hub.try_grant(1, StragglerDrain, drain, deadline));
    }

    #[test]
    fn perf_ewma_tracks_write_and_sync_without_hub_wait_penalty() {
        let mut perf = MemberPerf::default();
        perf.record(MemberOp::Write, 256 * 1024, 25_000);
        assert_eq!(perf.ewma_kib_s, None);
        perf.record(MemberOp::Sync, 0, 25_000);
        assert_eq!(perf.ewma_kib_s, Some(5_120));
        perf.record(MemberOp::Write, 4 * 1024 * 1024, 100);
        assert_eq!(perf.ewma_kib_s, Some((5_120 * 7 + 512_000 * 3) / 10));
        assert_eq!((perf.window_bytes, perf.window_io_us), (0, 0));

        let mut slow = MemberPerf::default();
        slow.record(MemberOp::Write, 256 * 1024, 1_000_000);
        slow.record(MemberOp::Sync, 0, 9_000_000);
        assert_eq!(slow.ewma_kib_s, Some(128));
    }

    #[test]
    fn refuses_non_ntfs_with_member_context() {
        let location = MemberRoot {
            member_id: 42,
            label: "configured".into(),
            root: PathBuf::new(),
        };
        let error = validate_filesystem(&location, "USB test", "exFAT").unwrap_err();
        assert!(matches!(error, PoolError::UnsupportedFormat(_)));
        for expected in ["42", "USB test", "exFAT"] {
            assert!(error.to_string().contains(expected));
        }
    }

    #[test]
    fn flush_fallback_syncs_dirty_handles() {
        let mut files = MemberFiles {
            read_only: false,
            dir: PathBuf::new(),
            volume: PathBuf::new(),
            crc_dir: PathBuf::new(),
            bin_handles: LruCache::new(NonZeroUsize::new(1).unwrap()),
            crc_handles: LruCache::new(NonZeroUsize::new(1).unwrap()),
            evicted_dirty: false,
        };
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"dirty data").unwrap();
        files.bin_handles.put(
            1,
            CachedFile {
                file,
                dirty: true,
                writable: true,
            },
        );
        files.flush_handles(false).unwrap();
        assert!(!files.bin_handles.peek(&1).unwrap().dirty);
    }

    #[test]
    fn same_hub_serializes_writes() {
        let limiter = HubWriteLimiter::default();
        let held = limiter.acquire(Some(1));
        thread::scope(|scope| {
            let (started, wait_started) = mpsc::channel();
            let (done, wait_done) = mpsc::channel();
            let limiter = &limiter;
            scope.spawn(move || {
                started.send(()).unwrap();
                let _permit = limiter.acquire(Some(1));
                done.send(()).unwrap();
            });
            wait_started.recv().unwrap();
            assert!(wait_done
                .recv_timeout(std::time::Duration::from_millis(30))
                .is_err());
            drop(limiter.acquire(Some(2)));
            drop(held);
            wait_done.recv().unwrap();
        });
    }

    #[test]
    fn adaptive_cooldown_uses_op_duration_and_skips_same_member() {
        let limiter = HubWriteLimiter::default();
        let cancel = AtomicBool::new(false);
        for (kind, duration, expected) in [
            (HubOpKind::Write, 5, 60),
            (HubOpKind::Write, 100, 120),
            (HubOpKind::Delete, 1, 120),
            (HubOpKind::Create, 1, 120),
        ] {
            let mut permit = limiter
                .acquire_member_op(Some(1), 1, HubPriority::FastWrite, kind, &cancel)
                .unwrap();
            assert_eq!(permit.throttle, Duration::ZERO);
            assert_eq!(active_hub_permits(), 1);
            permit.finish(kind, Duration::from_millis(duration), false);
            drop(permit);
            assert_eq!(active_hub_permits(), 0);
            let hub = limiter.hub(1);
            let state = hub.0.lock().unwrap();
            let done_at = state.last_heavy.as_ref().unwrap().done_at;
            assert_eq!(state.cooldown_until(1, HubOpKind::Write), None);
            assert_eq!(
                state.cooldown_until(2, HubOpKind::Write),
                Some(done_at + Duration::from_millis(expected))
            );
            assert_eq!(
                state.cooldown_until(2, HubOpKind::Read),
                Some(done_at + Duration::from_millis(expected / 3))
            );
        }
        let permit = limiter
            .acquire_member_op(
                Some(1),
                2,
                HubPriority::FastWrite,
                HubOpKind::Write,
                &cancel,
            )
            .unwrap();
        assert!(permit.throttle >= Duration::from_millis(100));
    }

    #[cfg(windows)]
    #[test]
    fn disabled_protection_skips_switch_wait() {
        let limiter = HubWriteLimiter::with_policy(BTreeMap::new(), BTreeMap::new(), false, true);
        let cancel = AtomicBool::new(false);
        let mut permit = limiter
            .acquire_member_op(
                Some(1),
                1,
                HubPriority::FastWrite,
                HubOpKind::Delete,
                &cancel,
            )
            .unwrap();
        permit.finish(HubOpKind::Delete, Duration::ZERO, false);
        drop(permit);
        let next = limiter
            .acquire_member_op(
                Some(1),
                2,
                HubPriority::FastWrite,
                HubOpKind::Write,
                &cancel,
            )
            .unwrap();
        assert_eq!(next.throttle, Duration::ZERO);
        assert!(next.flush.is_none());
    }

    #[test]
    fn cancelled_acquire_removes_ticket_while_permit_is_held() {
        let limiter = HubWriteLimiter::default();
        let held = limiter.acquire(Some(3));
        let cancel = AtomicBool::new(false);
        thread::scope(|scope| {
            let (done, received) = mpsc::channel();
            let limiter = &limiter;
            let cancel = &cancel;
            scope.spawn(move || {
                let cancelled = limiter
                    .acquire_member_op(Some(3), 2, HubPriority::Read, HubOpKind::Read, &cancel)
                    .is_none();
                done.send(cancelled).unwrap();
            });
            let hub = limiter.hub(3);
            let deadline = Instant::now() + Duration::from_secs(1);
            while hub.0.lock().unwrap().waiting[0].is_empty() {
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
            cancel.store(true, Ordering::Release);
            limiter.wake(Some(3));
            assert!(received.recv_timeout(Duration::from_millis(100)).unwrap());
            assert!(hub.0.lock().unwrap().waiting[0].is_empty());
        });
        drop(held);
    }

    #[test]
    fn atomic_metadata_write_uses_gate_and_trace() {
        let dir = tempfile::tempdir().unwrap();
        let mut member = SlabMember {
            hub_id: Some(42),
            location: MemberRoot {
                member_id: 1,
                label: "metadata".into(),
                root: dir.path().to_owned(),
            },
        };
        let limiter = HubWriteLimiter::default();
        let flight = IoFlightRecorder::default();
        let target = dir.path().join("metadata");
        let cancel = AtomicBool::new(true);
        assert!(write_atomic_gated(
            &limiter, &flight, &member, &target, b"first", "snapshot", &cancel
        )
        .is_err());
        assert!(!target.exists());
        cancel.store(false, Ordering::Release);
        write_atomic_gated(
            &limiter, &flight, &member, &target, b"first", "snapshot", &cancel,
        )
        .unwrap();
        member.location.member_id = 2;
        write_atomic_gated(
            &limiter,
            &flight,
            &member,
            &target,
            b"second",
            "superblock",
            &cancel,
        )
        .unwrap();
        assert_eq!(fs::read(target).unwrap(), b"second");
        assert!(flight
            .snapshot()
            .events
            .iter()
            .any(|event| event.op == "superblock"
                && event.phase == IoTracePhase::Done
                && event.hub_id == Some(42)
                && event.throttle_ms > 0));
        assert_eq!(active_hub_permits(), 0);
    }

    #[test]
    fn bounded_shutdown_quarantines_worker_and_discards_queue() {
        let dir = tempfile::tempdir().unwrap();
        let meta_dir = crate::common::durable_fs::canonicalize(dir.path()).unwrap();
        let lock = crate::v6::pool::open_lock(&meta_dir).unwrap();
        let runtime = SlabIoRuntime::open(vec![SlabMember {
            hub_id: None,
            location: MemberRoot {
                member_id: 7,
                label: "blocked".into(),
                root: meta_dir.clone(),
            },
        }], dir.path())
        .unwrap();
        let (started, running) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let active = runtime
            .enqueue(7, IoPriority::FastWrite, MemberOp::Write, 0, move |_| {
                started.send(()).unwrap();
                blocked.recv().unwrap();
                Ok(())
            })
            .unwrap();
        running.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(active.wait_timeout(Duration::ZERO).is_none());
        let queued = runtime
            .enqueue(7, IoPriority::FastWrite, MemberOp::Write, 0, |_| Ok(()))
            .unwrap();
        assert_eq!(
            runtime.shutdown_bounded(Duration::from_millis(25), &meta_dir, Arc::new(lock)),
            1
        );
        assert_eq!(crate::v6::pool::zombie_worker_count(dir.path()), 1);
        assert!(matches!(
            crate::v6::pool::open_lock(dir.path()),
            Err(PoolError::Busy)
        ));
        assert!(queued.wait_timeout(Duration::ZERO).unwrap().is_err());
        release.send(()).unwrap();
        active
            .wait_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while crate::v6::pool::zombie_worker_count(dir.path()) != 0 {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        assert!(crate::v6::pool::open_lock(dir.path()).is_ok());
    }

    #[test]
    fn worker_close_discards_jobs_waiting_for_the_hub() {
        let dir = tempfile::tempdir().unwrap();
        let limiter = Arc::new(HubWriteLimiter::default());
        let runtime = SlabIoRuntime::with_options(
            vec![SlabMember {
                hub_id: Some(1),
                location: MemberRoot {
                    member_id: 7,
                    label: "closing".into(),
                    root: dir.path().into(),
                },
            }],
            dir.path(),
            NonZeroUsize::new(2).unwrap(),
            Arc::clone(&limiter),
        )
        .unwrap();
        let _held = limiter.acquire(Some(1));
        let pending: Vec<_> = (0..4)
            .map(|_| {
                runtime
                    .enqueue(
                        7,
                        IoPriority::FastWrite,
                        MemberOp::Write,
                        STRIPE_SIZE,
                        |_| -> io::Result<()> { panic!("closed worker executed a job") },
                    )
                    .unwrap()
            })
            .collect();
        let hub = limiter.hub(1);
        let deadline = Instant::now() + Duration::from_secs(1);
        while hub.0.lock().unwrap().waiting[1].is_empty() {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        drop(runtime);
        for completion in pending {
            assert!(completion.wait().is_err());
        }
        assert!(hub.0.lock().unwrap().waiting[1].is_empty());
    }

    #[test]
    fn worker_reuses_one_permit_for_four_mib() {
        let dir = tempfile::tempdir().unwrap();
        let limiter = Arc::new(HubWriteLimiter::default());
        let runtime = SlabIoRuntime::with_options(
            vec![SlabMember {
                hub_id: Some(1),
                location: MemberRoot {
                    member_id: 7,
                    label: "burst".into(),
                    root: dir.path().into(),
                },
            }],
            dir.path(),
            NonZeroUsize::new(2).unwrap(),
            Arc::clone(&limiter),
        )
        .unwrap();
        let held = limiter.acquire(Some(1));
        let hub = limiter.hub(1);
        let jobs: Vec<_> = (0..17)
            .map(|_| {
                let hub = Arc::clone(&hub);
                runtime
                    .enqueue(
                        7,
                        IoPriority::FastWrite,
                        MemberOp::Write,
                        STRIPE_SIZE,
                        move |_| {
                            assert_eq!(active_hub_permits(), 1);
                            Ok(hub.0.lock().unwrap().next_ticket)
                        },
                    )
                    .unwrap()
            })
            .collect();
        drop(held);
        let permits: Vec<_> = jobs.into_iter().map(|job| job.wait().unwrap()).collect();
        assert!(permits[..16].iter().all(|ticket| *ticket == permits[0]));
        assert_eq!(permits[16], permits[0] + 1);
        assert!(runtime
            .flight_snapshot()
            .events
            .iter()
            .all(|event| event.throttle_ms == 0));
    }

    #[cfg(windows)]
    #[test]
    fn ntfs_slab_and_crc() {
        use std::os::windows::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let location = MemberRoot {
            member_id: 7,
            label: "test volume".into(),
            root: dir.path().into(),
        };
        let runtime = SlabIoRuntime::open(vec![SlabMember {
            location,
            hub_id: Some(1),
        }], dir.path())
        .unwrap();
        runtime.create_slab(7, 1).unwrap();
        let data = dir.path().join(DATA_DIR_NAME);
        let bin = fs::metadata(data.join(slab_bin_name(1))).unwrap();
        assert_eq!(bin.len(), SLAB_BYTES);
        assert_ne!(
            bin.file_attributes()
                & windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_SPARSE_FILE,
            0
        );
        assert_eq!(
            fs::metadata(crate::v6::local_slab_crc_path(dir.path(), 7, 1)).unwrap().len(),
            SLAB_CRC_BYTES
        );
        assert_eq!(
            runtime.read_clusters(7, 1, 0, 1).unwrap(),
            vec![0; CLUSTER_SIZE]
        );
        let bytes = vec![7; CLUSTER_SIZE];
        let mut row_crcs = [0; STRIPE_CLUSTERS];
        row_crcs[0] = super::super::crc32c::nonzero_crc32c(&bytes);
        runtime
            .write_clusters(
                7,
                1,
                0,
                IoPriority::Meta,
                super::super::redo::RedoMemberWrite {
                    member_id: 7,
                    cluster_mask: 1,
                    data_bytes: bytes.clone(),
                    row_crcs,
                },
            )
            .unwrap();
        runtime.flush_member(7).unwrap();
        assert_eq!(runtime.read_clusters(7, 1, 0, 1).unwrap(), bytes);
        runtime
            .enqueue_mirror_patch(
                1,
                0,
                IoPriority::Meta,
                super::super::redo::RedoMemberWrite {
                    member_id: 7,
                    cluster_mask: 2,
                    data_bytes: bytes.clone(),
                    row_crcs: std::array::from_fn(|slot| if slot == 1 { row_crcs[0] } else { 0 }),
                },
                true,
            )
            .unwrap()
            .wait()
            .unwrap();
        assert_eq!(runtime.read_clusters(7, 1, 0, 3).unwrap(), bytes.repeat(2));
        let error = runtime.read_clusters(7, 2, 0, 1).unwrap_err();
        assert_eq!(error.member_ids(), [7]);
        assert!(error.to_string().contains("test volume"));
    }

    #[test]
    fn mirror_patch_preserves_other_slots_and_replays_idempotently() {
        use super::super::crc32c::nonzero_crc32c;

        let dir = tempfile::tempdir().unwrap();
        let mut files = MemberFiles {
            read_only: false,
            dir: dir.path().into(),
            volume: PathBuf::new(),
            crc_dir: dir.path().join("crc"),
            bin_handles: LruCache::new(NonZeroUsize::new(2).unwrap()),
            crc_handles: LruCache::new(NonZeroUsize::new(2).unwrap()),
            evicted_dirty: false,
        };
        let slab = 1;
        let row = 3;
        fs::create_dir_all(&files.crc_dir).unwrap();
        for (crc, size) in [(false, SLAB_BYTES), (true, SLAB_CRC_BYTES)] {
            File::create(files.paths(slab, crc))
                .unwrap()
                .set_len(size)
                .unwrap();
        }
        let old_data = vec![7; STRIPE_SIZE];
        let old_crcs = [nonzero_crc32c(&old_data[..CLUSTER_SIZE]); STRIPE_CLUSTERS];
        files
            .write(slab, row, u16::MAX, &old_data, &old_crcs)
            .unwrap();
        files
            .write(slab, row + 1, u16::MAX, &old_data, &old_crcs)
            .unwrap();
        let mask = (1 << 1) | (1 << 2) | (1 << 15);
        let mut patch = Vec::new();
        let mut patch_crcs = [0; STRIPE_CLUSTERS];
        let mut expected_data = old_data.clone();
        let mut expected_crcs = old_crcs;
        for slot in [1, 2, 15] {
            let cluster = vec![slot as u8; CLUSTER_SIZE];
            patch.extend_from_slice(&cluster);
            patch_crcs[slot] = nonzero_crc32c(&cluster);
            expected_crcs[slot] = patch_crcs[slot];
            expected_data[slot * CLUSTER_SIZE..(slot + 1) * CLUSTER_SIZE].copy_from_slice(&cluster);
        }
        assert!(files
            .write_mirror_patch(slab, row, 0, &[], &patch_crcs)
            .is_err());
        assert!(files
            .write_mirror_patch(slab, row, mask, &patch[..CLUSTER_SIZE], &patch_crcs)
            .is_err());
        assert!(files
            .write_mirror_patch(slab, row, mask, &patch, &[0; STRIPE_CLUSTERS])
            .is_err());
        assert_eq!(
            files.read_with_crcs(slab, row, u16::MAX).unwrap(),
            (old_data.clone(), old_crcs)
        );
        for _ in 0..2 {
            files
                .write_mirror_patch(slab, row, mask, &patch, &patch_crcs)
                .unwrap();
            assert_eq!(
                files.read_with_crcs(slab, row, u16::MAX).unwrap(),
                (expected_data.clone(), expected_crcs)
            );
            assert_eq!(
                files.read_with_crcs(slab, row + 1, u16::MAX).unwrap(),
                (old_data.clone(), old_crcs)
            );
        }
    }
}

#[cfg(test)]
#[test]
fn partial_slab_write_backfills_all_existing_rows() {
    // After local CRC loss, a partial write must preserve CRCs for both the
    // untouched cluster in its own row and the contents of other rows.
    let dir = tempfile::tempdir().unwrap();
    let mut files = MemberFiles {
        read_only: false,
        dir: dir.path().into(),
        volume: dir.path().into(),
        crc_dir: dir.path().join("crc"),
        bin_handles: LruCache::new(NonZeroUsize::new(1).unwrap()),
        crc_handles: LruCache::new(NonZeroUsize::new(1).unwrap()),
        evicted_dirty: false,
    };
    files.create(1).unwrap();
    let initial = vec![0x35; CLUSTER_SIZE];
    let mut crcs = [0; STRIPE_CLUSTERS];
    crcs[1] = cluster_crc(&initial);
    files.write(1, 0, 2, &initial, &crcs).unwrap();
    files.write(1, 127, 2, &initial, &crcs).unwrap();
    files.flush_handles(false).unwrap();
    files.crc_handles.clear();
    fs::remove_dir_all(&files.crc_dir).unwrap();

    assert_eq!(files.read_with_crcs(1, 127, 2).unwrap(), (initial.clone(), crcs));
    assert_eq!(files.crc_row(1, 0).unwrap(), crcs);
    assert!(!files.crc_dir.exists());

    let patch = vec![0x72; CLUSTER_SIZE];
    crcs[0] = cluster_crc(&patch);
    files.write(1, 0, 1, &patch, &crcs).unwrap();
    assert_eq!(files.read(1, 0, 3).unwrap(), [patch, initial.clone()].concat());
    assert_eq!(files.read(1, 127, 2).unwrap(), initial);
    assert_eq!(files.crc_row(1, 127).unwrap()[1], crcs[1]);
    assert_eq!(fs::metadata(files.paths(1, true)).unwrap().len(), SLAB_CRC_BYTES);
}
