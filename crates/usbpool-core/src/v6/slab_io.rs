use super::{
    crc32c::{decode_crc_row, encode_crc_row, verify_cluster_crc, verify_mirror_patch, CrcRow},
    slab_bin_name, slab_crc_name,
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
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Condvar, Mutex},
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
const MAX_DRAIN_WAIT: Duration = Duration::from_millis(500);

struct HubWaiter {
    ticket: u64,
    queued: Instant,
}

#[derive(Default)]
struct HubState {
    active: usize,
    next_ticket: u64,
    waiting: [VecDeque<HubWaiter>; PRIORITY_LEVELS],
    fast_passes: usize,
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

    fn try_grant(
        &mut self,
        limit: usize,
        priority: HubPriority,
        ticket: u64,
        now: Instant,
    ) -> bool {
        if self.active >= limit {
            return false;
        }
        let drain = HubPriority::StragglerDrain as usize;
        let drain_waiting = self.waiting[drain].front();
        let drain_due = drain_waiting.is_some_and(|waiter| {
            self.fast_passes >= MAX_FAST_PASSES
                || now.duration_since(waiter.queued) >= MAX_DRAIN_WAIT
        });
        let selected = if drain_due {
            Some(drain)
        } else {
            self.waiting.iter().position(|queue| !queue.is_empty())
        };
        let index = priority as usize;
        if selected != Some(index)
            || self.waiting[index].front().map(|waiter| waiter.ticket) != Some(ticket)
        {
            return false;
        }
        if index == drain || drain_waiting.is_none() {
            self.fast_passes = 0;
        } else {
            self.fast_passes += 1;
        }
        self.waiting[index].pop_front();
        self.active += 1;
        true
    }
}

#[derive(Default)]
struct HubLimiterState {
    limits: BTreeMap<u32, usize>,
    hubs: BTreeMap<u32, HubState>,
}

pub struct HubWriteLimiter {
    max: NonZeroUsize,
    state: Mutex<HubLimiterState>,
    available: Condvar,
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
            available: Condvar::new(),
        }
    }

    pub fn acquire(&self, hub_id: Option<u32>) -> HubWritePermit<'_> {
        self.acquire_with_priority(hub_id, HubPriority::FastWrite)
    }

    pub fn acquire_with_priority(
        &self,
        hub_id: Option<u32>,
        priority: HubPriority,
    ) -> HubWritePermit<'_> {
        if let Some(id) = hub_id {
            let mut state = self.state.lock().unwrap();
            let ticket = state.hubs.entry(id).or_default().enqueue(priority);
            loop {
                let limit = state.limits.get(&id).copied().unwrap_or(self.max.get());
                if state.hubs.get_mut(&id).unwrap().try_grant(
                    limit,
                    priority,
                    ticket,
                    Instant::now(),
                ) {
                    self.available.notify_all();
                    break;
                }
                state = self.available.wait(state).unwrap();
            }
        }
        HubWritePermit {
            limiter: self,
            hub_id,
        }
    }

    pub(crate) fn set_limits(&self, mut limits: BTreeMap<u32, usize>) {
        for limit in limits.values_mut() {
            *limit = (*limit).max(1);
        }
        self.state.lock().unwrap().limits = limits;
        self.available.notify_all();
    }

    pub(crate) fn limits_snapshot(&self) -> BTreeMap<u32, usize> {
        self.state.lock().unwrap().limits.clone()
    }
}

pub struct HubWritePermit<'a> {
    limiter: &'a HubWriteLimiter,
    hub_id: Option<u32>,
}

impl Drop for HubWritePermit<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.hub_id {
            let mut state = self.limiter.state.lock().unwrap();
            let hub = state.hubs.get_mut(&id).unwrap();
            hub.active -= 1;
            if hub.active == 0 && hub.waiting.iter().all(VecDeque::is_empty) {
                state.hubs.remove(&id);
            }
            self.limiter.available.notify_all();
        }
    }
}

struct CachedFile {
    file: File,
    dirty: bool,
    writable: bool,
}

struct MemberFiles {
    dir: PathBuf,
    volume: PathBuf,
    handles: LruCache<(u32, bool), CachedFile>,
}

impl MemberFiles {
    fn paths(&self, slab: u32, crc: bool) -> PathBuf {
        self.dir.join(if crc {
            slab_crc_name(slab)
        } else {
            slab_bin_name(slab)
        })
    }

    fn get(&mut self, slab: u32, crc: bool, writing: bool) -> io::Result<&mut File> {
        let key = (slab, crc);
        if self
            .handles
            .peek(&key)
            .is_none_or(|entry| writing && !entry.writable)
        {
            let file = OpenOptions::new()
                .read(true)
                .write(writing)
                .open(self.paths(slab, crc))?;
            let length = if crc { SLAB_CRC_BYTES } else { SLAB_BYTES };
            if file.metadata()?.len() != length {
                return Err(bad_data("wrong slab file length"));
            }
            if !self.handles.contains(&key) && self.handles.len() == self.handles.cap().get() {
                if let Some((_, entry)) = self.handles.peek_lru() {
                    if entry.dirty {
                        entry.file.sync_all()?;
                    }
                }
                self.handles.pop_lru();
            }
            self.handles.put(
                key,
                CachedFile {
                    file,
                    dirty: false,
                    writable: writing,
                },
            );
        }
        let entry = self.handles.get_mut(&key).unwrap();
        entry.dirty |= writing;
        Ok(&mut entry.file)
    }

    fn create(&mut self, slab: u32) -> io::Result<()> {
        let bin = self.paths(slab, false);
        let crc = self.paths(slab, true);
        if bin.try_exists()? || crc.try_exists()? {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        create_sized_file(&bin, SLAB_BYTES, true)?;
        if let Err(error) = create_sized_file(&crc, SLAB_CRC_BYTES, false) {
            let _ = fs::remove_file(bin);
            return Err(error);
        }
        crate::common::durable_fs::sync_parent(&crc)
    }

    fn flush(&mut self) -> io::Result<()> {
        let volume_synced = platform::flush_volume(&self.volume)?;
        self.flush_handles(volume_synced)
    }

    fn flush_handles(&mut self, volume_synced: bool) -> io::Result<()> {
        for (_, entry) in self.handles.iter_mut() {
            if entry.dirty && !volume_synced {
                entry.file.sync_all()?;
            }
            entry.dirty = false;
        }
        Ok(())
    }

    fn crc_row(&mut self, slab: u32, row: u8) -> io::Result<CrcRow> {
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
        let crcs = self.crc_row(slab, row)?;
        let file = self.get(slab, false, false)?;
        let mut output = vec![0; mask.count_ones() as usize * CLUSTER_SIZE];
        let mut packed = output.as_mut_slice();
        for (cluster, len) in mask_runs(mask) {
            let (run, rest) = packed.split_at_mut(len * CLUSTER_SIZE);
            file.seek(SeekFrom::Start(cluster_offset(row, cluster)))?;
            file.read_exact(run)?;
            packed = rest;
        }
        for (cluster, buf) in mask_slots(mask).zip(output.chunks_exact(CLUSTER_SIZE)) {
            if !verify_cluster_crc(buf, crcs[cluster]) {
                return Err(bad_data(format!(
                    "CRC32C mismatch at slab {slab}, row {row}, cluster {cluster}"
                )));
            }
        }
        Ok((output, crcs))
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

type Job = Box<dyn FnOnce(&mut MemberFiles) + Send>;

#[derive(Default)]
struct Queue {
    jobs: [VecDeque<Job>; PRIORITY_LEVELS],
    closed: bool,
}

struct Worker {
    member: SlabMember,
    queue: Arc<(Mutex<Queue>, Condvar)>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.queue.0.lock().unwrap().closed = true;
        self.queue.1.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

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

pub struct SlabIoRuntime {
    workers: BTreeMap<u32, Worker>,
    limiter: Arc<HubWriteLimiter>,
    flight: Arc<IoFlightRecorder>,
    perf: Arc<Mutex<BTreeMap<u32, MemberPerf>>>,
}

impl SlabIoRuntime {
    pub fn open(members: Vec<SlabMember>) -> Result<Self> {
        Self::with_options(
            members,
            NonZeroUsize::new(DEFAULT_HANDLE_CACHE).unwrap(),
            Arc::default(),
        )
    }

    pub fn with_options(
        members: Vec<SlabMember>,
        handle_cache: NonZeroUsize,
        limiter: Arc<HubWriteLimiter>,
    ) -> Result<Self> {
        Self::with_recorder(members, handle_cache, limiter, Arc::default())
    }

    pub(crate) fn with_recorder(
        members: Vec<SlabMember>,
        handle_cache: NonZeroUsize,
        limiter: Arc<HubWriteLimiter>,
        flight: Arc<IoFlightRecorder>,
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
            fs::create_dir_all(&dir).map_err(|e| location.error(MemberOp::Directory, e))?;
            let data_volume =
                platform::volume_root(&dir).map_err(|e| location.error(MemberOp::Probe, e))?;
            if data_volume != volume {
                return Err(location.error(
                    MemberOp::Directory,
                    bad_data("data directory resolves to a different volume"),
                ));
            }
            let mut files = MemberFiles {
                dir,
                volume,
                handles: LruCache::new(handle_cache),
            };
            let queue = Arc::new((Mutex::new(Queue::default()), Condvar::new()));
            let source = Arc::clone(&queue);
            let thread = thread::Builder::new()
                .name(format!("v6-member-{id}"))
                .spawn(move || loop {
                    let mut pending = source
                        .1
                        .wait_while(source.0.lock().unwrap(), |queue| {
                            !queue.closed && queue.jobs.iter().all(VecDeque::is_empty)
                        })
                        .unwrap();
                    let job = pending.jobs.iter_mut().find_map(VecDeque::pop_front);
                    drop(pending);
                    match job {
                        Some(job) => job(&mut files),
                        None => break,
                    }
                })
                .map_err(|e| location.error(MemberOp::Open, e))?;
            workers.insert(
                id,
                Worker {
                    member,
                    queue,
                    thread: Some(thread),
                },
            );
        }
        flight.set_member_labels(labels);
        Ok(Self {
            workers,
            limiter,
            flight,
            perf: Arc::default(),
        })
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
        self.submit(member, IoPriority::Meta, MemberOp::Write, 0, move |files| {
            files.create(slab)
        })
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

    fn enqueue_ensure_slab(
        &self,
        member: u32,
        slab: u32,
        create_new: bool,
    ) -> Result<Completion<()>> {
        self.enqueue(member, IoPriority::Meta, MemberOp::Write, 0, move |files| {
            let mut created = false;
            let result = (|| {
                for (is_crc, size) in [(false, SLAB_BYTES), (true, SLAB_CRC_BYTES)] {
                    let path = files.paths(slab, is_crc);
                    let exists = path.try_exists()?;
                    if create_new && exists {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            format!("slab file already exists: {}", path.display()),
                        ));
                    }
                    if !exists {
                        create_sized_file(&path, size, !is_crc)?;
                        created = true;
                    }
                    files.get(slab, is_crc, false)?;
                }
                Ok(())
            })();
            if created {
                crate::common::durable_fs::sync_parent(&files.paths(slab, false))?;
            }
            result
        })
    }

    pub(crate) fn delete_slab_members(
        &self,
        members: impl IntoIterator<Item = u32>,
        slab: u32,
    ) -> Vec<Result<()>> {
        let pending: Vec<_> = members
            .into_iter()
            .map(|member| {
                self.enqueue(member, IoPriority::Meta, MemberOp::Write, 0, move |files| {
                    for is_crc in [false, true] {
                        files.handles.pop(&(slab, is_crc));
                        let path = files.paths(slab, is_crc);
                        crate::common::model::remove_if_present(&path)?;
                        crate::common::durable_fs::sync_parent(&path)?;
                    }
                    Ok(())
                })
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
        let limiter = Arc::clone(&self.limiter);
        let perf = Arc::clone(&self.perf);
        let mut trace = IoTraceEvent::new(id as usize, hub);
        trace.op = match op {
            MemberOp::Read => "read",
            MemberOp::Sync => "flush",
            _ => "write",
        };
        trace.priority = priority.label();
        trace.sync = op == MemberOp::Sync;
        trace.op_count = 1;
        trace.bytes = bytes;
        let queued = Instant::now();
        self.flight.record(trace.clone());
        let job = Box::new(move |files: &mut MemberFiles| {
            trace.queue_wait_ms = queued.elapsed().as_millis() as u64;
            let waiting = Instant::now();
            // Reads may evict dirty handles, so that eviction also shares the hub limit.
            let _permit = limiter.acquire_with_priority(hub, priority.hub_priority());
            trace.hub_wait_ms = waiting.elapsed().as_millis() as u64;
            trace.phase = IoTracePhase::Start;
            flight.record(trace.clone());
            let started = Instant::now();
            let result = apply(files);
            let elapsed = started.elapsed();
            trace.io_ms = elapsed.as_millis() as u64;
            if result.is_ok() && ((op == MemberOp::Write && bytes > 0) || op == MemberOp::Sync) {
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
        });
        worker.queue.0.lock().unwrap().jobs[priority.hub_priority() as usize].push_back(job);
        worker.queue.1.notify_one();
        Ok(Completion {
            receive,
            location: member.location.clone(),
            op,
        })
    }
}

pub(crate) struct Completion<T> {
    receive: mpsc::Receiver<io::Result<T>>,
    location: MemberRoot,
    op: MemberOp,
}

impl<T> Completion<T> {
    pub(crate) fn try_wait(&mut self) -> Option<Result<T>> {
        match self.receive.try_recv() {
            Ok(result) => Some(result.map_err(|error| self.location.error(self.op, error))),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => Some(Err(self
                .location
                .error(self.op, io::Error::other("slab worker stopped")))),
        }
    }

    pub(crate) fn wait(self) -> Result<T> {
        self.receive
            .recv()
            .map_err(|_| {
                self.location
                    .error(self.op, io::Error::other("slab worker stopped"))
            })?
            .map_err(|error| self.location.error(self.op, error))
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
            Diagnostics::Debug::{GetThreadErrorMode, SetThreadErrorMode, SEM_FAILCRITICALERRORS},
            Ioctl::{FSCTL_SET_COMPRESSION, FSCTL_SET_SPARSE},
            IO::DeviceIoControl,
        },
    };

    struct Quiet(u32);
    impl Quiet {
        fn enter() -> io::Result<Self> {
            let mut previous = 0;
            ok(unsafe {
                SetThreadErrorMode(GetThreadErrorMode() | SEM_FAILCRITICALERRORS, &mut previous)
            })?;
            Ok(Self(previous))
        }
    }
    impl Drop for Quiet {
        fn drop(&mut self) {
            unsafe {
                SetThreadErrorMode(self.0, null_mut());
            }
        }
    }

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
        let _quiet = Quiet::enter()?;
        let path = wide(&fs::canonicalize(path)?)?;
        let mut root = vec![0; 32768];
        ok(unsafe { GetVolumePathNameW(path.as_ptr(), root.as_mut_ptr(), root.len() as u32) })?;
        Ok(std::ffi::OsString::from_wide(&root[..end(&root)]).into())
    }

    pub(super) fn volume_info(root: &Path) -> io::Result<(String, String)> {
        let _quiet = Quiet::enter()?;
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
        let _quiet = Quiet::enter()?;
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
        let _quiet = Quiet::enter()?;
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
            dir: PathBuf::new(),
            volume: PathBuf::new(),
            handles: LruCache::new(NonZeroUsize::new(1).unwrap()),
        };
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"dirty data").unwrap();
        files.handles.put(
            (1, false),
            CachedFile {
                file,
                dirty: true,
                writable: true,
            },
        );
        files.flush_handles(false).unwrap();
        assert!(!files.handles.peek(&(1, false)).unwrap().dirty);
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
        }])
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
            fs::metadata(data.join(slab_crc_name(1))).unwrap().len(),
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
            dir: dir.path().into(),
            volume: PathBuf::new(),
            handles: LruCache::new(NonZeroUsize::new(2).unwrap()),
        };
        let slab = 1;
        let row = 3;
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
