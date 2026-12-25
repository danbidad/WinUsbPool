//! Per-member write-back queues and their local spill log.
//!
//! Lock order is pool state, scheduler, then hub limiter. Call pacing waits
//! after releasing pool state, and report USB completions without pool state.
use super::{
    crc32c::{crc32c, decode_crc_row, encode_crc_row, CrcRow},
    invalid, le, CLUSTER_SIZE, SLAB_STRIPES, STRIPE_CLUSTERS,
};
use crate::{common::durable_fs::sync_parent, Result};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard},
    time::{Duration, Instant},
};

const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const HEADER_BYTES: usize = 120;
const CRC_BYTES: usize = 4;
const LANE_INFLIGHT_LIMIT: usize = 16;
const FAST_LANE_RAM_CAP: usize = 16;

pub(crate) type WriteEpoch = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct RowKey {
    pub slab_id: u32,
    pub stripe_idx: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SpillRef {
    pub segment_id: u64,
    pub offset: u64,
    /// Total encoded record length, including the header and CRC.
    pub len: u32,
}

#[derive(Clone, Debug)]
pub(crate) enum PieceStorage {
    Ram(Arc<Vec<u8>>),
    Spilled(SpillRef),
}

#[derive(Clone, Debug)]
pub(crate) struct PendingPiece {
    pub key: RowKey,
    pub epoch: WriteEpoch,
    pub cluster_mask: u16,
    pub row_crcs: CrcRow,
    pub storage: PieceStorage,
    pub durable: bool,
}

impl PendingPiece {
    fn data_len(&self) -> usize {
        self.cluster_mask.count_ones() as usize * CLUSTER_SIZE
    }

    fn ram_bytes(&self) -> u64 {
        match &self.storage {
            PieceStorage::Ram(data) => data.len() as u64,
            PieceStorage::Spilled(_) => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaneHealth {
    Active,
    Stale,
}

#[derive(Debug)]
pub(crate) struct ScannedSpillRecord {
    pub location: SpillRef,
    pub pool_id: [u8; 16],
    pub pool_gen: u64,
    pub member_id: u32,
    pub key: RowKey,
    pub epoch: WriteEpoch,
    pub cluster_mask: u16,
    pub row_crcs: CrcRow,
    pub payload: Vec<u8>,
}

struct Segment {
    bytes: u64,
    live_count: usize,
}

pub(crate) struct SpillStore {
    dir: PathBuf,
    pool_id: [u8; 16],
    pool_gen: u64,
    segment_limit: u64,
    next_id: u64,
    active: Option<(u64, File)>,
    segments: BTreeMap<u64, Segment>,
    total_bytes: u64,
    revision: u64,
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("seg_{id:016x}.spill"))
}

fn segment_paths(dir: &Path) -> Result<BTreeMap<u64, PathBuf>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(err) => return Err(err.into()),
    };
    let mut paths = BTreeMap::new();
    for entry in entries {
        let entry = entry?;
        if let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix("seg_")?.strip_suffix(".spill"))
            .filter(|hex| hex.len() == 16)
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        {
            if entry.file_type()?.is_file() {
                paths.insert(id, entry.path());
            }
        }
    }
    Ok(paths)
}

fn payload_len(header: &[u8; HEADER_BYTES]) -> Option<usize> {
    let mask = u16::from_le_bytes(le(header, 48));
    let len = u32::from_le_bytes(le(header, 52)) as usize;
    (&header[..4] == b"WSP6"
        && header[4] == 1
        && header[5] == 0
        && (header[6] as usize) < SLAB_STRIPES
        && header[7] == 0
        && header[50..52] == [0, 0]
        && u64::from_le_bytes(le(header, 40)) != 0
        && mask != 0
        && len == mask.count_ones() as usize * CLUSTER_SIZE)
        .then_some(len)
}

fn read_record(
    file: &mut File,
    header: &[u8; HEADER_BYTES],
    len: usize,
    segment_id: u64,
    offset: u64,
) -> Result<Option<ScannedSpillRecord>> {
    let mut record = Vec::with_capacity(HEADER_BYTES + len + CRC_BYTES);
    record.extend_from_slice(header);
    record.resize(HEADER_BYTES + len + CRC_BYTES, 0);
    file.read_exact(&mut record[HEADER_BYTES..])?;
    let crc_offset = HEADER_BYTES + len;
    if crc32c(&record[..crc_offset]) != u32::from_le_bytes(le(&record, crc_offset)) {
        return Ok(None);
    }
    Ok(Some(ScannedSpillRecord {
        location: SpillRef {
            segment_id,
            offset,
            len: record.len() as u32,
        },
        pool_id: le(header, 8),
        pool_gen: u64::from_le_bytes(le(header, 24)),
        member_id: u32::from_le_bytes(le(header, 32)),
        key: RowKey {
            slab_id: u32::from_le_bytes(le(header, 36)),
            stripe_idx: header[6],
        },
        epoch: u64::from_le_bytes(le(header, 40)),
        cluster_mask: u16::from_le_bytes(le(header, 48)),
        row_crcs: decode_crc_row(&le(header, 56)),
        payload: record[HEADER_BYTES..crc_offset].to_vec(),
    }))
}

impl SpillStore {
    pub(crate) fn new(meta_dir: &Path, pool_id: [u8; 16], pool_gen: u64) -> Result<Self> {
        Self::with_segment_limit(meta_dir, pool_id, pool_gen, SEGMENT_BYTES)
    }

    pub(crate) fn with_segment_limit(
        meta_dir: &Path,
        pool_id: [u8; 16],
        pool_gen: u64,
        segment_limit: u64,
    ) -> Result<Self> {
        let dir = meta_dir.join("spill");
        let paths = segment_paths(&dir)?;
        let next_id = match paths.last_key_value() {
            Some((&id, _)) => id
                .checked_add(1)
                .ok_or_else(|| invalid("spill segment IDs exhausted"))?,
            None => 0,
        };
        let mut existing_bytes = 0;
        for path in paths.values() {
            existing_bytes += fs::metadata(path)?.len();
        }
        Ok(Self {
            dir,
            pool_id,
            pool_gen,
            segment_limit,
            next_id,
            active: None,
            segments: BTreeMap::new(),
            total_bytes: existing_bytes,
            revision: 0,
        })
    }

    pub(crate) fn append(&mut self, member_id: u32, piece: &PendingPiece) -> Result<SpillRef> {
        let PieceStorage::Ram(payload) = &piece.storage else {
            return Err(invalid("spill append requires a RAM piece"));
        };
        if piece.epoch == 0
            || piece.key.stripe_idx as usize >= SLAB_STRIPES
            || payload.is_empty()
            || payload.len() != piece.data_len()
        {
            return Err(invalid("invalid spill piece"));
        }
        let len = HEADER_BYTES + payload.len() + CRC_BYTES;
        if len as u64 > self.segment_limit {
            return Err(invalid("spill record exceeds segment limit"));
        }
        if let Some((id, _)) = &self.active {
            if self.segments[id].bytes + len as u64 > self.segment_limit {
                self.rotate_segment()?;
            }
        }
        if self.active.is_none() {
            fs::create_dir_all(&self.dir)?;
            sync_parent(&self.dir)?;
            let id = self.next_id;
            self.next_id = id
                .checked_add(1)
                .ok_or_else(|| invalid("spill segment IDs exhausted"))?;
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(segment_path(&self.dir, id))?;
            self.segments.insert(
                id,
                Segment {
                    bytes: 0,
                    live_count: 0,
                },
            );
            self.active = Some((id, file));
        }
        let mut record = Vec::with_capacity(len);
        record.extend_from_slice(b"WSP6");
        record.extend_from_slice(&[1, 0, piece.key.stripe_idx, 0]);
        record.extend_from_slice(&self.pool_id);
        record.extend_from_slice(&self.pool_gen.to_le_bytes());
        record.extend_from_slice(&member_id.to_le_bytes());
        record.extend_from_slice(&piece.key.slab_id.to_le_bytes());
        record.extend_from_slice(&piece.epoch.to_le_bytes());
        record.extend_from_slice(&piece.cluster_mask.to_le_bytes());
        record.extend_from_slice(&[0, 0]);
        record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        record.extend_from_slice(&encode_crc_row(&piece.row_crcs));
        record.extend_from_slice(payload);
        record.extend_from_slice(&crc32c(&record).to_le_bytes());

        let (id, file) = self.active.as_mut().unwrap();
        let id = *id;
        let segment = self.segments.get_mut(&id).unwrap();
        let offset = segment.bytes;
        if let Err(err) = file.write_all(&record) {
            // Seal the damaged tail so no later record can follow it.
            if let Ok(actual) = file.metadata() {
                self.total_bytes += actual.len().saturating_sub(segment.bytes);
                segment.bytes = actual.len();
            }
            self.active = None;
            let _ = self.reap_segment(id);
            return Err(err.into());
        }
        segment.bytes += len as u64;
        segment.live_count += 1;
        self.total_bytes += len as u64;
        Ok(SpillRef {
            segment_id: id,
            offset,
            len: len as u32,
        })
    }

    pub(crate) fn sync_active(&self) -> Result<()> {
        if let Some((id, file)) = &self.active {
            file.sync_data()?;
            sync_parent(&segment_path(&self.dir, *id))?;
        }
        Ok(())
    }

    pub(crate) fn read(&self, location: SpillRef) -> Result<ScannedSpillRecord> {
        let mut file = File::open(segment_path(&self.dir, location.segment_id))?;
        file.seek(SeekFrom::Start(location.offset))?;
        let mut header = [0; HEADER_BYTES];
        file.read_exact(&mut header)?;
        let len = payload_len(&header).ok_or_else(|| invalid("invalid spill header"))?;
        if len + HEADER_BYTES + CRC_BYTES != location.len as usize {
            return Err(invalid("spill record length mismatch"));
        }
        let record = read_record(
            &mut file,
            &header,
            len,
            location.segment_id,
            location.offset,
        )?
        .ok_or_else(|| invalid("spill record CRC mismatch"))?;
        if record.pool_id != self.pool_id || record.pool_gen != self.pool_gen {
            return Err(invalid("spill record pool mismatch"));
        }
        Ok(record)
    }

    pub(crate) fn release(&mut self, location: SpillRef) -> Result<()> {
        let segment = self
            .segments
            .get_mut(&location.segment_id)
            .ok_or_else(|| invalid("unknown spill segment"))?;
        segment.live_count = segment
            .live_count
            .checked_sub(1)
            .ok_or_else(|| invalid("spill segment reference underflow"))?;
        self.reap_segment(location.segment_id)
    }

    fn reap_segment(&mut self, id: u64) -> Result<()> {
        if self
            .active
            .as_ref()
            .is_some_and(|(active, _)| *active == id)
            || self.segments[&id].live_count != 0
        {
            return Ok(());
        }
        let path = segment_path(&self.dir, id);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        self.total_bytes -= self.segments.remove(&id).unwrap().bytes;
        Ok(())
    }

    pub(crate) fn rotate_segment(&mut self) -> Result<()> {
        let synced = self.sync_active();
        if let Some((id, file)) = self.active.take() {
            drop(file);
            let reaped = self.reap_segment(id);
            synced?;
            reaped?;
        }
        Ok(())
    }

    pub(crate) fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Read complete records in segment order. A torn or unreadable header
    /// ends that segment, while a bad CRC in a framed record skips that record.
    pub(crate) fn scan_valid_records(
        dir: &Path,
        pool_id: [u8; 16],
    ) -> Result<Vec<ScannedSpillRecord>> {
        let mut records = Vec::new();
        for (id, path) in segment_paths(dir)? {
            let mut file = File::open(path)?;
            let end = file.metadata()?.len();
            let mut offset = 0;
            while end - offset >= (HEADER_BYTES + CRC_BYTES) as u64 {
                let mut header = [0; HEADER_BYTES];
                file.read_exact(&mut header)?;
                let Some(len) = payload_len(&header) else {
                    break;
                };
                let record_len = (HEADER_BYTES + len + CRC_BYTES) as u64;
                if record_len > end - offset {
                    break;
                }
                if let Some(record) = read_record(&mut file, &header, len, id, offset)? {
                    if record.pool_id == pool_id {
                        records.push(record);
                    }
                }
                offset += record_len;
            }
        }
        Ok(records)
    }
}

type LatestPending = BTreeMap<WriteEpoch, PendingPiece>;

struct InflightPiece {
    piece: PendingPiece,
    cancelled: bool,
}

#[derive(Default)]
struct WbWakeState {
    gen: u64,
    stop: bool,
    #[cfg(test)]
    waits: usize,
}

#[derive(Default)]
pub(crate) struct WbWake {
    state: Mutex<WbWakeState>,
    changed: Condvar,
}

impl WbWake {
    pub(crate) fn generation(&self) -> Option<u64> {
        let state = self.state.lock().unwrap();
        (!state.stop).then_some(state.gen)
    }

    pub(crate) fn notify(&self) {
        let mut state = self.state.lock().unwrap();
        state.gen = state.gen.wrapping_add(1);
        self.changed.notify_all();
    }

    pub(crate) fn stop(&self) {
        self.state.lock().unwrap().stop = true;
        self.changed.notify_all();
    }

    pub(crate) fn wait(&self, seen_gen: u64, deadline: Option<Instant>) {
        let state = self.state.lock().unwrap();
        let unchanged = |state: &mut WbWakeState| state.gen == seen_gen && !state.stop;
        #[cfg(test)]
        let state = {
            let mut state = state;
            if unchanged(&mut state) {
                state.waits += 1;
            }
            state
        };
        if let Some(deadline) = deadline {
            drop(
                self.changed
                    .wait_timeout_while(
                        state,
                        deadline.saturating_duration_since(Instant::now()),
                        unchanged,
                    )
                    .unwrap(),
            );
        } else {
            drop(self.changed.wait_while(state, unchanged).unwrap());
        }
    }

    #[cfg(test)]
    pub(crate) fn waits(&self) -> usize {
        self.state.lock().unwrap().waits
    }
}

#[derive(Default)]
pub(crate) struct FlushBatch {
    pub epochs: BTreeMap<RowKey, WriteEpoch>,
    pub written_gens: BTreeMap<RowKey, u64>,
}

struct UnflushedRow {
    written_gen: u64,
    epoch: WriteEpoch,
    since: Instant,
    // The first write to this row after the current flush captured its epochs.
    since_after_flush: Option<Instant>,
}

pub(crate) struct MemberLane {
    health: LaneHealth,
    straggler: bool,
    below_threshold_since: Option<Instant>,
    last_progress: Instant,
    admitting: HashSet<(RowKey, WriteEpoch)>,
    queue: VecDeque<PendingPiece>,
    in_flight: VecDeque<InflightPiece>,
    inflight_keys: HashSet<RowKey>,
    unflushed_rows: BTreeMap<RowKey, UnflushedRow>,
    unflushed_bytes: u64,
    flush_in_progress: bool,
    latest_index: HashMap<RowKey, LatestPending>,
    indexed_ram_bytes: u64,
}

impl MemberLane {
    fn new(now: Instant) -> Self {
        Self {
            health: LaneHealth::Active,
            straggler: false,
            below_threshold_since: None,
            last_progress: now,
            admitting: HashSet::new(),
            queue: VecDeque::new(),
            in_flight: VecDeque::new(),
            inflight_keys: HashSet::new(),
            unflushed_rows: BTreeMap::new(),
            unflushed_bytes: 0,
            flush_in_progress: false,
            latest_index: HashMap::new(),
            indexed_ram_bytes: 0,
        }
    }

    fn index(&mut self, piece: PendingPiece) {
        self.indexed_ram_bytes += piece.ram_bytes();
        if let Some(old) = self
            .latest_index
            .entry(piece.key)
            .or_default()
            .insert(piece.epoch, piece)
        {
            self.indexed_ram_bytes -= old.ram_bytes();
        }
    }

    fn remove_index(&mut self, key: RowKey, epoch: WriteEpoch) -> Option<PendingPiece> {
        let versions = self.latest_index.get_mut(&key)?;
        let piece = versions.remove(&epoch);
        if let Some(piece) = &piece {
            self.indexed_ram_bytes -= piece.ram_bytes();
        }
        if versions.is_empty() {
            self.latest_index.remove(&key);
        }
        piece
    }

    fn refresh_unflushed_bytes(&mut self) {
        self.unflushed_bytes = self
            .unflushed_rows
            .iter()
            .map(|(key, row)| {
                self.latest_index[key]
                    .range(..=row.epoch)
                    .map(|(_, piece)| piece.data_len() as u64)
                    .sum::<u64>()
            })
            .sum();
    }

    fn flush_deadline(&self, min_bytes: u64, max_age: Duration, now: Instant) -> Option<Instant> {
        if self.health == LaneHealth::Stale || self.flush_in_progress {
            return None;
        }
        let oldest = self.unflushed_rows.values().map(|row| row.since).min()?;
        Some(if self.unflushed_bytes >= min_bytes {
            now
        } else {
            oldest + max_age
        })
    }
}

#[derive(Clone, Copy)]
struct Hysteresis {
    enter: usize,
    leave: usize,
    min_hold: Duration,
}

type SpillCandidates = BTreeMap<(u32, RowKey, WriteEpoch), (LaneHealth, PendingPiece)>;

struct SchedulerInner {
    lanes: BTreeMap<u32, MemberLane>,
    newly_straggling: BTreeSet<u32>,
    spill_revision: u64,
    spill_bytes: u64,
    segment_bytes: HashMap<u64, u64>,
    active_segment_empty: bool,
    pinned_segments: HashMap<u64, usize>,
    deferred_releases: HashMap<u64, Vec<SpillRef>>,
    high_water: u64,
    low_water: u64,
    spill_budget: u64,
}

#[derive(Debug, Default)]
pub(crate) struct SchedulerStats {
    pub ram_bytes: u64,
    pub spill_bytes: u64,
    pub queued: usize,
    pub in_flight: usize,
    pub unflushed_rows: usize,
    pub stragglers: usize,
    pub stale_members: usize,
}

pub(crate) struct MemberWriteScheduler {
    inner: Mutex<SchedulerInner>,
    // Never held together with inner. Read pins and release decisions live in inner.
    spill_io: Mutex<SpillStore>,
    #[cfg(all(test, windows))]
    before_spill_sync: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    changed: Condvar,
    pub(crate) wb_wake: Arc<WbWake>,
    hysteresis: Hysteresis,
    clock: fn() -> Instant,
}

impl MemberWriteScheduler {
    pub(crate) fn new(store: SpillStore, ram_budget: u64, spill_budget: u64) -> Self {
        let spill_bytes = store.total_bytes();
        Self {
            spill_io: Mutex::new(store),
            #[cfg(all(test, windows))]
            before_spill_sync: Mutex::new(None),
            inner: Mutex::new(SchedulerInner {
                lanes: BTreeMap::new(),
                newly_straggling: BTreeSet::new(),
                spill_revision: 0,
                spill_bytes,
                segment_bytes: HashMap::new(),
                active_segment_empty: false,
                pinned_segments: HashMap::new(),
                deferred_releases: HashMap::new(),
                high_water: (u128::from(ram_budget) * 80 / 100) as u64,
                low_water: (u128::from(ram_budget) * 60 / 100) as u64,
                spill_budget,
            }),
            changed: Condvar::new(),
            wb_wake: Arc::default(),
            hysteresis: Hysteresis {
                enter: 32,
                leave: 4,
                min_hold: Duration::from_secs(2),
            },
            clock: Instant::now,
        }
    }

    fn lock(&self) -> MutexGuard<'_, SchedulerInner> {
        debug_assert_eq!(super::slab_io::active_hub_permits(), 0);
        self.inner.lock().unwrap()
    }

    pub(crate) fn set_budgets(&self, ram: u64, spill: u64) {
        let mut inner = self.lock();
        inner.high_water = (u128::from(ram) * 80 / 100) as u64;
        inner.low_water = (u128::from(ram) * 60 / 100) as u64;
        inner.spill_budget = spill;
        self.changed.notify_all();
    }

    fn refresh_health(&self, inner: &mut SchedulerInner) {
        let now = (self.clock)();
        let min_depth = inner
            .lanes
            .values()
            .filter(|lane| lane.health == LaneHealth::Active)
            .map(|lane| lane.queue.len())
            .min()
            .unwrap_or(0);
        for (&id, lane) in inner
            .lanes
            .iter_mut()
            .filter(|(_, lane)| lane.health == LaneHealth::Active)
        {
            let depth = lane.queue.len();
            if !lane.straggler {
                lane.straggler = depth >= self.hysteresis.enter
                    || (depth >= FAST_LANE_RAM_CAP
                        && (min_depth <= self.hysteresis.leave
                            || now.saturating_duration_since(lane.last_progress)
                                >= Duration::from_millis(250)));
                if lane.straggler {
                    inner.newly_straggling.insert(id);
                }
            } else if depth > self.hysteresis.leave {
                lane.below_threshold_since = None;
            } else if now.saturating_duration_since(*lane.below_threshold_since.get_or_insert(now))
                >= self.hysteresis.min_hold
            {
                lane.straggler = false;
                lane.below_threshold_since = None;
            }
        }
    }

    pub(crate) fn register_members(&self, members: impl IntoIterator<Item = u32>) {
        let mut inner = self.lock();
        for id in members {
            inner
                .lanes
                .entry(id)
                .or_insert_with(|| MemberLane::new((self.clock)()));
        }
    }

    pub(crate) fn has_member_work(&self, id: u32) -> bool {
        self.lock().lanes.get(&id).is_some_and(|lane| {
            lane.health == LaneHealth::Active
                && (!lane.queue.is_empty() || !lane.unflushed_rows.is_empty())
        })
    }

    pub(crate) fn is_stale(&self, id: u32) -> bool {
        self.lock()
            .lanes
            .get(&id)
            .is_some_and(|lane| lane.health == LaneHealth::Stale)
    }

    pub(crate) fn reactivate(&self, id: u32) {
        if let Some(lane) = self.lock().lanes.get_mut(&id) {
            lane.health = LaneHealth::Active;
            lane.straggler = false;
            lane.below_threshold_since = None;
            lane.last_progress = (self.clock)();
        }
        self.changed.notify_all();
        self.wb_wake.notify();
    }

    /// Returns false when the lane is stale and the caller must use its
    /// degraded-write policy. The parity allowance belongs to the row's slab.
    /// Before advancing a row's persisted intent epoch, the caller must flush
    /// the earlier pieces or include their outstanding clusters in the newer
    /// piece so exact-epoch crash replay can restore the entire update.
    pub(crate) fn enqueue_piece(
        &self,
        member_id: u32,
        piece: PendingPiece,
        max_ram_only_per_row: usize,
    ) -> Result<bool> {
        let mut inner = self.lock();
        let lane = inner
            .lanes
            .entry(member_id)
            .or_insert_with(|| MemberLane::new((self.clock)()));
        if lane.health == LaneHealth::Stale {
            return Ok(false);
        }
        if piece.epoch == 0
            || piece.key.stripe_idx as usize >= SLAB_STRIPES
            || !matches!(&piece.storage, PieceStorage::Ram(data)
                if !data.is_empty() && data.len() == piece.data_len())
            || piece.durable
        {
            return Err(invalid("invalid new pending piece"));
        }
        if lane
            .latest_index
            .get(&piece.key)
            .and_then(|versions| versions.last_key_value())
            .is_some_and(|(epoch, _)| *epoch >= piece.epoch)
            || lane
                .in_flight
                .iter()
                .any(|flight| flight.cancelled && flight.piece.key == piece.key)
        {
            return Err(invalid(
                "pending write epoch is out of order or row is being cancelled",
            ));
        }
        let (key, epoch) = (piece.key, piece.epoch);
        let lane = inner.lanes.get_mut(&member_id).unwrap();
        if lane.queue.is_empty() {
            lane.last_progress = (self.clock)();
        }
        lane.index(piece.clone());
        lane.queue.push_back(piece);
        self.refresh_health(&mut inner);
        // Recheck older rows when a lane first enters straggler mode.
        let newly_straggling = std::mem::take(&mut inner.newly_straggling);
        let mut rows = BTreeSet::from([key]);
        for id in &newly_straggling {
            rows.extend(inner.lanes[id].latest_index.keys().copied());
        }
        let mut selected = BTreeMap::new();
        for row in rows {
            let excess = inner
                .lanes
                .iter()
                .filter(|(_, lane)| {
                    lane.straggler
                        && lane
                            .latest_index
                            .get(&row)
                            .is_some_and(|versions| versions.values().any(|piece| !piece.durable))
                })
                .skip(max_ram_only_per_row);
            for (&id, lane) in excess {
                for piece in lane.latest_index[&row]
                    .values()
                    .filter(|piece| !piece.durable)
                {
                    selected.insert((id, row, piece.epoch), (lane.health, piece.clone()));
                }
            }
        }
        self.spill_queue_tails(&inner, &mut selected);
        if selected.is_empty() {
            self.changed.notify_all();
            self.wb_wake.notify();
            return Ok(true);
        }
        inner
            .lanes
            .get_mut(&member_id)
            .unwrap()
            .admitting
            .insert((key, epoch));
        drop(inner);
        let result = self.persist_spills(selected);
        let mut inner = self.lock();
        let lane = inner.lanes.get_mut(&member_id).unwrap();
        lane.admitting.remove(&(key, epoch));
        let mut released = Vec::new();
        if result.is_err() {
            lane.queue
                .retain(|piece| piece.key != key || piece.epoch != epoch);
            released.extend(lane.remove_index(key, epoch));
            inner.newly_straggling.extend(newly_straggling);
        }
        let admitted = inner.lanes[&member_id]
            .latest_index
            .get(&key)
            .is_some_and(|versions| versions.contains_key(&epoch))
            && inner.lanes[&member_id].health == LaneHealth::Active;
        self.refresh_health(&mut inner);
        self.changed.notify_all();
        self.wb_wake.notify();
        drop(inner);
        self.release_pieces(released, false)?;
        result.map(|()| admitted)
    }

    // Publish in store revision order even if another thread completed its
    // metadata publication first. The store lock is dropped before inner.
    fn update_store<T>(&self, op: impl FnOnce(&mut SpillStore) -> Result<T>) -> Result<T> {
        let (result, revision, bytes, segments, active_empty) = {
            let mut store = self.spill_io.lock().unwrap();
            let result = op(&mut store);
            store.revision += 1;
            let segments: HashMap<_, _> = store
                .segments
                .iter()
                .map(|(&id, segment)| (id, segment.bytes))
                .collect();
            let active_empty = store
                .active
                .as_ref()
                .is_some_and(|(id, _)| store.segments[id].live_count == 0);
            (
                result,
                store.revision,
                store.total_bytes(),
                segments,
                active_empty,
            )
        };
        let mut inner = self.lock();
        if revision > inner.spill_revision {
            inner.spill_revision = revision;
            inner.spill_bytes = bytes;
            inner.segment_bytes = segments;
            inner.active_segment_empty = active_empty;
        }
        self.changed.notify_all();
        result
    }

    pub(crate) fn ram_usage(&self) -> u64 {
        Self::ram_bytes(&self.lock())
    }

    fn ram_bytes(inner: &SchedulerInner) -> u64 {
        inner
            .lanes
            .values()
            .map(|lane| {
                lane.indexed_ram_bytes
                    + lane
                        .in_flight
                        .iter()
                        .filter(|flight| flight.cancelled)
                        .map(|flight| flight.piece.ram_bytes())
                        .sum::<u64>()
            })
            .sum()
    }

    fn spill_queue_tails(&self, inner: &SchedulerInner, selected: &mut SpillCandidates) {
        let mut ram = Self::ram_bytes(inner).saturating_sub(
            selected
                .values()
                .map(|(_, piece)| piece.ram_bytes())
                .sum::<u64>(),
        );
        if ram < inner.high_water {
            return;
        }
        let mut tails: BTreeMap<_, _> = inner
            .lanes
            .iter()
            .filter(|(_, lane)| lane.straggler)
            .map(|(&id, lane)| {
                (
                    id,
                    (
                        lane.queue.iter().map(PendingPiece::ram_bytes).sum::<u64>(),
                        lane.queue.len(),
                    ),
                )
            })
            .collect();
        while ram > inner.low_water {
            let Some((&id, (bytes, end))) = tails.iter_mut().max_by_key(|(_, (bytes, _))| *bytes)
            else {
                break;
            };
            if *bytes == 0 {
                break;
            }
            let lane = &inner.lanes[&id];
            let idx = lane
                .queue
                .iter()
                .take(*end)
                .rposition(|piece| piece.ram_bytes() != 0)
                .unwrap();
            let ram_bytes = lane.queue[idx].ram_bytes();
            let piece = &lane.queue[idx];
            if selected
                .insert((id, piece.key, piece.epoch), (lane.health, piece.clone()))
                .is_none()
            {
                ram -= ram_bytes;
            }
            *bytes -= ram_bytes;
            *end = idx;
        }
    }

    fn persist_spills(&self, selected: SpillCandidates) -> Result<()> {
        if selected.is_empty() {
            return Ok(());
        }
        let mut selected: Vec<_> = selected.into_iter().collect();
        selected.sort_by_key(|((id, ..), (health, _))| (*health == LaneHealth::Active, *id));
        let locations = self.update_store(|store| {
            let mut locations = Vec::with_capacity(selected.len());
            let result = (|| {
                let mut stale_lane = None;
                for ((id, ..), (health, piece)) in &selected {
                    let next_stale = (*health == LaneHealth::Stale).then_some(*id);
                    if stale_lane != next_stale {
                        store.rotate_segment()?;
                        stale_lane = next_stale;
                    }
                    locations.push(store.append(*id, piece)?);
                }
                #[cfg(all(test, windows))]
                if let Some(hook) = self.before_spill_sync.lock().unwrap().take() {
                    hook();
                }
                if stale_lane.is_some() {
                    store.rotate_segment()
                } else {
                    store.sync_active()
                }
            })();
            if let Err(error) = result {
                for location in locations {
                    let _ = store.release(location);
                }
                return Err(error);
            }
            Ok(locations)
        })?;

        let mut inner = self.lock();
        let mut released = Vec::new();
        for (((id, key, epoch), (_, source)), location) in selected.into_iter().zip(locations) {
            let lane = inner.lanes.get_mut(&id).unwrap();
            let Some(piece) = lane
                .latest_index
                .get_mut(&key)
                .and_then(|v| v.get_mut(&epoch))
                .filter(|piece| {
                    matches!((&piece.storage, &source.storage),
                    (PieceStorage::Ram(current), PieceStorage::Ram(original))
                        if Arc::ptr_eq(current, original))
                })
            else {
                released.push(location);
                continue;
            };
            lane.indexed_ram_bytes -= piece.ram_bytes();
            piece.storage = PieceStorage::Spilled(location);
            piece.durable = true;
            if let Some(flight) = lane
                .in_flight
                .iter_mut()
                .find(|flight| flight.piece.key == key && flight.piece.epoch == epoch)
            {
                flight.piece = piece.clone();
            }
            if let Some(queued) = lane
                .queue
                .iter_mut()
                .find(|queued| queued.key == key && queued.epoch == epoch)
            {
                *queued = piece.clone();
            }
        }
        let released = Self::defer_pinned_releases(&mut inner, released);
        self.changed.notify_all();
        drop(inner);
        self.release_locations(released, false)
    }

    pub(crate) fn pop_next_submittable(&self, member_id: u32) -> Option<PendingPiece> {
        let mut inner = self.lock();
        let lane = inner.lanes.get_mut(&member_id)?;
        if lane.health == LaneHealth::Stale || lane.in_flight.len() >= LANE_INFLIGHT_LIMIT {
            return None;
        }
        let index = lane.queue.iter().position(|piece| {
            !lane.inflight_keys.contains(&piece.key)
                && !lane.admitting.iter().any(|(key, _)| *key == piece.key)
        })?;
        let piece = lane.queue.remove(index).unwrap();
        lane.inflight_keys.insert(piece.key);
        lane.in_flight.push_back(InflightPiece {
            piece: piece.clone(),
            cancelled: false,
        });
        self.refresh_health(&mut inner);
        self.changed.notify_all();
        Some(piece)
    }

    #[cfg(test)]
    pub(crate) fn complete_inflight(
        &self,
        member_id: u32,
        key: RowKey,
        epoch: WriteEpoch,
        ok: bool,
    ) -> Result<()> {
        self.complete_inflight_with_generation(member_id, key, epoch, ok, 0)
    }

    pub(crate) fn complete_inflight_with_generation(
        &self,
        member_id: u32,
        key: RowKey,
        epoch: WriteEpoch,
        ok: bool,
        written_gen: u64,
    ) -> Result<()> {
        let mut inner = self.lock();
        let Some(lane) = inner.lanes.get_mut(&member_id) else {
            return Ok(());
        };
        let Some(index) = lane
            .in_flight
            .iter()
            .position(|flight| flight.piece.key == key && flight.piece.epoch == epoch)
        else {
            return Ok(());
        };
        let flight = lane.in_flight.remove(index).unwrap();
        lane.inflight_keys.remove(&key);
        self.changed.notify_all();
        if flight.cancelled || !ok {
            self.wb_wake.notify();
        }

        if ok {
            lane.last_progress = (self.clock)();
        }
        let mut released = Vec::new();
        if flight.cancelled {
            released.push(flight.piece);
        } else if ok {
            let now = lane.last_progress;
            let row = lane.unflushed_rows.entry(key).or_insert(UnflushedRow {
                written_gen,
                epoch,
                since: now,
                since_after_flush: None,
            });
            row.epoch = epoch;
            row.written_gen = written_gen;
            if lane.flush_in_progress {
                row.since_after_flush.get_or_insert(now);
            }
            lane.unflushed_bytes += flight.piece.data_len() as u64;
        } else {
            lane.queue.push_front(flight.piece);
        }
        let rotate = !ok && Self::mark_lane_stale(lane);
        let locations = Self::take_releases(&mut inner, released);
        drop(inner);
        self.release_locations(locations, false)?;
        if rotate {
            self.update_store(SpillStore::rotate_segment)?;
        }
        Ok(())
    }

    pub(crate) fn flush_deadline(
        &self,
        member_id: u32,
        min_bytes: u64,
        max_age: Duration,
    ) -> Option<Instant> {
        self.lock()
            .lanes
            .get(&member_id)?
            .flush_deadline(min_bytes, max_age, (self.clock)())
    }

    /// Capture the rows covered by the next USB flush. The batch stays live
    /// until complete_flush acknowledges it.
    #[cfg(test)]
    pub(crate) fn take_unflushed_if_due(
        &self,
        member_id: u32,
        min_bytes: u64,
        max_age: Duration,
    ) -> Option<BTreeMap<RowKey, WriteEpoch>> {
        self.take_flush_batch(member_id, min_bytes, max_age).map(|batch| batch.epochs)
    }

    pub(crate) fn take_flush_batch(
        &self,
        member_id: u32,
        min_bytes: u64,
        max_age: Duration,
    ) -> Option<FlushBatch> {
        let mut inner = self.lock();
        let lane = inner.lanes.get_mut(&member_id)?;
        let now = (self.clock)();
        if lane.flush_deadline(min_bytes, max_age, now)? > now {
            return None;
        }
        lane.flush_in_progress = true;
        let mut batch = FlushBatch::default();
        for (&key, row) in &mut lane.unflushed_rows {
            row.since_after_flush = None;
            batch.epochs.insert(key, row.epoch);
            batch.written_gens.insert(key, row.written_gen);
        }
        Some(batch)
    }

    /// Acknowledge a flush and release its backing pieces. A newer version
    /// remains pending, so the caller must also compare epochs when clearing
    /// intents in the metadata transaction.
    pub(crate) fn complete_flush(
        &self,
        member_id: u32,
        rows: &BTreeMap<RowKey, WriteEpoch>,
        ok: bool,
    ) -> Result<()> {
        let mut inner = self.lock();
        let Some(lane) = inner.lanes.get_mut(&member_id) else {
            return Ok(());
        };
        if !lane.flush_in_progress {
            return Ok(());
        }
        lane.flush_in_progress = false;
        self.changed.notify_all();
        self.wb_wake.notify();
        if !ok {
            let rotate = Self::mark_lane_stale(lane);
            drop(inner);
            return if rotate {
                self.update_store(SpillStore::rotate_segment)
            } else {
                Ok(())
            };
        }

        let mut released = Vec::new();
        for (&key, &epoch) in rows {
            let Some(row) = lane.unflushed_rows.get_mut(&key) else {
                continue;
            };
            if row.epoch <= epoch {
                lane.unflushed_rows.remove(&key);
            } else if let Some(since) = row.since_after_flush.take() {
                row.since = since;
            }
            if let Some(versions) = lane.latest_index.get_mut(&key) {
                while versions
                    .first_key_value()
                    .is_some_and(|(&pending, _)| pending <= epoch)
                {
                    let (_, piece) = versions.pop_first().unwrap();
                    lane.indexed_ram_bytes -= piece.ram_bytes();
                    released.push(piece);
                }
                if versions.is_empty() {
                    lane.latest_index.remove(&key);
                }
            }
        }
        lane.refresh_unflushed_bytes();
        let locations = Self::take_releases(&mut inner, released);
        let rotate_if_empty = inner.active_segment_empty || !locations.is_empty();
        drop(inner);
        self.release_locations(locations, rotate_if_empty)
    }

    fn take_releases(inner: &mut SchedulerInner, pieces: Vec<PendingPiece>) -> Vec<SpillRef> {
        Self::defer_pinned_releases(
            inner,
            pieces.into_iter().filter_map(|piece| match piece.storage {
                PieceStorage::Spilled(location) => Some(location),
                PieceStorage::Ram(_) => None,
            }),
        )
    }

    fn defer_pinned_releases(
        inner: &mut SchedulerInner,
        locations: impl IntoIterator<Item = SpillRef>,
    ) -> Vec<SpillRef> {
        let mut released = Vec::new();
        for location in locations {
            if inner.pinned_segments.contains_key(&location.segment_id) {
                inner
                    .deferred_releases
                    .entry(location.segment_id)
                    .or_default()
                    .push(location);
            } else {
                released.push(location);
            }
        }
        released
    }

    fn release_pieces(&self, pieces: Vec<PendingPiece>, rotate_if_empty: bool) -> Result<()> {
        if pieces.is_empty() {
            return Ok(());
        }
        let locations = Self::take_releases(&mut self.lock(), pieces);
        self.release_locations(locations, rotate_if_empty)
    }

    fn release_locations(&self, locations: Vec<SpillRef>, rotate_if_empty: bool) -> Result<()> {
        if locations.is_empty() && !rotate_if_empty {
            return Ok(());
        }
        self.update_store(|store| {
            let mut result = Ok(());
            for location in locations {
                if let Err(error) = store.release(location) {
                    result = Err(error);
                }
            }
            result?;
            if rotate_if_empty
                && store
                    .active
                    .as_ref()
                    .is_some_and(|(id, _)| store.segments[id].live_count == 0)
            {
                store.rotate_segment()?;
            }
            Ok(())
        })
    }

    fn pin_piece(inner: &mut SchedulerInner, piece: &PendingPiece) {
        if let PieceStorage::Spilled(location) = piece.storage {
            *inner
                .pinned_segments
                .entry(location.segment_id)
                .or_default() += 1;
        }
    }

    fn unpin_pieces<'a>(&self, pieces: impl IntoIterator<Item = &'a PendingPiece>) -> Result<()> {
        let mut inner = self.lock();
        let mut released = Vec::new();
        for piece in pieces {
            if let PieceStorage::Spilled(location) = piece.storage {
                let id = location.segment_id;
                let count = inner.pinned_segments.get_mut(&id).unwrap();
                *count -= 1;
                if *count == 0 {
                    inner.pinned_segments.remove(&id);
                    released.extend(inner.deferred_releases.remove(&id).into_iter().flatten());
                }
            }
        }
        drop(inner);
        let rotate = !released.is_empty();
        self.release_locations(released, rotate)
    }

    pub(crate) fn piece_payload(
        &self,
        member_id: u32,
        piece: &PendingPiece,
    ) -> Result<Arc<Vec<u8>>> {
        if let PieceStorage::Ram(data) = &piece.storage {
            return Ok(Arc::clone(data));
        }
        Self::pin_piece(&mut self.lock(), piece);
        let result = self.read_piece(member_id, piece);
        let cleanup = self.unpin_pieces([piece]);
        result.and_then(|data| cleanup.map(|()| data))
    }

    fn read_piece(&self, member_id: u32, piece: &PendingPiece) -> Result<Arc<Vec<u8>>> {
        match &piece.storage {
            PieceStorage::Ram(data) => Ok(Arc::clone(data)),
            PieceStorage::Spilled(location) => {
                let record = self.spill_io.lock().unwrap().read(*location)?;
                if record.member_id != member_id
                    || record.key != piece.key
                    || record.epoch != piece.epoch
                    || record.cluster_mask != piece.cluster_mask
                    || record.row_crcs != piece.row_crcs
                {
                    return Err(invalid("pending spill reference mismatch"));
                }
                Ok(Arc::new(record.payload))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn read_pending(
        &self,
        member_id: u32,
        key: RowKey,
        mask: u16,
    ) -> Result<Option<(Vec<u8>, CrcRow)>> {
        let Some((covered, data, crcs)) = self.read_pending_overlay(member_id, key, mask)? else {
            return Ok(None);
        };
        if covered != mask {
            return Err(invalid(
                "pending patches only cover part of the requested mask",
            ));
        }
        Ok(Some((data, crcs)))
    }

    /// Return the covered mask with its packed bytes. Callers that read partial
    /// rows can fetch uncovered clusters from USB and overlay these bytes.
    pub(crate) fn read_pending_overlay(
        &self,
        member_id: u32,
        key: RowKey,
        mask: u16,
    ) -> Result<Option<(u16, Vec<u8>, CrcRow)>> {
        let mut inner = self.lock();
        let Some(versions) = inner
            .lanes
            .get(&member_id)
            .and_then(|lane| lane.latest_index.get(&key))
        else {
            return Ok(None);
        };
        let mut remaining = mask;
        let mut crcs = versions.last_key_value().unwrap().1.row_crcs;
        let mut pieces = Vec::new();
        for piece in versions.values().rev() {
            let selected = remaining & piece.cluster_mask;
            if selected == 0 {
                continue;
            }
            pieces.push((selected, piece.clone()));
            remaining &= !selected;
            if remaining == 0 {
                break;
            }
        }
        for (_, piece) in &pieces {
            Self::pin_piece(&mut inner, piece);
        }
        drop(inner);
        let result = (|| {
            let mut data = vec![0; mask.count_ones() as usize * CLUSTER_SIZE];
            for (selected, piece) in &pieces {
                let payload = self.read_piece(member_id, piece)?;
                for (slot, crc) in crcs.iter_mut().enumerate().take(STRIPE_CLUSTERS) {
                    let bit = 1u16 << slot;
                    if selected & bit != 0 {
                        let src =
                            (piece.cluster_mask & (bit - 1)).count_ones() as usize * CLUSTER_SIZE;
                        let dst = (mask & (bit - 1)).count_ones() as usize * CLUSTER_SIZE;
                        data[dst..dst + CLUSTER_SIZE]
                            .copy_from_slice(&payload[src..src + CLUSTER_SIZE]);
                        *crc = piece.row_crcs[slot];
                    }
                }
            }
            let covered = mask & !remaining;
            if covered == 0 {
                return Ok(None);
            }
            if remaining != 0 {
                data = (0..STRIPE_CLUSTERS)
                    .filter(|&slot| mask & (1 << slot) != 0)
                    .zip(data.chunks_exact(CLUSTER_SIZE))
                    .filter(|(slot, _)| covered & (1 << slot) != 0)
                    .flat_map(|(_, bytes)| bytes.iter().copied())
                    .collect();
            }
            Ok(Some((covered, data, crcs)))
        })();
        let cleanup = self.unpin_pieces(pieces.iter().map(|(_, piece)| piece));
        result.and_then(|data| cleanup.map(|()| data))
    }

    pub(crate) fn mark_stale(&self, member_id: u32) -> Result<()> {
        let mut inner = self.lock();
        let lane = inner
            .lanes
            .entry(member_id)
            .or_insert_with(|| MemberLane::new((self.clock)()));
        let rotate = Self::mark_lane_stale(lane);
        self.changed.notify_all();
        self.wb_wake.notify();
        drop(inner);
        if rotate {
            self.update_store(SpillStore::rotate_segment)?;
        }
        Ok(())
    }

    fn mark_lane_stale(lane: &mut MemberLane) -> bool {
        if lane.health == LaneHealth::Stale {
            return false;
        }
        lane.health = LaneHealth::Stale;
        lane.straggler = false;
        true
    }

    pub(crate) fn cancel_row(&self, key: RowKey) -> Result<()> {
        let mut inner = self.lock();
        let mut released = Vec::new();
        for lane in inner.lanes.values_mut() {
            lane.queue.retain(|piece| piece.key != key);
            for flight in &mut lane.in_flight {
                if flight.piece.key == key {
                    flight.cancelled = true;
                }
            }
            if let Some(versions) = lane.latest_index.remove(&key) {
                lane.indexed_ram_bytes -=
                    versions.values().map(PendingPiece::ram_bytes).sum::<u64>();
                released.extend(versions.into_values().filter(|piece| {
                    !lane
                        .in_flight
                        .iter()
                        .any(|flight| flight.piece.key == key && flight.piece.epoch == piece.epoch)
                }));
            }
            lane.unflushed_rows.remove(&key);
            lane.refresh_unflushed_bytes();
        }
        self.refresh_health(&mut inner);
        self.changed.notify_all();
        self.wb_wake.notify();
        let locations = Self::take_releases(&mut inner, released);
        drop(inner);
        self.release_locations(locations, false)
    }

    pub(crate) fn has_pending_row(&self, key: RowKey) -> bool {
        self.lock()
            .lanes
            .values()
            .any(|lane| lane.latest_index.contains_key(&key) || lane.inflight_keys.contains(&key))
    }

    pub(crate) fn is_straggler(&self, member_id: u32) -> bool {
        let mut inner = self.lock();
        self.refresh_health(&mut inner);
        inner
            .lanes
            .get(&member_id)
            .is_some_and(|lane| lane.straggler)
    }

    pub(crate) fn straggler_members(&self) -> BTreeSet<u32> {
        let mut inner = self.lock();
        self.refresh_health(&mut inner);
        inner
            .lanes
            .iter()
            .filter_map(|(&id, lane)| lane.straggler.then_some(id))
            .collect()
    }

    pub(crate) fn slab_is_healthy(&self, members: &[u32]) -> bool {
        let mut inner = self.lock();
        self.refresh_health(&mut inner);
        members
            .iter()
            .all(|id| inner.lanes.get(id).is_none_or(|lane| !lane.straggler))
    }

    pub(crate) fn wait_for_pacing(&self, slab_members: &[u32], max_wait: Duration) -> bool {
        self.wait_until(max_wait, |inner| {
            self.refresh_health(inner);
            slab_members.iter().all(|id| {
                inner.lanes.get(id).is_none_or(|lane| {
                    lane.health != LaneHealth::Active
                        || lane.straggler
                        || lane.queue.len() < FAST_LANE_RAM_CAP
                })
            })
        })
    }

    pub(crate) fn spill_durable(&self, member: u32, key: RowKey, epoch: WriteEpoch) -> bool {
        self.lock()
            .lanes
            .get(&member)
            .and_then(|lane| lane.latest_index.get(&key))
            .and_then(|versions| versions.get(&epoch))
            .is_some_and(|piece| piece.durable)
    }

    pub(crate) fn has_member_row(&self, member: u32, key: RowKey) -> bool {
        self.lock()
            .lanes
            .get(&member)
            .is_some_and(|lane| lane.latest_index.contains_key(&key))
    }

    pub(crate) fn set_generation(&self, generation: u64) {
        self.spill_io.lock().unwrap().pool_gen = generation;
    }

    pub(crate) fn discard_old_segments(&self) -> Result<()> {
        self.update_store(|store| {
            for path in segment_paths(&store.dir)?.values() {
                fs::remove_file(path)?;
                sync_parent(path)?;
            }
            store.total_bytes = 0;
            Ok(())
        })
    }

    /// Retained stale records cannot be drained by active lanes.
    pub(crate) fn wait_for_spill_budget(&self, slab_members: &[u32], max_wait: Duration) -> bool {
        self.wait_until(max_wait, |inner| {
            self.refresh_health(inner);
            if inner.spill_budget == 0
                || (!slab_members.is_empty()
                    && slab_members
                        .iter()
                        .all(|id| inner.lanes.get(id).is_none_or(|lane| !lane.straggler)))
            {
                return true;
            }
            let active_segments: HashSet<_> = inner
                .lanes
                .values()
                .filter(|lane| lane.health == LaneHealth::Active)
                .flat_map(|lane| {
                    lane.latest_index
                        .values()
                        .flat_map(|pieces| pieces.values())
                })
                .filter_map(|piece| match piece.storage {
                    PieceStorage::Spilled(location) => Some(location.segment_id),
                    PieceStorage::Ram(_) => None,
                })
                .collect();
            let active_bytes = active_segments
                .into_iter()
                .map(|id| inner.segment_bytes.get(&id).copied().unwrap_or(0))
                .sum::<u64>();
            active_bytes < inner.spill_budget
        })
    }

    fn wait_until(
        &self,
        max_wait: Duration,
        mut ready: impl FnMut(&mut SchedulerInner) -> bool,
    ) -> bool {
        let started = Instant::now();
        let mut inner = self.lock();
        loop {
            if ready(&mut inner) {
                return true;
            }
            let remaining = max_wait.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return false;
            }
            // Hysteresis can change with time alone.
            let interval = remaining.min(Duration::from_millis(100));
            inner = self.changed.wait_timeout(inner, interval).unwrap().0;
        }
    }

    pub(crate) fn spill_rows_durable(&self, selected: impl Fn(RowKey) -> bool) -> Result<()> {
        let mut candidates = BTreeMap::new();
        {
            let inner = self.lock();
            for (&id, lane) in &inner.lanes {
                for (&key, versions) in &lane.latest_index {
                    if selected(key) {
                        for piece in versions.values().filter(|piece| !piece.durable) {
                            candidates.insert((id, key, piece.epoch), (lane.health, piece.clone()));
                        }
                    }
                }
            }
        }
        self.persist_spills(candidates)
    }

    pub(crate) fn stats(&self) -> SchedulerStats {
        self.stats_locked(&mut self.lock())
    }

    #[cfg(all(test, windows))]
    #[allow(dead_code)]
    pub(crate) fn with_lock_for_test<T>(&self, op: impl FnOnce() -> T) -> T {
        let _guard = self.lock();
        op()
    }

    #[cfg(all(test, windows))]
    pub(crate) fn before_spill_sync_for_test(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_spill_sync.lock().unwrap() = Some(Box::new(hook));
    }

    pub(crate) fn try_stats(&self) -> Option<SchedulerStats> {
        let mut inner = self.inner.try_lock().ok()?;
        Some(self.stats_locked(&mut inner))
    }

    fn stats_locked(&self, inner: &mut SchedulerInner) -> SchedulerStats {
        let mut stats = SchedulerStats {
            ram_bytes: Self::ram_bytes(inner),
            spill_bytes: inner.spill_bytes,
            ..SchedulerStats::default()
        };
        self.refresh_health(inner);
        for lane in inner.lanes.values() {
            stats.queued += lane.queue.len();
            stats.in_flight += lane.in_flight.len();
            stats.unflushed_rows += lane.unflushed_rows.len();
            stats.stragglers += usize::from(lane.straggler);
            stats.stale_members += usize::from(lane.health == LaneHealth::Stale);
        }
        stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::OnceLock;

    const POOL: [u8; 16] = [42; 16];
    const RECORD_BYTES: u64 = (HEADER_BYTES + CLUSTER_SIZE + CRC_BYTES) as u64;

    fn piece(row: u8, epoch: WriteEpoch, mask: u16) -> PendingPiece {
        let key = RowKey {
            slab_id: 1,
            stripe_idx: row,
        };
        PendingPiece {
            key,
            epoch,
            cluster_mask: mask,
            row_crcs: [epoch as u32; STRIPE_CLUSTERS],
            storage: PieceStorage::Ram(Arc::new(vec![
                epoch as u8;
                mask.count_ones() as usize * CLUSTER_SIZE
            ])),
            durable: false,
        }
    }

    fn scheduler(dir: &Path, ram_clusters: u64) -> MemberWriteScheduler {
        MemberWriteScheduler::new(
            SpillStore::new(dir, POOL, 3).unwrap(),
            ram_clusters * CLUSTER_SIZE as u64,
            4 * SEGMENT_BYTES,
        )
    }

    #[test]
    fn tail_spill_preserves_front_and_reclaims_inactive_segment() {
        let dir = tempfile::tempdir().unwrap();
        let store = SpillStore::with_segment_limit(dir.path(), POOL, 3, RECORD_BYTES).unwrap();
        let scheduler = MemberWriteScheduler::new(store, 5 * CLUSTER_SIZE as u64, SEGMENT_BYTES);
        scheduler.register_members([7]);
        scheduler.lock().lanes.get_mut(&7).unwrap().straggler = true;
        for row in 0..4 {
            scheduler
                .enqueue_piece(7, piece(row, row as u64 + 1, 1), 1)
                .unwrap();
        }
        let inner = scheduler.lock();
        let lane = &inner.lanes[&7];
        assert!(matches!(lane.queue[0].storage, PieceStorage::Ram(_)));
        assert!(matches!(lane.queue[2].storage, PieceStorage::Ram(_)));
        let PieceStorage::Spilled(location) = lane.queue[3].storage else {
            panic!("tail not spilled")
        };
        assert!(lane.queue[3].durable);
        drop(inner);

        scheduler.enqueue_piece(7, piece(4, 5, 1), 1).unwrap();
        let path = segment_path(&dir.path().join("spill"), location.segment_id);
        assert!(path.exists());
        scheduler.cancel_row(piece(3, 4, 1).key).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn c5_spills_only_excess_stragglers() {
        let dir = tempfile::tempdir().unwrap();
        let scheduler = scheduler(dir.path(), 100);
        scheduler.register_members([1, 2, 3]);
        for id in [2, 3] {
            scheduler.lock().lanes.get_mut(&id).unwrap().straggler = true;
        }
        for id in [1, 2, 3] {
            scheduler.enqueue_piece(id, piece(0, 1, 1), 1).unwrap();
        }
        let records = SpillStore::scan_valid_records(&dir.path().join("spill"), POOL).unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.member_id)
                .collect::<Vec<_>>(),
            [3]
        );
    }

    #[test]
    fn crc_scan_and_pool_filter_ignore_invalid_and_torn_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SpillStore::new(dir.path(), POOL, 3).unwrap();
        let first = store.append(7, &piece(1, 1, 1)).unwrap();
        let second = store.append(7, &piece(2, 2, 1)).unwrap();
        store.sync_active().unwrap();
        let spill = dir.path().join("spill");
        assert!(SpillStore::scan_valid_records(&spill, [0; 16])
            .unwrap()
            .is_empty());
        let path = segment_path(&spill, first.segment_id);
        let mut file = OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(first.offset + HEADER_BYTES as u64))
            .unwrap();
        file.write_all(&[0xff]).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(b"WSP6").unwrap();
        assert!(store.read(first).is_err());
        let records = SpillStore::scan_valid_records(&spill, POOL).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].location, second);
        assert_eq!(records[0].payload, vec![2; CLUSTER_SIZE]);
    }

    #[test]
    fn serializes_same_key_and_flush_ack_keeps_newer_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let scheduler = scheduler(dir.path(), 100);
        for pending in [piece(0, 1, 1), piece(0, 2, 2), piece(1, 3, 1)] {
            scheduler.enqueue_piece(7, pending, 1).unwrap();
        }
        let first = scheduler.pop_next_submittable(7).unwrap();
        assert_eq!(first.epoch, 1);
        assert_eq!(scheduler.pop_next_submittable(7).unwrap().epoch, 3);
        assert!(scheduler.pop_next_submittable(7).is_none());
        scheduler.complete_inflight(7, first.key, 1, true).unwrap();
        let batch = scheduler
            .take_unflushed_if_due(7, 0, Duration::ZERO)
            .unwrap();
        assert_eq!(scheduler.pop_next_submittable(7).unwrap().epoch, 2);
        scheduler.complete_inflight(7, first.key, 2, true).unwrap();
        scheduler.complete_flush(7, &batch, true).unwrap();
        let batch = scheduler
            .take_unflushed_if_due(7, 0, Duration::ZERO)
            .unwrap();
        assert_eq!(batch[&first.key], 2);
        assert!(scheduler.read_pending(7, first.key, 1).unwrap().is_none());
        assert_eq!(
            scheduler.read_pending(7, first.key, 2).unwrap().unwrap().0,
            vec![2; CLUSTER_SIZE]
        );
        scheduler.complete_flush(7, &batch, true).unwrap();
        assert!(!scheduler.has_pending_row(first.key));
    }

    #[test]
    fn hysteresis_uses_both_thresholds_and_hold_time() {
        static BASE: OnceLock<Instant> = OnceLock::new();
        static SECONDS: AtomicU64 = AtomicU64::new(0);
        fn clock() -> Instant {
            *BASE.get_or_init(Instant::now) + Duration::from_secs(SECONDS.load(Ordering::Relaxed))
        }
        let dir = tempfile::tempdir().unwrap();
        let mut scheduler = scheduler(dir.path(), 100);
        scheduler.clock = clock;
        for row in 0..32 {
            scheduler
                .enqueue_piece(7, piece(row, row as u64 + 1, 1), 1)
                .unwrap();
        }
        assert!(scheduler.is_straggler(7));
        for row in 0..27 {
            scheduler.cancel_row(piece(row, 1, 1).key).unwrap();
        }
        SECONDS.store(4, Ordering::Relaxed);
        assert!(scheduler.is_straggler(7));
        scheduler.cancel_row(piece(27, 1, 1).key).unwrap();
        assert!(scheduler.is_straggler(7));
        SECONDS.store(6, Ordering::Relaxed);
        assert!(!scheduler.is_straggler(7));
        scheduler.register_members([8]);
        for row in 32..44 {
            scheduler
                .enqueue_piece(7, piece(row, u64::from(row) + 1, 1), 1)
                .unwrap();
        }
        assert!(scheduler.is_straggler(7));
        assert!(!scheduler.is_straggler(8));
    }

    #[test]
    fn saturated_lanes_become_stragglers_when_all_stop_making_progress() {
        static BASE: OnceLock<Instant> = OnceLock::new();
        static MILLIS: AtomicU64 = AtomicU64::new(0);
        fn clock() -> Instant {
            *BASE.get_or_init(Instant::now) + Duration::from_millis(MILLIS.load(Ordering::Relaxed))
        }
        let dir = tempfile::tempdir().unwrap();
        let mut scheduler = scheduler(dir.path(), 100);
        scheduler.clock = clock;
        scheduler.register_members([1, 2]);
        for row in 0..FAST_LANE_RAM_CAP {
            for id in [1, 2] {
                scheduler
                    .enqueue_piece(id, piece(row as u8, 1, 1), 1)
                    .unwrap();
            }
        }
        assert!(!scheduler.wait_for_pacing(&[1, 2], Duration::ZERO));
        MILLIS.store(249, Ordering::Relaxed);
        assert!(!scheduler.wait_for_pacing(&[1, 2], Duration::ZERO));
        MILLIS.store(250, Ordering::Relaxed);
        assert!(scheduler.wait_for_pacing(&[1, 2], Duration::ZERO));
        assert_eq!(scheduler.straggler_members(), BTreeSet::from([1, 2]));
    }

    #[test]
    fn reads_ram_spill_and_patches_and_persists_every_remaining_piece() {
        let dir = tempfile::tempdir().unwrap();
        let scheduler = scheduler(dir.path(), 100);
        let key = piece(0, 1, 1).key;
        scheduler.enqueue_piece(7, piece(0, 1, 1), 1).unwrap();
        scheduler.enqueue_piece(7, piece(0, 2, 2), 1).unwrap();
        scheduler.enqueue_piece(8, piece(0, 3, 1), 1).unwrap();
        assert_eq!(scheduler.stats().ram_bytes, 3 * CLUSTER_SIZE as u64);
        let (data, crcs) = scheduler.read_pending(7, key, 3).unwrap().unwrap();
        assert_eq!(
            data,
            [vec![1; CLUSTER_SIZE], vec![2; CLUSTER_SIZE]].concat()
        );
        assert_eq!(&crcs[..2], &[1, 2]);
        assert_eq!(
            scheduler.read_pending(8, key, 1).unwrap().unwrap().0,
            vec![3; CLUSTER_SIZE]
        );
        let first = scheduler.pop_next_submittable(7).unwrap();
        scheduler
            .complete_inflight(7, key, first.epoch, true)
            .unwrap();
        assert_eq!(scheduler.pop_next_submittable(7).unwrap().epoch, 2);
        scheduler.spill_rows_durable(|_| true).unwrap();
        assert_eq!(scheduler.stats().ram_bytes, 0);
        assert_eq!(scheduler.read_pending(7, key, 3).unwrap().unwrap().0, data);
        let records = SpillStore::scan_valid_records(&dir.path().join("spill"), POOL).unwrap();
        assert_eq!(records.len(), 3);
        assert!(scheduler.lock().lanes[&7].latest_index[&key]
            .values()
            .all(|piece| piece.durable));
    }

    #[test]
    fn stale_unblocks_pacing_and_spill_waits_and_stops_submission() {
        let dir = tempfile::tempdir().unwrap();
        let store = SpillStore::new(dir.path(), POOL, 3).unwrap();
        let scheduler = MemberWriteScheduler::new(store, 100 * CLUSTER_SIZE as u64, RECORD_BYTES);
        let total = LANE_INFLIGHT_LIMIT + FAST_LANE_RAM_CAP;
        for row in 0..LANE_INFLIGHT_LIMIT {
            scheduler
                .enqueue_piece(7, piece(row as u8, row as u64 + 1, 1), 0)
                .unwrap();
        }
        for _ in 0..LANE_INFLIGHT_LIMIT {
            scheduler.pop_next_submittable(7).unwrap();
        }
        for row in LANE_INFLIGHT_LIMIT..total {
            scheduler
                .enqueue_piece(7, piece(row as u8, row as u64 + 1, 1), 0)
                .unwrap();
        }
        assert!(!scheduler.wait_for_pacing(&[7], Duration::ZERO));
        scheduler
            .spill_rows_durable(|key| key.stripe_idx == (total - 1) as u8)
            .unwrap();
        assert!(!scheduler.wait_for_spill_budget(&[], Duration::ZERO));
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            let pacing = scope.spawn(|| scheduler.wait_for_pacing(&[7], Duration::from_secs(5)));
            let scheduler_ref = &scheduler;
            scope.spawn(move || {
                tx.send(scheduler_ref.wait_for_spill_budget(&[], Duration::from_secs(5)))
                    .unwrap()
            });
            assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());
            scheduler.mark_stale(7).unwrap();
            assert!(rx.recv_timeout(Duration::from_secs(1)).unwrap());
            assert!(pacing.join().unwrap());
        });
        assert!(scheduler.pop_next_submittable(7).is_none());
        assert!(!scheduler
            .enqueue_piece(7, piece(total as u8, total as u64, 1), 1)
            .unwrap());
        assert!(scheduler.spill_io.lock().unwrap().active.is_none());
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "assertion `left == right` failed")]
    fn scheduler_lock_rejects_active_hub_operation() {
        use super::super::slab_io::{HubOpKind, HubPriority, HubWriteLimiter};
        let dir = tempfile::tempdir().unwrap();
        let scheduler = scheduler(dir.path(), 100);
        let limiter = HubWriteLimiter::default();
        let cancel = std::sync::atomic::AtomicBool::new(false);
        let _permit = limiter
            .acquire_member_op(
                Some(1),
                7,
                HubPriority::FastWrite,
                HubOpKind::Write,
                &cancel,
            )
            .unwrap();
        drop(scheduler.lock());
    }

    #[test]
    fn cancelled_inflight_row_remains_quarantined_until_completion() {
        let dir = tempfile::tempdir().unwrap();
        let scheduler = scheduler(dir.path(), 100);
        let pending = piece(0, 1, 1);
        let key = pending.key;
        scheduler.enqueue_piece(7, pending, 0).unwrap();
        scheduler.pop_next_submittable(7).unwrap();
        scheduler.cancel_row(key).unwrap();
        assert!(scheduler.has_pending_row(key));
        assert!(scheduler.read_pending(7, key, 1).unwrap().is_none());
        assert!(scheduler.enqueue_piece(7, piece(0, 2, 1), 0).is_err());
        scheduler.complete_inflight(7, key, 1, true).unwrap();
        assert!(!scheduler.has_pending_row(key));
    }
}
