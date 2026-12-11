use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, LockResult, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use lru::LruCache;
use uuid::Uuid;

use crate::compress::{self, StoredCodec};
use crate::config::{
    validate_geometry, validate_ram_cache, validate_speed_limit_percent, validate_stage_cache,
    validate_v3, APP_DATA_DIR, FORMAT_VERSION,
};
use crate::error::member_io;
use crate::io::{
    rename_durable, shard_path, CompactRange, DiskBackend, FsDiskBackend, PendingIo,
    UsbSpeedLimitConfig,
};
use crate::layout::{DiskReadOp, DiskWriteOp};
use crate::mask::{PayloadMask, DOMAIN_STRIPE};
use crate::meta::{
    now_ns, remove_if_present, require_file, FileEntry, FileTier, MetaStore, NodeKind,
    StripeExtent, DB_NAME,
};
use crate::parity::{self, Group};
use crate::placement::CapacityPlacement;
use crate::shard_frame::{self, FileHint, STRIPE_HEADER_LEN};
use crate::stage::{self, DirtyEntry, DirtyLocation, StageStore, StripeKey};
use crate::stats::PoolStatsSnapshot;
use crate::tail::{self, TailCache};
use crate::{
    AutoTierConfig, CacheMode, CompressionCodec, MemberRecord, MemberState, PoolError,
    PoolInitOptions, PoolManifest, PoolOpenOptions, RaidMode, Result,
};

#[path = "pool_packs.rs"]
mod packs;

#[path = "pool_scrub.rs"]
mod scrub;
pub use scrub::ScrubReport;

#[cfg(test)]
#[path = "pool_capacity_tests.rs"]
mod capacity_tests;

#[cfg(test)]
#[path = "pool_concurrency_tests.rs"]
mod concurrency_tests;

#[cfg(test)]
type MaintenanceTestHook = Arc<dyn Fn(MaintenanceTestEvent) + Send + Sync>;

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum MaintenanceTestEvent {
    ShardCopy,
    ParityCopy,
}

#[cfg(test)]
impl Shared {
    fn maintenance_test_event(&self, event: MaintenanceTestEvent) {
        let hook = self.maintenance_test_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(event);
        }
    }
}

const SMALL_PACK_MIN_IDLE_SECS: u64 = 30;
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);
const META_BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(150);
const META_BACKUP_INTERVAL: Duration = Duration::from_secs(300);
const META_DELTA_INTERVAL: Duration = Duration::from_secs(15);
pub(crate) const MANIFEST_NAME: &str = "pool.json";
pub(crate) const MANIFEST_TEMP: &str = "pool.json.tmp";
const PUBLISH_STRIPES: usize = 64;
const PUBLISH_BYTES: usize = 16 * 1024 * 1024;
const DESTAGE_BATCH_STRIPES: usize = 16;
const DESTAGE_BATCH_BYTES: usize = 4 * 1024 * 1024;
const COMPACT_MIN_STALE: u64 = 1024 * 1024;
const DESTAGE_BATCH_DELAY: Duration = Duration::from_millis(50);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemberSpace {
    pub member_id: u32,
    pub state: MemberState,
    pub root: PathBuf,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub reserved_bytes: u64,
    pub usable_total_bytes: u64,
    pub usable_free_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeSpace {
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
    pub physical_usable_total_bytes: u64,
    pub physical_usable_free_bytes: u64,
    pub reserved_total_bytes: u64,
    pub members: Vec<MemberSpace>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolInfo {
    pub manifest: PoolManifest,
    pub members: Vec<MemberSpace>,
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
    pub physical_usable_total_bytes: u64,
    pub physical_usable_free_bytes: u64,
    pub meta_dir: PathBuf,
    pub ssd_meta_bytes: u64,
    pub ssd_tail_bytes: u64,
    pub ssd_stage_bytes: u64,
    pub pending_dirty_stripes: u64,
    pub logical_usb_bytes: u64,
    pub physical_usb_bytes: u64,
    pub zero_stripes_skipped: u64,
    pub incompressible_files_skipped: u64,
    pub hot_files_count: u64,
    pub hot_tier_bytes: u64,
    pub reserved_usb_bytes: u64,
}

/// An open pool. Share one engine between callers. Call [Self::shutdown]
/// to drain explicitly and observe any final errors.
pub struct PoolEngine {
    manifest: PoolManifest,
    members: Vec<MemberRoot>,
    shared: Arc<Shared>,
    lifecycle: Mutex<Lifecycle>,
}

struct Lifecycle {
    worker: Option<JoinHandle<()>>,
    member_locks: Vec<fs::File>,
    shutdown_error: Option<String>,
}

struct Shared {
    meta_dir: PathBuf,
    payload_mask: Option<PayloadMask>,
    members: Vec<MemberRoot>,
    mode: CacheMode,
    raid_mode: RaidMode,
    pack_replication: u8,
    missing_members: BTreeSet<u32>,
    ram_cap: u64,
    stage_cap: u64,
    grace: Duration,
    pack_grace: Duration,
    pack_short_grace: bool,
    mutations: RwLock<()>,
    pack_loads: Arc<packs::PackLoads>,
    #[cfg(test)]
    pack_test_hook: Mutex<Option<packs::PackTestHook>>,
    #[cfg(test)]
    maintenance_test_hook: Mutex<Option<MaintenanceTestHook>>,
    compression: CompressionCodec,
    compression_level: i32,
    reserve_percent: u8,
    placement: Mutex<PlacementState>,
    destage_bytes_per_sec: u64,
    cooldown: Duration,
    auto_tier: AutoTierConfig,
    reserved_usb_bytes: u64,
    stripe_size: u64,
    active_members: usize,
    backend: FsDiskBackend,
    faulted: Arc<AtomicBool>,
    cancel_compaction: Arc<AtomicBool>,
    destage_buffers: Mutex<Vec<Vec<u8>>>,
    state: Mutex<State>,
    changed: Condvar,
}

struct PlacementState {
    capacity: CapacityPlacement,
    hub_groups: BTreeMap<u32, u32>,
    refreshed_at: Option<Instant>,
    pack_write_pending: bool,
}

struct State {
    meta: Option<MetaStore>,
    dirty: BTreeMap<StripeKey, DirtyEntry>,
    ram_dirty: BTreeMap<StripeKey, Vec<u8>>,
    ram_clean: LruCache<StripeKey, Vec<u8>>,
    ram_clean_keys: BTreeSet<StripeKey>,
    stage: StageStore,
    rescue_undo: BTreeMap<(u64, i64), Vec<u8>>,
    clean_cache: LruCache<StripeKey, ()>,
    raid5_cache: LruCache<StripeKey, (StripeExtent, Arc<Vec<u8>>)>,
    // Ordered index for range removal and sparse-file reclamation.
    clean_keys: BTreeSet<StripeKey>,
    tail_cache: TailCache,
    pack_cache: crate::pack::PackReadCache,
    packing_files: BTreeSet<u64>,
    open_handles: HashMap<u64, usize>,
    write_tracks: HashMap<u64, WriteTrack>,
    shadow_unpacked: BTreeSet<u64>,
    tail_backoff: HashMap<u64, TailBackoff>,
    checkpoint_at: Instant,
    checkpoint_generation: i64,
    metadata_backup: MetadataBackupSchedule,
    mutating_files: BTreeSet<u64>,
    pending_deletes: BTreeSet<u64>,
    pending_files: BTreeMap<u64, PendingFile>,
    // New stripes are written to stage immediately. Overwrites of indexed
    // stripes remain in memory until a durable undo record protects them.
    pending_stripes: BTreeMap<StripeKey, Option<Vec<u8>>>,
    destaged: BTreeSet<StripeKey>,
    destaged_stage: BTreeSet<StripeKey>,
    pending_extents: BTreeMap<StripeKey, StripeExtent>,
    pending_parity: Vec<Group>,
    compact: BTreeMap<(u64, usize), Option<u64>>,
    compacting: Option<(u64, Arc<AtomicBool>)>,
    parity_compacting: bool,
    parity_reclaim_needed: bool,
    compaction_failed: Option<u64>,
    compression_failures: BTreeMap<u64, u8>,
    space_error: Option<String>,
    reclaim_at: Option<Instant>,
    commit_failed: bool,
    in_flight: Vec<StripeKey>,
    write_gen: u64,
    urgent: bool,
    stage_soft_bypass: bool,
    stage_hard_bypass: bool,
    ram_waiters: usize,
    tail_waiters: usize,
    draining: bool,
    closing: bool,
    stop: bool,
    worker_error: Option<PoolError>,
    reads: LruCache<u64, SequentialRead>,
    stats: PoolStatsSnapshot,
}

#[derive(Default)]
struct WriteTrack {
    last_end: Option<u64>,
    sequential_bytes: u64,
    bypass_stage: bool,
    // Sorted, disjoint half-open ranges that have not received user data.
    unwritten: Vec<(u64, u64)>,
}

impl WriteTrack {
    fn add_unwritten(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let first = self.unwritten.partition_point(|&(_, b)| b < start);
        let last = self.unwritten.partition_point(|&(a, _)| a <= end);
        let merged = if first < last {
            (
                start.min(self.unwritten[first].0),
                end.max(self.unwritten[last - 1].1),
            )
        } else {
            (start, end)
        };
        self.unwritten.splice(first..last, [merged]);
        self.limit_unwritten_ranges();
    }

    fn is_covered_by_unwritten(&self, start: u64, end: u64) -> bool {
        let index = self.unwritten.partition_point(|&(_, b)| b <= start);
        start < end
            && self
                .unwritten
                .get(index)
                .is_some_and(|&(a, b)| a <= start && end <= b)
    }

    fn consume_unwritten(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let first = self.unwritten.partition_point(|&(_, b)| b <= start);
        let last = self.unwritten.partition_point(|&(a, _)| a < end);
        if first < last {
            let remaining = [
                (self.unwritten[first].0, start),
                (end, self.unwritten[last - 1].1),
            ];
            self.unwritten
                .splice(first..last, remaining.into_iter().filter(|&(a, b)| a < b));
            self.limit_unwritten_ranges();
        }
    }

    fn truncate(&mut self, new_size: u64) {
        self.sequential_bytes = self.sequential_bytes.min(new_size);
        if new_size == 0 {
            self.bypass_stage = false;
        }
        let last = self.unwritten.partition_point(|&(a, _)| a < new_size);
        self.unwritten.truncate(last);
        if let Some((_, end)) = self.unwritten.last_mut() {
            *end = (*end).min(new_size);
        }
        if self.last_end.is_some_and(|end| end > new_size) {
            self.last_end = None;
        }
    }

    fn limit_unwritten_ranges(&mut self) {
        const MAX_UNWRITTEN_RANGES: usize = 256;
        if self.unwritten.len() > MAX_UNWRITTEN_RANGES {
            self.unwritten
                .drain(..self.unwritten.len() - MAX_UNWRITTEN_RANGES);
        }
    }
}

struct MetadataBackupSchedule {
    snapshot_interval: Duration,
    delta_interval: Duration,
    snapshot_tick: Instant,
    delta_tick: Instant,
    last_delta_gen: u64,
}

impl Default for MetadataBackupSchedule {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            snapshot_interval: META_BACKUP_INTERVAL,
            delta_interval: META_DELTA_INTERVAL,
            snapshot_tick: now,
            delta_tick: now,
            last_delta_gen: 0,
        }
    }
}

enum MutationIds {
    None,
    One(u64),
    Many(Vec<u64>),
}

impl MutationIds {
    fn contains(&self, target: u64) -> bool {
        match self {
            Self::None => false,
            Self::One(id) => *id == target,
            Self::Many(ids) => ids.contains(&target),
        }
    }

    fn for_each(&self, mut f: impl FnMut(u64)) {
        match self {
            Self::None => {}
            Self::One(id) => f(*id),
            Self::Many(ids) => {
                for &id in ids {
                    f(id);
                }
            }
        }
    }
}

struct FileMutation<'a> {
    shared: &'a Shared,
    ids: MutationIds,
    _mutation: RwLockReadGuard<'a, ()>,
}

impl FileMutation<'_> {
    fn release_in_state(&mut self, state: &mut State, notify: bool) {
        let ids = std::mem::replace(&mut self.ids, MutationIds::None);
        if !matches!(ids, MutationIds::None) {
            ids.for_each(|id| {
                state.mutating_files.remove(&id);
            });
            if notify {
                self.shared.changed.notify_all();
            }
        }
    }
}

impl Drop for FileMutation<'_> {
    fn drop(&mut self) {
        if matches!(self.ids, MutationIds::None) {
            return;
        }
        let mut state = self.shared.state.lock().unwrap();
        self.ids.for_each(|id| {
            state.mutating_files.remove(&id);
        });
        self.shared.changed.notify_all();
    }
}

// The scrub module uses lock() to take the exclusive mutation gate.
trait ExclusiveScrubLock {
    fn lock(&self) -> LockResult<RwLockWriteGuard<'_, ()>>;
}

impl ExclusiveScrubLock for RwLock<()> {
    fn lock(&self) -> LockResult<RwLockWriteGuard<'_, ()>> {
        self.write()
    }
}

struct InFlightGuard<'a> {
    shared: &'a Shared,
    keys: Vec<StripeKey>,
}

impl InFlightGuard<'_> {
    fn clear(&mut self, state: &mut State) {
        state.in_flight.retain(|key| !self.keys.contains(key));
        self.keys.clear();
        self.shared.changed.notify_all();
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if !self.keys.is_empty() {
            let mut state = self.shared.state.lock().unwrap();
            self.clear(&mut state);
        }
    }
}

struct TailBackoff {
    rewrites: u32,
    next_eligible_at: Instant,
}

struct PendingFile {
    saved_size: u64,
}

impl State {
    fn is_staged(&self, key: &StripeKey) -> bool {
        self.is_stage_dirty(key) || self.destaged_stage.contains(key)
    }

    fn is_stage_dirty(&self, key: &StripeKey) -> bool {
        self.dirty.get(key).is_some_and(|entry| entry.location == DirtyLocation::Stage)
    }

    fn has_ram_dirty(&self, id: u64) -> bool {
        self.ram_dirty.range((id, 0)..=(id, u64::MAX)).next().is_some()
    }

    fn remove_ram_clean(&mut self, key: StripeKey) {
        self.ram_clean.pop(&key);
        self.ram_clean_keys.remove(&key);
    }

    fn remove_ram_range(&mut self, id: u64, first: u64) {
        self.ram_dirty.retain(|&(file, idx), _| file != id || idx < first);
        let keys: Vec<_> = self.ram_clean_keys.range((id, first)..=(id, u64::MAX)).copied().collect();
        for key in keys {
            self.remove_ram_clean(key);
        }
    }

    fn remove_clean(&mut self, key: StripeKey) {
        self.clean_cache.pop(&key);
        self.clean_keys.remove(&key);
    }

    fn remove_clean_range(&mut self, id: u64, first: u64) {
        let keys: Vec<_> = self
            .clean_keys
            .range((id, first)..=(id, u64::MAX))
            .copied()
            .collect();
        for key in keys {
            self.remove_clean(key);
        }
    }

    fn invalidate_raid5_range(&mut self, id: u64, first: u64) {
        let keys: Vec<_> = self
            .raid5_cache
            .iter()
            .filter_map(|(&key, _)| (key.0 == id && key.1 >= first).then_some(key))
            .collect();
        for key in keys {
            self.raid5_cache.pop(&key);
        }
    }

    fn meta(&self) -> &MetaStore {
        self.meta.as_ref().unwrap()
    }

    fn extent(&self, id: u64, stripe: u64) -> Option<StripeExtent> {
        let key = (id, stripe);
        self.pending_extents
            .get(&key)
            .copied()
            .or_else(|| self.meta().extent(key))
    }

    fn meta_mut(&mut self) -> &mut MetaStore {
        self.meta.as_mut().unwrap()
    }

    fn queue_compaction(&mut self, id: u64, extent: StripeExtent) {
        let end = extent.disk_offset + extent.stored_len as u64;
        self.compact
            .entry((id, extent.disk_idx))
            .and_modify(|hint| {
                if let Some(previous_end) = hint {
                    *previous_end = (*previous_end).max(end);
                }
            })
            .or_insert(Some(end));
    }

    fn queue_overwrite(&mut self, id: u64, extent: StripeExtent, previous: Option<StripeExtent>) {
        if let Some(previous) = previous.filter(|prev| {
            prev.stored_len != 0 && (prev.disk_idx != extent.disk_idx || extent.stored_len == 0)
        }) {
            // The old shard may contain later stale bytes beyond this extent.
            self.compact.insert((id, previous.disk_idx), None);
        }
        if extent.stored_len != 0 {
            self.queue_compaction(id, extent);
        }
    }

    fn refresh_write_policy(&self, entry: &mut FileEntry) -> Result<()> {
        let live = self.meta().entry(entry.id)?;
        entry.tier = live.tier;
        entry.incompressible = live.incompressible;
        entry.random_writes = live.random_writes;
        Ok(())
    }

    fn update_live(&mut self, entry: &FileEntry) -> Result<()> {
        let saved_size = self.meta().entry(entry.id)?.size;
        self.pending_files
            .entry(entry.id)
            .or_insert(PendingFile { saved_size });
        self.meta_mut().update_live(entry.clone());
        Ok(())
    }
}

struct SequentialRead {
    end: u64,
    ahead: Option<ReadAhead>,
}

#[derive(Clone)]
struct ReadAhead {
    offset: u64,
    len: usize,
    data: Arc<Mutex<ReadAheadData>>,
}

enum ReadAheadData {
    Pending(PendingRead),
    Ready(Vec<u8>),
    Failed,
}

#[derive(Default)]
struct ReadPlan {
    ops: Vec<DiskReadOp>,
    slices: Vec<ReadSlice>,
    stored_bytes: usize,
    disk_ends: BTreeMap<usize, u64>,
}

struct ReadSlice {
    index: u64,
    codec: StoredCodec,
    stored_start: usize,
    stored_len: usize,
    within: usize,
    output_start: usize,
    len: usize,
}

enum PendingWriteRead {
    Raid0(PendingRead),
    Raid5(Vec<scrub::PendingRaidRead>),
}

struct PendingRead {
    io: PendingIo,
    plan: ReadPlan,
    stripe: usize,
    file_id: u64,
    mask: Option<PayloadMask>,
}

impl ReadPlan {
    fn push(
        &mut self,
        index: u64,
        extent: Option<StripeExtent>,
        within: usize,
        output_start: usize,
        len: usize,
    ) {
        let Some(extent) = extent.filter(|extent| extent.codec != StoredCodec::Zero) else {
            return;
        };
        let full_end = extent.disk_offset + extent.stored_len as u64;
        let end = self.disk_ends.entry(extent.disk_idx).or_default();
        *end = (*end).max(full_end);
        let (shard_offset, stored_len) = if extent.codec == StoredCodec::Raw {
            (extent.disk_offset + within as u64, len)
        } else {
            (extent.disk_offset, extent.stored_len)
        };
        self.ops.push(DiskReadOp {
            disk_idx: extent.disk_idx,
            shard_offset,
            buf_offset: self.stored_bytes,
            len: stored_len,
        });
        self.slices.push(ReadSlice {
            index,
            codec: extent.codec,
            stored_start: self.stored_bytes,
            stored_len,
            within,
            output_start,
            len,
        });
        self.stored_bytes += stored_len;
    }

    fn dispatch(self, pool: &Shared, id: u64) -> Result<PendingRead> {
        let io = pool.backend.dispatch_extent_reads(
            id,
            &self.ops,
            self.stored_bytes,
            &self.disk_ends,
        )?;
        Ok(PendingRead {
            io,
            plan: self,
            stripe: pool.stripe() as usize,
            file_id: id,
            mask: pool.payload_mask,
        })
    }
}

impl PendingRead {
    fn read_into(self, out: &mut [u8]) -> Result<()> {
        let mut stored = vec![0; self.plan.stored_bytes];
        self.io.read_into(&mut stored)?;
        let mut decoded = Vec::new();
        for slice in self.plan.slices {
            let input = &mut stored[slice.stored_start..][..slice.stored_len];
            if let Some(mask) = &self.mask {
                let offset = if slice.codec == StoredCodec::Raw {
                    slice.within as u64
                } else {
                    0
                };
                mask.apply(DOMAIN_STRIPE, self.file_id, slice.index, offset, input);
            }
            let bytes = if slice.codec == StoredCodec::Raw {
                input
            } else {
                decoded.resize(self.stripe, 0);
                compress::decompress_stripe(slice.codec, input, self.stripe, &mut decoded)?;
                &decoded[slice.within..][..slice.len]
            };
            out[slice.output_start..][..slice.len].copy_from_slice(bytes);
        }
        Ok(())
    }
}

struct AppendedStripes {
    extents: Vec<(StripeKey, StripeExtent)>,
    parity: Vec<Group>,
    bytes: u64,
}

struct WriteBuffer {
    stripes: Vec<u64>,
    data: Vec<u8>,
}

impl PoolEngine {
    pub fn init(member_roots: &[PathBuf], mut opts: PoolInitOptions) -> Result<PoolManifest> {
        validate_speed_limit_percent(opts.usb_speed_limit_percent)?;
        validate_geometry(member_roots.len(), opts.stripe_size, opts.raid_mode)?;
        u32::try_from(member_roots.len())
            .map_err(|_| PoolError::InvalidConfig("too many members".into()))?;
        validate_ram_cache(member_roots.len(), opts.stripe_size, opts.ram_cache_bytes)?;
        validate_stage_cache(member_roots.len(), opts.stripe_size, opts.max_cache_bytes)?;
        if opts.max_cache_bytes == 0 {
            opts.auto_tier.enabled = false;
        }
        opts.auto_tier.normalize();
        validate_v3(
            opts.compression,
            opts.compression_level,
            opts.reserve_percent,
            &opts.auto_tier,
        )?;
        let roots = resolve_roots(member_roots, true)?;
        for (idx, root) in roots.iter().enumerate() {
            preflight_init(root, opts.force).map_err(|err| match err {
                PoolError::Io(source) => member_io(idx, source),
                err => err,
            })?;
        }
        let pool_id = Uuid::new_v4().to_string();
        let meta_dir = opts.meta_dir.unwrap_or_else(|| default_meta_dir(&pool_id));
        let absolute = std::path::absolute(&meta_dir)?;
        if let Some(parent) = absolute.ancestors().find(|parent| parent.exists()) {
            resolve_meta_dir(parent, &roots)?;
        }
        fs::create_dir_all(&meta_dir)?;
        let meta_dir = resolve_meta_dir(&meta_dir, &roots)?;
        let manifest = PoolManifest {
            format_version: FORMAT_VERSION,
            pool_id,
            pool_name: opts.pool_name,
            member_id: 0,
            stripe_size: opts.stripe_size,
            raid_mode: opts.raid_mode,
            pack_replication: if opts.raid_mode == RaidMode::Raid5 {
                opts.pack_replication.max(2)
            } else {
                opts.pack_replication
            },
            created_at_unix_ms: now_ns() / 1_000_000,
            meta_dir,
            cache_mode: opts.cache_mode,
            ram_cache_bytes: opts.ram_cache_bytes,
            max_cache_bytes: opts.max_cache_bytes,
            compression: opts.compression,
            compression_level: opts.compression_level,
            destage_grace_secs: opts.destage_grace_secs,
            reserve_percent: opts.reserve_percent,
            destage_limit_mbps: opts.destage_limit_mbps,
            usb_speed_limit_percent: opts.usb_speed_limit_percent,
            destage_cooldown_ms: opts.destage_cooldown_ms,
            auto_tier: opts.auto_tier,
            payload_mask_key: opts.payload_mask.then(|| PayloadMask::random().to_hex()),
        };
        let mut prior_pools = BTreeSet::new();
        if opts.force {
            for (idx, root) in roots.iter().enumerate() {
                let path = root.join(MANIFEST_NAME);
                if path.try_exists().map_err(|err| member_io(idx, err))? {
                    let lock = hold_manifest(&path).map_err(|err| member_io(idx, err))?;
                    prior_pools.insert(read_manifest(&lock)?.pool_id);
                }
            }
        }
        let db = manifest.meta_dir.join(DB_NAME);
        let has_db = db.try_exists()?;
        let mut has_data = false;
        for directory in ["tails", "stage"] {
            let path = manifest.meta_dir.join(directory);
            if path.try_exists()? {
                has_data |= fs::read_dir(path)?.next().transpose()?.is_some();
            }
        }
        if (has_db || has_data) && !opts.force {
            return Err(PoolError::AlreadyExists);
        }
        if has_db && !MetaStore::can_reinitialize(&db, &prior_pools) {
            return Err(PoolError::AlreadyExists);
        }

        for (idx, root) in roots.iter().enumerate() {
            prepare_root(root, opts.force).map_err(|err| member_io(idx, err))?;
        }
        if opts.force {
            for name in META_ARTIFACTS {
                remove_if_present(&manifest.meta_dir.join(name))?;
            }
            for directory in ["tails", "stage"] {
                let path = manifest.meta_dir.join(directory);
                if path.try_exists()? {
                    fs::remove_dir_all(path)?;
                }
            }
        }

        protect_directory(&manifest.meta_dir);
        let mut initialized = false;
        let mut written = 0;
        let result = (|| {
            let mut meta = MetaStore::initialize(&manifest.meta_dir, &manifest, roots.len())?;
            initialized = true;
            meta.sync()?;
            drop(meta);
            for directory in ["tails", "stage"] {
                fs::create_dir_all(manifest.meta_dir.join(directory))?;
            }
            for (idx, root) in roots.iter().enumerate() {
                let mut member = manifest.clone();
                member.member_id = idx as u32;
                written = idx + 1;
                write_manifest(root, &member)?;
            }
            Ok(())
        })();
        if let Err(err) = result {
            for root in &roots[..written] {
                let path = root.join(MANIFEST_NAME);
                if fs::File::open(&path).ok().and_then(|file| read_manifest(file).ok())
                    .is_some_and(|member| member.pool_id == manifest.pool_id)
                {
                    let _ = remove_if_present(&path);
                }
                let _ = remove_if_present(&root.join(MANIFEST_TEMP));
            }
            if initialized {
                for name in META_ARTIFACTS {
                    let _ = remove_if_present(&manifest.meta_dir.join(name));
                }
            }
            return Err(err);
        }
        Ok(manifest)
    }

    pub fn inspect(member_roots: &[PathBuf]) -> Result<PoolInfo> {
        Self::inspect_with_meta(member_roots, None)
    }

    pub fn inspect_with_meta(
        member_roots: &[PathBuf],
        meta_dir_override: Option<&Path>,
    ) -> Result<PoolInfo> {
        let (manifests, roots) = load_members(member_roots, false)?;
        let manifest = manifests[0].0.clone();
        let meta_dir = resolve_meta_dir(meta_dir_override.unwrap_or(&manifest.meta_dir), &roots)?;
        let (pool_id, records) = MetaStore::inspect_members(&meta_dir)?;
        if pool_id != manifest.pool_id {
            return Err(PoolError::MemberMismatch(
                "metadata belongs to another pool".into(),
            ));
        }
        let members = bind_members(manifests, &records)?;
        let stats =
            MetaStore::inspect_stats(&meta_dir, &manifest.pool_id, manifest.stripe_size as u64)?;
        let pending_dirty_stripes = stats.pending_dirty_stripes;
        let mut ssd_meta_bytes = 0;
        for name in [DB_NAME, "meta.db-wal", "meta.db-shm"] {
            match fs::metadata(meta_dir.join(name)) {
                Ok(info) => ssd_meta_bytes += info.len(),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        let mut ssd_tail_bytes = 0;
        for (_, path) in tail::files(&meta_dir, "tails", "tail")? {
            match fs::metadata(path) {
                Ok(info) => ssd_tail_bytes += info.len(),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        let VolumeSpace {
            members,
            effective_total_bytes,
            effective_free_bytes,
            physical_usable_total_bytes,
            physical_usable_free_bytes,
            reserved_total_bytes,
        } = space(
            &members,
            manifest.reserve_percent,
            manifest.raid_mode,
            manifest.stripe_size as u64,
        )?;
        Ok(PoolInfo {
            ssd_stage_bytes: pending_dirty_stripes * manifest.stripe_size as u64,
            manifest,
            members,
            effective_total_bytes,
            effective_free_bytes,
            physical_usable_total_bytes,
            physical_usable_free_bytes,
            meta_dir,
            pending_dirty_stripes,
            ssd_meta_bytes,
            ssd_tail_bytes,
            logical_usb_bytes: stats.logical_usb_bytes,
            physical_usb_bytes: stats.physical_usb_bytes,
            zero_stripes_skipped: stats.zero_stripes_skipped,
            incompressible_files_skipped: stats.incompressible_files_skipped,
            hot_files_count: stats.hot_files_count,
            hot_tier_bytes: stats.hot_tier_bytes,
            reserved_usb_bytes: reserved_total_bytes,
        })
    }

    pub fn open(member_roots: &[PathBuf]) -> Result<Self> {
        Self::open_with_options(member_roots, PoolOpenOptions::default())
    }

    pub fn open_with_options(member_roots: &[PathBuf], opts: PoolOpenOptions) -> Result<Self> {
        Self::open_with_retry_delays(member_roots, opts, crate::config::default_retry_delays())
    }

    /// Open with a custom disconnect retry schedule. An empty list disables retries.
    pub fn open_with_retry_delays(
        member_roots: &[PathBuf],
        opts: PoolOpenOptions,
        retry_delays: Vec<Duration>,
    ) -> Result<Self> {
        Self::open_inner(member_roots, opts, retry_delays, false)
    }

    /// Open surviving members for read-only rescue when active members are missing.
    pub fn open_degraded(member_roots: &[PathBuf], opts: PoolOpenOptions) -> Result<Self> {
        Self::open_inner(member_roots, opts, crate::config::default_retry_delays(), true)
    }

    fn open_inner(
        member_roots: &[PathBuf],
        opts: PoolOpenOptions,
        retry_delays: Vec<Duration>,
        allow_missing: bool,
    ) -> Result<Self> {
        let LockedPool {
            manifest,
            meta_dir,
            members,
            locks: member_locks,
            mut meta,
        } = lock_pool_inner(member_roots, opts.meta_dir_override.as_deref(), allow_missing)?;
        let speed_percent = opts
            .usb_speed_limit_percent_override
            .unwrap_or(manifest.usb_speed_limit_percent);
        validate_speed_limit_percent(speed_percent)?;
        let records = meta.members()?;
        let absent: BTreeSet<_> = records.iter()
            .map(|record| record.member_id)
            .filter(|id| !members.iter().any(|member| member.0 == *id))
            .collect();
        let missing_members: BTreeSet<_> = records.iter()
            .filter(|record| record.state == MemberState::Active && absent.contains(&record.member_id))
            .map(|record| record.member_id)
            .collect();
        let degraded = !missing_members.is_empty();
        if !degraded && !absent.is_empty() {
            let online: Vec<_> = members.iter().map(|member| member.0).collect();
            check_member_ids(&records, &online)?;
        }
        let mode = opts.cache_mode_override.unwrap_or(manifest.cache_mode);
        let stage_cap = opts
            .max_cache_bytes_override
            .unwrap_or(manifest.max_cache_bytes);
        let ram_cap = opts.ram_cache_bytes_override.unwrap_or(manifest.ram_cache_bytes);
        validate_ram_cache(1, manifest.stripe_size, ram_cap)?;
        validate_stage_cache(1, manifest.stripe_size, stage_cap)?;
        let active = records
            .iter()
            .filter(|record| record.state == MemberState::Active)
            .count();
        validate_geometry(active, manifest.stripe_size, manifest.raid_mode)?;
        let faulted = Arc::new(AtomicBool::new(false));
        let usb3_roots: BTreeSet<_> = opts
            .usb3_member_roots
            .iter()
            .map(|path| canonicalize(path).unwrap_or_else(|_| path.clone()))
            .collect();
        let usb3_flags = members
            .iter()
            .map(|(_, root, _)| {
                usb3_roots
                    .iter()
                    .any(|usb3_root| same_member_root(root, usb3_root))
            })
            .collect();
        let defaults = UsbSpeedLimitConfig::default();
        let speed_config = UsbSpeedLimitConfig {
            target_percent: speed_percent,
            full_speed_grace: opts
                .usb_speed_full_grace_ms_override
                .map_or(defaults.full_speed_grace, Duration::from_millis),
            ramp_down_duration: opts
                .usb_speed_ramp_ms_override
                .map_or(defaults.ramp_down_duration, Duration::from_millis),
            idle_cool_delay: opts
                .usb_speed_cool_delay_ms_override
                .map_or(defaults.idle_cool_delay, Duration::from_millis),
        };
        let backend = FsDiskBackend::with_members_and_speed_limit(
            &members,
            Arc::clone(&faulted),
            retry_delays,
            absent,
            usb3_flags,
            speed_config,
        )?;
        let size = manifest.stripe_size as u64;
        let payload_mask = manifest
            .payload_mask_key
            .as_deref()
            .map(PayloadMask::from_hex)
            .transpose()?;
        if !degraded && !meta.checkpoint_passive()? {
            // A process crash can leave readable NORMAL commits in the WAL.
            // If a reader pin prevents checkpointing them, sync the WAL before
            // recovery removes any backing they superseded.
            meta.flush_wal()?;
        }
        if manifest.raid_mode == RaidMode::Raid5 {
            recover_parity_compactions(&meta, &backend, degraded)?;
        }
        let (mut stage, rescue_undo) = if degraded {
            let undo = checked_undo(&meta, size)?.into_iter()
                .map(|(id, idx, bytes)| ((id, idx), bytes))
                .collect();
            (StageStore::read_only(meta_dir.clone(), payload_mask), undo)
        } else {
            let mut stage = StageStore::new(meta_dir.clone(), payload_mask);
            restore_undo(&mut meta, &meta_dir, &mut stage, size, payload_mask.as_ref())?;
            (stage, BTreeMap::new())
        };
        let keys = meta.dirty_keys()?;
        let mut dirty = BTreeMap::new();
        let now = Instant::now();
        for (id, stripe) in keys {
            let entry = meta.stat_id(id)?;
            if entry.kind != NodeKind::File || stripe >= entry.size / size {
                return Err(PoolError::InvalidPoolState(
                    "dirty stripe is outside its file".into(),
                ));
            }
            dirty.insert(
                (id, stripe),
                DirtyEntry {
                    dirty_since: now,
                    write_gen: 0,
                    location: DirtyLocation::Stage,
                },
            );
        }
        let registered: Vec<_> = records.iter().map(|record| record.member_id as usize).collect();
        validate_extents(&meta, manifest.stripe_size, &registered)?;
        if degraded {
            for (id, disk, ready) in meta.compactions()? {
                if ready && backend.member_ids().binary_search(&disk).is_ok() {
                    backend.use_pending_compaction(id, disk, protected_shard_end(&meta, id, disk)?)?;
                }
            }
        } else {
            recover_backing(&mut meta, &meta_dir, &mut stage, size, &backend, &dirty)?;
            meta.start_delta_journal()?;
            if stage_cap == 0 {
                let hot_ids: Vec<_> = meta.hot_entries().map(|entry| entry.id).collect();
                meta.demote(&hot_ids)?;
            }
        }
        meta.set_defer_meta_commits(!degraded && mode == CacheMode::WriteBack)?;
        let mut auto_tier = manifest.auto_tier.clone();
        auto_tier.enabled = stage_cap > 0 && opts.auto_tier_enabled_override.unwrap_or(auto_tier.enabled);
        auto_tier.cold_after_secs = opts
            .cold_after_secs_override
            .unwrap_or(auto_tier.cold_after_secs);
        let volume = space(
            &members,
            manifest.reserve_percent,
            manifest.raid_mode,
            manifest.stripe_size as u64,
        )?;
        let placement = CapacityPlacement::new(manifest.stripe_size, &active_free(&volume));
        let shared = Arc::new(Shared {
            meta_dir,
            payload_mask,
            members: members.clone(),
            placement: Mutex::new(PlacementState {
                capacity: placement,
                hub_groups: BTreeMap::new(),
                refreshed_at: Some(Instant::now()),
                pack_write_pending: false,
            }),
            mode,
            raid_mode: manifest.raid_mode,
            pack_replication: manifest.pack_replication,
            missing_members,
            ram_cap,
            stage_cap,
            grace: opts.destage_grace_ms.map_or_else(
                || Duration::from_secs(manifest.destage_grace_secs),
                Duration::from_millis,
            ),
            pack_grace: opts.destage_grace_ms.map_or_else(
                || Duration::from_secs(manifest.destage_grace_secs.max(SMALL_PACK_MIN_IDLE_SECS)),
                Duration::from_millis,
            ),
            pack_short_grace: opts.destage_grace_ms.is_some_and(|ms| ms <= 1000),
            mutations: RwLock::new(()),
            pack_loads: Arc::default(),
            #[cfg(test)]
            pack_test_hook: Mutex::new(None),
            #[cfg(test)]
            maintenance_test_hook: Mutex::new(None),
            compression: opts.compression_override.unwrap_or(manifest.compression),
            compression_level: manifest.compression_level,
            reserve_percent: manifest.reserve_percent,
            destage_bytes_per_sec: u64::from(
                opts.destage_limit_mbps_override
                    .unwrap_or(manifest.destage_limit_mbps),
            ) * 1024
                * 1024,
            cooldown: Duration::from_millis(
                opts.destage_cooldown_ms_override
                    .unwrap_or(manifest.destage_cooldown_ms),
            ),
            auto_tier,
            reserved_usb_bytes: volume.reserved_total_bytes,
            stripe_size: size,
            active_members: active,
            backend,
            faulted,
            cancel_compaction: Arc::new(AtomicBool::new(false)),
            destage_buffers: Mutex::new(Vec::new()),
            state: Mutex::new(State {
                checkpoint_at: Instant::now(),
                checkpoint_generation: meta.generation(),
                metadata_backup: MetadataBackupSchedule::default(),
                meta: Some(meta),
                dirty,
                ram_dirty: BTreeMap::new(),
                ram_clean: LruCache::unbounded(),
                ram_clean_keys: BTreeSet::new(),
                stage,
                rescue_undo,
                clean_cache: LruCache::unbounded(),
                raid5_cache: LruCache::new(NonZeroUsize::new(128).unwrap()),
                clean_keys: BTreeSet::new(),
                tail_cache: TailCache::new(),
                pack_cache: crate::pack::PackReadCache::new(ram_cap),
                open_handles: HashMap::new(),
                write_tracks: HashMap::new(),
                shadow_unpacked: BTreeSet::new(),
                tail_backoff: HashMap::new(),
                packing_files: BTreeSet::new(),
                mutating_files: BTreeSet::new(),
                pending_deletes: BTreeSet::new(),
                pending_files: BTreeMap::new(),
                pending_stripes: BTreeMap::new(),
                destaged: BTreeSet::new(),
                destaged_stage: BTreeSet::new(),
                pending_extents: BTreeMap::new(),
                pending_parity: Vec::new(),
                compact: BTreeMap::new(),
                compacting: None,
                parity_compacting: false,
                parity_reclaim_needed: false,
                compaction_failed: None,
                compression_failures: BTreeMap::new(),
                space_error: None,
                reclaim_at: None,
                commit_failed: false,
                in_flight: Vec::new(),
                write_gen: 0,
                urgent: false,
                stage_soft_bypass: false,
                stage_hard_bypass: false,
                ram_waiters: 0,
                tail_waiters: 0,
                draining: false,
                closing: false,
                stop: false,
                worker_error: None,
                reads: LruCache::new(NonZeroUsize::new(64).unwrap()),
                stats: PoolStatsSnapshot::default(),
            }),
            changed: Condvar::new(),
        });
        shared.update_stage_bypass(&mut shared.state.lock().unwrap());
        if !degraded && mode == CacheMode::WriteThrough {
            // Replay outstanding Normal data before accepting write-through mutations.
            shared.replay_write_back()?;
        }
        let worker = if degraded {
            None
        } else {
            let core = Arc::clone(&shared);
            Some(thread::Builder::new()
                .name("usbpool-destager".into())
                .spawn(move || core.destage_loop())?)
        };
        Ok(Self {
            manifest,
            members,
            shared,
            lifecycle: Mutex::new(Lifecycle {
                worker,
                member_locks,
                shutdown_error: None,
            }),
        })
    }

    pub fn manifest(&self) -> &PoolManifest {
        &self.manifest
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        self.with_meta(|meta| meta.stat_path(path))
    }

    pub fn stat_id(&self, file_id: u64) -> Result<FileEntry> {
        self.with_meta(|meta| meta.stat_id(file_id))
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<FileEntry>> {
        self.with_meta(|meta| meta.list_dir(path))
    }

    pub fn list_dir_by_id(&self, dir_id: u64) -> Result<Vec<FileEntry>> {
        self.with_meta(|meta| meta.list_dir_by_id(dir_id))
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        self.with_meta(|meta| meta.can_delete_path(path))
    }

    fn with_meta<T>(&self, op: impl FnOnce(&MetaStore) -> Result<T>) -> Result<T> {
        op(self.shared.lock_open()?.meta())
    }

    pub fn create_file(&self, path: &str, attributes: u32) -> Result<FileEntry> {
        self.create(path, attributes, NodeKind::File, false)
    }

    /// Create a file and register its writable handle before background packing can see it.
    /// Release the registration with `note_file_closed` when the handle closes.
    pub fn create_file_opened(&self, path: &str, attributes: u32) -> Result<FileEntry> {
        self.create(path, attributes, NodeKind::File, true)
    }

    pub fn create_dir(&self, path: &str, attributes: u32) -> Result<FileEntry> {
        self.create(path, attributes, NodeKind::Directory, false)
    }

    fn create(&self, path: &str, attributes: u32, kind: NodeKind, opened: bool) -> Result<FileEntry> {
        let _mutation = self.shared.mutations.read().unwrap();
        let tier = self.shared.rule_tier(path, kind, 0);
        let mut state = self.shared.lock_write()?;
        let entry = state
            .meta_mut()
            .create_with_tier(path, kind, attributes, tier)?;
        if opened {
            *state.open_handles.entry(entry.id).or_default() += 1;
        }
        self.shared.changed.notify_all();
        Ok(entry)
    }

    pub fn read_at(&self, file_id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.shared
            .observe(self.shared.read_at(file_id, offset, buf))
    }

    /// Defer background tail packing while a writable handle is open.
    pub fn note_file_opened(&self, file_id: u64) {
        if let Ok(mut state) = self.shared.lock_open() {
            *state.open_handles.entry(file_id).or_default() += 1;
        }
    }

    /// Release one writable-handle hint for this file.
    pub fn note_file_closed(&self, file_id: u64) {
        if let Ok(mut state) = self.shared.lock_open() {
            if let Some(count) = state.open_handles.get_mut(&file_id) {
                *count -= 1;
                if *count == 0 {
                    state.open_handles.remove(&file_id);
                    if state
                        .write_tracks
                        .get(&file_id)
                        .is_some_and(|track| track.unwritten.is_empty() && !track.bypass_stage)
                    {
                        state.write_tracks.remove(&file_id);
                    }
                    self.shared.changed.notify_all();
                }
            }
        }
    }

    pub fn write_at(&self, file_id: u64, offset: u64, data: &[u8]) -> Result<usize> {
        self.write_at_info(file_id, offset, data, false, false)
            .map(|(written, _)| written)
    }

    pub fn write_at_info(
        &self,
        file_id: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained_io: bool,
    ) -> Result<(usize, FileEntry)> {
        let (mut mutation, mut state) = self.shared.begin_file_mutation_one(file_id)?;
        let entry = state.meta().stat_id(file_id)?;
        require_file(&entry)?;
        let offset = if write_to_eof { entry.size } else { offset };
        let count = if constrained_io {
            entry.size.saturating_sub(offset).min(data.len() as u64) as usize
        } else {
            data.len()
        };
        if count == 0 {
            mutation.release_in_state(&mut state, false);
            return Ok((0, entry));
        }
        let end = offset.checked_add(count as u64).ok_or_else(size_error)?;
        validate_size(end)?;
        let target = entry.size.max(end);
        let entry = self.shared.observe(self.shared.grow_or_write(
            state,
            &mut mutation,
            entry,
            offset,
            &data[..count],
            target,
        ))?;
        Ok((count, entry))
    }

    pub fn set_file_size(&self, file_id: u64, new_size: u64) -> Result<FileEntry> {
        self.shared.ensure_writable()?;
        validate_size(new_size)?;
        let (mut mutation, mut state) = self.shared.begin_file_mutation_one(file_id)?;
        let entry = state.meta().stat_id(file_id)?;
        require_file(&entry)?;
        match new_size.cmp(&entry.size) {
            std::cmp::Ordering::Greater => self.shared.observe(self.shared.grow_or_write(
                state,
                &mut mutation,
                entry,
                new_size,
                &[],
                new_size,
            )),
            std::cmp::Ordering::Less => {
                drop(state);
                self.shared.flush_file_data(file_id)?;
                let entry = self.shared.observe(self.shared.shrink(entry, new_size))?;
                self.shared.flush_file_data(file_id)?;
                Ok(entry)
            }
            std::cmp::Ordering::Equal => {
                mutation.release_in_state(&mut state, false);
                Ok(entry)
            }
        }
    }

    pub fn set_file_times_and_attrs(
        &self,
        file_id: u64,
        attrs: Option<u32>,
        created_ns: Option<i64>,
        modified_ns: Option<i64>,
        accessed_ns: Option<i64>,
    ) -> Result<FileEntry> {
        let (_mutation, mut state) = self.shared.begin_locked_file_mutation(file_id)?;
        if state.pending_files.contains_key(&file_id) {
            let has_uncommitted_data = state.has_ram_dirty(file_id)
                || state.tail_cache.peek(file_id).is_some_and(|tail| tail.dirty)
                || state
                    .pending_stripes
                    .range((file_id, 0)..=(file_id, u64::MAX))
                    .next()
                    .is_some()
                || state
                    .pending_extents
                    .range((file_id, 0)..=(file_id, u64::MAX))
                    .next()
                    .is_some();
            if has_uncommitted_data {
                let mut entry = state.meta().stat_id(file_id)?;
                entry.attributes = attrs.unwrap_or(entry.attributes);
                entry.created_ns = created_ns.unwrap_or(entry.created_ns);
                entry.modified_ns = modified_ns.unwrap_or(entry.modified_ns);
                entry.accessed_ns = accessed_ns.unwrap_or(entry.accessed_ns);
                state.meta_mut().update_live(entry.clone());
                return Ok(entry);
            }
        }
        let was_deferred = state.meta().has_deferred();
        let result = state
            .meta_mut()
            .set_times_and_attrs(file_id, attrs, created_ns, modified_ns, accessed_ns);
        if !was_deferred && state.meta().has_deferred() {
            self.shared.changed.notify_all();
        }
        result
    }

    pub fn rename(&self, old_path: &str, new_path: &str, replace_if_exists: bool) -> Result<()> {
        let file_ids = |state: &State| {
            let source = state.meta().stat_path(old_path)?;
            let mut ids = vec![source.id];
            match state.meta().stat_path(new_path) {
                Ok(target) => ids.push(target.id),
                Err(PoolError::NotFound) => {}
                Err(error) => return Err(error),
            }
            if source.kind == NodeKind::Directory {
                // Descendant writes and packs can record their paths while State is unlocked.
                for &id in state.packing_files.union(&state.mutating_files) {
                    let mut node = match state.meta().entry(id) {
                        Ok(node) => node,
                        Err(PoolError::NotFound) => continue,
                        Err(error) => return Err(error),
                    };
                    while node.parent_id != node.id {
                        if node.parent_id == source.id {
                            ids.push(id);
                            break;
                        }
                        node = state.meta().entry(node.parent_id)?;
                    }
                }
            }
            Ok(ids)
        };
        loop {
            let (mutation, mut state) = self.shared.begin_file_mutation(file_ids)?;
            let source = state.meta().stat_path(old_path)?;
            if source.kind == NodeKind::File && state.pending_files.contains_key(&source.id) {
                drop(state);
                self.shared.persist_file_data(source.id, false)?;
                state = self.shared.lock_write()?;
            }
            let tier = self.shared.rule_tier(new_path, source.kind, source.size);
            let tier = if source.tier == FileTier::HotAuto && tier == FileTier::Normal {
                None
            } else {
                Some(tier)
            };
            if tier == Some(FileTier::HotRule) {
                state = self
                    .shared
                    .observe(self.shared.unpack_small_file(state, source.id))?;
                self.shared.flush_pending(&mut state, Some(source.id), true)?;
            }
            // Another caller can occupy the destination while source I/O releases State.
            if state.meta().stat_path(new_path)
                .is_ok_and(|target| !mutation.ids.contains(target.id))
            {
                continue;
            }
            let replaced = state
                .meta_mut()
                .rename_with_tier(old_path, new_path, replace_if_exists, tier)?;
            if replaced.is_some() {
                state.compression_failures.remove(&source.id);
            }
            self.shared.changed.notify_all();
            if let Some((entry, needs_cleanup)) =
                replaced.filter(|(entry, _)| entry.kind == NodeKind::File)
            {
                self.shared.finish_delete(state, entry.id, needs_cleanup)?;
            }
            return Ok(());
        }
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        let (_mutation, mut state, entry) = self.shared.begin_locked_path_mutation(path)?;
        let (entry, needs_cleanup) = state.meta_mut().delete_entry_with_cleanup(entry)?;
        if entry.kind == NodeKind::File {
            self.shared.finish_delete(state, entry.id, needs_cleanup)?;
        }
        Ok(())
    }

    pub fn flush_file(&self, file_id: u64) -> Result<()> {
        if self.is_degraded() {
            return self.with_meta(|meta| require_file(meta.entry(file_id)?));
        }
        let (_mutation, state) = self.shared.begin_file_mutation_one(file_id)?;
        require_file(state.meta().entry(file_id)?)?;
        drop(state);
        self.shared.observe(self.shared.flush_file_data(file_id))
    }

    pub fn flush_all(&self) -> Result<()> {
        if self.is_degraded() {
            return self.with_meta(|_| Ok(()));
        }
        let _mutation = self.shared.mutations.write().unwrap();
        if self.shared.stage_cap == 0 {
            self.shared.drain(false)?;
        } else {
            self.shared.spill_for_flush(None, false)?;
        }
        self.shared.sync_metadata(&mut *self.shared.lock_write()?)
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        let check_manifests = || {
            for (id, root, state) in &self.members {
                if *state != MemberState::Active {
                    continue;
                }
                let index = *id as usize;
                if !root
                    .join(MANIFEST_NAME)
                    .try_exists()
                    .map_err(|err| member_io(index, err))?
                {
                    return Err(member_io(
                        index,
                        std::io::Error::new(
                            std::io::ErrorKind::NotConnected,
                            "member manifest missing",
                        ),
                    ));
                }
            }
            Ok(())
        };
        self.shared.observe(check_manifests().and_then(|()| {
            let result = space(
                &self.members,
                self.manifest.reserve_percent,
                self.manifest.raid_mode,
                self.manifest.stripe_size as u64,
            );
            check_manifests()?;
            result
        }))
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        let state = self.shared.state.lock().unwrap();
        self.shared.stats_snapshot(&state)
    }

    /// Return the member IDs in the same order as `stats().disks`.
    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.members.iter().map(|&(id, _, _)| id)
    }

    pub fn is_degraded(&self) -> bool {
        !self.shared.missing_members.is_empty()
    }

    pub fn missing_members(&self) -> Vec<u32> {
        self.shared.missing_members.iter().copied().collect()
    }

    pub fn is_faulted(&self) -> bool {
        self.shared.faulted.load(Ordering::Acquire)
    }

    /// Drain Normal stripes and tails to USB and clear clean write-back caches.
    /// Hot files remain in the local cache.
    pub fn drain_cache(&self) -> Result<()> {
        let _mutation = self.shared.mutations.write().unwrap();
        self.shared.ensure_writable()?;
        self.shared.drain(false)?;
        let mut state = self.shared.lock_write()?;
        self.shared.sync_metadata(&mut state)
    }

    /// Move all Hot files to Normal and drain their staged stripes to the members.
    pub fn drain_all(&self) -> Result<()> {
        let _mutation = self.shared.mutations.write().unwrap();
        let mut state = self.shared.lock_write()?;
        let ids: Vec<_> = state.meta().hot_entries().map(|entry| entry.id).collect();
        state.meta_mut().demote(&ids)?;
        drop(state);
        self.shared.drain(false)?;
        let mut state = self.shared.lock_write()?;
        self.shared.sync_metadata(&mut state)
    }

    pub fn shutdown(&self) -> Result<()> {
        self.shutdown_with_mode(true)
    }

    /// Set the USB hub group for each known member ID. Missing IDs have unknown topology.
    pub fn set_member_hub_groups(&self, groups: BTreeMap<u32, u32>) {
        self.shared.placement.lock().unwrap().hub_groups = groups;
    }

    /// Set intervals for periodic full snapshots and delta journal publication.
    pub fn set_metadata_backup_intervals(&self, snapshot: Duration, delta: Duration) {
        let mut state = self.shared.state.lock().unwrap();
        let schedule = &mut state.metadata_backup;
        schedule.snapshot_interval = snapshot.max(Duration::from_millis(1));
        schedule.delta_interval = delta.max(Duration::from_millis(1));
        schedule.snapshot_tick = Instant::now();
        schedule.delta_tick = schedule.snapshot_tick;
        self.shared.changed.notify_all();
    }

    /// Close the engine and persist dirty data. Draining writes Normal data to USB.
    /// A fast shutdown stores pending writes in the metadata directory for recovery.
    pub fn shutdown_with_mode(&self, drain: bool) -> Result<()> {
        let mut lifecycle = self.lifecycle.lock().unwrap();
        if lifecycle.member_locks.is_empty() {
            return lifecycle
                .shutdown_error
                .as_ref()
                .map_or(Ok(()), |err| Err(PoolError::PoolFaulted(err.clone())));
        }
        self.shared.backend.cancel_retries();
        if self.is_degraded() {
            self.shared.state.lock().unwrap().closing = true;
            self.shared.pack_loads.wait_until_empty();
            let mut state = self.shared.state.lock().unwrap();
            let flushed = state.meta_mut().flush_deferred().map(|_| ());
            state.stage.close();
            state.meta.take();
            drop(state);
            let result = flushed.and(self.shared.backend.shutdown());
            lifecycle.member_locks.clear();
            lifecycle.shutdown_error = result.as_ref().err().map(ToString::to_string);
            return result;
        }
        {
            let mut state = self.shared.state.lock().unwrap();
            state.closing = true;
            state.stop = !drain;
            if !drain {
                self.shared.cancel_compaction.store(true, Ordering::Release);
                if let Some((_, cancel)) = &state.compacting {
                    cancel.store(true, Ordering::Release);
                }
            }
            self.shared.changed.notify_all();
        }
        // Closing wakes a foreground writer that may hold the mutation lock while waiting for space.
        let _mutation = self.shared.mutations.write().unwrap();
        let result = if drain {
            self.shared.drain(true)
        } else {
            Ok(())
        };
        {
            let mut state = self.shared.state.lock().unwrap();
            state.stop = true;
            self.shared.changed.notify_all();
        }
        let joined = lifecycle.worker.take().map_or(Ok(()), |worker| {
            worker
                .join()
                .map_err(|_| PoolError::InvalidPoolState("destager stopped unexpectedly".into()))
        });
        self.shared.pack_loads.wait_until_empty();
        let mut state = self.shared.state.lock().unwrap();
        let deleted = if !drain && joined.is_ok() && !self.is_faulted() {
            let result = (|| {
                while !state.pending_deletes.is_empty() {
                    (state, _) = self.shared.process_pending_deletes(state)?;
                }
                Ok(state)
            })();
            match result {
                Ok(guard) => {
                    state = guard;
                    Ok(())
                }
                Err(error) => {
                    state = self.shared.state.lock().unwrap();
                    Err(error)
                }
            }
        } else {
            Ok(())
        };
        let flushed = if state.commit_failed {
            Err(PoolError::PoolFaulted("SSD commit failed".into()))
        } else {
            let keys: Vec<_> = state.ram_dirty.keys().copied().collect();
            self.shared.spill_stripes(&mut state, &keys)
                .and_then(|()| self.shared.flush_pending(&mut state, None, true))
        };
        let full_backup = drain && result.is_ok() && joined.is_ok() && flushed.is_ok();
        if full_backup {
            match self.shared.cleanup_empty_packs(state) {
                Ok(locked) => state = locked,
                Err(error) => {
                    eprintln!("usbpool: pack cleanup during shutdown: {error}");
                    state = self.shared.state.lock().unwrap();
                }
            }
        }
        let reclaimed = if !drain
            && flushed.is_ok()
            && deleted.is_ok()
            && joined.is_ok()
            && self.shared.raid_mode == RaidMode::Raid5
        {
            // The destager has consumed the stop request and joined. This
            // final, explicit reclaim can run while the engine stays closed.
            state.stop = false;
            let result = match self.shared.reclaim_parity_space(state, true) {
                Ok(guard) => {
                    state = guard;
                    Ok(())
                }
                Err(err) => {
                    state = self.shared.state.lock().unwrap();
                    Err(err)
                }
            };
            state.stop = true;
            result
        } else {
            Ok(())
        };
        let cleared = self.shared.clear_clean_cache(&mut state);
        let synced = match flushed.and(deleted).and(reclaimed).and(cleared) {
            Ok(()) => self.shared.sync_metadata(&mut state),
            Err(error) => {
                // Metadata accepted before the failure can still be published.
                if let Err(flush_error) = state.meta_mut().flush_deferred() {
                    eprintln!("usbpool: deferred metadata during shutdown: {flush_error}");
                }
                Err(error)
            }
        };
        state.stats = self.shared.stats_snapshot(&state);
        state.stage.close();
        state.reads.clear();
        let last_delta_gen = state.metadata_backup.last_delta_gen;
        let mut meta = state.meta.take().expect("metadata open until shutdown");
        drop(state);
        if synced.is_ok() {
            let roots = self.shared.backup_roots();
            if full_backup {
                if let Err(error) = meta.backup_to_members(
                    &self.shared.meta_dir,
                    &roots,
                    self.shared.payload_mask.as_ref(),
                ) {
                    eprintln!("usbpool: metadata backup during shutdown: {error}");
                }
                if let Err(error) = meta.last_backup_gen().and_then(|generation| {
                    crate::meta_backup::prune_meta_delta(&self.shared.meta_dir, generation)
                }) {
                    eprintln!("usbpool: metadata delta pruning: {error}");
                }
            }
            if let Err(error) = crate::meta_backup::flush_meta_delta_to_members(
                &self.shared.meta_dir,
                &roots,
                last_delta_gen,
                self.shared.payload_mask.as_ref(),
            ) {
                eprintln!("usbpool: metadata delta during shutdown: {error}");
            }
        }
        drop(meta);
        let stopped = self.shared.backend.shutdown();
        lifecycle.member_locks.clear();
        let result = result.and(joined).and(synced).and(stopped);
        lifecycle.shutdown_error = result.as_ref().err().map(ToString::to_string);
        result
    }
}

impl Drop for PoolEngine {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn closed() -> PoolError {
    PoolError::InvalidPoolState("pool has been shut down".into())
}

fn size_error() -> PoolError {
    PoolError::InvalidConfig("file size exceeds SQLite integer range".into())
}

fn validate_size(size: u64) -> Result<()> {
    if size > i64::MAX as u64 {
        return Err(size_error());
    }
    Ok(())
}

fn default_meta_dir(pool_id: &str) -> PathBuf {
    #[cfg(windows)]
    if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|value| !value.is_empty()) {
        return PathBuf::from(local)
            .join(APP_DATA_DIR)
            .join("pools")
            .join(pool_id);
    }
    std::env::temp_dir().join(APP_DATA_DIR).join(pool_id)
}

fn same_member_root(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        fn normalized(path: &Path) -> String {
            path.to_string_lossy()
                .replace('/', "\\")
                .trim_end_matches('\\')
                .to_lowercase()
        }
        normalized(a) == normalized(b)
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

pub(crate) fn canonicalize(path: &Path) -> std::io::Result<PathBuf> {
    let result = fs::canonicalize(path);
    #[cfg(windows)]
    if result
        .as_ref()
        .is_err_and(|err| err.raw_os_error() == Some(3))
    {
        use std::ffi::OsString;
        use std::os::windows::{ffi::OsStringExt, fs::OpenOptionsExt, io::AsRawHandle};
        use windows_sys::Win32::Storage::FileSystem::{
            GetFinalPathNameByHandleW, FILE_FLAG_BACKUP_SEMANTICS, VOLUME_NAME_GUID,
        };

        let file = fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?;
        let mut buffer = vec![0u16; 260];
        loop {
            // The open handle and buffer are valid for the full call.
            let len = unsafe {
                GetFinalPathNameByHandleW(
                    file.as_raw_handle(),
                    buffer.as_mut_ptr(),
                    buffer.len() as u32,
                    VOLUME_NAME_GUID,
                )
            } as usize;
            if len == 0 {
                return Err(std::io::Error::last_os_error());
            }
            if len < buffer.len() {
                return Ok(PathBuf::from(OsString::from_wide(&buffer[..len])));
            }
            buffer.resize(len + 1, 0);
        }
    }
    result
}

pub(crate) fn resolve_meta_dir(path: &Path, roots: &[PathBuf]) -> Result<PathBuf> {
    let path = canonicalize(path)?;
    if roots.iter().any(|root| path.starts_with(root)) {
        return Err(PoolError::InvalidConfig(
            "metadata directory cannot be on a member path".into(),
        ));
    }
    Ok(path)
}

pub(crate) fn read_manifest(reader: impl std::io::Read) -> Result<PoolManifest> {
    let json: serde_json::Value = serde_json::from_reader(reader)?;
    let version = json
        .get("format_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| PoolError::InvalidConfig("manifest has no valid format version".into()))?;
    if version != u64::from(FORMAT_VERSION) {
        return Err(PoolError::InvalidConfig(format!(
            "unsupported pool format version {version}, expected {FORMAT_VERSION}"
        )));
    }
    Ok(serde_json::from_value(json)?)
}

pub(crate) fn hold_manifest(path: &Path) -> std::io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;

        // Permit inspection while excluding another writer or removal of the manifest.
        options.share_mode(FILE_SHARE_READ);
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    file.try_lock()?;
    Ok(file)
}

pub(crate) fn resolve_roots(roots: &[PathBuf], create: bool) -> Result<Vec<PathBuf>> {
    let mut resolved = Vec::with_capacity(roots.len());
    for (idx, root) in roots.iter().enumerate() {
        if create {
            fs::create_dir_all(root).map_err(|err| member_io(idx, err))?;
        }
        let root = canonicalize(root).map_err(|err| member_io(idx, err))?;
        if resolved
            .iter()
            .any(|other: &PathBuf| root.starts_with(other) || other.starts_with(&root))
        {
            return Err(PoolError::InvalidConfig(
                "member roots must be distinct and cannot be nested".into(),
            ));
        }
        resolved.push(root);
    }
    Ok(resolved)
}

pub(crate) type MemberRoot = (u32, PathBuf, MemberState);
pub(crate) type ManifestRoot = (PoolManifest, PathBuf);

fn recover_parity_compactions(
    meta: &MetaStore,
    backend: &FsDiskBackend,
    degraded: bool,
) -> Result<()> {
    for (disk, ready) in parity::pending_compactions(&meta.conn)? {
        if backend
            .member_ids()
            .binary_search(&(disk as usize))
            .is_err()
        {
            continue;
        }
        if degraded {
            if ready {
                backend.use_pending_parity_compaction(disk)?;
            }
        } else {
            if ready {
                backend.install_parity_compact(disk)?;
            } else {
                backend.discard_parity_compact(disk)?;
            }
            parity::clear_compaction(&meta.conn, disk)?;
        }
    }
    Ok(())
}

pub(crate) fn load_members(
    input: &[PathBuf],
    allow_empty: bool,
) -> Result<(Vec<ManifestRoot>, Vec<PathBuf>)> {
    load_members_inner(input, allow_empty, false)
}

pub(crate) fn load_rebuild_members(input: &[PathBuf]) -> Result<(Vec<ManifestRoot>, Vec<PathBuf>)> {
    load_members_inner(input, false, true)
}

fn load_members_inner(
    input: &[PathBuf],
    allow_empty: bool,
    partial: bool,
) -> Result<(Vec<ManifestRoot>, Vec<PathBuf>)> {
    let roots = resolve_roots(input, false)?;
    let mut manifests = Vec::with_capacity(roots.len());
    for (idx, root) in roots.iter().enumerate() {
        let bytes = fs::read(root.join(MANIFEST_NAME)).map_err(|err| member_io(idx, err))?;
        manifests.push(read_manifest(bytes.as_slice())?);
    }
    if !manifests.is_empty() || !allow_empty {
        crate::config::validate_manifest_set(&manifests, partial)?;
    }
    let mut members: Vec<_> = manifests.into_iter().zip(roots.iter().cloned()).collect();
    members.sort_unstable_by_key(|(manifest, _)| manifest.member_id);
    Ok((members, roots))
}

pub(crate) struct LockedPool {
    pub manifest: PoolManifest,
    pub meta_dir: PathBuf,
    pub members: Vec<MemberRoot>,
    pub locks: Vec<fs::File>,
    pub meta: MetaStore,
}

pub(crate) fn lock_pool(input: &[PathBuf], override_dir: Option<&Path>) -> Result<LockedPool> {
    lock_pool_inner(input, override_dir, false)
}

fn lock_pool_inner(
    input: &[PathBuf],
    override_dir: Option<&Path>,
    allow_missing: bool,
) -> Result<LockedPool> {
    let (manifests, roots) = if allow_missing {
        let mut manifests: Vec<_> = input.iter().filter_map(|path| {
            let root = canonicalize(path).ok()?;
            if !fs::symlink_metadata(root.join("data")).ok()?.is_dir() {
                return None;
            }
            let manifest = read_manifest(fs::File::open(root.join(MANIFEST_NAME)).ok()?).ok()?;
            Some((manifest, root))
        }).collect();
        manifests.sort_unstable_by_key(|(manifest, _)| manifest.member_id);
        let configs: Vec<_> = manifests.iter().map(|(manifest, _)| manifest.clone()).collect();
        crate::config::validate_manifest_set(&configs, true)?;
        let paths: Vec<_> = manifests.iter().map(|(_, root)| root.clone()).collect();
        (manifests, resolve_roots(&paths, false)?)
    } else {
        load_members(input, override_dir.is_some())?
    };
    if manifests.is_empty() {
        let (_, records) = MetaStore::inspect_members(override_dir.unwrap())?;
        check_member_ids(&records, &[])?;
        return Err(PoolError::InvalidPoolState("pool has no members".into()));
    }
    let manifest = manifests[0].0.clone();
    let meta_dir = resolve_meta_dir(override_dir.unwrap_or(&manifest.meta_dir), &roots)?;
    let mut locks = Vec::with_capacity(roots.len());
    for (expected, root) in &manifests {
        let id = expected.member_id as usize;
        let file = hold_manifest(&root.join(MANIFEST_NAME)).map_err(|err| member_io(id, err))?;
        if read_manifest(&file)? != *expected {
            return Err(PoolError::MemberMismatch(
                "member changed during open".into(),
            ));
        }
        let data = fs::symlink_metadata(root.join("data")).map_err(|err| member_io(id, err))?;
        if !data.is_dir() {
            return Err(PoolError::InvalidPoolState(format!(
                "member {id} data path is not a directory"
            )));
        }
        locks.push(file);
    }
    let meta = MetaStore::open(&meta_dir, &manifest.pool_id)?;
    meta.check_settings(&manifest, &meta_dir)?;
    let records = meta.members()?;
    let members = if allow_missing {
        let mut members = Vec::with_capacity(manifests.len());
        for (manifest, root) in manifests {
            let id = manifest.member_id;
            let record = records.iter().find(|record| record.member_id == id)
                .ok_or_else(|| PoolError::MemberMismatch(format!("unknown member ID {id}")))?;
            members.push((id, root, record.state));
        }
        members
    } else {
        bind_members(manifests, &records)?
    };
    if !allow_missing && !members
        .iter()
        .any(|(_, _, state)| *state == MemberState::Active)
    {
        return Err(PoolError::InvalidPoolState(
            "pool has no active members".into(),
        ));
    }
    protect_directory(&meta_dir);
    if members.len() == records.len() {
        for (_, root, _) in &members {
            protect_directory(root);
        }
    }
    Ok(LockedPool {
        manifest,
        meta_dir,
        members,
        locks,
        meta,
    })
}

fn bind_members(manifests: Vec<ManifestRoot>, records: &[MemberRecord]) -> Result<Vec<MemberRoot>> {
    let provided: Vec<_> = manifests.iter().map(|(m, _)| m.member_id).collect();
    check_member_ids(records, &provided)?;
    Ok(manifests
        .into_iter()
        .zip(records)
        .map(|((m, root), record)| (m.member_id, root, record.state))
        .collect())
}

pub(crate) fn check_member_ids(records: &[MemberRecord], provided: &[u32]) -> Result<()> {
    let expected: BTreeSet<_> = records.iter().map(|m| m.member_id).collect();
    let provided: BTreeSet<_> = provided.iter().copied().collect();
    let missing: Vec<_> = expected.difference(&provided).copied().collect();
    let unknown: Vec<_> = provided.difference(&expected).copied().collect();
    if !missing.is_empty() || !unknown.is_empty() {
        return Err(PoolError::MemberMismatch(format!(
            "missing member IDs {missing:?}, unknown member IDs {unknown:?}"
        )));
    }
    Ok(())
}

pub(crate) fn write_manifest(root: &Path, manifest: &PoolManifest) -> Result<()> {
    let id = manifest.member_id as usize;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join(MANIFEST_TEMP))
        .map_err(|err| member_io(id, err))?;
    serde_json::to_writer_pretty(&mut file, manifest)?;
    file.sync_all().map_err(|err| member_io(id, err))?;
    drop(file);
    rename_durable(&root.join(MANIFEST_TEMP), &root.join(MANIFEST_NAME), false)
        .map_err(|err| member_io(id, err))?;
    #[cfg(unix)]
    fs::File::open(root)?.sync_all()?;
    Ok(())
}

const META_ARTIFACTS: &[&str] = &[
    DB_NAME,
    "meta.db-wal",
    "meta.db-shm",
    "meta.db.tmp",
    "meta.db-journal",
];

pub(crate) fn preflight_init(root: &Path, force: bool) -> Result<()> {
    let manifest = root.join(MANIFEST_NAME);
    let has_confirmed_manifest = match fs::symlink_metadata(&manifest) {
        Ok(info) => {
            if !info.is_file() {
                return Err(invalid_init_manifest(&manifest, "expected a regular file"));
            }
            let lock = hold_manifest(&manifest)?;
            read_manifest(&lock).map_err(|err| invalid_init_manifest(&manifest, err))?;
            if !force {
                return Err(PoolError::AlreadyExists);
            }
            true
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(err.into()),
    };
    for name in [MANIFEST_TEMP]
        .into_iter()
        .chain(META_ARTIFACTS.iter().copied())
    {
        let path = root.join(name);
        match fs::symlink_metadata(&path) {
            Ok(info) if !info.is_file() => {
                return Err(PoolError::InvalidPoolState(format!(
                    "unexpected pool artifact {}",
                    path.display()
                )));
            }
            Ok(_) if !force => return Err(PoolError::AlreadyExists),
            Ok(_) if !has_confirmed_manifest => {
                return Err(PoolError::InvalidPoolState(format!(
                    "refusing to overwrite unowned pool artifact without {MANIFEST_NAME}: {}",
                    path.display()
                )));
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    for directory in ["data", "packs", "meta_backups"] {
        let path = root.join(directory);
        match fs::symlink_metadata(&path) {
            Ok(info) if !info.is_dir() => {
                return Err(PoolError::InvalidPoolState(format!(
                    "invalid member {directory} directory: {}",
                    path.display()
                )))
            }
            Ok(_) if fs::read_dir(&path)?.next().transpose()?.is_some() => {
                if !force {
                    return Err(PoolError::AlreadyExists);
                }
                if !has_confirmed_manifest {
                    return Err(PoolError::InvalidPoolState(format!(
                        "conflicting non-empty directory without {MANIFEST_NAME}: {}",
                        path.display()
                    )));
                }
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

fn invalid_init_manifest(path: &Path, error: impl std::fmt::Display) -> PoolError {
    PoolError::InvalidPoolState(format!(
        "invalid pool manifest at {}: {error}",
        path.display()
    ))
}

pub(crate) fn prepare_root(root: &Path, force: bool) -> std::io::Result<()> {
    let data = root.join("data");
    let manifest = root.join(MANIFEST_NAME);
    if force && manifest.try_exists()? {
        // Recheck ownership and hold the lock through cleanup. Windows requires
        // releasing the lock before removing the manifest itself.
        if !fs::symlink_metadata(&manifest)?.is_file() {
            return Err(std::io::Error::other(invalid_init_manifest(
                &manifest,
                "expected a regular file",
            )));
        }
        let lock = hold_manifest(&manifest)?;
        read_manifest(&lock)
            .map_err(|err| std::io::Error::other(invalid_init_manifest(&manifest, err)))?;
        for name in [MANIFEST_TEMP]
            .into_iter()
            .chain(META_ARTIFACTS.iter().copied())
        {
            remove_if_present(&root.join(name))?;
        }
        for directory in ["data", "packs", "meta_backups"] {
            match fs::remove_dir_all(root.join(directory)) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        drop(lock);
        remove_if_present(&manifest)?;
    }
    protect_directory(root);
    fs::create_dir_all(data)
}

#[cfg(windows)]
fn protect_directory(path: &Path) {
    use std::{
        ffi::c_void,
        os::windows::ffi::OsStrExt,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::{
        Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE},
        Storage::FileSystem::{
            GetFileAttributesW, SetFileAttributesW, FILE_ATTRIBUTE_COMPRESSED,
            FILE_ATTRIBUTE_HIDDEN, FILE_ATTRIBUTE_NOT_CONTENT_INDEXED,
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            FILE_READ_DATA, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_DATA,
            INVALID_FILE_ATTRIBUTES, OPEN_EXISTING,
        },
        System::{IO::DeviceIoControl, Ioctl::FSCTL_SET_COMPRESSION},
    };

    // windows-sys gates CreateFileW on Win32_Security. This call uses null security attributes.
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateFileW(
            path: *const u16,
            access: u32,
            share_mode: u32,
            security_attributes: *const c_void,
            disposition: u32,
            flags: u32,
            template: HANDLE,
        ) -> HANDLE;
    }

    const COMPRESSION_FORMAT_NONE: u16 = 0;

    let mut flags = FILE_ATTRIBUTE_NOT_CONTENT_INDEXED;
    if path
        .file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case(".usbpool"))
    {
        flags |= FILE_ATTRIBUTE_HIDDEN;
    }
    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    // The path is NUL-terminated and remains valid for the Windows calls.
    unsafe {
        let current = GetFileAttributesW(path.as_ptr());
        if current == INVALID_FILE_ATTRIBUTES {
            return;
        }
        if current & flags != flags {
            SetFileAttributesW(path.as_ptr(), current | flags);
        }
        if current & FILE_ATTRIBUTE_REPARSE_POINT == 0 && current & FILE_ATTRIBUTE_COMPRESSED != 0 {
            let handle = CreateFileW(
                path.as_ptr(),
                FILE_READ_DATA | FILE_WRITE_DATA,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            );
            if handle != INVALID_HANDLE_VALUE {
                let mut bytes_returned = 0;
                DeviceIoControl(
                    handle,
                    FSCTL_SET_COMPRESSION,
                    (&COMPRESSION_FORMAT_NONE as *const u16).cast(),
                    size_of::<u16>() as u32,
                    null_mut(),
                    0,
                    &mut bytes_returned,
                    null_mut(),
                );
                CloseHandle(handle);
            }
        }
    }
}

#[cfg(not(windows))]
fn protect_directory(_: &Path) {}

#[cfg(all(test, windows))]
mod ntfs_protect_directory_tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::windows::{
        ffi::{OsStrExt, OsStringExt},
        fs::OpenOptionsExt,
        io::AsRawHandle,
    };
    use windows_sys::Win32::{
        Storage::FileSystem::{
            GetFileAttributesW, GetVolumeInformationW, GetVolumePathNameW,
            FILE_ATTRIBUTE_COMPRESSED, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            FILE_READ_DATA, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_DATA,
            INVALID_FILE_ATTRIBUTES,
        },
        System::{IO::DeviceIoControl, Ioctl::FSCTL_SET_COMPRESSION},
    };

    fn path_wide(path: &Path) -> Vec<u16> {
        path.as_os_str().encode_wide().chain([0]).collect()
    }

    fn is_ntfs_volume(path: &Path) -> bool {
        let path = path_wide(path);
        let mut volume_root = [0u16; 32768];
        let found = unsafe {
            GetVolumePathNameW(path.as_ptr(), volume_root.as_mut_ptr(), volume_root.len() as u32)
        };
        assert_ne!(
            found,
            0,
            "resolve temp volume root: {}",
            std::io::Error::last_os_error()
        );

        let mut filesystem = [0u16; 64];
        let found = unsafe {
            GetVolumeInformationW(
                volume_root.as_ptr(),
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                filesystem.as_mut_ptr(),
                filesystem.len() as u32,
            )
        };
        assert_ne!(
            found,
            0,
            "read temp volume filesystem: {}",
            std::io::Error::last_os_error()
        );
        let filesystem_len = filesystem
            .iter()
            .position(|&unit| unit == 0)
            .unwrap_or(filesystem.len());
        OsString::from_wide(&filesystem[..filesystem_len])
            .to_string_lossy()
            .eq_ignore_ascii_case("NTFS")
    }

    fn set_compressed(path: &Path) {
        const COMPRESSION_FORMAT_DEFAULT: u16 = 1;
        let name = path_wide(path);
        let file = std::fs::OpenOptions::new()
            .access_mode(FILE_READ_DATA | FILE_WRITE_DATA)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
        let mut bytes_returned = 0;
        let result = unsafe {
            DeviceIoControl(
                file.as_raw_handle(),
                FSCTL_SET_COMPRESSION,
                (&COMPRESSION_FORMAT_DEFAULT as *const u16).cast(),
                std::mem::size_of::<u16>() as u32,
                std::ptr::null_mut(),
                0,
                &mut bytes_returned,
                std::ptr::null_mut(),
            )
        };
        assert_ne!(result, 0, "compress {}: {}", path.display(), std::io::Error::last_os_error());
        let flags = unsafe { GetFileAttributesW(name.as_ptr()) };
        assert_ne!(flags, INVALID_FILE_ATTRIBUTES, "stat {}", path.display());
        assert_ne!(
            flags & FILE_ATTRIBUTE_COMPRESSED,
            0,
            "NTFS did not mark {} compressed",
            path.display()
        );
    }

    #[test]
    fn protect_directory_clears_ntfs_compression() {
        let temp = tempfile::tempdir().unwrap();
        if !is_ntfs_volume(temp.path()) {
            eprintln!("skipping NTFS protect_directory test because the temp volume is not NTFS");
            return;
        }

        let protected = temp.path().join(".usbpool");
        std::fs::create_dir(&protected).unwrap();
        set_compressed(&protected);
        protect_directory(&protected);

        let flags = unsafe { GetFileAttributesW(path_wide(&protected).as_ptr()) };
        assert_ne!(flags, INVALID_FILE_ATTRIBUTES, "stat {}", protected.display());
        assert_eq!(flags & FILE_ATTRIBUTE_COMPRESSED, 0);
    }
}

pub(crate) fn space(
    roots: &[MemberRoot],
    reserve_percent: u8,
    raid_mode: RaidMode,
    stripe_size: u64,
) -> Result<VolumeSpace> {
    let members = roots
        .iter()
        .map(|(member_id, root, state)| {
            let (total_bytes, free_bytes) =
                disk_space(root).map_err(|err| member_io(*member_id as usize, err))?;
            let reserved_bytes = reserved(total_bytes, reserve_percent);
            Ok(MemberSpace {
                member_id: *member_id,
                state: *state,
                root: root.clone(),
                total_bytes,
                free_bytes,
                reserved_bytes,
                usable_total_bytes: total_bytes.saturating_sub(reserved_bytes),
                usable_free_bytes: free_bytes.saturating_sub(reserved_bytes),
            })
        })
        .collect::<Result<_>>()?;
    Ok(volume_from_members_for_raid(members, raid_mode, stripe_size))
}

#[cfg(test)]
pub(crate) fn volume_from_members(members: Vec<MemberSpace>) -> VolumeSpace {
    volume_from_members_for_raid(members, RaidMode::Raid0, 0)
}

pub(crate) fn volume_from_members_for_raid(
    members: Vec<MemberSpace>,
    raid_mode: RaidMode,
    stripe_size: u64,
) -> VolumeSpace {
    let active = members.iter().filter(|m| m.state == MemberState::Active);
    let sum = |f: fn(&MemberSpace) -> u64| {
        active.clone()
            .map(f)
            .fold(0u64, u64::saturating_add)
    };
    let physical_usable_total_bytes = sum(|m| m.usable_total_bytes);
    let physical_usable_free_bytes = sum(|m| m.usable_free_bytes);
    let (effective_total_bytes, effective_free_bytes) = if raid_mode == RaidMode::Raid5 {
        let total: Vec<_> = active.clone().map(|m| m.usable_total_bytes).collect();
        let free: Vec<_> = active.clone().map(|m| m.usable_free_bytes).collect();
        let total = raid5_logical_capacity(&total, stripe_size);
        (total, raid5_logical_capacity(&free, stripe_size).min(total))
    } else {
        (physical_usable_total_bytes, physical_usable_free_bytes)
    };
    VolumeSpace {
        effective_total_bytes,
        effective_free_bytes,
        physical_usable_total_bytes,
        physical_usable_free_bytes,
        reserved_total_bytes: sum(|m| m.reserved_bytes),
        members,
    }
}

fn raid5_logical_capacity(capacities: &[u64], stripe_size: u64) -> u64 {
    let slot_bytes = stripe_size.saturating_add(STRIPE_HEADER_LEN as u64);
    let mut slots: Vec<_> = capacities
        .iter()
        .map(|bytes| bytes / slot_bytes)
        .filter(|&slots| slots != 0)
        .collect();
    slots.sort_unstable_by(|a, b| b.cmp(a));
    let mut data_stripes = 0u64;
    while slots.len() >= 2 {
        let min_slots = *slots.last().unwrap();
        data_stripes = data_stripes.saturating_add(min_slots.saturating_mul(slots.len() as u64 - 1));
        for remaining in &mut slots {
            *remaining -= min_slots;
        }
        slots.retain(|&remaining| remaining != 0);
    }
    data_stripes.saturating_mul(stripe_size)
}

pub(crate) fn active_free(volume: &VolumeSpace) -> Vec<(u32, u64)> {
    volume
        .members
        .iter()
        .filter(|m| m.state == MemberState::Active)
        .map(|m| (m.member_id, m.usable_free_bytes))
        .collect()
}

pub(crate) fn reserved(total: u64, percent: u8) -> u64 {
    (u128::from(total) * u128::from(percent) / 100) as u64
}

#[cfg(windows)]
pub(crate) fn disk_space(path: &Path) -> std::io::Result<(u64, u64)> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let wide: Vec<_> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let (mut total, mut free) = (0, 0);
    // The path is NUL-terminated and the output pointers are valid for this call.
    if unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &mut free, &mut total, std::ptr::null_mut()) }
        == 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok((total, free))
}

#[cfg(unix)]
pub(crate) fn disk_space(path: &Path) -> std::io::Result<(u64, u64)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let path = CString::new(path.as_os_str().as_bytes())?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // statvfs initializes the output struct on success.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let stats = unsafe { stats.assume_init() };
    let block = stats.f_frsize as u128;
    let bytes = |count: u128| (count * block).min(u64::MAX as u128) as u64;
    Ok((bytes(stats.f_blocks as u128), bytes(stats.f_bavail as u128)))
}

pub(crate) fn shard_len(root: &Path, id: u64, disk: usize) -> Result<u64> {
    match fs::metadata(shard_path(root, id)) {
        Ok(info) => Ok(info.len()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            match fs::metadata(root.join("data")) {
                Ok(_) => Ok(0),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Err(member_io(
                    disk,
                    std::io::Error::new(std::io::ErrorKind::NotConnected, err),
                )),
                Err(err) => Err(member_io(disk, err)),
            }
        }
        Err(err) => Err(member_io(disk, err)),
    }
}

impl Shared {
    fn stats_snapshot(&self, state: &State) -> PoolStatsSnapshot {
        let mut snapshot = PoolStatsSnapshot {
            disks: self.backend.stats().disks,
            ram_cache_cap_bytes: self.ram_cap,
            stage_cache_cap_bytes: self.stage_cap,
            ram_dirty_stripes: state.ram_dirty.len() as u64,
            ram_dirty_bytes: state.ram_dirty.len() as u64 * self.stripe(),
            ram_tail_bytes: state.tail_cache.dirty_bytes(),
            ram_clean_bytes: state.ram_clean.len() as u64 * self.stripe() + state.tail_cache.clean_bytes(),
            pending_stage_bytes: self.pending_stage_bytes(state),
            pending_dirty_stripes: state.dirty.len() as u64,
            reserved_usb_bytes: self.reserved_usb_bytes,
            ..state.stats.clone()
        };
        snapshot.clean_cache_bytes = self.clean_cache_bytes(state) + snapshot.ram_clean_bytes;
        if state.meta.is_none() {
            return state.stats.clone();
        }
        snapshot.clean_cache_hits += snapshot.ram_clean_hits;
        if let Some(meta) = &state.meta {
            snapshot.pending_tail_bytes = meta.unpacked_tail_bytes(self.stripe(), |id| {
                !state.tail_cache.peek(id).is_some_and(|tail| tail.dirty)
            }).unwrap_or(0);
            snapshot.pending_tail_bytes += state.tail_cache.dirty_ids()
                .filter(|id| !meta.is_hot(*id))
                .map(|id| state.tail_cache.peek(id).unwrap().data.len() as u64).sum::<u64>();
            snapshot.pending_drain_bytes = snapshot.pending_tail_bytes + self.stripe() * (
                state.dirty.keys().chain(&state.destaged).filter(|key| !meta.is_hot(key.0)).count() as u64
            );
            for (_, extent) in meta.all_extents() {
                snapshot.logical_usb_bytes += self.stripe();
                snapshot.physical_usb_bytes += extent.stored_len as u64;
                snapshot.zero_stripes_skipped += u64::from(extent.codec == StoredCodec::Zero);
            }
            if let Ok((logical, physical)) = meta.packed_usage() {
                snapshot.logical_usb_bytes += logical;
                snapshot.physical_usb_bytes += physical;
            }
            for entry in meta.hot_entries() {
                snapshot.hot_files_count += 1;
                snapshot.hot_tier_bytes += self.hot_bytes(state, entry);
            }
            snapshot.incompressible_files_skipped = meta.incompressible_count();
        }
        snapshot
    }

    fn stripe(&self) -> u64 {
        self.stripe_size
    }

    fn lock_open(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.state.lock().unwrap();
        if state.closing {
            return Err(closed());
        }
        Ok(state)
    }

    fn lock_write(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.lock_open()?;
        self.ensure_writable()?;
        self.ensure_healthy()?;
        Ok(state)
    }

    fn ensure_writable(&self) -> Result<()> {
        if !self.missing_members.is_empty() {
            return Err(PoolError::InvalidPoolState("pool is read-only in degraded mode".into()));
        }
        Ok(())
    }

    fn ensure_healthy(&self) -> Result<()> {
        if self.faulted.load(Ordering::Acquire) {
            return Err(PoolError::PoolFaulted(
                "a member is unavailable or a storage update failed".into(),
            ));
        }
        Ok(())
    }

    fn observe<T>(&self, result: Result<T>) -> Result<T> {
        if self.missing_members.is_empty() && matches!(result, Err(PoolError::MemberDisconnected { .. })) {
            let _state = self.state.lock().unwrap();
            self.backend.mark_faulted();
            self.changed.notify_all();
        }
        result
    }

    fn pending_stage_bytes(&self, state: &State) -> u64 {
        (state.dirty.len() - state.ram_dirty.len() + state.destaged_stage.len()) as u64 * self.stripe()
    }

    fn stage_soft_cap(&self) -> u64 {
        let stripe = self.stripe();
        let watermark = (u128::from(self.stage_cap) * 3 / 4) as u64;
        ((watermark / stripe).max(1) * stripe).min(self.stage_cap)
    }

    fn stage_resume_cap(&self) -> u64 {
        let stripe = self.stripe();
        (self.stage_cap / 2 / stripe) * stripe
    }

    fn small_file_reserve_limit(&self) -> u64 {
        let stripe = self.stripe();
        let cap = if self.stage_cap == 0 { self.ram_cap } else { self.stage_cap };
        stripe.saturating_mul(16).min(cap / 8).max(stripe)
    }

    fn bypass_ram_cap(&self) -> u64 {
        let stripe = self.stripe();
        if self.ram_cap / stripe >= 4 {
            let watermark = (u128::from(self.ram_cap) * 3 / 4) as u64;
            (watermark / stripe) * stripe
        } else {
            self.ram_cap
        }
    }

    fn update_stage_bypass(&self, state: &mut State) {
        if self.stage_cap == 0 {
            return;
        }
        let pending = self.pending_stage_bytes(state);
        let soft_cap = self.stage_soft_cap();
        if pending >= soft_cap {
            state.stage_soft_bypass = true;
        } else if pending <= self.stage_resume_cap() {
            state.stage_soft_bypass = false;
        }
        if pending > self.stage_cap - self.stripe() {
            state.stage_hard_bypass = true;
        } else if pending <= soft_cap {
            state.stage_hard_bypass = false;
        }
    }

    fn is_protected_for_stage_reserve(&self, state: &State, id: u64) -> bool {
        state.meta().is_hot(id)
            || state.meta().entry(id).is_ok_and(|entry| {
                entry.random_writes > 0
                    || (entry.size <= self.small_file_reserve_limit()
                        && state.write_tracks.get(&id).is_none_or(|track| !track.bypass_stage))
            })
    }

    fn can_spill_to_stage(&self, state: &State, id: u64) -> bool {
        if self.stage_cap == 0 {
            return false;
        }
        if state.meta().is_hot(id) {
            return true;
        }
        if state.stage_hard_bypass
            || state.write_tracks.get(&id).is_some_and(|track| track.bypass_stage)
            || state.meta().entry(id).is_ok_and(|entry| {
                entry.tier == FileTier::Normal && entry.size > self.stage_cap
            })
        {
            return false;
        }
        !state.stage_soft_bypass || self.is_protected_for_stage_reserve(state, id)
    }

    fn is_bypass_stream(&self, state: &State, id: u64) -> bool {
        if state.meta().is_hot(id) {
            return false;
        }
        if self.stage_cap > 0 {
            return !self.can_spill_to_stage(state, id);
        }
        let limit = self.small_file_reserve_limit();
        state.meta().entry(id).is_ok_and(|entry| {
            entry.tier == FileTier::Normal && entry.random_writes == 0
                && (entry.size > limit
                    || state.write_tracks.get(&id).is_some_and(|track| track.sequential_bytes > limit))
        })
    }

    fn bypass_ram_bytes(&self, state: &State) -> u64 {
        let mut last = None;
        let mut bypass = false;
        let count = state.ram_dirty.keys().filter(|&&(id, _)| {
            if last != Some(id) {
                last = Some(id);
                bypass = self.is_bypass_stream(state, id);
            }
            bypass
        }).count();
        count as u64 * self.stripe()
    }

    fn ram_used_bytes(&self, state: &State) -> u64 {
        (state.ram_dirty.len() + state.ram_clean.len()) as u64 * self.stripe()
            + state.tail_cache.total_bytes()
    }

    fn evict_ram_clean(&self, state: &mut State, keep_tail: Option<u64>) -> bool {
        if let Some((key, _)) = state.ram_clean.pop_lru() {
            state.ram_clean_keys.remove(&key);
            true
        } else {
            state.tail_cache.pop_lru_clean_except(keep_tail)
        }
    }

    fn begin_locked_file_mutation(
        &self,
        file_id: u64,
    ) -> Result<(RwLockReadGuard<'_, ()>, MutexGuard<'_, State>)> {
        loop {
            let mutation = self.mutations.read().unwrap();
            let state = self.lock_write()?;
            if !state.packing_files.contains(&file_id) && !state.mutating_files.contains(&file_id) {
                return Ok((mutation, state));
            }
            drop(mutation);
            #[cfg(test)]
            if state.packing_files.contains(&file_id) {
                self.pack_test_event(packs::PackTestEvent::PinWait);
            }
            let state = self.changed.wait(state).unwrap();
            if state.closing || state.stop {
                return Err(closed());
            }
            self.ensure_healthy()?;
        }
    }

    fn begin_locked_path_mutation(
        &self,
        path: &str,
    ) -> Result<(RwLockReadGuard<'_, ()>, MutexGuard<'_, State>, FileEntry)> {
        loop {
            let mutation = self.mutations.read().unwrap();
            let state = self.lock_write()?;
            let entry = state.meta().stat_path(path)?;
            if !state.packing_files.contains(&entry.id) && !state.mutating_files.contains(&entry.id)
            {
                return Ok((mutation, state, entry));
            }
            drop(mutation);
            #[cfg(test)]
            if state.packing_files.contains(&entry.id) {
                self.pack_test_event(packs::PackTestEvent::PinWait);
            }
            let state = self.changed.wait(state).unwrap();
            if state.closing || state.stop {
                return Err(closed());
            }
            self.ensure_healthy()?;
        }
    }

    fn begin_file_mutation_one(
        &self,
        file_id: u64,
    ) -> Result<(FileMutation<'_>, MutexGuard<'_, State>)> {
        loop {
            let mutation = self.mutations.read().unwrap();
            let mut state = self.lock_write()?;
            if !state.packing_files.contains(&file_id) && !state.mutating_files.contains(&file_id) {
                state.mutating_files.insert(file_id);
                return Ok((
                    FileMutation {
                        shared: self,
                        ids: MutationIds::One(file_id),
                        _mutation: mutation,
                    },
                    state,
                ));
            }
            drop(mutation);
            #[cfg(test)]
            if state.packing_files.contains(&file_id) {
                self.pack_test_event(packs::PackTestEvent::PinWait);
            }
            let state = self.changed.wait(state).unwrap();
            if state.closing || state.stop {
                return Err(closed());
            }
            self.ensure_healthy()?;
        }
    }

    fn begin_file_mutation(
        &self,
        file_ids: impl Fn(&State) -> Result<Vec<u64>>,
    ) -> Result<(FileMutation<'_>, MutexGuard<'_, State>)> {
        loop {
            let mutation = self.mutations.read().unwrap();
            let mut state = self.lock_write()?;
            let ids = file_ids(&state)?;
            if ids.iter().all(|id| {
                !state.packing_files.contains(id) && !state.mutating_files.contains(id)
            }) {
                state.mutating_files.extend(ids.iter().copied());
                return Ok((
                    FileMutation {
                        shared: self,
                        ids: MutationIds::Many(ids),
                        _mutation: mutation,
                    },
                    state,
                ));
            }
            // Keep unrelated mutations moving while this file is busy. Resolve paths
            // again after waiting because another caller may have renamed them.
            drop(mutation);
            #[cfg(test)]
            if ids.iter().any(|id| state.packing_files.contains(id)) {
                self.pack_test_event(packs::PackTestEvent::PinWait);
            }
            let state = self.changed.wait(state).unwrap();
            if state.closing || state.stop {
                return Err(closed());
            }
            self.ensure_healthy()?;
        }
    }

    fn read_tail(
        &self,
        state: &mut State,
        entry: &FileEntry,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<()> {
        let id = entry.id;
        if let Some(data) = state.rescue_undo.get(&(id, -1)).map(Vec::as_slice) {
            buf.copy_from_slice(&data[offset as usize..][..buf.len()]);
        } else if let Some(data) = state.tail_cache.get(id) {
            buf.copy_from_slice(&data.data[offset as usize..][..buf.len()]);
            state.stats.ram_clean_hits += u64::from(!data.dirty);
        } else {
            let tail_len = entry.size % self.stripe();
            if self.ram_used_bytes(state) + tail_len <= self.ram_cap {
                let mut full_tail = vec![0; tail_len as usize];
                tail::read(
                    &self.meta_dir,
                    self.payload_mask.as_ref(),
                    id,
                    0,
                    &mut full_tail,
                )?;
                buf.copy_from_slice(&full_tail[offset as usize..][..buf.len()]);
                state.tail_cache.insert_clean(id, full_tail);
            } else {
                tail::read(&self.meta_dir, self.payload_mask.as_ref(), id, offset, buf)?;
            }
        }
        state.stats.tail_bytes_read += buf.len() as u64;
        Ok(())
    }

    fn read_cached_stripe(
        &self,
        state: &mut State,
        key: StripeKey,
        within: usize,
        buf: &mut [u8],
    ) -> Result<bool> {
        if let Some(data) = state.ram_dirty.get(&key) {
            buf.copy_from_slice(&data[within..][..buf.len()]);
        } else if let Some(data) = state.ram_clean.get(&key) {
            buf.copy_from_slice(&data[within..][..buf.len()]);
            state.stats.ram_clean_hits += 1;
        } else {
            let clean = state.clean_cache.get(&key).is_some();
            if !clean && !state.is_stage_dirty(&key) {
                return Ok(false);
            }
            self.read_stage(state, key.0, key.1 * self.stripe() + within as u64, buf)?;
            state.stats.clean_cache_hits += u64::from(clean);
        }
        Ok(true)
    }

    fn read_stage(&self, state: &mut State, id: u64, offset: u64, buf: &mut [u8]) -> Result<()> {
        let stripe = self.stripe();
        let key = (id, offset / stripe);
        debug_assert!(state.is_stage_dirty(&key) || state.clean_cache.contains(&key));
        debug_assert!(buf.len() as u64 <= stripe - offset % stripe);
        let pending = state.pending_stripes.get(&key).and_then(Option::as_ref);
        if let Some(data) = pending.or_else(|| state.rescue_undo.get(&(id, key.1 as i64))) {
            buf.copy_from_slice(&data[(offset % stripe) as usize..][..buf.len()]);
        } else {
            state.stage.read(id, offset, buf)?;
        }
        state.stats.stage_bytes_read += buf.len() as u64;
        Ok(())
    }

    fn read_at(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.read_at_inner(id, offset, buf, true)
    }

    fn read_at_inner(
        &self,
        id: u64,
        offset: u64,
        buf: &mut [u8],
        check_loss: bool,
    ) -> Result<usize> {
        let (ahead, pending, raid_reads, packed_tail, len) = {
            let mut state = self.lock_open()?;
            let entry = state.meta().stat_id(id)?;
            require_file(&entry)?;
            let len = entry.size.saturating_sub(offset).min(buf.len() as u64) as usize;
            if len == 0 {
                return Ok(0);
            }
            let end = offset + len as u64;
            let stripe = self.stripe();
            let full_end = entry.size / stripe * stripe;
            if check_loss
                && state.meta().lost_ranges(id).iter().any(|&(start, size)| {
                    let overlap_start = start.max(offset);
                    let overlap_end = (start + size).min(end);
                    let full_overlap_end = overlap_end.min(full_end);
                    let full_lost = overlap_start < full_overlap_end
                        && (overlap_start / stripe..=(full_overlap_end - 1) / stripe).any(|idx| {
                            let key = (id, idx);
                            !state.ram_dirty.contains_key(&key)
                                && !state.pending_stripes.contains_key(&key)
                                && !state.pending_extents.contains_key(&key)
                        });
                    let tail_lost = overlap_start.max(full_end) < overlap_end
                        && !state.tail_cache.peek(id).is_some_and(|tail| tail.dirty);
                    full_lost || tail_lost
                })
            {
                return Err(PoolError::InvalidPoolState(format!(
                    "file {id} has unrecovered lost data in range {offset}..{end}"
                )));
            }
            let full_len = full_end.saturating_sub(offset).min(len as u64) as usize;
            let previous = state.reads.pop(&id);
            let sequential = previous.as_ref().is_some_and(|read| read.end == offset);
            let ahead = previous
                .and_then(|read| read.ahead)
                .filter(|ahead| (ahead.offset..ahead.offset + ahead.len as u64).contains(&offset));
            let cached = ahead.as_ref().map_or(0, |ahead| {
                full_len.min(ahead.len - (offset - ahead.offset) as usize)
            });
            let mut clean = ReadPlan::default();
            let mut raid_reads = Vec::new();
            let mut copied = cached;
            while copied < full_len {
                let position = offset + copied as u64;
                let count = (full_len - copied).min((stripe - position % stripe) as usize);
                let key = (id, position / stripe);
                if self.read_cached_stripe(&mut state, key, (position % stripe) as usize,
                    &mut buf[copied..copied + count])? {
                    copied += count;
                    continue;
                }
                if self.raid_mode == RaidMode::Raid5 {
                    if let Some(read) = self.queue_raid_stripe(
                        &mut state, key, (position % stripe) as usize, copied,
                        &mut buf[copied..copied + count],
                    )? {
                        raid_reads.push(read);
                    }
                } else {
                    buf[copied..copied + count].fill(0);
                    clean.push(
                        position / stripe,
                        state.extent(id, position / stripe),
                        (position % stripe) as usize,
                        copied,
                        count,
                    );
                }
                copied += count;
            }
            let mut packed_tail = None;
            if full_len < len {
                let tail_offset = offset + full_len as u64 - full_end;
                let packed = if state.tail_cache.peek(id).is_none() && !state.shadow_unpacked.contains(&id) {
                    state.meta().get_small_pack_entry(id)?.filter(|entry| entry.file_offset == full_end)
                } else {
                    None
                };
                if let Some(entry) = packed {
                    packed_tail = Some((entry, tail_offset, full_len));
                } else {
                    self.read_tail(&mut state, &entry, tail_offset, &mut buf[full_len..len])?;
                }
            }
            let pending = if clean.ops.is_empty() {
                None
            } else {
                if state.compaction_failed == Some(id) {
                    return Err(PoolError::InvalidPoolState(
                        "USB shard replacement needs recovery".into(),
                    ));
                }
                Some(clean.dispatch(self, id)?)
            };
            let end = offset + len as u64;
            let mut next = ahead
                .clone()
                .filter(|ahead| end < ahead.offset + ahead.len as u64);
            if sequential
                && self.missing_members.is_empty()
                && self.raid_mode != RaidMode::Raid5
                && ahead.is_none()
                && end < full_end
                && !self.faulted.load(Ordering::Acquire)
            {
                let row = stripe * self.active_members as u64;
                let limit = (end + row).min(full_end);
                let range = (id, end / stripe)..=(id, (limit - 1) / stripe);
                let first_staged = state
                    .dirty
                    .range(range.clone())
                    .next()
                    .map(|(key, _)| key)
                    .into_iter()
                    .chain(state.clean_keys.range(range.clone()).next())
                    .chain(state.ram_clean_keys.range(range).next())
                    .min();
                let limit = first_staged.map_or(limit, |&(_, idx)| limit.min(idx * stripe));
                if end < limit {
                    let len = (limit - end) as usize;
                    let mut ops = ReadPlan::default();
                    let mut position = end;
                    while position < limit {
                        let within = position % stripe;
                        let count = (stripe - within).min(limit - position);
                        ops.push(
                            position / stripe,
                            state.extent(id, position / stripe),
                            within as usize,
                            (position - end) as usize,
                            count as usize,
                        );
                        position += count;
                    }
                    next = Some(ReadAhead {
                        offset: end,
                        len,
                        data: Arc::new(Mutex::new(ReadAheadData::Pending(ops.dispatch(self, id)?))),
                    });
                }
            }
            state.reads.put(id, SequentialRead { end, ahead: next });
            let packed_tail = if let Some((entry, offset, start)) = packed_tail {
                Some((self.prepare_pack_load(&mut state, entry.pack_id)?, entry, offset, start))
            } else {
                None
            };
            (ahead, pending, raid_reads, packed_tail, len)
        };
        self.finish_raid_reads(raid_reads, buf)?;
        if let Some((load, entry, tail_offset, full_len)) = packed_tail {
            self.read_packed(load, entry, tail_offset, &mut buf[full_len..len])?;
        }
        if let Some(ahead) = ahead {
            let mut data = ahead.data.lock().unwrap();
            if matches!(*data, ReadAheadData::Pending(_)) {
                let ReadAheadData::Pending(pending) =
                    std::mem::replace(&mut *data, ReadAheadData::Failed)
                else {
                    unreachable!();
                };
                let mut buffer = vec![0; ahead.len];
                pending.read_into(&mut buffer)?;
                *data = ReadAheadData::Ready(buffer);
            }
            let ReadAheadData::Ready(data) = &*data else {
                return Err(PoolError::InvalidPoolState("read-ahead failed".into()));
            };
            let within = (offset - ahead.offset) as usize;
            let count = len.min(ahead.len - within);
            buf[..count].copy_from_slice(&data[within..within + count]);
        }
        if let Some(pending) = pending {
            pending.read_into(buf)?;
        }
        Ok(len)
    }

    fn grow_or_write<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        mutation: &mut FileMutation<'_>,
        mut entry: FileEntry,
        offset: u64,
        data: &[u8],
        target: u64,
    ) -> Result<FileEntry> {
        let stripe = self.stripe();
        let end = offset + data.len() as u64;
        let old_full = entry.size / stripe;
        let new_full = target / stripe;
        let mut first = if new_full > old_full {
            old_full.min(offset / stripe)
        } else {
            offset / stripe
        };
        let last = new_full.min(end.div_ceil(stripe));
        let id = entry.id;
        let zero_preallocation = data.is_empty()
            && entry.size == 0
            && self.mode == CacheMode::WriteBack
            && self.tier_after_write(&entry, false, target) == FileTier::Normal;
        let mut write_time = None;
        let mut state_unlocked = false;
        let (random, staged, tail_state) = {
            let random = if data.is_empty() {
                if target > entry.size {
                    state
                        .write_tracks
                        .entry(id)
                        .or_default()
                        .add_unwritten(entry.size, target);
                }
                false
            } else {
                let track = state.write_tracks.entry(id).or_default();
                if offset > entry.size {
                    track.add_unwritten(entry.size, offset);
                }
                let overlap_end = end.min(entry.size);
                let is_overwrite = offset < overlap_end;
                let sequential = track.last_end == Some(offset);
                let fills_unwritten =
                    is_overwrite && track.is_covered_by_unwritten(offset, overlap_end);
                let random = is_overwrite && !sequential && !fills_unwritten;
                track.consume_unwritten(offset, end);
                track.last_end = Some(end);
                random
            };
            if entry.tier == FileTier::Normal {
                let track = state.write_tracks.entry(id).or_default();
                if random {
                    track.sequential_bytes = 0;
                    track.bypass_stage = false;
                } else {
                    if !data.is_empty() {
                        track.sequential_bytes = track.sequential_bytes.saturating_add(data.len() as u64);
                    }
                    if self.stage_cap > 0
                        && (target > self.stage_cap || track.sequential_bytes > self.stage_soft_cap())
                    {
                        track.bypass_stage = true;
                    }
                }
            }
            if state.write_tracks.len() > 4096 {
                let State {
                    write_tracks,
                    open_handles,
                    ..
                } = &mut *state;
                // Keep continuity for the current writer, including direct API callers.
                write_tracks.retain(|&file, track| {
                    file == id || track.bypass_stage || !track.unwritten.is_empty()
                        || open_handles.contains_key(&file)
                });
            }
            if target != entry.size || end > new_full * stripe
                || self.tier_after_write(&entry, random, target) != FileTier::Normal
            {
                if state.meta().get_small_pack_entry(id)?.is_some() {
                    state_unlocked = true;
                }
                state = self.unpack_small_file(state, id)?;
            }
            let staged = self.mode == CacheMode::WriteBack
                || (self.stage_cap > 0 && self.tier_after_write(&entry, random, target) != FileTier::Normal)
                || state.dirty.range((id, 0)..=(id, u64::MAX)).next().is_some();
            let tail_state = if first >= last {
                Some(state)
            } else {
                state_unlocked = true;
                drop(state);
                None
            };
            (random, staged, tail_state)
        };
        while first < last {
            if zero_preallocation {
                // Windows can set EOF before copying any data. Publish the same
                // zero extents that destaging would produce, with no payload I/O.
                let batch_end = last.min(first + 1024);
                let mut state = self.lock_write()?;
                state.reads.pop(&id);
                self.record_write(&mut entry, false, target, &mut write_time);
                entry.size = batch_end * stripe;
                state.update_live(&entry)?;
                let zero = StripeExtent {
                    disk_idx: self.backend.member_ids()[0],
                    disk_offset: 0,
                    stored_len: 0,
                    codec: StoredCodec::Zero,
                };
                state.pending_extents.extend((first..batch_end).map(|idx| ((id, idx), zero)));
                self.flush_pending(&mut state, Some(id), false)?;
                first = batch_end;
                continue;
            }
            let direct_stage = self.stage_cap > 0 && self.tier_after_write(&entry, random, target) != FileTier::Normal;
            let batch_width = if !staged && self.raid_mode == RaidMode::Raid5 {
                // Publish one full parity group at a time, with narrower groups
                // as members run out of space for raw stripe frames. Placement
                // can be held by another append while it waits on the members.
                let mut placement = self.placement.lock().unwrap();
                self.refresh_placement_space(&mut placement)?;
                placement
                    .capacity
                    .feedback()
                    .filter(|member| member.usable_free_bytes >= stripe + STRIPE_HEADER_LEN as u64)
                    .count()
                    .saturating_sub(1)
                    .max(1)
            } else {
                self.active_members
            };
            let mut state = self.wait_for_space((id, first), staged, direct_stage, Some(id))?;
            state.reads.pop(&id);
            let mut batch_end = last.min(first + batch_width as u64);
            if staged {
                batch_end = self.limit_staged_batch(&mut state, id, first..batch_end, direct_stage)?;
            }
            state.refresh_write_policy(&mut entry)?;
            let (mut buffer, pending) =
                self.prepare_write(&mut state, &entry, first..batch_end, offset, data)?;
            if let Some(pending) = pending {
                drop(state);
                match pending {
                    PendingWriteRead::Raid0(pending) => pending.read_into(&mut buffer.data)?,
                    PendingWriteRead::Raid5(reads) => self.finish_raid_reads(reads, &mut buffer.data)?,
                }
                for (index, &idx) in buffer.stripes.iter().enumerate() {
                    self.patch_stripe(
                        &mut buffer.data[index * stripe as usize..][..stripe as usize],
                        idx,
                        offset,
                        data,
                    );
                }
                state = self.wait_for_space((id, first), staged, direct_stage, Some(id))?;
                if staged {
                    // Other writers can use cache space during the member reads.
                    batch_end = self.limit_staged_batch(&mut state, id, first..batch_end, direct_stage)?;
                    buffer.stripes.truncate((batch_end - first) as usize);
                    buffer.data.truncate(buffer.stripes.len() * stripe as usize);
                }
                state.refresh_write_policy(&mut entry)?;
            }
            state.reads.pop(&id);
            let promoted_tail =
                !entry.size.is_multiple_of(stripe) && batch_end * stripe > entry.size;
            let was_hot = entry.tier != FileTier::Normal;
            self.record_write(&mut entry, random, target, &mut write_time);
            entry.size = entry.size.max(batch_end * stripe);
            if staged {
                self.buffer_stripes(&mut state, &entry, &buffer, direct_stage)?;
                if promoted_tail {
                    state.tail_cache.remove(id);
                }
                if state.pending_stripes.len() >= self.publish_limit() {
                    self.flush_pending(&mut state, None, false)?;
                }
            } else {
                state = self.write_through(state, &mut entry, &buffer, promoted_tail)?;
            }
            if was_hot || entry.tier != FileTier::Normal || !state.compact.is_empty() {
                self.changed.notify_all();
            }
            first = batch_end;
        }
        let full_end = new_full * stripe;
        if target > full_end && (target != entry.size || (end > full_end && !data.is_empty())) {
            let mut state = match tail_state {
                Some(state) => state,
                None => self.lock_write()?,
            };
            state.refresh_write_policy(&mut entry)?;
            state.reads.pop(&id);
            let new_len = target - full_end;
            let previous = state.tail_cache.peek(id).map_or(0, |entry| entry.data.capacity() as u64);
            state = self.make_ram_space(state, new_len.saturating_sub(previous), Some(id), None)?;
            let overwrite_tail = offset <= full_end && end >= entry.size && !data.is_empty();
            let dirty_tail = state.tail_cache.peek(id).is_some_and(|tail| tail.dirty);
            if !overwrite_tail
                && !dirty_tail
                && state.meta().lost_ranges(id).iter().any(|&(start, len)| {
                    full_end.max(start) < entry.size.min(start + len)
                })
            {
                return Err(PoolError::InvalidPoolState(format!(
                    "partial write would retain unrecovered tail data in file {id}"
                )));
            }
            let mut tail = if overwrite_tail {
                state.tail_cache.remove(id);
                Vec::new()
            } else if let Some(entry) = state.tail_cache.remove(id) {
                entry.data
            } else {
                let mut prior = vec![0; entry.size.saturating_sub(full_end) as usize];
                if !prior.is_empty() {
                    self.read_tail(&mut state, &entry, 0, &mut prior)?;
                }
                prior
            };
            tail.resize((target - full_end) as usize, 0);
            self.patch_stripe(&mut tail, new_full, offset, data);
            self.record_write(&mut entry, random, target, &mut write_time);
            entry.size = target;
            state.update_live(&entry)?;
            state.tail_cache.insert_dirty(id, tail.into_boxed_slice().into_vec());
            mutation.release_in_state(&mut state, false);
            self.changed.notify_all();
        } else if let Some(mut state) = tail_state {
            mutation.release_in_state(&mut state, state_unlocked);
        }
        Ok(entry)
    }

    fn limit_staged_batch(
        &self,
        state: &mut State,
        id: u64,
        range: std::ops::Range<u64>,
        direct_stage: bool,
    ) -> Result<u64> {
        let stripe = self.stripe();
        let available = if direct_stage {
            let mut needed = range.clone().filter(|&idx| !state.is_staged(&(id, idx))).count() as u64;
            while self.stage_used_bytes(state).saturating_add(needed * stripe) > self.stage_cap {
                let Some((file, idx)) = self.evict_clean(state)? else { break };
                if file == id && range.contains(&idx) {
                    needed += 1;
                }
            }
            self.stage_cap.saturating_sub(self.stage_used_bytes(state))
        } else {
            let mut available = self.ram_cap.saturating_sub(self.ram_used_bytes(state));
            if self.is_bypass_stream(state, id) {
                available = available.min(self.bypass_ram_cap().saturating_sub(self.bypass_ram_bytes(state)));
            }
            available
        };
        let end = range.end;
        let mut free = available / stripe;
        for idx in range {
            let key = (id, idx);
            let occupied = if direct_stage {
                state.is_staged(&key)
            } else {
                state.ram_dirty.contains_key(&key) || state.is_stage_dirty(&key)
            };
            if !occupied {
                if free == 0 {
                    return Ok(idx);
                }
                free -= 1;
            }
        }
        Ok(end)
    }

    fn wait_for_space(
        &self,
        key: StripeKey,
        buffered: bool,
        direct_stage: bool,
        writer_file: Option<u64>,
    ) -> Result<MutexGuard<'_, State>> {
        let mut state = self.lock_write()?;
        self.commit_destaged(&mut state)?;
        if !buffered || state.is_stage_dirty(&key) {
            return Ok(state);
        }
        if !direct_stage {
            let needed = if state.ram_dirty.contains_key(&key) { 0 } else { self.stripe() };
            return self.make_ram_space(state, needed, None, writer_file);
        }
        while self.stage_used_bytes(&state) + self.stripe() > self.stage_cap {
            if self.evict_clean(&mut state)?.is_none() {
                state = self.wait_for_progress(state)?;
            }
        }
        state.urgent = false;
        Ok(state)
    }

    fn wait_for_progress<'a>(&self, mut state: MutexGuard<'a, State>) -> Result<MutexGuard<'a, State>> {
        if let Some(error) = &state.space_error {
            return Err(PoolError::OutOfSpace(error.clone()));
        }
        state.urgent = true;
        self.changed.notify_all();
        state = self.changed.wait(state).unwrap();
        if state.closing {
            return Err(closed());
        }
        self.ensure_healthy()?;
        Ok(state)
    }

    fn wait_for_ram_progress<'a>(
        &self,
        mut state: MutexGuard<'a, State>,
        is_tail: bool,
    ) -> Result<MutexGuard<'a, State>> {
        if let Some(error) = &state.space_error {
            return Err(PoolError::OutOfSpace(error.clone()));
        }
        state.ram_waiters += 1;
        state.tail_waiters += usize::from(is_tail);
        state.urgent = true;
        self.changed.notify_all();
        state = self.changed.wait(state).unwrap();
        state.ram_waiters -= 1;
        state.tail_waiters -= usize::from(is_tail);
        if state.closing {
            return Err(closed());
        }
        self.ensure_healthy()?;
        if let Some(error) = &state.space_error {
            return Err(PoolError::OutOfSpace(error.clone()));
        }
        Ok(state)
    }

    fn make_ram_space<'a>(
        &self,
        mut state: MutexGuard<'a, State>,
        needed: u64,
        keep_tail: Option<u64>,
        writer_file: Option<u64>,
    ) -> Result<MutexGuard<'a, State>> {
        loop {
            self.update_stage_bypass(&mut state);
            let bypass_writer = keep_tail.is_none()
                && writer_file.is_some_and(|id| self.is_bypass_stream(&state, id));
            let used = self.ram_used_bytes(&state);
            let over_total = used + needed > self.ram_cap;
            let over_bypass = bypass_writer && self.bypass_ram_bytes(&state) + needed > self.bypass_ram_cap();
            if !over_total && !over_bypass {
                break;
            }
            if over_total && self.evict_ram_clean(&mut state, keep_tail) {
                continue;
            }
            if over_total && self.stage_cap > 0 && !state.stage_hard_bypass {
                let mut keys: Vec<_> = state.ram_dirty.keys()
                    .filter(|key| !state.in_flight.contains(key) && self.can_spill_to_stage(&state, key.0))
                    .copied().collect();
                if !keys.is_empty() {
                    let stripe = self.stripe();
                    let missing = used + needed - self.ram_cap;
                    // Free a little headroom so sequential writes do not sync the
                    // staging file and publish SQLite metadata on every stripe.
                    let batch = (self.ram_cap / 8)
                        .min(DESTAGE_BATCH_BYTES as u64)
                        .max(missing)
                        .div_ceil(stripe)
                        .min(DESTAGE_BATCH_STRIPES as u64);
                    let pending = self.pending_stage_bytes(&state);
                    let capacity = self.stage_cap.saturating_sub(pending) / stripe;
                    let mut ordinary = self.stage_soft_cap().saturating_sub(pending) / stripe;
                    keys.sort_unstable_by_key(|key| (state.dirty[key].dirty_since, *key));
                    let mut keys: Vec<_> = keys.into_iter().filter(|key| {
                        if self.is_protected_for_stage_reserve(&state, key.0) {
                            true
                        } else if ordinary > 0 {
                            ordinary -= 1;
                            true
                        } else {
                            false
                        }
                    }).take(batch.min(capacity) as usize).collect();
                    let free = self.stage_cap.saturating_sub(self.stage_used_bytes(&state)) / stripe;
                    let evictions = (keys.len() as u64).saturating_sub(free);
                    let mut evicted = Vec::with_capacity(evictions as usize);
                    for _ in 0..evictions {
                        let (key, ()) = state.clean_cache.pop_lru().unwrap();
                        state.clean_keys.remove(&key);
                        evicted.push(key);
                    }
                    self.reclaim_stage_ranges(&mut state, &evicted)?;
                    if !keys.is_empty() {
                        keys.sort_unstable();
                        self.spill_stripes(&mut state, &keys)?;
                        self.flush_pending(&mut state, None, false)?;
                        self.update_stage_bypass(&mut state);
                        continue;
                    }
                } else if state.ram_dirty.is_empty() || keep_tail.is_some() {
                    let oldest = state.tail_cache.oldest_dirty_matching(|id| {
                        Some(id) != keep_tail && !state.mutating_files.contains(&id)
                            && !state.packing_files.contains(&id) && !state.has_ram_dirty(id)
                    });
                    if let Some(id) = oldest {
                        self.flush_pending(&mut state, Some(id), true)?;
                        continue;
                    }
                }
            }
            state = self.wait_for_ram_progress(state, keep_tail.is_some())?;
        }
        state.urgent = false;
        Ok(state)
    }

    fn spill_stripes(&self, state: &mut State, keys: &[StripeKey]) -> Result<()> {
        for &key in keys {
            let result = state.stage.write(key.0, key.1 * self.stripe(), &state.ram_dirty[&key]);
            self.commit_result(state, result.map_err(Into::into))?;
            state.ram_dirty.remove(&key);
            state.dirty.get_mut(&key).unwrap().location = DirtyLocation::Stage;
            state.pending_stripes.insert(key, None);
            state.stats.stage_bytes_written += self.stripe();
        }
        self.update_stage_bypass(state);
        self.changed.notify_all();
        Ok(())
    }

    fn prepare_write(
        &self,
        state: &mut State,
        entry: &FileEntry,
        stripes: std::ops::Range<u64>,
        offset: u64,
        data: &[u8],
    ) -> Result<(WriteBuffer, Option<PendingWriteRead>)> {
        let stripe = self.stripe();
        let mut buffer = WriteBuffer::empty();
        let mut reads = ReadPlan::default();
        let mut raid_reads = Vec::new();
        let end = offset + data.len() as u64;
        for idx in stripes {
            let pos = idx * stripe;
            let start = pos.max(offset);
            let stop = (pos + stripe).min(end);
            let full_write = start == pos && stop == pos + stripe;
            let in_existing_full = pos + stripe <= entry.size;
            let buf_offset = buffer.data.len();
            buffer.stripes.push(idx);
            buffer.data.resize(buf_offset + stripe as usize, 0);
            let chunk = &mut buffer.data[buf_offset..];
            if !full_write {
                if state
                    .meta()
                    .lost_ranges(entry.id)
                    .iter()
                    .any(|&(lost, len)| {
                        let lost_end = lost + len;
                        lost < pos + stripe
                            && pos < lost_end
                            && (start > pos.max(lost) || stop < (pos + stripe).min(lost_end))
                            && !state.ram_dirty.contains_key(&(entry.id, idx))
                            && !state.pending_stripes.contains_key(&(entry.id, idx))
                            && !state.pending_extents.contains_key(&(entry.id, idx))
                    })
                {
                    return Err(PoolError::InvalidPoolState(format!(
                        "partial write would retain unrecovered data in file {} stripe {idx}",
                        entry.id
                    )));
                }
                if self.read_cached_stripe(state, (entry.id, idx), 0, chunk)? {
                    self.patch_stripe(chunk, idx, offset, data);
                    continue;
                }
                if in_existing_full && self.raid_mode == RaidMode::Raid5 {
                    if let Some(read) = self.queue_raid_stripe(state, (entry.id, idx), 0, buf_offset, chunk)? {
                        raid_reads.push(read);
                    }
                } else if in_existing_full {
                    reads.push(
                        idx,
                        state.extent(entry.id, idx),
                        0,
                        buf_offset,
                        stripe as usize,
                    );
                } else if pos < entry.size && (start != pos || stop < entry.size) {
                    self.read_tail(
                        state,
                        entry,
                        0,
                        &mut chunk[..(entry.size - pos) as usize],
                    )?;
                }
            }
            self.patch_stripe(chunk, idx, offset, data);
        }
        let pending = if !raid_reads.is_empty() {
            Some(PendingWriteRead::Raid5(raid_reads))
        } else if !reads.ops.is_empty() {
            Some(PendingWriteRead::Raid0(reads.dispatch(self, entry.id)?))
        } else {
            None
        };
        Ok((buffer, pending))
    }

    fn rule_tier(&self, path: &str, kind: NodeKind, size: u64) -> FileTier {
        let name = path
            .trim_end_matches(['/', '\\'])
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or("");
        if kind == NodeKind::File
            && size <= self.auto_tier.max_hot_file_bytes
            && self.auto_tier.matches(name)
        {
            FileTier::HotRule
        } else {
            FileTier::Normal
        }
    }

    fn tier_after_write(&self, entry: &FileEntry, random: bool, size: u64) -> FileTier {
        if !self.auto_tier.enabled || size > self.auto_tier.max_hot_file_bytes {
            FileTier::Normal
        } else if entry.tier == FileTier::Normal
            && random
            && entry.random_writes.saturating_add(1) >= self.auto_tier.random_write_threshold
        {
            FileTier::HotAuto
        } else {
            entry.tier
        }
    }

    fn record_write(&self, entry: &mut FileEntry, random: bool, size: u64, time: &mut Option<i64>) {
        if time.is_none() {
            let tier = self.tier_after_write(entry, random, size);
            if !self.auto_tier.enabled || size > self.auto_tier.max_hot_file_bytes {
                entry.random_writes = 0;
            } else if entry.tier == FileTier::Normal && random {
                entry.random_writes = entry.random_writes.saturating_add(1);
            }
            entry.tier = tier;
        }
        let time = *time.get_or_insert_with(now_ns);
        entry.modified_ns = time;
        entry.last_write_ns = time;
    }

    fn write_through<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        entry: &mut FileEntry,
        buffer: &WriteBuffer,
        promoted_tail: bool,
    ) -> Result<MutexGuard<'a, State>> {
        let id = entry.id;
        while state.parity_compacting || self.has_active_file_io(&state, id) {
            state = self.changed.wait(state).unwrap();
            if state.closing {
                return Err(closed());
            }
            self.ensure_healthy()?;
        }
        // Keep the old index until the appended data is durable. Recovery trims
        // unpublished appends to the last committed extent.
        self.prepare_usb_write(&mut state, id)?;
        let hint = self.shard_hint(&state, entry)?;
        let first_gen = state.meta_mut().allocate_write_gens(buffer.stripes.len())?;
        let mut failures = state.compression_failures.get(&id).copied().unwrap_or(0);
        let skip = entry.incompressible || compress::compressed_extension(&entry.name);
        let keys: Vec<StripeKey> = buffer.stripes.iter().map(|&idx| (id, idx)).collect();
        state.in_flight.extend(keys.iter().copied());
        drop(state);
        let mut in_flight = InFlightGuard { shared: self, keys };

        let encoded = self.encode_destage(&buffer.data, skip, &mut failures)?;
        let stripes = buffer
            .stripes
            .iter()
            .copied()
            .zip(&encoded)
            .zip(buffer.data.chunks_exact(self.stripe() as usize))
            .map(|((idx, (codec, data)), plain)| (idx, *codec, data.as_ref(), plain));
        let appended = self.append_stripes(id, &hint, first_gen, stripes);

        let mut state = self.state.lock().unwrap();
        in_flight.clear(&mut state);
        let appended = match appended {
            Ok(batch) => batch,
            Err(error @ PoolError::OutOfSpace(_)) => {
                state.meta_mut().clear_cleanup(id)?;
                return Err(error);
            }
            Err(error) => {
                self.backend.mark_faulted();
                self.changed.notify_all();
                return Err(error);
            }
        };
        self.ensure_healthy()?;
        if self.compression != CompressionCodec::None && !skip {
            if failures >= 4 {
                entry.incompressible = true;
                state.compression_failures.remove(&id);
            } else {
                state.compression_failures.insert(id, failures);
            }
        }
        state.update_live(entry)?;
        if promoted_tail {
            state.tail_cache.remove(id);
        }
        state.pending_parity.extend(appended.parity);
        for (key, extent) in appended.extents {
            state.raid5_cache.pop(&key);
            let previous = state.extent(id, key.1);
            state.queue_overwrite(id, extent, previous);
            state.pending_extents.insert(key, extent);
        }
        self.flush_pending(&mut state, Some(id), true)?;
        for (&idx, data) in buffer
            .stripes
            .iter()
            .zip(buffer.data.chunks_exact(self.stripe() as usize))
        {
            let key = (id, idx);
            state.remove_clean(key);
            state.remove_ram_clean(key);
            if self.ram_used_bytes(&state) + self.stripe() <= self.ram_cap {
                state.ram_clean.put(key, data.to_vec());
                state.ram_clean_keys.insert(key);
            }
        }
        self.changed.notify_all();
        Ok(state)
    }

    fn root(&self, disk: usize) -> &Path {
        let index = self
            .backend
            .member_ids()
            .binary_search(&disk)
            .expect("validated member ID");
        &self.members[index].1
    }

    fn shard_len(&self, id: u64, disk: usize) -> Result<u64> {
        shard_len(self.root(disk), id, disk)
    }

    fn usable_free(&self, disk: usize) -> Result<u64> {
        let (total, free) = disk_space(self.root(disk)).map_err(|err| member_io(disk, err))?;
        Ok(free.saturating_sub(reserved(total, self.reserve_percent)))
    }

    fn refresh_placement_space(&self, placement: &mut PlacementState) -> Result<()> {
        // A pack reservation is already debited. Disk space may not yet account
        // for the in-flight bytes, so retain the current accounting until it completes.
        if !placement.pack_write_pending
            && placement
                .refreshed_at
                .is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
        {
            let volume = space(&self.members, self.reserve_percent, self.raid_mode, self.stripe())?;
            placement.capacity.refresh(&active_free(&volume));
            placement.refreshed_at = Some(Instant::now());
        }
        Ok(())
    }

    fn refresh_placement(&self, placement: &mut PlacementState) -> Result<()> {
        self.refresh_placement_space(placement)?;
        let stats = self.backend.stats();
        let feedback: Vec<_> = placement
            .capacity
            .feedback()
            .map(|mut hint| {
                if let Some(index) = self
                    .backend
                    .member_ids()
                    .iter()
                    .position(|&id| id == hint.member_id as usize)
                {
                    hint.write_latency_ewma_us = stats.disks[index].write_latency_ewma_us;
                    hint.pending_ops = stats.disks[index].pending_ops;
                }
                hint.hub_group = placement.hub_groups.get(&hint.member_id).copied();
                hint
            })
            .collect();
        placement.capacity.update_feedback(&feedback);
        Ok(())
    }

    fn shard_hint(&self, state: &State, entry: &FileEntry) -> Result<FileHint> {
        let mut path = state.meta().node_path(entry.id)?;
        if path.len() > u16::MAX as usize {
            path = format!("recovered/{:016x}.bin", entry.id);
        }
        Ok(FileHint {
            modified_ns: entry.modified_ns,
            stripe_size: u32::try_from(self.stripe()).map_err(|_| {
                PoolError::InvalidConfig("stripe size exceeds the shard frame format".into())
            })?,
            path,
        })
    }

    fn append_stripes<'a>(
        &self,
        id: u64,
        hint: &FileHint,
        first_gen: u64,
        stripes: impl IntoIterator<Item = (u64, StoredCodec, &'a [u8], &'a [u8])>,
    ) -> Result<AppendedStripes> {
        let mut placement = self.placement.lock().unwrap();
        self.refresh_placement(&mut placement)?;
        let mut next = placement.capacity.clone();
        let encoded_hint = shard_frame::encode_hint(id, hint)?;
        let mut shard_lengths = None;
        let mut per_disk = BTreeMap::<usize, (u64, Vec<u8>)>::new();
        let mut extents = Vec::new();
        let mut last_hub = None;
        let mut groups = Vec::<(Group, Vec<u8>)>::new();
        let mut excluded = Vec::new();
        let parity_width = self.active_members - 1;
        let stripe_size = self.stripe() as usize;
        for (index, (idx, codec, payload, plain)) in stripes.into_iter().enumerate() {
            if codec == StoredCodec::Zero {
                extents.push((
                    (id, idx),
                    StripeExtent {
                        disk_idx: next.place(0)? as usize,
                        disk_offset: 0,
                        stored_len: 0,
                        codec,
                    },
                ));
                continue;
            }
            if shard_lengths.is_none() {
                shard_lengths = Some(next.feedback().map(|member| {
                    let disk = member.member_id as usize;
                    Ok((disk, self.shard_len(id, disk)?))
                }).collect::<Result<BTreeMap<_, _>>>()?);
            }
            let lengths = shard_lengths.as_ref().unwrap();
            let hint_overhead = |disk: u32| {
                let disk = disk as usize;
                if lengths[&disk] == 0 && !per_disk.contains_key(&disk) {
                    encoded_hint.len() as u64
                } else {
                    0
                }
            };
            let stripe_cost = (STRIPE_HEADER_LEN + payload.len()) as u64;
            let mut start_group = |next: &mut CapacityPlacement, excluded: &mut Vec<u32>| {
                let gen = first_gen + index as u64;
                let only_data_disk = {
                    let mut fitting = next.feedback().filter(|member| {
                        member.usable_free_bytes
                            >= stripe_cost.saturating_add(hint_overhead(member.member_id))
                    });
                    fitting.next().filter(|_| fitting.next().is_none()).map(|member| member.member_id)
                };
                let parity_cost = (parity::HEADER_LEN + stripe_size) as u64;
                let disk = next.place_excluding(parity_cost, None, only_data_disk.as_slice())?;
                excluded.clear();
                excluded.push(disk);
                groups.push((
                    Group {
                        id: gen,
                        disk,
                        offset: 0,
                        size: stripe_size,
                        crc: 0,
                        stripes: Vec::new(),
                    },
                    vec![0; stripe_size],
                ));
                next.place_excluding_with_overhead(stripe_cost, last_hub, &excluded, hint_overhead)
            };
            let disk = if self.raid_mode == RaidMode::Raid5
                && (excluded.is_empty() || excluded.len() > parity_width)
            {
                start_group(&mut next, &mut excluded)?
            } else {
                match next.place_excluding_with_overhead(stripe_cost, last_hub, &excluded, hint_overhead) {
                    Err(PoolError::OutOfSpace(_)) if excluded.len() >= 2 => {
                        start_group(&mut next, &mut excluded)?
                    }
                    result => result?,
                }
            };
            last_hub = next.hub_group(disk);
            let disk_idx = disk as usize;
            let (shard_offset, destination) = match per_disk.entry(disk_idx) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let offset = lengths[&disk_idx];
                    let prefix = if offset == 0 { encoded_hint.clone() } else { Vec::new() };
                    entry.insert((offset, prefix))
                }
            };
            let frame_start = destination.len();
            let start = frame_start + STRIPE_HEADER_LEN;
            destination.resize(start, 0);
            destination.extend_from_slice(payload);
            if let Some(mask) = &self.payload_mask {
                mask.apply(DOMAIN_STRIPE, id, idx, 0, &mut destination[start..]);
            }
            let header = shard_frame::encode_stripe_header(
                id, idx, first_gen + index as u64, codec, self.payload_mask.is_some(),
                &destination[start..],
            );
            destination[frame_start..start].copy_from_slice(&header);
            let extent = ((id, idx), StripeExtent {
                disk_idx,
                disk_offset: *shard_offset + start as u64,
                stored_len: payload.len(),
                codec,
            });
            extents.push(extent);
            if let Some((group, xor)) = groups.last_mut() {
                excluded.push(disk);
                parity::xor_into(xor, plain);
                group.stripes.push(extent);
            }
        }
        let length: usize = per_disk.values().map(|(_, data)| data.len()).sum();
        let mut data = Vec::with_capacity(length);
        let mut ops = Vec::new();
        for (disk_idx, (shard_offset, bytes)) in per_disk {
            ops.push(DiskWriteOp {
                disk_idx,
                shard_offset,
                buf_offset: data.len(),
                len: bytes.len(),
            });
            data.extend_from_slice(&bytes);
        }
        if !ops.is_empty() {
            self.backend.write_owned(id, &ops, Arc::new(data))?;
            self.backend.flush_file(id)?;
        }
        let mut bytes = length as u64;
        let mut parity = Vec::with_capacity(groups.len());
        for (mut group, xor) in groups {
            let frame = group.frame(xor, self.payload_mask);
            bytes += frame.len() as u64;
            group.offset = self.backend.append_parity(group.disk, frame)?;
            parity.push(group);
        }
        placement.capacity = next;
        Ok(AppendedStripes { extents, parity, bytes })
    }

    fn patch_stripe(&self, chunk: &mut [u8], idx: u64, offset: u64, data: &[u8]) {
        let pos = idx * self.stripe();
        let start = offset.max(pos);
        let end = (offset + data.len() as u64).min(pos + chunk.len() as u64);
        if start < end {
            let count = (end - start) as usize;
            chunk[(start - pos) as usize..][..count]
                .copy_from_slice(&data[(start - offset) as usize..][..count]);
        }
    }

    fn publish_limit(&self) -> usize {
        PUBLISH_STRIPES.min((PUBLISH_BYTES / self.stripe() as usize).max(1))
    }

    fn buffer_stripes(
        &self,
        state: &mut State,
        entry: &FileEntry,
        buffer: &WriteBuffer,
        direct_stage: bool,
    ) -> Result<()> {
        let id = entry.id;
        let stripe = self.stripe();
        self.commit_destaged(state)?;
        state.update_live(entry)?;
        let now = Instant::now();
        state.write_gen += 1;
        for (&idx, data) in buffer
            .stripes
            .iter()
            .zip(buffer.data.chunks_exact(stripe as usize))
        {
            let key = (id, idx);
            let clean_stage = state.clean_cache.contains(&key);
            state.remove_clean(key);
            state.remove_ram_clean(key);
            state.raid5_cache.pop(&key);
            let location = if state.is_stage_dirty(&key) || direct_stage {
                state.ram_dirty.remove(&key);
                let published = state.is_stage_dirty(&key)
                    && !matches!(state.pending_stripes.get(&key), Some(None));
                if published {
                    state.pending_stripes.insert(key, Some(data.to_vec()));
                } else {
                    let result = state.stage.write(id, idx * stripe, data);
                    self.commit_result(state, result.map_err(Into::into))?;
                    state.pending_stripes.insert(key, None);
                }
                state.stats.stage_bytes_written += stripe;
                DirtyLocation::Stage
            } else {
                state.ram_dirty.insert(key, data.to_vec());
                DirtyLocation::Ram
            };
            state.dirty.insert(key, DirtyEntry {
                write_gen: state.write_gen,
                dirty_since: now,
                location,
            });
            if clean_stage && location == DirtyLocation::Ram {
                self.reclaim_stage_ranges(state, &[key])?;
            }
        }
        if !buffer.stripes.is_empty() {
            self.update_stage_bypass(state);
            self.changed.notify_all();
        }
        Ok(())
    }

    fn commit_result(&self, state: &mut State, result: Result<()>) -> Result<()> {
        result.inspect_err(|_| {
            state.commit_failed = true;
            self.backend.mark_faulted();
            self.changed.notify_all();
        })
    }

    fn sync_metadata(&self, state: &mut State) -> Result<()> {
        let result = state.meta_mut().sync();
        self.commit_result(state, result)?;
        state.checkpoint_at = Instant::now();
        state.checkpoint_generation = state.meta().generation();
        Ok(())
    }

    fn prepare_usb_write(&self, state: &mut State, id: u64) -> Result<()> {
        if state.meta().prepare_usb_append(id)? {
            // An unpublished append can outlive a power loss. Persist the
            // cleanup intent and file ID before any USB data can reach disk.
            let result = state.meta_mut().flush_wal();
            self.commit_result(state, result)?;
        }
        Ok(())
    }

    fn flush_pending(
        &self,
        state: &mut State,
        file: Option<u64>,
        include_tails: bool,
    ) -> Result<()> {
        let result = self.publish_pending(state, file, include_tails);
        self.commit_result(state, result)
    }

    fn publish_pending(
        &self,
        state: &mut State,
        file: Option<u64>,
        include_tails: bool,
    ) -> Result<()> {
        self.commit_destaged(state)?;
        let stripe = self.stripe();
        let ids = file.map_or((0, u64::MAX), |id| (id, id));
        let mut entries = Vec::new();
        let mut added = Vec::new();
        let mut overwritten = Vec::new();
        let mut unpacked = Vec::new();
        let mut undo = Vec::new();
        let files: BTreeSet<_> = if include_tails {
            state.pending_files.range(ids.0..=ids.1).map(|(&id, _)| id).collect()
        } else {
            // A large folder can leave thousands of dirty RAM tails. Stripe
            // publication only needs files with data ready to persist now.
            let range = (ids.0, 0)..=(ids.1, u64::MAX);
            state.pending_stripes.range(range.clone())
                .map(|(&(id, _), _)| id)
                .chain(state.pending_extents.range(range).map(|(&(id, _), _)| id))
                .collect()
        };
        for id in files {
            let Some(pending) = state.pending_files.get(&id) else {
                continue;
            };
            let mut stripes = state
                .pending_stripes
                .range((id, 0)..=(id, u64::MAX))
                .peekable();
            let has_stripes = stripes.peek().is_some();
            let durable_end = stripes.clone().last().map_or(0, |(key, _)| (key.1 + 1) * stripe);
            let mut entry = state.meta().stat_id(id)?;
            let dirty_tail = state.tail_cache.peek(id).is_some_and(|tail| tail.dirty);
            let persisted_tail = include_tails && dirty_tail && !state.has_ram_dirty(id);
            let extent_end = state.pending_extents.range((id, 0)..=(id, u64::MAX))
                .next_back().map_or(0, |(key, _)| (key.1 + 1) * stripe);
            if !has_stripes && extent_end == 0 && !persisted_tail {
                continue;
            }
            if !persisted_tail {
                entry.size = pending.saved_size.max(durable_end.max(extent_end)).min(entry.size);
            }
            let packed = state.meta().get_small_pack_entry(id)?;
            if state.shadow_unpacked.contains(&id) && (persisted_tail
                || packed.is_some_and(|entry_pack| entry.size > entry_pack.file_offset + entry_pack.len as u64))
            {
                unpacked.push(id);
            }
            if persisted_tail && packed.is_none() {
                let mut before = vec![0; (pending.saved_size % stripe) as usize];
                let old_start = pending.saved_size / stripe * stripe;
                let old_lost = state.meta().lost_ranges(id).iter().any(|&(start, len)| {
                    old_start.max(start) < pending.saved_size.min(start + len)
                });
                if !before.is_empty() && !old_lost {
                    tail::read(&self.meta_dir, self.payload_mask.as_ref(), id, 0, &mut before)?;
                    undo.push((id, -1, before));
                }
            }
            for (&key, data) in stripes {
                if data.is_some() {
                    // Pending overwrites retain the full previous stripe on SSD for undo.
                    let mut before = vec![0; stripe as usize];
                    state.stage.read(id, key.1 * stripe, &mut before)?;
                    undo.push((id, key.1 as i64, before));
                    overwritten.push(key);
                } else {
                    added.push(key);
                }
            }
            entries.push(entry);
        }
        if entries.is_empty() {
            return Ok(());
        }
        state.meta_mut().save_undo(&undo)?;
        for &(id, idx) in &overwritten {
            let data = state.pending_stripes[&(id, idx)].as_ref().unwrap();
            state.stage.write(id, idx * stripe, data)?;
        }
        let mut persisted_tails = Vec::new();
        for entry in &entries {
            let id = entry.id;
            if include_tails && !state.has_ram_dirty(id) {
                if let Some(tail) = state.tail_cache.peek(id).filter(|tail| tail.dirty) {
                    tail::replace(&self.meta_dir, self.payload_mask.as_ref(), id, &tail.data)?;
                    let len = tail.data.len() as u64;
                    persisted_tails.push((id, entry.size / stripe * stripe, len));
                    state.stats.tail_bytes_written += len;
                }
            }
            state.stage.sync(id)?;
        }
        let extents: Vec<_> = state
            .pending_extents
            .range((ids.0, 0)..=(ids.1, u64::MAX))
            .map(|(&key, &extent)| (key, extent))
            .collect();
        let mut groups = std::mem::take(&mut state.pending_parity);
        let deferred = if let Some(id) = file {
            let (publish, defer) = groups.into_iter().partition(|group| group.file_id() == id);
            groups = publish;
            defer
        } else {
            Vec::new()
        };
        state.pending_parity = deferred;
        state.meta_mut().publish_cache(&entries, &added, &[], &extents, &groups, &unpacked, &persisted_tails)?;
        for id in unpacked {
            state.shadow_unpacked.remove(&id);
        }
        let published = !extents.is_empty();
        for (key, _) in extents {
            state.pending_extents.remove(&key);
        }
        for key in added.into_iter().chain(overwritten) {
            state.pending_stripes.remove(&key);
        }
        for entry in entries {
            let id = entry.id;
            if entry.size.is_multiple_of(stripe)
                && !state.pending_files[&id].saved_size.is_multiple_of(stripe)
            {
                self.remove_tail(id)?;
            }
            if include_tails && !state.has_ram_dirty(id) {
                state.tail_cache.mark_clean(id);
            }
            self.update_saved_size(state, id, entry.size)?;
        }
        if published && self.raid_mode == RaidMode::Raid5 {
            state.parity_reclaim_needed = true;
        }
        self.changed.notify_all();
        Ok(())
    }

    fn update_saved_size(&self, state: &mut State, id: u64, size: u64) -> Result<()> {
        let live_size = state.meta().entry(id)?.size;
        if let Some(pending) = state.pending_files.get_mut(&id) {
            pending.saved_size = size;
        }
        if size == live_size
            && !state.has_ram_dirty(id)
            && !state.shadow_unpacked.contains(&id)
            && !state.tail_cache.peek(id).is_some_and(|entry| entry.dirty)
            && state.pending_stripes.range((id, 0)..=(id, u64::MAX)).next().is_none()
        {
            state.pending_files.remove(&id);
        }
        Ok(())
    }

    fn shrink(&self, mut entry: FileEntry, new_size: u64) -> Result<FileEntry> {
        let id = entry.id;
        let stripe = self.stripe();
        let full = new_size / stripe;
        let full_end = full * stripe;
        let mut new_tail = vec![0; (new_size - full_end) as usize];
        if !new_tail.is_empty() {
            // Lost backing bytes remain flagged in metadata after the shrink.
            self.read_at_inner(id, full_end, &mut new_tail, false)?;
        }
        let shrink = (full < entry.size / stripe).then_some((full, full_end));
        let mut state = self.lock_write()?;
        if self.stage_cap == 0 && !new_tail.is_empty() {
            let cached = state.tail_cache.peek(id).map_or(0, |tail| tail.data.capacity() as u64);
            state = self.make_ram_space(state, (new_tail.len() as u64).saturating_sub(cached), Some(id), None)?;
        }
        state.reads.pop(&id);
        let old_tail_len = (entry.size % stripe) as usize;
        let old_packed = state.meta().get_small_pack_entry(id)?.is_some();
        state.refresh_write_policy(&mut entry)?;
        entry.size = new_size;
        entry.modified_ns = now_ns();
        entry.last_write_ns = entry.modified_ns;
        if new_size == 0 {
            entry.incompressible = false;
            entry.random_writes = 0;
            state.compression_failures.remove(&id);
        }
        let result = (|| {
            if !new_tail.is_empty() && self.stage_cap > 0 {
                if old_tail_len != 0 && !old_packed {
                    let mut old = vec![0; old_tail_len];
                    tail::read(&self.meta_dir, self.payload_mask.as_ref(), id, 0, &mut old)?;
                    state.meta_mut().save_undo(&[(id, -1, old)])?;
                }
                tail::replace(&self.meta_dir, self.payload_mask.as_ref(), id, &new_tail)?;
                state.stats.tail_bytes_written += new_tail.len() as u64;
            }
            let mut durable = entry.clone();
            if self.stage_cap == 0 {
                durable.size = full_end;
            }
            state.meta_mut().publish_shrink(durable, shrink)
        })();
        self.commit_result(&mut state, result)?;
        if new_size == 0 {
            state.write_tracks.remove(&id);
        } else if let Some(track) = state.write_tracks.get_mut(&id) {
            track.truncate(new_size);
        }
        state.tail_cache.remove(id);
        state.tail_backoff.remove(&id);
        state.shadow_unpacked.remove(&id);
        state.pending_files.remove(&id);
        if self.stage_cap == 0 && !new_tail.is_empty() {
            state.update_live(&entry)?;
            state.tail_cache.insert_dirty(id, new_tail);
        }
        let tail_result = if new_size == full_end || self.stage_cap == 0 {
            self.remove_tail(id)
        } else {
            Ok(())
        };
        if shrink.is_some() {
            state.invalidate_raid5_range(id, full);
            state
                .dirty
                .retain(|&(file, idx), _| file != id || idx < full);
            state.remove_clean_range(id, full);
            state.remove_ram_range(id, full);
            self.update_stage_bypass(&mut state);
            let result = tail_result.and(self.trim_stage(&mut state, id));
            self.finish_shrink_cleanup(state, id, result)?;
        } else {
            self.update_stage_bypass(&mut state);
            tail_result?;
        }
        Ok(entry)
    }

    fn remove_tail(&self, id: u64) -> Result<()> {
        remove_if_present(&tail::path(&self.meta_dir, id))
            .inspect_err(|_| self.backend.mark_faulted())?;
        Ok(())
    }

    fn trim_stage(&self, state: &mut State, id: u64) -> Result<()> {
        let range = (id, 0)..=(id, u64::MAX);
        let used_end = state
            .clean_keys
            .range(range.clone())
            .next_back()
            .into_iter()
            .chain(state.destaged_stage.range(range).next_back())
            .map(|&(_, idx)| (idx + 1) * self.stripe())
            .fold(stage_end(&state.dirty, id, self.stripe()), u64::max);
        state.stage.trim(id, used_end)?;
        Ok(())
    }

    fn clean_cache_bytes(&self, state: &State) -> u64 {
        state.clean_cache.len() as u64 * self.stripe()
    }

    fn stage_used_bytes(&self, state: &State) -> u64 {
        self.pending_stage_bytes(state)
            .saturating_add(self.clean_cache_bytes(state))
    }

    fn evict_clean(&self, state: &mut State) -> Result<Option<StripeKey>> {
        let Some((key, ())) = state.clean_cache.pop_lru() else {
            return Ok(None);
        };
        state.clean_keys.remove(&key);
        self.reclaim_stage_ranges(state, &[key])?;
        Ok(Some(key))
    }

    fn clear_clean_cache(&self, state: &mut State) -> Result<()> {
        state.ram_clean.clear();
        state.ram_clean_keys.clear();
        while state.tail_cache.pop_lru_clean_except(None) {}
        let keys: Vec<_> = std::mem::take(&mut state.clean_keys).into_iter().collect();
        state.clean_cache.clear();
        self.reclaim_stage_ranges(state, &keys)
    }

    fn reclaim_stage_ranges(&self, state: &mut State, keys: &[StripeKey]) -> Result<()> {
        let stripe = self.stripe();
        let mut gaps = BTreeSet::new();
        let mut files = BTreeSet::new();
        for &(id, idx) in keys {
            files.insert(id);
            let after = (id, idx)..=(id, u64::MAX);
            let next = state
                .dirty
                .range(after.clone())
                .find(|(_, entry)| entry.location == DirtyLocation::Stage)
                .map(|(key, _)| key)
                .into_iter()
                .chain(state.clean_keys.range(after.clone()).next())
                .chain(state.destaged_stage.range(after).next())
                .min();
            if let Some(&(_, next)) = next {
                let before = (id, 0)..(id, idx);
                let start = state
                    .clean_keys
                    .range(before.clone())
                    .next_back()
                    .into_iter()
                    .chain(state.destaged_stage.range(before).next_back())
                    .map(|&(_, idx)| (idx + 1) * stripe)
                    .fold(stage_end_before(&state.dirty, id, idx, stripe), u64::max);
                // Merge adjacent gaps so NTFS can release whole allocation units.
                gaps.insert((id, start, next * stripe));
            }
        }
        for (id, start, end) in gaps {
            state.stage.punch(id, start, end);
        }
        for id in files {
            self.trim_stage(state, id)?;
        }
        Ok(())
    }

    fn finish_delete(
        &self,
        mut state: MutexGuard<'_, State>,
        id: u64,
        needs_cleanup: bool,
    ) -> Result<()> {
        let range = (id, 0)..=(id, u64::MAX);
        // Stage files are tracked by the dirty, destaged, and clean stripe indexes.
        let had_local_backing = needs_cleanup
            || state
                .dirty
                .range(range.clone())
                .any(|(_, dirty)| dirty.location == DirtyLocation::Stage)
            || state.destaged_stage.range(range.clone()).next().is_some()
            || state.clean_keys.range(range.clone()).next().is_some()
            || state.shadow_unpacked.contains(&id);
        state.reads.pop(&id);
        state.invalidate_raid5_range(id, 0);
        state.tail_cache.remove(id);
        state.remove_clean_range(id, 0);
        state.remove_ram_range(id, 0);
        state.open_handles.remove(&id);
        state.write_tracks.remove(&id);
        state.shadow_unpacked.remove(&id);
        state.tail_backoff.remove(&id);
        state.pending_files.remove(&id);
        state.pending_stripes.retain(|&(file, _), _| file != id);
        state.destaged.retain(|&(file, _)| file != id);
        state.destaged_stage.retain(|&(file, _)| file != id);
        state.pending_extents.retain(|&(file, _), _| file != id);
        state.pending_parity.retain(|group| group.file_id() != id);
        state.compact.retain(|&(file, _), _| file != id);
        state.compression_failures.remove(&id);
        while let Some((&key, _)) = state.dirty.range(range.clone()).next() {
            state.dirty.remove(&key);
        }
        self.update_stage_bypass(&mut state);
        if self.has_active_file_io(&state, id) {
            let inserted = state.mutating_files.insert(id);
            state.pending_deletes.insert(id);
            state = self.wait_for_file_io(state, id);
            let result = (|| {
                state.meta_mut().flush_wal()?;
                self.remove_tail(id)?;
                self.trim_stage(&mut state, id)?;
                self.backend.delete_shards(id)?;
                state.meta().clear_cleanup(id)
            })();
            if inserted {
                state.mutating_files.remove(&id);
            }
            if result.is_err() {
                self.backend.mark_faulted();
            } else {
                state.pending_deletes.remove(&id);
            }
            state.parity_reclaim_needed |= self.raid_mode == RaidMode::Raid5;
            self.changed.notify_all();
            return result;
        }
        if had_local_backing {
            state.pending_deletes.insert(id);
            state.parity_reclaim_needed |= self.raid_mode == RaidMode::Raid5;
            self.changed.notify_all();
        }
        Ok(())
    }

    fn has_active_file_io(&self, state: &State, id: u64) -> bool {
        state.in_flight.iter().any(|&(file, _)| file == id)
            || state.compacting.as_ref().is_some_and(|(file, _)| *file == id)
    }

    fn wait_for_file_io<'a>(
        &self,
        mut state: MutexGuard<'a, State>,
        id: u64,
    ) -> MutexGuard<'a, State> {
        self.changed.notify_all();
        // The index is committed already. No subsequent batch will select a removed stripe.
        while self.has_active_file_io(&state, id) {
            if let Some((_, cancel)) = state.compacting.as_ref().filter(|(file, _)| *file == id) {
                cancel.store(true, Ordering::Release);
            }
            state = self.changed.wait(state).unwrap();
        }
        state
    }

    fn finish_shrink_cleanup(
        &self,
        state: MutexGuard<'_, State>,
        id: u64,
        ssd: Result<()>,
    ) -> Result<()> {
        let mut state = self.wait_for_file_io(state, id);
        let usb = self.commit_destaged(&mut state)
            .and_then(|()| self.shrink_backing(state.meta(), id));
        let result = ssd
            .and(usb)
            .and_then(|()| state.meta_mut().clear_cleanup(id))
            .and_then(|()| {
                if self.raid_mode == RaidMode::Raid5 {
                    drop(self.reclaim_parity_space(state, false)?);
                }
                Ok(())
            });
        if result.is_err() {
            self.backend.mark_faulted();
        }
        self.changed.notify_all();
        result
    }

    fn process_pending_deletes<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
    ) -> Result<(MutexGuard<'a, State>, bool)> {
        let ready_ids: Vec<_> = state
            .pending_deletes
            .iter()
            .copied()
            .filter(|&id| !state.mutating_files.contains(&id) && !self.has_active_file_io(&state, id))
            .take(128)
            .collect();
        if ready_ids.is_empty() {
            return Ok((state, false));
        }
        state.meta_mut().flush_wal()?;
        for &id in &ready_ids {
            self.remove_tail(id)?;
            self.trim_stage(&mut state, id)?;
        }
        // Keep the batch in the queue until both the backing files and the
        // recovery records have been removed. Drain and scrub wait on it.
        drop(state);
        for &id in &ready_ids {
            self.backend.delete_shards(id)?;
        }
        let mut state = self.state.lock().unwrap();
        state.meta_mut().clear_cleanups(&ready_ids)?;
        for id in ready_ids {
            state.pending_deletes.remove(&id);
        }
        self.changed.notify_all();
        Ok((state, true))
    }

    pub(super) fn reclaim_parity_space<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
        force_nonempty: bool,
    ) -> Result<MutexGuard<'a, State>> {
        self.reclaim_parity_space_with(state, force_nonempty, disk_space)
    }

    fn reclaim_parity_space_with<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        force_nonempty: bool,
        measure: impl Fn(&Path) -> std::io::Result<(u64, u64)>,
    ) -> Result<MutexGuard<'a, State>> {
        // A destager can be appending frames before publishing their offsets.
        if state.parity_compacting || !state.in_flight.is_empty() || !state.pending_parity.is_empty()
            || !state.pending_deletes.is_empty()
        {
            state.parity_reclaim_needed = true;
            return Ok(state);
        }
        if state.stop || self.faulted.load(Ordering::Acquire) {
            return Ok(state);
        }
        state.parity_reclaim_needed = false;
        for &member in self.backend.member_ids() {
            if !state.pending_deletes.is_empty() {
                state.parity_reclaim_needed = true;
                break;
            }
            if !self.backend.is_writable(member) {
                continue;
            }
            let disk = member as u32;
            let live = parity::live_bytes(&state.meta().conn, disk)?;
            if live == 0 {
                state.parity_compacting = true;
                drop(state);
                let deleted = self.backend.delete_parity(disk);
                state = self.state.lock().unwrap();
                state.parity_compacting = false;
                self.changed.notify_all();
                deleted?;
                if state.stop || self.faulted.load(Ordering::Acquire) {
                    break;
                }
                continue;
            }
            let stale = self.backend.parity_len(disk)?.saturating_sub(live);
            if stale == 0 || (!force_nonempty && stale < COMPACT_MIN_STALE.max(live.div_ceil(2))) {
                continue;
            }
            let (_, free) = measure(self.root(member)).map_err(|err| member_io(member, err))?;
            if free < live {
                continue;
            }
            let groups = parity::all_groups_for_disk(&state.meta().conn, disk)?;
            state
                .meta_mut()
                .with_full_sync(|meta| parity::begin_compaction(&meta.conn, disk))?;
            self.backend.discard_parity_compact(disk)?;
            state.parity_compacting = true;
            drop(state);
            #[cfg(test)]
            self.maintenance_test_event(MaintenanceTestEvent::ParityCopy);
            let copied = self.copy_live_parity(disk, &groups);
            state = self.state.lock().unwrap();
            state.parity_compacting = false;
            self.changed.notify_all();
            let result = (|| {
                let discard = |state: &State| {
                    self.backend.discard_parity_compact(disk)?;
                    parity::clear_compaction(&state.meta().conn, disk)
                };
                if state.stop || self.faulted.load(Ordering::Acquire) {
                    return discard(&state);
                }
                let current = parity::all_groups_for_disk(&state.meta().conn, disk);
                let changed = match current {
                    Ok(current) => current != groups,
                    Err(err) => {
                        let _ = discard(&state);
                        return Err(err);
                    }
                };
                if changed {
                    state.parity_reclaim_needed = true;
                    return discard(&state);
                }
                let offsets = match copied {
                    Ok(Some(offsets)) => offsets,
                    Ok(None) => return discard(&state),
                    Err(err) => {
                        let _ = discard(&state);
                        return Err(err);
                    }
                };
                state.meta_mut().commit_parity_compaction(disk, &offsets)?;
                if let Err(error) = self.backend.install_parity_compact(disk) {
                    let _ = self.backend.use_pending_parity_compaction(disk);
                    return Err(error);
                }
                parity::clear_compaction(&state.meta().conn, disk)
            })();
            if result.is_err() {
                self.backend.mark_faulted();
            }
            result?;
            if state.stop || self.faulted.load(Ordering::Acquire) {
                break;
            }
        }
        Ok(state)
    }

    fn copy_live_parity(&self, disk: u32, groups: &[Group]) -> Result<Option<Vec<(u64, u64)>>> {
        let mut bytes = Vec::new();
        let mut offsets = Vec::with_capacity(groups.len());
        let mut offset = 0;
        for group in groups {
            let frame =
                self.backend
                    .read_parity(disk, group.offset, parity::HEADER_LEN + group.size);
            match frame {
                Ok(frame) if group.verify(&frame).is_ok() => {
                    offsets.push((group.id, offset));
                    offset += frame.len() as u64;
                    bytes.extend_from_slice(&frame);
                    if bytes.len() >= 8 * 1024 * 1024 {
                        self.backend
                            .write_parity_compact(disk, std::mem::take(&mut bytes))?;
                    }
                }
                Ok(_) => return Ok(None),
                Err(PoolError::Io(error))
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
                    ) =>
                {
                    return Ok(None)
                }
                Err(error) => return Err(error),
            }
        }
        if !bytes.is_empty() {
            self.backend.write_parity_compact(disk, bytes)?;
        }
        Ok(Some(offsets))
    }

    fn shrink_backing(&self, meta: &MetaStore, id: u64) -> Result<()> {
        let sizes = protected_shard_sizes(meta, id, self.backend.member_ids())?;
        self.backend.truncate_shards(id, &sizes)?;
        self.backend.flush_file(id)
    }

    fn spill_for_flush(&self, file: Option<u64>, durable: bool) -> Result<()> {
        let mut state = self.lock_write()?;
        loop {
            self.commit_destaged(&mut state)?;
            self.update_stage_bypass(&mut state);
            let key = state.ram_dirty.keys().copied().find(|key| file.is_none_or(|id| key.0 == id));
            let Some(key) = key else {
                if let Some(id) = file.filter(|&id| state.stage_hard_bypass && !state.meta().is_hot(id)) {
                    return self.persist_file_to_usb(state, id, durable);
                }
                let generation = state.meta().generation();
                self.flush_pending(&mut state, file, true)?;
                if durable && state.meta().generation() == generation {
                    // This FULL commit also publishes any deferred metadata.
                    let result = state.meta_mut().flush_wal();
                    self.commit_result(&mut state, result)?;
                }
                state.urgent = false;
                return Ok(());
            };
            if !self.can_spill_to_stage(&state, key.0) {
                self.persist_file_to_usb(state, key.0, durable)?;
                if file.is_some() {
                    return Ok(());
                }
                state = self.lock_write()?;
                continue;
            }
            if state.in_flight.contains(&key) {
                state = self.wait_for_progress(state)?;
                continue;
            }
            if self.stage_used_bytes(&state) + self.stripe() > self.stage_cap {
                if self.evict_clean(&mut state)?.is_none() {
                    state = self.wait_for_progress(state)?;
                }
                continue;
            }
            self.spill_stripes(&mut state, &[key])?;
        }
    }

    fn flush_file_data(&self, id: u64) -> Result<()> {
        self.persist_file_data(id, true)
    }

    fn persist_file_data(&self, id: u64, durable: bool) -> Result<()> {
        if self.stage_cap > 0 {
            return self.spill_for_flush(Some(id), durable);
        }
        self.persist_file_to_usb(self.lock_write()?, id, durable)
    }

    fn persist_file_to_usb<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
        durable: bool,
    ) -> Result<()> {
        if state.pending_stripes.range((id, 0)..=(id, u64::MAX)).next().is_some() {
            self.flush_pending(&mut state, Some(id), false)?;
        }
        loop {
            while !state.in_flight.is_empty() || state.compacting.is_some() || state.parity_compacting {
                state = self.changed.wait(state).unwrap();
                if state.closing {
                    return Err(closed());
                }
                self.ensure_healthy()?;
            }
            let (batch, _) = self.select_file_batch(&mut state, true, Some(id), self.stage_cap > 0)?;
            let Some(batch) = batch else { break };
            drop(state);
            self.transfer_batch(batch)?;
            state = self.lock_write()?;
        }
        self.pack_small_files(state, true, Some(id))?;
        if durable {
            self.backend.flush_file(id)?;
            self.sync_metadata(&mut *self.lock_write()?)?;
        }
        Ok(())
    }

    fn drain(&self, closing: bool) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.draining = true;
        state.space_error = None;
        self.changed.notify_all();
        let result = loop {
            if let Some(err) = state.worker_error.take() {
                break Err(err);
            }
            if state.meta.is_none() || (state.closing && !closing) {
                break Err(closed());
            }
            if let Err(err) = self.ensure_healthy() {
                break Err(err);
            }
            if let Some(error) = &state.space_error {
                break Err(PoolError::OutOfSpace(error.clone()));
            }
            if state.packing_files.is_empty()
                && state.pending_deletes.is_empty()
                && state.dirty.keys().all(|&(id, _)| state.meta().is_hot(id))
                && state.destaged.is_empty()
                && state.compact.is_empty()
                && state.compacting.is_none()
                && !state.parity_compacting
                && state.in_flight.is_empty()
            {
                break Ok(());
            }
            state = self.changed.wait(state).unwrap();
        };
        let result = if result.is_ok() {
            loop {
                let packed = self.pack_small_files(state, true, None);
                state = self.state.lock().unwrap();
                match packed {
                    Ok(true) => {}
                    Ok(false) => break Ok(()),
                    Err(error) => break Err(error),
                }
            }
        } else {
            result
        };
        state.draining = false;
        self.changed.notify_all();
        result?;
        self.flush_pending(&mut state, None, true)?;
        state = self.cleanup_empty_packs(state)?;
        self.clear_clean_cache(&mut state)?;
        if self.raid_mode == RaidMode::Raid5 {
            while state.parity_compacting {
                state = self.changed.wait(state).unwrap();
                if state.closing && !closing {
                    return Err(closed());
                }
                self.ensure_healthy()?;
            }
            state = self.reclaim_parity_space(state, true)?;
        }
        drop(state);
        let result = self.backend.flush_all();
        self.observe(result)
    }

    fn hot_bytes(&self, state: &State, entry: &FileEntry) -> u64 {
        let dirty = state
            .dirty
            .range((entry.id, 0)..=(entry.id, u64::MAX))
            .count() as u64;
        dirty
            .saturating_mul(self.stripe())
            .saturating_add(entry.size % self.stripe())
    }

    fn maintain_tiers(&self, state: &mut State) -> Result<Option<Duration>> {
        let now = now_ns();
        let idle = Duration::from_secs(self.auto_tier.cold_after_secs);
        let mut hot = Vec::new();
        let mut demote = Vec::new();
        let mut total = 0u64;
        let mut staged = 0u64;
        for entry in state.meta().hot_entries() {
            let remaining = idle.saturating_sub(Duration::from_nanos(
                now.saturating_sub(entry.last_write_ns).max(0) as u64,
            ));
            if !self.auto_tier.enabled
                || remaining.is_zero()
                || entry.size > self.auto_tier.max_hot_file_bytes
            {
                demote.push(entry.id);
            } else {
                let bytes = self.hot_bytes(state, entry);
                let full = bytes.saturating_sub(entry.size % self.stripe());
                total = total.saturating_add(bytes);
                staged = staged.saturating_add(full);
                hot.push((entry.last_write_ns, entry.id, bytes, full, remaining));
            }
        }
        hot.sort_unstable();
        let stage_limit = if state.urgent {
            self.stage_cap.saturating_sub(self.stripe())
        } else {
            self.stage_cap
        };
        let mut remaining = hot.into_iter().peekable();
        while total > self.auto_tier.max_hot_tier_bytes || staged > stage_limit {
            let Some((_, id, bytes, full, _)) = remaining.next() else {
                break;
            };
            demote.push(id);
            total -= bytes;
            staged -= full;
        }
        state.meta_mut().demote(&demote)?;
        let eligible_since = Instant::now().checked_sub(self.grace.max(DESTAGE_BATCH_DELAY));
        if let Some(since) = eligible_since {
            for id in demote {
                for (_, entry) in state.dirty.range_mut((id, 0)..=(id, u64::MAX)) {
                    entry.dirty_since = since;
                }
            }
        }
        // An ancient write may have a different deadline when the wall clock changes.
        Ok(remaining
            .map(|(_, _, _, _, wait)| wait)
            .min()
            .map(|delay| delay.min(Duration::from_secs(60))))
    }

    fn backup_roots(&self) -> Vec<(u32, PathBuf)> {
        self.members
            .iter()
            .filter(|(_, _, state)| *state == MemberState::Active)
            .map(|(id, root, _)| (*id, root.clone()))
            .collect()
    }

    fn metadata_backup_tick(
        self: &Arc<Self>,
        state: &mut State,
        worker: &mut Option<JoinHandle<()>>,
    ) -> Result<()> {
        if worker.as_ref().is_some_and(JoinHandle::is_finished)
            && worker.take().unwrap().join().is_err()
        {
            eprintln!("usbpool: metadata backup worker stopped unexpectedly");
        }
        if worker.is_some() {
            return Ok(());
        }
        let schedule = &state.metadata_backup;
        let snapshot = schedule.snapshot_tick.elapsed() >= schedule.snapshot_interval;
        let delta = schedule.delta_tick.elapsed() >= schedule.delta_interval;
        if !snapshot && !delta {
            return Ok(());
        }
        state.meta_mut().flush_deferred()?;
        let schedule = &mut state.metadata_backup;
        let after = schedule.last_delta_gen;
        let now = Instant::now();
        if snapshot {
            schedule.snapshot_tick = now;
        }
        if delta {
            schedule.delta_tick = now;
        }
        let snapshot = snapshot
            && match state.meta().last_backup_gen() {
                Ok(base) => state.meta().generation() as u64 > base,
                Err(error) => {
                    eprintln!("usbpool: metadata backup generation: {error}");
                    false
                }
            };
        if !snapshot && !delta {
            return Ok(());
        }
        let shared = Arc::clone(self);
        match thread::Builder::new()
            .name("usbpool-meta-backup".into())
            .spawn(move || shared.run_metadata_backup(snapshot, delta, after))
        {
            Ok(thread) => *worker = Some(thread),
            Err(error) => eprintln!("usbpool: start metadata backup worker: {error}"),
        }
        Ok(())
    }

    fn run_metadata_backup(&self, snapshot: bool, delta: bool, after: u64) {
        let roots = self.backup_roots();
        if snapshot {
            match crate::meta_backup::backup_meta_online_to_members(
                &self.meta_dir,
                &roots,
                self.payload_mask.as_ref(),
            ) {
                Ok(Some(generation)) => {
                    let saved = self
                        .state
                        .lock()
                        .unwrap()
                        .meta()
                        .set_last_backup_gen(generation);
                    if let Err(error) = saved {
                        eprintln!("usbpool: metadata backup generation: {error}");
                    } else if let Err(error) =
                        crate::meta_backup::prune_meta_delta(&self.meta_dir, generation)
                    {
                        eprintln!("usbpool: metadata delta pruning: {error}");
                    }
                }
                Ok(None) => {}
                Err(error) => eprintln!("usbpool: periodic metadata backup: {error}"),
            }
        }
        let flushed = if delta {
            match crate::meta_backup::flush_meta_delta_to_members(
                &self.meta_dir,
                &roots,
                after,
                self.payload_mask.as_ref(),
            ) {
                Ok(generation) => generation,
                Err(error) => {
                    eprintln!("usbpool: periodic metadata delta: {error}");
                    None
                }
            }
        } else {
            None
        };
        let mut state = self.state.lock().unwrap();
        if let Some(generation) = flushed {
            state.metadata_backup.last_delta_gen = generation;
        }
        self.changed.notify_all();
    }

    fn destage_loop(self: &Arc<Self>) {
        let mut metadata_worker = None;
        let result = (|| {
            let mut state = self.state.lock().unwrap();
            let mut pause = Duration::ZERO;
            let mut pause_started = Instant::now();
            let mut next_pack_tick = Instant::now();
            let pack_interval = if self.pack_short_grace {
                Duration::from_millis(50)
            } else if self.mode == CacheMode::WriteThrough {
                Duration::from_millis(250)
            } else {
                Duration::from_secs(1)
            };
            while !state.stop && !self.faulted.load(Ordering::Acquire) {
                if state.meta().deferred_since().is_some_and(|since| {
                    since.elapsed() >= META_BATCH_FLUSH_INTERVAL
                }) {
                    state.meta_mut().flush_deferred()?;
                }
                if !state.pending_deletes.is_empty() {
                    let processed;
                    (state, processed) = self.process_pending_deletes(state)?;
                    if processed {
                        continue;
                    }
                }
                let metadata_delay = if !state.closing && !state.draining {
                    self.metadata_backup_tick(&mut state, &mut metadata_worker)?;
                    let schedule = &state.metadata_backup;
                    let next = schedule
                        .snapshot_interval
                        .saturating_sub(schedule.snapshot_tick.elapsed())
                        .min(
                            schedule
                                .delta_interval
                                .saturating_sub(schedule.delta_tick.elapsed()),
                        );
                    // Completion normally wakes the destager. Allow time for
                    // the worker to finish returning if the next tick is due.
                    Some(if metadata_worker.is_some() {
                        next.max(Duration::from_millis(50))
                    } else {
                        next
                    })
                } else {
                    None
                };
                let reclaim_delay = state
                    .reclaim_at
                    .map(|time| time.saturating_duration_since(Instant::now()));
                if state.draining || state.urgent || reclaim_delay == Some(Duration::ZERO) {
                    self.commit_destaged(&mut state)?;
                }
                let paused = pause.saturating_sub(pause_started.elapsed());
                if state.compacting.is_none() && state.destaged.is_empty()
                    && (state.draining || paused.is_zero())
                {
                    state = self.compact_ready(state)?;
                    if state.stop {
                        break;
                    }
                }
                if self.raid_mode == RaidMode::Raid5 && state.parity_reclaim_needed
                    && !state.parity_compacting && state.in_flight.is_empty()
                    && state.pending_parity.is_empty() && state.pending_deletes.is_empty()
                {
                    state = self.reclaim_parity_space(state, false)?;
                }
                let cold_delay = if !state.closing && !state.draining {
                    let cold = self.maintain_tiers(&mut state)?;
                    let urgent_stripes = (state.urgent || state.ram_waiters > 0) && !state.ram_dirty.is_empty();
                    let urgent_tails = state.urgent && !urgent_stripes;
                    let tail_pack_limit = (self.ram_cap / 8).max(self.stripe());
                    if state.tail_waiters > 0
                        || state.tail_cache.dirty_bytes() >= tail_pack_limit
                        || urgent_tails
                        || (!urgent_stripes && Instant::now() >= next_pack_tick)
                    {
                        let more;
                        (state, more) = self.maintain_packs(state)?;
                        next_pack_tick =
                            Instant::now() + if more { Duration::ZERO } else { pack_interval };
                    }
                    let pack_delay = if urgent_stripes {
                        pack_interval
                    } else {
                        next_pack_tick.saturating_duration_since(Instant::now())
                    };
                    Some(cold.map_or(pack_delay, |delay| delay.min(pack_delay)))
                } else {
                    None
                };
                if state.stop {
                    break;
                }
                let force = state.draining;
                let paused = pause.saturating_sub(pause_started.elapsed());
                let (batch, delay) = if !state.draining && !state.urgent
                    && state.ram_waiters == 0 && state.tail_waiters == 0 && !paused.is_zero()
                {
                    (None, Some(paused))
                } else {
                    self.select_batch(&mut state, force)?
                };
                if batch.is_none()
                    && !state.closing
                    && !state.draining
                    && state.checkpoint_at.elapsed() >= CHECKPOINT_INTERVAL
                {
                    if state.meta().has_deferred()
                        || state.meta().generation() != state.checkpoint_generation
                    {
                        if state.meta_mut().checkpoint_passive()? {
                            state.checkpoint_generation = state.meta().generation();
                        }
                        state.checkpoint_at = Instant::now();
                    }
                }
                if let Some(batch) = batch {
                    let background = !state.draining;
                    drop(state);
                    let started = Instant::now();
                    let result = self.transfer_batch(batch);
                    state = self.state.lock().unwrap();
                    pause_started = Instant::now();
                    pause = match result {
                        Ok(_) if !background || state.draining => {
                            state.space_error = None;
                            Duration::ZERO
                        }
                        Ok(physical) => {
                            state.space_error = None;
                            let rate_delay = if self.destage_bytes_per_sec == 0 {
                                Duration::ZERO
                            } else {
                                Duration::from_secs_f64(
                                    physical as f64 / self.destage_bytes_per_sec as f64,
                                )
                                .saturating_sub(started.elapsed())
                            };
                            rate_delay.saturating_add(self.cooldown)
                        }
                        Err(PoolError::OutOfSpace(error)) => {
                            state.space_error = Some(error);
                            self.changed.notify_all();
                            // A future batch can retry after space is released.
                            while state.draining && !state.stop {
                                state = self.changed.wait(state).unwrap();
                            }
                            Duration::from_secs(1)
                        }
                        Err(err) => return Err(err),
                    };
                } else if let Some(delay) = delay
                    .into_iter()
                    .chain(cold_delay)
                    .chain(metadata_delay)
                    .chain(state.meta().deferred_since().map(|since| {
                        META_BATCH_FLUSH_INTERVAL.saturating_sub(since.elapsed())
                    }))
                    .chain(
                        state
                            .reclaim_at
                            .map(|time| time.saturating_duration_since(Instant::now())),
                    )
                    .min()
                {
                    state = self.changed.wait_timeout(state, delay).unwrap().0;
                } else {
                    state = self.changed.wait(state).unwrap();
                }
            }
            Ok(())
        })();
        if let Some(worker) = metadata_worker {
            if worker.join().is_err() {
                eprintln!("usbpool: metadata backup worker stopped unexpectedly");
            }
        }
        let mut state = self.state.lock().unwrap();
        state.compacting = None;
        if let Err(err) = result {
            self.backend.mark_faulted();
            state.worker_error = Some(err);
        }
        self.changed.notify_all();
    }

    fn select_batch(
        &self,
        state: &mut State,
        force: bool,
    ) -> Result<(Option<DestageBatch>, Option<Duration>)> {
        self.select_file_batch(state, force, None, false)
    }

    fn select_file_batch(
        &self,
        state: &mut State,
        force: bool,
        file: Option<u64>,
        ram_only: bool,
    ) -> Result<(Option<DestageBatch>, Option<Duration>)> {
        if !state.in_flight.is_empty() || state.parity_compacting
            || (file.is_some() && state.compacting.is_some())
        {
            return Ok((None, None));
        }
        let size = self.stripe() as usize;
        let now = Instant::now();
        let grace = self.grace.max(DESTAGE_BATCH_DELAY);
        let bypass_ram_pressure = state.ram_waiters > 0
            || self.bypass_ram_bytes(state) >= self.bypass_ram_cap() / 2;
        let normal_ram_pressure = state.ram_waiters > 0 || state.tail_waiters > 0
            || state.ram_dirty.len() as u64 * self.stripe() >= self.ram_cap / 2;
        let stage_pressure = self.stage_cap > 0 && self.pending_stage_bytes(state) >= self.stage_cap / 2;
        let prefer_ram = file.is_none() && !state.draining
            && (bypass_ram_pressure || normal_ram_pressure || state.stage_soft_bypass || state.stage_hard_bypass);
        let mut delay = None;
        let eligibility = |key: StripeKey, entry: &DirtyEntry| {
            let remaining = grace.saturating_sub(now.duration_since(entry.dirty_since));
            let recovered = self.stage_cap == 0 && entry.location == DirtyLocation::Stage;
            let bypass = entry.location == DirtyLocation::Ram && self.is_bypass_stream(state, key.0);
            let pressured = match entry.location {
                DirtyLocation::Ram if bypass => bypass_ram_pressure,
                DirtyLocation::Ram => normal_ram_pressure,
                DirtyLocation::Stage => state.urgent || stage_pressure,
            };
            let rank: u8 = if recovered {
                0
            } else if prefer_ram {
                match entry.location {
                    DirtyLocation::Ram if bypass => 1,
                    DirtyLocation::Ram => 2,
                    DirtyLocation::Stage => 3,
                }
            } else {
                1
            };
            (force || recovered || remaining.is_zero() || pressured, remaining, rank)
        };
        let mut oldest = None;
        for (&key, entry) in &state.dirty {
            if file.is_some_and(|id| id != key.0) || state.meta().is_hot(key.0)
                || (ram_only && entry.location != DirtyLocation::Ram)
            {
                continue;
            }
            let (eligible, remaining, rank) = eligibility(key, entry);
            if eligible {
                let candidate = (rank, entry.dirty_since, key);
                oldest = Some(oldest.map_or(candidate, |current| candidate.min(current)));
            } else {
                delay = Some(delay.map_or(remaining, |current: Duration| current.min(remaining)));
            }
        }
        let Some((_, _, (id, first))) = oldest else {
            return Ok((None, delay));
        };
        let mut items = Vec::new();
        let mut publish = false;
        let seed_location = state.dirty[&(id, first)].location;
        let limit = DESTAGE_BATCH_STRIPES.min((DESTAGE_BATCH_BYTES / size).max(1));
        for (&key, entry) in state.dirty.range((id, first)..=(id, u64::MAX)).take(limit) {
            if entry.location != seed_location || key.1 - first != items.len() as u64
                || !eligibility(key, entry).0
            {
                break;
            }
            publish |= state.pending_stripes.contains_key(&key);
            items.push(DestageStripe {
                key,
                write_gen: entry.write_gen,
            });
        }
        let entry = state.meta().stat_id(id)?;
        if publish {
            self.flush_pending(state, Some(id), false)?;
        }
        let len = items.len() * size;
        let mut data = self
            .destage_buffers
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_default();
        // Reads overwrite every byte. Retain the initialized length for the next batch.
        if data.len() < len {
            data.resize(len, 0);
        }
        for (item, chunk) in items.iter().zip(data[..len].chunks_exact_mut(size)) {
            if let Some(data) = state.ram_dirty.get(&item.key) {
                chunk.copy_from_slice(data);
            } else {
                self.read_stage(state, id, item.key.1 * size as u64, chunk)?;
            }
        }
        let hint = self.shard_hint(state, &entry)?;
        let first_gen = state.meta_mut().allocate_write_gens(items.len())?;
        self.prepare_usb_write(state, id)?;
        state.in_flight.extend(items.iter().map(|item| item.key));
        let failures = state.compression_failures.get(&id).copied().unwrap_or(0);
        let skip = entry.incompressible || compress::compressed_extension(&entry.name);
        Ok((
            Some(DestageBatch {
                items,
                data,
                hint,
                first_gen,
                failures,
                skip,
                name: entry.name,
                parent_id: entry.parent_id,
            }),
            None,
        ))
    }

    fn encode_destage<'a>(
        &self,
        data: &'a [u8],
        skip: bool,
        failures: &mut u8,
    ) -> Result<Vec<(StoredCodec, Cow<'a, [u8]>)>> {
        let size = self.stripe() as usize;
        let stripes = data.chunks_exact(size);
        if stripes.len() < 2 || skip || self.compression == CompressionCodec::None || *failures >= 4
        {
            return stripes
                .map(|data| {
                    compress::encode(
                        data,
                        self.compression,
                        self.compression_level,
                        skip,
                        failures,
                    )
                })
                .collect();
        }

        let stripes_per_worker = stripes.len().div_ceil(4);
        let candidates = thread::scope(|scope| {
            let workers: Vec<_> = data
                .chunks(size * stripes_per_worker)
                .map(|group| {
                    scope.spawn(move || {
                        group
                            .chunks_exact(size)
                            .map(|stripe| {
                                let mut stripe_failures = 0;
                                compress::encode(
                                    stripe,
                                    self.compression,
                                    self.compression_level,
                                    false,
                                    &mut stripe_failures,
                                )
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });
        // Replay the original consecutive-failure policy in stripe order. Once
        // the threshold is reached, later nonzero stripes are stored as Raw.
        data.chunks_exact(size)
            .zip(candidates)
            .map(|(stripe, candidate)| {
                if *failures >= 4 {
                    return match candidate {
                        Ok((StoredCodec::Zero, _)) => candidate,
                        _ => Ok((StoredCodec::Raw, Cow::Borrowed(stripe))),
                    };
                }
                let (codec, bytes) = candidate?;
                match codec {
                    StoredCodec::Zero => {}
                    StoredCodec::Raw => *failures += 1,
                    StoredCodec::Lz4 | StoredCodec::Zstd => *failures = 0,
                }
                Ok((codec, bytes))
            })
            .collect()
    }

    fn transfer_batch(&self, batch: DestageBatch) -> Result<u64> {
        let mut in_flight = InFlightGuard {
            shared: self,
            keys: batch.items.iter().map(|item| item.key).collect(),
        };
        let id = batch.items[0].key.0;
        let mut failures = batch.failures;
        let transferred = (|| {
            let len = batch.items.len() * self.stripe() as usize;
            let encoded = self.encode_destage(&batch.data[..len], batch.skip, &mut failures)?;
            self.append_stripes(
                id,
                &batch.hint,
                batch.first_gen,
                batch
                    .items
                    .iter()
                    .zip(&encoded)
                    .zip(batch.data[..len].chunks_exact(self.stripe() as usize))
                    .map(|((item, (codec, data)), plain)| (item.key.1, *codec, data.as_ref(), plain)),
            )
        })();
        {
            let mut buffers = self.destage_buffers.lock().unwrap();
            if buffers.len() < 8 {
                buffers.push(batch.data);
            }
        }
        let mut appended = transferred?;
        // Keep the SSD copy and its SQLite entry until the USB copy is durable.
        let mut state = self.state.lock().unwrap();
        in_flight.clear(&mut state);
        if !state.commit_failed {
            state.stats.destaged_bytes += batch.items.len() as u64 * self.stripe();
            let mut accepted = false;
            for (item, (key, extent)) in batch.items.iter().zip(appended.extents) {
                let previous = state.meta().extent(key);
                // A concurrent writer, promotion, shrink or delete can supersede this copy.
                if !state.meta().is_hot(id)
                    && state
                        .dirty
                        .get(&key)
                        .is_some_and(|current| current.write_gen == item.write_gen)
                {
                    let completed = state.dirty.remove(&key).unwrap();
                    state.pending_stripes.remove(&key);
                    state.destaged.insert(key);
                    if completed.location == DirtyLocation::Stage {
                        state.destaged_stage.insert(key);
                    } else {
                        let data = state.ram_dirty.remove(&key).unwrap();
                        if !state.draining && self.ram_used_bytes(&state) + self.stripe() <= self.ram_cap {
                            state.ram_clean.put(key, data);
                            state.ram_clean_keys.insert(key);
                        }
                    }
                    state.raid5_cache.pop(&key);
                    state.pending_extents.insert(key, extent);
                    accepted = true;
                    state.queue_overwrite(id, extent, previous);
                } else if extent.stored_len != 0 && state.meta().entry(id).is_ok() {
                    state.queue_compaction(id, extent);
                }
            }
            appended.parity.retain(|group| {
                group.stripes.iter().any(|(key, extent)| state.pending_extents.get(key) == Some(extent))
            });
            state.pending_parity.extend(appended.parity);
            let same_path = accepted
                && state.meta().entry(id).is_ok_and(|entry| {
                    entry.parent_id == batch.parent_id && entry.name == batch.name
                });
            if same_path && !batch.skip {
                if failures >= 4 {
                    state.meta_mut().mark_incompressible(id)?;
                    state.compression_failures.remove(&id);
                } else if failures == 0 {
                    state.compression_failures.remove(&id);
                } else {
                    state.compression_failures.insert(id, failures);
                }
            }
        }
        if !state.destaged.is_empty() {
            state
                .reclaim_at
                .get_or_insert_with(|| Instant::now() + DESTAGE_BATCH_DELAY);
            if state.destaged.len() >= self.publish_limit() || state.draining || state.urgent {
                self.commit_destaged(&mut state)?;
            }
        }
        self.changed.notify_all();
        Ok(appended.bytes)
    }

    fn commit_destaged(&self, state: &mut State) -> Result<()> {
        self.update_stage_bypass(state);
        let completed: Vec<_> = state.destaged.iter().copied().collect();
        if completed.is_empty() {
            state.reclaim_at = None;
            return Ok(());
        }
        let extents: Vec<_> = completed
            .iter()
            .map(|key| (*key, state.pending_extents[key]))
            .collect();
        let result = (|| {
            let groups = std::mem::take(&mut state.pending_parity);
            let mut ends = BTreeMap::<u64, u64>::new();
            for &(id, idx) in &completed {
                ends.insert(id, (idx + 1) * self.stripe());
            }
            let mut entries = Vec::new();
            let mut unpacked = Vec::new();
            for (id, end) in ends {
                if let Some(pending) = state.pending_files.get(&id) {
                    let mut entry = state.meta().entry(id)?.clone();
                    entry.size = pending.saved_size.max(end).min(entry.size);
                    if state.shadow_unpacked.contains(&id)
                        && state.meta().get_small_pack_entry(id)?.is_some_and(|pack| {
                            entry.size > pack.file_offset + pack.len as u64
                        })
                    {
                        unpacked.push(id);
                    }
                    entries.push(entry);
                }
            }
            let removed: Vec<_> = state.destaged_stage.iter().copied().collect();
            state.meta_mut().publish_cache(&entries, &[], &removed, &extents, &groups, &unpacked, &[])?;
            for id in unpacked {
                state.shadow_unpacked.remove(&id);
            }
            for entry in entries {
                if entry.size.is_multiple_of(self.stripe())
                    && !state.pending_files[&entry.id].saved_size.is_multiple_of(self.stripe())
                {
                    self.remove_tail(entry.id)?;
                }
                self.update_saved_size(state, entry.id, entry.size)?;
            }
            for key in &completed {
                state.pending_extents.remove(key);
            }
            state.destaged.clear();
            self.reclaim_destaged(state, &removed)?;
            if self.raid_mode == RaidMode::Raid5 {
                state.parity_reclaim_needed = true;
                self.changed.notify_all();
            }
            Ok(())
        })();
        self.commit_result(state, result)
    }

    fn compact_ready<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        // Do not trim or replace shards while an append has unpublished offsets.
        while state.in_flight.is_empty() {
            let Some(((id, disk), end_hint)) = state.compact.pop_first() else {
                break;
            };
            if !self.backend.is_writable(disk) {
                continue;
            }
            let protected = self.protected_extents(state.meta(), id, disk)?;
            let retained: u64 = protected.iter()
                .filter(|(key, extent)| state.meta().extent(*key) != Some(*extent))
                .map(|(_, extent)| STRIPE_HEADER_LEN as u64 + extent.stored_len as u64)
                .sum();
            let live = state.meta().live_disk_bytes(id, disk) + retained;
            let minimum = COMPACT_MIN_STALE.max(live.div_ceil(2));
            let needs_compaction = |physical: u64| {
                (live == 0 && physical != 0) || physical.saturating_sub(live) >= minimum
            };
            if end_hint.is_some_and(|end| !needs_compaction(end)) {
                continue;
            }
            if !needs_compaction(self.shard_len(id, disk)?) {
                continue;
            }
            if live == 0 {
                self.backend.delete_shard(id, disk)?;
                continue;
            }
            if live > self.usable_free(disk)? {
                // Compaction needs both copies until the replacement is durable.
                continue;
            }
            state = self.compact_shard(state, id, disk, protected)?;
            if state.stop {
                break;
            }
        }
        self.changed.notify_all();
        Ok(state)
    }

    fn protected_extents(
        &self, meta: &MetaStore, id: u64, disk: usize,
    ) -> Result<Vec<(StripeKey, StripeExtent)>> {
        if self.raid_mode == RaidMode::Raid5 {
            parity::protected_extents(&meta.conn, id, disk)
        } else {
            Ok(Vec::new())
        }
    }

    fn compact_shard<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
        disk: usize,
        protected: Vec<(StripeKey, StripeExtent)>,
    ) -> Result<MutexGuard<'a, State>> {
        let before: Vec<_> = state
            .meta()
            .extents(id)
            .filter(|(_, extent)| extent.disk_idx == disk && extent.stored_len != 0)
            .collect();
        let is_live = |key, extent| {
            before.binary_search_by_key(&key, |(key, _)| *key)
                .is_ok_and(|index| before[index].1 == extent)
        };
        let mut gens = state.meta_mut().allocate_write_gens(before.len())?..;
        state.meta_mut().begin_compaction(id, disk)?;
        let cancel = Arc::new(AtomicBool::new(false));
        state.compacting = Some((id, Arc::clone(&cancel)));
        drop(state);
        #[cfg(test)]
        self.maintenance_test_event(MaintenanceTestEvent::ShardCopy);
        let copied = (|| {
            // Keep XOR operands at their original generation unless the live
            // stripe map still references them.
            let keep: BTreeMap<_, _> = before.iter().chain(&protected)
                .map(|&(key, extent)| (extent.disk_offset, (key, extent)))
                .collect();
            let plan = compaction_plan(
                self.root(disk), id, disk, keep.values().copied().collect(),
                |key, extent| is_live(key, extent).then(|| gens.next().unwrap()),
            )?;
            self.backend.prepare_compact(id, disk, plan.ranges, Arc::clone(&cancel))?;
            let mut extents = Vec::new();
            let mut moves = Vec::new();
            for ((key, old), (_, new)) in keep.into_values().zip(plan.extents) {
                if is_live(key, old) {
                    extents.push((key, new));
                }
                if self.raid_mode == RaidMode::Raid5 {
                    moves.push((key.1, old.disk_offset, new.disk_offset));
                }
            }
            Ok::<_, PoolError>((extents, moves, plan.len))
        })();
        let mut state = self.state.lock().unwrap();
        let result = (|| {
            if state.stop && self.cancel_compaction.load(Ordering::Acquire) {
                // Recovery removes an unpublished copy using the durable intent.
                return Ok(());
            }
            let cancelled = cancel.load(Ordering::Acquire);
            let discard = |state: &mut State| {
                self.backend.discard_compact(id, disk)?;
                state.meta_mut().clear_compaction(id, disk)
            };
            let (extents, moves, len) = match copied {
                Ok(_) if cancelled => return discard(&mut state),
                Ok(copied) => copied,
                Err(PoolError::Io(error)) if cancelled
                    && error.kind() == std::io::ErrorKind::Interrupted =>
                {
                    return discard(&mut state);
                }
                Err(PoolError::InvalidPoolState(_)) if self.raid_mode == RaidMode::Raid5 => {
                    // Leave an unreadable frame in place for scrub or parity recovery.
                    return discard(&mut state);
                }
                Err(error) => return Err(error),
            };
            let unchanged = state.meta().extents(id)
                .filter(|(_, extent)| extent.disk_idx == disk && extent.stored_len != 0)
                .eq(before.iter().copied())
                && self.protected_extents(state.meta(), id, disk)? == protected;
            if state.stop || self.faulted.load(Ordering::Acquire) || !unchanged {
                return discard(&mut state);
            }
            state.invalidate_raid5_range(id, 0);
            let installed = state.meta_mut().prepare_compaction(id, disk, &extents, &moves)
                .and_then(|()| self.backend.install_compact(id, disk, len));
            if let Err(err) = installed {
                state.compaction_failed = Some(id);
                self.backend.mark_faulted();
                return Err(err);
            }
            state.meta_mut().clear_compaction(id, disk)
        })();
        state.compacting = None;
        self.changed.notify_all();
        result?;
        Ok(state)
    }

    fn reclaim_destaged(&self, state: &mut State, completed: &[StripeKey]) -> Result<()> {
        for &key in completed {
            state.destaged_stage.remove(&key);
        }
        self.update_stage_bypass(state);
        let mut released = Vec::new();
        for &key in completed {
            if self.stage_cap > 0 && self.mode == CacheMode::WriteBack
                && !state.closing
                && !state.stage_soft_bypass && !state.stage_hard_bypass
                && self.stage_used_bytes(state).saturating_add(self.stripe()) <= self.stage_cap
            {
                state.reads.pop(&key.0);
                state.clean_cache.put(key, ());
                state.clean_keys.insert(key);
            } else {
                released.push(key);
            }
        }
        self.reclaim_stage_ranges(state, &released)?;
        if state.destaged.is_empty() {
            state.reclaim_at = None;
        }
        self.changed.notify_all();
        Ok(())
    }

    fn replay_write_back(&self) -> Result<()> {
        self.maintain_tiers(&mut self.state.lock().unwrap())?;
        loop {
            let mut state = self.state.lock().unwrap();
            let (batch, _) = self.select_batch(&mut state, true)?;
            let Some(batch) = batch else {
                self.commit_destaged(&mut state)?;
                drop(self.compact_ready(state)?);
                return Ok(());
            };
            drop(state);
            self.transfer_batch(batch)?;
        }
    }
}

impl WriteBuffer {
    fn empty() -> Self {
        Self {
            stripes: Vec::new(),
            data: Vec::new(),
        }
    }
}

struct DestageBatch {
    hint: FileHint,
    first_gen: u64,
    items: Vec<DestageStripe>,
    data: Vec<u8>,
    failures: u8,
    skip: bool,
    name: String,
    parent_id: u64,
}

struct DestageStripe {
    key: StripeKey,
    write_gen: u64,
}

fn stage_end(dirty: &BTreeMap<StripeKey, DirtyEntry>, id: u64, stripe: u64) -> u64 {
    stage_end_before(dirty, id, u64::MAX, stripe)
}

fn stage_end_before(
    dirty: &BTreeMap<StripeKey, DirtyEntry>,
    id: u64,
    before: u64,
    stripe: u64,
) -> u64 {
    dirty
        .range((id, 0)..(id, before))
        .rev()
        .find(|(_, entry)| entry.location == DirtyLocation::Stage)
        .map_or(0, |(&(_, idx), _)| (idx + 1) * stripe)
}

fn checked_undo(meta: &MetaStore, stripe: u64) -> Result<Vec<(u64, i64, Vec<u8>)>> {
    let undo = meta.undo()?;
    for (id, idx, data) in &undo {
        let entry = meta.stat_id(*id)?;
        require_file(&entry)?;
        let valid = if *idx == -1 {
            data.len() as u64 == entry.size % stripe
        } else {
            (0..entry.size / stripe).contains(&(*idx as u64)) && data.len() as u64 == stripe
        };
        if !valid {
            return Err(PoolError::InvalidPoolState(format!("invalid SSD undo record for file {id}")));
        }
    }
    Ok(undo)
}

fn restore_undo(
    meta: &mut MetaStore,
    dir: &Path,
    stage: &mut StageStore,
    stripe: u64,
    mask: Option<&PayloadMask>,
) -> Result<()> {
    let undo = checked_undo(meta, stripe)?;
    if undo.is_empty() {
        return Ok(());
    }
    for (id, idx, data) in undo {
        if idx == -1 {
            tail::replace(dir, mask, id, &data)?;
        } else {
            stage.write(id, idx as u64 * stripe, &data)?;
            stage.sync(id)?;
        }
    }
    meta.clear_undo()?;
    meta.sync()
}

pub(crate) struct CompactionPlan {
    pub extents: Vec<(StripeKey, StripeExtent)>,
    pub ranges: Vec<CompactRange>,
    pub len: u64,
}

pub(crate) fn compaction_plan(
    root: &Path, id: u64, disk: usize, mut extents: Vec<(StripeKey, StripeExtent)>,
    mut live_write_gen: impl FnMut(StripeKey, StripeExtent) -> Option<u64>,
) -> Result<CompactionPlan> {
    let plan = (|| -> std::io::Result<_> {
        let mut file = fs::File::open(shard_path(root, id))?;
        let mut next = shard_frame::read_hint(&mut file, id)?.len() as u64;
        let mut ranges = Vec::<CompactRange>::new();
        if next != 0 {
            ranges.push(CompactRange { offset: 0, len: next, payload_crc: None, write_gen: None });
        }
        extents.sort_unstable_by_key(|(_, extent)| extent.disk_offset);
        let mut checksums = Vec::with_capacity(extents.len());
        for &((_, stripe), extent) in &extents {
            let header = shard_frame::read_extent_header(&mut file, id, stripe, extent)?;
            checksums.push(header.map(|header| u32::from_le_bytes(crate::pack::field(&header, 40))));
        }
        // Keep recoverable frames before legacy extents so a sequential scan
        // can salvage the framed data even after a mixed shard is compacted.
        for framed in [true, false] {
            for ((key, extent), payload_crc) in extents.iter_mut().zip(checksums.iter().copied())
                .filter(|(_, crc)| crc.is_some() == framed)
            {
                let header_len = if framed { STRIPE_HEADER_LEN as u64 } else { 0 };
                let offset = extent.disk_offset - header_len;
                let len = extent.stored_len as u64 + header_len;
                if let Some(previous) = ranges.last_mut().filter(|previous| {
                    !framed && previous.payload_crc.is_none() && previous.offset + previous.len == offset
                }) {
                    previous.len += len;
                } else {
                    let write_gen = if framed { live_write_gen(*key, *extent) } else { None };
                    ranges.push(CompactRange { offset, len, payload_crc, write_gen });
                }
                extent.disk_offset = next + header_len;
                next += len;
            }
        }
        Ok(CompactionPlan { extents, ranges, len: next })
    })();
    plan.map_err(|error| member_io(disk, error))
}

pub(crate) fn recover_usb(meta: &mut MetaStore, backend: &FsDiskBackend) -> Result<()> {
    packs::recover_packs(meta, backend)?;
    for (id, disk, ready) in meta.compactions()? {
        if backend.member_ids().binary_search(&disk).is_err()
            || (ready && meta.stat_id(id).is_err())
        {
            return Err(PoolError::InvalidPoolState(
                "invalid pending compaction".into(),
            ));
        }
        if ready {
            backend.install_compact(id, disk, protected_shard_end(meta, id, disk)?)?;
        } else {
            backend.discard_compact(id, disk)?;
        }
        meta.clear_compaction(id, disk)?;
    }
    let relocations = meta.relocations()?;
    if !relocations.is_empty() {
        for (id, disk) in relocations {
            backend.truncate_shard(id, disk, meta.shard_end(id, disk))?;
            backend.flush_file(id)?;
        }
        meta.clear_relocations()?;
        meta.sync()?;
    }
    Ok(())
}

pub(crate) fn validate_extents(meta: &MetaStore, size: usize, members: &[usize]) -> Result<()> {
    for ((id, idx), extent) in meta.all_extents() {
        let entry = meta.stat_id(id)?;
        let invalid_length = match extent.codec {
            StoredCodec::Zero => extent.stored_len != 0 || extent.disk_offset != 0,
            StoredCodec::Raw => extent.stored_len != size,
            _ => extent.stored_len == 0 || extent.stored_len >= size,
        };
        if entry.kind != NodeKind::File
            || idx >= entry.size / size as u64
            || members.binary_search(&extent.disk_idx).is_err()
            || invalid_length
            || extent
                .disk_offset
                .checked_add(extent.stored_len as u64)
                .is_none()
        {
            return Err(PoolError::InvalidPoolState(
                "invalid stripe map extent".into(),
            ));
        }
    }
    Ok(())
}

fn protected_shard_end(meta: &MetaStore, id: u64, disk: usize) -> Result<u64> {
    let end = parity::protected_ends(&meta.conn, id)?.into_iter()
        .find(|&(member, _)| member == disk)
        .map_or(0, |(_, end)| end);
    Ok(meta.shard_end(id, disk).max(end))
}

fn protected_shard_sizes(meta: &MetaStore, id: u64, members: &[usize]) -> Result<Vec<u64>> {
    let mut sizes = meta.shard_sizes(id, members);
    for (disk, end) in parity::protected_ends(&meta.conn, id)? {
        if let Ok(index) = members.binary_search(&disk) {
            sizes[index] = sizes[index].max(end);
        }
    }
    Ok(sizes)
}

fn recover_backing(
    meta: &mut MetaStore,
    dir: &Path,
    stage: &mut StageStore,
    size: u64,
    backend: &FsDiskBackend,
    dirty: &BTreeMap<StripeKey, DirtyEntry>,
) -> Result<()> {
    recover_usb(meta, backend)?;
    let cleanups = meta.cleanups()?;
    let has_cleanups = !cleanups.is_empty();
    for (id, full) in cleanups {
        if full.is_some() {
            backend.truncate_shards(id, &protected_shard_sizes(meta, id, backend.member_ids())?)?;
            backend.flush_file(id)?;
        } else {
            backend.delete_shards(id)?;
        }
        meta.clear_cleanup(id)?;
    }
    for (id, path) in tail::files(dir, "tails", "tail")? {
        if meta
            .stat_id(id)
            .map_or(true, |entry| entry.size.is_multiple_of(size))
            || meta.get_small_pack_entry(id)?.is_some()
        {
            remove_if_present(&path)?;
        }
    }
    let dirty_files: BTreeSet<_> = dirty.keys().map(|&(id, _)| id).collect();
    for (id, path) in tail::files(dir, "stage", "stg")? {
        if !dirty_files.contains(&id) {
            remove_if_present(&path)?;
        }
    }
    for id in dirty_files {
        // A crash before publishing a destage batch can leave an unindexed
        // append at EOF. Recover that space before another transfer retries.
        backend.truncate_shards(id, &protected_shard_sizes(meta, id, backend.member_ids())?)?;
        backend.flush_file(id)?;
        let end = stage_end(dirty, id, size);
        let path = stage::path(dir, id);
        if fs::metadata(&path)?.len() < end {
            return Err(PoolError::InvalidPoolState(format!(
                "truncated stage file {}",
                path.display()
            )));
        }
        stage.trim(id, end)?;
        let mut gap = 0;
        for (&(_, idx), _) in dirty.range((id, 0)..=(id, u64::MAX)) {
            let offset = idx * size;
            if gap < offset {
                stage.punch(id, gap, offset);
            }
            gap = offset + size;
        }
    }
    if has_cleanups {
        meta.sync()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SIZE: usize = 4096;

    #[test]
    fn compression_override_preserves_files_written_with_earlier_codecs() {
        // Persist data across mounts to exercise decoding by the stored codec.
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: SIZE,
                compression: CompressionCodec::Zstd,
                cache_mode: CacheMode::WriteThrough,
                reserve_percent: 0,
                meta_dir: Some(dir.path().join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();

        let mut files = Vec::new();
        for (name, compression_override, codec, byte) in [
            ("zstd.bin", None, StoredCodec::Zstd, 0x41),
            ("lz4.bin", Some(CompressionCodec::Lz4), StoredCodec::Lz4, 0x42),
            ("raw.bin", Some(CompressionCodec::None), StoredCodec::Raw, 0x43),
        ] {
            let pool = PoolEngine::open_with_options(
                &roots,
                PoolOpenOptions { compression_override, ..Default::default() },
            )
            .unwrap();
            let id = pool.create_file(name, 0).unwrap().id;
            let data = vec![byte; 16 * SIZE];
            assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
            pool.flush_file(id).unwrap();
            let extent = pool.shared.state.lock().unwrap().extent(id, 0).unwrap();
            assert_eq!(extent.codec, codec);
            pool.shutdown().unwrap();
            files.push((id, data));
        }

        let pool = PoolEngine::open(&roots).unwrap();
        for (id, expected) in files {
            let mut read = vec![0; expected.len()];
            assert_eq!(pool.read_at(id, 0, &mut read).unwrap(), expected.len());
            assert_eq!(read, expected);
        }
        pool.shutdown().unwrap();
    }

    #[test]
    fn raid5_capacity_matches_uncompressed_placement() {
        let slot = (SIZE + STRIPE_HEADER_LEN) as u64;
        // Leave room for the per-file shard hint, without adding a stripe slot.
        let hint_room = 128;
        for (mode, slots, expected) in [
            (CacheMode::WriteThrough, &[3, 3][..], 3),
            (CacheMode::WriteThrough, &[2, 2, 2][..], 4),
            (CacheMode::WriteThrough, &[1, 3, 4][..], 4),
            (CacheMode::WriteThrough, &[0, 3, 3][..], 3),
            (CacheMode::WriteBack, &[0, 3, 3][..], 3),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let roots: Vec<_> = (0..slots.len())
                .map(|id| dir.path().join(format!("member{id}")))
                .collect();
            PoolEngine::init(
                &roots,
                PoolInitOptions {
                    stripe_size: SIZE,
                    raid_mode: RaidMode::Raid5,
                    cache_mode: mode,
                    compression: CompressionCodec::None,
                    reserve_percent: 0,
                    meta_dir: Some(dir.path().join("ssd")),
                    ..PoolInitOptions::default()
                },
            )
            .unwrap();
            let pool = PoolEngine::open(&roots).unwrap();
            let members = pool
                .members
                .iter()
                .zip(slots)
                .map(|((id, root, state), &slots)| MemberSpace {
                    member_id: *id,
                    state: *state,
                    root: root.clone(),
                    total_bytes: 6 * slot,
                    free_bytes: (slots + 1) * slot + hint_room,
                    reserved_bytes: slot,
                    usable_total_bytes: 5 * slot,
                    usable_free_bytes: slots * slot + hint_room,
                })
                .collect();
            let volume = volume_from_members_for_raid(members, RaidMode::Raid5, SIZE as u64);
            assert_eq!(
                volume.physical_usable_total_bytes,
                5 * slot * slots.len() as u64
            );
            assert_eq!(
                volume.physical_usable_free_bytes,
                slots.iter().sum::<u64>() * slot + hint_room * slots.len() as u64
            );
            assert_eq!(
                volume.effective_total_bytes,
                (5 * SIZE * (slots.len() - 1)) as u64
            );
            assert_eq!(volume.effective_free_bytes, (expected * SIZE) as u64);
            {
                let mut placement = pool.shared.placement.lock().unwrap();
                placement.capacity.refresh(&active_free(&volume));
                // Keep the synthetic capacities for the duration of the test.
                placement.refreshed_at = Some(Instant::now() + Duration::from_secs(60));
            }
            let id = pool.create_file("capacity.bin", 0).unwrap().id;
            let data = vec![0x5a; volume.effective_free_bytes as usize];
            assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len(), "{slots:?}");
            pool.drain_cache().unwrap();
            if mode == CacheMode::WriteThrough {
                assert!(
                    matches!(
                        pool.write_at(id, data.len() as u64, &data[..SIZE]),
                        Err(PoolError::OutOfSpace(_))
                    ),
                    "{slots:?}"
                );
            }
            pool.shutdown().unwrap();
        }
    }

    fn staged_pool(dir: &Path) -> PoolEngine {
        staged_pool_with_codec(dir, CompressionCodec::None)
    }

    fn staged_pool_with_codec(dir: &Path, compression: CompressionCodec) -> PoolEngine {
        let roots = [dir.join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: SIZE,
                compression,
                reserve_percent: 0,
                meta_dir: Some(dir.join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap()
    }

    // A folder mount point can remain accessible after its member volume is detached.
    #[test]
    fn volume_space_detects_a_detached_member_with_an_empty_mount_folder() {
        let dir = tempfile::tempdir().unwrap();
        let pool = staged_pool(dir.path());
        assert!(pool.volume_space().is_ok());
        let (id, root, _) = &pool.members[0];
        let detached = dir.path().join("detached");

        // Release the manifest handle so Windows permits moving the fixture directory.
        drop(pool.lifecycle.lock().unwrap().member_locks.pop().unwrap());
        fs::rename(root, &detached).unwrap();
        fs::create_dir(root).unwrap();
        let result = pool.volume_space();
        let faulted = pool.is_faulted();

        fs::remove_dir(root).unwrap();
        fs::rename(detached, root).unwrap();
        pool.lifecycle
            .lock()
            .unwrap()
            .member_locks
            .push(hold_manifest(&root.join(MANIFEST_NAME)).unwrap());
        pool.shutdown_with_mode(false).unwrap();
        assert!(matches!(
            result,
            Err(PoolError::MemberDisconnected { member_index, source })
                if member_index == *id as usize && source.kind() == std::io::ErrorKind::NotConnected
        ));
        assert!(faulted);
    }

    fn snapshot_batch(pool: &PoolEngine) -> DestageBatch {
        let mut state = pool.shared.state.lock().unwrap();
        pool.shared
            .select_batch(&mut state, true)
            .unwrap()
            .0
            .unwrap()
    }

    #[test]
    fn parallel_destage_encoding_matches_sequential_failure_streak() {
        let mut seed = 0x5347_9fad_u32;
        let noisy: Vec<_> = (0..SIZE)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 17;
                seed ^= seed << 5;
                seed as u8
            })
            .collect();
        let zero = vec![0; SIZE];
        let compressible = vec![7; SIZE];
        let data = [
            &noisy,
            &zero,
            &compressible,
            &noisy,
            &noisy,
            &zero,
            &noisy,
            &noisy,
            &compressible,
            &zero,
        ]
        .into_iter()
        .flat_map(|stripe| stripe.iter().copied())
        .collect::<Vec<_>>();

        for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
            let dir = tempfile::tempdir().unwrap();
            let pool = staged_pool_with_codec(dir.path(), codec);
            let mut sequential_failures = 1;
            let (stripes, []) = data.as_chunks::<SIZE>() else {
                unreachable!("the fixture contains only full stripes");
            };
            let serial: Vec<_> = stripes
                .iter()
                .map(|stripe| {
                    compress::encode(
                        stripe,
                        codec,
                        pool.shared.compression_level,
                        false,
                        &mut sequential_failures,
                    )
                    .unwrap()
                })
                .collect();
            assert!(matches!(serial[2].0, StoredCodec::Lz4 | StoredCodec::Zstd));
            assert_eq!(serial[8].0, StoredCodec::Raw);
            assert_eq!(serial[9].0, StoredCodec::Zero);
            assert_eq!(sequential_failures, 4);

            let mut parallel_failures = 1;
            let parallel = pool
                .shared
                .encode_destage(&data, false, &mut parallel_failures)
                .unwrap();
            assert_eq!(parallel, serial);
            assert_eq!(parallel_failures, sequential_failures);
        }
    }

    #[test]
    fn overwrite_during_destage_keeps_the_new_generation_dirty() {
        let dir = tempfile::tempdir().unwrap();
        let pool = staged_pool(dir.path());
        let id = pool.create_file("change", 0).unwrap().id;
        let original = vec![1; SIZE];
        pool.write_at(id, 0, &original).unwrap();
        let old_batch = snapshot_batch(&pool);

        let latest = vec![2; SIZE];
        pool.write_at(id, 0, &latest).unwrap();
        pool.shared.transfer_batch(old_batch).unwrap();
        assert_eq!(pool.stats().pending_dirty_stripes, 1);
        let mut result = vec![0; SIZE];
        pool.read_at(id, 0, &mut result).unwrap();
        assert_eq!(result, latest);
        let shard = crate::io::shard_path(&pool.members[0].1, id);
        pool.drain_cache().unwrap();
        let mut stored = fs::read(&shard).unwrap();
        let last_stripe = stored.len() - SIZE;
        pool.shared.payload_mask.unwrap().apply(
            DOMAIN_STRIPE,
            id,
            0,
            0,
            &mut stored[last_stripe..],
        );
        assert_eq!(stored[last_stripe..], latest);
        pool.read_at(id, 0, &mut result).unwrap();
        assert_eq!(result, latest);
        assert_eq!(pool.stats().pending_dirty_stripes, 0);
    }

    #[test]
    fn delete_waits_for_a_dispatched_batch_then_removes_its_shard() {
        let dir = tempfile::tempdir().unwrap();
        let pool = staged_pool(dir.path());
        let id = pool.create_file("deleted", 0).unwrap().id;
        pool.write_at(id, 0, &vec![1; SIZE]).unwrap();
        let batch = snapshot_batch(&pool);
        thread::scope(|scope| {
            let delete = scope.spawn(|| pool.delete_path("deleted"));
            let deadline = Instant::now() + Duration::from_secs(5);
            while pool.stat_id(id).is_ok() && Instant::now() < deadline {
                thread::yield_now();
            }
            let pending_delete = !delete.is_finished();
            let already_removed = matches!(pool.stat_id(id), Err(PoolError::NotFound));
            pool.shared.transfer_batch(batch).unwrap();
            delete.join().unwrap().unwrap();
            assert!(pending_delete && already_removed);
        });
        assert!(!crate::io::shard_path(&pool.members[0].1, id).exists());
        assert!(!stage::path(&pool.shared.meta_dir, id).exists());
        assert_eq!(pool.stats().pending_dirty_stripes, 0);
    }

    #[cfg(windows)]
    #[test]
    fn destaging_an_earlier_stripe_preserves_the_later_stage_extent() {
        use crate::mask::DOMAIN_STAGE;
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_SPARSE_FILE;

        let dir = tempfile::tempdir().unwrap();
        let pool = staged_pool(dir.path());
        let id = pool.create_file("punched", 0).unwrap().id;
        pool.write_at(id, 0, &vec![1; SIZE]).unwrap();
        pool.flush_file(id).unwrap();
        let batch = snapshot_batch(&pool);
        pool.write_at(id, SIZE as u64, &vec![2; SIZE]).unwrap();
        pool.shared.transfer_batch(batch).unwrap();
        pool.flush_file(id).unwrap();
        let mut cached = vec![0; SIZE];
        pool.read_at(id, 0, &mut cached).unwrap();
        assert_eq!(cached, vec![1; SIZE]);
        assert_eq!(pool.stats().clean_cache_hits, 1);
        {
            let mut state = pool.shared.state.lock().unwrap();
            assert_eq!(pool.shared.evict_clean(&mut state).unwrap(), Some((id, 0)));
        }
        let path = stage::path(&pool.shared.meta_dir, id);
        let metadata = fs::metadata(&path).unwrap();
        assert_eq!(metadata.len(), (SIZE * 2) as u64);
        let mut data = fs::read(path).unwrap();
        if metadata.file_attributes() & FILE_ATTRIBUTE_SPARSE_FILE != 0 {
            assert!(data[..SIZE].iter().all(|&byte| byte == 0));
        }
        pool.shared.payload_mask.unwrap().apply(
            DOMAIN_STAGE,
            id,
            0,
            SIZE as u64,
            &mut data[SIZE..],
        );
        assert!(data[SIZE..].iter().all(|&byte| byte == 2));
        pool.drain_cache().unwrap();
    }

    // Contract: only roots marked USB 3 use the configured 25% limiter, for both reads and
    // writes; backend shutdown must wake a USB 3 worker while it is waiting through a throttle.
    #[test]
    fn usb_speed_limit_targets_flagged_reads_and_writes_and_shutdown_interrupts_pause() {
        use crate::io::SpeedLimitTestEvent;

        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        enum Observed {
            Read,
            Write,
            Throttle(Duration),
        }

        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("usb3-member"), dir.path().join("unflagged-member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: SIZE,
                reserve_percent: 0,
                meta_dir: Some(dir.path().join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                usb_speed_limit_percent_override: Some(25),
                usb3_member_roots: [roots[0].clone()].into_iter().collect(),
                usb_speed_full_grace_ms_override: Some(20),
                usb_speed_ramp_ms_override: Some(30),
                usb_speed_cool_delay_ms_override: Some(0),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();

        let file_id = 0x8175;
        let seed = Arc::new(vec![0x31]);
        for member in 0..roots.len() {
            pool.shared
                .backend
                .write_owned(
                    file_id,
                    &[crate::layout::DiskWriteOp {
                        disk_idx: member,
                        shard_offset: 0,
                        buf_offset: 0,
                        len: 1,
                    }],
                    Arc::clone(&seed),
                )
                .unwrap();
        }

        let observations = Arc::new(Mutex::new(Vec::<(usize, Observed)>::new()));
        let artificial_io_delay = Arc::new(Mutex::new(Duration::from_millis(100)));
        let (pause_sender, pause_receiver) = std::sync::mpsc::channel();
        let hook_observations = Arc::clone(&observations);
        let hook_delay = Arc::clone(&artificial_io_delay);
        *pool.shared.backend.speed_limit_test_hook.lock().unwrap() = Some(Arc::new(
            move |member, event| match event {
                SpeedLimitTestEvent::Read => {
                    hook_observations
                        .lock()
                        .unwrap()
                        .push((member, Observed::Read));
                    let delay = *hook_delay.lock().unwrap();
                    std::thread::sleep(delay);
                }
                SpeedLimitTestEvent::Write => {
                    hook_observations
                        .lock()
                        .unwrap()
                        .push((member, Observed::Write));
                    let delay = *hook_delay.lock().unwrap();
                    std::thread::sleep(delay);
                }
                SpeedLimitTestEvent::Throttle(delay) => {
                    hook_observations
                        .lock()
                        .unwrap()
                        .push((member, Observed::Throttle(delay)));
                    let _ = pause_sender.send((member, delay));
                }
            },
        ));
        let take_observations = || std::mem::take(&mut *observations.lock().unwrap());

        for (member, kind, should_throttle) in [
            (1, Observed::Write, false),
            (0, Observed::Write, true),
            (1, Observed::Read, false),
            (0, Observed::Read, true),
        ] {
            observations.lock().unwrap().clear();
            match kind {
                Observed::Write => pool
                    .shared
                    .backend
                    .write_owned(
                        file_id,
                        &[crate::layout::DiskWriteOp {
                            disk_idx: member,
                            shard_offset: 1,
                            buf_offset: 0,
                            len: 1,
                        }],
                        Arc::new(vec![0x72]),
                    )
                    .unwrap(),
                Observed::Read => {
                    let mut data = [0];
                    pool.shared
                        .backend
                        .execute_reads(
                            file_id,
                            &[crate::layout::DiskReadOp {
                                disk_idx: member,
                                shard_offset: 0,
                                buf_offset: 0,
                                len: 1,
                            }],
                            &mut data,
                        )
                        .unwrap();
                    assert_eq!(data, [0x31]);
                }
                Observed::Throttle(_) => unreachable!(),
            }

            let observed = take_observations();
            assert!(observed.contains(&(member, kind)));
            let pauses: Vec<_> = observed
                .iter()
                .filter_map(|(observed_member, event)| match event {
                    Observed::Throttle(delay) if *observed_member == member => Some(*delay),
                    _ => None,
                })
                .collect();
            if should_throttle {
                assert_eq!(pauses.len(), 1);
                assert!(!pauses[0].is_zero());
                assert_eq!(
                    pause_receiver
                        .recv_timeout(Duration::from_secs(2))
                        .unwrap(),
                    (member, pauses[0])
                );
            } else {
                assert!(pauses.is_empty(), "unflagged member {member} was throttled");
                assert!(pause_receiver.try_recv().is_err());
            }
        }

        // A long modeled write makes the next USB 3 pause much longer than the shutdown bound,
        // so this synchronization proves shutdown interrupts the wait instead of racing it.
        *artificial_io_delay.lock().unwrap() = Duration::from_millis(250);
        let shutdown_backend = Arc::clone(&pool.shared);
        let write_in_flight = std::thread::spawn(move || {
            shutdown_backend.backend.write_owned(
                file_id,
                &[crate::layout::DiskWriteOp {
                    disk_idx: 0,
                    shard_offset: 2,
                    buf_offset: 0,
                    len: 1,
                }],
                Arc::new(vec![0x84]),
            )
        });

        let (member, pending_pause) = pause_receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("USB 3 worker should announce its throttle pause");
        assert_eq!(member, 0);
        assert!(pending_pause >= Duration::from_millis(500));
        let shutdown_started = Instant::now();
        pool.shutdown_with_mode(false).unwrap();
        let shutdown_elapsed = shutdown_started.elapsed();
        assert!(
            shutdown_elapsed < Duration::from_millis(250),
            "shutdown took {shutdown_elapsed:?} while interrupting a {pending_pause:?} pause"
        );
        write_in_flight.join().unwrap().unwrap();
    }
}
