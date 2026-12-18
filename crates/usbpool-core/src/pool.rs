use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Condvar, LockResult, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use lru::LruCache;
use uuid::Uuid;

use crate::compress::{self, CompressAdaptiveState, StoredCodec};
use crate::config::{
    validate_geometry, validate_ram_cache, validate_speed_limit_percent, validate_stage_cache,
    validate_v3, APP_DATA_DIR, DEFAULT_MEMBER_IO_TIMEOUT_MS, DEFAULT_MEMBER_PROBE_TIMEOUT_MS, FORMAT_VERSION, MAX_PACK_REPLICATION, MIN_PACK_REPLICATION,
};
use crate::device_id::{inspect_member_devices_with_overrides, resolve_member_identity};
use crate::error::member_io;
use crate::io::{
    member_io_with_context, member_timeout, rename_durable, shard_path, CompactRange, DiskBackend,
    FsDiskBackend, IoFlightSnapshot, PendingIo, PoolFaultInfo, UsbSpeedLimitConfig,
};
use crate::layout::{DiskReadOp, DiskWriteOp};
use crate::mask::{PayloadMask, DOMAIN_STRIPE};
use crate::meta::{
    now_ns, remove_if_present, require_file, CachedMetaUsageSummary, FileEntry, FileTier,
    LocalTailMeta, MetaPhysicalUsage, MetaStore, NodeKind, SsdUndo, StripeExtent, DB_NAME,
};
use crate::parity::{self, Group};
use crate::placement::CapacityPlacement;
use crate::shard_frame::{self, FileHint, STRIPE_HEADER_LEN};
use crate::stage::{self, CleanStageEntry, DirtyEntry, DirtyLocation, StageReadOutcome, StageStore, StripeKey};
use crate::recovery_log::{
    self, DirectoryState, FileState as RecoveryFileState, Operation as RecoveryOperation,
    Record as RecoveryRecord, RenameState as RecoveryRenameState, StateMetadata,
};
use crate::stats::{
    duration_us, CodecCompressionStatsSnapshot, MetadataCostStats, PoolCostStats, PoolStatsSnapshot,
};
use crate::tail::{self, TailCache};
use crate::{
    AutoTierConfig, CacheMode, CompressionCodec, DeviceFaultDomainReport, MemberDeviceIdentity, PoolFormat,
    MemberRecord, MemberState, PoolError, PoolInitOptions, PoolManifest, PoolOpenOptions, RaidMode,
    Result,
};

#[path = "pool_delete.rs"]
mod delete;

#[path = "pool_packs.rs"]
mod packs;
pub use packs::{PackProtectionStatus, PackReReplicationReport};

#[path = "pool_scrub.rs"]
mod scrub;
pub use scrub::{ScrubMode, ScrubOptions, ScrubReport};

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
    BeforeWriteCompression(u64),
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
const SPACE_RESERVATION_TTL: Duration = Duration::from_secs(30);
const MAX_SHARD_HINT_BYTES: u64 = (shard_frame::HINT_MIN + u16::MAX as usize) as u64;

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
    /// The legacy effective free space, before write reservations and first-shard hints.
    pub theoretical_free_bytes: u64,
    /// Remaining physical bytes held for outstanding writes.
    pub reserved_write_bytes: u64,
    /// Uncompressed logical bytes estimated to fit for a new file with the largest hint.
    pub conservative_writable_bytes: u64,
    pub physical_usable_total_bytes: u64,
    pub physical_usable_free_bytes: u64,
    pub reserved_total_bytes: u64,
    pub members: Vec<MemberSpace>,
}

#[derive(Default)]
struct SpaceReservationLedger {
    next_id: u64,
    entries: BTreeMap<u64, SpaceReservation>,
}

struct SpaceReservation {
    file_id: Option<u64>,
    expires_at: Instant,
    logical_bytes: u64,
    member_bytes: BTreeMap<u32, u64>,
}

impl SpaceReservationLedger {
    fn expire(&mut self) {
        let now = Instant::now();
        self.entries.retain(|_, entry| entry.expires_at > now);
    }

    fn held_bytes(&self, except: Option<u64>, writing_file: Option<u64>) -> BTreeMap<u32, u64> {
        let mut held = BTreeMap::<u32, u64>::new();
        for (&id, entry) in &self.entries {
            if Some(id) != except && (writing_file.is_none() || entry.file_id != writing_file) {
                for (&member, &bytes) in &entry.member_bytes {
                    let total = held.entry(member).or_default();
                    *total = total.saturating_add(bytes);
                }
            }
        }
        held
    }

    fn consume_written(&mut self, id: u64, before: u64, mut written: BTreeMap<u32, u64>) {
        self.expire();
        for (_, entry) in self
            .entries
            .range_mut(..before)
            .filter(|(_, entry)| entry.file_id == Some(id))
        {
            for (member, bytes) in &mut entry.member_bytes {
                if let Some(left) = written.get_mut(member) {
                    let consumed = (*left).min(*bytes);
                    *left -= consumed;
                    *bytes -= consumed;
                }
            }
        }
    }
}

/// A temporary claim against the pool's remaining space. Dropping the guard cancels the claim.
#[derive(Debug)]
pub struct SpaceReservationGuard {
    pool: Weak<Shared>,
    v5: Option<Weak<Mutex<SpaceReservationLedger>>>,
    id: u64,
    file_id: Option<u64>,
    logical_bytes: u64,
    physical_bytes: u64,
}

impl SpaceReservationGuard {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }

    pub fn physical_bytes(&self) -> u64 {
        self.physical_bytes
    }

    /// Retire the claim after the caller has committed its write.
    pub fn commit(self) {}

    /// Cancel the claim before writing.
    pub fn release(self) {}
}

impl Drop for SpaceReservationGuard {
    fn drop(&mut self) {
        if let Some(ledger) = self.v5.as_ref().and_then(Weak::upgrade) {
            ledger.lock().unwrap().entries.remove(&self.id);
        }
        if let Some(pool) = self.pool.upgrade() {
            let mut ledger = pool.space_reservations.lock().unwrap();
            ledger.expire();
            ledger.entries.remove(&self.id);
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolInfo {
    pub manifest: PoolManifest,
    pub members: Vec<MemberSpace>,
    pub device_topology: DeviceFaultDomainReport,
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

#[derive(Clone, Copy, Debug)]
pub struct ShutdownOptions {
    pub drain: bool,
    pub require_usb_backup: bool,
}

impl Default for ShutdownOptions {
    fn default() -> Self {
        Self {
            drain: true,
            require_usb_backup: false,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ShutdownReport {
    pub v5_pending_stripes: Option<u64>,
    pub local_synced: bool,
    pub backup_generation: Option<u64>,
    pub snapshot_replicas: usize,
    pub delta_replicas: usize,
    pub member_errors: Vec<crate::MemberBackupError>,
    pub portable_ready: bool,
}

impl ShutdownReport {
    pub fn backup_warning(&self) -> Option<String> {
        if let Some(pending) = self.v5_pending_stripes {
            return (pending != 0).then(|| format!("{pending} v5 stripes remain in local WriteBack storage"));
        }
        if self.portable_ready && self.member_errors.is_empty() {
            return None;
        }
        let mut message = if self.portable_ready {
            "USB metadata backup completed with member errors".to_owned()
        } else {
            "Latest metadata generation has no verified USB backup".to_owned()
        };
        for error in &self.member_errors {
            message.push_str(&format!(". {error}"));
        }
        Some(message)
    }

    fn from_publications(
        local_generation: u64,
        snapshot: &crate::meta_backup::SnapshotPublishReport,
        delta: crate::meta_backup::DeltaPublishReport,
    ) -> Self {
        let mut member_errors = snapshot.member_errors.clone();
        member_errors.extend(delta.member_errors);
        Self {
            v5_pending_stripes: None,
            local_synced: false,
            backup_generation: snapshot.latest_verified_generation.max(delta.generation),
            snapshot_replicas: snapshot.latest_verified_replicas,
            delta_replicas: delta.replicas,
            member_errors,
            portable_ready: snapshot.latest_verified_generation == Some(local_generation)
                || delta.generation == Some(local_generation),
        }
    }

    fn require_portable(self, required: bool) -> Result<Self> {
        if required && !self.portable_ready {
            return Err(PoolError::InvalidPoolState(
                self.backup_warning()
                    .expect("missing USB backup has a warning"),
            ));
        }
        Ok(self)
    }
}

/// Pool open options carrying an explicit read-only access setting.
#[derive(Clone, Debug)]
pub struct PoolOpenAccess {
    options: PoolOpenOptions,
    read_only: bool,
}

impl PoolOpenOptions {
    /// Select access independently of whether missing members are allowed.
    pub fn with_read_only(self, read_only: bool) -> PoolOpenAccess {
        PoolOpenAccess { options: self, read_only }
    }
}

impl From<PoolOpenOptions> for PoolOpenAccess {
    fn from(options: PoolOpenOptions) -> Self {
        options.with_read_only(false)
    }
}

/// An open pool. Share one engine between callers. Call [Self::shutdown]
/// to drain explicitly and observe any final errors.
pub(crate) struct LegacyPoolEngine {
    manifest: PoolManifest,
    members: Vec<MemberRoot>,
    shared: Arc<Shared>,
    lifecycle: Mutex<Lifecycle>,
}

#[path = "pool_engine.rs"]
mod engine;
pub use engine::PoolEngine;

struct Lifecycle {
    worker: Option<JoinHandle<()>>,
    delete_worker: Option<JoinHandle<()>>,
    member_locks: Vec<Arc<fs::File>>,
    shutdown_error: Option<String>,
    shutdown_report: ShutdownReport,
}

struct Shared {
    pool_id: String,
    frame_pool: shard_frame::PoolFingerprint,
    meta_dir: PathBuf,
    payload_mask: Option<PayloadMask>,
    members: Vec<MemberRoot>,
    device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
    space_domains: BTreeMap<u32, u32>,
    shared_space_domains: BTreeSet<u32>,
    // Acquire before placement. Neither lock is held during member writes.
    space_reservations: Mutex<SpaceReservationLedger>,
    mode: CacheMode,
    raid_mode: RaidMode,
    pack_replication: u8,
    missing_members: BTreeSet<u32>,
    read_only: bool,
    ram_cap: u64,
    stage_cap: u64,
    unlocked_clean_read: bool,
    grace: Duration,
    pack_grace: Duration,
    pack_short_grace: bool,
    mutations: RwLock<()>,
    scrub: Mutex<()>,
    pack_loads: Arc<packs::PackLoads>,
    #[cfg(test)]
    pack_test_hook: Mutex<Option<packs::PackTestHook>>,
    #[cfg(test)]
    pack_candidate_page_size: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    maintenance_test_hook: Mutex<Option<MaintenanceTestHook>>,
    compression: CompressionCodec,
    compression_level: i32,
    reserve_percent: u8,
    placement: Mutex<PlacementState>,
    destage_batch_bytes: usize,
    destage_batch_stripes: usize,
    destage_bytes_per_sec: u64,
    cooldown: Duration,
    auto_tier: AutoTierConfig,
    reserved_usb_bytes: u64,
    stripe_size: u64,
    active_members: usize,
    backend: FsDiskBackend,
    member_locks: BTreeMap<usize, Weak<fs::File>>,
    faulted: Arc<AtomicBool>,
    cancel_compaction: Arc<AtomicBool>,
    destage_buffers: Mutex<Vec<Vec<u8>>>,
    // Acquire in this order before State, then release State for member I/O.
    recovery_log_lock: Mutex<()>,
    delete_backup_lock: Mutex<()>,
    batch_file_deletes: bool,
    group_delete_sync: bool,
    delete_batch_changed: Condvar,
    state: Mutex<State>,
    costs: PoolCostStats,
    metadata_costs: Arc<MetadataCostStats>,
    stats_refresh: Mutex<()>,
    space_snapshot: Mutex<SpaceSnapshotState>,
    stats_snapshot_refresh: Mutex<StatsRefreshState>,
    #[cfg(test)]
    member_probe_hook: Mutex<Option<Arc<dyn Fn(usize) + Send + Sync>>>,
    changed: Condvar,
}

#[derive(Default)]
struct SpaceSnapshotState {
    snapshot: Option<(Instant, VolumeSpace)>,
    refresh_in_flight: bool,
}

#[derive(Default)]
struct StatsRefreshState {
    last_refresh: Option<Instant>,
    refresh_in_flight: bool,
}

struct PlacementState {
    capacity: CapacityPlacement,
    hub_groups: BTreeMap<u32, u32>,
    last_hub: Option<u32>,
    refreshed_at: Option<Instant>,
    pack_write_pending: bool,
    stripe_writes_pending: usize,
    space_revision: u64,
    shared_bytes_pending: BTreeMap<u32, u64>,
    shard_append_offsets: HashMap<(u64, usize), u64>,
    shard_offsets_epoch: u64,
    #[cfg(debug_assertions)]
    test_space: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct StatsQueueKey {
    write_gen: u64,
    dirty_stripes: usize,
    destaged_stripes: usize,
    dirty_tails: usize,
    tail_revision: u64,
}

struct CachedMetaStats {
    usage_rev: (u64, u64),
    physical_rev: u64,
    queue_key: StatsQueueKey,
    summary: CachedMetaUsageSummary,
    physical: MetaPhysicalUsage,
    pending_tail_bytes: u64,
    pending_drain_bytes: u64,
    hot_tier_bytes: u64,
}

struct State {
    meta: Option<MetaStore>,
    dirty: BTreeMap<StripeKey, DirtyEntry>,
    dirty_scheduler: DirtyScheduler,
    dirty_candidates_visited: u64,
    dirty_selection_lock_time: Duration,
    recovery_pending: BTreeSet<u64>,
    directory_recovery_pending: VecDeque<(u64, RecoveryOperation)>,
    // Implicit publications are queued under State and written outside it.
    recovery_ready: BTreeSet<u64>,
    // An explicit flush publishes its own record after draining file data.
    explicit_recovery: BTreeSet<u64>,
    durable_recovery: HashMap<u64, DurableRecoveryEntry>,
    recovery_revisions: HashMap<u64, u64>,
    ram_dirty: BTreeMap<StripeKey, Vec<u8>>,
    ram_clean: LruCache<StripeKey, Vec<u8>>,
    ram_clean_keys: BTreeSet<StripeKey>,
    stage: StageStore,
    rescue_undo: BTreeMap<(u64, i64), SsdUndo>,
    clean_cache: LruCache<StripeKey, CleanStageEntry>,
    raid5_cache: LruCache<StripeKey, (StripeExtent, Vec<u8>)>,
    raid5_cache_bytes: u64,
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
    concurrent_writes: HashMap<u64, usize>,
    pending_deletes: BTreeSet<u64>,
    durable_pending_deletes: BTreeSet<u64>,
    delete_publication_pending: bool,
    delete_batch: Option<delete::DeleteBatch>,
    pending_files: BTreeMap<u64, PendingFile>,
    // New stripes are written to stage immediately. Overwrites of indexed
    // stripes remain in memory until a durable undo record protects them.
    pending_stripes: BTreeMap<StripeKey, Option<Vec<u8>>>,
    // Keep each key until publication cleanup. Its flag tracks whether the
    // transferred stripe still counts toward the first successful publish.
    destaged: BTreeMap<StripeKey, bool>,
    destaged_stage: BTreeMap<StripeKey, Option<CleanStageEntry>>,
    pending_extents: BTreeMap<StripeKey, StripeExtent>,
    pending_parity: Vec<Group>,
    compact: BTreeMap<(u64, usize), Option<u64>>,
    compacting: Option<(u64, Arc<AtomicBool>)>,
    parity_compacting: bool,
    parity_reclaim_needed: bool,
    compaction_failed: Option<u64>,
    compress_states: HashMap<u64, CompressAdaptiveState>,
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
    data_epoch: HashMap<u64, u64>,
    stats: PoolStatsSnapshot,
    cached_meta_stats: Option<CachedMetaStats>,
    physical_stats_rev: u64,
    tail_stats_rev: u64,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum DirtyClass {
    Hot,
    Protected,
    SoftBypass,
    Bypass,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum DirtyBucket {
    Stage,
    RamProtected,
    RamSoftBypass,
    RamBypass,
}

impl DirtyBucket {
    const ALL: [Self; 4] = [Self::Stage, Self::RamProtected, Self::RamSoftBypass, Self::RamBypass];

    fn is_bypass(self, soft_bypass: bool, hard_bypass: bool) -> bool {
        match self {
            Self::Stage => false,
            Self::RamProtected => hard_bypass,
            Self::RamSoftBypass => hard_bypass || soft_bypass,
            Self::RamBypass => true,
        }
    }
}

impl DirtyClass {
    fn bucket(self, location: DirtyLocation) -> Option<DirtyBucket> {
        use DirtyBucket::*;
        match (self, location) {
            (Self::Hot, _) => None,
            (_, DirtyLocation::Stage) => Some(Stage),
            (Self::Protected, DirtyLocation::Ram) => Some(RamProtected),
            (Self::SoftBypass, DirtyLocation::Ram) => Some(RamSoftBypass),
            (Self::Bypass, DirtyLocation::Ram) => Some(RamBypass),
        }
    }

    fn is_bypass(self, soft_bypass: bool, hard_bypass: bool) -> bool {
        self.bucket(DirtyLocation::Ram)
            .is_some_and(|bucket| bucket.is_bypass(soft_bypass, hard_bypass))
    }
}

// Each file supplies its oldest stripe per location. Keeping ages indexed
// within the file also makes advancing a long sequential file logarithmic.
type DirtyFrontier = (Instant, u64, u64, u64); // age, file ID, stripe index, revision

struct DirtyFile {
    ages: [BTreeSet<(Instant, u64)>; 2],
    class: DirtyClass,
    frontier_rev: u64,
}

impl DirtyFile {
    fn ages_mut(&mut self, location: DirtyLocation) -> &mut BTreeSet<(Instant, u64)> {
        &mut self.ages[usize::from(location == DirtyLocation::Stage)]
    }

    fn frontiers(
        &self,
        id: u64,
    ) -> impl Iterator<Item = (DirtyBucket, DirtyFrontier, usize)> + '_ {
        [DirtyLocation::Ram, DirtyLocation::Stage].into_iter().zip(&self.ages)
            .filter_map(move |(location, ages)| {
                let bucket = self.class.bucket(location)?;
                let &(since, stripe) = ages.first()?;
                Some((bucket, (since, id, stripe, self.frontier_rev), ages.len()))
            })
    }
}

#[derive(Default)]
struct DirtyScheduler {
    files: HashMap<u64, DirtyFile>,
    frontiers: [BTreeSet<DirtyFrontier>; DirtyBucket::ALL.len()],
    counts: [usize; DirtyBucket::ALL.len()],
    next_rev: u64,
}

impl DirtyScheduler {
    fn update(&mut self, id: u64, class: DirtyClass, change: impl FnOnce(&mut DirtyFile)) {
        let file = self.files.entry(id).or_insert_with(|| DirtyFile {
            ages: Default::default(),
            class,
            frontier_rev: 0,
        });
        for (bucket, frontier, count) in file.frontiers(id) {
            self.frontiers[bucket as usize].remove(&frontier);
            self.counts[bucket as usize] -= count;
        }
        change(file);
        if file.ages.iter().all(BTreeSet::is_empty) {
            self.files.remove(&id);
            return;
        }
        self.next_rev = self.next_rev.wrapping_add(1);
        file.frontier_rev = self.next_rev;
        file.class = class;
        for (bucket, frontier, count) in file.frontiers(id) {
            self.frontiers[bucket as usize].insert(frontier);
            self.counts[bucket as usize] += count;
        }
    }

    fn is_empty(&self) -> bool {
        self.frontiers.iter().all(BTreeSet::is_empty)
    }

    fn bypass_count(&self, soft_bypass: bool, hard_bypass: bool) -> usize {
        DirtyBucket::ALL.into_iter()
            .filter(|bucket| bucket.is_bypass(soft_bypass, hard_bypass))
            .map(|bucket| self.counts[bucket as usize])
            .sum()
    }

    fn oldest(
        &mut self,
        bucket: DirtyBucket,
        dirty: &BTreeMap<StripeKey, DirtyEntry>,
        visited: &mut u64,
    ) -> Option<DirtyFrontier> {
        let frontiers = &mut self.frontiers[bucket as usize];
        while let Some(&(since, id, stripe, rev)) = frontiers.first() {
            *visited += 1;
            if self.files.get(&id).is_some_and(|file| {
                file.frontier_rev == rev && dirty.get(&(id, stripe)).is_some_and(|entry| {
                    entry.dirty_since == since && file.class.bucket(entry.location) == Some(bucket)
                })
            }) {
                return Some((since, id, stripe, rev));
            }
            frontiers.pop_first();
        }
        None
    }
}

#[derive(PartialEq, Eq)]
struct RecoveryStateFingerprint {
    parent_id: u64,
    name: String,
    kind: NodeKind,
    path: String,
    size: u64,
    metadata: StateMetadata,
    tail_len: u64,
    local_tail: Option<LocalTailMeta>,
    packed_tail: Option<(u64, u64)>,
    zero_ranges: Vec<(u64, u64)>,
    has_lost_ranges: bool,
    data_rev: u64,
}

struct DurableRecoveryEntry {
    fingerprint: RecoveryStateFingerprint,
    // Latest successfully recorded generation for the fingerprint. Repairs
    // may leave earlier copies of this same state on other members.
    write_gen: u64,
    confirmed_members: BTreeSet<u32>,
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
    snapshot_attempted: bool,
    last_warning: Option<String>,
}

impl Default for MetadataBackupSchedule {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            snapshot_interval: META_BACKUP_INTERVAL,
            delta_interval: META_DELTA_INTERVAL,
            snapshot_tick: now,
            delta_tick: now,
            snapshot_attempted: false,
            last_warning: None,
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

struct ConcurrentFileWrite<'a> {
    shared: &'a Shared,
    file_id: u64,
    active: bool,
    _mutation: RwLockReadGuard<'a, ()>,
}

impl Drop for ConcurrentFileWrite<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.shared.state.lock().unwrap();
        if let Some(count) = state.concurrent_writes.get_mut(&self.file_id) {
            *count -= 1;
            if *count == 0 {
                state.concurrent_writes.remove(&self.file_id);
            }
        }
        self.shared.changed.notify_all();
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
                state.explicit_recovery.remove(&id);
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
            state.explicit_recovery.remove(&id);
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
        state.invalidate_physical_stats();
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
    fn stats_queue_key(&self) -> StatsQueueKey {
        StatsQueueKey {
            write_gen: self.write_gen,
            dirty_stripes: self.dirty.len(),
            destaged_stripes: self.destaged.len(),
            dirty_tails: self.tail_cache.dirty_count(),
            tail_revision: self.tail_stats_rev,
        }
    }

    fn queue_directory_state(&mut self, entry: &FileEntry) {
        self.directory_recovery_pending.push_back((entry.id, RecoveryOperation::DirCreate(
            DirectoryState {
                parent_id: entry.parent_id,
                name: if entry.id == 1 { String::new() } else { entry.name.clone() },
                metadata: StateMetadata::from(entry),
            },
        )));
    }

    fn invalidate_physical_stats(&mut self) {
        self.physical_stats_rev = self.physical_stats_rev.wrapping_add(1);
    }

    fn is_staged(&self, key: &StripeKey) -> bool {
        self.is_stage_dirty(key) || self.destaged_stage.contains_key(key)
    }

    fn is_stage_dirty(&self, key: &StripeKey) -> bool {
        self.dirty.get(key).is_some_and(|entry| entry.location == DirtyLocation::Stage)
    }

    fn has_ram_dirty(&self, id: u64) -> bool {
        self.ram_dirty.range((id, 0)..=(id, u64::MAX)).next().is_some()
    }

    fn put_dirty(
        &mut self,
        key: StripeKey,
        entry: DirtyEntry,
        ram_data: Option<Vec<u8>>,
        class: DirtyClass,
    ) {
        debug_assert_eq!(ram_data.is_some(), entry.location == DirtyLocation::Ram);
        let previous = self.dirty.insert(key, entry);
        if let Some(data) = ram_data {
            self.ram_dirty.insert(key, data);
        } else if previous.is_some_and(|old| old.location == DirtyLocation::Ram) {
            self.ram_dirty.remove(&key);
        }
        self.dirty_scheduler.update(key.0, class, |file| {
            if let Some(old) = previous {
                file.ages_mut(old.location).remove(&(old.dirty_since, key.1));
            }
            file.ages_mut(entry.location).insert((entry.dirty_since, key.1));
        });
    }

    fn remove_dirty(&mut self, key: StripeKey) -> (DirtyEntry, Option<Vec<u8>>) {
        let entry = self.dirty.remove(&key).unwrap();
        let class = self.dirty_scheduler.files[&key.0].class;
        self.dirty_scheduler.update(key.0, class, |file| {
            file.ages_mut(entry.location).remove(&(entry.dirty_since, key.1));
        });
        let data = (entry.location == DirtyLocation::Ram)
            .then(|| self.ram_dirty.remove(&key).unwrap());
        (entry, data)
    }

    fn remove_dirty_range(&mut self, id: u64, first: u64, stripe: u64) {
        let range = (id, first)..=(id, u64::MAX);
        while let Some((&key, _)) = self.dirty.range(range.clone()).next() {
            self.remove_dirty(key);
            self.stage.invalidate_verified_range(id, key.1 * stripe, stripe as usize, stripe as usize);
        }
    }

    fn remove_ram_clean(&mut self, key: StripeKey) {
        self.ram_clean.pop(&key);
        self.ram_clean_keys.remove(&key);
    }

    fn remove_ram_clean_range(&mut self, id: u64, first: u64) {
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

    fn remove_raid5_cache_entry(&mut self, key: StripeKey) {
        if let Some((_, data)) = self.raid5_cache.pop(&key) {
            self.raid5_cache_bytes -= data.len() as u64;
        }
    }

    fn invalidate_raid5_range(&mut self, id: u64, first: u64) {
        let keys: Vec<_> = self
            .raid5_cache
            .iter()
            .filter_map(|(&key, _)| (key.0 == id && key.1 >= first).then_some(key))
            .collect();
        for key in keys {
            self.remove_raid5_cache_entry(key);
        }
    }

    fn data_epoch(&self, id: u64) -> u64 {
        self.data_epoch.get(&id).copied().unwrap_or_default()
    }

    fn publish_data_change(&mut self, id: u64) {
        *self.data_epoch.entry(id).or_default() += 1;
        self.reads.pop(&id);
    }

    pub(super) fn is_file_mutating(&self, id: u64) -> bool {
        self.mutating_files.contains(&id) || self.concurrent_writes.contains_key(&id)
    }

    fn has_read_ahead(&self, id: u64, offset: u64, data_epoch: u64) -> bool {
        self.reads
            .peek(&id)
            .and_then(|read| read.ahead.as_ref())
            .is_some_and(|ahead| ahead.covers(offset, data_epoch))
    }

    fn checked_extent(&self, id: u64, idx: u64) -> Result<Option<StripeExtent>> {
        let extent = self.extent(id, idx);
        if extent.is_none() && self.meta().explicit_zero_coverage && !self.dirty.contains_key(&(id, idx))
            && !self.meta().stripe_has_loss(id, idx)
        {
            return Err(PoolError::InvalidPoolState(format!(
                "file {id} has an unexplained stripe mapping gap at stripe {idx}; rebuild candidate"
            )));
        }
        Ok(extent)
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

    fn compress_state(&self, entry: &FileEntry, extension_skip: bool) -> CompressAdaptiveState {
        self.compress_states.get(&entry.id).copied().unwrap_or_else(|| {
            CompressAdaptiveState::from_persisted_skip(entry.incompressible && !extension_skip)
        })
    }

    fn save_compress_state(&mut self, id: u64, state: CompressAdaptiveState) {
        if state == CompressAdaptiveState::default() {
            self.compress_states.remove(&id);
        } else {
            self.compress_states.insert(id, state);
        }
    }

    fn invalidate_recovery(&mut self, id: u64) {
        self.durable_recovery.remove(&id);
        *self.recovery_revisions.entry(id).or_default() += 1;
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
    data_epoch: u64,
    offset: u64,
    len: usize,
    data: Arc<Mutex<ReadAheadData>>,
}

impl ReadAhead {
    fn covers(&self, offset: u64, data_epoch: u64) -> bool {
        self.data_epoch == data_epoch && (self.offset..self.offset + self.len as u64).contains(&offset)
    }
}

enum ReadAheadData {
    Pending {
        read: PendingRead,
        cached_prefix: Vec<u8>,
    },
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
    extent: StripeExtent,
    framed_read: bool,
    frame_start: usize,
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
        let framed_read = extent.disk_offset >= STRIPE_HEADER_LEN as u64;
        let header_len = if framed_read { STRIPE_HEADER_LEN } else { 0 };
        let read_len = header_len + extent.stored_len;
        self.ops.push(DiskReadOp {
            disk_idx: extent.disk_idx,
            shard_offset: extent.disk_offset - header_len as u64,
            buf_offset: self.stored_bytes,
            len: read_len,
        });
        self.slices.push(ReadSlice {
            index,
            extent,
            framed_read,
            frame_start: self.stored_bytes,
            within,
            output_start,
            len,
        });
        self.stored_bytes += read_len;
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
    fn read_into(
        self,
        pool: &Shared,
        out: &mut [u8],
        mut cache_verified: impl FnMut(&ReadSlice, &[u8]),
    ) -> Result<()> {
        let mut stored = vec![0; self.plan.stored_bytes];
        self.io.read_into(&mut stored)?;
        let mut decoded = Vec::new();
        let mut shard_is_framed = BTreeMap::new();
        for slice in self.plan.slices {
            let header_len = if slice.framed_read { STRIPE_HEADER_LEN } else { 0 };
            let frame = &mut stored[slice.frame_start..][..header_len + slice.extent.stored_len];
            let mut verified = false;
            if slice.framed_read {
                shard_frame::check_frame_pool(frame, self.file_id, pool.frame_pool)?;
                match shard_frame::verify_extent_frame(
                    frame,
                    self.file_id,
                    slice.index,
                    slice.extent,
                    self.mask.is_some(),
                ) {
                    Ok(()) => verified = true,
                    Err(err) => {
                        if slice.extent.write_gen != 0 || shard_frame::has_stripe_prefix(frame) {
                            return Err(err.into());
                        }
                        let disk = slice.extent.disk_idx;
                        let framed = match shard_is_framed.entry(disk) {
                            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                *entry.insert(pool.shard_has_frame_prefix(self.file_id, disk)?)
                            }
                        };
                        if framed {
                            return Err(err.into());
                        }
                    }
                }
            }
            if !verified {
                if slice.extent.write_gen != 0 {
                    return Err(PoolError::InvalidPoolState("missing stripe frame header".into()));
                }
                pool.state.lock().unwrap().stats.legacy_unverified_reads += 1;
            }
            let input = &mut frame[header_len..];
            if let Some(mask) = &self.mask {
                mask.apply(DOMAIN_STRIPE, self.file_id, slice.index, 0, input);
            }
            let plain: &[u8] = if slice.extent.codec == StoredCodec::Raw && input.len() == self.stripe {
                input
            } else {
                decoded.resize(self.stripe, 0);
                compress::decompress_stripe(slice.extent.codec, input, self.stripe, &mut decoded)?;
                &decoded
            };
            out[slice.output_start..][..slice.len]
                .copy_from_slice(&plain[slice.within..][..slice.len]);
            if verified {
                cache_verified(&slice, plain);
            }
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

impl LegacyPoolEngine {
    /// Inspect the backing devices in input order for independent protection.
    pub fn inspect_member_devices(roots: &[PathBuf]) -> DeviceFaultDomainReport {
        pool_device_report(roots, &BTreeMap::new(), RaidMode::Raid0, 1)
    }

    pub fn init(member_roots: &[PathBuf], mut opts: PoolInitOptions) -> Result<PoolManifest> {
        if opts.format == PoolFormat::V5 {
            crate::config::validate_v5_geometry(member_roots.len(), opts.stripe_size, opts.raid_mode)?;
            if opts.force {
                return Err(PoolError::UnsupportedV5Operation("force-initialize v5 over an existing pool"));
            }
        }
        let requested_replication = opts.pack_replication;
        if !(MIN_PACK_REPLICATION..=MAX_PACK_REPLICATION).contains(&requested_replication) {
            return Err(PoolError::InvalidConfig(format!(
                "pack replication must be {MIN_PACK_REPLICATION}..={MAX_PACK_REPLICATION} (got {requested_replication})"
            )));
        }
        let effective_replication = if opts.raid_mode == RaidMode::Raid5 {
            MAX_PACK_REPLICATION
        } else {
            requested_replication
        };
        if usize::from(effective_replication) > member_roots.len() {
            return Err(PoolError::InvalidConfig(format!(
                "pack replication {effective_replication} requires at least {effective_replication} members (got {})",
                member_roots.len()
            )));
        }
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
        let pool_id = Uuid::new_v4().to_string();
        let meta_dir = opts.meta_dir.unwrap_or_else(|| default_meta_dir(&pool_id));
        let meta_dir = absolute_directory_path(&meta_dir)?;
        let member_paths = member_roots
            .iter()
            .enumerate()
            .map(|(idx, root)| absolute_directory_path(root).map_err(|err| member_io_with_context(idx, err)))
            .collect::<Result<Vec<_>>>()?;
        let prospective_meta = prospective_canonical_path(&meta_dir)?;
        let prospective_roots = collect_member_paths(&member_paths, |id, root| {
            prospective_canonical_path(root).map_err(|error| match error {
                PoolError::Io(source) => member_io_with_context(id, source),
                error => error,
            })
        })?;
        check_meta_dir_overlap(&prospective_meta, &prospective_roots)?;
        validate_device_fault_domains(
            &prospective_roots,
            &opts.device_identity_overrides,
            opts.raid_mode,
            effective_replication,
            opts.allow_shared_device_for_test,
        )?;

        let mut prior_pools = BTreeSet::new();
        for (idx, root) in prospective_roots.iter().enumerate() {
            if !root.try_exists().map_err(|err| member_io_with_context(idx, err))? {
                continue;
            }
            if let Some(pool_id) = preflight_init_owner(root, opts.force).map_err(|err| match err {
                PoolError::Io(source) => member_io_with_context(idx, source),
                err => err,
            })? {
                prior_pools.insert(pool_id);
            }
        }
        preflight_init_meta(&prospective_meta, opts.force, &prior_pools)?;

        for (idx, root) in member_paths.iter().enumerate() {
            fs::create_dir_all(root).map_err(|err| member_io_with_context(idx, err))?;
        }
        fs::create_dir_all(&meta_dir)?;
        let roots = resolve_roots(&member_paths, false)?;
        let meta_dir = resolve_meta_dir(&meta_dir, &roots)?;
        if !same_member_root(&meta_dir, &prospective_meta)
            || roots
                .iter()
                .zip(&prospective_roots)
                .any(|(actual, expected)| !same_member_root(actual, expected))
        {
            return Err(PoolError::InvalidConfig(
                "member or metadata path changed during initialization".into(),
            ));
        }
        let mut manifest = PoolManifest {
            format_version: opts.format as u32,
            pool_id,
            pool_name: opts.pool_name,
            member_id: 0,
            stripe_size: opts.stripe_size,
            raid_mode: opts.raid_mode,
            pack_replication: effective_replication,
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
            commit_schema: None,
            member_ids: None,
            genesis_sha256: None,
        };
        for (idx, root) in roots.iter().enumerate() {
            prepare_root(root, opts.force).map_err(|err| member_io_with_context(idx, err))?;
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
        if opts.format == PoolFormat::V5 {
            crate::commit_v5::initialize(&mut manifest, &roots)?;
            return Ok(manifest);
        }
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
        let device_topology = topology_for_members(&members, &BTreeMap::new(), &manifest);
        let VolumeSpace {
            members,
            effective_total_bytes,
            effective_free_bytes,
            physical_usable_total_bytes,
            physical_usable_free_bytes,
            reserved_total_bytes,
            ..
        } = space_with_identities(
            &members,
            manifest.reserve_percent,
            manifest.raid_mode,
            manifest.stripe_size as u64,
            device_topology.members.iter().map(|member| member.identity.volume_id.clone()),
        )?;
        Ok(PoolInfo {
            ssd_stage_bytes: pending_dirty_stripes * manifest.stripe_size as u64,
            device_topology,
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

    pub fn open_with_options(member_roots: &[PathBuf], opts: impl Into<PoolOpenAccess>) -> Result<Self> {
        Self::open_with_retry_delays(member_roots, opts, crate::config::default_retry_delays())
    }

    /// Open with a custom disconnect retry schedule. An empty list disables retries.
    pub fn open_with_retry_delays(
        member_roots: &[PathBuf],
        opts: impl Into<PoolOpenAccess>,
        retry_delays: Vec<Duration>,
    ) -> Result<Self> {
        Self::open_inner(member_roots, opts.into(), retry_delays, false)
    }

    /// Open surviving members for read-only rescue when active members are missing.
    pub fn open_degraded(member_roots: &[PathBuf], opts: impl Into<PoolOpenAccess>) -> Result<Self> {
        Self::open_inner(member_roots, opts.into(), crate::config::default_retry_delays(), true)
    }

    fn open_inner(
        member_roots: &[PathBuf],
        access: PoolOpenAccess,
        retry_delays: Vec<Duration>,
        allow_missing: bool,
    ) -> Result<Self> {
        let PoolOpenAccess { options: opts, read_only } = access;
        let LockedPool {
            manifest,
            meta_dir,
            members,
            locks: member_locks,
            mut meta,
        } = lock_pool_with_access(
            member_roots, opts.meta_dir_override.as_deref(), allow_missing, read_only,
        )?;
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
        let rescue = read_only || degraded;
        if ram_cap != 0 || !rescue {
            validate_ram_cache(1, manifest.stripe_size, ram_cap)?;
        }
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
        let payload_mask = manifest
            .payload_mask_key
            .as_deref()
            .map(PayloadMask::from_hex)
            .transpose()?;
        let member_io_timeout = opts.member_io_timeout_override
            .unwrap_or(Duration::from_millis(DEFAULT_MEMBER_IO_TIMEOUT_MS));
        if !rescue {
            delete::replay_pending_delete_log(
                &mut meta, &members, &member_locks, payload_mask, member_io_timeout,
            )?;
        }
        let member_locks: Vec<_> = member_locks.into_iter().map(Arc::new).collect();
        let weak_member_locks: Vec<_> = member_locks.iter().map(Arc::downgrade).collect();
        let backend = FsDiskBackend::with_members_and_speed_limit(
            &members,
            Arc::clone(&faulted),
            retry_delays,
            absent,
            usb3_flags,
            speed_config,
            Some(&manifest.pool_id),
            member_io_timeout,
            &weak_member_locks,
        )?;
        let size = manifest.stripe_size as u64;
        if !rescue && !meta.checkpoint_passive()? {
            // A process crash can leave readable NORMAL commits in the WAL.
            // If a reader pin prevents checkpointing them, sync the WAL before
            // recovery removes any backing they superseded.
            meta.flush_wal()?;
        }
        if manifest.raid_mode == RaidMode::Raid5 {
            recover_parity_compactions(&meta, &backend, rescue)?;
        }
        let (mut stage, rescue_undo) = if rescue {
            let undo = checked_undo(&meta, size, &manifest.pool_id)?.into_iter()
                .map(|record| ((record.file_id, record.stripe_idx), record))
                .collect();
            (StageStore::read_only(meta_dir.clone(), payload_mask), undo)
        } else {
            let mut stage = StageStore::new(meta_dir.clone(), payload_mask);
            restore_undo(
                &mut meta, &meta_dir, &mut stage, size, payload_mask.as_ref(), &manifest.pool_id,
            )?;
            (stage, BTreeMap::new())
        };
        let keys = meta.dirty_entries()?;
        let mut dirty = BTreeMap::new();
        let now = Instant::now();
        for ((id, stripe), _, crc32) in keys {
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
                    crc32,
                    location: DirtyLocation::Stage,
                },
            );
        }
        let registered: Vec<_> = records.iter().map(|record| record.member_id as usize).collect();
        validate_extents(&meta, manifest.stripe_size, &registered)?;
        meta.report_unexplained_coverage()?;
        if rescue {
            // Read committed offsets from a prepared copy in place, when necessary.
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
        if !rescue {
            meta.set_defer_meta_commits(mode == CacheMode::WriteBack)?;
        }
        let mut dirty_scheduler = DirtyScheduler::default();
        for (&(id, stripe), entry) in &dirty {
            // Recovered entries are all staged. RAM class is refreshed on write.
            let class = if meta.is_hot(id) { DirtyClass::Hot } else { DirtyClass::Protected };
            dirty_scheduler.update(id, class, |file| {
                file.ages_mut(entry.location).insert((entry.dirty_since, stripe));
            });
        }
        let mut auto_tier = manifest.auto_tier.clone();
        auto_tier.enabled = stage_cap > 0 && opts.auto_tier_enabled_override.unwrap_or(auto_tier.enabled);
        auto_tier.cold_after_secs = opts
            .cold_after_secs_override
            .unwrap_or(auto_tier.cold_after_secs);
        let member_spaces = measure_member_space(&members, manifest.reserve_percent)?;
        let space_domains = write_space_domains(
            &member_spaces,
            members.iter().map(|(_, root, _)| {
                resolve_member_identity(root, &opts.device_identity_overrides).volume_id
            }),
        );
        let shared_space_domains = space_domains
            .iter()
            .filter_map(|(&member, &domain)| (member != domain).then_some(domain))
            .collect();
        let volume = volume_from_domains(
            member_spaces,
            manifest.raid_mode,
            manifest.stripe_size as u64,
            &space_domains,
        );
        let mut placement = CapacityPlacement::new(manifest.stripe_size, &active_free(&volume));
        placement.set_throughput_weighting(opts.throughput_placement.unwrap_or(false));
        let (destage_batch_bytes, destage_batch_stripes) =
            match (mode, std::env::var("WINUSBPOOL_DESTAGE_BATCH_MIB").as_deref()) {
                (CacheMode::WriteBack, Ok("8")) => (8 * 1024 * 1024, 32),
                (CacheMode::WriteBack, Ok("16")) => (16 * 1024 * 1024, 64),
                _ => (DESTAGE_BATCH_BYTES, DESTAGE_BATCH_STRIPES),
            };
        let shared = Arc::new(Shared {
            pool_id: manifest.pool_id.clone(),
            frame_pool: shard_frame::pool_fingerprint(&manifest.pool_id),
            meta_dir,
            payload_mask,
            members: members.clone(),
            device_identity_overrides: opts.device_identity_overrides,
            space_domains,
            shared_space_domains,
            space_reservations: Mutex::default(),
            placement: Mutex::new(PlacementState {
                capacity: placement,
                hub_groups: BTreeMap::new(),
                last_hub: None,
                refreshed_at: Some(Instant::now()),
                pack_write_pending: false,
                stripe_writes_pending: 0,
                space_revision: 0,
                shared_bytes_pending: BTreeMap::new(),
                shard_append_offsets: HashMap::new(),
                shard_offsets_epoch: 0,
                #[cfg(debug_assertions)]
                test_space: false,
            }),
            mode,
            raid_mode: manifest.raid_mode,
            pack_replication: manifest.pack_replication,
            missing_members,
            read_only,
            ram_cap,
            stage_cap,
            unlocked_clean_read: matches!(
                std::env::var("WINUSBPOOL_UNLOCKED_CLEAN_READ").as_deref(),
                Ok("1")
            ),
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
            scrub: Mutex::new(()),
            pack_loads: Arc::default(),
            #[cfg(test)]
            pack_test_hook: Mutex::new(None),
            #[cfg(test)]
            pack_candidate_page_size: std::sync::atomic::AtomicUsize::new(packs::PACK_CANDIDATE_PAGE_SIZE),
            #[cfg(test)]
            maintenance_test_hook: Mutex::new(None),
            compression: opts.compression_override.unwrap_or(manifest.compression),
            compression_level: manifest.compression_level,
            reserve_percent: manifest.reserve_percent,
            destage_batch_bytes,
            destage_batch_stripes,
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
            member_locks: members.iter().map(|member| member.0 as usize).zip(weak_member_locks).collect(),
            faulted,
            cancel_compaction: Arc::new(AtomicBool::new(false)),
            destage_buffers: Mutex::new(Vec::new()),
            recovery_log_lock: Mutex::new(()),
            delete_backup_lock: Mutex::new(()),
            costs: PoolCostStats::default(),
            metadata_costs: meta.cost_stats(),
            group_delete_sync: opts.group_delete_sync,
            batch_file_deletes: !rescue && mode == CacheMode::WriteBack
                && (opts.batch_file_deletes
                    || std::env::var_os("WINUSBPOOL_DELETE_BATCH").is_some_and(|value| value == "1")),
            delete_batch_changed: Condvar::new(),
            state: Mutex::new(State {
                checkpoint_at: Instant::now(),
                checkpoint_generation: meta.generation(),
                metadata_backup: MetadataBackupSchedule::default(),
                meta: Some(meta),
                dirty,
                dirty_scheduler,
                dirty_candidates_visited: 0,
                dirty_selection_lock_time: Duration::ZERO,
                ram_dirty: BTreeMap::new(),
                ram_clean: LruCache::unbounded(),
                ram_clean_keys: BTreeSet::new(),
                stage,
                rescue_undo,
                recovery_pending: BTreeSet::new(),
                directory_recovery_pending: VecDeque::new(),
                recovery_ready: BTreeSet::new(),
                explicit_recovery: BTreeSet::new(),
                durable_recovery: HashMap::new(),
                recovery_revisions: HashMap::new(),
                clean_cache: LruCache::unbounded(),
                raid5_cache: LruCache::unbounded(),
                raid5_cache_bytes: 0,
                clean_keys: BTreeSet::new(),
                tail_cache: TailCache::new(),
                pack_cache: crate::pack::PackReadCache::new(ram_cap),
                open_handles: HashMap::new(),
                write_tracks: HashMap::new(),
                shadow_unpacked: BTreeSet::new(),
                tail_backoff: HashMap::new(),
                packing_files: BTreeSet::new(),
                mutating_files: BTreeSet::new(),
                concurrent_writes: HashMap::new(),
                data_epoch: HashMap::new(),
                pending_deletes: BTreeSet::new(),
                durable_pending_deletes: BTreeSet::new(),
                delete_publication_pending: false,
                delete_batch: None,
                pending_files: BTreeMap::new(),
                pending_stripes: BTreeMap::new(),
                destaged: BTreeMap::new(),
                destaged_stage: BTreeMap::new(),
                pending_extents: BTreeMap::new(),
                pending_parity: Vec::new(),
                compact: BTreeMap::new(),
                compacting: None,
                parity_compacting: false,
                parity_reclaim_needed: false,
                compaction_failed: None,
                compress_states: HashMap::new(),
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
                cached_meta_stats: None,
                physical_stats_rev: 0,
                tail_stats_rev: 0,
            }),
            stats_refresh: Mutex::new(()),
            space_snapshot: Mutex::new(SpaceSnapshotState::default()),
            stats_snapshot_refresh: Mutex::new(StatsRefreshState::default()),
            #[cfg(test)]
            member_probe_hook: Mutex::new(None),
            changed: Condvar::new(),
        });
        let weak = Arc::downgrade(&shared);
        shared.backend.set_on_fault(Arc::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.changed.notify_all();
            }
        }));
        if !read_only {
            let roots = shared.backup_roots();
            let mut state = shared.state.lock().unwrap();
            state.stats.metadata_backup_target_replicas = roots.len().min(2) as u32;
            match crate::meta_backup::snapshot_status(
                &state.meta().conn,
                &shared.meta_dir,
                &roots,
                shared.payload_mask.as_ref(),
            ) {
                Ok(report) => {
                    Shared::update_metadata_backup_stats(&mut state.stats, &report);
                    if !report.member_errors.is_empty() {
                        state.metadata_backup.last_warning = ShutdownReport {
                            member_errors: report.member_errors,
                            ..ShutdownReport::default()
                        }
                        .backup_warning();
                    }
                }
                Err(error) => eprintln!("usbpool: metadata backup status: {error}"),
            }
        }
        shared.update_stage_bypass(&mut shared.state.lock().unwrap());
        if !rescue && mode == CacheMode::WriteThrough {
            // Replay outstanding Normal data before accepting write-through mutations.
            shared.replay_write_back()?;
        }
        let worker = if rescue {
            None
        } else {
            let core = Arc::clone(&shared);
            Some(thread::Builder::new()
                .name("usbpool-destager".into())
                .spawn(move || core.destage_loop())?)
        };
        let mut pool = Self {
            manifest,
            members,
            shared,
            lifecycle: Mutex::new(Lifecycle {
                worker,
                delete_worker: None,
                member_locks,
                shutdown_error: None,
                shutdown_report: ShutdownReport::default(),
            }),
        };
        if pool.shared.batch_file_deletes {
            let shared = Arc::clone(&pool.shared);
            let worker = thread::Builder::new()
                .name("usbpool-delete-batch".into())
                .spawn(move || shared.delete_batch_loop())?;
            pool.lifecycle.get_mut().unwrap().delete_worker = Some(worker);
        }
        Ok(pool)
    }

    pub fn manifest(&self) -> &PoolManifest {
        &self.manifest
    }

    /// Inspect the configured and attainable protection and verify recorded replicas.
    ///
    /// Panics if the metadata index cannot be read or the pool has shut down.
    pub fn pack_protection_status(&self) -> PackProtectionStatus {
        self.shared
            .pack_protection_status()
            .expect("pack protection status requires readable metadata in an open pool")
    }

    /// Add a verified replica to live packs without a recorded second copy.
    pub fn re_replicate_packs(&self) -> Result<PackReReplicationReport> {
        if self.shared.read_only {
            self.shared.ensure_writable()?;
        }
        self.shared.re_replicate_packs()
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        self.with_meta(|meta| meta.stat_path(path))
    }

    pub(crate) fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        self.with_meta(|meta| meta.stat_security_path(path))
    }

    pub(crate) fn stat_child(&self, parent_id: u64, name: &str) -> Result<FileEntry> {
        self.with_meta(|meta| meta.stat_child(parent_id, name))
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

    /// Returns a name-sorted snapshot that can be traversed without the pool lock.
    pub fn list_dir_shared_by_id(&self, dir_id: u64) -> Result<Arc<[FileEntry]>> {
        self.with_meta(|meta| meta.list_dir_shared_by_id(dir_id))
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        self.shared.lock_write()?.meta().can_delete_path(path)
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
        if kind == NodeKind::File {
            state.recovery_pending.insert(entry.id);
        } else {
            state.queue_directory_state(&entry);
        }
        if opened {
            *state.open_handles.entry(entry.id).or_default() += 1;
        }
        self.shared.changed.notify_all();
        Ok(entry)
    }

    pub fn read_at(&self, file_id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let count = self
            .shared
            .observe(self.shared.read_at(file_id, offset, buf))?;
        self.shared
            .backend
            .stats_counters()
            .record_client_read(count as u64);
        Ok(count)
    }

    /// Read available data without rejecting ranges where rebuild lost the latest write.
    /// Bytes in those ranges may be from an older USB copy or zero-filled if absent.
    pub fn read_stale_at(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let count = self
            .shared
            .observe(self.shared.read_at_inner(id, offset, buf, false))?;
        self.shared
            .backend
            .stats_counters()
            .record_client_read(count as u64);
        Ok(count)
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
                        self.shared.refresh_dirty_policy(&mut state, file_id);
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
        let stripe = self.shared.stripe();
        if self.shared.mode == CacheMode::WriteThrough
            && !write_to_eof
            && !constrained_io
            && !data.is_empty()
            && offset.is_multiple_of(stripe)
            && (data.len() as u64).is_multiple_of(stripe)
        {
            if let Some((_guard, state, entry)) = self
                .shared
                .try_begin_concurrent_write_through(file_id, offset, data.len() as u64)?
            {
                let entry = self.shared.observe(
                    self.shared.write_through_concurrent(state, entry, offset, data),
                )?;
                self.shared
                    .backend
                    .stats_counters()
                    .record_client_write(data.len() as u64);
                return Ok((data.len(), entry));
            }
        }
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
            entry,
            offset,
            &data[..count],
            target,
        ))?;
        self.shared
            .backend
            .stats_counters()
            .record_client_write(count as u64);
        Ok((count, entry))
    }

    pub fn zero_range(&self, file_id: u64, start: u64, end: u64) -> Result<()> {
        self.shared.ensure_writable()?;
        if start >= end {
            return Ok(());
        }
        let (mut mutation, mut state) = self.shared.begin_file_mutation_one(file_id)?;
        let mut entry = state.meta().stat_id(file_id)?;
        require_file(&entry)?;
        let end = end.min(entry.size);
        if start >= end {
            mutation.release_in_state(&mut state, false);
            return Ok(());
        }
        let stripe = self.shared.stripe();
        let first = start.div_ceil(stripe);
        let last = end / stripe;
        if first < last {
            state = self.shared.observe(self.shared.zero_full_stripes(state, file_id, first, last))?;
            entry = state.meta().stat_id(file_id)?;
        }
        let head_end = end.min(first * stripe);
        let tail_start = start.max(last * stripe).max(head_end);
        let mut edges = [(start, head_end), (tail_start, end)]
            .into_iter()
            .filter(|&(from, to)| from < to);
        if let Some((from, to)) = edges.next() {
            let size = entry.size;
            entry = self.shared.observe(self.shared.grow_or_write(
                state, entry, from, &vec![0; (to - from) as usize], size,
            ))?;
            if let Some((from, to)) = edges.next() {
                let state = self.shared.lock_write()?;
                self.shared.observe(self.shared.grow_or_write(
                    state, entry, from, &vec![0; (to - from) as usize], size,
                ))?;
            }
        } else {
            drop(self.shared.publish_ready_recovery(state)?);
        }
        Ok(())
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
                entry,
                new_size,
                &[],
                new_size,
            )),
            std::cmp::Ordering::Less => {
                drop(state);
                self.shared.flush_file_data(file_id)?;
                let entry = self.shared.observe(self.shared.shrink(entry, new_size))?;
                self.shared.cancel_file_reservations(file_id);
                self.shared.flush_file_data(file_id)?;
                let _log = self.shared.recovery_log_lock.lock().unwrap();
                let state = self.shared.lock_write()?;
                drop(self.shared.record_recovery_state(state, file_id, false)?);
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
        let entry = state.meta().entry(file_id)?;
        let changed = attrs.is_some_and(|value| value != entry.attributes)
            || created_ns.is_some_and(|value| value != entry.created_ns)
            || modified_ns.is_some_and(|value| value != entry.modified_ns)
            || accessed_ns.is_some_and(|value| value != entry.accessed_ns);
        if changed && entry.kind == NodeKind::File {
            state.invalidate_recovery(file_id);
            state.recovery_pending.insert(file_id);
        }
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
        let entry = state
            .meta_mut()
            .set_times_and_attrs(file_id, attrs, created_ns, modified_ns, accessed_ns)?;
        if changed && entry.kind == NodeKind::Directory {
            state.queue_directory_state(&entry);
        }
        if !was_deferred && state.meta().has_deferred() {
            self.shared.changed.notify_all();
        }
        Ok(entry)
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
                for id in state
                    .packing_files
                    .iter()
                    .chain(&state.mutating_files)
                    .chain(state.concurrent_writes.keys())
                    .copied()
                {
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
            state = self.shared.flush_delete_batch(state)?;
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
            drop(state);
            let log = self.shared.recovery_log_lock.lock().unwrap();
            let mut state = self.shared.flush_delete_batch_under_log(self.shared.lock_write()?)?;
            self.shared.ensure_waiting_pool_open(&state)?;
            // Recheck the paths and descendant pins after releasing State.
            if state.meta().stat_path(old_path)?.id != source.id
                || file_ids(&state)?.iter().any(|&id| !mutation.ids.contains(id))
            {
                continue;
            }
            let source_path = (source.kind == NodeKind::Directory)
                .then(|| state.meta().node_path(source.id)).transpose()?;
            let replaced = state
                .meta_mut()
                .rename_with_tier(old_path, new_path, replace_if_exists, tier)?;
            self.shared.refresh_dirty_policy(&mut state, source.id);
            let moved = state.meta().entry(source.id)?.clone();
            let replaced_file = replaced.as_ref()
                .filter(|(entry, _)| entry.kind == NodeKind::File)
                .map(|(entry, needs_cleanup)| {
                    let id = entry.id;
                    (id, self.shared.detach_deleted_file(&mut state, id, *needs_cleanup))
                });
            if moved.parent_id != source.parent_id || moved.name != source.name {
                let id = moved.id;
                let kind = moved.kind;
                let replaced_id = replaced.as_ref().map(|(entry, _)| entry.id);
                let op = RecoveryOperation::Rename(RecoveryRenameState {
                    parent_id: moved.parent_id,
                    kind: u8::from(kind == NodeKind::Directory),
                    modified_ns: moved.modified_ns,
                    name: moved.name.clone(),
                    replaced_id,
                });
                if kind == NodeKind::File {
                    state.invalidate_recovery(id);
                    state.recovery_pending.insert(id);
                } else if let Some(path) = source_path {
                    let prefix = format!("{path}/");
                    let descendants: Vec<_> = state.durable_recovery.iter()
                        .filter_map(|(&id, entry)| entry.fingerprint.path.starts_with(&prefix).then_some(id))
                        .collect();
                    for id in descendants {
                        state.invalidate_recovery(id);
                    }
                }
                state = self.shared.append_recovery_operation(state, id, op)?;
            }
            if replaced.is_some() {
                state.compress_states.remove(&source.id);
            }
            self.shared.changed.notify_all();
            if let Some((id, needs_cleanup)) = replaced_file {
                state = self.shared.append_recovery_operation(state, id, RecoveryOperation::Delete)?;
                drop(log);
                self.shared.queue_delete_cleanup(&mut state, id, needs_cleanup);
            }
            return Ok(());
        }
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        loop {
            let (mutation, state) = self.shared.begin_file_mutation(|state| {
                Ok(vec![state.meta().stat_path(path)?.id])
            })?;
            let file = state.meta().stat_path(path)?.kind == NodeKind::File;
            drop(state);
            let (_log, _backup) = self.shared.lock_delete_publication(file);
            let mut state = self.shared.lock_write()?;
            let entry = state.meta().stat_path(path)?;
            if !mutation.ids.contains(entry.id) {
                continue;
            }
            if file {
                self.shared.delete_file_and_publish(state, entry)?;
            } else {
                let (entry, _) = state.meta_mut().delete_entry_with_cleanup(entry)?;
                state.directory_recovery_pending.push_back((entry.id, RecoveryOperation::DirDelete));
            }
            return Ok(());
        }
    }

    pub fn flush_file(&self, file_id: u64) -> Result<()> {
        if self.is_read_only() {
            return self.with_meta(|meta| require_file(meta.entry(file_id)?));
        }
        let (_mutation, mut state) = self.shared.begin_file_mutation_one(file_id)?;
        require_file(state.meta().entry(file_id)?)?;
        // A matching entry already passed file-data durability, even when
        // one member still needs the recovery frame. Avoid a synthetic WAL
        // commit on clean stage-enabled pools.
        let already_durable = if let Some(entry) = state.durable_recovery.get(&file_id) {
            !state.meta().has_deferred()
                && self.shared.recovery_fingerprint(&state, file_id)?.as_ref()
                    == Some(&entry.fingerprint)
        } else {
            false
        };
        state.explicit_recovery.insert(file_id);
        drop(self.shared.flush_delete_batch(state)?);
        if !already_durable {
            self.shared.observe(self.shared.flush_file_data(file_id))?;
        }
        let _log = self.shared.recovery_log_lock.lock().unwrap();
        let state = self.shared.lock_write()?;
        let _state = self.shared.record_recovery_state(state, file_id, true)?;
        Ok(())
    }

    pub fn flush_all(&self) -> Result<()> {
        if self.is_read_only() {
            return self.with_meta(|_| Ok(()));
        }
        let _mutation = self.shared.mutations.write().unwrap();
        if self.shared.stage_cap == 0 {
            self.shared.drain(false)?;
        } else {
            self.shared.spill_for_flush(None, false)?;
        }
        self.shared.sync_and_publish_recovery(self.shared.lock_write()?)
    }

    /// Report the backing devices of the currently connected members.
    pub fn device_topology_report(&self) -> DeviceFaultDomainReport {
        topology_for_members(&self.members, &self.shared.device_identity_overrides, &self.manifest)
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        let volume = self.shared.observe(self.shared.measure_volume_space(true, true))?;
        self.shared.space_snapshot.lock().unwrap().snapshot =
            Some((Instant::now(), volume.clone()));
        Ok(volume)
    }

    /// Return a non-blocking in-memory volume space snapshot for OS/UI display,
    /// triggering at most one background non-faulting refresh when `refresh_interval` elapses.
    pub fn volume_space_snapshot(&self, refresh_interval: Duration) -> Result<VolumeSpace> {
        self.shared.ensure_healthy()?;
        let (cached, should_spawn) = {
            let mut snap = self.shared.space_snapshot.lock().unwrap();
            let result = snap
                .snapshot
                .as_ref()
                .map(|(refreshed_at, volume)| (volume.clone(), refreshed_at.elapsed() >= refresh_interval));
            match result {
                Some((volume, due)) => {
                    let spawn = due && !snap.refresh_in_flight;
                    if spawn {
                        snap.refresh_in_flight = true;
                    }
                    (Some(volume), spawn)
                }
                None => (None, false),
            }
        };
        if should_spawn {
            let weak = Arc::downgrade(&self.shared);
            if thread::Builder::new()
                .name("usbpool-space-refresh".into())
                .spawn(move || {
                    if let Some(shared) = weak.upgrade() {
                        if let Ok(volume) = shared.measure_volume_space(false, false) {
                            let mut snap = shared.space_snapshot.lock().unwrap();
                            snap.snapshot = Some((Instant::now(), volume));
                            snap.refresh_in_flight = false;
                        } else {
                            shared.space_snapshot.lock().unwrap().refresh_in_flight = false;
                        }
                    }
                })
                .is_err()
            {
                self.shared.space_snapshot.lock().unwrap().refresh_in_flight = false;
            }
        }
        if let Some(mut volume) = cached {
            let mut ledger = self.shared.space_reservations.lock().unwrap();
            ledger.expire();
            volume.reserved_write_bytes = sum_space_bytes(&ledger.held_bytes(None, None));
            return Ok(volume);
        }
        let volume = self.shared.measure_volume_space(false, false)?;
        self.shared.space_snapshot.lock().unwrap().snapshot =
            Some((Instant::now(), volume.clone()));
        Ok(volume)
    }

    /// Estimate the raw frames needed for an append, including one hint on each new data shard.
    /// If the path is omitted, use the current path for an existing file and the
    /// format's maximum hint length for a file that has not been created yet.
    pub fn estimate_required_physical_bytes(
        &self,
        file_id: Option<u64>,
        file_path_hint_len: Option<usize>,
        additional_logical_bytes: u64,
    ) -> Result<u64> {
        validate_size(additional_logical_bytes)?;
        let (size, hints) = self.write_hint_costs(file_id, file_path_hint_len)?;
        let members = self.shared.observe(self.shared.probe_member_space(true))?;
        let (_, capacity) = self.reservation_space(members, &BTreeMap::new())?;
        let stripe = self.shared.stripe();
        let stripes = append_stripe_count(size, additional_logical_bytes, stripe);
        let plan = self.plan_reservation(capacity.clone(), stripes, &hints);
        if plan.stripes == stripes {
            return Ok(sum_space_bytes(&plan.member_bytes));
        }
        // Give a cost estimate even when the current capacities cannot fit the request.
        let members: Vec<_> = capacity
            .feedback()
            .filter(|member| {
                self.shared.space_domains.get(&member.member_id) == Some(&member.member_id)
            })
            .map(|member| (member.member_id, u64::MAX))
            .collect();
        let capacity = CapacityPlacement::new(self.manifest.stripe_size, &members);
        let plan = self.plan_reservation(capacity, stripes, &hints);
        if plan.stripes != stripes {
            return Err(write_space_error(additional_logical_bytes));
        }
        Ok(sum_space_bytes(&plan.member_bytes))
    }

    pub fn try_reserve_space(
        &self,
        file_id: Option<u64>,
        additional_logical_bytes: u64,
    ) -> Result<SpaceReservationGuard> {
        self.try_reserve_space_with_ttl(file_id, additional_logical_bytes, SPACE_RESERVATION_TTL)
    }

    pub fn try_reserve_space_with_ttl(
        &self,
        file_id: Option<u64>,
        additional_logical_bytes: u64,
        ttl: Duration,
    ) -> Result<SpaceReservationGuard> {
        self.reserve_space(file_id, additional_logical_bytes, ttl, None)
    }

    /// Replace a handle's claim atomically. A failed replacement leaves its prior claim in place.
    pub fn replace_space_reservation(
        &self,
        previous: &mut SpaceReservationGuard,
        additional_logical_bytes: u64,
    ) -> Result<()> {
        if !previous.pool.ptr_eq(&Arc::downgrade(&self.shared)) {
            return Err(PoolError::InvalidPoolState(
                "reservation belongs to another pool".into(),
            ));
        }
        *previous = self.reserve_space(
            previous.file_id,
            additional_logical_bytes,
            SPACE_RESERVATION_TTL,
            Some(previous.id),
        )?;
        Ok(())
    }

    pub fn reserved_space_bytes(&self) -> u64 {
        let mut ledger = self.shared.space_reservations.lock().unwrap();
        ledger.expire();
        sum_space_bytes(&ledger.held_bytes(None, None))
    }

    fn reserve_space(
        &self,
        file_id: Option<u64>,
        additional_logical_bytes: u64,
        ttl: Duration,
        previous: Option<u64>,
    ) -> Result<SpaceReservationGuard> {
        self.shared.ensure_writable()?;
        self.shared.ensure_healthy()?;
        validate_size(additional_logical_bytes)?;
        let _file_mutation = match file_id {
            Some(id) => {
                let (mutation, state) = self.shared.begin_file_mutation_one(id)?;
                drop(state);
                Some(mutation)
            }
            None => {
                drop(self.shared.lock_open()?);
                None
            }
        };
        let (size, hints) = self.shared.observe(self.write_hint_costs(file_id, None))?;
        self.shared.observe((|| {
            let members = self.shared.probe_member_space(true)?;
            let mut ledger = self.shared.space_reservations.lock().unwrap();
            ledger.expire();
            let (volume, capacity) =
                self.reservation_space(members, &ledger.held_bytes(previous, None))?;
            if additional_logical_bytes > volume.physical_usable_free_bytes {
                return Err(write_space_error(additional_logical_bytes));
            }
            let stripes = append_stripe_count(size, additional_logical_bytes, self.shared.stripe());
            let plan = self.plan_reservation(capacity, stripes, &hints);
            if plan.stripes != stripes {
                return Err(write_space_error(additional_logical_bytes));
            }
            let id = ledger.next_id;
            let next_id = id.checked_add(1).ok_or_else(size_error)?;
            let expires_at = Instant::now().checked_add(ttl).ok_or_else(|| {
                PoolError::InvalidConfig("space reservation TTL is too large".into())
            })?;
            let physical_bytes = sum_space_bytes(&plan.member_bytes);
            let entry = SpaceReservation {
                file_id,
                logical_bytes: additional_logical_bytes,
                expires_at,
                member_bytes: plan.member_bytes,
            };
            let logical_bytes = entry.logical_bytes;
            if let Some(previous) = previous {
                ledger.entries.remove(&previous);
            }
            ledger.next_id = next_id;
            ledger.entries.insert(id, entry);
            Ok(SpaceReservationGuard {
                pool: Arc::downgrade(&self.shared),
                v5: None,
                id,
                file_id,
                logical_bytes,
                physical_bytes,
            })
        })())
    }

    fn plan_reservation(
        &self,
        capacity: CapacityPlacement,
        stripes: u64,
        hints: &BTreeMap<u32, u64>,
    ) -> WriteSpacePlan {
        plan_write_space(
            capacity,
            self.manifest.raid_mode,
            self.shared.stripe(),
            stripes,
            |id| hints[&id],
        )
    }

    fn write_hint_costs(
        &self,
        file_id: Option<u64>,
        path_len: Option<usize>,
    ) -> Result<(u64, BTreeMap<u32, u64>)> {
        self.shared.ensure_healthy()?;
        let (size, path_len) = if let Some(id) = file_id {
            self.with_meta(|meta| {
                let entry = meta.stat_id(id)?;
                require_file(&entry)?;
                let len = match path_len {
                    Some(len) => len,
                    None => meta.node_path(id)?.len(),
                };
                Ok((entry.size, Some(len)))
            })?
        } else {
            (0, path_len)
        };
        let hint_len = match path_len {
            Some(len) if len <= u16::MAX as usize => (shard_frame::HINT_MIN + len) as u64,
            Some(_) => shard_frame::hint_encoded_len(0, "recovered/0000000000000000.bin") as u64,
            None => MAX_SHARD_HINT_BYTES,
        };
        let hints = self
            .shared
            .space_domains
            .keys()
            .map(|&member| {
                let existing = match file_id {
                    Some(id) => self.shared.shard_len(id, member as usize)? != 0,
                    None => false,
                };
                Ok((member, if existing { 0 } else { hint_len }))
            })
            .collect::<Result<_>>()?;
        Ok((size, hints))
    }

    fn reservation_space(
        &self,
        mut members: Vec<MemberSpace>,
        held: &BTreeMap<u32, u64>,
    ) -> Result<(VolumeSpace, CapacityPlacement)> {
        self.shared.ensure_healthy()?;
        let placement = self.shared.placement.lock().unwrap();
        let mut capacity = placement.capacity.clone();
        let mut limits = Vec::new();
        for (member, available) in members
            .iter_mut()
            .filter(|m| m.state == MemberState::Active)
            .zip(placement.capacity.feedback())
        {
            debug_assert_eq!(member.member_id, available.member_id);
            #[cfg(debug_assertions)]
            if placement.test_space {
                member.usable_free_bytes = available.usable_free_bytes;
                member.free_bytes = member.reserved_bytes + member.usable_free_bytes;
            }
            let id = member.member_id;
            let bytes = if self.shared.space_domains.get(&id) == Some(&id) {
                let pending = placement
                    .shared_bytes_pending
                    .get(&id)
                    .copied()
                    .unwrap_or(0);
                member
                    .usable_free_bytes
                    .saturating_sub(pending)
                    .min(available.usable_free_bytes)
                    .saturating_sub(held.get(&id).copied().unwrap_or(0))
            } else {
                0
            };
            limits.push((id, bytes));
        }
        capacity.refresh(&limits);
        let volume = volume_from_domains(
            members,
            self.manifest.raid_mode,
            self.shared.stripe(),
            &self.shared.space_domains,
        );
        Ok((volume, capacity))
    }

    /// Override the measured free space for byte-precise placement tests.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_member_free_bytes_for_test(&self, free: &[(u32, u64)]) {
        let mut placement = self.shared.placement.lock().unwrap();
        assert!(placement
            .capacity
            .feedback()
            .map(|member| member.member_id)
            .eq(free.iter().map(|&(id, _)| id)));
        placement.capacity.refresh(free);
        placement.test_space = true;
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        let state = if self.is_faulted() {
            self.shared.state.lock().unwrap()
        } else {
            let _refresh = self.shared.stats_refresh.lock().unwrap();
            self.shared
                .refresh_stats_with_fault(self.shared.state.lock().unwrap(), true)
        };
        self.shared.finish_stats_snapshot(&state)
    }

    /// Return a non-blocking stats snapshot for periodic UI polling, triggering at most one
    /// background non-faulting physical-usage refresh when `refresh_interval` elapses.
    pub fn stats_snapshot(&self, refresh_interval: Duration) -> PoolStatsSnapshot {
        let snapshot = {
            let state = self.shared.state.lock().unwrap();
            self.shared.finish_stats_snapshot(&state)
        };
        if !self.is_faulted() {
            let should_spawn = {
                let mut refresh = self.shared.stats_snapshot_refresh.lock().unwrap();
                let due = refresh
                    .last_refresh
                    .is_none_or(|at| at.elapsed() >= refresh_interval);
                if due && !refresh.refresh_in_flight {
                    refresh.refresh_in_flight = true;
                    true
                } else {
                    false
                }
            };
            if should_spawn {
                let weak = Arc::downgrade(&self.shared);
                if thread::Builder::new()
                    .name("usbpool-stats-refresh".into())
                    .spawn(move || {
                        if let Some(shared) = weak.upgrade() {
                            if let Ok(_guard) = shared.stats_refresh.try_lock() {
                                let state = shared.state.lock().unwrap();
                                drop(shared.refresh_stats_with_fault(state, false));
                            }
                            let mut refresh = shared.stats_snapshot_refresh.lock().unwrap();
                            refresh.last_refresh = Some(Instant::now());
                            refresh.refresh_in_flight = false;
                        }
                    })
                    .is_err()
                {
                    self.shared.stats_snapshot_refresh.lock().unwrap().refresh_in_flight = false;
                }
            }
        }
        snapshot
    }

    /// Cumulative destage seed visits and time spent selecting under the state lock.
    #[doc(hidden)]
    pub fn dirty_scheduler_metrics(&self) -> (u64, Duration) {
        let state = self.shared.state.lock().unwrap();
        (state.dirty_candidates_visited, state.dirty_selection_lock_time)
    }

    /// Return the member IDs in the same order as `stats().disks`.
    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.members.iter().map(|&(id, _, _)| id)
    }

    /// Return the mounted member IDs and their roots.
    pub fn member_roots_with_ids(&self) -> Vec<(u32, PathBuf)> {
        self.members
            .iter()
            .map(|(id, root, _)| (*id, root.clone()))
            .collect()
    }

    pub fn is_degraded(&self) -> bool {
        !self.shared.missing_members.is_empty()
    }

    /// Whether mutations are prohibited due to the access setting or missing members.
    pub fn is_read_only(&self) -> bool {
        self.shared.read_only || self.is_degraded()
    }

    pub fn missing_members(&self) -> Vec<u32> {
        self.shared.missing_members.iter().copied().collect()
    }

    pub fn is_faulted(&self) -> bool {
        self.shared.faulted.load(Ordering::Acquire)
    }

    /// Capture recent member I/O, or return the history fixed at the first pool fault.
    pub fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        self.shared.backend.io_flight_snapshot()
    }

    pub fn last_fault(&self) -> Option<PoolFaultInfo> {
        self.shared.backend.last_fault().or_else(|| {
            let state = self.shared.state.lock().unwrap();
            state.worker_error.as_ref().map(PoolFaultInfo::from_error)
        })
    }

    /// Drain Normal stripes and tails to USB and clear clean write-back caches.
    /// Hot files remain in the local cache.
    pub fn drain_cache(&self) -> Result<()> {
        let _mutation = self.shared.mutations.write().unwrap();
        self.shared.ensure_writable()?;
        self.shared.drain(false)?;
        self.shared.sync_and_publish_recovery(self.shared.lock_write()?)
    }

    /// Move all Hot files to Normal and drain their staged stripes to the members.
    pub fn drain_all(&self) -> Result<()> {
        let _mutation = self.shared.mutations.write().unwrap();
        let mut state = self.shared.flush_delete_batch(self.shared.lock_write()?)?;
        self.shared.ensure_waiting_pool_open(&state)?;
        let ids: Vec<_> = state.meta().hot_entries().map(|entry| entry.id).collect();
        state.meta_mut().demote(&ids)?;
        for id in ids {
            self.shared.refresh_dirty_policy(&mut state, id);
        }
        drop(state);
        self.shared.drain(false)?;
        self.shared.sync_and_publish_recovery(self.shared.lock_write()?)
    }

    pub fn shutdown(&self) -> Result<()> {
        self.shutdown_with_mode(true)
    }

    /// Set the USB hub group for each known member ID. Missing IDs have unknown topology.
    pub fn set_member_hub_groups(&self, groups: BTreeMap<u32, u32>) {
        self.shared.placement.lock().unwrap().hub_groups = groups;
    }

    /// Replace the write concurrency limits for members on unpowered USB hubs.
    pub fn set_hub_write_limits(
        &self,
        member_hubs: BTreeMap<u32, u32>,
        hub_limits: BTreeMap<u32, usize>,
    ) {
        self.shared.backend.set_hub_write_limits(member_hubs, hub_limits);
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
        self.shutdown_with_options(ShutdownOptions {
            drain,
            require_usb_backup: false,
        })
        .map(|_| ())
    }

    pub fn shutdown_with_options(&self, opts: ShutdownOptions) -> Result<ShutdownReport> {
        let ShutdownOptions {
            drain,
            require_usb_backup,
        } = opts;
        let mut lifecycle = self.lifecycle.lock().unwrap();
        if lifecycle.member_locks.is_empty() {
            return lifecycle.shutdown_error.as_ref().map_or_else(
                || {
                    lifecycle
                        .shutdown_report
                        .clone()
                        .require_portable(require_usb_backup)
                },
                |err| Err(PoolError::PoolFaulted(err.clone())),
            );
        }
        self.shared.backend.cancel_retries();
        if self.shared.read_only {
            self.shared.state.lock().unwrap().closing = true;
            self.shared.pack_loads.wait_until_empty(self.shared.backend.shutdown_timeout());
            {
                let mut state = self.shared.state.lock().unwrap();
                state.stage.close();
                state.meta.take();
            }
            let result = self.shared.backend.shutdown();
            lifecycle.member_locks.clear();
            lifecycle.shutdown_error = result.as_ref().err().map(ToString::to_string);
            result?;
            return lifecycle.shutdown_report.clone().require_portable(require_usb_backup);
        }
        if self.is_degraded() {
            self.shared.state.lock().unwrap().closing = true;
            self.shared.pack_loads.wait_until_empty(self.shared.backend.shutdown_timeout());
            let mut state = self.shared.state.lock().unwrap();
            let flushed = state.meta_mut().flush_deferred().map(|_| ());
            let generation = state.meta().generation() as u64;
            let pending_delete = MetaStore::has_pending_delete_log(&state.meta().conn);
            drop(state);
            let unpublished = matches!(pending_delete, Ok(true)).then(|| {
                PoolError::InvalidPoolState("unpublished file deletion".into())
            });
            let publications = if let Some(error) = &unpublished {
                Err(error.to_string())
            } else {
                pending_delete.and_then(|_| {
                    self.shared.with_backup_timeout(move |shared| {
                        use crate::meta_backup;
                        let roots = shared.backup_roots();
                        let conn = meta_backup::open_metadata_writer(&shared.meta_dir)?;
                        let mask = shared.payload_mask.as_ref();
                        let snapshot = meta_backup::snapshot_status(&conn, &shared.meta_dir, &roots, mask)?;
                        let delta = meta_backup::delta_status(&conn, &shared.meta_dir, &roots, mask)?;
                        Ok(ShutdownReport::from_publications(generation, &snapshot, delta))
                    })
                }).map_err(|error| error.to_string())
            };
            let mut state = self.shared.state.lock().unwrap();
            let mut report = publications.unwrap_or_else(|reason| ShutdownReport {
                member_errors: self.shared.backup_errors(reason),
                ..Default::default()
            });
            report.local_synced = flushed.is_ok();
            report
                .member_errors
                .extend(
                    self.shared
                        .missing_members
                        .iter()
                        .map(|id| crate::MemberBackupError {
                            member_id: *id,
                            reason: "member unavailable".into(),
                        }),
                );
            state.metadata_backup.last_warning = report.backup_warning();
            state.stage.close();
            state.meta.take();
            drop(state);
            let result = flushed
                .and(self.shared.backend.shutdown())
                .and(unpublished.map_or(Ok(()), Err));
            lifecycle.member_locks.clear();
            lifecycle.shutdown_error = result.as_ref().err().map(ToString::to_string);
            lifecycle.shutdown_report = report;
            result?;
            return lifecycle
                .shutdown_report
                .clone()
                .require_portable(require_usb_backup);
        }
        {
            let mut state = self.shared.state.lock().unwrap();
            state.closing = true;
            self.shared.delete_batch_changed.notify_one();
            state.stop = !drain || self.is_faulted();
            if state.stop {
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
            self.shared.flush_delete_batch(self.shared.state.lock().unwrap()).map(drop)
        };
        let result = result.and(lifecycle.delete_worker.take().map_or(Ok(()), |worker| {
            worker.join().map_err(|_| {
                PoolError::InvalidPoolState("delete batch worker stopped unexpectedly".into())
            })
        }));
        {
            let mut state = self.shared.state.lock().unwrap();
            state.stop = true;
            self.shared.changed.notify_all();
        }
        let mut detached = false;
        let joined = lifecycle.worker.take().map_or(Ok(()), |worker| {
            if !wait_for_thread(&worker, self.shared.backend.shutdown_timeout()) {
                detached = true;
                let error = PoolError::PoolFaulted("destager shutdown timed out".into());
                self.shared.backend.mark_faulted_with_error(&error);
                return Err(error);
            }
            worker.join()
                .map_err(|_| PoolError::InvalidPoolState("destager stopped unexpectedly".into()))
        });
        self.shared.pack_loads.wait_until_empty(self.shared.backend.shutdown_timeout());
        let mut state = self.shared.state.lock().unwrap();
        let published = MetaStore::has_pending_delete_log(&state.meta().conn).and_then(|pending| {
            if pending {
                Err(PoolError::InvalidPoolState("unpublished file deletion".into()))
            } else {
                Ok(())
            }
        });
        let deleted = if !drain && published.is_ok() && joined.is_ok() && !self.is_faulted() {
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
        let full_backup = drain && !self.is_faulted() && result.is_ok() && joined.is_ok() && flushed.is_ok();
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
            && !self.is_faulted()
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
            Ok(()) => self.shared.sync_metadata(&mut state).and_then(|()| {
                let ids = std::mem::take(&mut state.recovery_pending);
                state.recovery_ready.extend(ids);
                Ok(())
            }),
            Err(error) => {
                // Metadata accepted before the failure can still be published.
                if let Err(flush_error) = state.meta_mut().flush_deferred() {
                    eprintln!("usbpool: deferred metadata during shutdown: {flush_error}");
                }
                Err(error)
            }
        };
        let local_synced = synced.is_ok();
        let synced = if self.is_faulted() {
            drop(state);
            synced
        } else {
            synced.and_then(|()| {
                drop(self.shared.publish_ready_recovery_with_barrier(state, true)?);
                Ok(())
            })
        };
        let mut state = self.shared.state.lock().unwrap();
        state.stats = self.shared.stats_snapshot(&state);
        let retry = state.metadata_backup.snapshot_attempted;
        let meta = if detached {
            None
        } else {
            state.stage.close();
            state.reads.clear();
            state.meta.take()
        };
        drop(state);
        let mut shutdown_report = ShutdownReport {
            local_synced,
            ..ShutdownReport::default()
        };
        let stopped = self.shared.backend.shutdown();
        let mut backup_timeout = Ok(());
        if synced.is_ok() && published.is_ok() && !self.is_faulted() {
            let mut meta = meta.expect("metadata open until shutdown");
            let result = self.shared.with_backup_timeout(move |shared| {
                use crate::meta_backup;
                let conn = meta_backup::open_metadata_writer(&shared.meta_dir)?;
                shared.publish_metadata_backup(
                    &conn,
                    full_backup,
                    require_usb_backup,
                    retry,
                    |roots, mask| meta.backup_to_members(&shared.meta_dir, roots, mask),
                )
            });
            let mut state = self.shared.state.lock().unwrap();
            match result {
                Ok((snapshot, report)) => {
                    Shared::update_metadata_backup_stats(&mut state.stats, &snapshot);
                    shutdown_report = ShutdownReport {
                        local_synced,
                        ..report
                    };
                }
                Err(error) => {
                    shutdown_report.member_errors = self.shared.backup_errors(error.to_string());
                    if crate::io::is_member_timeout(&error) {
                        backup_timeout = Err(error);
                    }
                }
            }
            state.metadata_backup.last_warning = shutdown_report.backup_warning();
        } else if self.is_faulted() {
            shutdown_report.member_errors = self.shared.backup_errors(
                "USB metadata backup skipped after pool fault".into(),
            );
        }
        lifecycle.member_locks.clear();
        let result = result.and(joined).and(synced).and(published).and(stopped).and(backup_timeout);
        lifecycle.shutdown_error = result.as_ref().err().map(ToString::to_string);
        lifecycle.shutdown_report = shutdown_report;
        result?;
        lifecycle
            .shutdown_report
            .clone()
            .require_portable(require_usb_backup)
    }
}

impl Drop for LegacyPoolEngine {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn wait_for_thread(worker: &JoinHandle<()>, timeout: Duration) -> bool {
    let start = Instant::now();
    while !worker.is_finished() {
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return false;
        }
        thread::sleep(remaining.min(Duration::from_millis(5)));
    }
    true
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
    check_meta_dir_overlap(&path, roots)?;
    Ok(path)
}

pub(crate) fn absolute_directory_path(path: &Path) -> std::io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            component => normalized.push(component.as_os_str()),
        }
    }
    Ok(normalized)
}

pub(crate) fn prospective_canonical_path(path: &Path) -> Result<PathBuf> {
    let absolute = absolute_directory_path(path)?;
    for ancestor in absolute.ancestors() {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => {
                let resolved = canonicalize(ancestor)?;
                if !fs::metadata(&resolved)?.is_dir() {
                    return Err(std::io::Error::from(std::io::ErrorKind::NotADirectory).into());
                }
                let suffix = absolute
                    .strip_prefix(ancestor)
                    .map_err(|_| PoolError::InvalidPath)?;
                return Ok(resolved.join(suffix));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    Err(PoolError::InvalidPath)
}

pub(crate) fn check_meta_dir_overlap(candidate: &Path, roots: &[PathBuf]) -> Result<()> {
    if roots.iter().any(|root| paths_overlap(candidate, root)) {
        return Err(PoolError::InvalidConfig(
            "metadata directory cannot overlap a member path".into(),
        ));
    }
    Ok(())
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    if a.starts_with(b) || b.starts_with(a) {
        return true;
    }
    #[cfg(windows)]
    {
        // Missing components retain the caller's casing until they are created.
        a.ancestors().any(|parent| same_member_root(parent, b))
            || b.ancestors().any(|parent| same_member_root(parent, a))
    }
    #[cfg(not(windows))]
    false
}

pub(crate) fn read_manifest(reader: impl std::io::Read) -> Result<PoolManifest> {
    let json: serde_json::Value = serde_json::from_reader(reader)?;
    let version = json
        .get("format_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| PoolError::InvalidConfig("manifest has no valid format version".into()))?;
    PoolFormat::try_from(u32::try_from(version)
        .map_err(|_| PoolError::UnsupportedFormat(format!("pool version {version}")))?)?;
    Ok(serde_json::from_value(json)?)
}

pub(crate) fn hold_manifest(path: &Path) -> std::io::Result<fs::File> {
    hold_manifest_with_access(path, false)
}

pub(crate) fn hold_manifest_with_access(path: &Path, read_only: bool) -> std::io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.read(true).write(!read_only);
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
    collect_member_paths(roots, |_, root| {
        if create {
            fs::create_dir_all(root).map_err(|error| member_path_io(root, error))?;
        }
        canonicalize(root).map_err(|error| member_path_io(root, error))
    })
}

fn member_path_io(path: &Path, source: std::io::Error) -> PoolError {
    PoolError::Io(std::io::Error::new(
        source.kind(),
        format!("{}: {source}", path.display()),
    ))
}

fn collect_member_paths(
    roots: &[PathBuf],
    resolve: impl Fn(usize, &Path) -> Result<PathBuf>,
) -> Result<Vec<PathBuf>> {
    let mut resolved = Vec::with_capacity(roots.len());
    for (idx, root) in roots.iter().enumerate() {
        let root = resolve(idx, root)?;
        if resolved
            .iter()
            .any(|other: &PathBuf| paths_overlap(&root, other))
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

pub(crate) fn recover_parity_compactions(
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
    for root in &roots {
        let path = root.join(MANIFEST_NAME);
        // The input position is independent of the persistent member ID.
        let bytes = fs::read(&path).map_err(|error| member_path_io(&path, error))?;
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

impl LockedPool {
    pub(crate) fn replay_pending_deletes(&mut self) -> Result<()> {
        let mask = self.manifest.payload_mask_key.as_deref()
            .map(PayloadMask::from_hex).transpose()?;
        delete::replay_pending_delete_log(
            &mut self.meta, &self.members, &self.locks, mask,
            Duration::from_millis(DEFAULT_MEMBER_IO_TIMEOUT_MS),
        )
    }
}

pub(crate) fn lock_pool(input: &[PathBuf], override_dir: Option<&Path>) -> Result<LockedPool> {
    let mut pool = lock_pool_with_access(input, override_dir, false, false)?;
    pool.replay_pending_deletes()?;
    Ok(pool)
}

pub(crate) fn lock_pool_for_replacement(input: &[PathBuf], meta_dir: &Path) -> Result<LockedPool> {
    // The failed member can still be a required target of unpublished deletions.
    // Replacement replays them after validating and enrolling its destination.
    lock_pool_with_access(input, Some(meta_dir), true, false)
}

fn lock_pool_with_access(
    input: &[PathBuf],
    override_dir: Option<&Path>,
    allow_missing: bool,
    read_only: bool,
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
    if manifest.format_version != FORMAT_VERSION {
        return Err(PoolError::UnsupportedV5Operation("legacy pool open or maintenance"));
    }
    let meta_dir = resolve_meta_dir(override_dir.unwrap_or(&manifest.meta_dir), &roots)?;
    let mut locks = Vec::with_capacity(roots.len());
    for (expected, root) in &manifests {
        let id = expected.member_id as usize;
        let file = hold_manifest_with_access(&root.join(MANIFEST_NAME), read_only)
            .map_err(|err| member_io_with_context(id, err))?;
        if read_manifest(&file)? != *expected {
            return Err(PoolError::MemberMismatch(
                "member changed during open".into(),
            ));
        }
        let data = fs::symlink_metadata(root.join("data")).map_err(|err| member_io_with_context(id, err))?;
        if !data.is_dir() {
            return Err(PoolError::InvalidPoolState(format!(
                "member {id} data path is not a directory"
            )));
        }
        locks.push(file);
    }
    for (_, root) in &manifests {
        recovery_log::check_supported_version(root)?;
    }
    let meta = if read_only {
        MetaStore::open_read_only(&meta_dir, &manifest.pool_id)?
    } else {
        MetaStore::open(&meta_dir, &manifest.pool_id)?
    };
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
    if !read_only {
        protect_directory(&meta_dir);
        if members.len() == records.len() {
            for (_, root, _) in &members {
                protect_directory(root);
            }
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
        .map_err(|err| member_io_with_context(id, err))?;
    serde_json::to_writer_pretty(&mut file, manifest)?;
    file.sync_all().map_err(|err| member_io_with_context(id, err))?;
    drop(file);
    rename_durable(&root.join(MANIFEST_TEMP), &root.join(MANIFEST_NAME), false)
        .map_err(|err| member_io_with_context(id, err))?;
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

fn preflight_init_meta(root: &Path, force: bool, prior_pools: &BTreeSet<String>) -> Result<()> {
    let db = root.join(DB_NAME);
    let mut has_db = false;
    let mut has_other_artifacts = false;
    for name in META_ARTIFACTS {
        if let Some(info) = existing_init_entry(&root.join(name))? {
            if !info.is_file() {
                return Err(PoolError::AlreadyExists);
            }
            if *name == DB_NAME {
                has_db = true;
            } else {
                has_other_artifacts = true;
            }
        }
    }
    let has_stage = check_init_cache(&root.join("stage"), "stg")?;
    let has_tails = check_init_cache(&root.join("tails"), "tail")?;
    let has_cache_data = has_stage || has_tails;
    if (has_db || has_other_artifacts || has_cache_data) && !force
        || !has_db && (has_other_artifacts || has_cache_data)
        || has_db && !MetaStore::can_reinitialize(&db, prior_pools, has_cache_data)
    {
        return Err(PoolError::AlreadyExists);
    }
    Ok(())
}

fn existing_init_entry(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(info) => {
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
                if info.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    return Err(PoolError::AlreadyExists);
                }
            }
            Ok(Some(info))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn check_init_cache(path: &Path, extension: &str) -> Result<bool> {
    let Some(info) = existing_init_entry(path)? else {
        return Ok(false);
    };
    if !info.is_dir() {
        return Err(PoolError::AlreadyExists);
    }
    let mut has_entries = false;
    let suffix = format!(".{extension}");
    for bucket in fs::read_dir(path)? {
        let bucket = bucket?;
        has_entries = true;
        if !bucket
            .file_name()
            .to_str()
            .is_some_and(|name| lowercase_hex(name, 2))
            || !existing_init_entry(&bucket.path())?.is_some_and(|info| info.is_dir())
        {
            return Err(PoolError::AlreadyExists);
        }
        for file in fs::read_dir(bucket.path())? {
            let file = file?;
            let valid_name = file.file_name().to_str().is_some_and(|name| {
                name.strip_suffix(".tmp")
                    .unwrap_or(name)
                    .strip_suffix(&suffix)
                    .is_some_and(|id| lowercase_hex(id, 16))
            });
            if !valid_name
                || !existing_init_entry(&file.path())?.is_some_and(|info| info.is_file())
            {
                return Err(PoolError::AlreadyExists);
            }
        }
    }
    Ok(has_entries)
}

fn lowercase_hex(value: &str, length: usize) -> bool {
    value.len() == length && value.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn preflight_init(root: &Path, force: bool) -> Result<()> {
    preflight_init_owner(root, force).map(|_| ())
}

fn preflight_init_owner(root: &Path, force: bool) -> Result<Option<String>> {
    match fs::symlink_metadata(root.join(crate::commit_v5::LOG_NAME)) {
        Ok(_) => return Err(PoolError::AlreadyExists),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
        Err(error) => return Err(error.into()),
    }
    let manifest = root.join(MANIFEST_NAME);
    let prior_pool = match fs::symlink_metadata(&manifest) {
        Ok(info) => {
            if !info.is_file() {
                return Err(invalid_init_manifest(&manifest, "expected a regular file"));
            }
            let observed = read_manifest(fs::File::open(&manifest)?)
                .map_err(|err| invalid_init_manifest(&manifest, err))?;
            if observed.format_version != FORMAT_VERSION {
                return Err(PoolError::UnsupportedV5Operation("overwrite a v5 member"));
            }
            let lock = hold_manifest(&manifest)?;
            let config =
                read_manifest(&lock).map_err(|err| invalid_init_manifest(&manifest, err))?;
            if config.format_version != FORMAT_VERSION {
                return Err(PoolError::UnsupportedV5Operation("overwrite a v5 member"));
            }
            if !force {
                return Err(PoolError::AlreadyExists);
            }
            Some(config.pool_id)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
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
            Ok(_) if prior_pool.is_none() => {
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
                if prior_pool.is_none() {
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
    Ok(prior_pool)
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
        let config = read_manifest(&lock)
            .map_err(|err| std::io::Error::other(invalid_init_manifest(&manifest, err)))?;
        if config.format_version != FORMAT_VERSION {
            return Err(std::io::Error::other(PoolError::UnsupportedV5Operation("overwrite a v5 member")));
        }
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

fn pool_device_report(
    roots: &[PathBuf],
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    raid_mode: RaidMode,
    pack_replication: u8,
) -> DeviceFaultDomainReport {
    let required = required_physical_devices(raid_mode, pack_replication).max(2);
    let mut report = inspect_member_devices_with_overrides(roots, overrides, required);
    report.protection_fault_domain_satisfied &= report.shared_volume_groups.is_empty()
        && report.shared_physical_disk_groups.is_empty()
        && report.unidentifiable_members.is_empty();
    report
}

fn required_physical_devices(raid_mode: RaidMode, pack_replication: u8) -> usize {
    usize::from(pack_replication).max(if raid_mode == RaidMode::Raid5 { 2 } else { 1 })
}

fn topology_for_members(
    members: &[MemberRoot],
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    manifest: &PoolManifest,
) -> DeviceFaultDomainReport {
    let roots: Vec<_> = members.iter().map(|(_, root, _)| root.clone()).collect();
    pool_device_report(&roots, overrides, manifest.raid_mode, manifest.pack_replication)
}

pub(crate) fn validate_device_fault_domains(
    roots: &[PathBuf],
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    raid_mode: RaidMode,
    pack_replication: u8,
    allow_shared_device_for_test: bool,
) -> Result<()> {
    let required = required_physical_devices(raid_mode, pack_replication);
    if required < 2 || allow_shared_device_for_test {
        return Ok(());
    }
    let report = pool_device_report(roots, overrides, raid_mode, pack_replication);
    if report.protection_fault_domain_satisfied {
        return Ok(());
    }
    Err(PoolError::InvalidConfig(format!(
        "protected pools require at least {required} independent physical devices and a unique, identified device for every member (found {} independent devices; shared volume groups: {:?}; shared physical disk groups: {:?}; unidentifiable members: {:?}). Use --allow-shared-device-for-test to override in tests",
        report.independent_physical_devices,
        report.shared_volume_groups,
        report.shared_physical_disk_groups,
        report.unidentifiable_members,
    )))
}

pub(crate) fn space(
    roots: &[MemberRoot],
    reserve_percent: u8,
    raid_mode: RaidMode,
    stripe_size: u64,
) -> Result<VolumeSpace> {
    space_with_identities(
        roots,
        reserve_percent,
        raid_mode,
        stripe_size,
        roots.iter().map(|(_, root, _)| crate::device_id::probe_member_identity(root).volume_id),
    )
}

fn space_with_identities(
    roots: &[MemberRoot],
    reserve_percent: u8,
    raid_mode: RaidMode,
    stripe_size: u64,
    volume_ids: impl Iterator<Item = Option<String>>,
) -> Result<VolumeSpace> {
    let members = measure_member_space(roots, reserve_percent)?;
    Ok(volume_from_distinct_volumes(members, raid_mode, stripe_size, volume_ids))
}

fn check_member_manifest((id, root, state): &MemberRoot) -> Result<()> {
    if *state == MemberState::Active
        && !root.join(MANIFEST_NAME).try_exists().map_err(|err| member_io_with_context(*id as usize, err))?
    {
        return Err(member_io(*id as usize, std::io::Error::new(
            std::io::ErrorKind::NotConnected, "member manifest missing",
        )));
    }
    Ok(())
}

fn measure_member_space(roots: &[MemberRoot], reserve_percent: u8) -> Result<Vec<MemberSpace>> {
    roots.iter().map(|member| measure_one_member(member, reserve_percent)).collect()
}

fn measure_one_member((member_id, root, state): &MemberRoot, reserve_percent: u8) -> Result<MemberSpace> {
    let (total_bytes, free_bytes) =
        disk_space(root).map_err(|err| member_io_with_context(*member_id as usize, err))?;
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
}

#[cfg(test)]
pub(crate) fn volume_from_members(members: Vec<MemberSpace>) -> VolumeSpace {
    volume_from_members_for_raid(members, RaidMode::Raid0, 0)
}

#[cfg(test)]
fn volume_from_members_for_raid(
    members: Vec<MemberSpace>,
    raid_mode: RaidMode,
    stripe_size: u64,
) -> VolumeSpace {
    volume_from_distinct_volumes(members, raid_mode, stripe_size, std::iter::repeat(None))
}

fn volume_from_distinct_volumes(
    members: Vec<MemberSpace>,
    raid_mode: RaidMode,
    stripe_size: u64,
    volume_ids: impl Iterator<Item = Option<String>>,
) -> VolumeSpace {
    let domains = write_space_domains(&members, volume_ids);
    volume_from_domains(members, raid_mode, stripe_size, &domains)
}

fn write_space_domains(
    members: &[MemberSpace],
    volume_ids: impl Iterator<Item = Option<String>>,
) -> BTreeMap<u32, u32> {
    let mut seen = BTreeMap::new();
    members
        .iter()
        .zip(volume_ids)
        .filter(|(member, _)| member.state == MemberState::Active)
        .map(|(member, volume_id)| {
            let id = member.member_id;
            let domain = volume_id.map_or(id, |volume| *seen.entry(volume).or_insert(id));
            (id, domain)
        })
        .collect()
}

fn volume_from_domains(
    members: Vec<MemberSpace>,
    raid_mode: RaidMode,
    stripe_size: u64,
    domains: &BTreeMap<u32, u32>,
) -> VolumeSpace {
    let distinct_active: Vec<_> = members
        .iter()
        .filter(|member| domains.get(&member.member_id) == Some(&member.member_id))
        .collect();
    let sum = |f: fn(&MemberSpace) -> u64| {
        distinct_active
            .iter()
            .map(|member| f(member))
            .fold(0u64, u64::saturating_add)
    };
    let physical_usable_total_bytes = sum(|m| m.usable_total_bytes);
    let physical_usable_free_bytes = sum(|m| m.usable_free_bytes);
    let (effective_total_bytes, effective_free_bytes) = if raid_mode == RaidMode::Raid5 {
        let total: Vec<_> = distinct_active
            .iter()
            .map(|m| m.usable_total_bytes)
            .collect();
        let free: Vec<_> = distinct_active
            .iter()
            .map(|m| m.usable_free_bytes)
            .collect();
        let total = raid5_logical_capacity(&total, stripe_size);
        (total, raid5_logical_capacity(&free, stripe_size).min(total))
    } else {
        (physical_usable_total_bytes, physical_usable_free_bytes)
    };
    VolumeSpace {
        effective_total_bytes,
        effective_free_bytes,
        theoretical_free_bytes: effective_free_bytes,
        reserved_write_bytes: 0,
        conservative_writable_bytes: 0,
        physical_usable_total_bytes,
        physical_usable_free_bytes,
        reserved_total_bytes: sum(|m| m.reserved_bytes),
        members,
    }
}

fn sum_space_bytes(bytes: &BTreeMap<u32, u64>) -> u64 {
    bytes.values().copied().fold(0, u64::saturating_add)
}

fn write_space_error(logical_bytes: u64) -> PoolError {
    PoolError::OutOfSpace(format!(
        "cannot fit {logical_bytes} bytes with shard and parity overhead"
    ))
}

fn append_stripe_count(size: u64, additional: u64, stripe: u64) -> u64 {
    if additional == 0 {
        return 0;
    }
    (size % stripe + additional).div_ceil(stripe)
}

#[derive(Default)]
struct WriteSpacePlan {
    stripes: u64,
    member_bytes: BTreeMap<u32, u64>,
}

fn raid_data_width(capacity: &CapacityPlacement, stripe_cost: u64) -> usize {
    capacity
        .feedback()
        .filter(|member| member.usable_free_bytes >= stripe_cost)
        .count()
        .saturating_sub(1)
        .max(1)
}

fn place_parity_frame(
    capacity: &mut CapacityPlacement,
    parity_cost: u64,
    stripe_cost: u64,
    hint_cost: impl Fn(u32) -> u64,
) -> Result<u32> {
    let only_data_disk = {
        let mut fitting = capacity
            .feedback()
            .filter(|member| member.usable_free_bytes >= stripe_cost + hint_cost(member.member_id));
        fitting
            .next()
            .filter(|_| fitting.next().is_none())
            .map(|m| m.member_id)
    };
    capacity.place_excluding(parity_cost, None, only_data_disk.as_slice())
}

fn plan_write_space(
    mut capacity: CapacityPlacement,
    raid_mode: RaidMode,
    stripe: u64,
    stripes: u64,
    first_hint: impl Fn(u32) -> u64,
) -> WriteSpacePlan {
    let mut plan = WriteSpacePlan::default();
    let mut data_members = BTreeSet::new();
    let mut last_hub = None;
    let frame = stripe + STRIPE_HEADER_LEN as u64;
    let parity_frame = stripe + parity::HEADER_LEN as u64;
    while plan.stripes < stripes {
        let mut next = capacity.clone();
        let remaining = stripes - plan.stripes;
        let mut excluded = Vec::new();
        let mut group = BTreeMap::<u32, (u64, u64)>::new();
        let width = if raid_mode == RaidMode::Raid5 {
            let width = raid_data_width(&next, frame) as u64;
            let hint = |id| {
                if data_members.contains(&id) {
                    0
                } else {
                    first_hint(id)
                }
            };
            let Ok(disk) = place_parity_frame(&mut next, parity_frame, frame, hint) else {
                break;
            };
            excluded.push(disk);
            group.insert(disk, (parity_frame, 0));
            width.min(remaining)
        } else {
            1
        };
        let mut placed = 0;
        for _ in 0..width {
            let hint = |id| {
                if data_members.contains(&id) {
                    0
                } else {
                    first_hint(id)
                }
            };
            let Ok(disk) = next.place_excluding_with_overhead(frame, last_hub, &excluded, hint)
            else {
                break;
            };
            let overhead = hint(disk);
            data_members.insert(disk);
            group.insert(disk, (frame, overhead));
            last_hub = next.hub_group(disk);
            excluded.push(disk);
            placed += 1;
        }
        if placed == 0 {
            break;
        }
        // Repeat a feasible group in bulk for large requests. Its hints were paid
        // on the first group, and each repetition keeps parity on a separate member.
        let mut repeats = if remaining > PUBLISH_STRIPES as u64 {
            (remaining - placed) / placed
        } else {
            0
        };
        for member in next.feedback() {
            if let Some(&(cost, _)) = group.get(&member.member_id) {
                repeats = repeats.min(member.usable_free_bytes / cost);
            }
        }
        for (disk, (cost, hint)) in group {
            let bulk = cost * repeats;
            next.debit(disk, bulk).expect("repeated group fits");
            *plan.member_bytes.entry(disk).or_default() += cost + hint + bulk;
        }
        if raid_mode == RaidMode::Raid5 {
            last_hub = None;
        }
        plan.stripes += placed * (1 + repeats);
        capacity = next;
    }
    plan
}

fn raid5_logical_capacity(capacities: &[u64], stripe_size: u64) -> u64 {
    let slot_bytes = stripe_size.saturating_add(STRIPE_HEADER_LEN as u64);
    if slot_bytes == 0 || stripe_size == 0 {
        return 0;
    }
    let mut sum = 0u128;
    let mut max_slots = 0u128;
    for &bytes in capacities {
        let slots = u128::from(bytes / slot_bytes);
        sum += slots;
        max_slots = max_slots.max(slots);
    }
    (sum - max_slots)
        .saturating_mul(u128::from(stripe_size))
        .min(u128::from(u64::MAX)) as u64
}

pub(crate) fn active_free(volume: &VolumeSpace) -> Vec<(u32, u64)> {
    active_member_free(&volume.members)
}

fn active_member_free(members: &[MemberSpace]) -> Vec<(u32, u64)> {
    members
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
    fn cancel_file_reservations(&self, file_id: u64) {
        let mut ledger = self.space_reservations.lock().unwrap();
        ledger.expire();
        ledger.entries.retain(|_, entry| entry.file_id != Some(file_id));
    }

    fn finish_stats_snapshot(&self, state: &State) -> PoolStatsSnapshot {
        let mut stats = self.stats_snapshot(state);
        stats.costs = self.costs.snapshot(self.metadata_costs.snapshot());
        if let Some(warning) = &state.metadata_backup.last_warning {
            stats.last_stats_error = Some(match stats.last_stats_error {
                Some(error) => format!("{error}. {warning}"),
                None => warning.clone(),
            });
        }
        stats
    }

    fn measure_volume_space(
        &self,
        manifests: bool,
        fault_on_timeout: bool,
    ) -> Result<VolumeSpace> {
        let members = self.probe_member_space_with_fault(manifests, fault_on_timeout)?;
        let mut ledger = self.space_reservations.lock().unwrap();
        ledger.expire();
        let held = ledger.held_bytes(None, None);
        let (mut volume, capacity) = self.reservation_space_for(members, &held)?;
        volume.reserved_write_bytes = sum_space_bytes(&held);
        if self.missing_members.is_empty() {
            let stripe = self.stripe();
            let limit = volume.physical_usable_free_bytes / stripe;
            let plan = plan_write_space(capacity, self.raid_mode, stripe, limit, |_| {
                MAX_SHARD_HINT_BYTES
            });
            volume.conservative_writable_bytes = plan.stripes * stripe;
        }
        Ok(volume)
    }

    fn reservation_space_for(
        &self,
        mut members: Vec<MemberSpace>,
        held: &BTreeMap<u32, u64>,
    ) -> Result<(VolumeSpace, CapacityPlacement)> {
        self.ensure_healthy()?;
        let placement = self.placement.lock().unwrap();
        let mut capacity = placement.capacity.clone();
        let mut limits = Vec::new();
        for (member, available) in members
            .iter_mut()
            .filter(|m| m.state == MemberState::Active)
            .zip(placement.capacity.feedback())
        {
            debug_assert_eq!(member.member_id, available.member_id);
            #[cfg(debug_assertions)]
            if placement.test_space {
                member.usable_free_bytes = available.usable_free_bytes;
                member.free_bytes = member.reserved_bytes + member.usable_free_bytes;
            }
            let id = member.member_id;
            let bytes = if self.space_domains.get(&id) == Some(&id) {
                let pending = placement
                    .shared_bytes_pending
                    .get(&id)
                    .copied()
                    .unwrap_or(0);
                member
                    .usable_free_bytes
                    .saturating_sub(pending)
                    .min(available.usable_free_bytes)
                    .saturating_sub(held.get(&id).copied().unwrap_or(0))
            } else {
                0
            };
            limits.push((id, bytes));
        }
        capacity.refresh(&limits);
        let volume = volume_from_domains(
            members,
            self.raid_mode,
            self.stripe(),
            &self.space_domains,
        );
        Ok((volume, capacity))
    }

    fn refresh_stats_with_fault<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        fault_on_timeout: bool,
    ) -> MutexGuard<'a, State> {
        if self.faulted.load(Ordering::Acquire) || state.closing || state.meta.is_none() {
            return state;
        }
        let usage_rev = state.meta().usage_rev();
        let physical_rev = state.physical_stats_rev;
        let queue_key = state.stats_queue_key();
        let reusable = state.cached_meta_stats.as_ref().filter(|cached| {
            !state.stats.stats_incomplete && cached.usage_rev == usage_rev
                && cached.physical_rev == physical_rev
        });
        if reusable.is_some_and(|cached| cached.queue_key == queue_key) {
            state.stats.stats_cache_hits += 1;
            return state;
        }
        let cached_physical = reusable.map(|cached| (cached.summary.clone(), cached.physical));
        state.stats.stats_recomputes += 1;
        let result: Result<_> = (|| {
            if let Some((summary, physical)) = cached_physical {
                return Ok((self.collect_meta_stats(&state, summary, physical)?, None));
            }
            let summary = state.meta_mut().cached_meta_usage_summary(self.stripe())?;
            let roots = self.members.iter()
                .map(|(id, root, _)| (*id as usize, root.clone()))
                .collect();
            let (physical, probes) = state.meta().physical_usage_plan(&roots)?;
            Ok((self.collect_meta_stats(&state, summary, physical)?, Some(probes)))
        })();
        let result: Result<_> = match result {
            Ok((mut cached, Some(probes))) => {
                drop(state);
                let measured = self.run_member_probes_with_fault(
                    self.probe_timeout(),
                    probes,
                    fault_on_timeout,
                    |probe| probe.measure(),
                );
                state = self.state.lock().unwrap();
                measured.map(|members| {
                    for (headers, pending) in members {
                        cached.physical.add_member(headers, pending);
                    }
                    cached
                })
            }
            Ok((cached, None)) => Ok(cached),
            Err(error) => Err(error),
        };
        match result {
            Ok(cached) if !state.closing && !self.faulted.load(Ordering::Acquire)
                && state.meta().usage_rev() == usage_rev
                && state.physical_stats_rev == physical_rev
                && state.stats_queue_key() == queue_key =>
            {
                state.cached_meta_stats = Some(cached);
                state.stats.stats_incomplete = false;
                state.stats.last_stats_error = None;
                state.stats.last_complete_stats_unix_ms = Some((now_ns() / 1_000_000) as u64);
            }
            Ok(_) => {}
            Err(error) => {
                state.stats.stats_incomplete = true;
                state.stats.last_stats_error = Some(error.to_string());
            }
        }
        state
    }

    fn probe_timeout(&self) -> Duration {
        self.backend.io_timeout().min(Duration::from_millis(DEFAULT_MEMBER_PROBE_TIMEOUT_MS))
    }

    // Probe OS paths independently of both State and the member data queues.
    // Dropping a receiver leaves a blocked syscall isolated in its own thread.
    fn run_member_probes<I: Send + 'static, T: Send + 'static>(
        &self,
        timeout: Duration,
        inputs: impl IntoIterator<Item = (usize, I)>,
        probe: impl Fn(I) -> Result<T> + Send + Sync + 'static,
    ) -> Result<Vec<T>> {
        self.run_member_probes_with_fault(timeout, inputs, true, probe)
    }

    fn run_member_probes_with_fault<I: Send + 'static, T: Send + 'static>(
        &self,
        timeout: Duration,
        inputs: impl IntoIterator<Item = (usize, I)>,
        fault_on_timeout: bool,
        probe: impl Fn(I) -> Result<T> + Send + Sync + 'static,
    ) -> Result<Vec<T>> {
        let mut measured = Vec::new();
        let mut error = None;
        for (_, result) in
            self.run_member_operations_with_fault(timeout, inputs, fault_on_timeout, probe)
        {
            match result {
                Ok(value) => measured.push(value),
                Err(err) if error.is_none() || crate::io::is_member_timeout(&err) => error = Some(err),
                Err(_) => {}
            }
        }
        error.map_or(Ok(measured), Err)
    }

    fn run_member_operations<I: Send + 'static, T: Send + 'static>(
        &self,
        timeout: Duration,
        inputs: impl IntoIterator<Item = (usize, I)>,
        operation: impl Fn(I) -> Result<T> + Send + Sync + 'static,
    ) -> Vec<(usize, Result<T>)> {
        self.run_member_operations_with_fault(timeout, inputs, true, operation)
    }

    fn run_member_operations_with_fault<I: Send + 'static, T: Send + 'static>(
        &self,
        timeout: Duration,
        inputs: impl IntoIterator<Item = (usize, I)>,
        fault_on_timeout: bool,
        operation: impl Fn(I) -> Result<T> + Send + Sync + 'static,
    ) -> Vec<(usize, Result<T>)> {
        let operation = Arc::new(operation);
        let started = Instant::now();
        let mut replies = Vec::new();
        let mut results = Vec::new();
        for (id, input) in inputs {
            if self.backend.member_unresponsive(id) {
                results.push((id, Err(member_timeout(id, "member I/O unresponsive"))));
                continue;
            }
            let operation = Arc::clone(&operation);
            let (send, receive) = mpsc::channel();
            let member_lock = self.member_locks.get(&id).and_then(Weak::upgrade);
            #[cfg(test)]
            let hook = self.member_probe_hook.lock().unwrap().clone();
            match thread::Builder::new()
                .name(format!("usbpool-probe-{id}"))
                .spawn(move || {
                    let _member_lock = member_lock;
                    #[cfg(test)]
                    if let Some(hook) = hook {
                        hook(id);
                    }
                    let _ = send.send(operation(input));
                }) {
                Ok(_) => replies.push((id, receive)),
                Err(error) => results.push((id, Err(error.into()))),
            }
        }
        for (id, receive) in replies {
            let result = match receive.recv_timeout(timeout.saturating_sub(started.elapsed())) {
                Ok(result) => result,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let reason = "member probe timed out";
                    if fault_on_timeout {
                        self.backend.mark_member_unresponsive(id, reason);
                    }
                    Err(member_timeout(id, reason))
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    Err(PoolError::InvalidPoolState(
                        "member probe stopped unexpectedly".into(),
                    ))
                }
            };
            results.push((id, result));
        }
        results
    }

    fn probe_member<T: Send + 'static>(
        &self,
        id: usize,
        probe: impl Fn(PathBuf) -> Result<T> + Send + Sync + 'static,
    ) -> Result<T> {
        self.ensure_healthy()?;
        let mut result = self.run_member_probes(
            self.probe_timeout(), [(id, self.root(id).to_owned())], probe,
        )?;
        Ok(result.pop().expect("one member probe result"))
    }

    fn probe_member_space(&self, manifests: bool) -> Result<Vec<MemberSpace>> {
        self.probe_member_space_with_fault(manifests, true)
    }

    fn probe_member_space_with_fault(
        &self,
        manifests: bool,
        fault_on_timeout: bool,
    ) -> Result<Vec<MemberSpace>> {
        self.ensure_healthy()?;
        let reserve = self.reserve_percent;
        self.run_member_probes_with_fault(
            self.probe_timeout(),
            self.members.iter().cloned().map(|member| (member.0 as usize, member)),
            fault_on_timeout,
            move |member| {
                if manifests {
                    check_member_manifest(&member)?;
                }
                let space = measure_one_member(&member, reserve)?;
                if manifests {
                    check_member_manifest(&member)?;
                }
                Ok(space)
            },
        )
    }

    fn stats_snapshot(&self, state: &State) -> PoolStatsSnapshot {
        if state.meta.is_none() {
            let mut snapshot = state.stats.clone();
            self.apply_stats_fault(&mut snapshot);
            return snapshot;
        }
        let backend = self.backend.stats();
        let mut snapshot = PoolStatsSnapshot {
            disks: backend.disks,
            compression: backend.compression,
            ssd_read_bytes: backend.ssd_read_bytes,
            ssd_read_requested_bytes: backend.ssd_read_requested_bytes,
            ssd_file_read_bytes: backend.ssd_file_read_bytes,
            ssd_verified_bytes: backend.ssd_verified_bytes,
            ssd_cache_hit_bytes: backend.ssd_cache_hit_bytes,
            client_bytes_read: backend.client_bytes_read,
            client_bytes_written: backend.client_bytes_written,
            ram_cache_cap_bytes: self.ram_cap,
            stage_cache_cap_bytes: self.stage_cap,
            ram_dirty_stripes: state.ram_dirty.len() as u64,
            ram_dirty_bytes: state.ram_dirty.len() as u64 * self.stripe(),
            ram_tail_bytes: state.tail_cache.dirty_bytes(),
            ram_clean_bytes: state.ram_clean.len() as u64 * self.stripe()
                + state.tail_cache.clean_bytes() + state.raid5_cache_bytes,
            pending_stage_bytes: self.pending_stage_bytes(state),
            pending_dirty_stripes: state.dirty.len() as u64,
            reserved_usb_bytes: self.reserved_usb_bytes,
            ..state.stats.clone()
        };
        snapshot.clean_cache_bytes = self.clean_cache_bytes(state) + snapshot.ram_clean_bytes;
        snapshot.clean_cache_hits += snapshot.ram_clean_hits;
        if let Some(cached) = &state.cached_meta_stats {
            let usage = cached.physical;
            snapshot.pending_tail_bytes = cached.pending_tail_bytes;
            snapshot.pending_drain_bytes = cached.pending_drain_bytes;
            snapshot.zero_stripes_skipped = snapshot.zero_stripes_skipped
                .saturating_add(cached.summary.zero_range_stripes)
                .saturating_add(cached.summary.zero_extent_count);
            snapshot.logical_usb_bytes = usage.logical_usb_bytes;
            snapshot.payload_usb_bytes = usage.payload_usb_bytes;
            snapshot.stripe_header_usb_bytes = usage.stripe_header_usb_bytes;
            snapshot.parity_usb_bytes = usage.parity_usb_bytes;
            snapshot.pack_overhead_usb_bytes = usage.pack_overhead_usb_bytes;
            snapshot.active_protected_usb_bytes = usage.active_protected_usb_bytes;
            snapshot.pending_reclaim_usb_bytes = usage.pending_reclaim_usb_bytes;
            snapshot.allocated_usb_bytes = usage.active_protected_usb_bytes
                .saturating_add(usage.pending_reclaim_usb_bytes);
            snapshot.physical_usb_bytes = usage.active_protected_usb_bytes;
            snapshot.compressed_original_bytes = usage.compressed_original_bytes;
            snapshot.compressed_physical_bytes = usage.compressed_physical_bytes;
            snapshot.hot_files_count = cached.summary.hot_files_count;
            snapshot.hot_tier_bytes = cached.hot_tier_bytes;
            snapshot.incompressible_files_skipped = cached.summary.incompressible_files_skipped;
        }
        self.apply_stats_fault(&mut snapshot);
        snapshot
    }

    fn apply_stats_fault(&self, snapshot: &mut PoolStatsSnapshot) {
        if self.faulted.load(Ordering::Acquire) {
            snapshot.stats_incomplete = true;
            if snapshot.last_stats_error.is_none() {
                snapshot.last_stats_error = Some(match self.backend.last_fault() {
                    Some(PoolFaultInfo { member_id: Some(id), reason }) => {
                        format!("pool faulted: member {id}: {reason}")
                    }
                    Some(PoolFaultInfo { reason, .. }) if !reason.starts_with("pool faulted") => {
                        format!("pool faulted: {reason}")
                    }
                    Some(PoolFaultInfo { reason, .. }) => reason,
                    None => "pool faulted".into(),
                });
            }
        }
    }

    fn collect_meta_stats(
        &self,
        state: &State,
        summary: CachedMetaUsageSummary,
        physical: MetaPhysicalUsage,
    ) -> Result<CachedMetaStats> {
        let meta = state.meta();
        let queue_key = state.stats_queue_key();
        let pending_tail_bytes = if queue_key.dirty_tails == 0 {
            summary.unpacked_tail_bytes
        } else {
            // The cached tail can replace a differently sized persisted tail.
            let persisted = meta.unpacked_tail_bytes(self.stripe(), |id| {
                !state.tail_cache.peek(id).is_some_and(|tail| tail.dirty)
            })?;
            let dirty: u64 = state.tail_cache.dirty_ids()
                .filter(|id| !meta.is_hot(*id))
                .map(|id| state.tail_cache.peek(id).unwrap().data.len() as u64)
                .sum();
            persisted + dirty
        };
        let pending_stripes = state.dirty.keys().chain(state.destaged.keys())
            .filter(|key| !meta.is_hot(key.0))
            .count() as u64;
        Ok(CachedMetaStats {
            usage_rev: meta.usage_rev(),
            physical_rev: state.physical_stats_rev,
            queue_key,
            summary,
            physical,
            pending_tail_bytes,
            pending_drain_bytes: pending_tail_bytes + self.stripe() * pending_stripes,
            hot_tier_bytes: meta.hot_entries().map(|entry| self.hot_bytes(state, entry)).sum(),
        })
    }

    fn stripe(&self) -> u64 {
        self.stripe_size
    }

    fn lock_open(&self) -> Result<MutexGuard<'_, State>> {
        let started = Instant::now();
        let state = self.state.lock().unwrap();
        self.costs.state_lock.record(started.elapsed());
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
        if self.read_only {
            return Err(PoolError::InvalidPoolState("pool was opened read-only".into()));
        }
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
        if let Some(error @ PoolError::MemberDisconnected { .. }) = result
            .as_ref()
            .err()
            .filter(|_| self.missing_members.is_empty())
        {
            let _state = self.state.lock().unwrap();
            self.backend.mark_faulted_with_error(error);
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
        self.stage_cap > 0 && !self.is_bypass_stream(state, id)
    }

    fn is_bypass_stream(&self, state: &State, id: u64) -> bool {
        self.dirty_class(state, id).is_bypass(state.stage_soft_bypass, state.stage_hard_bypass)
    }

    fn dirty_class(&self, state: &State, id: u64) -> DirtyClass {
        if state.meta().is_hot(id) {
            return DirtyClass::Hot;
        }
        let track = state.write_tracks.get(&id);
        let entry = state.meta().entry(id).ok();
        let limit = self.small_file_reserve_limit();
        if self.stage_cap > 0 {
            if track.is_some_and(|track| track.bypass_stage)
                || entry.is_some_and(|entry| entry.size > self.stage_cap)
            {
                return DirtyClass::Bypass;
            }
            return if entry.is_some_and(|entry| entry.random_writes > 0 || entry.size <= limit) {
                DirtyClass::Protected
            } else {
                DirtyClass::SoftBypass
            };
        }
        if entry.is_some_and(|entry| {
            entry.random_writes == 0
                && (entry.size > limit
                    || track.is_some_and(|track| track.sequential_bytes > limit))
        }) {
            DirtyClass::Bypass
        } else {
            DirtyClass::Protected
        }
    }

    fn refresh_dirty_policy(&self, state: &mut State, id: u64) {
        if let Some(file) = state.dirty_scheduler.files.get(&id) {
            let class = self.dirty_class(state, id);
            if class != file.class {
                state.dirty_scheduler.update(id, class, |_| {});
            }
        }
    }

    fn update_live(&self, state: &mut State, entry: &FileEntry) -> Result<()> {
        state.update_live(entry)?;
        self.refresh_dirty_policy(state, entry.id);
        Ok(())
    }

    fn bypass_ram_bytes(&self, state: &State) -> u64 {
        state.dirty_scheduler.bypass_count(state.stage_soft_bypass, state.stage_hard_bypass)
            as u64 * self.stripe()
    }

    fn ram_used_bytes(&self, state: &State) -> u64 {
        (state.ram_dirty.len() + state.ram_clean.len()) as u64 * self.stripe()
            + state.tail_cache.total_bytes() + state.raid5_cache_bytes
    }

    fn evict_ram_clean(&self, state: &mut State, keep_tail: Option<u64>) -> bool {
        if let Some((_, (_, data))) = state.raid5_cache.pop_lru() {
            state.raid5_cache_bytes -= data.len() as u64;
            true
        } else if let Some((key, _)) = state.ram_clean.pop_lru() {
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
            if !state.packing_files.contains(&file_id) && !state.is_file_mutating(file_id) {
                return Ok((mutation, state));
            }
            drop(mutation);
            #[cfg(test)]
            if state.packing_files.contains(&file_id) {
                self.pack_test_event(packs::PackTestEvent::PinWait);
            }
            let state = self.wait_for_change(state);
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
            if !state.packing_files.contains(&file_id) && !state.is_file_mutating(file_id) {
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
            let state = self.wait_for_change(state);
            if state.closing || state.stop {
                return Err(closed());
            }
            self.ensure_healthy()?;
        }
    }

    fn try_begin_concurrent_write_through(
        &self,
        file_id: u64,
        offset: u64,
        len: u64,
    ) -> Result<Option<(ConcurrentFileWrite<'_>, MutexGuard<'_, State>, FileEntry)>> {
        let stripe = self.stripe();
        loop {
            let mutation = self.mutations.read().unwrap();
            let mut state = self.lock_write()?;
            if state.packing_files.contains(&file_id) || state.mutating_files.contains(&file_id) {
                drop(mutation);
                #[cfg(test)]
                if state.packing_files.contains(&file_id) {
                    self.pack_test_event(packs::PackTestEvent::PinWait);
                }
                let state = self.wait_for_change(state);
                if state.closing || state.stop {
                    return Err(closed());
                }
                self.ensure_healthy()?;
                continue;
            }
            let entry = state.meta().stat_id(file_id)?;
            require_file(&entry)?;
            let end = offset.checked_add(len).ok_or_else(size_error)?;
            validate_size(end)?;
            let target = entry.size.max(end);
            let old_tail_start = (entry.size / stripe) * stripe;
            let touches_tail = !entry.size.is_multiple_of(stripe) && end > old_tail_start;
            let may_promote_hot = self.stage_cap > 0
                && self.auto_tier.enabled
                && self.tier_after_write(&entry, true, target) != FileTier::Normal;
            if entry.tier != FileTier::Normal
                || self.tier_after_write(&entry, false, target) != FileTier::Normal
                || may_promote_hot
                || touches_tail
                || state.dirty.range((file_id, 0)..=(file_id, u64::MAX)).next().is_some()
                || state.meta().get_small_pack_entry(file_id)?.is_some()
            {
                return Ok(None);
            }
            *state.concurrent_writes.entry(file_id).or_default() += 1;
            return Ok(Some((
                ConcurrentFileWrite {
                    shared: self,
                    file_id,
                    active: true,
                    _mutation: mutation,
                },
                state,
                entry,
            )));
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
                !state.packing_files.contains(id) && !state.is_file_mutating(*id)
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
            let state = self.wait_for_change(state);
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
        let requested = buf.len() as u64;
        let stats = self.backend.stats_counters();
        if let Some(undo) = state.rescue_undo.get(&(id, -1)) {
            buf.copy_from_slice(&undo.data[offset as usize..][..buf.len()]);
            state.stats.legacy_unverified_reads +=
                u64::from(undo.tail_meta.and_then(|record| record.crc32).is_none());
            stats.record_ssd_read(requested, 0, 0, 0);
        } else if let Some(data) = state.tail_cache.get(id) {
            buf.copy_from_slice(&data.data[offset as usize..][..buf.len()]);
            state.stats.ram_clean_hits += u64::from(!data.dirty);
            stats.record_ssd_read(requested, 0, 0, requested);
        } else {
            let tail_len = entry.size % self.stripe();
            let mut bytes = tail::TailReadBytes::default();
            let result = tail::verify_local_tail(
                &self.meta_dir,
                self.payload_mask.as_ref(),
                &self.pool_id,
                id,
                entry.size - tail_len,
                tail_len as usize,
                state.meta().local_tail(id),
                &mut bytes,
            );
            stats.record_ssd_read(requested, bytes.file_read, bytes.verified, 0);
            let (full_tail, verified) = result.into_read_result()?;
            buf.copy_from_slice(&full_tail[offset as usize..][..buf.len()]);
            if !verified {
                state.stats.legacy_unverified_reads += 1;
            } else if self.ram_used_bytes(state) + tail_len <= self.ram_cap {
                state.tail_cache.insert_clean(id, full_tail);
            }
        }
        state.stats.tail_bytes_read += requested;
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
        } else if state.is_stage_dirty(&key) {
            self.read_stage(state, key, within, buf, true)?;
        } else if let Some(entry) = state.clean_cache.get(&key).copied() {
            if state.extent(key.0, key.1) == Some(entry.source) {
                let stripe = self.stripe();
                let checked = state.stage.read_clean_slice(
                    &self.pool_id, key, stripe as usize, entry, within, buf,
                );
                if let Ok(valid) = checked {
                    self.backend.stats_counters().record_ssd_read(buf.len() as u64, stripe, stripe, 0);
                    if valid {
                        state.stats.clean_cache_hits += 1;
                        state.stats.stage_bytes_read += buf.len() as u64;
                        return Ok(true);
                    }
                }
            }
            state.remove_clean(key);
            state.remove_raid5_cache_entry(key);
            // The index was removed first, so physical reclamation can be best effort.
            let _ = self.reclaim_stage_ranges(state, &[key]);
            return Ok(false);
        } else {
            return Ok(false);
        }
        Ok(true)
    }

    fn clean_read_candidate(&self, state: &State, key: StripeKey) -> Option<CleanStageEntry> {
        let entry = *state.clean_cache.peek(&key)?;
        let (id, idx) = key;
        if self.faulted.load(Ordering::Acquire)
            || state.is_file_mutating(id)
            || state.in_flight.contains(&key)
            || state.dirty.contains_key(&key)
            || state.ram_dirty.contains_key(&key)
            || state.ram_clean.contains(&key)
            || state.destaged_stage.contains_key(&key)
            || state.rescue_undo.contains_key(&(id, idx as i64))
        {
            return None;
        }
        (state.extent(id, idx) == Some(entry.source)).then_some(entry)
    }

    fn read_clean_unlocked<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        key: StripeKey,
        entry: CleanStageEntry,
        file_size: u64,
        offset: u64,
        buf: &mut [u8],
    ) -> (MutexGuard<'a, State>, bool) {
        let id = key.0;
        let stripe = self.stripe();
        let data_epoch = state.data_epoch(id);
        let read = state.stage.snapshot_clean_read(id);
        let mut data = state.stage.take_verify_buf();
        drop(state);

        let start = Instant::now();
        data.resize(stripe as usize, 0);
        let checked = read.verify(&self.pool_id, key, entry, &mut data);
        let elapsed_us = start.elapsed().as_micros() as u64;

        let mut state = self.state.lock().unwrap();
        let end = offset + buf.len() as u64;
        let accepted = matches!(checked, Ok((_, true)))
            && !state.closing
            && state.data_epoch(id) == data_epoch
            && state.meta().entry(id).is_ok_and(|file| {
                file.size == file_size && file.kind == NodeKind::File
            })
            && self.clean_read_candidate(&state, key) == Some(entry)
            && !state.has_read_ahead(id, offset, data_epoch)
            && !state.meta().live_lost_ranges(id).iter().any(|&(start, size)| {
                start < end && offset < start + size
            });
        if checked.is_ok() {
            self.backend.stats_counters().record_ssd_read(
                if accepted { buf.len() as u64 } else { 0 }, stripe, stripe, 0,
            );
        }
        if accepted {
            // Publish bytes and touch the LRU only while the snapshot still matches.
            let within = (offset % stripe) as usize;
            buf.copy_from_slice(&data[within..][..buf.len()]);
            state.clean_cache.promote(&key);
            state.stage.keep_clean_read_file(id, checked.unwrap().0);
            state.stats.clean_cache_hits += 1;
            state.stats.stage_bytes_read += buf.len() as u64;
            state.stats.unlocked_clean_read_count += 1;
            state.stats.unlocked_clean_read_us += elapsed_us;
        } else {
            // Let the locked path decide whether the current entry needs eviction.
            state.stats.unlocked_clean_read_retries += 1;
        }
        if !state.closing {
            state.stage.keep_verify_buf(data);
        }
        (state, accepted)
    }

    fn read_stage(
        &self,
        state: &mut State,
        key: StripeKey,
        within: usize,
        buf: &mut [u8],
        allow_verified_cache: bool,
    ) -> Result<()> {
        let (id, idx) = key;
        let stripe = self.stripe();
        debug_assert!(state.is_stage_dirty(&key));
        debug_assert!(within + buf.len() <= stripe as usize);
        let mut bytes = StageReadOutcome {
            requested_bytes: buf.len() as u64,
            checksum_ok: true,
            ..StageReadOutcome::default()
        };
        let pending = state.pending_stripes.get(&key).and_then(Option::as_ref);
        let checksum = state.dirty.get(&key).and_then(|entry| {
            entry.crc32.map(|crc| (entry.write_gen, crc))
        });
        let result = if let Some(data) = pending.or_else(|| {
            state.rescue_undo.get(&(id, idx as i64)).map(|undo| &undo.data)
        }) {
            buf.copy_from_slice(&data[within..][..buf.len()]);
            Ok(())
        } else if let Some((write_gen, expected)) = checksum {
            if allow_verified_cache {
                state.stage.read_verified_slice(
                    &self.pool_id, id, idx, write_gen, stripe as usize, expected, within, buf,
                ).map(|outcome| bytes = outcome)
            } else {
                // Destaging independently verifies the backing before publishing to USB.
                debug_assert_eq!((within, buf.len()), (0, stripe as usize));
                state.stage.read_verified(
                    &self.pool_id, id, idx, stripe as usize, expected, buf,
                ).map(|checksum_ok| {
                    bytes.checksum_ok = checksum_ok;
                    bytes.file_read_bytes = stripe;
                    bytes.verified_bytes = stripe;
                })
            }
        } else {
            state.stage.read(id, idx * stripe + within as u64, buf)
                .map(|()| bytes.file_read_bytes = bytes.requested_bytes)
        };
        self.backend.stats_counters().record_ssd_read(
            bytes.requested_bytes, bytes.file_read_bytes, bytes.verified_bytes, bytes.cache_hit_bytes,
        );
        result?;
        if !bytes.checksum_ok {
            state.stage.invalidate_verified_range(
                id, idx * stripe, stripe as usize, stripe as usize,
            );
            return Err(PoolError::InvalidPoolState(format!(
                "corrupted SSD stage stripe ({id}, {idx})"
            )));
        }
        state.stats.stage_bytes_read += bytes.requested_bytes;
        Ok(())
    }

    fn shard_has_frame_prefix(&self, id: u64, disk_idx: usize) -> Result<bool> {
        let mut magic = [0; 9];
        let op = DiskReadOp {
            disk_idx,
            shard_offset: 0,
            buf_offset: 0,
            len: magic.len(),
        };
        self.backend
            .dispatch_reads(id, &[op], magic.len())?
            .read_into(&mut magic)?;
        Ok(magic.starts_with(b"USBSHDR1") || shard_frame::has_stripe_prefix(&magic))
    }

    fn cache_verified_stripe(&self, id: u64, slice: &ReadSlice, data: &[u8]) {
        if self.ram_cap < self.stripe() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        let key = (id, slice.index);
        if state.closing
            || state.is_file_mutating(id)
            || state.ram_dirty.contains_key(&key)
            || state.is_stage_dirty(&key)
            || state.extent(id, slice.index) != Some(slice.extent)
            || state.ram_clean.contains(&key)
        {
            return;
        }
        while self.ram_used_bytes(&state) + self.stripe() > self.ram_cap {
            // Keep existing cache entries during whole-stripe scans.
            if slice.len == data.len() || !self.evict_ram_clean(&mut state, None) {
                return;
            }
        }
        state.ram_clean.put(key, data.to_vec());
        state.ram_clean_keys.insert(key);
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
        self.read_at_with_ahead(id, offset, buf, check_loss, true)
    }

    fn read_at_with_ahead(
        &self,
        id: u64,
        offset: u64,
        buf: &mut [u8],
        check_loss: bool,
        use_ahead: bool,
    ) -> Result<usize> {
        let (ahead, pending, raid_reads, packed_tail, len) = {
            let mut state = self.lock_open()?;
            let mut try_unlocked = self.unlocked_clean_read && check_loss && use_ahead;
            let (entry, len, stripe, full_end, full_len, clean_hit) = loop {
                let entry = state.meta().stat_id(id)?;
                require_file(&entry)?;
                let len = entry.size.saturating_sub(offset).min(buf.len() as u64) as usize;
                if len == 0 {
                    return Ok(0);
                }
                let end = offset + len as u64;
                let stripe = self.stripe();
                let full_end = entry.size / stripe * stripe;
                let full_len = full_end.saturating_sub(offset).min(len as u64) as usize;
                if full_len > 0 {
                    let first_idx = offset / stripe;
                    let last_idx = (offset + full_len as u64 - 1) / stripe;
                    if state
                        .in_flight
                        .iter()
                        .any(|&(file, idx)| file == id && (first_idx..=last_idx).contains(&idx))
                    {
                        state = self.wait_for_change(state);
                        if state.closing {
                            return Err(closed());
                        }
                        self.ensure_healthy()?;
                        continue;
                    }
                }
                if check_loss && state.meta().live_lost_ranges(id).iter().any(|&(start, size)| {
                    start < end && offset < start + size
                }) {
                    return Err(PoolError::InvalidPoolState(format!(
                        "file {id} has unrecovered lost data in range {offset}..{end}"
                    )));
                }
                let key = (id, offset / stripe);
                if try_unlocked
                    && full_len == len
                    && (end - 1) / stripe == key.1
                    && !state.has_read_ahead(id, offset, state.data_epoch(id))
                {
                    if let Some(clean) = self.clean_read_candidate(&state, key) {
                        try_unlocked = false;
                        let (relocked, accepted) = self.read_clean_unlocked(
                            state, key, clean, entry.size, offset, &mut buf[..len],
                        );
                        state = relocked;
                        if accepted {
                            break (entry, len, stripe, full_end, full_len, true);
                        }
                        if state.closing {
                            return Err(closed());
                        }
                        continue;
                    }
                }
                break (entry, len, stripe, full_end, full_len, false);
            };
            let previous = state.reads.pop(&id);
            let sequential = use_ahead && previous.as_ref().is_some_and(|read| read.end == offset);
            let data_epoch = state.data_epoch(id);
            let ahead = previous
                .and_then(|read| read.ahead)
                .filter(|ahead| use_ahead && ahead.covers(offset, data_epoch));
            let cached = if clean_hit {
                len
            } else {
                ahead.as_ref().map_or(0, |ahead| {
                    full_len.min(ahead.len - (offset - ahead.offset) as usize)
                })
            };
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
                        state.checked_extent(id, position / stripe)?,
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
                && !state.is_file_mutating(id)
                && self.missing_members.is_empty()
                && self.raid_mode != RaidMode::Raid5
                && ahead.is_none()
                && end < full_end
                && !self.faulted.load(Ordering::Acquire)
            {
                let row = stripe * self.active_members as u64;
                let limit = (end + row).min(full_end);
                let cached_prefix = if end % stripe != 0 {
                    state
                        .ram_clean
                        .peek(&(id, end / stripe))
                        .map_or(&[][..], |data| &data[(end % stripe) as usize..])
                } else {
                    &[]
                };
                let start = end + cached_prefix.len() as u64;
                let limit = if start < limit {
                    let range = (id, start / stripe)..=(id, (limit - 1) / stripe);
                    let first_cached = state
                        .dirty
                        .range(range.clone())
                        .next()
                        .map(|(key, _)| key)
                        .into_iter()
                        .chain(state.ram_dirty.range(range.clone()).next().map(|(key, _)| key))
                        .chain(state.clean_keys.range(range.clone()).next())
                        .chain(state.ram_clean_keys.range(range).next())
                        .min();
                    first_cached.map_or(limit, |&(_, idx)| limit.min(idx * stripe))
                } else {
                    limit
                };
                if start < limit {
                    let mut ops = ReadPlan::default();
                    let mut position = start;
                    while position < limit {
                        let within = position % stripe;
                        let count = (stripe - within).min(limit - position);
                        let Ok(extent) = state.checked_extent(id, position / stripe) else {
                            break;
                        };
                        ops.push(
                            position / stripe,
                            extent,
                            within as usize,
                            (position - end) as usize,
                            count as usize,
                        );
                        position += count;
                    }
                    if position > start {
                        next = Some(ReadAhead {
                            data_epoch,
                            offset: end,
                            len: (position - end) as usize,
                            data: Arc::new(Mutex::new(ReadAheadData::Pending {
                                read: ops.dispatch(self, id)?,
                                cached_prefix: cached_prefix.to_vec(),
                            })),
                        });
                    }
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
        let cache_verified = |slice: &ReadSlice, data: &[u8]| {
            self.cache_verified_stripe(id, slice, data);
        };
        if let Some(ahead) = ahead {
            let mut data = ahead.data.lock().unwrap();
            if matches!(*data, ReadAheadData::Pending { .. }) {
                let ReadAheadData::Pending { read, cached_prefix } =
                    std::mem::replace(&mut *data, ReadAheadData::Failed)
                else {
                    unreachable!();
                };
                let mut buffer = vec![0; ahead.len];
                buffer[..cached_prefix.len()].copy_from_slice(&cached_prefix);
                let result = read.read_into(self, &mut buffer, cache_verified);
                if self.state.lock().unwrap().data_epoch(id) != ahead.data_epoch {
                    drop(data);
                    return self.read_at_with_ahead(id, offset, buf, check_loss, false);
                }
                result?;
                *data = ReadAheadData::Ready(buffer);
            }
            let ReadAheadData::Ready(data) = &*data else {
                return Err(PoolError::InvalidPoolState("read-ahead failed".into()));
            };
            let within = (offset - ahead.offset) as usize;
            let count = len.min(ahead.len - within);
            let state = self.lock_open()?;
            if state.data_epoch(id) != ahead.data_epoch || state.meta().entry(id).is_err() {
                drop(state);
                return self.read_at_with_ahead(id, offset, buf, check_loss, false);
            }
            buf[..count].copy_from_slice(&data[within..within + count]);
        }
        if let Some(pending) = pending {
            pending.read_into(self, buf, cache_verified)?;
        }
        Ok(len)
    }

    fn zero_full_stripes<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
        first: u64,
        end: u64,
    ) -> Result<MutexGuard<'a, State>> {
        while self.has_active_file_io(&state, id) || state.parity_compacting {
            state = self.wait_for_change(state);
            self.ensure_waiting_pool_open(&state)?;
        }
        let stripe = self.stripe();
        let mut entry = state.meta().stat_id(id)?;
        let mut saved_size = state.pending_files.get(&id).map_or(entry.size, |file| file.saved_size);
        if !saved_size.is_multiple_of(stripe) && saved_size / stripe < first {
            // Advancing the durable EOF would retire the old tail. Preserve
            // its promoted stripe first when it is outside the zero range.
            let idx = saved_size / stripe;
            let key = (id, idx);
            if let Some(data) = state.ram_dirty.get(&key).cloned() {
                let buffer = WriteBuffer { stripes: vec![idx], data };
                state = self.write_through(state, &mut entry, &buffer, false, 0..0, false)?;
                state.remove_dirty(key);
            } else {
                self.flush_pending(&mut state, Some(id), false)?;
            }
            entry = state.meta().stat_id(id)?;
            saved_size = state.pending_files.get(&id).map_or(entry.size, |file| file.saved_size);
        }
        let promoted_tail = saved_size < end * stripe && !saved_size.is_multiple_of(stripe);
        entry.modified_ns = now_ns();
        entry.last_write_ns = entry.modified_ns;
        let result = state.meta_mut().commit_zero_range(&entry, saved_size, first, end);
        self.commit_result(&mut state, result)?;

        let range = (id, first)..(id, end);
        let mut reclaim_stage = false;
        while let Some((&key, _)) = state.dirty.range(range.clone()).next() {
            let (dirty, _) = state.remove_dirty(key);
            reclaim_stage |= dirty.location == DirtyLocation::Stage;
            state.pending_stripes.remove(&key);
        }
        while let Some((&key, _)) = state.pending_extents.range(range.clone()).next() {
            state.pending_extents.remove(&key);
            state.destaged.remove(&key);
            reclaim_stage |= state.destaged_stage.remove(&key).is_some();
        }
        let State { pending_parity, pending_extents, .. } = &mut *state;
        pending_parity.retain(|group| {
            group.file_id() != id
                || group.stripes.iter().any(|(key, extent)| pending_extents.get(key) == Some(extent))
        });
        while let Some(&key) = state.clean_keys.range(range.clone()).next() {
            state.remove_clean(key);
            reclaim_stage = true;
        }
        while let Some(&key) = state.ram_clean_keys.range(range.clone()).next() {
            state.remove_ram_clean(key);
        }
        let raid_keys: Vec<_> = state.raid5_cache.iter()
            .filter_map(|(&key, _)| range.contains(&key).then_some(key))
            .collect();
        for key in raid_keys {
            state.remove_raid5_cache_entry(key);
        }
        state.publish_data_change(id);
        state.invalidate_physical_stats();
        state.invalidate_recovery(id);
        state.recovery_ready.insert(id);
        if let Some(track) = state.write_tracks.get_mut(&id) {
            track.consume_unwritten(first * stripe, end * stripe);
            track.last_end = Some(end * stripe);
        }
        if promoted_tail {
            state.shadow_unpacked.remove(&id);
        }
        self.update_saved_size(&mut state, id, saved_size.max(end * stripe))?;
        self.update_stage_bypass(&mut state);
        self.changed.notify_all();
        if promoted_tail {
            self.remove_tail(id)?;
        }
        if reclaim_stage {
            state.stage.punch(id, first * stripe, end * stripe);
            let result = self.trim_stage(&mut state, id);
            self.commit_result(&mut state, result)?;
        }
        Ok(state)
    }

    fn grow_or_write<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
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
        state.invalidate_recovery(id);
        let old_tail_start = old_full * stripe;
        let retains_old_tail = offset > old_tail_start || end < entry.size || data.is_empty();
        let writes_old_tail = if old_full == new_full {
            target != entry.size || end > old_tail_start
        } else {
            old_full < last
        };
        // A write spanning full stripes can publish those stripes in batches.
        // Check the old tail before starting any batch that will retain its bytes.
        if first < last
            && entry.size > old_tail_start
            && writes_old_tail
            && retains_old_tail
            && state.tail_cache.peek(id).is_none()
            && state.meta().get_small_pack_entry(id)?.is_none()
            && !state.meta().lost_ranges(id).iter().any(|&(start, len)| {
                old_tail_start.max(start) < entry.size.min(start + len)
            })
        {
            self.read_tail(&mut state, &entry, 0, &mut [])?;
        }
        let zero_preallocation = data.is_empty()
            && entry.size == 0
            && self.tier_after_write(&entry, false, target) == FileTier::Normal;
        let mut write_time = None;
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
                let State { write_tracks, open_handles, .. } = &mut *state;
                let mut removed = Vec::new();
                // Keep continuity for the current writer, including direct API callers.
                write_tracks.retain(|&file, track| {
                    let keep = file == id || track.bypass_stage || !track.unwritten.is_empty()
                        || open_handles.contains_key(&file);
                    if !keep && self.stage_cap == 0 {
                        removed.push(file);
                    }
                    keep
                });
                for file in removed {
                    self.refresh_dirty_policy(&mut state, file);
                }
            }
            self.refresh_dirty_policy(&mut state, id);
            if target != entry.size || end > new_full * stripe
                || self.tier_after_write(&entry, random, target) != FileTier::Normal
            {
                state = self.unpack_small_file(state, id)?;
            }
            let staged = self.mode == CacheMode::WriteBack
                || (self.stage_cap > 0 && self.tier_after_write(&entry, random, target) != FileTier::Normal)
                || state.dirty.range((id, 0)..=(id, u64::MAX)).next().is_some();
            let tail_state = if first >= last {
                Some(state)
            } else {
                drop(state);
                None
            };
            (random, staged, tail_state)
        };
        if zero_preallocation && first < last {
            // These metadata-only ranges enter zero_stripes_skipped without encoding.
            let mut state = self.lock_write()?;
            state.reads.pop(&id);
            self.record_write(&mut entry, false, target, &mut write_time);
            entry.size = last * stripe;
            let result = state.meta_mut().commit_zero_preallocation(&entry, first, last - first);
            self.commit_result(&mut state, result)?;
            state.publish_data_change(id);
            self.refresh_dirty_policy(&mut state, id);
            state.recovery_ready.insert(id);
            drop(self.publish_ready_recovery(state)?);
            first = last;
        }
        while first < last {
            let direct_stage = self.stage_cap > 0 && self.tier_after_write(&entry, random, target) != FileTier::Normal;
            let batch_width = if !staged {
                self.write_through_batch_width()?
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
                    PendingWriteRead::Raid0(pending) => {
                        pending.read_into(self, &mut buffer.data, |_, _| {})?;
                    }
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
                state.meta_mut().clear_lost_range(id, offset.max(first * stripe), end.min(batch_end * stripe));
                if promoted_tail {
                    state.tail_cache.remove(id);
                }
                if state.pending_stripes.len() >= self.publish_limit() {
                    self.flush_pending(&mut state, None, false)?;
                }
            } else {
                state = self.write_through(state, &mut entry, &buffer, promoted_tail, offset..end, false)?;
            }
            if was_hot || entry.tier != FileTier::Normal || !state.compact.is_empty() {
                self.changed.notify_all();
            }
            if staged {
                drop(self.publish_ready_recovery(state)?);
            } else {
                drop(state);
            }
            first = batch_end;
        }
        if !staged && tail_state.is_none() {
            let state = self.lock_write()?;
            if !state.open_handles.contains_key(&id) {
                drop(self.publish_ready_recovery(state)?);
            }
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
            let mut tail = if overwrite_tail {
                state.tail_cache.remove(id);
                Vec::new()
            } else if let Some(entry) = state.tail_cache.remove(id) {
                entry.data
            } else {
                let mut prior = vec![0; entry.size.saturating_sub(full_end) as usize];
                if !prior.is_empty() {
                    match self.read_tail(&mut state, &entry, 0, &mut prior) {
                        Err(PoolError::Io(error))
                            if error.kind() == std::io::ErrorKind::NotFound
                                && state.meta().live_lost_ranges(id).iter().any(|&(start, len)| {
                                    full_end < start + len && start < entry.size
                                }) =>
                        {
                            return Err(PoolError::InvalidPoolState(format!(
                                "partial write would retain unrecovered tail data in file {id}"
                            )));
                        }
                        result => result?,
                    }
                }
                prior
            };
            tail.resize((target - full_end) as usize, 0);
            self.patch_stripe(&mut tail, new_full, offset, data);
            self.record_write(&mut entry, random, target, &mut write_time);
            entry.size = target;
            self.update_live(&mut state, &entry)?;
            state.tail_cache.insert_dirty(id, tail.into_boxed_slice().into_vec());
            state.publish_data_change(id);
            if !data.is_empty() {
                state.meta_mut().clear_lost_range(id, offset.max(full_end), end);
            }
            state.tail_stats_rev = state.tail_stats_rev.wrapping_add(1);
            state.recovery_pending.insert(id);
            drop(self.publish_ready_recovery(state)?);
            self.changed.notify_all();
        } else if let Some(state) = tail_state {
            drop(self.publish_ready_recovery(state)?);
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
        state = self.publish_ready_recovery(state)?;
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

    fn wait_for_change<'a>(&self, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        // The backend sets its atomic fault flag without acquiring State.
        // Recheck the predicate even if that notification raced this wait.
        self.changed.wait_timeout(state, Duration::from_millis(100)).unwrap().0
    }

    fn ensure_waiting_pool_open(&self, state: &State) -> Result<()> {
        self.ensure_healthy()?;
        if state.closing {
            return Err(closed());
        }
        Ok(())
    }

    fn wait_for_progress<'a>(&self, mut state: MutexGuard<'a, State>) -> Result<MutexGuard<'a, State>> {
        self.ensure_waiting_pool_open(&state)?;
        if let Some(error) = &state.space_error {
            return Err(PoolError::OutOfSpace(error.clone()));
        }
        state.urgent = true;
        self.changed.notify_all();
        state = self.wait_for_change(state);
        self.ensure_waiting_pool_open(&state)?;
        Ok(state)
    }

    fn wait_for_ram_progress<'a>(
        &self,
        mut state: MutexGuard<'a, State>,
        is_tail: bool,
    ) -> Result<MutexGuard<'a, State>> {
        self.ensure_waiting_pool_open(&state)?;
        if let Some(error) = &state.space_error {
            return Err(PoolError::OutOfSpace(error.clone()));
        }
        state.ram_waiters += 1;
        state.tail_waiters += usize::from(is_tail);
        state.urgent = true;
        self.changed.notify_all();
        state = self.wait_for_change(state);
        state.ram_waiters -= 1;
        state.tail_waiters -= usize::from(is_tail);
        self.ensure_waiting_pool_open(&state)?;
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
                        let (key, _) = state.clean_cache.pop_lru().unwrap();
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
                        Some(id) != keep_tail && !state.is_file_mutating(id)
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
            let mut dirty = state.dirty[&key];
            dirty.location = DirtyLocation::Stage;
            dirty.crc32 = Some(stage::stripe_checksum(
                &self.pool_id, key.0, key.1, &state.ram_dirty[&key],
            ));
            let class = state.dirty_scheduler.files[&key.0].class;
            state.put_dirty(key, dirty, None, class);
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
                    .live_lost_ranges(entry.id)
                    .iter()
                    .any(|&(lost, len)| {
                        let lost_end = lost + len;
                        lost < pos + stripe
                            && pos < lost_end
                            && (start > pos.max(lost) || stop < (pos + stripe).min(lost_end))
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
                        state.checked_extent(entry.id, idx)?,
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

    fn write_through_batch_width(&self) -> Result<usize> {
        let stripe = self.stripe();
        let max_wt_stripes = DESTAGE_BATCH_STRIPES
            .min((DESTAGE_BATCH_BYTES / stripe as usize).max(1))
            .max(self.active_members);
        if self.raid_mode == RaidMode::Raid5 {
            self.refresh_placement_space()?;
            let placement = self.placement.lock().unwrap();
            let frame_cost = stripe + STRIPE_HEADER_LEN as u64;
            let width = raid_data_width(&placement.capacity, frame_cost);
            let full_width = self.active_members.saturating_sub(1);
            if width == full_width && width > 0 {
                let max_groups = (max_wt_stripes / width).max(1);
                let min_free = placement
                    .capacity
                    .feedback()
                    .map(|member| member.usable_free_bytes)
                    .min()
                    .unwrap_or(0);
                let parity_cost = (parity::HEADER_LEN as u64 + stripe).max(frame_cost);
                let safe_groups = min_free.saturating_sub(MAX_SHARD_HINT_BYTES) / parity_cost;
                let groups = (safe_groups as usize).clamp(1, max_groups);
                Ok(width * groups)
            } else {
                Ok(width)
            }
        } else {
            let groups = (max_wt_stripes / self.active_members).max(1);
            Ok(self.active_members * groups)
        }
    }

    fn write_through_concurrent<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        mut entry: FileEntry,
        offset: u64,
        data: &[u8],
    ) -> Result<FileEntry> {
        let id = entry.id;
        let stripe = self.stripe();
        let end = offset + data.len() as u64;
        let start_stripe = offset / stripe;
        let mut first = start_stripe;
        let last = end / stripe;
        state.invalidate_recovery(id);
        drop(state);

        let mut write_time = None;
        while first < last {
            let batch_width = self.write_through_batch_width()?;
            let batch_end = last.min(first + batch_width as u64);
            let slice_start = ((first - start_stripe) * stripe) as usize;
            let slice_end = ((batch_end - start_stripe) * stripe) as usize;
            let buffer = WriteBuffer {
                stripes: (first..batch_end).collect(),
                data: data[slice_start..slice_end].to_vec(),
            };
            let mut state = self.lock_write()?;
            self.commit_destaged(&mut state)?;
            state.reads.pop(&id);
            entry = state.meta().stat_id(id)?;
            let target_size = entry.size.max(batch_end * stripe);
            self.record_write(&mut entry, false, target_size, &mut write_time);
            entry.size = target_size;
            state = self.write_through(state, &mut entry, &buffer, false, offset..end, true)?;
            if !state.compact.is_empty() {
                self.changed.notify_all();
            }
            drop(state);
            first = batch_end;
        }
        let mut state = self.lock_open()?;
        if !state.open_handles.contains_key(&id) {
            state = self.publish_ready_recovery(state)?;
        }
        state.meta().stat_id(id)
    }

    fn write_through<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        entry: &mut FileEntry,
        buffer: &WriteBuffer,
        promoted_tail: bool,
        written: std::ops::Range<u64>,
        concurrent: bool,
    ) -> Result<MutexGuard<'a, State>> {
        let id = entry.id;
        let blocked = |state: &State| {
            if concurrent {
                state.parity_compacting
                    || state.compacting.as_ref().is_some_and(|(file, _)| *file == id)
                    || buffer
                        .stripes
                        .iter()
                        .any(|&idx| state.in_flight.contains(&(id, idx)))
            } else {
                state.parity_compacting || self.has_active_file_io(state, id)
            }
        };
        while blocked(&state) {
            state = self.wait_for_change(state);
            self.ensure_waiting_pool_open(&state)?;
        }
        // Keep the old index until the appended data is durable. Recovery trims
        // unpublished appends to the last committed extent.
        self.prepare_usb_write(&mut state, id)?;
        let hint = self.shard_hint(&state, entry)?;
        let first_gen = state.meta_mut().allocate_write_gens(buffer.stripes.len())?;
        let live = state.meta().entry(id)?;
        let extension_skip = compress::compressed_extension(&live.name);
        let initial_state = state.compress_state(live, extension_skip);
        entry.incompressible = live.incompressible;
        let mut adaptive_state = initial_state;
        let keys: Vec<StripeKey> = buffer.stripes.iter().map(|&idx| (id, idx)).collect();
        state.in_flight.extend(keys.iter().copied());
        drop(state);
        let mut in_flight = InFlightGuard { shared: self, keys };

        #[cfg(test)]
        self.maintenance_test_event(MaintenanceTestEvent::BeforeWriteCompression(id));
        let encoded = self.encode_destage(&buffer.data, extension_skip, &mut adaptive_state)?;
        let stripes = buffer
            .stripes
            .iter()
            .copied()
            .zip(&encoded)
            .zip(buffer.data.chunks_exact(self.stripe() as usize))
            .map(|((idx, (codec, data)), plain)| (idx, *codec, data.as_ref(), plain));
        let appended = self.append_stripes(id, &hint, first_gen, stripes, false);

        let mut state = self.state.lock().unwrap();
        in_flight.clear(&mut state);
        let appended = match appended {
            Ok(batch) => batch,
            Err(error @ PoolError::OutOfSpace(_)) => {
                if !self.has_active_file_io(&state, id) {
                    state.meta_mut().clear_cleanup(id)?;
                }
                return Err(error);
            }
            Err(error) => {
                self.backend.mark_faulted_with_error(&error);
                self.changed.notify_all();
                return Err(error);
            }
        };
        self.ensure_healthy()?;
        let live = state.meta().stat_id(id)?;
        if concurrent {
            entry.size = live.size.max(entry.size);
            entry.modified_ns = live.modified_ns.max(entry.modified_ns);
            entry.last_write_ns = live.last_write_ns.max(entry.last_write_ns);
            entry.accessed_ns = live.accessed_ns.max(entry.accessed_ns);
        }
        if adaptive_state.in_backoff() != initial_state.in_backoff() {
            entry.incompressible = adaptive_state.in_backoff();
        }
        self.update_live(&mut state, entry)?;
        if promoted_tail {
            state.tail_cache.remove(id);
        }
        if concurrent {
            let stripe = self.stripe();
            let live_full = live.size / stripe;
            if let Some(&first_written) = buffer.stripes.first() {
                if live_full < first_written {
                    let zero_disk = self
                        .members
                        .iter()
                        .find(|(_, _, state)| *state == MemberState::Active)
                        .map_or(0, |&(disk, _, _)| disk as usize);
                    for gap_idx in live_full..first_written {
                        if state.extent(id, gap_idx).is_none() {
                            state.pending_extents.insert(
                                (id, gap_idx),
                                StripeExtent {
                                    disk_idx: zero_disk,
                                    disk_offset: 0,
                                    stored_len: 0,
                                    write_gen: 0,
                                    codec: StoredCodec::Zero,
                                },
                            );
                        }
                    }
                }
            }
        }
        state.pending_parity.extend(appended.parity);
        for (key, extent) in appended.extents {
            state.remove_raid5_cache_entry(key);
            let previous = state.extent(id, key.1);
            state.queue_overwrite(id, extent, previous);
            if let Some(count_on_publish) = state.destaged.get_mut(&key) {
                *count_on_publish = false;
            }
            state.pending_extents.insert(key, extent);
            let start = key.1 * self.stripe();
            state.meta_mut().clear_lost_range(id, written.start.max(start), written.end.min(start + self.stripe()));
        }
        self.flush_pending(&mut state, Some(id), true)?;
        state.publish_data_change(id);
        if adaptive_state != initial_state {
            state.save_compress_state(id, adaptive_state);
        }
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
        self.probe_member(disk, move |root| shard_len(&root, id, disk))
    }

    fn clear_shard_append_offsets(&self, id: u64) {
        let mut placement = self.placement.lock().unwrap();
        placement.shard_append_offsets.retain(|&(file, _), _| file != id);
        placement.shard_offsets_epoch = placement.shard_offsets_epoch.wrapping_add(1);
    }

    fn clear_shard_append_offset(&self, id: u64, disk: usize) {
        let mut placement = self.placement.lock().unwrap();
        placement.shard_append_offsets.remove(&(id, disk));
        placement.shard_offsets_epoch = placement.shard_offsets_epoch.wrapping_add(1);
    }

    fn usable_free(&self, disk: usize) -> Result<u64> {
        let (total, free) = self.probe_member(disk, move |root| {
            disk_space(&root).map_err(|err| member_io(disk, err))
        })?;
        Ok(free.saturating_sub(reserved(total, self.reserve_percent)))
    }

    fn refresh_placement_space(&self) -> Result<()> {
        let needs_refresh = |placement: &PlacementState| {
            #[cfg(debug_assertions)]
            if placement.test_space {
                return false;
            }
            !placement.pack_write_pending
                && placement.stripe_writes_pending == 0
                && placement.refreshed_at
                    .is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
        };
        let revision = {
            let placement = self.placement.lock().unwrap();
            if !needs_refresh(&placement) {
                return Ok(());
            }
            placement.space_revision
        };
        let member_spaces = self.probe_member_space(false)?;
        let mut placement = self.placement.lock().unwrap();
        if placement.space_revision == revision && needs_refresh(&placement) {
            placement.capacity.refresh(&active_member_free(&member_spaces));
            placement.refreshed_at = Some(Instant::now());
        }
        Ok(())
    }

    fn refresh_placement_feedback(&self, placement: &mut PlacementState) {
        let stats = self.backend.stats_counters();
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
                    let disk = &stats.disks[index];
                    hint.write_latency_ewma_us = disk.write_latency_ewma_us.load(Ordering::Relaxed);
                    hint.write_throughput_ewma_bps =
                        disk.write_throughput_ewma_bps.load(Ordering::Relaxed);
                    hint.pending_ops = disk.pending_ops.load(Ordering::Relaxed);
                }
                hint.hub_group = placement.hub_groups.get(&hint.member_id).copied();
                hint
            })
            .collect();
        placement.capacity.update_feedback(&feedback);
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
        overlap_parity: bool,
    ) -> Result<AppendedStripes> {
        struct StripeWrite<'a> {
            index: u64,
            generation: u64,
            codec: StoredCodec,
            payload: &'a [u8],
        }

        let stripes: Vec<_> = stripes.into_iter().collect();
        let encoded_hint = shard_frame::encode_hint(id, hint)?;
        let has_non_zero = stripes.iter().any(|&(_, codec, _, _)| codec != StoredCodec::Zero);

        let mut shard_lengths = BTreeMap::new();
        let mut per_disk = BTreeMap::<usize, (u64, Vec<StripeWrite<'a>>)>::new();
        let mut extents = Vec::with_capacity(stripes.len());
        let mut groups = Vec::<(Group, Vec<&[u8]>)>::new();
        let stripe_size = self.stripe() as usize;
        let mut written_space = BTreeMap::<u32, u64>::new();
        let mut touched_disks = Vec::new();
        let reservation_cutoff;
        let mut pending_write;
        let length: usize;
        self.refresh_placement_space()?;
        {
            let (ledger, mut placement, held, shared_free) = loop {
                let (uncached_disks, epoch, revision, domains) = {
                    let mut ledger = self.space_reservations.lock().unwrap();
                    ledger.expire();
                    let placement = self.placement.lock().unwrap();
                    let uncached = self.members.iter().filter_map(|(member, root, state)| {
                        let disk = *member as usize;
                        (has_non_zero && *state == MemberState::Active
                            && !placement.shard_append_offsets.contains_key(&(id, disk)))
                            .then(|| (disk, (disk, root.clone())))
                    }).collect::<Vec<_>>();
                    let held = ledger.held_bytes(None, Some(id));
                    let domains = self.shared_space_domains.iter().copied()
                        .filter(|disk| held.get(disk).is_some_and(|&bytes| bytes > 0))
                        .collect::<Vec<_>>();
                    (uncached, placement.shard_offsets_epoch, placement.space_revision, domains)
                };
                let measured_lengths: BTreeMap<_, _> = self.run_member_probes(
                    self.probe_timeout(), uncached_disks, move |(disk, root)| {
                        Ok((disk, shard_len(&root, id, disk)?))
                    },
                )?.into_iter().collect();
                let reserve = self.reserve_percent;
                let shared_free: BTreeMap<_, _> = self.run_member_probes(
                    self.probe_timeout(),
                    domains.into_iter().map(|disk| (disk as usize, (disk, self.root(disk as usize).to_owned()))),
                    move |(disk, root)| {
                        let (total, free) = disk_space(&root).map_err(|error| member_io(disk as usize, error))?;
                        Ok((disk, free.saturating_sub(reserved(total, reserve))))
                    },
                )?.into_iter().collect();

                self.ensure_healthy()?;
                let mut ledger = self.space_reservations.lock().unwrap();
                ledger.expire();
                let held = ledger.held_bytes(None, Some(id));
                let placement = self.placement.lock().unwrap();
                // Cache eviction and newly reserved shared space can invalidate
                // the probe inputs while placement is unlocked.
                if (has_non_zero && placement.shard_offsets_epoch != epoch)
                    || (!shared_free.is_empty() && placement.space_revision != revision)
                    || held.iter().any(|(domain, &bytes)| bytes > 0
                        && self.shared_space_domains.contains(domain)
                        && !shared_free.contains_key(domain))
                {
                    continue;
                }
                if has_non_zero {
                    for &(member, _, state) in &self.members {
                        if state == MemberState::Active {
                            let disk = member as usize;
                            let current_len = placement.shard_append_offsets.get(&(id, disk))
                                .copied().unwrap_or_else(|| measured_lengths[&disk]);
                            shard_lengths.insert(disk, current_len);
                        }
                    }
                }
                break (ledger, placement, held, shared_free);
            };
            reservation_cutoff = ledger.next_id;
            self.refresh_placement_feedback(&mut placement);
            let mut next = placement.capacity.clone();
            let mut limits = Vec::new();
            let mut shared_limits = BTreeMap::new();
            for (&domain, &held) in &held {
                if held != 0 && self.shared_space_domains.contains(&domain) {
                    let pending = placement
                        .shared_bytes_pending
                        .get(&domain)
                        .copied()
                        .unwrap_or(0);
                    let room = shared_free[&domain].saturating_sub(pending);
                    shared_limits.insert(domain, room.saturating_sub(held));
                }
            }
            for member in placement.capacity.feedback() {
                let disk = member.member_id;
                let domain = self.space_domains[&disk];
                let held = held.get(&domain).copied().unwrap_or(0);
                let free = member
                    .usable_free_bytes
                    .saturating_sub(held)
                    .min(shared_limits.get(&domain).copied().unwrap_or(u64::MAX));
                limits.push((disk, free));
            }
            next.refresh(&limits);
            let mut last_hub = placement.last_hub;
            let mut excluded = Vec::new();
            let parity_width = self.active_members - 1;
            for (index, (idx, codec, payload, plain)) in stripes.into_iter().enumerate() {
                if codec == StoredCodec::Zero {
                    extents.push((
                        (id, idx),
                        StripeExtent {
                            disk_idx: next.place(0)? as usize,
                            disk_offset: 0,
                            stored_len: 0,
                            write_gen: 0,
                            codec,
                        },
                    ));
                    continue;
                }
                let hint_overhead = |disk: u32| {
                    if shard_lengths[&(disk as usize)] == 0 {
                        encoded_hint.len() as u64
                    } else {
                        0
                    }
                };
                let generation = first_gen + index as u64;
                let stripe_cost = (STRIPE_HEADER_LEN + payload.len()) as u64;
                let mut start_group = |next: &mut CapacityPlacement, excluded: &mut Vec<u32>| {
                    let parity_cost = (parity::HEADER_LEN + stripe_size) as u64;
                    let disk = place_parity_frame(next, parity_cost, stripe_cost, hint_overhead)?;
                    excluded.clear();
                    excluded.push(disk);
                    groups.push((
                        Group {
                            id: generation,
                            disk,
                            offset: 0,
                            size: stripe_size,
                            crc: 0,
                            stripes: Vec::new(),
                        },
                        Vec::new(),
                    ));
                    next.place_excluding_with_overhead(stripe_cost, last_hub, excluded, hint_overhead)
                };
                let disk = if self.raid_mode == RaidMode::Raid5
                    && (excluded.is_empty() || excluded.len() > parity_width)
                {
                    start_group(&mut next, &mut excluded)?
                } else {
                    match next.place_excluding_with_overhead(
                        stripe_cost, last_hub, &excluded, hint_overhead,
                    ) {
                        Err(PoolError::OutOfSpace(_)) if excluded.len() >= 2 => {
                            start_group(&mut next, &mut excluded)?
                        }
                        result => result?,
                    }
                };
                last_hub = next.hub_group(disk);
                let disk_idx = disk as usize;
                let prefix_len = hint_overhead(disk);
                let shard_len = shard_lengths.get_mut(&disk_idx).unwrap();
                let (_, writes) = per_disk
                    .entry(disk_idx)
                    .or_insert_with(|| (*shard_len, Vec::new()));
                writes.push(StripeWrite {
                    index: idx,
                    generation,
                    codec,
                    payload,
                });
                let extent = (
                    (id, idx),
                    StripeExtent {
                        disk_idx,
                        disk_offset: *shard_len + prefix_len + STRIPE_HEADER_LEN as u64,
                        stored_len: payload.len(),
                        write_gen: generation,
                        codec,
                    },
                );
                *shard_len += prefix_len + stripe_cost;
                extents.push(extent);
                if let Some((group, operands)) = groups.last_mut() {
                    excluded.push(disk);
                    operands.push(plain);
                    group.stripes.push(extent);
                }
            }
            let mut actual_limits = Vec::new();
            for ((member, &(_, limit)), planned) in placement
                .capacity
                .feedback()
                .zip(&limits)
                .zip(next.feedback())
            {
                let spent = limit - planned.usable_free_bytes;
                let domain = self.space_domains[&member.member_id];
                *written_space.entry(domain).or_default() += spent;
                actual_limits.push((member.member_id, member.usable_free_bytes - spent));
            }
            for (domain, limit) in shared_limits {
                if written_space[&domain] > limit {
                    return Err(PoolError::OutOfSpace(
                        "write would use reserved volume space".into(),
                    ));
                }
            }
            length = per_disk
                .iter()
                .map(|(disk, (offset, _))| (shard_lengths[disk] - offset) as usize)
                .sum();
            let mut data = Vec::with_capacity(length);
            let mut ops = Vec::with_capacity(per_disk.len());
            for (disk_idx, (shard_offset, stripes)) in per_disk {
                touched_disks.push(disk_idx);
                let buf_offset = data.len();
                if shard_offset == 0 {
                    data.extend_from_slice(&encoded_hint);
                }
                for stripe in stripes {
                    let frame_start = data.len();
                    let payload_start = frame_start + STRIPE_HEADER_LEN;
                    data.resize(payload_start, 0);
                    data.extend_from_slice(stripe.payload);
                    if let Some(mask) = &self.payload_mask {
                        mask.apply(DOMAIN_STRIPE, id, stripe.index, 0, &mut data[payload_start..]);
                    }
                    let header = shard_frame::encode_pool_stripe_header(
                        self.frame_pool,
                        id,
                        stripe.index,
                        stripe.generation,
                        stripe.codec,
                        self.payload_mask.is_some(),
                        &data[payload_start..],
                    );
                    data[frame_start..payload_start].copy_from_slice(&header);
                }
                ops.push(DiskWriteOp {
                    disk_idx,
                    shard_offset,
                    buf_offset,
                    len: data.len() - buf_offset,
                });
            }
            // Enqueue per-disk writes in allocation order under the placement lock
            // so concurrent writers to the same (file, disk) keep FIFO offset order
            // (including the initial FileHint at offset 0) without holding the lock
            // during the actual USB I/O.
            pending_write = if !ops.is_empty() {
                Some(self.backend.dispatch_write_owned_flushed(id, &ops, Arc::new(data))?)
            } else {
                None
            };
            for &disk_idx in &touched_disks {
                placement
                    .shard_append_offsets
                    .insert((id, disk_idx), shard_lengths[&disk_idx]);
            }
            for (&domain, &bytes) in &written_space {
                if self.shared_space_domains.contains(&domain) {
                    *placement.shared_bytes_pending.entry(domain).or_default() += bytes;
                }
            }
            next.refresh(&actual_limits);
            placement.capacity = next;
            placement.last_hub = last_hub;
            placement.stripe_writes_pending += 1;
            placement.space_revision = placement.space_revision.wrapping_add(1);
        }

        let result = (|| {
            if !overlap_parity {
                if let Some(pending) = pending_write.take() {
                    pending.finish_write()?;
                }
            }

            // WriteBack can prepare parity while the flushed data writes are in flight.
            let parity_started = (!groups.is_empty()).then(Instant::now);
            let mut bytes = length as u64;
            let mut parity = Vec::with_capacity(groups.len());
            let mut frames = BTreeMap::<usize, Vec<Vec<u8>>>::new();
            for (mut group, operands) in groups {
                let mut xor = vec![0; stripe_size];
                for plain in operands {
                    parity::xor_into(&mut xor, plain);
                }
                let frame = group.frame(xor, self.payload_mask);
                bytes += frame.len() as u64;
                frames.entry(group.disk as usize).or_default().push(frame);
                parity.push(group);
            }
            if let Some(started) = parity_started {
                self.costs.parity_prepare_us
                    .fetch_add(duration_us(started.elapsed()), Ordering::Relaxed);
            }
            if let Some(pending) = pending_write {
                pending.finish_write()?;
            }
            let offsets = self.backend.append_parity_batch(frames.into_iter().collect())?;
            let mut offsets: BTreeMap<_, _> = offsets
                .into_iter()
                .map(|(disk, offsets)| (disk, offsets.into_iter()))
                .collect();
            for group in &mut parity {
                group.offset = offsets
                    .get_mut(&(group.disk as usize))
                    .and_then(Iterator::next)
                    .expect("the backend returns one offset per parity frame");
            }
            Ok(AppendedStripes {
                extents,
                parity,
                bytes,
            })
        })();

        let mut ledger = self.space_reservations.lock().unwrap();
        let mut placement = self.placement.lock().unwrap();
        placement.stripe_writes_pending -= 1;
        placement.space_revision = placement.space_revision.wrapping_add(1);
        for (&domain, &bytes) in &written_space {
            if let Some(pending) = placement.shared_bytes_pending.get_mut(&domain) {
                *pending -= bytes;
            }
        }
        if result.is_err() {
            // Successful members may have written part of this batch. Sample
            // actual free space and shard lengths once other writes settle.
            placement.refreshed_at = None;
            placement.shard_offsets_epoch = placement.shard_offsets_epoch.wrapping_add(1);
            for &disk_idx in &touched_disks {
                placement.shard_append_offsets.remove(&(id, disk_idx));
            }
        } else {
            ledger.consume_written(id, reservation_cutoff, written_space);
            if placement.stripe_writes_pending == 0 && placement.shard_append_offsets.len() > 8192 {
                placement.shard_append_offsets.clear();
                placement.shard_offsets_epoch = placement.shard_offsets_epoch.wrapping_add(1);
            }
        }
        result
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
        self.update_live(state, entry)?;
        let class = self.dirty_class(state, id);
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
            state.remove_raid5_cache_entry(key);
            let location = if state.is_stage_dirty(&key) || direct_stage {
                let published = state.is_stage_dirty(&key)
                    && !matches!(state.pending_stripes.get(&key), Some(None));
                if published {
                    state.stage.invalidate_verified_range(id, idx * stripe, data.len(), data.len());
                    state.pending_stripes.insert(key, Some(data.to_vec()));
                } else {
                    let result = state.stage.write(id, idx * stripe, data);
                    self.commit_result(state, result.map_err(Into::into))?;
                    state.pending_stripes.insert(key, None);
                }
                state.stats.stage_bytes_written += stripe;
                DirtyLocation::Stage
            } else {
                DirtyLocation::Ram
            };
            state.put_dirty(
                key,
                DirtyEntry {
                    write_gen: state.write_gen,
                    crc32: (location == DirtyLocation::Stage)
                        .then(|| stage::stripe_checksum(&self.pool_id, id, idx, data)),
                    dirty_since: now,
                    location,
                },
                (location == DirtyLocation::Ram).then(|| data.to_vec()),
                class,
            );
            if clean_stage && location == DirtyLocation::Ram {
                self.reclaim_stage_ranges(state, &[key])?;
            }
        }
        if !buffer.stripes.is_empty() {
            state.publish_data_change(id);
            self.update_stage_bypass(state);
            self.changed.notify_all();
        }
        Ok(())
    }

    fn commit_result<T>(&self, state: &mut State, result: Result<T>) -> Result<T> {
        result.inspect_err(|error| {
            state.commit_failed = true;
            self.backend.mark_faulted_with_error(error);
            self.changed.notify_all();
        })
    }

    fn recovery_targets(&self) -> impl Iterator<Item = (u32, &Path)> {
        self.backend
            .member_ids()
            .iter()
            .copied()
            .filter(|&disk| self.backend.is_writable(disk))
            .take(2)
            .map(|disk| (disk as u32, self.root(disk)))
    }

    // Callers hold recovery_log_lock when allocating a sequence and until
    // the frame has reached disk. Commit the sequence before any USB I/O.
    fn recovery_frame(
        &self,
        state: &mut State,
        id: u64,
        op: RecoveryOperation,
    ) -> Result<(u64, Vec<Vec<u8>>)> {
        let write_gen = self.allocate_recovery_generation(state)?;
        let frames = RecoveryRecord { file_id: id, write_gen, op }
            .encode_frames(self.payload_mask)?;
        Ok((write_gen, frames))
    }

    fn allocate_recovery_generation(&self, state: &mut State) -> Result<u64> {
        state.meta_mut().with_full_sync(|meta| meta.allocate_write_gens(1))
    }

    fn append_recovery_copies<'a>(
        &self,
        targets: impl IntoIterator<Item = (u32, &'a Path)>,
        frames: Vec<Vec<u8>>,
    ) -> Vec<(usize, Result<()>)> {
        let mask = self.payload_mask;
        let targets = targets.into_iter()
            .map(|(disk, root)| (disk as usize, (disk as usize, root.to_owned())));
        let frame_count = frames.len() as u64;
        let started = Instant::now();
        let results = self.run_member_operations(self.backend.io_timeout(), targets, move |(disk, root)| {
            recovery_log::append_batch(&root, frames.iter().map(Vec::as_slice), mask)
                .map_err(|error| member_io(disk, error))
        });
        self.costs.recovery_replication_wait_us
            .fetch_add(duration_us(started.elapsed()), Ordering::Relaxed);
        self.costs.recovery_replication_input_frames
            .fetch_add(frame_count, Ordering::Relaxed);
        results
    }

    // The caller owns recovery_log_lock. Keep each entry queued until it
    // reaches every target. A new mutation can only append to the queue.
    fn publish_directory_recovery<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        count: usize,
    ) -> Result<MutexGuard<'a, State>> {
        if count != 0 {
            let deferred = state.meta_mut().flush_deferred();
            self.commit_result(&mut state, deferred)?;
        }
        // Preserve ordering and acknowledge only after all replicas have synced.
        // Bound memory and the amount of work under a single member I/O timeout.
        for start in (0..count).step_by(64) {
            let len = (count - start).min(64);
            let first = state.meta_mut().with_full_sync(|meta| meta.allocate_write_gens(len))?;
            let mut frames = Vec::with_capacity(len);
            for (write_gen, (id, op)) in (first..).zip(state.directory_recovery_pending.iter().take(len)) {
                frames.extend(RecoveryRecord { file_id: *id, write_gen, op: op.clone() }
                    .encode_frames(self.payload_mask)?);
            }
            drop(state);
            let result = self.append_recovery_copies(self.recovery_targets(), frames)
                .into_iter().try_for_each(|(_, result)| result);
            state = self.state.lock().unwrap();
            self.commit_result(&mut state, result)?;
            state.directory_recovery_pending.drain(..len);
        }
        Ok(state)
    }

    fn append_recovery_operation<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
        op: RecoveryOperation,
    ) -> Result<MutexGuard<'a, State>> {
        state = self.flush_delete_batch_under_log(state)?;
        let count = state.directory_recovery_pending.len();
        state = self.publish_directory_recovery(state, count)?;
        let frames = self.recovery_frame(&mut state, id, op);
        let (_, frames) = self.commit_result(&mut state, frames)?;
        drop(state);
        let result = self.append_recovery_copies(self.recovery_targets(), frames)
            .into_iter().try_for_each(|(_, result)| result);
        let mut state = self.state.lock().unwrap();
        self.commit_result(&mut state, result)?;
        Ok(state)
    }

    fn recovery_fingerprint(
        &self,
        state: &State,
        id: u64,
    ) -> Result<Option<RecoveryStateFingerprint>> {
        let range = (id, 0)..=(id, u64::MAX);
        // A queued publication may race a new write whose shard generation
        // has already been assigned. Wait for its index before taking a snapshot.
        if state.dirty.range(range.clone()).next().is_some()
            || state.pending_extents.range(range).next().is_some()
            || state.in_flight.iter().any(|&(file, _)| file == id)
            || state.pending_files.contains_key(&id)
            || state.tail_cache.peek(id).is_some_and(|tail| tail.dirty)
        {
            return Ok(None);
        }
        let entry = match state.meta().entry(id) {
            Ok(entry) => entry,
            Err(PoolError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let tail_len = entry.size % self.stripe();
        let packed_tail = if tail_len == 0 {
            None
        } else {
            let Some(pack) = state.meta().get_small_pack_entry(id)? else {
                return Ok(None);
            };
            Some((pack.pack_id, pack.write_gen))
        };
        Ok(Some(RecoveryStateFingerprint {
            parent_id: entry.parent_id,
            name: entry.name.clone(),
            kind: entry.kind,
            path: state.meta().node_path(id)?,
            size: entry.size,
            metadata: StateMetadata::from(entry),
            tail_len,
            local_tail: state.meta().local_tail(id),
            packed_tail,
            zero_ranges: state.meta().zero_ranges_for_file(id),
            has_lost_ranges: !state.meta().lost_ranges(id).is_empty(),
            data_rev: state.recovery_revisions.get(&id).copied().unwrap_or(0),
        }))
    }

    // State transitions queue implicit SetState publications. Keep their
    // snapshot and generation together under recovery_log_lock so a delayed
    // publication cannot write a previous path or zero map at a newer sequence.
    fn publish_ready_recovery<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        self.publish_ready_recovery_with_barrier(state, false)
    }

    fn publish_ready_recovery_with_barrier<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
        flush_deletes: bool,
    ) -> Result<MutexGuard<'a, State>> {
        let defer = self.batch_file_deletes && !flush_deletes;
        if defer && state.delete_publication_pending {
            return Ok(state);
        }
        let ready = !state.directory_recovery_pending.is_empty() || state
            .recovery_ready
            .iter()
            .any(|id| !state.explicit_recovery.contains(id));
        if !ready && !(flush_deletes && state.delete_publication_pending) {
            return Ok(state);
        }
        drop(state);
        let _log = if defer {
            // The batch worker may be waiting for member I/O. Leave ready
            // records queued so stripe transfer can keep freeing RAM.
            match self.recovery_log_lock.try_lock() {
                Ok(log) => log,
                Err(std::sync::TryLockError::WouldBlock) => return Ok(self.state.lock().unwrap()),
                Err(error) => panic!("recovery log lock poisoned: {error}"),
            }
        } else {
            self.recovery_log_lock.lock().unwrap()
        };
        let mut state = self.state.lock().unwrap();
        if defer && state.delete_publication_pending {
            return Ok(state);
        }
        state = self.flush_delete_batch_under_log(state)?;
        let count = state.directory_recovery_pending.len();
        state = self.publish_directory_recovery(state, count)?;
        let ids: Vec<_> = state
            .recovery_ready
            .difference(&state.explicit_recovery)
            .copied()
            .collect();
        for id in ids {
            state = self.record_recovery_state(state, id, false)?;
        }
        Ok(state)
    }

    // The caller owns recovery_log_lock. Only explicit flushes update the
    // replica cache. Log append errors here can be retried by the next flush.
    fn record_recovery_state<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
        explicit: bool,
    ) -> Result<MutexGuard<'a, State>> {
        state = self.flush_delete_batch_under_log(state)?;
        while !state.directory_recovery_pending.is_empty() {
            let count = state.directory_recovery_pending.len();
            state = self.publish_directory_recovery(state, count)?;
        }
        if explicit {
            state.recovery_ready.remove(&id);
        }
        if matches!(state.meta().entry(id), Err(PoolError::NotFound)) {
            state.recovery_ready.remove(&id);
            state.recovery_pending.remove(&id);
            return Ok(state);
        }
        let Some(fingerprint) = self.recovery_fingerprint(&state, id)? else {
            state.recovery_ready.remove(&id);
            state.recovery_pending.insert(id);
            return Ok(state);
        };
        let prior = if explicit {
            state
                .durable_recovery
                .get(&id)
                .filter(|entry| entry.fingerprint == fingerprint)
        } else {
            None
        };
        let targets: Vec<_> = self
            .recovery_targets()
            .filter(|(disk, _)| prior.is_none_or(|entry| !entry.confirmed_members.contains(disk)))
            .collect();
        if targets.is_empty() {
            state.recovery_ready.remove(&id);
            state.recovery_pending.remove(&id);
            return Ok(state);
        }
        let mut confirmed_members =
            prior.map_or_else(BTreeSet::new, |entry| entry.confirmed_members.clone());
        let previous_gen = prior.map(|entry| entry.write_gen);
        let op = RecoveryOperation::SetStateV2(RecoveryFileState {
            logical_size: fingerprint.size,
            modified_ns: fingerprint.metadata.modified_ns,
            path: fingerprint.path.clone(),
            zero_ranges: fingerprint.zero_ranges.clone(),
        }, fingerprint.metadata);
        let (write_gen, frames) = self.recovery_frame(&mut state, id, op)?;
        debug_assert!(previous_gen.is_none_or(|gen| write_gen > gen));
        drop(state);
        let mut error = None;
        let mut written = false;
        for (disk, result) in self.append_recovery_copies(targets, frames) {
            match result {
                Ok(()) => {
                    confirmed_members.insert(disk as u32);
                    written = true;
                }
                Err(err) if error.is_none() || crate::io::is_member_timeout(&err) => {
                    error = Some(err);
                }
                Err(_) => {}
            }
        }
        let mut state = self.state.lock().unwrap();
        if self.recovery_fingerprint(&state, id)?.as_ref() == Some(&fingerprint) {
            if error.is_none() {
                state.recovery_ready.remove(&id);
                state.recovery_pending.remove(&id);
            }
            if explicit && written {
                state.durable_recovery.insert(
                    id,
                    DurableRecoveryEntry {
                        fingerprint,
                        write_gen,
                        confirmed_members,
                    },
                );
            }
        }
        if explicit {
            error.map_or(Ok(state), Err)
        } else {
            self.commit_result(&mut state, error.map_or(Ok(()), Err))?;
            Ok(state)
        }
    }

    fn sync_and_publish_recovery<'a>(&'a self, mut state: MutexGuard<'a, State>) -> Result<()> {
        self.sync_metadata(&mut state)?;
        let ids = std::mem::take(&mut state.recovery_pending);
        state.recovery_ready.extend(ids);
        drop(self.publish_ready_recovery_with_barrier(state, true)?);
        Ok(())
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
                let old_len = pending.saved_size % stripe;
                let old_start = pending.saved_size / stripe * stripe;
                if old_len != 0 {
                    undo.extend(self.read_tail_undo(state.meta(), id, old_start, old_len)?);
                }
            }
            for (&key, data) in stripes {
                if data.is_some() {
                    // Pending overwrites retain the full previous stripe on SSD for undo.
                    let mut before = vec![0; stripe as usize];
                    state.stage.read(id, key.1 * stripe, &mut before)?;
                    undo.push(SsdUndo {
                        file_id: id,
                        stripe_idx: key.1 as i64,
                        data: before,
                        tail_meta: None,
                    });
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
                if state.tail_cache.peek(id).is_some_and(|tail| tail.dirty) {
                    let write_gen = state.meta_mut().allocate_write_gens(1)?;
                    let tail = state.tail_cache.peek(id).unwrap();
                    let record = self.local_tail_meta(
                        id, entry.size / stripe * stripe, write_gen, &tail.data,
                    );
                    tail::replace(&self.meta_dir, self.payload_mask.as_ref(), id, &tail.data)?;
                    persisted_tails.push((id, record));
                    state.stats.tail_bytes_written += record.tail_len;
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
        added.extend(overwritten);
        let staged: Vec<_> = added.iter().map(|&key| (key, state.dirty[&key].crc32)).collect();
        state.meta_mut().publish_cache(
            &entries,
            &staged,
            &[],
            &extents,
            &groups,
            &unpacked,
            &persisted_tails,
        )?;
        for id in unpacked {
            state.shadow_unpacked.remove(&id);
        }
        let published = !extents.is_empty();
        let recovery_ids: BTreeSet<_> = extents.iter().map(|(key, _)| key.0)
            .chain(persisted_tails.iter().map(|&(id, _)| id)).collect();
        for (key, _) in extents {
            state.pending_extents.remove(&key);
        }
        for key in added {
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
        state.recovery_ready.extend(recovery_ids);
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
            // Preserve available old bytes for explicit salvage reads, while retaining
            // their loss markers. Rebuild can leave a wholly lost tail without a file.
            let copied = self.read_at_inner(id, full_end, &mut new_tail, false);
            if let Err(error) = copied {
                let missing_tail = full_end == entry.size / stripe * stripe
                    && matches!(&error, PoolError::Io(err) if err.kind() == std::io::ErrorKind::NotFound)
                    && self.lock_open()?.meta().lost_ranges(id).iter().any(|&(start, len)| {
                        start <= full_end && new_size <= start + len
                    });
                if !missing_tail {
                    return Err(error);
                }
            }
        }
        let shrink = (full < entry.size / stripe).then_some((full, full_end));
        let mut state = self.lock_write()?;
        let old_tail_len = entry.size % stripe;
        let old_start = entry.size - old_tail_len;
        let old_packed = state.meta().get_small_pack_entry(id)?.is_some();
        let old_tail = if old_tail_len != 0 && !old_packed {
            self.read_tail_undo(state.meta(), id, old_start, old_tail_len)?
        } else {
            None
        };
        if self.stage_cap == 0 && !new_tail.is_empty() {
            let cached = state.tail_cache.peek(id).map_or(0, |tail| tail.data.capacity() as u64);
            state = self.make_ram_space(state, (new_tail.len() as u64).saturating_sub(cached), Some(id), None)?;
        }
        state.reads.pop(&id);
        state.refresh_write_policy(&mut entry)?;
        entry.size = new_size;
        entry.modified_ns = now_ns();
        entry.last_write_ns = entry.modified_ns;
        if new_size == 0 {
            entry.incompressible = false;
            entry.random_writes = 0;
            state.compress_states.remove(&id);
        }
        let result = (|| {
            let tail_meta = if !new_tail.is_empty() && self.stage_cap > 0 {
                if let Some(old) = old_tail {
                    state.meta_mut().save_undo(&[old])?;
                }
                let write_gen = state.meta_mut().allocate_write_gens(1)?;
                let record = self.local_tail_meta(id, full_end, write_gen, &new_tail);
                tail::replace(&self.meta_dir, self.payload_mask.as_ref(), id, &new_tail)?;
                state.stats.tail_bytes_written += record.tail_len;
                Some(record)
            } else {
                None
            };
            let mut durable = entry.clone();
            if self.stage_cap == 0 {
                durable.size = full_end;
            }
            state.meta_mut().publish_shrink_with_tail(durable, shrink, tail_meta, new_size)
        })();
        self.commit_result(&mut state, result)?;
        state.publish_data_change(id);
        state.invalidate_recovery(id);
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
            self.update_live(&mut state, &entry)?;
            state.tail_cache.insert_dirty(id, new_tail);
            state.tail_stats_rev = state.tail_stats_rev.wrapping_add(1);
        }
        if shrink.is_some() {
            state.invalidate_raid5_range(id, full);
            state.remove_dirty_range(id, full, stripe);
            for (_, count_on_publish) in state.destaged.range_mut((id, full)..=(id, u64::MAX)) {
                *count_on_publish = false;
            }
            state.remove_clean_range(id, full);
            state.remove_ram_clean_range(id, full);
        }
        self.refresh_dirty_policy(&mut state, id);
        self.update_stage_bypass(&mut state);
        drop(state);
        let log = self.recovery_log_lock.lock().unwrap();
        let state = self.state.lock().unwrap();
        let mut state = self.append_recovery_operation(state, id, RecoveryOperation::Truncate(new_size))?;
        drop(log);
        let tail_result = if new_size == full_end || self.stage_cap == 0 {
            self.remove_tail(id)
        } else {
            Ok(())
        };
        if shrink.is_some() {
            let result = tail_result.and(self.trim_stage(&mut state, id));
            self.finish_shrink_cleanup(state, id, result)?;
        } else {
            tail_result?;
        }
        Ok(entry)
    }

    fn read_tail_undo(
        &self, meta: &MetaStore, id: u64, offset: u64, len: u64,
    ) -> Result<Option<SsdUndo>> {
        let tail_meta = meta.local_tail(id);
        let result = tail::read_verified(
            &self.meta_dir, self.payload_mask.as_ref(), &self.pool_id, id, offset,
            len as usize, tail_meta,
        );
        match result {
            Ok((data, _)) => Ok(Some(SsdUndo { file_id: id, stripe_idx: -1, data, tail_meta })),
            Err(PoolError::Io(error))
                if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData)
                    && meta.lost_ranges(id).iter().any(|&(start, size)| {
                        start <= offset && offset + len <= start + size
                    }) =>
            {
                // A fully lost tail can have metadata but no SSD bytes to save.
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    fn local_tail_meta(&self, id: u64, offset: u64, write_gen: u64, data: &[u8]) -> LocalTailMeta {
        let tail_len = data.len() as u64;
        LocalTailMeta {
            file_offset: offset,
            tail_len,
            write_gen,
            crc32: Some(tail::tail_checksum(&self.pool_id, id, offset, tail_len, write_gen, data)),
        }
    }

    fn remove_tail(&self, id: u64) -> Result<()> {
        remove_if_present(&tail::path(&self.meta_dir, id))
            .map_err(PoolError::from)
            .inspect_err(|error| self.backend.mark_faulted_with_error(error))?;
        Ok(())
    }

    fn trim_stage(&self, state: &mut State, id: u64) -> Result<()> {
        let range = (id, 0)..=(id, u64::MAX);
        let used_end = state
            .clean_keys
            .range(range.clone())
            .next_back()
            .into_iter()
            .chain(state.destaged_stage.range(range).next_back().map(|(key, _)| key))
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
        let Some((key, _)) = state.clean_cache.pop_lru() else {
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
                .chain(state.destaged_stage.range(after).next().map(|(key, _)| key))
                .min();
            if let Some(&(_, next)) = next {
                let before = (id, 0)..(id, idx);
                let start = state
                    .clean_keys
                    .range(before.clone())
                    .next_back()
                    .into_iter()
                    .chain(state.destaged_stage.range(before).next_back().map(|(key, _)| key))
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

    fn detach_deleted_file(&self, state: &mut State, id: u64, needs_cleanup: bool) -> (bool, bool) {
        let active_io = self.has_active_file_io(state, id);
        let range = (id, 0)..=(id, u64::MAX);
        state.invalidate_recovery(id);
        state.recovery_pending.remove(&id);
        state.recovery_ready.remove(&id);
        state.recovery_revisions.remove(&id);
        // Stage files are tracked by the dirty, destaged, and clean stripe indexes.
        let had_local_backing = needs_cleanup
            || state
                .dirty
                .range(range.clone())
                .any(|(_, dirty)| dirty.location == DirtyLocation::Stage)
            || state.destaged_stage.range(range.clone()).next().is_some()
            || state.clean_keys.range(range.clone()).next().is_some()
            || state.shadow_unpacked.contains(&id);
        state.publish_data_change(id);
        state.data_epoch.remove(&id);
        state.invalidate_raid5_range(id, 0);
        state.tail_cache.remove(id);
        state.remove_clean_range(id, 0);
        state.remove_ram_clean_range(id, 0);
        state.open_handles.remove(&id);
        state.write_tracks.remove(&id);
        state.shadow_unpacked.remove(&id);
        state.tail_backoff.remove(&id);
        state.pending_files.remove(&id);
        state.pending_stripes.retain(|&(file, _), _| file != id);
        state.destaged.retain(|&(file, _), _| file != id);
        state.destaged_stage.retain(|&(file, _), _| file != id);
        state.pending_extents.retain(|&(file, _), _| file != id);
        state.pending_parity.retain(|group| group.file_id() != id);
        state.compact.retain(|&(file, _), _| file != id);
        state.compress_states.remove(&id);
        state.remove_dirty_range(id, 0, self.stripe());
        self.update_stage_bypass(state);
        (had_local_backing, active_io)
    }

    fn queue_delete_cleanup(
        &self,
        state: &mut State,
        id: u64,
        (had_local_backing, had_active_io): (bool, bool),
    ) {
        let active_io = had_active_io || self.has_active_file_io(state, id);
        if active_io {
            if let Some((_, cancel)) = state.compacting.as_ref().filter(|(file, _)| *file == id) {
                cancel.store(true, Ordering::Release);
            }
        }
        // The foreground has confirmed the recovery record. Leave physical
        // tail, stage and shard removal to process_pending_deletes.
        if active_io || had_local_backing {
            state.pending_deletes.insert(id);
            state.parity_reclaim_needed |= self.raid_mode == RaidMode::Raid5;
            self.changed.notify_all();
        }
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
        while self.has_active_file_io(&state, id)
            && !state.closing && !self.faulted.load(Ordering::Acquire)
        {
            if let Some((_, cancel)) = state.compacting.as_ref().filter(|(file, _)| *file == id) {
                cancel.store(true, Ordering::Release);
            }
            state = self.wait_for_change(state);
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
        self.ensure_waiting_pool_open(&state)?;
        state.invalidate_physical_stats();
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
        if let Err(error) = &result {
            self.backend.mark_faulted_with_error(error);
        }
        self.changed.notify_all();
        result
    }

    fn process_pending_deletes<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
    ) -> Result<(MutexGuard<'a, State>, bool)> {
        if state.delete_publication_pending {
            return Ok((state, false));
        }
        let ready_ids: Vec<_> = state
            .pending_deletes
            .iter()
            .copied()
            .filter(|&id| !state.is_file_mutating(id) && !self.has_active_file_io(&state, id))
            .take(128)
            .collect();
        if ready_ids.is_empty() {
            return Ok((state, false));
        }
        if ready_ids.iter().any(|id| !state.durable_pending_deletes.contains(id)) {
            state.meta_mut().flush_wal()?;
        }
        for &id in &ready_ids {
            self.remove_tail(id)?;
            self.trim_stage(&mut state, id)?;
        }
        // Keep the batch in the queue until both the backing files and the
        // recovery records have been removed. Drain and scrub wait on it.
        drop(state);
        for &id in &ready_ids {
            self.clear_shard_append_offsets(id);
        }
        let deleted = self.backend.delete_shard_batch(&ready_ids);
        let mut state = self.state.lock().unwrap();
        state.invalidate_physical_stats();
        deleted?;
        state.meta_mut().clear_cleanups(&ready_ids)?;
        for id in ready_ids {
            state.pending_deletes.remove(&id);
            state.durable_pending_deletes.remove(&id);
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
            || !state.pending_deletes.is_empty() || state.delete_publication_pending
        {
            state.parity_reclaim_needed = true;
            return Ok(state);
        }
        if state.stop || self.faulted.load(Ordering::Acquire) {
            return Ok(state);
        }
        state.parity_reclaim_needed = false;
        for &member in self.backend.member_ids() {
            if !state.pending_deletes.is_empty() || state.delete_publication_pending {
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
                state.invalidate_physical_stats();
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
            state.invalidate_physical_stats();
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
            if let Err(error) = &result {
                self.backend.mark_faulted_with_error(error);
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
        self.clear_shard_append_offsets(id);
        self.backend.truncate_shards(id, &sizes)?;
        self.backend.flush_file(id)
    }

    fn spill_for_flush(&self, file: Option<u64>, durable: bool) -> Result<()> {
        let mut state = self.lock_write()?;
        if file.is_none() {
            state = self.flush_delete_batch(state)?;
            self.ensure_waiting_pool_open(&state)?;
        }
        loop {
            self.commit_destaged(&mut state)?;
            self.update_stage_bypass(&mut state);
            let key = match file {
                Some(id) => {
                    let started = Instant::now();
                    let key = state.ram_dirty.range((id, 0)..=(id, u64::MAX))
                        .next().map(|(&key, _)| key);
                    state.dirty_candidates_visited += u64::from(key.is_some());
                    state.dirty_selection_lock_time += started.elapsed();
                    key
                }
                None => state.ram_dirty.first_key_value().map(|(&key, _)| key),
            };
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
                drop(self.publish_ready_recovery_with_barrier(state, durable)?);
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
                state = self.wait_for_change(state);
                self.ensure_waiting_pool_open(&state)?;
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
        let mut state = self.flush_delete_batch(self.state.lock().unwrap())?;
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
                && state.dirty_scheduler.is_empty()
                && state.destaged.is_empty()
                && state.compact.is_empty()
                && state.compacting.is_none()
                && !state.parity_compacting
                && state.in_flight.is_empty()
            {
                break Ok(());
            }
            state = self.wait_for_change(state);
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
        state = self.publish_ready_recovery_with_barrier(state, true)?;
        state = self.cleanup_empty_packs(state)?;
        self.clear_clean_cache(&mut state)?;
        if self.raid_mode == RaidMode::Raid5 {
            while state.parity_compacting {
                state = self.wait_for_change(state);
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
            .dirty_scheduler
            .files
            .get(&entry.id)
            .map_or(0, |file| file.ages.iter().map(BTreeSet::len).sum::<usize>()) as u64;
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
        for id in demote {
            let class = self.dirty_class(state, id);
            let State { dirty, dirty_scheduler, .. } = state;
            if dirty_scheduler.files.contains_key(&id) {
                dirty_scheduler.update(id, class, |file| {
                    if let Some(since) = eligible_since {
                        file.ages.iter_mut().for_each(BTreeSet::clear);
                        for (&(_, stripe), entry) in dirty.range_mut((id, 0)..=(id, u64::MAX)) {
                            entry.dirty_since = since;
                            file.ages_mut(entry.location).insert((since, stripe));
                        }
                    }
                });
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
            .filter(|(id, _, state)| {
                *state == MemberState::Active && !self.backend.member_identity_faulted(*id as usize)
            })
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
        let snapshot_due = schedule.snapshot_tick.elapsed() >= schedule.snapshot_interval;
        let delta = schedule.delta_tick.elapsed() >= schedule.delta_interval;
        if !snapshot_due && !delta {
            return Ok(());
        }
        state.meta_mut().flush_deferred()?;
        let schedule = &mut state.metadata_backup;
        let now = Instant::now();
        if snapshot_due {
            schedule.snapshot_tick = now;
            schedule.snapshot_attempted = true;
        }
        if delta {
            schedule.delta_tick = now;
        }
        let backup_generation = match state.meta().last_backup_gen() {
            Ok(generation) => generation,
            Err(error) => {
                eprintln!("usbpool: metadata backup generation: {error}");
                0
            }
        };
        let snapshot = snapshot_due && state.meta().generation() as u64 > backup_generation;
        let retry = state.metadata_backup.snapshot_attempted || backup_generation > 0;
        if !snapshot
            && !delta
            && state.stats.metadata_backup_replicas >= state.stats.metadata_backup_target_replicas
        {
            return Ok(());
        }
        let shared = Arc::clone(self);
        match thread::Builder::new()
            .name("usbpool-meta-backup".into())
            .spawn(move || shared.run_metadata_backup(snapshot, retry))
        {
            Ok(thread) => *worker = Some(thread),
            Err(error) => eprintln!("usbpool: start metadata backup worker: {error}"),
        }
        Ok(())
    }

    fn with_backup_timeout<T: Send + 'static>(
        self: &Arc<Self>,
        backup: impl FnOnce(&Shared) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let shared = Arc::clone(self);
        let activity = Arc::new(crate::meta_backup::BackupIo::default());
        let worker_activity = Arc::clone(&activity);
        let member_locks = self.member_locks.values().filter_map(Weak::upgrade).collect::<Vec<_>>();
        let (send, receive) = mpsc::channel();
        thread::Builder::new().name("usbpool-backup-io".into()).spawn(move || {
            worker_activity.install();
            let result = backup(&shared);
            drop(member_locks);
            let _ = send.send(result);
        })?;
        loop {
            match receive.recv_timeout(Duration::from_millis(25).min(self.backend.io_timeout())) {
                Ok(result) => return result,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(id) = activity.cancel_if_timed_out(self.backend.io_timeout()) {
                        let reason = "USB metadata backup timed out";
                        self.backend.mark_member_unresponsive(id as usize, reason);
                        return Err(member_timeout(id as usize, reason));
                    }
                    if let Err(error) = self.ensure_healthy() {
                        activity.cancel();
                        return Err(error);
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(PoolError::InvalidPoolState("metadata backup worker stopped unexpectedly".into()));
                }
            }
        }
    }

    fn run_metadata_backup(self: &Arc<Self>, snapshot: bool, retry: bool) {
        // Do not let a snapshot/delta or log pruning overtake a durable tombstone.
        // Keep this outside the timed I/O worker. A timeout faults the pool before
        // removing the exclusion and the next deletion rechecks pool health.
        let Ok(guard) = self.delete_backup_lock.try_lock() else {
            return;
        };
        if self.state.lock().unwrap().delete_publication_pending {
            return;
        }
        let result = self.with_backup_timeout(move |shared| {
            shared.ensure_healthy()?;
            use crate::meta_backup;
            let conn = meta_backup::open_metadata_writer(&shared.meta_dir)?;
            shared.publish_metadata_backup(&conn, snapshot, false, retry, |roots, mask| {
                meta_backup::backup_meta_online_report(&conn, &shared.meta_dir, roots, mask)
            })
        });
        drop(guard);
        let mut state = self.state.lock().unwrap();
        match result {
            Ok((snapshot, report)) => {
                Self::update_metadata_backup_stats(&mut state.stats, &snapshot);
                if report.portable_ready || !report.member_errors.is_empty() {
                    state.metadata_backup.last_warning = report.backup_warning();
                }
            }
            Err(error) => {
                state.metadata_backup.last_warning = Some(format!("USB metadata backup: {error}"));
            }
        }
        self.changed.notify_all();
    }

    fn backup_errors(&self, reason: String) -> Vec<crate::MemberBackupError> {
        self.backup_roots()
            .iter()
            .map(|(id, _)| crate::MemberBackupError {
                member_id: *id,
                reason: reason.clone(),
            })
            .collect()
    }

    fn publish_metadata_backup(
        &self,
        conn: &rusqlite::Connection,
        snapshot: bool,
        require_usb_backup: bool,
        retry: bool,
        publish_new: impl FnOnce(
            &[(u32, PathBuf)],
            Option<&PayloadMask>,
        ) -> Result<crate::meta_backup::SnapshotPublishReport>,
    ) -> Result<(crate::meta_backup::SnapshotPublishReport, ShutdownReport)> {
        use crate::meta_backup;
        let roots = self.backup_roots();
        let mask = self.payload_mask.as_ref();
        let previous = meta_backup::snapshot_status(conn, &self.meta_dir, &roots, mask)?;
        let flush_delta = || {
            meta_backup::flush_meta_delta_to_members(conn, &self.meta_dir, &roots, mask)
                .unwrap_or_else(|error| meta_backup::DeltaPublishReport {
                    member_errors: self.backup_errors(format!("metadata delta: {error}")),
                    ..Default::default()
                })
        };

        // Close out the journals for the current bases before replacing snapshots.
        let mut delta = flush_delta();
        let generation: u64 = conn.query_row(
            "SELECT generation FROM meta_state WHERE id = 1",
            [],
            |row| row.get(0),
        )?;
        let strict_needs_snapshot = require_usb_backup
            && (previous.generation != generation || previous.replicas == 0)
            && delta.generation != Some(generation);
        let publication = if (snapshot && generation > previous.generation) || strict_needs_snapshot
        {
            publish_new(&roots, mask)
        } else if previous.replicas < previous.target_replicas
            && (previous.generation > 0 || snapshot || retry || !previous.member_errors.is_empty())
            && !(require_usb_backup && delta.generation == Some(generation))
        {
            meta_backup::retry_snapshot(conn, &self.meta_dir, &roots, previous.generation, mask)
        } else {
            Ok(previous)
        };
        let mut report = match publication {
            Ok(report) => report,
            Err(error) => {
                let mut status = meta_backup::snapshot_status(conn, &self.meta_dir, &roots, mask)?;
                status
                    .member_errors
                    .extend(self.backup_errors(format!("metadata snapshot: {error}")));
                status
            }
        };
        if report.replicas > 0 {
            conn.execute(
                "UPDATE pack_state SET last_backup_gen = ?1 WHERE id = 1 AND last_backup_gen < ?1",
                [report.generation],
            )?;
            if let Err(error) = meta_backup::prune_meta_delta(conn, report.safe_prune_gen) {
                eprintln!("usbpool: metadata delta pruning: {error}");
            }
            // A member being removed can still supply a snapshot to rebuild.
            for (id, root, state) in &self.members {
                if *state == MemberState::Removing {
                    report.safe_log_prune_write_gen = meta_backup::cap_recovery_prune_by_member(
                        conn,
                        *id,
                        root,
                        report.safe_log_prune_write_gen,
                        &self.meta_dir,
                        mask,
                    )?;
                }
            }
            for (id, root) in &roots {
                let _io = meta_backup::BackupMemberIo::start(*id)?;
                if let Err(error) =
                    recovery_log::prune_segments(root, report.safe_log_prune_write_gen)
                {
                    eprintln!("usbpool: recovery log pruning on member {id}: {error}");
                }
            }
        }
        if !report.written_members.is_empty() {
            delta = flush_delta();
        }
        let shutdown = ShutdownReport::from_publications(generation, &report, delta);
        Ok((report, shutdown))
    }

    fn update_metadata_backup_stats(
        stats: &mut PoolStatsSnapshot,
        report: &crate::meta_backup::SnapshotPublishReport,
    ) {
        stats.metadata_backup_replicas = report.replicas as u32;
        stats.metadata_backup_target_replicas = report.target_replicas as u32;
    }

    fn destage_loop(self: &Arc<Self>) {
        let mut metadata_worker = None;
        let result = (|| {
            let mut state = self.state.lock().unwrap();
            let mut pause = Duration::ZERO;
            let mut rate_pause = None;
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
                if state.delete_publication_pending && !self.batch_file_deletes {
                    state = self.wait_for_change(state);
                    continue;
                }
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
                let metadata_delay = if !state.closing && !state.draining
                    && !state.delete_publication_pending
                {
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
                state = self.publish_ready_recovery(state)?;
                let paused = pause.saturating_sub(pause_started.elapsed());
                if !state.delete_publication_pending
                    && state.compacting.is_none() && state.destaged.is_empty()
                    && (state.draining || paused.is_zero())
                {
                    state = self.compact_ready(state)?;
                    if state.stop {
                        break;
                    }
                }
                if self.raid_mode == RaidMode::Raid5 && state.parity_reclaim_needed
                    && !state.delete_publication_pending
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
                    if !state.delete_publication_pending && (state.tail_waiters > 0
                        || state.tail_cache.dirty_bytes() >= tail_pack_limit
                        || urgent_tails
                        || (!urgent_stripes && Instant::now() >= next_pack_tick))
                    {
                        let more;
                        (state, more) = self.maintain_packs(state)?;
                        next_pack_tick =
                            Instant::now() + if more { Duration::ZERO } else { pack_interval };
                    }
                    if state.delete_publication_pending {
                        cold
                    } else {
                        let pack_delay = if urgent_stripes {
                            pack_interval
                        } else {
                            next_pack_tick.saturating_duration_since(Instant::now())
                        };
                        Some(cold.map_or(pack_delay, |delay| delay.min(pack_delay)))
                    }
                } else {
                    None
                };
                if state.stop {
                    break;
                }
                let force = state.draining;
                let pause_elapsed = pause_started.elapsed();
                let paused = pause.saturating_sub(pause_elapsed);
                let waiting_for_pause = !state.draining && !state.urgent
                    && state.ram_waiters == 0 && state.tail_waiters == 0 && !paused.is_zero();
                let (batch, delay) = if waiting_for_pause {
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
                    let background = !batch.draining;
                    drop(state);
                    let started = Instant::now();
                    let result = self.transfer_batch(batch);
                    state = self.state.lock().unwrap();
                    pause_started = Instant::now();
                    rate_pause = None;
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
                            rate_pause = Some(rate_delay);
                            rate_delay.saturating_add(self.cooldown)
                        }
                        Err(PoolError::OutOfSpace(error)) => {
                            state.space_error = Some(error);
                            self.changed.notify_all();
                            // A future batch can retry after space is released.
                            while state.draining && !state.stop && !self.faulted.load(Ordering::Acquire) {
                                state = self.wait_for_change(state);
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
                    if let Some(rate) = rate_pause.filter(|_| waiting_for_pause) {
                        let rate_wait = delay.min(rate.saturating_sub(pause_elapsed));
                        let cooldown_wait = delay.saturating_sub(rate_wait);
                        self.costs.destage_rate_wait_requested_us
                            .fetch_add(duration_us(rate_wait), Ordering::Relaxed);
                        self.costs.destage_cooldown_wait_requested_us
                            .fetch_add(duration_us(cooldown_wait), Ordering::Relaxed);
                    }
                    state = self.changed.wait_timeout(state, delay).unwrap().0;
                } else {
                    state = self.wait_for_change(state);
                }
            }
            Ok(())
        })();
        if let Some(worker) = metadata_worker {
            if !wait_for_thread(&worker, self.backend.shutdown_timeout()) {
                self.backend.mark_faulted();
            } else if worker.join().is_err() {
                eprintln!("usbpool: metadata backup worker stopped unexpectedly");
            }
        }
        let mut state = self.state.lock().unwrap();
        state.compacting = None;
        if let Err(err) = result {
            self.backend.mark_faulted_with_error(&err);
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
        let started = Instant::now();
        let result = self.prepare_destage_batch(state, force, file, ram_only, started);
        state.dirty_selection_lock_time += started.elapsed();
        result
    }

    fn prepare_destage_batch(
        &self,
        state: &mut State,
        force: bool,
        file: Option<u64>,
        ram_only: bool,
        now: Instant,
    ) -> Result<(Option<DestageBatch>, Option<Duration>)> {
        if !state.in_flight.is_empty() || state.parity_compacting
            || (file.is_some() && state.compacting.is_some())
        {
            return Ok((None, None));
        }
        let size = self.stripe() as usize;
        let grace = self.grace.max(DESTAGE_BATCH_DELAY);
        let bypass_ram_pressure = state.ram_waiters > 0
            || self.bypass_ram_bytes(state) >= self.bypass_ram_cap() / 2;
        let normal_ram_pressure = state.ram_waiters > 0 || state.tail_waiters > 0
            || state.ram_dirty.len() as u64 * self.stripe() >= self.ram_cap / 2;
        let stage_pressure = self.stage_cap > 0 && self.pending_stage_bytes(state) >= self.stage_cap / 2;
        let stage_urgent = state.urgent || stage_pressure;
        let soft_bypass = state.stage_soft_bypass;
        let hard_bypass = state.stage_hard_bypass;
        let prefer_ram = file.is_none() && !state.draining
            && (bypass_ram_pressure || normal_ram_pressure || soft_bypass || hard_bypass);
        let mut delay = None;
        let eligibility = |bucket: DirtyBucket, since: Instant| {
            let remaining = grace.saturating_sub(now.duration_since(since));
            let stage = bucket == DirtyBucket::Stage;
            let recovered = self.stage_cap == 0 && stage;
            let bypass = bucket.is_bypass(soft_bypass, hard_bypass);
            let pressured = if stage {
                stage_urgent
            } else if bypass {
                bypass_ram_pressure
            } else {
                normal_ram_pressure
            };
            let rank: u8 = if recovered {
                0
            } else if prefer_ram {
                if stage {
                    3
                } else if bypass {
                    1
                } else {
                    2
                }
            } else {
                1
            };
            (force || recovered || remaining.is_zero() || pressured, remaining, rank)
        };
        let mut oldest = None;
        let mut consider = |bucket, since, key| {
            let (eligible, remaining, rank) = eligibility(bucket, since);
            if eligible {
                let candidate = (rank, since, key);
                oldest = Some(oldest.map_or(candidate, |current| candidate.min(current)));
            } else {
                delay = Some(delay.map_or(remaining, |current: Duration| current.min(remaining)));
            }
        };
        let mut visited = 0;
        if let Some(id) = file {
            if let Some(file) = state.dirty_scheduler.files.get(&id).filter(|f| f.class != DirtyClass::Hot) {
                for (&key, entry) in state.dirty.range((id, 0)..=(id, u64::MAX)) {
                    visited += 1;
                    if !ram_only || entry.location == DirtyLocation::Ram {
                        let bucket = file.class.bucket(entry.location).unwrap();
                        consider(bucket, entry.dirty_since, key);
                    }
                }
            }
        } else {
            for bucket in DirtyBucket::ALL {
                if let Some((since, id, stripe, _)) =
                    state.dirty_scheduler.oldest(bucket, &state.dirty, &mut visited)
                {
                    consider(bucket, since, (id, stripe));
                }
            }
        }
        state.dirty_candidates_visited += visited;
        let Some((_, _, (id, first))) = oldest else {
            return Ok((None, delay));
        };
        let mut items = Vec::new();
        let mut publish = false;
        let seed_location = state.dirty[&(id, first)].location;
        let bucket = state.dirty_scheduler.files[&id].class.bucket(seed_location).unwrap();
        let (max_bytes, max_stripes) = if file.is_none() {
            (self.destage_batch_bytes, self.destage_batch_stripes)
        } else {
            (DESTAGE_BATCH_BYTES, DESTAGE_BATCH_STRIPES)
        };
        let limit = max_stripes.min((max_bytes / size).max(1));
        for (&key, entry) in state.dirty.range((id, first)..=(id, u64::MAX)).take(limit) {
            if entry.location != seed_location || key.1 - first != items.len() as u64
                || !eligibility(bucket, entry.dirty_since).0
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
                self.read_stage(state, item.key, 0, chunk, false)?;
            }
        }
        let hint = self.shard_hint(state, &entry)?;
        let first_gen = state.meta_mut().allocate_write_gens(items.len())?;
        self.prepare_usb_write(state, id)?;
        state.in_flight.extend(items.iter().map(|item| item.key));
        let extension_skip = compress::compressed_extension(&entry.name);
        let adaptive_state = state.compress_state(&entry, extension_skip);
        Ok((
            Some(DestageBatch {
                draining: state.draining,
                items,
                data,
                hint,
                first_gen,
                adaptive_state,
                extension_skip,
                name: entry.name,
                parent_id: entry.parent_id,
            }),
            None,
        ))
    }

    fn encode_destage<'a>(
        &self,
        data: &'a [u8],
        extension_skip: bool,
        adaptive_state: &mut CompressAdaptiveState,
    ) -> Result<Vec<(StoredCodec, Cow<'a, [u8]>)>> {
        let stats = self.backend.stats_counters();
        let codec_stats = match self.compression {
            CompressionCodec::None => None,
            CompressionCodec::Lz4 => Some(&stats.lz4),
            CompressionCodec::Zstd => Some(&stats.zstd),
        };
        let started = codec_stats.map(|_| Instant::now());
        let mut batch = CodecCompressionStatsSnapshot::default();
        let mut zeros = 0;
        let encoded = self.encode_stripes(
            data,
            extension_skip,
            adaptive_state,
            |codec, stored_len, skipped| {
                if codec == StoredCodec::Zero {
                    zeros += 1;
                } else if codec_stats.is_some() {
                    batch.input_bytes += self.stripe();
                    batch.stored_bytes += stored_len as u64;
                    match codec {
                        StoredCodec::Raw if skipped => batch.stripes_skipped += 1,
                        StoredCodec::Raw => batch.stripes_incompressible += 1,
                        _ => batch.stripes_compressed += 1,
                    }
                }
            },
        )?;
        if let Some((stats, started)) = codec_stats.zip(started) {
            if batch.input_bytes > 0 {
                batch.encode_time_ns = started.elapsed().as_nanos().min(u64::MAX.into()) as u64;
                stats.record_batch(batch);
            }
        }
        if zeros > 0 {
            stats.zero_stripes_encoded.fetch_add(zeros, Ordering::Relaxed);
            stats.zero_input_bytes.fetch_add(zeros * self.stripe(), Ordering::Relaxed);
        }
        Ok(encoded)
    }

    fn encode_stripes<'a>(
        &self,
        data: &'a [u8],
        extension_skip: bool,
        adaptive_state: &mut CompressAdaptiveState,
        mut record: impl FnMut(StoredCodec, usize, bool),
    ) -> Result<Vec<(StoredCodec, Cow<'a, [u8]>)>> {
        // Each stripe determines whether the next stripe should try compression.
        data.chunks_exact(self.stripe() as usize)
            .map(|stripe| {
                let (codec, bytes, outcome) = compress::encode_adaptive(
                    stripe,
                    self.compression,
                    self.compression_level,
                    extension_skip,
                    adaptive_state,
                )?;
                record(codec, bytes.len(), outcome.skipped_by_policy);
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
        let mut adaptive_state = batch.adaptive_state;
        let transferred = (|| {
            let len = batch.items.len() * self.stripe() as usize;
            let started = Instant::now();
            let encoded = self.encode_destage(
                &batch.data[..len],
                batch.extension_skip,
                &mut adaptive_state,
            );
            self.costs.destage_compression_us
                .fetch_add(duration_us(started.elapsed()), Ordering::Relaxed);
            let encoded = encoded?;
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
                self.mode == CacheMode::WriteBack,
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
        state.stats.destage_batches += 1;
        state.stats.destage_drain_batches += u64::from(batch.draining);
        if !state.commit_failed {
            state.stats.destaged_bytes += batch.items.len() as u64 * self.stripe();
            let mut accepted = 0;
            for (i, (item, (key, extent))) in batch.items.iter().zip(appended.extents).enumerate() {
                let previous = state.meta().extent(key);
                // A concurrent writer, promotion, shrink or delete can supersede this copy.
                if !state.meta().is_hot(id)
                    && state
                        .dirty
                        .get(&key)
                        .is_some_and(|current| current.write_gen == item.write_gen)
                {
                    let (completed, ram_data) = state.remove_dirty(key);
                    state.pending_stripes.remove(&key);
                    state.destaged.insert(key, true);
                    if completed.location == DirtyLocation::Stage {
                        let stripe = self.stripe();
                        state.stage.invalidate_verified_range(
                            id, key.1 * stripe, stripe as usize, stripe as usize,
                        );
                        let write_gen = batch.first_gen + i as u64;
                        let clean = completed.crc32.filter(|_| extent.codec != StoredCodec::Zero)
                            .map(|crc32| CleanStageEntry {
                                source: extent,
                                write_gen,
                                crc32: CleanStageEntry::bind_generation(crc32, write_gen),
                            });
                        state.destaged_stage.insert(key, clean);
                    } else {
                        let data = ram_data.unwrap();
                        if !state.draining && self.ram_used_bytes(&state) + self.stripe() <= self.ram_cap {
                            state.ram_clean.put(key, data);
                            state.ram_clean_keys.insert(key);
                        }
                    }
                    state.remove_raid5_cache_entry(key);
                    state.pending_extents.insert(key, extent);
                    accepted += 1;
                    state.queue_overwrite(id, extent, previous);
                } else if extent.stored_len != 0 && state.meta().entry(id).is_ok() {
                    state.queue_compaction(id, extent);
                }
            }
            state.stats.destage_superseded_bytes +=
                (batch.items.len() - accepted) as u64 * self.stripe();
            appended.parity.retain(|group| {
                group.stripes.iter().any(|(key, extent)| state.pending_extents.get(key) == Some(extent))
            });
            state.pending_parity.extend(appended.parity);
            let same_path = accepted == batch.items.len()
                && state.meta().entry(id).is_ok_and(|entry| {
                    entry.parent_id == batch.parent_id && entry.name == batch.name
                });
            if same_path && adaptive_state != batch.adaptive_state {
                if adaptive_state.in_backoff() != batch.adaptive_state.in_backoff() {
                    let result = if adaptive_state.in_backoff() {
                        state.meta_mut().mark_incompressible(id)
                    } else {
                        state.meta_mut().clear_incompressible(id)
                    };
                    self.commit_result(&mut state, result)?;
                }
                state.save_compress_state(id, adaptive_state);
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
        drop(self.publish_ready_recovery(state)?);
        Ok(appended.bytes)
    }

    fn commit_destaged(&self, state: &mut State) -> Result<()> {
        self.update_stage_bypass(state);
        let completed: Vec<_> = state.destaged.keys().copied().collect();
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
            let files: Vec<_> = ends.keys().copied().collect();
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
            let removed: Vec<_> = state.destaged_stage.keys().copied().collect();
            state.meta_mut().publish_cache(&entries, &[], &removed, &extents, &groups, &unpacked, &[])?;
            let mut committed = 0;
            for count_on_publish in state.destaged.values_mut() {
                committed += u64::from(std::mem::take(count_on_publish));
            }
            state.stats.destage_committed_bytes += committed * self.stripe();
            for id in files {
                state.publish_data_change(id);
            }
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
            state.recovery_ready.extend(completed.iter().map(|key| key.0));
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
        while state.in_flight.is_empty() && !state.delete_publication_pending {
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
            let frame_bytes = state.meta().estimated_live_frame_bytes(id, disk) + retained;
            if frame_bytes != 0 && end_hint.is_some_and(|end| !worth_compacting(end, frame_bytes)) {
                continue;
            }
            let file_len = self.shard_len(id, disk)?;
            if frame_bytes == 0 {
                if file_len != 0 {
                    self.clear_shard_append_offset(id, disk);
                    self.backend.delete_shard(id, disk)?;
                }
                continue;
            }
            if !worth_compacting(file_len, frame_bytes) {
                continue;
            }
            let hint_len = self.probe_member(disk, move |root| {
                let mut source = fs::File::open(shard_path(&root, id))?;
                Ok(shard_frame::read_hint(&mut source, id)?.len() as u64)
            });
            let hint_len = match hint_len {
                Ok(len) => len,
                // Leave unreadable frames available for scrub and parity recovery.
                Err(PoolError::Io(error)) if self.raid_mode == RaidMode::Raid5
                    && error.kind() == std::io::ErrorKind::InvalidData => continue,
                Err(error) => return Err(error),
            };
            let expected_compacted_len = frame_bytes.saturating_add(hint_len);
            if worth_compacting(file_len, expected_compacted_len) {
                state = self.compact_shard(state, id, disk, protected)?;
            }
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
        state: MutexGuard<'a, State>,
        id: u64,
        disk: usize,
        protected: Vec<(StripeKey, StripeExtent)>,
    ) -> Result<MutexGuard<'a, State>> {
        self.compact_shard_inner(state, id, disk, protected, true)
    }

    #[cfg(test)]
    fn compact_shard_force<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
        id: u64,
        disk: usize,
        protected: Vec<(StripeKey, StripeExtent)>,
    ) -> Result<MutexGuard<'a, State>> {
        self.compact_shard_inner(state, id, disk, protected, false)
    }

    fn compact_shard_inner<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
        disk: usize,
        protected: Vec<(StripeKey, StripeExtent)>,
        check_savings: bool,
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
        let refresh: BTreeSet<_> = before
            .iter()
            .filter_map(|(key, _)| (!state.dirty.contains_key(key)).then_some(*key))
            .collect();
        let gens = state.meta_mut().allocate_write_gens(refresh.len())?..;
        let cancel = Arc::new(AtomicBool::new(false));
        state.compacting = Some((id, Arc::clone(&cancel)));
        drop(state);
        #[cfg(test)]
        self.maintenance_test_event(MaintenanceTestEvent::ShardCopy);
        let mut intent_written = false;
        let copied = (|| {
            // Historical XOR operands and extents shadowed by SSD writes keep
            // their original generation when their physical offset changes.
            let keep: BTreeMap<_, _> = before
                .iter()
                .chain(&protected)
                .map(|&(key, extent)| (extent.disk_offset, (key, extent)))
                .collect();
            let extents: Vec<_> = keep.values().copied().collect();
            let before_copy = before.clone();
            let plan = self.probe_member(disk, move |root| {
                let mut gens = gens.clone();
                compaction_plan(&root, id, disk, extents.clone(), |key, extent| {
                    (refresh.contains(&key)
                        && before_copy.binary_search_by_key(&key, |(key, _)| *key)
                            .is_ok_and(|index| before_copy[index].1 == extent))
                        .then(|| gens.next().unwrap())
                })
            })?;
            if cancel.load(Ordering::Acquire)
                || (check_savings && !worth_compacting(self.shard_len(id, disk)?, plan.len))
                || plan.len > self.usable_free(disk)?
            {
                return Ok(None);
            }
            {
                let mut state = self.state.lock().unwrap();
                if state.stop || cancel.load(Ordering::Acquire) {
                    return Ok(None);
                }
                state.meta_mut().begin_compaction(id, disk)?;
                intent_written = true;
            }
            self.backend.prepare_compact(id, disk, plan.ranges, Arc::clone(&cancel))?;
            let mut extents = Vec::new();
            let mut moves = Vec::new();
            for ((key, old), (_, new)) in keep.into_values().zip(plan.extents) {
                if is_live(key, old) {
                    extents.push((key, new));
                }
                if self.raid_mode == RaidMode::Raid5 {
                    moves.push((key.1, old.disk_offset, new.disk_offset, new.write_gen));
                }
            }
            Ok::<_, PoolError>(Some((extents, moves, plan.len)))
        })();
        let mut state = self.state.lock().unwrap();
        let result = (|| {
            if state.stop && self.cancel_compaction.load(Ordering::Acquire) {
                // Recovery removes an unpublished copy using the durable intent.
                return Ok(());
            }
            let cancelled = cancel.load(Ordering::Acquire);
            let discard = |state: &mut State| {
                if intent_written {
                    self.backend.discard_compact(id, disk)?;
                    state.meta_mut().clear_compaction(id, disk)?;
                }
                Ok(())
            };
            let (extents, moves, len) = match copied {
                Ok(_) if cancelled => return discard(&mut state),
                Ok(None) => return Ok(()),
                Ok(Some(copied)) => copied,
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
            // Compaction can assign fresh generations even at an unchanged offset.
            let clean: Vec<_> = before.iter().map(|(key, _)| *key)
                .filter(|key| state.clean_cache.contains(key)).collect();
            for &key in &clean {
                state.remove_clean(key);
            }
            self.reclaim_stage_ranges(&mut state, &clean)?;
            self.clear_shard_append_offset(id, disk);
            let installed = state.meta_mut().prepare_compaction(id, disk, &extents, &moves)
                .and_then(|()| self.backend.install_compact(id, disk, len));
            if let Err(err) = installed {
                state.compaction_failed = Some(id);
                self.backend.mark_faulted_with_error(&err);
                return Err(err);
            }
            state.publish_data_change(id);
            state.invalidate_recovery(id);
            state.meta_mut().clear_compaction(id, disk)
        })();
        state.compacting = None;
        state.invalidate_physical_stats();
        self.changed.notify_all();
        result?;
        Ok(state)
    }

    fn reclaim_destaged(&self, state: &mut State, completed: &[StripeKey]) -> Result<()> {
        let copies: Vec<_> = completed.iter().map(|&key| {
            (key, state.destaged_stage.remove(&key).flatten())
        }).collect();
        self.update_stage_bypass(state);
        let mut released = Vec::new();
        for (key, copy) in copies {
            if let Some(copy) = copy.filter(|_| {
                self.stage_cap > 0 && self.mode == CacheMode::WriteBack
                && !state.closing
                && !state.stage_soft_bypass && !state.stage_hard_bypass
                && self.stage_used_bytes(state).saturating_add(self.stripe()) <= self.stage_cap
            }) {
                state.clean_cache.put(key, copy);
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
                state = self.publish_ready_recovery(state)?;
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
    draining: bool,
    hint: FileHint,
    first_gen: u64,
    items: Vec<DestageStripe>,
    data: Vec<u8>,
    adaptive_state: CompressAdaptiveState,
    extension_skip: bool,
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

fn checked_undo(meta: &MetaStore, stripe: u64, pool_id: &str) -> Result<Vec<SsdUndo>> {
    let undo = meta.undo()?;
    for record in &undo {
        let SsdUndo { file_id: id, stripe_idx: idx, data, tail_meta } = record;
        let entry = meta.stat_id(*id)?;
        require_file(&entry)?;
        let valid = if *idx == -1 {
            let len = entry.size % stripe;
            data.len() as u64 == len && tail_meta.is_none_or(|tail| {
                len != 0 && tail.file_offset == entry.size - len
                    && tail.crc32.is_none_or(|expected| {
                        tail::tail_checksum(pool_id, *id, tail.file_offset, len, tail.write_gen, data)
                            == expected
                    })
            })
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
    pool_id: &str,
) -> Result<()> {
    let undo = checked_undo(meta, stripe, pool_id)?;
    if undo.is_empty() {
        return Ok(());
    }
    let mut restored_tails = Vec::new();
    for record in undo {
        let SsdUndo { file_id, stripe_idx, data, tail_meta } = record;
        if stripe_idx == -1 {
            tail::replace(dir, mask, file_id, &data)?;
            restored_tails.push((file_id, tail_meta));
        } else {
            stage.write(file_id, stripe_idx as u64 * stripe, &data)?;
            stage.sync(file_id)?;
        }
    }
    meta.clear_undo(&restored_tails)?;
    meta.sync()
}

fn worth_compacting(file_len: u64, output_len: u64) -> bool {
    file_len.saturating_sub(output_len) >= COMPACT_MIN_STALE.max(output_len.div_ceil(2))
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
            checksums.push(header.map(|header| {
                (u32::from_le_bytes(crate::pack::field(&header, 40)), shard_frame::header_write_gen(&header))
            }));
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
                    ranges.push(CompactRange {
                        offset, len, payload_crc: payload_crc.map(|(crc, _)| crc), write_gen,
                    });
                    if let Some((_, old_gen)) = payload_crc {
                        extent.write_gen = write_gen.unwrap_or(old_gen);
                    }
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
            backend.truncate_shard(id, disk, protected_shard_end(meta, id, disk)?)?;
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
    use super::LegacyPoolEngine as PoolEngine;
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
                    allow_shared_device_for_test: true,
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
            .push(Arc::new(hold_manifest(&root.join(MANIFEST_NAME)).unwrap()));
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
    fn compression_stats_batch_overhead() {
        use std::hint::black_box;

        const STRIPES: usize = 256;
        const BATCHES: usize = 128;
        let dir = tempfile::tempdir().unwrap();
        let pool = staged_pool_with_codec(dir.path(), CompressionCodec::Lz4);
        let data = vec![0x42; STRIPES * SIZE];
        // The extension-skip path isolates bookkeeping from codec work. Both
        // cases start with the same bytes and run the same encoder.
        let measure = |record_stats| {
            let start = Instant::now();
            for _ in 0..BATCHES {
                let data = black_box(data.as_slice());
                let mut adaptive_state = CompressAdaptiveState::default();
                let encoded = if record_stats {
                    pool.shared.encode_destage(data, true, &mut adaptive_state)
                } else {
                    pool.shared.encode_stripes(data, true, &mut adaptive_state, |_, _, _| {})
                };
                black_box(encoded.unwrap());
            }
            start.elapsed().as_nanos() as i128
        };
        let mut baseline = Vec::new();
        let mut instrumented = Vec::new();
        let mut overhead = Vec::new();
        for trial in 0..9 {
            let (plain, measured) = if trial % 2 == 0 {
                (measure(false), measure(true))
            } else {
                let measured = measure(true);
                (measure(false), measured)
            };
            baseline.push(plain);
            instrumented.push(measured);
            overhead.push(measured - plain);
        }
        baseline.sort_unstable();
        instrumented.sort_unstable();
        overhead.sort_unstable();
        let stripes = STRIPES * BATCHES;
        let stats = pool.stats().compression.lz4;
        assert_eq!(stats.stripes_skipped, (9 * stripes) as u64);
        assert_eq!(stats.stored_bytes, stats.input_bytes);
        println!(
            "{stripes} stripes/trial: median baseline={} ns, instrumented={} ns, paired delta={} ns ({:.2} ns/stripe)",
            baseline[4], instrumented[4], overhead[4], overhead[4] as f64 / stripes as f64,
        );
        pool.shutdown().unwrap();
    }

    #[test]
    fn destage_encoding_matches_sequential_adaptive_encoding() {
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
            let initial_state = CompressAdaptiveState {
                consecutive_failures: 1,
                ..CompressAdaptiveState::default()
            };
            let mut sequential_state = initial_state;
            let (stripes, []) = data.as_chunks::<SIZE>() else {
                unreachable!("the fixture contains only full stripes");
            };
            let serial: Vec<_> = stripes
                .iter()
                .map(|stripe| {
                    let (codec, bytes, _) = compress::encode_adaptive(
                        stripe,
                        codec,
                        pool.shared.compression_level,
                        false,
                        &mut sequential_state,
                    )
                    .unwrap();
                    (codec, bytes)
                })
                .collect();
            assert!(matches!(serial[2].0, StoredCodec::Lz4 | StoredCodec::Zstd));
            assert_eq!(serial[8].0, StoredCodec::Raw);
            assert_eq!(serial[9].0, StoredCodec::Zero);
            assert_eq!(sequential_state.consecutive_failures, 4);

            let mut batch_state = initial_state;
            let batch = pool
                .shared
                .encode_destage(&data, false, &mut batch_state)
                .unwrap();
            assert_eq!(batch, serial);
            assert_eq!(
                batch_state.consecutive_failures,
                sequential_state.consecutive_failures
            );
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
            // Namespace removal can return before the dispatched batch does.
            // The physical cleanup barrier must wait for that batch.
            let delete = scope.spawn(|| {
                pool.delete_path("deleted")?;
                pool.drain_cache()
            });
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
        assert!(matches!(pool.stat_id(id), Err(PoolError::NotFound)));
        assert_eq!(pool.stats().destage_superseded_bytes, SIZE as u64);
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

    #[test]
    fn can_delete_path_rejects_read_only_and_faulted_pools() {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: SIZE,
                cache_mode: CacheMode::WriteThrough,
                reserve_percent: 0,
                meta_dir: Some(dir.path().join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();

        let pool = PoolEngine::open(&roots).unwrap();
        pool.create_file("target.txt", 0).unwrap();
        pool.can_delete_path("target.txt").unwrap();
        pool.shared.backend.mark_faulted();
        assert!(matches!(
            pool.can_delete_path("target.txt"),
            Err(PoolError::PoolFaulted(_))
        ));
        pool.shutdown_with_mode(false).unwrap();

        let ro_pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions::default().with_read_only(true),
        )
        .unwrap();
        assert!(matches!(
            ro_pool.can_delete_path("target.txt"),
            Err(PoolError::InvalidPoolState(_))
        ));
        ro_pool.shutdown_with_mode(false).unwrap();
    }
}
