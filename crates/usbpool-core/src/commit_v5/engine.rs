use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::codec::{self, Operation};
use super::epoch::{self, ClosingEpoch, EpochCommitCoordinator, OpenEpoch, PipelineState};
use super::index;
use super::reclaim::Reclaimer;
use super::replay::{scan_v5, RetiredBackings, Scan, View};
use super::stage::{self, NodeEpochs, PreparedStripe, Stage, StagedNode, StagedStripeMeta};
use super::storage::{Storage, VerificationReport};
use super::writer::{self, FileStripes, Stripes, Writer};
use super::{hex, invalid, LOG_NAME};
use crate::io::{sync_parent, IoFlightSnapshot, PoolFaultInfo};
use crate::meta::{name_key, now_ns, path_parts, valid_name, valid_name_for_load};
use crate::pool::{
    absolute_directory_path, check_meta_dir_overlap, hold_manifest_with_access,
    load_rebuild_members, prospective_canonical_path, read_manifest, resolve_meta_dir,
    write_manifest, MANIFEST_NAME,
};
use crate::{
    CacheMode, FileEntry, FileTier, NodeKind, PoolError, PoolFormat, PoolManifest, PoolOpenOptions,
    Result,
};

const META_BATCH_DELAY: Duration = Duration::from_millis(100);
const META_BATCH_MAX_DELAY: Duration = Duration::from_millis(250);
const META_BATCH_MAX_OPS: usize = 2048;
const DESTAGE_MAX_FILES_PER_COMMIT: usize = 8192;
const AUTO_SPILL_SNAPSHOT_BYTES: usize = 32 * 1024 * 1024;
const AUTO_SPILL_COMMIT_BYTES: usize = 4 * 1024 * 1024;

/// Append-only RAID5 engine for format v5 member directories.
///
/// Lock order (strictly enforced to prevent deadlocks):
/// 1. `publisher` (USB commits, drain, import, repair)
/// 2. `stage_db` (local SQLite stage DB)
/// 3. `mutable` (in-memory WriteBack overlay & RAM stripe buffer; held for microseconds only)
/// 4. `committed` (USB-committed metadata View)
pub struct V5Pool {
    pub(super) manifest: PoolManifest,
    pub(super) storage: Arc<Storage>,
    #[cfg(test)]
    rmw_test_barrier: Mutex<Option<Arc<std::sync::Barrier>>>,
    pub(super) committed: RwLock<View>,
    pub(super) publisher: Mutex<Publisher>,
    shutdown_lock: Mutex<()>,
    planning: Mutex<()>,
    pipeline: Option<EpochCommitCoordinator>,
    epoch_prepare_timings: Option<Mutex<BTreeMap<u64, Duration>>>,
    commit_worker: Mutex<Option<JoinHandle<()>>>,
    stage_db: Mutex<Option<Stage>>,
    stage_spill: Mutex<()>,
    spill_wakeup: Arc<(Mutex<SpillWakeup>, Condvar)>,
    spill_worker: Mutex<Option<JoinHandle<()>>>,
    preparing_epoch: AtomicBool,
    publishing_metadata: AtomicBool,
    pub(super) mutable: Arc<Mutex<Mutable>>,
    backing_readers: Arc<RwLock<()>>,
    reclaimer: Reclaimer,
    suspect: Mutex<BTreeSet<u64>>,
    initial_report: VerificationReport,
    meta_dir: PathBuf,
    cache_mode: CacheMode,
    writeback_cached: bool,
    locks: Mutex<Option<Arc<Vec<File>>>>,
    meta_lock: Mutex<Option<File>>,
    wakeup: Arc<(Mutex<Wakeup>, Condvar)>,
    worker: Mutex<Option<JoinHandle<()>>>,
    grace: Duration,
    cooldown: Duration,
    io_timeout: Duration,
    client_bytes_read: AtomicU64,
    client_bytes_written: AtomicU64,
    logical_usb_bytes: AtomicU64,
    destage_committed_bytes: AtomicU64,
    ram_dirty_stripes: AtomicU64,
    ram_dirty_bytes: AtomicU64,
    stage_dirty_bytes: AtomicU64,
    unique_local_bytes: AtomicU64,
    stage_dirty_stripes: AtomicU64,
    unique_local_stripes: AtomicU64,
    hot_files_count: AtomicU64,
    hot_tier_bytes: AtomicU64,
    background_error: Mutex<Option<String>>,
}

#[derive(Default)]
struct SpillWakeup {
    pending: bool,
    stop: bool,
}

#[derive(Clone, Copy, Debug)]
struct HotFileInfo {
    tier: FileTier,
    last_write_ns: i64,
    size: u64,
}

pub(super) struct Publisher {
    pub writer: Option<Writer>,
}

pub(super) struct PublisherGuard<'a> {
    publisher: MutexGuard<'a, Publisher>,
    _planning: Option<MutexGuard<'a, ()>>,
}

impl Deref for PublisherGuard<'_> {
    type Target = Publisher;

    fn deref(&self) -> &Publisher {
        &self.publisher
    }
}

impl DerefMut for PublisherGuard<'_> {
    fn deref_mut(&mut self) -> &mut Publisher {
        &mut self.publisher
    }
}

pub(super) struct Mutable {
    pub opened: BTreeMap<u64, usize>,
    pub imports: BTreeMap<Uuid, super::import::Session>,
    pub ram: BTreeMap<u64, BTreeMap<u64, BufferedStripe>>,
    staged: BTreeMap<u64, BTreeMap<u64, StagedStripeMeta>>,
    staged_local_nodes: BTreeSet<u64>,
    dir_cache_generation: Option<(u64, u64, u64)>,
    dir_cache: BTreeMap<u64, Arc<[FileEntry]>>,
    overlay: Overlay,
    pub(super) raw_streaks: BTreeMap<u64, u8>,
    hot_files: BTreeMap<u64, HotFileInfo>,
    random_writes: BTreeMap<u64, u32>,
    last_write_end: HashMap<u64, u64>,
    ram_ver: u64,
    publishing_ram_files: BTreeSet<u64>,
    dirty_bounds: BTreeMap<u64, (u64, i64)>,
    has_stage: bool,
    has_writer: bool,
    blocked: bool,
    last_fault: Option<PoolFaultInfo>,
    unknown: Option<Uuid>,
    pub closed: bool,
}

#[derive(Clone)]
pub(super) struct BufferedStripe {
    pub data: Arc<Vec<u8>>,
    pub end: u64,
    pub modified: i64,
    pub ver: u64,
}

#[derive(Default)]
struct Overlay {
    next_node_id: u64,
    epoch: u64,
    created: BTreeMap<u64, (u64, FileEntry)>,
    updated: BTreeMap<u64, (u64, FileEntry)>,
    size_override: BTreeMap<u64, (u64, u64)>,
    truncate_floor: BTreeMap<u64, (u64, u64)>,
    deletes: Vec<u64>,
    deleted_set: BTreeSet<u64>,
    in_flight_created: BTreeSet<u64>,
    added_children: BTreeMap<(u64, String), u64>,
    removed_children: BTreeSet<(u64, String)>,
}

impl Overlay {
    fn next_epoch(&mut self) -> u64 {
        self.epoch = self.epoch.saturating_add(1);
        self.epoch
    }

    fn op_count(&self) -> usize {
        self.created.len() + self.updated.len() + self.size_override.len() + self.deletes.len()
    }

    fn hide_child(&mut self, committed: &View, parent: u64, key: String) {
        self.added_children.remove(&(parent, key.clone()));
        if committed.child_by_key(parent, &key).is_some() {
            self.removed_children.insert((parent, key));
        }
    }

    fn show_child(&mut self, parent: u64, key: String, id: u64) {
        self.added_children.insert((parent, key), id);
    }

    fn rebuild_child_deltas(&mut self, committed: &View) {
        self.added_children.clear();
        self.removed_children.clear();
        for &id in &self.deleted_set {
            if let Some(old) = committed.nodes.get(&id) {
                self.removed_children
                    .insert((old.parent_id, name_key(&old.name)));
            }
        }
        for (&id, (_, node)) in &self.updated {
            if let Some(old) = committed.nodes.get(&id) {
                self.removed_children
                    .insert((old.parent_id, name_key(&old.name)));
            }
            self.added_children
                .insert((node.parent_id, name_key(&node.name)), id);
        }
        for (&id, (_, node)) in &self.created {
            self.added_children
                .insert((node.parent_id, name_key(&node.name)), id);
        }
    }

    fn lookup_child(&self, committed: &View, parent: u64, name: &str) -> Option<u64> {
        let key = name_key(name);
        if let Some(&id) = self.added_children.get(&(parent, key.clone())) {
            return Some(id);
        }
        if self.removed_children.contains(&(parent, key.clone())) {
            return None;
        }
        committed.child_by_key(parent, &key)
    }

    fn node<'a>(&'a self, committed: &'a View, id: u64) -> Result<&'a FileEntry> {
        if self.deleted_set.contains(&id) {
            return Err(PoolError::NotFound);
        }
        if let Some((_, node)) = self.created.get(&id) {
            return Ok(node);
        }
        if let Some((_, node)) = self.updated.get(&id) {
            return Ok(node);
        }
        committed.node(id)
    }

    fn hidden(&self, committed: &View, id: u64) -> bool {
        if self.deleted_set.contains(&id) {
            return true;
        }
        committed.incoming().is_some_and(|incoming| {
            id == incoming
                || self
                    .node(committed, id)
                    .is_ok_and(|n| n.parent_id == incoming)
        })
    }

    fn has_children(&self, committed: &View, id: u64) -> bool {
        if self
            .added_children
            .range((id, String::new())..)
            .next()
            .is_some_and(|((p, _), _)| *p == id)
        {
            return true;
        }
        committed
            .children_of(id)
            .any(|(key, _)| !self.removed_children.contains(&(id, key.to_owned())))
    }

    fn lookup(&self, committed: &View, path: &str) -> Result<u64> {
        let mut id = 1;
        for part in path_parts(path)? {
            if id == 1 && super::reserved_import_name(part) {
                return Err(PoolError::NotFound);
            }
            if self.node(committed, id)?.kind != NodeKind::Directory {
                return Err(PoolError::NotADirectory);
            }
            id = self
                .lookup_child(committed, id, part)
                .ok_or(PoolError::NotFound)?;
        }
        Ok(id)
    }

    fn target(&self, committed: &View, path: &str) -> Result<(u64, String)> {
        let parts = path_parts(path)?;
        let (name, parents) = parts.split_last().ok_or(PoolError::InvalidPath)?;
        if !valid_name(name) {
            return Err(PoolError::InvalidPath);
        }
        let parent = self.lookup(committed, &parents.join("/"))?;
        if self.node(committed, parent)?.kind != NodeKind::Directory {
            return Err(PoolError::NotADirectory);
        }
        if parent == 1 && super::reserved_import_name(name) {
            return Err(PoolError::InvalidPath);
        }
        Ok((parent, (*name).to_owned()))
    }
}

#[derive(Default)]
struct SpillOverlay {
    nodes: Vec<StagedNode>,
    epochs: BTreeMap<u64, (u64, Option<u64>)>,
    deletes: BTreeSet<u64>,
}

fn ram_spill_pinned(pipeline: Option<&PipelineState>, file: u64, idx: u64, version: u64) -> bool {
    pipeline.is_some_and(|state| {
        state.preparing_ram_pins.contains(&(file, idx, version))
            || state.inflight_ram_pins.values().any(|pins| pins.get(&(file, idx)) == Some(&version))
    })
}

pub(super) struct OverlaySnapshot {
    epoch: u64,
    created: BTreeMap<u64, FileEntry>,
    updated: BTreeMap<u64, FileEntry>,
    size_override: BTreeMap<u64, u64>,
    truncate_floor: BTreeMap<u64, u64>,
    deferred_sizes: BTreeSet<u64>,
    deletes: Vec<u64>,
}

impl OverlaySnapshot {
    fn record_node_epochs(&self, nodes: &mut NodeEpochs) {
        for id in self
            .created
            .keys()
            .chain(self.updated.keys())
            .chain(self.size_override.keys())
            .chain(self.truncate_floor.keys())
        {
            if self.deferred_sizes.contains(id) {
                continue;
            }
            let (epoch, truncates) = nodes.entry(*id).or_default();
            *epoch = (*epoch).max(self.epoch);
            *truncates |= self.truncate_floor.contains_key(id);
        }
    }

    fn is_empty(&self) -> bool {
        self.created.is_empty()
            && self.updated.is_empty()
            && self.size_override.is_empty()
            && self.truncate_floor.is_empty()
            && self.deletes.is_empty()
    }
}

struct RamDrainBatch {
    file_id: u64,
    size: u64,
    modified: i64,
    stripes: Stripes,
    ram_versions: Vec<(u64, u64)>, // (idx, ram_ver)
}

struct BatchInput {
    ops: Vec<Operation>,
    stripes: FileStripes,
    staged: epoch::Versions,
    ram: epoch::Versions,
}

#[derive(Default)]
struct Wakeup {
    deadline: Option<Instant>,
    meta_deadline: Option<Instant>,
    meta_max_deadline: Option<Instant>,
    stop: bool,
}

pub(crate) fn initialize(manifest: &mut PoolManifest, roots: &[PathBuf]) -> Result<()> {
    let pool = Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
    let mask = manifest
        .payload_mask_key
        .as_deref()
        .map(crate::PayloadMask::from_hex)
        .transpose()?;
    let genesis = codec::encode_genesis(
        pool,
        Uuid::new_v4(),
        manifest.stripe_size as u32,
        roots.len() as u32,
        mask,
    )?;
    manifest.commit_schema = Some(1);
    manifest.member_ids = Some((0..roots.len() as u32).collect());
    manifest.genesis_sha256 = Some(hex(&codec::digest(&genesis[..genesis.len() - 32])));
    let _meta_lock = index::lock(&manifest.meta_dir)?;
    index::guard_owner(&manifest.meta_dir)?;
    if manifest.meta_dir.join(index::DB_NAME).try_exists()?
        || manifest.meta_dir.join(super::stage::DB_NAME).try_exists()?
    {
        return Err(PoolError::AlreadyExists);
    }
    for root in roots.iter().take(super::log_members(roots.len()).len()) {
        let path = root.join(LOG_NAME);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        file.write_all(&genesis)?;
        file.sync_all()?;
        sync_parent(&path)?;
    }
    for (member_id, root) in roots.iter().enumerate() {
        let mut member = manifest.clone();
        member.member_id = member_id as u32;
        write_manifest(root, &member)?;
        if root.parent().is_some() {
            sync_parent(root)?;
        }
    }
    let (verified, storage, scan, _locks) = load(roots, false)?;
    if &verified != manifest
        || scan
            .replicas
            .iter()
            .any(|r| r.status != super::ReplicaStatus::Clean)
    {
        return Err(invalid("initial completion logs or manifests differ"));
    }
    let conn = index::replay_to_db(
        &manifest.meta_dir.join(index::DB_NAME),
        manifest,
        &scan,
        storage.mask,
    )?;
    if manifest.cache_mode == CacheMode::WriteBack {
        let mut stage = Stage::open(
            &manifest.meta_dir,
            &conn,
            &scan,
            pool,
            manifest.stripe_size,
            storage.mask,
        )?;
        stage.checkpoint_truncate();
    }
    index::checkpoint_truncate(&conn);
    Ok(())
}

type Loaded = (PoolManifest, Storage, Scan, Vec<File>);

fn load(roots: &[PathBuf], read_only: bool) -> Result<Loaded> {
    let (members, _) = load_rebuild_members(roots)?;
    let manifest = members[0].0.clone();
    if PoolFormat::try_from(manifest.format_version)? != PoolFormat::V5 {
        return Err(PoolError::UnsupportedFormat("expected a v5 pool".into()));
    }
    let ids = manifest.member_ids.as_ref().expect("validated manifest");
    if manifest.raid_mode == crate::RaidMode::Raid5 && members.len() + 1 < ids.len() {
        return Err(PoolError::MemberMismatch(
            "more than one v5 member missing".into(),
        ));
    }
    let mut locks = Vec::new();
    let mut paths = BTreeMap::new();
    for (member, root) in members {
        let path = root.join(MANIFEST_NAME);
        let lock = hold_manifest_with_access(&path, read_only || roots.len() != ids.len())?;
        super::maintenance::guard_transition(&root)?;
        if read_manifest(&lock)? != member || !fs::symlink_metadata(root.join("data"))?.is_dir() {
            return Err(PoolError::MemberMismatch(
                "v5 member changed during open".into(),
            ));
        }
        paths.insert(member.member_id, root);
        locks.push(lock);
    }
    let storage = Storage::new(&manifest, paths)?;
    let scan = scan_v5(&manifest, &storage.roots, storage.mask)?;
    Ok((manifest, storage, scan, locks))
}

pub(super) fn rebuild(
    roots: &[PathBuf],
    target: &Path,
    dry_run: bool,
) -> Result<(VerificationReport, Arc<View>, u64)> {
    let (manifest, storage, scan, _locks) = load(roots, true)?;
    let target = absolute_directory_path(target)?;
    let prospective = prospective_canonical_path(&target)?;
    let member_paths: Vec<_> = storage.roots.values().cloned().collect();
    check_meta_dir_overlap(&prospective, &member_paths)?;
    super::maintenance::guard_transition(&prospective)?;
    let pool = Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
    index::guard_owner(&prospective)?;
    let report = storage.report(&scan, true)?;
    if dry_run {
        index::validate_existing(&prospective.join(index::DB_NAME), pool, scan.records())?;
        Stage::check_existing(&prospective, &scan, pool, manifest.stripe_size)?;
        return Ok((report, Arc::new(scan.view), 0));
    }
    fs::create_dir_all(&target)?;
    let dir = resolve_meta_dir(&target, &member_paths)?;
    let _lock = index::lock(&dir)?;
    super::maintenance::guard_transition(&dir)?;
    index::guard_owner(&dir)?;
    Stage::check_existing(&dir, &scan, pool, manifest.stripe_size)?;
    let conn = index::replay_to_db(&dir.join(index::DB_NAME), &manifest, &scan, storage.mask)?;
    index::checkpoint_truncate(&conn);
    drop(conn);
    let db_bytes = fs::metadata(dir.join(index::DB_NAME))?.len();
    Ok((report, Arc::new(scan.view), db_bytes))
}

impl V5Pool {
    pub fn open(roots: &[PathBuf], options: PoolOpenOptions, read_only: bool) -> Result<Arc<Self>> {
        let (mut manifest, mut storage, mut scan, locks) = load(roots, read_only)?;
        let target = options
            .meta_dir_override
            .as_deref()
            .unwrap_or(&manifest.meta_dir);
        let target = absolute_directory_path(target)?;
        let prospective = prospective_canonical_path(&target)?;
        let paths: Vec<_> = storage.roots.values().cloned().collect();
        check_meta_dir_overlap(&prospective, &paths)?;
        let pool = Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
        let cache_mode = options.cache_mode_override.unwrap_or(manifest.cache_mode);
        if let Some(compression) = options.compression_override {
            manifest.compression = compression;
        }
        if let Some(ram) = options.ram_cache_bytes_override {
            manifest.ram_cache_bytes = ram;
        }
        if let Some(staging) = options.max_cache_bytes_override {
            manifest.max_cache_bytes = staging;
        }
        if let Some(enabled) = options.auto_tier_enabled_override {
            manifest.auto_tier.enabled = enabled;
        }
        if let Some(secs) = options.cold_after_secs_override {
            manifest.auto_tier.cold_after_secs = secs;
        }
        manifest.auto_tier.normalize();
        let members = manifest
            .member_ids
            .as_ref()
            .expect("validated manifest")
            .len();
        let writeback_cached = cache_mode == CacheMode::WriteBack
            && (manifest.ram_cache_bytes > 0 || manifest.max_cache_bytes > 0);
        if cache_mode != CacheMode::WriteBack || writeback_cached {
            crate::config::validate_ram_cache(
                members,
                manifest.stripe_size,
                manifest.ram_cache_bytes,
            )?;
        }
        crate::config::validate_stage_cache(
            members,
            manifest.stripe_size,
            manifest.max_cache_bytes,
        )?;
        crate::config::validate_v3(
            manifest.compression,
            manifest.compression_level,
            manifest.reserve_percent,
            &manifest.auto_tier,
        )?;
        let grace = options.destage_grace_ms.map_or_else(
            || Duration::from_secs(manifest.destage_grace_secs),
            Duration::from_millis,
        );
        let cooldown = Duration::from_millis(
            options
                .destage_cooldown_ms_override
                .unwrap_or(manifest.destage_cooldown_ms),
        );
        let mut dir = prospective;
        super::maintenance::guard_transition(&dir)?;
        let mut meta_lock = None;
        let mut stage = None;
        let mut writer = if !read_only && scan.repairable() {
            fs::create_dir_all(&target)?;
            dir = resolve_meta_dir(&target, &paths)?;
            meta_lock = Some(index::lock(&dir)?);
            super::maintenance::guard_transition(&dir)?;
            index::guard_owner(&dir)?;
            index::validate_existing(&dir.join(index::DB_NAME), pool, scan.records())?;
            Stage::check_existing(&dir, &scan, pool, manifest.stripe_size)?;
            if cache_mode == CacheMode::WriteThrough
                && dir.join(super::stage::DB_NAME).try_exists()?
            {
                return Err(PoolError::UnsupportedV5Operation(
                    "opening a v5 WriteBack stage with WriteThrough",
                ));
            }
            if scan
                .replicas
                .iter()
                .any(|r| r.status != super::ReplicaStatus::Clean)
            {
                writer::repair(&scan)?;
                scan = scan_v5(&manifest, &storage.roots, storage.mask)?;
                if !scan.repairable()
                    || scan
                        .replicas
                        .iter()
                        .any(|r| r.status != super::ReplicaStatus::Clean)
                {
                    return Err(invalid("replica repair did not produce identical logs"));
                }
            }
            let connection =
                index::replay_to_db(&dir.join(index::DB_NAME), &manifest, &scan, storage.mask)?;
            connection.pragma_update(None, "wal_autocheckpoint", 0)?;
            if cache_mode == CacheMode::WriteBack {
                stage = Some(Stage::open(
                    &dir,
                    &connection,
                    &scan,
                    pool,
                    manifest.stripe_size,
                    storage.mask,
                )?);
            }
            Some(Writer {
                head: scan.head(),
                index: connection,
                blocked: false,
                unknown: None,
                last_fault: None,
                placement: super::placement::V5Placement::new(
                    options.throughput_placement != Some(false),
                ),
            })
        } else {
            index::guard_owner(&dir)?;
            index::validate_existing(&dir.join(index::DB_NAME), pool, scan.records())?;
            Stage::check_existing(&dir, &scan, pool, manifest.stripe_size)?;
            None
        };
        let mut deletes = Vec::new();
        let mut staged_index = BTreeMap::new();
        if let Some(stage_ref) = &stage {
            deletes = stage_ref.queued_deletes(scan.head().hash)?;
            for &id in &deletes {
                if scan.view.hidden(id) || !scan.view.nodes.contains_key(&id) {
                    return Err(PoolError::StaleOrForked);
                }
            }
            staged_index = stage_ref.load_dirty_index()?;
        }
        let initial_report = storage.report(&scan, false)?;
        let locks = Arc::new(locks);
        let io_timeout = options
            .member_io_timeout_override
            .unwrap_or_else(|| Duration::from_millis(crate::config::DEFAULT_MEMBER_IO_TIMEOUT_MS));
        storage.io = Some(Arc::new(super::member_io::MemberIoRuntime::start(
            &storage.roots,
            Arc::clone(&storage.publication),
            &locks,
            io_timeout,
        )?));
        if let Some(writer) = &mut writer {
            let mut retired = scan.retired;
            retired.packs.extend(storage.unlogged_packs(&scan.view)?);
            writer.reclaim(&storage, retired, io_timeout)?;
        }
        if let Some(io) = storage.io.as_ref() {
            for (&member, root) in &storage.roots {
                let (total, free) = crate::pool::disk_space(root)
                    .map_err(|error| crate::io::member_io_with_context(member as usize, error))?;
                io.seed_space(member, total, free);
            }
        }
        // Compute initial physical bytes once on open so stats() never rescans USB directories.
        let inventory = storage.backing_inventory();
        if let Ok((physical, _)) = &inventory {
            storage.publication.init_physical_bytes(*physical);
        }
        let pipeline = if writeback_cached {
            if let Some(writer) = &writer {
                let (_, cursors) = inventory?;
                Some(EpochCommitCoordinator {
                    state: Mutex::new(PipelineState {
                        planned_view: Arc::new(scan.view.clone()),
                        reserved_cursors: cursors,
                        placement: writer.placement.clone(),
                        head: writer.head,
                        open_epoch: None,
                        next_id: 0,
                        inflight_epochs: 0,
                        inflight_bytes: 0,
                        inflight_log_bytes: 0,
                        inflight_files: BTreeMap::new(),
                        inflight_ram_pins: BTreeMap::new(),
                        preparing_ram_pins: BTreeSet::new(),
                        inflight_stage_pins: BTreeMap::new(),
                        raw_streaks: BTreeMap::new(),
                        warmup_committed_bytes: 0,
                        faulted: false,
                        stopping: false,
                        failure: None,
                    }),
                    changed: Condvar::new(),
                    sender: Mutex::new(None),
                })
            } else {
                None
            }
        } else {
            None
        };
        let logical_bytes = compute_logical_bytes(&scan.view);
        let staged_bytes = staged_index.values().flat_map(|rows| rows.iter())
            .map(|(&idx, row)| stage::valid_len(storage.stripe, idx, row.logical_end) as u64).sum();
        let staged_count: u64 = staged_index.values().map(|m| m.len() as u64).sum();
        let has_writer = writer.is_some();
        let has_stage = stage.is_some();
        let mut overlay = Overlay {
            next_node_id: scan.view.max_node,
            deletes: deletes.clone(),
            deleted_set: deletes.iter().copied().collect(),
            ..Overlay::default()
        };
        let mut staged_local_nodes = BTreeSet::new();
        if let Some(stage) = &stage {
            let epoch = stage.max_node_epoch()?;
            overlay.epoch = epoch;
            for StagedNode {
                entry,
                truncate_floor,
            } in stage.load_staged_nodes()?
            {
                let id = entry.id;
                if overlay.deleted_set.contains(&id) {
                    continue;
                }
                overlay.next_node_id = overlay.next_node_id.max(id);
                let committed = scan.view.nodes.get(&id);
                if entry.size != committed.map_or(0, |node| node.size) {
                    overlay.size_override.insert(id, (epoch, entry.size));
                }
                if let Some(floor) = truncate_floor {
                    overlay.truncate_floor.insert(id, (epoch, floor));
                }
                if committed.is_some() {
                    overlay.updated.insert(id, (epoch, entry));
                } else {
                    staged_local_nodes.insert(id);
                    overlay.created.insert(id, (epoch, entry));
                }
            }
        }
        overlay.rebuild_child_deltas(&scan.view);
        let mut hot_files = BTreeMap::new();
        if manifest.auto_tier.enabled
            && cache_mode == CacheMode::WriteBack
            && manifest.max_cache_bytes > 0
        {
            for (&file_id, stripes) in &staged_index {
                if overlay.deleted_set.contains(&file_id) {
                    continue;
                }
                if let Ok(node) = overlay.node(&scan.view, file_id) {
                    if node.kind == NodeKind::File && manifest.auto_tier.matches(&node.name) {
                        let mut size = node.size;
                        let mut last_write = node.modified_ns;
                        for meta in stripes.values() {
                            size = size.max(meta.logical_end);
                            last_write = last_write.max(meta.modified);
                        }
                        if size <= manifest.auto_tier.max_hot_file_bytes {
                            hot_files.insert(
                                file_id,
                                HotFileInfo {
                                    tier: FileTier::HotRule,
                                    last_write_ns: last_write,
                                    size,
                                },
                            );
                        }
                    }
                }
            }
        }
        let initial_hot_count = hot_files.len() as u64;
        let initial_hot_bytes: u64 = hot_files.values().map(|h| h.size).sum();

        let engine = Arc::new(Self {
            manifest,
            storage: Arc::new(storage),
            #[cfg(test)]
            rmw_test_barrier: Mutex::new(None),
            committed: RwLock::new(scan.view),
            publisher: Mutex::new(Publisher { writer }),
            shutdown_lock: Mutex::new(()),
            planning: Mutex::new(()),
            epoch_prepare_timings: (pipeline.is_some()
                && std::env::var_os("WINUSBPOOL_TRACE_EPOCH_TIMING").as_deref()
                    == Some(std::ffi::OsStr::new("1")))
            .then(Mutex::default),
            pipeline,
            commit_worker: Mutex::new(None),
            stage_db: Mutex::new(stage),
            stage_spill: Mutex::new(()),
            spill_wakeup: Arc::default(),
            spill_worker: Mutex::new(None),
            preparing_epoch: Default::default(),
            publishing_metadata: Default::default(),
            mutable: Arc::new(Mutex::new(Mutable {
                opened: BTreeMap::new(),
                imports: BTreeMap::new(),
                ram: BTreeMap::new(),
                staged: staged_index,
                staged_local_nodes,
                dir_cache_generation: None,
                dir_cache: BTreeMap::new(),
                overlay,
                raw_streaks: BTreeMap::new(),
                hot_files,
                random_writes: BTreeMap::new(),
                last_write_end: HashMap::new(),
                ram_ver: 0,
                publishing_ram_files: BTreeSet::new(),
                dirty_bounds: BTreeMap::new(),
                has_stage,
                has_writer,
                blocked: false,
                unknown: None,
                last_fault: None,
                closed: false,
            })),
            initial_report,
            meta_dir: dir,
            cache_mode,
            writeback_cached,
            backing_readers: Arc::default(),
            reclaimer: Reclaimer::default(),
            suspect: Mutex::new(BTreeSet::new()),
            locks: Mutex::new(Some(locks)),
            meta_lock: Mutex::new(meta_lock),
            wakeup: Arc::default(),
            worker: Mutex::new(None),
            grace,
            cooldown,
            io_timeout,
            client_bytes_read: AtomicU64::new(0),
            client_bytes_written: AtomicU64::new(0),
            logical_usb_bytes: AtomicU64::new(logical_bytes),
            destage_committed_bytes: AtomicU64::new(0),
            ram_dirty_stripes: AtomicU64::new(0),
            ram_dirty_bytes: AtomicU64::new(0),
            stage_dirty_bytes: AtomicU64::new(staged_bytes),
            unique_local_bytes: AtomicU64::new(staged_bytes),
            stage_dirty_stripes: AtomicU64::new(staged_count),
            unique_local_stripes: AtomicU64::new(staged_count),
            hot_files_count: AtomicU64::new(initial_hot_count),
            hot_tier_bytes: AtomicU64::new(initial_hot_bytes),
            background_error: Mutex::new(None),
        });
        {
            let mut state = engine.lock_mutable();
            let files: Vec<_> = state.staged.keys().copied().collect();
            for file in files {
                state.refresh_dirty_bounds(file);
            }
        }
        if has_writer {
            let mutable = Arc::clone(&engine.mutable);
            engine.reclaimer.start(
                Arc::clone(&engine.storage),
                Arc::clone(&engine.backing_readers),
                &engine.meta_dir,
                has_stage,
                move |fault| {
                    let mut state = mutable.lock().unwrap_or_else(|e| e.into_inner());
                    state.blocked = true;
                    state.last_fault.get_or_insert(fault);
                },
            )?;
        }
        if cache_mode == CacheMode::WriteBack && !writeback_cached && has_writer {
            // Commit any recovered local state before using committed-only mutations.
            engine.drain_all()?;
        } else if !deletes.is_empty() {
            // Replay acknowledged local deletes even if batching is now disabled.
            let mut pub_guard = engine.lock_publisher();
            engine.flush_overlay_with_publisher(&mut pub_guard, false)?;
            drop(pub_guard);
            engine.reclaimer.drain()?;
        }
        engine.cleanup_imports()?;
        if has_writer {
            engine.start_worker()?;
        }
        if engine.is_writeback_cached() && !engine.is_read_only() {
            engine.start_committer()?;
            if has_stage && engine.manifest.max_cache_bytes > 0 {
                engine.start_spill_worker()?;
            }
            if engine.pending_stripes()? != 0 {
                engine.schedule(grace);
            }
            engine.schedule_meta();
        }
        Ok(engine)
    }

    pub fn manifest(&self) -> &PoolManifest {
        &self.manifest
    }
    pub fn meta_dir(&self) -> &Path {
        &self.meta_dir
    }
    pub fn cache_mode(&self) -> CacheMode {
        self.cache_mode
    }
    pub fn member_roots(&self) -> &BTreeMap<u32, PathBuf> {
        &self.storage.roots
    }
    pub fn missing_members(&self) -> &[u32] {
        &self.initial_report.missing_members
    }

    pub fn is_degraded(&self) -> bool {
        self.initial_report.uncertain_tail
    }
    pub fn publication_metrics(&self) -> super::PublicationMetrics {
        self.storage.publication.snapshot()
    }

    pub fn set_hub_write_limits(
        &self,
        member_hubs: BTreeMap<u32, u32>,
        limits: BTreeMap<u32, usize>,
    ) {
        if let Some(io) = &self.storage.io {
            io.set_hub_write_limits(super::member_io::HubWriteLimits {
                member_hubs,
                limits,
            });
        }
    }

    pub fn set_member_hub_groups(&self, groups: BTreeMap<u32, u32>) {
        *self.storage.hub_groups.lock().unwrap() = groups;
    }

    pub(crate) fn usable_member_space(
        &self,
    ) -> Result<BTreeMap<u32, super::placement::MemberSpace>> {
        self.storage
            .member_space(self.manifest.reserve_percent, false)
    }

    pub(crate) fn usable_member_space_cached(
        &self,
    ) -> Result<BTreeMap<u32, super::placement::MemberSpace>> {
        self.storage
            .cached_member_space(self.manifest.reserve_percent)
    }

    pub(super) fn lock_publisher(&self) -> PublisherGuard<'_> {
        if self.pipeline.is_none() && !self.is_writeback_cached() {
            return PublisherGuard {
                publisher: self.publisher.lock().unwrap_or_else(|e| e.into_inner()),
                _planning: None,
            };
        }
        loop {
            let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(pipeline) = &self.pipeline {
                let mut state = pipeline.state.lock().unwrap();
                if state.inflight_epochs != 0 {
                    if !state.faulted {
                        state = self.close_open_epoch(planning, state, true);
                    } else {
                        drop(planning);
                    }
                    if state.inflight_epochs != 0 {
                        drop(pipeline.changed.wait(state).unwrap());
                    }
                    continue;
                }
            }
            if let Ok(publisher) = self.publisher.try_lock() {
                return PublisherGuard { publisher, _planning: Some(planning) };
            }
            drop(planning);
            drop(self.publisher.lock().unwrap_or_else(|e| e.into_inner()));
        }
    }

    pub(super) fn lock_mutable(&self) -> MutexGuard<'_, Mutable> {
        self.mutable
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn is_writeback_cached(&self) -> bool {
        self.writeback_cached
    }

    fn spill_watermark(&self) -> u64 {
        (u128::from(self.manifest.ram_cache_bytes) * 70 / 100) as u64
    }

    fn auto_tier_active(&self) -> bool {
        self.manifest.auto_tier.enabled
            && self.is_writeback_cached()
            && self.manifest.max_cache_bytes > 0
    }

    pub fn is_faulted(&self) -> bool {
        self.lock_mutable().blocked
    }

    pub fn last_fault(&self) -> Option<PoolFaultInfo> {
        self.lock_mutable().last_fault.clone()
    }

    pub fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        self.storage.publication.flight.snapshot()
    }

    pub(crate) fn set_io_flight_member_labels(&self, labels: BTreeMap<u32, String>) {
        self.storage.publication.flight.set_member_labels(labels);
    }

    pub fn is_read_only(&self) -> bool {
        let state = self.lock_mutable();
        state.closed || !state.has_writer || state.blocked
    }

    fn sync_writer_flags(&self, pub_guard: &Publisher) {
        let mut state = self.lock_mutable();
        state.has_writer = pub_guard.writer.is_some();
        state.blocked |= pub_guard.writer.as_ref().is_some_and(|w| w.blocked);
        state.unknown = pub_guard.writer.as_ref().and_then(|w| w.unknown);
        if state.last_fault.is_none() {
            state.last_fault = pub_guard.writer.as_ref().and_then(|w| w.last_fault.clone());
        }
    }

    fn refresh_counters(&self, state: &Mutable) {
        let ram_count: u64 = state.ram.values().map(|m| m.len() as u64).sum();
        let stage_count: u64 = state.staged.values().map(|m| m.len() as u64).sum();
        let mut overlap = 0;
        let mut overlap_bytes = 0;
        let mut ram_bytes = 0;
        let stage_bytes = state.staged.values().flat_map(|rows| rows.iter())
            .map(|(&idx, meta)| stage::valid_len(self.storage.stripe, idx, meta.logical_end) as u64)
            .sum::<u64>();
        for (&file, ram_stripes) in &state.ram {
            for (&idx, row) in ram_stripes {
                ram_bytes += row.data.len() as u64;
                if let Some(meta) = state.staged.get(&file).and_then(|rows| rows.get(&idx)) {
                    overlap += 1;
                    overlap_bytes += row.data.len().min(
                        stage::valid_len(self.storage.stripe, idx, meta.logical_end)
                    ) as u64;
                }
            }
        }
        let unique = ram_count + stage_count - overlap;
        self.ram_dirty_bytes.store(ram_bytes, Relaxed);
        self.stage_dirty_bytes.store(stage_bytes, Relaxed);
        self.unique_local_bytes.store(ram_bytes + stage_bytes - overlap_bytes, Relaxed);
        self.ram_dirty_stripes.store(ram_count, Relaxed);
        self.stage_dirty_stripes.store(stage_count, Relaxed);
        self.unique_local_stripes.store(unique, Relaxed);
        self.hot_files_count
            .store(state.hot_files.len() as u64, Relaxed);
        self.hot_tier_bytes
            .store(state.hot_files.values().map(|h| h.size).sum(), Relaxed);
    }

    fn maintain_tiers(&self) -> Option<Duration> {
        if !self.auto_tier_active() {
            return None;
        }
        let mut state = self.lock_mutable();
        if state.hot_files.is_empty() {
            return None;
        }
        let now = now_ns();
        let cold_ns =
            (self.manifest.auto_tier.cold_after_secs as i128).saturating_mul(1_000_000_000);
        let max_file = self.manifest.auto_tier.max_hot_file_bytes;
        let max_tier = self.manifest.auto_tier.max_hot_tier_bytes;

        let expired: Vec<u64> = state
            .hot_files
            .iter()
            .filter_map(|(&id, info)| {
                let age = (now as i128).saturating_sub(info.last_write_ns as i128);
                if info.size > max_file || age >= cold_ns {
                    Some(id)
                } else {
                    None
                }
            })
            .collect();
        let hot_before = state.hot_files.len();
        for id in expired {
            state.hot_files.remove(&id);
        }

        if state.hot_files.len() != hot_before {
            state.dir_cache.clear();
        }
        let mut total_bytes: u64 = state.hot_files.values().map(|h| h.size).sum();
        if total_bytes > max_tier {
            let mut lru: Vec<(i64, u64, u64)> = state
                .hot_files
                .iter()
                .map(|(&id, info)| (info.last_write_ns, id, info.size))
                .collect();
            lru.sort_unstable();
            for (_, id, size) in lru {
                if total_bytes <= max_tier {
                    break;
                }
                state.hot_files.remove(&id);
                state.dir_cache.clear();
                total_bytes = total_bytes.saturating_sub(size);
            }
        }

        let mut next_wake: Option<Duration> = None;
        for (&id, info) in &state.hot_files {
            if state.ram.contains_key(&id) || state.staged.contains_key(&id) {
                let age = (now as i128).saturating_sub(info.last_write_ns as i128);
                let rem_ns = (cold_ns - age).max(1_000_000) as u64;
                let wait = Duration::from_nanos(rem_ns);
                next_wake = Some(next_wake.map_or(wait, |prev| prev.min(wait)));
            }
        }
        self.hot_files_count.store(state.hot_files.len() as u64, Relaxed);
        self.hot_tier_bytes.store(total_bytes, Relaxed);
        next_wake
    }

    fn has_cold_dirty_stripes(&self) -> bool {
        let state = self.lock_mutable();
        if state.ram.is_empty() && state.staged.is_empty() {
            return false;
        }
        state
            .ram
            .keys()
            .chain(state.staged.keys())
            .any(|id| !state.hot_files.contains_key(id))
    }

    pub fn report(&self, verify_data: bool) -> Result<VerificationReport> {
        let _pub = self.lock_publisher();
        let scan = scan_v5(&self.manifest, &self.storage.roots, self.storage.mask)?;
        let report = self.storage.report(&scan, verify_data)?;
        if verify_data {
            self.suspect
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(&report.unprotected_groups);
        }
        Ok(report)
    }

    pub fn transaction_seq(&self, tx: Uuid) -> Result<Option<u64>> {
        let state = self.lock_mutable();
        if state.unknown == Some(tx) {
            return Err(PoolError::OutcomeUnknown {
                tx_id: tx,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        drop(state);
        let _pub = self.lock_publisher();
        let scan = scan_v5(&self.manifest, &self.storage.roots, self.storage.mask)?;
        Ok(scan
            .records()
            .iter()
            .find(|record| record.tx_id == tx)
            .map(|record| record.seq))
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        self.stat_visible(&state, &committed, id)
    }

    pub(crate) fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        let node = state.overlay.node(&committed, id)?;
        let attributes = if node.kind == NodeKind::File {
            state
                .overlay
                .updated
                .get(&id)
                .map_or(node.attributes, |(_, updated)| updated.attributes)
        } else {
            node.attributes
        };
        Ok((node.kind, attributes))
    }

    pub(crate) fn stat_child(&self, parent_id: u64, name: &str) -> Result<FileEntry> {
        if !valid_name_for_load(name) {
            return Err(PoolError::InvalidPath);
        }
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        if state.overlay.hidden(&committed, parent_id) {
            return Err(PoolError::NotFound);
        }
        if state.overlay.node(&committed, parent_id)?.kind != NodeKind::Directory {
            return Err(PoolError::NotADirectory);
        }
        if parent_id == 1 && super::reserved_import_name(name) {
            return Err(PoolError::NotFound);
        }
        let id = state
            .overlay
            .lookup_child(&committed, parent_id, name)
            .ok_or(PoolError::NotFound)?;
        self.stat_visible(&state, &committed, id)
    }

    pub fn stat_id(&self, id: u64) -> Result<FileEntry> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        if state.overlay.hidden(&committed, id) {
            return Err(PoolError::NotFound);
        }
        self.stat_visible(&state, &committed, id)
    }

    pub fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        let entry = self.stat_visible(&state, &committed, id)?;
        if entry.kind == NodeKind::File {
            *state.opened.entry(entry.id).or_default() += 1;
        }
        Ok(entry)
    }

    fn stat_visible(&self, state: &Mutable, committed: &View, id: u64) -> Result<FileEntry> {
        Ok(self.snapshot_entry(state, committed, id)?())
    }

    fn visible_file_size(state: &Mutable, committed: &View, node: &FileEntry, dirty_end: u64) -> u64 {
        state
            .overlay
            .size_override
            .get(&node.id)
            .map(|&(_, size)| size)
            .or_else(|| committed.nodes.get(&node.id).map(|entry| entry.size))
            .unwrap_or(node.size)
            .max(dirty_end)
    }

    fn snapshot_entry(
        &self,
        state: &Mutable,
        committed: &View,
        id: u64,
    ) -> Result<impl FnOnce() -> FileEntry + use<>> {
        let mut node = state.overlay.node(committed, id)?.clone();
        let dirty = state.dirty_bounds.get(&id).copied();
        if node.kind == NodeKind::File {
            let dirty_end = dirty.map_or(0, |(end, _)| end);
            node.size = Self::visible_file_size(state, committed, &node, dirty_end);
        }
        let updated = state.overlay.updated.get(&id).map(|(_, entry)| {
            (
                entry.modified_ns,
                entry.accessed_ns,
                entry.created_ns,
                entry.attributes,
            )
        });
        let tier = state.hot_files.get(&id).map(|hot| hot.tier);
        Ok(move || {
            if node.kind == NodeKind::File {
                if let Some((_, modified)) = dirty {
                    node.modified_ns = node.modified_ns.max(modified);
                }
                if let Some((modified, accessed, created, attributes)) = updated {
                    node.modified_ns = modified;
                    node.accessed_ns = accessed;
                    node.created_ns = created;
                    node.attributes = attributes;
                }
                node.last_write_ns = node.modified_ns;
                node.tier = tier.unwrap_or(node.tier);
            }
            node
        })
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<FileEntry>> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        self.list_dir_locked(state, committed, id)
    }

    pub fn list_dir_by_id(&self, id: u64) -> Result<Vec<FileEntry>> {
        self.list_dir_shared_by_id(id).map(|entries| entries.to_vec())
    }

    pub fn list_dir_shared_by_id(&self, id: u64) -> Result<Arc<[FileEntry]>> {
        let publisher = self.publisher.try_lock().ok();
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let seq = publisher.as_ref().and_then(|guard| guard.writer.as_ref())
            .map(|writer| writer.head.seq)
            .or_else(|| (!state.has_writer && publisher.is_some()).then_some(0));
        let Some(seq) = seq else {
            return self.list_dir_locked(state, committed, id).map(Arc::from);
        };
        let generation = (seq, state.overlay.epoch, state.ram_ver);
        if state.dir_cache_generation != Some(generation) {
            state.dir_cache_generation = Some(generation);
            state.dir_cache.clear();
        }
        if let Some(entries) = state.dir_cache.get(&id) {
            return Ok(entries.clone());
        }
        let snapshots = self.snapshot_dir(&state, &committed, id)?;
        let entries = Arc::from(Self::sort_dir(snapshots));
        if state.dir_cache.len() >= 128 {
            state.dir_cache.clear();
        }
        state.dir_cache.insert(id, Arc::clone(&entries));
        Ok(entries)
    }

    fn list_dir_locked(
        &self,
        state: MutexGuard<'_, Mutable>,
        committed: std::sync::RwLockReadGuard<'_, View>,
        id: u64,
    ) -> Result<Vec<FileEntry>> {
        let snapshots = self.snapshot_dir(&state, &committed, id)?;
        drop(committed);
        drop(state);
        Ok(Self::sort_dir(snapshots))
    }

    fn snapshot_dir(
        &self,
        state: &Mutable,
        committed: &View,
        id: u64,
    ) -> Result<Vec<impl FnOnce() -> FileEntry + use<>>> {
        if state.overlay.hidden(committed, id) {
            return Err(PoolError::NotFound);
        }
        if state.overlay.node(committed, id)?.kind != NodeKind::Directory {
            return Err(PoolError::NotADirectory);
        }
        let mut snapshots = Vec::new();
        for (key, child_id) in committed.children_of(id) {
            if !state
                .overlay
                .removed_children
                .contains(&(id, key.to_owned()))
                && !state.overlay.hidden(committed, child_id)
            {
                snapshots.push(self.snapshot_entry(state, committed, child_id)?);
            }
        }
        for ((parent, _), &child_id) in state
            .overlay
            .added_children
            .range((id, String::new())..)
            .take_while(|((p, _), _)| *p == id)
        {
            debug_assert_eq!(*parent, id);
            if !state.overlay.hidden(committed, child_id) {
                snapshots.push(self.snapshot_entry(state, committed, child_id)?);
            }
        }
        Ok(snapshots)
    }

    fn sort_dir(snapshots: Vec<impl FnOnce() -> FileEntry>) -> Vec<FileEntry> {
        let mut nodes: Vec<_> = snapshots.into_iter().map(|snapshot| snapshot()).collect();
        nodes.sort_by_cached_key(|node| (name_key(&node.name), node.id));
        nodes.dedup_by_key(|node| node.id);
        nodes
    }

    pub fn note_file_opened(&self, id: u64) {
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        if state.overlay.node(&committed, id).is_ok() {
            *state.opened.entry(id).or_default() += 1;
        }
    }

    pub fn note_file_closed(&self, id: u64) {
        let mut state = self.lock_mutable();
        if let Some(count) = state.opened.get_mut(&id) {
            *count -= 1;
            if *count == 0 {
                state.opened.remove(&id);
            } else {
                return;
            }
        }
        state.last_write_end.remove(&id);
    }

    /// Fast direct single-member read with full frame_hash + CRC + plain_hash verification.
    /// Falls back to full RAID5 group parity reconstruction ONLY when direct read fails.
    fn groups_for_stripe<'a>(&self, view: &'a View, file: u64, idx: u64) -> impl Iterator<Item = u64> + 'a {
        let width = self.storage.stripe as u64;
        view.extents_in(file, idx * width, (idx + 1) * width)
            .map(|(_, extent)| view.block_slots[&extent.block_id].0)
    }

    fn read_committed_stripe(&self, id: u64, idx: u64, writing: bool) -> Result<Arc<Vec<u8>>> {
        let start = idx * self.storage.stripe as u64;
        let mut plain = vec![0; self.storage.stripe];
        self.read_committed_span(id, start, &mut plain, writing)?;
        Ok(Arc::new(plain))
    }

    fn read_committed_span(&self, id: u64, start: u64, buf: &mut [u8], writing: bool) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        loop {
            let _reader = self.backing_readers.read().unwrap_or_else(|e| e.into_inner());
            let extents: Vec<_> = {
                let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
                view.extents_in(id, start, start + buf.len() as u64).map(|(offset, extent)| {
                    let (group, block) = view.block(extent.block_id).expect("validated extent");
                    (offset, extent, group.group_id, block.clone())
                }).collect()
            };
            let mut retry = false;
            buf.fill(0);
            for (offset, extent, group_id, block) in extents {
                if writing && self.suspect.lock().unwrap_or_else(|e| e.into_inner()).contains(&group_id) {
                    return Err(invalid("write touches an unprotected GROUP"));
                }
                let direct = if writing {
                    self.storage.read_block(&block).map(Arc::new)
                } else {
                    self.storage.read_plaintext_cached(&block)
                };
                let plain = match direct {
                    Ok(plain) => plain,
                    Err(_) => {
                        let group = self.committed.read().unwrap_or_else(|e| e.into_inner())
                            .groups.get(&group_id).cloned();
                        let Some(group) = group else {
                            retry = true;
                            break;
                        };
                        let check = self.storage.check_group(&group, Some(block.block_id));
                        if check.unprotected {
                            self.suspect.lock().unwrap_or_else(|e| e.into_inner()).insert(group_id);
                            if writing {
                                return Err(invalid("write touches an unprotected GROUP"));
                            }
                        }
                        let plain = Arc::new(check.target.ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData,
                                format!("committed block {} is unreadable", block.block_id))
                        })?);
                        self.storage.cache_block(block.block_id, Arc::clone(&plain));
                        plain
                    }
                };
                let from = offset.max(start);
                let to = extent.end.min(start + buf.len() as u64);
                let in_block = extent.offset_in_block as usize + (from - offset) as usize;
                let len = (to - from) as usize;
                buf[(from - start) as usize..(to - start) as usize]
                    .copy_from_slice(&plain[in_block..in_block + len]);
            }
            if !retry {
                return Ok(());
            }
        }
    }

    pub(super) fn read_committed(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let node = self.committed.read().unwrap_or_else(|e| e.into_inner()).node(id)?.clone();
        if node.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        let len = node.size.saturating_sub(offset).min(buf.len() as u64) as usize;
        self.read_committed_span(id, offset, &mut buf[..len], false)?;
        Ok(len)
    }

    pub fn read_at(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let (node, truncate_floor) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            let node = self.stat_visible(&state, &committed, id)?;
            let floor = state.overlay.truncate_floor.get(&id).map(|&(_, f)| f);
            (node, floor)
        };
        if node.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        let len = node.size.saturating_sub(offset).min(buf.len() as u64) as usize;
        let stripe = self.storage.stripe as u64;
        let mut done = 0;
        while done < len {
            let position = offset + done as u64;
            let idx = position / stripe;
            let within = (position % stripe) as usize;
            let count = (self.storage.stripe - within).min(len - done);

            let (ram_hit, in_stage) = if self.cache_mode == CacheMode::WriteBack {
                let state = self.lock_mutable();
                if let Some(buffered) = state.ram.get(&id).and_then(|s| s.get(&idx)) {
                    copy_padded(&buffered.data, within, &mut buf[done..done + count]);
                    (true, false)
                } else {
                    (
                        false,
                        state.staged.get(&id).is_some_and(|s| s.contains_key(&idx)),
                    )
                }
            } else {
                (false, false)
            };

            if !ram_hit {
                let staged_bytes = if in_stage {
                    let guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
                    guard
                        .as_ref()
                        .map(|stage| stage.stripe(id, idx))
                        .transpose()?
                        .flatten()
                } else {
                    None
                };
                if let Some(data) = staged_bytes {
                    copy_padded(&data, within, &mut buf[done..done + count]);
                } else if truncate_floor.is_some_and(|floor| idx * stripe >= floor) {
                    buf[done..done + count].fill(0);
                } else {
                    let kept = truncate_floor.map_or(count, |floor| {
                        floor.saturating_sub(position).min(count as u64) as usize
                    });
                    self.read_committed_span(id, position, &mut buf[done..done + kept], false)?;
                    buf[done + kept..done + count].fill(0);
                }
            }
            done += count;
        }
        self.client_bytes_read.fetch_add(done as u64, Relaxed);
        Ok(done)
    }

    pub fn create(
        &self,
        path: &str,
        kind: NodeKind,
        attributes: u32,
        opened: bool,
    ) -> Result<FileEntry> {
        if self.is_writeback_cached() {
            let mut state = self.lock_mutable();
            state.require_writer()?;
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let (parent, name) = state.overlay.target(&committed, path)?;
            state.guard_target(parent, &name)?;
            if state
                .overlay
                .lookup_child(&committed, parent, &name)
                .is_some()
            {
                return Err(PoolError::AlreadyExists);
            }
            let next_id = codec::end(state.overlay.next_node_id.max(committed.max_node), 1)?;
            state.overlay.next_node_id = next_id;
            let now = now_ns();
            let attrs = if kind == NodeKind::Directory {
                attributes | 0x10
            } else {
                attributes & !0x10
            };
            let tier = if self.auto_tier_active()
                && kind == NodeKind::File
                && self.manifest.auto_tier.matches(&name)
            {
                FileTier::HotRule
            } else {
                FileTier::Normal
            };
            let mut node = FileEntry {
                id: next_id,
                parent_id: parent,
                name: name.clone(),
                kind,
                size: 0,
                created_ns: now,
                modified_ns: now,
                accessed_ns: now,
                attributes: attrs,
                tier: FileTier::Normal,
                last_write_ns: now,
                random_writes: 0,
                incompressible: false,
            };
            let epoch = state.overlay.next_epoch();
            state.overlay.created.insert(node.id, (epoch, node.clone()));
            state.overlay.show_child(parent, name_key(&name), node.id);
            if tier == FileTier::HotRule {
                node.tier = FileTier::HotRule;
                state.hot_files.insert(
                    node.id,
                    HotFileInfo {
                        tier: FileTier::HotRule,
                        last_write_ns: now,
                        size: 0,
                    },
                );
                self.hot_files_count.fetch_add(1, Relaxed);
            }
            if opened {
                *state.opened.entry(node.id).or_default() += 1;
            }
            drop(committed);
            drop(state);
            self.schedule_meta();
            return Ok(node);
        }

        // Without WriteBack caching, publish synchronously to USB.
        let mut pub_guard = self.lock_publisher();
        let node = {
            let state = self.lock_mutable();
            state.require_writer()?;
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let (parent, name) = target(&committed, path)?;
            state.guard_target(parent, &name)?;
            if committed.child(parent, &name).is_some() {
                return Err(PoolError::AlreadyExists);
            }
            new_node(&committed, parent, name, kind, attributes)?
        };
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Node(node.clone())],
            FileStripes::new(),
        )?;
        if opened {
            let mut state = self.lock_mutable();
            *state.opened.entry(node.id).or_default() += 1;
        }
        Ok(node)
    }

    pub fn write_at(&self, id: u64, offset: u64, data: &[u8]) -> Result<FileEntry> {
        self.write_at_info(id, offset, data, false, false)
            .map(|(_, node)| node)
    }

    pub fn write_at_info(
        &self,
        id: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained: bool,
    ) -> Result<(usize, FileEntry)> {
        let (offset, count, entry) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            state.guard_node(&committed, id)?;
            state.require_writer()?;
            let entry = self.stat_visible(&state, &committed, id)?;
            if entry.kind != NodeKind::File {
                return Err(PoolError::IsADirectory);
            }
            let offset = if write_to_eof { entry.size } else { offset };
            let count = if constrained {
                entry.size.saturating_sub(offset).min(data.len() as u64) as usize
            } else {
                data.len()
            };
            (offset, count, entry)
        };
        let node = if count == 0 {
            codec::end(offset, 0)?;
            entry
        } else if self.is_writeback_cached() {
            self.write_writeback(id, offset, &data[..count])?
        } else {
            let mut pub_guard = self.lock_publisher();
            self.write_immediate(&mut pub_guard, id, offset, &data[..count], false)?
        };
        self.client_bytes_written.fetch_add(count as u64, Relaxed);
        Ok((count, node))
    }

    fn load_non_ram_stripe(
        &self,
        id: u64,
        idx: u64,
        in_stage: bool,
        truncate_floor: Option<u64>,
    ) -> Result<Vec<u8>> {
        if in_stage {
            let guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(bytes) = guard
                .as_ref()
                .map(|stage| stage.stripe(id, idx))
                .transpose()?
                .flatten()
            {
                return Ok(bytes);
            }
        }
        let stripe = self.storage.stripe as u64;
        if truncate_floor.is_some_and(|floor| idx * stripe >= floor) {
            return Ok(vec![0; self.storage.stripe]);
        }
        let mut plain = Arc::unwrap_or_clone(self.read_committed_stripe(id, idx, true)?);
        if let Some(floor) = truncate_floor {
            let start_byte = idx * stripe;
            if floor > start_byte && floor < start_byte + stripe {
                plain[(floor - start_byte) as usize..].fill(0);
            }
        }
        Ok(plain)
    }

    fn write_writeback(&self, id: u64, offset: u64, data: &[u8]) -> Result<FileEntry> {
        self.write_writeback_range(id, offset, data, false)
    }

    fn write_writeback_range(
        &self,
        id: u64,
        offset: u64,
        data: &[u8],
        keep_size: bool,
    ) -> Result<FileEntry> {
        codec::end(offset, data.len() as u64)?;
        let stripe = self.storage.stripe;
        let ram_only = self.manifest.max_cache_bytes == 0;
        let ram_limit = self.manifest.ram_cache_bytes;
        let batch_limit = if ram_only {
            (writer::BATCH_BYTES as u64).min(ram_limit) as usize
        } else {
            writer::BATCH_BYTES
        };
        let batch = (batch_limit / stripe).max(1) * stripe;
        let ram_would_overflow = |new_ram| {
            new_ram != 0
                && self.ram_dirty_bytes.load(Relaxed) + new_ram > ram_limit
        };
        let local_limit = self
            .manifest
            .max_cache_bytes
            .saturating_add(self.manifest.ram_cache_bytes);
        let mut written = 0;
        let mut result = None;
        let mut spill_attempted = false;
        let mut local_exhausted = false;
        while written < data.len() {
            let start = offset + written as u64;
            let within_batch = (start % stripe as u64) as usize;
            let mut state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.require_writer()?;
            state.guard_node(&committed, id)?;
            let visible = self.stat_visible(&state, &committed, id)?;
            let last = (data.len() - written).min(batch - within_batch);
            let last = if keep_size {
                (visible.size.saturating_sub(start).min(last as u64)) as usize
            } else {
                last
            };
            if last == 0 {
                break;
            }
            let write_end = start + last as u64;
            let indices = start / stripe as u64..=(write_end - 1) / stripe as u64;
            let mut patches = Vec::new();
            for idx in indices {
                let position = idx * stripe as u64;
                let from = start.max(position);
                let to = write_end.min(position + stripe as u64);
                let bytes =
                    &data[written + (from - start) as usize..written + (to - start) as usize];
                let within = (from - position) as usize;
                let source = Self::write_rmw_source(&state, &committed, id, idx, position);
                let full = bytes.len() == stripe;
                if full && {
                    let suspect = self.suspect.lock().unwrap_or_else(|e| e.into_inner());
                    self.groups_for_stripe(&committed, id, idx).any(|gid| suspect.contains(&gid))
                }
                {
                    return Err(invalid("write touches an unprotected GROUP"));
                }
                patches.push((
                    idx,
                    within,
                    bytes,
                    full,
                    if full { None } else { source },
                ));
            }

            let growth = |state: &Mutable, size: u64| {
                let mut ram_bytes = 0;
                let mut local_bytes = 0;
                let mut ram_slots = 0;
                let mut unique_slots = 0;
                for &(idx, _, _, _, _) in &patches {
                    let ram = state.ram.get(&id).and_then(|map| map.get(&idx));
                    let staged = state.staged.get(&id).and_then(|map| map.get(&idx));
                    let old_ram = ram.map_or(0, |slot| slot.data.len());
                    let old_stage = staged.map_or(0, |slot| stage::valid_len(stripe, idx, slot.logical_end));
                    let len = stage::valid_len(stripe, idx, size);
                    ram_bytes += len.saturating_sub(old_ram) as u64;
                    local_bytes += len.saturating_sub(old_ram.max(old_stage)) as u64;
                    ram_slots += u64::from(ram.is_none());
                    unique_slots += u64::from(ram.is_none() && staged.is_none());
                }
                (ram_bytes, local_bytes, ram_slots, unique_slots)
            };
            let (new_ram, new_local, _, _) = growth(&state, visible.size.max(write_end));

            if ram_only && ram_would_overflow(new_ram) {
                drop(committed);
                drop(state);
                if !self.stream_slice(None, false, true)? {
                    // Wait for in-flight writes and publish metadata that can block the planner.
                    let mut publisher = self.lock_publisher();
                    self.flush_overlay_with_publisher(&mut publisher, false)?;
                }
                continue;
            }
            if !ram_only
                && !local_exhausted
                && new_local != 0
                && self.unique_local_bytes.load(Relaxed) + new_local
                    > local_limit
            {
                drop(committed);
                drop(state);
                let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(pipeline) = &self.pipeline {
                    let mut state = pipeline.state.lock().unwrap();
                    if let Some(error) = &state.failure {
                        return Err(error.to_error());
                    }
                    if state.inflight_epochs != 0 {
                        state = self.close_open_epoch(planning, state, true);
                        self.schedule(Duration::ZERO);
                        if state.inflight_epochs != 0 {
                            drop(pipeline.changed.wait(state).unwrap());
                        }
                        continue;
                    }
                }
                let Ok(mut publisher) = self.publisher.try_lock() else {
                    drop(planning);
                    drop(self.publisher.lock().unwrap_or_else(|e| e.into_inner()));
                    continue;
                };
                // Recheck after acquiring the publisher. Another drain may already have made room.
                let needed = {
                    let state = self.lock_mutable();
                    let added = growth(&state, visible.size.max(write_end)).1;
                    added != 0 && self.unique_local_bytes.load(Relaxed) + added > local_limit
                };
                if needed {
                    local_exhausted =
                        !self.destage_one_batch(&mut publisher, None, false, false)?;
                }
                continue;
            }
            if !ram_only && !spill_attempted && ram_would_overflow(new_ram) {
                drop(committed);
                drop(state);
                self.spill_ram_to_stage(None, false)?;
                spill_attempted = true;
                continue;
            }

            // Only RAM misses need RMW outside the lock. Revalidate those sources before use,
            // and always patch the newest RAM slot if another client populated it in the meantime.
            let mut loaded = BTreeMap::new();
            let mut committed = committed;
            let needs_io = patches.iter().any(|patch| patch.4.is_some());
            let needs_prepare = needs_io || (keep_size && patches.iter().any(|patch| patch.3));
            if needs_prepare {
                drop(committed);
                drop(state);
                for &(idx, _, _, full, source) in &patches {
                    if full && keep_size {
                        self.read_committed_stripe(id, idx, true)?;
                    } else if let Some(source) = source {
                        let plain = self.load_non_ram_stripe(
                            id,
                            idx,
                            source.stage_version.is_some(),
                            source.truncate_floor,
                        );
                        loaded.insert(idx, plain);
                    }
                }
                #[cfg(test)]
                if needs_io {
                    let barrier = self.rmw_test_barrier.lock().unwrap().clone();
                    if let Some(barrier) = barrier {
                        barrier.wait();
                    }
                }
                state = self.lock_mutable();
                committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            }
            state.require_writer()?;
            state.guard_node(&committed, id)?;
            let visible = self.stat_visible(&state, &committed, id)?;
            if (keep_size && write_end > visible.size)
                || patches.iter().any(|&(idx, _, _, full, source)| {
                    !full
                        && !state.ram.get(&id).is_some_and(|map| map.contains_key(&idx))
                        && source != Self::write_rmw_source(&state, &committed, id, idx, idx * stripe as u64)
                })
            {
                continue;
            }
            let (new_ram, new_local, ram_slots, local_slots) = growth(&state, visible.size.max(write_end));
            for &(idx, _, _, full, _) in &patches {
                if !full && !state.ram.get(&id).is_some_and(|slots| slots.contains_key(&idx))
                    && loaded.get(&idx).is_some_and(Result::is_err)
                {
                    return Err(loaded.remove(&idx).unwrap().unwrap_err());
                }
            }
            if needs_prepare
                && if ram_only {
                    ram_would_overflow(new_ram)
                } else {
                    !local_exhausted
                        && new_local != 0
                        && self.unique_local_bytes.load(Relaxed) + new_local
                            > local_limit
                        && self.unique_local_stripes.load(Relaxed) != 0
                }
            {
                continue;
            }
            let now = now_ns();
            let prev_size = visible.size;
            let new_size = prev_size.max(write_end);
            let old_hot = state.hot_files.get(&id).map(|hot| hot.size);
            let ram_after_bytes = {
                if new_size > prev_size {
                    self.logical_usb_bytes
                        .fetch_add(new_size - prev_size, Relaxed);
                }
                if self.auto_tier_active() {
                    let is_random = match state.last_write_end.get(&id).copied() {
                        Some(end) => start != end && start < prev_size,
                        None => start != 0 && start < prev_size,
                    };
                    if new_size > self.manifest.auto_tier.max_hot_file_bytes {
                        state.hot_files.remove(&id);
                        state.random_writes.remove(&id);
                    } else if self.manifest.auto_tier.matches(&visible.name) {
                        state.hot_files.insert(
                            id,
                            HotFileInfo {
                                tier: FileTier::HotRule,
                                last_write_ns: now,
                                size: new_size,
                            },
                        );
                    } else if let Some(hot) = state.hot_files.get_mut(&id) {
                        hot.last_write_ns = now;
                        hot.size = new_size;
                    } else if is_random {
                        let rw = state.random_writes.entry(id).or_default();
                        *rw = rw.saturating_add(1);
                        if *rw >= self.manifest.auto_tier.random_write_threshold {
                            state.hot_files.insert(
                                id,
                                HotFileInfo {
                                    tier: FileTier::HotAuto,
                                    last_write_ns: now,
                                    size: new_size,
                                },
                            );
                        }
                    }
                }
                let mut ver = state.ram_ver;
                let slots = state.ram.entry(id).or_default();
                for (idx, within, bytes, full, _) in patches {
                    ver = ver.saturating_add(1);
                    let end = new_size.min((idx + 1) * stripe as u64);
                    if let Some(slot) = slots.get_mut(&idx).filter(|_| !full) {
                        let data = Arc::make_mut(&mut slot.data);
                        data.resize(stage::valid_len(stripe, idx, end), 0);
                        data[within..within + bytes.len()].copy_from_slice(bytes);
                        slot.end = end;
                        slot.modified = now;
                        slot.ver = ver;
                    } else {
                        let len = stage::valid_len(stripe, idx, end);
                        let data = if full || (within == 0 && bytes.len() == len && !loaded.contains_key(&idx)) {
                            bytes.to_vec()
                        } else {
                            let mut data = loaded.remove(&idx).transpose()?.unwrap_or_default();
                            data.resize(len, 0);
                            data[within..within + bytes.len()].copy_from_slice(bytes);
                            data
                        };
                        slots.insert(
                            idx,
                            BufferedStripe {
                                data: Arc::new(data),
                                end,
                                modified: now,
                                ver,
                            },
                        );
                    }
                }
                state.ram_ver = ver;
                if self.auto_tier_active() {
                    state.last_write_end.insert(id, write_end);
                }
                extend_dirty_bounds(
                    &mut state.dirty_bounds,
                    id,
                    new_size.min(write_end.div_ceil(stripe as u64) * stripe as u64),
                    now,
                );
                if self.auto_tier_active() {
                    let new_hot = state.hot_files.get(&id).map(|hot| hot.size);
                    let hot_bytes = self.hot_tier_bytes.load(Relaxed) - old_hot.unwrap_or(0)
                        + new_hot.unwrap_or(0);
                    self.hot_tier_bytes.store(hot_bytes, Relaxed);
                    self.hot_files_count
                        .store(state.hot_files.len() as u64, Relaxed);
                }
                self.unique_local_stripes.fetch_add(local_slots, Relaxed);
                self.ram_dirty_stripes.fetch_add(ram_slots, Relaxed);
                self.unique_local_bytes.fetch_add(new_local, Relaxed);
                self.ram_dirty_bytes.fetch_add(new_ram, Relaxed) + new_ram
            };
            result = Some(self.stat_visible(&state, &committed, id)?);
            drop(committed);
            drop(state);
            spill_attempted = false;
            local_exhausted = false;
            if !ram_only && ram_after_bytes >= self.spill_watermark() {
                let (signal, ready) = &*self.spill_wakeup;
                signal.lock().unwrap().pending = true;
                ready.notify_one();
            }

            // Start feeding the member workers while the client is still filling RAM.
            let start_bytes = (self.manifest.ram_cache_bytes / 16)
                .min(4 * 1024 * 1024)
                .max(stripe as u64);
            if self.grace > Duration::from_secs(60) {
                self.schedule(self.grace);
            } else if ram_after_bytes >= start_bytes || self.ram_dirty_stripes.load(Relaxed) >= 4096 {
                self.schedule(Duration::ZERO);
            } else {
                self.schedule(self.grace.min(Duration::from_secs(1)));
            }
            written += last;
        }
        match result {
            Some(entry) => Ok(entry),
            None => self.stat_id(id),
        }
    }

    fn write_rmw_source(
        state: &Mutable,
        committed: &View,
        id: u64,
        idx: u64,
        position: u64,
    ) -> Option<RmwSource> {
        if state.ram.get(&id).is_some_and(|map| map.contains_key(&idx)) {
            return None;
        }
        let source = state.rmw_source(id, idx, committed.map_revisions.get(&id).copied());
        let committed_size = committed.nodes.get(&id).map_or(0, |node| node.size);
        (source.stage_version.is_some() || position < committed_size).then_some(source)
    }

    pub(super) fn write_immediate(
        &self,
        pub_guard: &mut Publisher,
        id: u64,
        offset: u64,
        data: &[u8],
        raw: bool,
    ) -> Result<FileEntry> {
        codec::end(offset, data.len() as u64)?;
        let stripe = self.storage.stripe;
        let batch = (writer::BATCH_BYTES / stripe).max(1) * stripe;
        let mut result = self
            .committed
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .node(id)?
            .clone();
        if result.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        let mut written = 0;
        while written < data.len() {
            let start = offset + written as u64;
            let within_batch = (start % stripe as u64) as usize;
            let last = (data.len() - written).min(batch - within_batch);
            let mut fragments = Stripes::new();
            let mut copied = 0;
            while copied < last {
                let position = start + copied as u64;
                let within = (position % stripe as u64) as usize;
                let count = (stripe - within).min(last - copied);
                if within != 0 || count != stripe {
                    let mut prior = vec![0; count];
                    self.read_committed_span(id, position, &mut prior, true)?;
                }
                fragments.insert(position, data[written + copied..written + copied + count].to_vec().into());
                copied += count;
            }
            result.size = result.size.max(start + last as u64);
            result.modified_ns = now_ns();
            result.last_write_ns = result.modified_ns;
            let ops = vec![Operation::Node(result.clone())];
            let mut file_stripes = FileStripes::new();
            file_stripes.fragments.insert(id, fragments);
            if raw {
                file_stripes.raw_files.insert(id);
            }
            self.publish_direct(pub_guard, ops, file_stripes)?;
            written += last;
        }
        Ok(result)
    }

    pub fn set_file_size(&self, id: u64, size: u64) -> Result<FileEntry> {
        codec::end(0, size)?;
        if self.is_writeback_cached() {
            let stripe = self.storage.stripe as u64;
            let keep_stripes = size.div_ceil(stripe);
            let b_idx = size / stripe;

            let entry = loop {
                let planning = if size < self.stat_id(id)?.size {
                    Some(self.wait_mutation(|| {
                        let node = self.stat_id(id)?;
                        Ok((size < node.size).then_some(id))
                    })?)
                } else {
                    None
                };
                let (shrinking, source) = {
                    let state = self.lock_mutable();
                    state.require_writer()?;
                    let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                    state.guard_node(&committed, id)?;
                    let node = self.stat_visible(&state, &committed, id)?;
                    crate::meta::require_file(&node)?;
                    if size == node.size {
                        return Ok(node);
                    }
                    let shrinking = size < node.size;
                    if shrinking && planning.is_none() {
                        continue;
                    }
                    let source = (shrinking
                        && size % stripe != 0
                        && !state
                            .ram
                            .get(&id)
                            .is_some_and(|map| map.contains_key(&b_idx)))
                    .then(|| {
                        state.rmw_source(
                            id,
                            b_idx,
                            committed.map_revisions.get(&id).copied(),
                        )
                    });
                    (shrinking, source)
                };
                if shrinking
                    && self.pipeline.as_ref().is_some_and(|pipeline| {
                        pipeline
                            .state
                            .lock()
                            .unwrap()
                            .inflight_files
                            .contains_key(&id)
                    })
                {
                    // An ordinary write can grow the file before this request
                    // finishes validating. Re-enter through the input barrier.
                    drop(planning);
                    continue;
                }
                let boundary = source.map(|token| {
                    self.load_non_ram_stripe(
                        id,
                        b_idx,
                        token.stage_version.is_some(),
                        token.truncate_floor,
                    )
                });
                let _spill = shrinking.then(|| self.stage_spill.lock().unwrap());
                let mut stage_guard =
                    shrinking.then(|| self.stage_db.lock().unwrap_or_else(|e| e.into_inner()));
                let mut state = self.lock_mutable();
                state.require_writer()?;
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                state.guard_node(&committed, id)?;
                let prev_visible = self.stat_visible(&state, &committed, id)?;
                let shrinking = size < prev_visible.size;
                let now = now_ns();
                if shrinking {
                    let Some(stage_guard) = stage_guard.as_mut() else {
                        // The file grew while a size extension was being prepared.
                        continue;
                    };
                    let mut new_boundary = None;
                    if size % stripe != 0 {
                        let mut plain = if let Some(slot) =
                            state.ram.get(&id).and_then(|map| map.get(&b_idx))
                        {
                            slot.data.clone()
                        } else {
                            let group = committed.map_revisions.get(&id).copied();
                            if source != Some(state.rmw_source(id, b_idx, group)) {
                                continue;
                            }
                            Arc::new(boundary.expect("validated truncate source")?)
                        };
                        let data = Arc::make_mut(&mut plain);
                        data.resize((size % stripe) as usize, 0);
                        new_boundary = Some(BufferedStripe {
                            data: plain,
                            end: size,
                            modified: now,
                            ver: state.ram_ver.saturating_add(1),
                        });
                    }
                    // If the boundary already lives in SSD staging, replace its bytes and
                    // logical end in the same transaction that drops the rest of the tail.
                    let mut staged_boundary = None;
                    if let Some(stage) = stage_guard.as_mut() {
                        let in_stage = state
                            .staged
                            .get(&id)
                            .is_some_and(|map| map.contains_key(&b_idx));
                        if in_stage && new_boundary.is_some() {
                            let boundary = new_boundary.take().unwrap();
                            staged_boundary =
                                Some(stage.truncate_with_boundary(id, b_idx, boundary)?);
                        } else {
                            stage.truncate_file_dirty(id, keep_stripes)?;
                        }
                    }
                    if let Some(ram_map) = state.ram.get_mut(&id) {
                        ram_map.split_off(&keep_stripes);
                        if staged_boundary.is_some() {
                            ram_map.remove(&b_idx);
                        }
                        if ram_map.is_empty() {
                            state.ram.remove(&id);
                        }
                    }
                    if let Some(staged_map) = state.staged.get_mut(&id) {
                        staged_map.split_off(&keep_stripes);
                        if let Some(meta) = staged_boundary {
                            staged_map.insert(b_idx, meta);
                        }
                        if staged_map.is_empty() {
                            state.staged.remove(&id);
                        }
                    }
                    if let Some(boundary) = new_boundary {
                        state.ram_ver = boundary.ver;
                        state.ram.entry(id).or_default().insert(b_idx, boundary);
                    }
                    state.last_write_end.remove(&id);
                    let epoch = state.overlay.next_epoch();
                    let prev_floor = state
                        .overlay
                        .truncate_floor
                        .get(&id)
                        .map(|&(_, f)| f)
                        .unwrap_or(u64::MAX);
                    state
                        .overlay
                        .truncate_floor
                        .insert(id, (epoch, prev_floor.min(size)));
                }
                let epoch = state.overlay.next_epoch();
                state.overlay.size_override.insert(id, (epoch, size));
                if let Some((created_epoch, created)) = state.overlay.created.get_mut(&id) {
                    *created_epoch = epoch;
                    created.modified_ns = now;
                    created.last_write_ns = now;
                } else {
                    let mut updated = state.overlay.node(&committed, id)?.clone();
                    updated.modified_ns = now;
                    updated.last_write_ns = now;
                    state.overlay.updated.insert(id, (epoch, updated));
                }
                if size > prev_visible.size {
                    self.logical_usb_bytes
                        .fetch_add(size - prev_visible.size, Relaxed);
                } else {
                    let delta = prev_visible.size - size;
                    let _ = self
                        .logical_usb_bytes
                        .try_update(Relaxed, Relaxed, |v| Some(v.saturating_sub(delta)));
                }
                if self.auto_tier_active() {
                    let old_hot_size = state.hot_files.get(&id).map_or(0, |hot| hot.size);
                    if size > self.manifest.auto_tier.max_hot_file_bytes {
                        state.hot_files.remove(&id);
                        state.random_writes.remove(&id);
                    } else {
                        if size == 0 {
                            state.random_writes.remove(&id);
                        }
                        if let Some(hot) = state.hot_files.get_mut(&id) {
                            hot.size = size;
                            hot.last_write_ns = now;
                        }
                    }
                    if !shrinking {
                        let new_hot_size = state.hot_files.get(&id).map_or(0, |hot| hot.size);
                        self.hot_tier_bytes.store(
                            self.hot_tier_bytes.load(Relaxed) - old_hot_size + new_hot_size,
                            Relaxed,
                        );
                        self.hot_files_count.store(state.hot_files.len() as u64, Relaxed);
                    }
                }
                if shrinking {
                    state.refresh_dirty_bounds(id);
                    self.refresh_counters(&state);
                }
                // Extending EOF does not resize any buffered or staged stripe.
                break self.stat_visible(&state, &committed, id)?;
            };
            self.schedule_meta();
            return Ok(entry);
        }

        let mut pub_guard = self.lock_publisher();
        let (mut node, prior) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.guard_node(&committed, id)?;
            let node = committed.node(id)?;
            crate::meta::require_file(node)?;
            (node.clone(), node.size)
        };
        if size == prior {
            return Ok(node);
        }
        node.size = size;
        node.modified_ns = now_ns();
        node.last_write_ns = node.modified_ns;
        let mut ops = vec![Operation::Node(node.clone())];
        clear_extents(&mut ops, id, size, prior);
        self.publish_direct(&mut pub_guard, ops, FileStripes::new())?;
        Ok(node)
    }

    pub fn zero_range(&self, id: u64, start: u64, end: u64) -> Result<()> {
        if self.is_writeback_cached() {
            return self.zero_writeback_range(id, start, end);
        }
        let mut pub_guard = self.lock_publisher();
        self.drain_with_publisher(&mut pub_guard, Some(id))?;
        let (mut node, ranges) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.guard_node(&committed, id)?;
            let node = committed.node(id)?;
            crate::meta::require_file(node)?;
            let end = end.min(node.size);
            if start >= end {
                return Ok(());
            }
            let ranges: Vec<_> = committed.extents_in(id, start, end).map(|(offset, extent)| {
                (offset.max(start), extent.end.min(end))
            }).collect();
            (node.clone(), ranges)
        };
        for (offset, to) in ranges {
            let mut old = vec![0; (to - offset) as usize];
            self.read_committed_span(id, offset, &mut old, true)?;
        }
        let mut ops = Vec::new();
        let end = end.min(node.size);
        ops.push(Operation::SetExtents {
            file_id: id, range_start: start, range_end: end,
            extents: vec![codec::Extent { file_offset: start, len: end - start, block_id: 0, offset_in_block: 0 }],
        });
        node.modified_ns = now_ns();
        ops.push(Operation::Node(node));
        self.publish_direct(&mut pub_guard, ops, FileStripes::new())
    }

    fn zero_writeback_range(&self, id: u64, start: u64, end: u64) -> Result<()> {
        let stripe = self.storage.stripe as u64;
        let (end, indices) = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.require_writer()?;
            state.guard_node(&committed, id)?;
            let node = self.stat_visible(&state, &committed, id)?;
            crate::meta::require_file(&node)?;
            let end = end.min(node.size);
            if start >= end {
                return Ok(());
            }
            let range = start / stripe..end.div_ceil(stripe);
            let mut indices = BTreeSet::new();
            for (offset, extent) in committed.extents_in(id, start, end) {
                indices.extend(offset.max(start) / stripe..extent.end.min(end).div_ceil(stripe));
            }
            if let Some(map) = state.ram.get(&id) {
                indices.extend(map.range(range.clone()).map(|(&idx, _)| idx));
            }
            if let Some(map) = state.staged.get(&id) {
                indices.extend(map.range(range).map(|(&idx, _)| idx));
            }
            (end, indices)
        };
        if indices.is_empty() {
            self.set_file_times_and_attrs(id, None, None, Some(now_ns()), None)?;
            return Ok(());
        }
        let zeros = vec![0; writer::BATCH_BYTES.max(self.storage.stripe)];
        let mut runs = indices.into_iter().peekable();
        while let Some(first) = runs.next() {
            let mut last = first;
            while runs.peek() == Some(&(last + 1))
                && (last - first + 2) * stripe <= zeros.len() as u64
            {
                last = runs.next().unwrap();
            }
            let from = start.max(first * stripe);
            let to = end.min((last + 1) * stripe);
            self.write_writeback_range(id, from, &zeros[..(to - from) as usize], true)?;
        }
        Ok(())
    }

    pub fn set_file_times_and_attrs(
        &self,
        id: u64,
        attributes: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        if self.is_writeback_cached() {
            let entry = {
                let mut state = self.lock_mutable();
                state.require_writer()?;
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                state.guard_node(&committed, id)?;
                let epoch = state.overlay.next_epoch();
                let mut node = state.overlay.node(&committed, id)?.clone();
                if let Some(attrs) = attributes {
                    node.attributes = attrs;
                }
                if let Some(time) = created {
                    node.created_ns = time;
                }
                if let Some(time) = modified {
                    node.modified_ns = time;
                    node.last_write_ns = time;
                }
                if let Some(time) = accessed {
                    node.accessed_ns = time;
                }
                if state.overlay.created.contains_key(&id) {
                    state.overlay.created.insert(id, (epoch, node));
                } else {
                    state.overlay.updated.insert(id, (epoch, node));
                }
                self.stat_visible(&state, &committed, id)?
            };
            self.schedule_meta();
            return Ok(entry);
        }

        let mut pub_guard = self.lock_publisher();
        let node = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            state.guard_node(&committed, id)?;
            let mut node = committed.node(id)?.clone();
            if let Some(attrs) = attributes {
                node.attributes = attrs;
            }
            if let Some(time) = created {
                node.created_ns = time;
            }
            if let Some(time) = modified {
                node.modified_ns = time;
                node.last_write_ns = time;
            }
            if let Some(time) = accessed {
                node.accessed_ns = time;
            }
            node
        };
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Node(node.clone())],
            FileStripes::new(),
        )?;
        Ok(node)
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        let state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        let id = state.overlay.lookup(&committed, path)?;
        state.guard_node(&committed, id)?;
        if state.overlay.has_children(&committed, id) {
            return Err(PoolError::NotEmpty);
        }
        Ok(())
    }

    pub(crate) fn clear_offline(&self) -> Result<()> {
        let mut pub_guard = self.lock_publisher();
        self.drain_with_publisher(&mut pub_guard, None)?;
        let order = {
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let state = self.lock_mutable();
            state.require_writer()?;
            let mut children = BTreeMap::<u64, Vec<u64>>::new();
            for (&id, node) in committed.nodes.range(2..) {
                if !committed.hidden(id) {
                    state.guard_node(&committed, id)?;
                    children.entry(node.parent_id).or_default().push(id);
                }
            }
            let mut order = vec![1];
            let mut i = 0;
            while i < order.len() {
                if let Some(ids) = children.remove(&order[i]) {
                    order.extend(ids);
                }
                i += 1;
            }
            order[1..].reverse();
            order
        };
        for ids in order[1..].chunks(1024) {
            let ops = ids.iter().copied().map(Operation::Delete).collect();
            self.publish_direct(&mut pub_guard, ops, FileStripes::new())?;
        }
        Ok(())
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        if self.is_writeback_cached() {
            let planning = self.wait_mutation(|| {
                let state = self.lock_mutable();
                let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
                Ok(Some(state.overlay.lookup(&view, path)?))
            })?;
            let mut spill = None;
            let (
                mut stage_guard,
                directory_state,
                id,
                parent_id,
                key,
                local,
                committed_on_usb,
                staged_dirty,
                staged_local,
            ) = loop {
                let stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
                let state = self.lock_mutable();
                state.require_writer()?;
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                // Creates can change the namespace without taking the planning lock.
                let id = state.overlay.lookup(&committed, path)?;
                let staged_dirty = state.staged.contains_key(&id);
                let staged_local = state.staged_local_nodes.contains(&id);
                if spill.is_none() && (staged_local || staged_dirty) {
                    // Staged deletes also take the spill lock, before the DB lock.
                    drop(committed);
                    drop(state);
                    drop(stage_guard);
                    spill = Some(self.stage_spill.lock().unwrap());
                    continue;
                }
                state.guard_node(&committed, id)?;
                let node = state.overlay.node(&committed, id)?;
                let local = state.overlay.created.contains_key(&id)
                    && !state.overlay.in_flight_created.contains(&id);
                let committed_on_usb = committed.nodes.contains_key(&id);
                let is_dir = node.kind == NodeKind::Directory;
                // Keep the directory's emptiness check atomic with child creation.
                if is_dir && state.overlay.has_children(&committed, id) {
                    return Err(PoolError::NotEmpty);
                }
                let parent_id = node.parent_id;
                let key = name_key(&node.name);
                drop(committed);
                break (
                    stage_guard,
                    is_dir.then_some(state),
                    id,
                    parent_id,
                    key,
                    local,
                    committed_on_usb,
                    staged_dirty,
                    staged_local,
                );
            };
            let result = match stage_guard.as_mut() {
                Some(stage) if local && (staged_local || staged_dirty) => stage.delete_file_dirty(id),
                Some(stage) if !local && committed_on_usb => stage.queue_delete(id, staged_dirty),
                _ => Ok(()),
            };
            if let Err(error) = result {
                drop(directory_state);
                drop(stage_guard);
                drop(spill);
                drop(planning);
                if !local {
                    let mut pub_guard = self.lock_publisher();
                    if let Some(writer) = pub_guard.writer.as_mut() {
                        writer.block(&self.storage, &error);
                    }
                    self.sync_writer_flags(&pub_guard);
                }
                return Err(error);
            }
            {
                let is_dir = directory_state.is_some();
                let mut state = directory_state.unwrap_or_else(|| self.lock_mutable());
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let old_size = if is_dir {
                    0
                } else {
                    let node = state.overlay.node(&committed, id)?;
                    let dirty_end = state.dirty_bounds.get(&id).map_or(0, |&(end, _)| end);
                    Self::visible_file_size(&state, &committed, node, dirty_end)
                };
                state.overlay.next_epoch();
                state.staged_local_nodes.remove(&id);
                state.overlay.created.remove(&id);
                state.overlay.updated.remove(&id);
                state.overlay.size_override.remove(&id);
                state.overlay.truncate_floor.remove(&id);
                state.overlay.hide_child(&committed, parent_id, key);
                if !local {
                    state.overlay.deleted_set.insert(id);
                    state.overlay.deletes.push(id);
                }
                let ram = state.ram.remove(&id);
                let staged = state.staged.remove(&id);
                state.dirty_bounds.remove(&id);
                state.raw_streaks.remove(&id);
                if let Some(hot) = state.hot_files.remove(&id) {
                    self.hot_files_count.fetch_sub(1, Relaxed);
                    self.hot_tier_bytes.fetch_sub(hot.size, Relaxed);
                }
                state.random_writes.remove(&id);
                state.last_write_end.remove(&id);
                if ram.is_some() || staged.is_some() {
                    let ram_count = ram.as_ref().map_or(0, |rows| rows.len() as u64);
                    let stage_count = staged.as_ref().map_or(0, |rows| rows.len() as u64);
                    let ram_bytes = ram
                        .iter()
                        .flatten()
                        .map(|(_, row)| row.data.len() as u64)
                        .sum::<u64>();
                    let mut stage_bytes = 0;
                    let mut overlap = 0;
                    let mut overlap_bytes = 0;
                    // A stripe present in both tiers contributes its larger length to the union.
                    for (&idx, meta) in staged.iter().flatten() {
                        let len = stage::valid_len(self.storage.stripe, idx, meta.logical_end);
                        stage_bytes += len as u64;
                        if let Some(row) = ram.as_ref().and_then(|rows| rows.get(&idx)) {
                            overlap += 1;
                            overlap_bytes += len.min(row.data.len()) as u64;
                        }
                    }
                    self.ram_dirty_bytes.fetch_sub(ram_bytes, Relaxed);
                    self.stage_dirty_bytes.fetch_sub(stage_bytes, Relaxed);
                    self.unique_local_bytes
                        .fetch_sub(ram_bytes + stage_bytes - overlap_bytes, Relaxed);
                    self.ram_dirty_stripes.fetch_sub(ram_count, Relaxed);
                    self.stage_dirty_stripes.fetch_sub(stage_count, Relaxed);
                    self.unique_local_stripes
                        .fetch_sub(ram_count + stage_count - overlap, Relaxed);
                }
                let _ = self
                    .logical_usb_bytes
                    .try_update(Relaxed, Relaxed, |v| Some(v.saturating_sub(old_size)));
            }
            drop(stage_guard);
            drop(spill);
            drop(planning);
            if local {
                return Ok(());
            }
            self.schedule_meta();
            return Ok(());
        }

        // Without WriteBack caching, acknowledge after durable USB publication.
        let mut pub_guard = self.lock_publisher();
        let id = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let id = committed.lookup(path)?;
            state.guard_node(&committed, id)?;
            check_delete(&committed, id)?;
            id
        };
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Delete(id)],
            FileStripes::new(),
        )
    }

    pub fn rename(&self, old: &str, new: &str, replace: bool) -> Result<()> {
        if self.is_writeback_cached() {
            let planning = self.wait_mutation(|| {
                if !replace {
                    return Ok(None);
                }
                let state = self.lock_mutable();
                let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let (parent, name) = state.overlay.target(&view, new)?;
                Ok(state.overlay.lookup_child(&view, parent, &name))
            })?;
            // Remove a replaced victim's local rows before updating the overlay.
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let victim_to_replace = {
                state.require_writer()?;
                let id = state.overlay.lookup(&committed, old)?;
                state.guard_node(&committed, id)?;
                let (parent, name) = state.overlay.target(&committed, new)?;
                state.guard_target(parent, &name)?;
                // Cycle check before mutating!
                let mut ancestor = parent;
                while ancestor != 1 {
                    if ancestor == id {
                        return Err(invalid("parent cycle"));
                    }
                    ancestor = state.overlay.node(&committed, ancestor)?.parent_id;
                }
                if let Some(victim) = state
                    .overlay
                    .lookup_child(&committed, parent, &name)
                    .filter(|&v| v != id)
                {
                    state.guard_node(&committed, victim)?;
                    if !replace {
                        return Err(PoolError::AlreadyExists);
                    }
                    if state.overlay.node(&committed, victim)?.kind
                        != state.overlay.node(&committed, id)?.kind
                    {
                        return Err(PoolError::InvalidPath);
                    }
                    if state.opened.contains_key(&victim) {
                        return Err(PoolError::Busy);
                    }
                    if state.overlay.has_children(&committed, victim) {
                        return Err(PoolError::NotEmpty);
                    }
                    Some(victim)
                } else {
                    None
                }
            };

            let (_spill, _stage_guard, mut state, committed) = if let Some(victim) = victim_to_replace {
                drop(committed);
                drop(state);
                let spill = self.stage_spill.lock().unwrap();
                let mut stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(stage) = stage_guard.as_mut() {
                    stage.delete_file_dirty(victim)?;
                }
                let state = self.lock_mutable();
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                (Some(spill), Some(stage_guard), state, committed)
            } else {
                (None, None, state, committed)
            };
            {
                state.require_writer()?;
                let id = state.overlay.lookup(&committed, old)?;
                state.guard_node(&committed, id)?;
                let (parent, name) = state.overlay.target(&committed, new)?;
                state.guard_target(parent, &name)?;
                let mut ancestor = parent;
                while ancestor != 1 {
                    if ancestor == id {
                        return Err(invalid("parent cycle"));
                    }
                    ancestor = state.overlay.node(&committed, ancestor)?.parent_id;
                }
                if let Some(victim) = state
                    .overlay
                    .lookup_child(&committed, parent, &name)
                    .filter(|&v| v != id)
                {
                    state.guard_node(&committed, victim)?;
                    if !replace {
                        return Err(PoolError::AlreadyExists);
                    }
                    if state.overlay.node(&committed, victim)?.kind
                        != state.overlay.node(&committed, id)?.kind
                    {
                        return Err(PoolError::InvalidPath);
                    }
                    if state.opened.contains_key(&victim) {
                        return Err(PoolError::Busy);
                    }
                    if state.overlay.has_children(&committed, victim) {
                        return Err(PoolError::NotEmpty);
                    }
                    let victim_entry = self.stat_visible(&state, &committed, victim)?;
                    let victim_size = if victim_entry.kind == NodeKind::File {
                        victim_entry.size
                    } else {
                        0
                    };
                    let v_key = name_key(&victim_entry.name);
                    state.overlay.hide_child(&committed, parent, v_key);
                    if state.overlay.created.contains_key(&victim)
                        && !state.overlay.in_flight_created.contains(&victim)
                    {
                        state.overlay.created.remove(&victim);
                    } else {
                        state.overlay.created.remove(&victim);
                        state.overlay.updated.remove(&victim);
                        if state.overlay.deleted_set.insert(victim) {
                            state.overlay.deletes.push(victim);
                        }
                    }
                    state.overlay.size_override.remove(&victim);
                    state.overlay.truncate_floor.remove(&victim);
                    state.ram.remove(&victim);
                    state.staged.remove(&victim);
                    state.dirty_bounds.remove(&victim);
                    state.raw_streaks.remove(&victim);
                    state.hot_files.remove(&victim);
                    state.random_writes.remove(&victim);
                    state.last_write_end.remove(&victim);
                    let _ = self
                        .logical_usb_bytes
                        .try_update(Relaxed, Relaxed, |v| Some(v.saturating_sub(victim_size)));
                    self.refresh_counters(&state);
                }
                let mut node = state.overlay.node(&committed, id)?.clone();
                let old_parent = node.parent_id;
                let old_key = name_key(&node.name);
                state.overlay.hide_child(&committed, old_parent, old_key);
                node.parent_id = parent;
                node.name = name.clone();
                let is_file = node.kind == NodeKind::File;
                let epoch = state.overlay.next_epoch();
                if state.overlay.created.contains_key(&id) {
                    state.overlay.created.insert(id, (epoch, node));
                } else {
                    state.overlay.updated.insert(id, (epoch, node));
                }
                state.overlay.show_child(parent, name_key(&name), id);
                if self.auto_tier_active() && is_file {
                    let visible_size = self.stat_visible(&state, &committed, id)?.size;
                    if visible_size <= self.manifest.auto_tier.max_hot_file_bytes
                        && self.manifest.auto_tier.matches(&name)
                    {
                        state.hot_files.insert(
                            id,
                            HotFileInfo {
                                tier: FileTier::HotRule,
                                last_write_ns: now_ns(),
                                size: visible_size,
                            },
                        );
                    } else if state
                        .hot_files
                        .get(&id)
                        .is_some_and(|h| h.tier == FileTier::HotRule)
                    {
                        state.hot_files.remove(&id);
                    }
                    self.refresh_counters(&state);
                }
            }
            drop(committed);
            drop(state);
            drop(_stage_guard);
            drop(planning);
            self.schedule_meta();
            return Ok(());
        }

        // WriteThrough: synchronous USB commit.
        let mut pub_guard = self.lock_publisher();
        let ops = {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let id = committed.lookup(old)?;
            state.guard_node(&committed, id)?;
            let (parent, name) = target(&committed, new)?;
            state.guard_target(parent, &name)?;
            let mut ops = Vec::new();
            if let Some(victim) = committed.child(parent, &name).filter(|&v| v != id) {
                state.guard_node(&committed, victim)?;
                if !replace {
                    return Err(PoolError::AlreadyExists);
                }
                if committed.node(victim)?.kind != committed.node(id)?.kind {
                    return Err(PoolError::InvalidPath);
                }
                if state.opened.contains_key(&victim) {
                    return Err(PoolError::Busy);
                }
                check_delete(&committed, victim)?;
                ops.push(Operation::Delete(victim));
            }
            let mut node = committed.node(id)?.clone();
            node.parent_id = parent;
            node.name = name;
            ops.push(Operation::Node(node));
            ops
        };
        self.publish_direct(&mut pub_guard, ops, FileStripes::new())
    }

    pub fn sync_usb(&self, id: u64) -> Result<()> {
        {
            let state = self.lock_mutable();
            state.require_writer()?;
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            crate::meta::require_file(&self.stat_visible(&state, &committed, id)?)?;
        }
        // Flush metadata overlay first so the file exists on USB, then spill to stage durably
        // (matching crash recovery guarantee if USB fails mid-sync), then drain file to USB.
        self.flush_file(id)?;
        if self.pipeline.is_some() {
            self.drain_epochs(Some(id))?;
        } else {
            let mut pub_guard = self.lock_publisher();
            while self.destage_one_batch(&mut pub_guard, Some(id), true, false)? {}
        }
        Ok(())
    }

    pub fn sync_usb_all(&self) -> Result<()> {
        self.drain_all()
    }

    pub fn drain_all(&self) -> Result<()> {
        if self.pipeline.is_some() {
            self.drain_epochs(None)?;
        }
        let mut pub_guard = self.lock_publisher();
        if self.pipeline.is_none() {
            self.drain_with_publisher(&mut pub_guard, None)?;
        }
        drop(pub_guard);
        {
            let _checkpoint = self.reclaimer.checkpoint_lock.lock().unwrap();
            let mut stage = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(stage) = stage.as_mut().filter(|stage| stage.has_unsynced_wal()) {
                stage.sync_durable()?;
            }
        }
        self.reclaimer.drain()
    }

    fn drain_epochs(&self, file: Option<u64>) -> Result<()> {
        let pipeline = self.pipeline.as_ref().unwrap();
        loop {
            // Surface the original error, including the transaction ID for an
            // unknown outcome, even when the final slice has already settled.
            let state = pipeline.state.lock().unwrap();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            drop(state);
            if self.stream_slice(file, false, true)? {
                continue;
            }
            let state = pipeline.state.lock().unwrap();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            let relevant = file.map_or(state.inflight_epochs != 0, |id| {
                state.inflight_files.contains_key(&id)
            });
            let pending = {
                let mutable = self.lock_mutable();
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let pending_data = mutable.ram.keys().chain(mutable.staged.keys()).any(|id| {
                    file.is_none_or(|target| target == *id)
                        && !mutable.overlay.deleted_set.contains(id)
                });
                let pending_meta = match file {
                    None => mutable.overlay.op_count() != 0,
                    Some(target) => Self::overlay_pending_for(&mutable.overlay, &committed, target),
                };
                pending_data || pending_meta
            };
            if !relevant && !pending {
                return Ok(());
            }
            if state.inflight_epochs == 0 {
                drop(state);
                let mut guard = self.lock_publisher();
                self.flush_overlay_with_publisher(&mut guard, false)?;
                continue;
            }
            // Urgent stream_slice closes the open epoch before returning false.
            drop(pipeline.changed.wait(state).unwrap());
        }
    }

    fn overlay_pending_for(overlay: &Overlay, committed: &View, target: u64) -> bool {
        let mut current = target;
        let mut hops = 0usize;
        loop {
            if overlay.created.contains_key(&current)
                || overlay.updated.contains_key(&current)
                || overlay.size_override.contains_key(&current)
                || overlay.truncate_floor.contains_key(&current)
                || overlay.deleted_set.contains(&current)
            {
                return true;
            }
            if current <= 1 || hops >= 4096 {
                return false;
            }
            let Ok(node) = overlay.node(committed, current) else {
                return false;
            };
            if node.parent_id == current {
                return false;
            }
            current = node.parent_id;
            hops += 1;
        }
    }

    pub fn pending_stripes(&self) -> Result<u64> {
        Ok(self.unique_local_stripes.load(Relaxed))
    }

    pub fn flush_local(&self) -> Result<()> {
        let should_publish = {
            // Observe the overlay after any synchronous
            // metadata publication, without closing a streaming data epoch.
            let _planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
            let state = self.lock_mutable();
            if let Some(tx_id) = state.unknown {
                return Err(PoolError::OutcomeUnknown {
                    tx_id,
                    source: Box::new(invalid("publisher requires reopening")),
                });
            }
            state.overlay.op_count() != 0
        };
        if should_publish || !self.is_writeback_cached() {
            let mut pub_guard = self.lock_publisher();
            self.flush_overlay_with_publisher(&mut pub_guard, false)?;
        }
        self.spill_ram_to_stage(None, true)?;
        self.reclaimer.drain()
    }

    pub fn flush_file(&self, id: u64) -> Result<()> {
        {
            let state = self.lock_mutable();
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if state.overlay.hidden(&committed, id) {
                return Err(PoolError::NotFound);
            }
            crate::meta::require_file(&self.stat_visible(&state, &committed, id)?)?;
            if state.unknown.is_some() {
                state.require_writer()?;
            }
        }
        self.spill_ram_to_stage(Some(id), true)
    }

    /// O(1), zero USB I/O, zero SQLite queries, zero publisher lock contention.
    pub fn stats(&self) -> crate::PoolStatsSnapshot {
        let ram_stripes = self.ram_dirty_stripes.load(Relaxed);
        let unique_stripes = self.unique_local_stripes.load(Relaxed);
        let physical = self.storage.publication.physical_bytes();
        let logical = self.logical_usb_bytes.load(Relaxed);
        let last_error = self
            .background_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        crate::PoolStatsSnapshot {
            client_bytes_read: self.client_bytes_read.load(Relaxed),
            client_bytes_written: self.client_bytes_written.load(Relaxed),
            disks: self.storage.publication.disk_stats(),
            logical_usb_bytes: logical,
            destage_committed_bytes: self.destage_committed_bytes.load(Relaxed),
            physical_usb_bytes: physical,
            allocated_usb_bytes: physical,
            pending_dirty_stripes: unique_stripes,
            pending_stage_bytes: self.stage_dirty_bytes.load(Relaxed),
            ram_dirty_bytes: self.ram_dirty_bytes.load(Relaxed),
            ram_dirty_stripes: ram_stripes,
            ram_cache_cap_bytes: self.manifest.ram_cache_bytes,
            pending_drain_bytes: self.unique_local_bytes.load(Relaxed),
            stage_cache_cap_bytes: self.manifest.max_cache_bytes,
            hot_files_count: self.hot_files_count.load(Relaxed),
            hot_tier_bytes: self.hot_tier_bytes.load(Relaxed),
            stats_incomplete: false,
            last_stats_error: last_error,
            ..Default::default()
        }
    }

    #[cfg(any(test, debug_assertions))]
    pub fn set_member_free_bytes_for_test(&self, free: &[(u32, u64)]) {
        *self.storage.free_override.lock().unwrap() = free.iter().copied().collect();
    }

    #[cfg(any(test, debug_assertions))]
    #[doc(hidden)]
    pub fn set_member_metrics_override_for_test(
        &self,
        member: u32,
        effective_write_bps: u64,
        queued_write_bytes: u64,
        inflight_sync: bool,
        sync_latency_ewma_us: u64,
    ) {
        self.storage.metrics_override.lock().unwrap().insert(
            member,
            super::member_io::MemberRuntimeMetrics {
                effective_write_bps,
                queued_write_bytes,
                inflight_sync,
                sync_latency_ewma_us,
                dirty_unsynced_bytes: 0,
            },
        );
    }

    pub fn shutdown(&self, drain: bool) -> Result<u64> {
        let _shutdown = self.shutdown_lock.lock().unwrap();
        self.stop_spill_worker();
        self.stop_worker();
        let already_closed = self.lock_mutable().closed;
        if drain && !already_closed {
            self.drain_all()?;
        }
        self.close_commit_queue(!drain);
        let early_spill = if !drain && !already_closed {
            self.spill_ram_snapshot(None, true, true)
        } else {
            Ok(())
        };
        self.join_committer();
        early_spill?;
        let mut pub_guard = self.lock_publisher();
        if let Some(tx_id) = pub_guard.writer.as_ref().and_then(|w| w.unknown) {
            drop(pub_guard);
            let _ = self.spill_ram_to_stage(None, true);
            self.reclaimer.stop();
            if let Some(io) = &self.storage.io {
                io.shutdown();
            }
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        if !already_closed && drain {
            self.flush_overlay_with_publisher(&mut pub_guard, false)?;
            self.spill_ram_to_stage(None, true)?;
        }
        {
            let mut state = self.lock_mutable();
            state.closed = true;
            state.has_writer = false;
            state.has_stage = false;
        }
        drop(pub_guard);
        let reclaimed = self.reclaimer.drain();
        self.reclaimer.stop();
        let mut pub_guard = self.lock_publisher();
        let pending = {
            let mut stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
            let count = stage_guard.as_ref().map_or(Ok(0), |stage| stage.count())?;
            if let Some(mut stage) = stage_guard.take() {
                stage.checkpoint_truncate();
            }
            count
        };
        if let Some(writer) = pub_guard.writer.take() {
            index::checkpoint_truncate(&writer.index);
        }
        self.storage.clear_read_handles();
        if let Some(io) = &self.storage.io {
            io.shutdown();
        }
        self.locks.lock().unwrap().take();
        self.meta_lock.lock().unwrap().take();
        reclaimed.map(|()| pending)
    }

    pub(super) fn drain_with_publisher(
        &self,
        pub_guard: &mut Publisher,
        file: Option<u64>,
    ) -> Result<()> {
        if let Some(tx_id) = pub_guard.writer.as_ref().and_then(|w| w.unknown) {
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        self.flush_overlay_with_publisher(pub_guard, false)?;
        // Drain directly from stage + RAM in batched multi-file commits!
        while self.destage_one_batch(pub_guard, file, false, false)? {}
        Ok(())
    }

    fn spill_ram_to_stage(&self, only_file: Option<u64>, sync_full: bool) -> Result<()> {
        self.spill_ram_snapshot(only_file, sync_full, false)
    }

    /// The stage lock serializes spills with the publisher's stage/RAM snapshot.
    fn spill_ram_snapshot(
        &self,
        only_file: Option<u64>,
        sync_full: bool,
        shutting_down: bool,
    ) -> Result<()> {
        let _spill = sync_full.then(|| self.stage_spill.lock().unwrap());
        let _checkpoint = sync_full.then(|| self.reclaimer.checkpoint_lock.lock().unwrap());
        let limit = if only_file.is_none() && !sync_full {
            AUTO_SPILL_SNAPSHOT_BYTES
        } else {
            usize::MAX
        };
        let mut stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stage) = stage_guard.as_mut() else {
            return Ok(());
        };
        let (snapshot_entries, overlay) = {
            let pipeline = self
                .pipeline
                .as_ref()
                .filter(|_| !sync_full)
                .map(|pipeline| pipeline.state.lock().unwrap());
            let state = self.lock_mutable();
            if state.closed {
                return Ok(());
            }
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if let Some(id) = only_file {
                if state.overlay.hidden(&committed, id) {
                    return Err(PoolError::NotFound);
                }
            }

            let mut entries = Vec::new();
            let mut bytes = 0;
            let mut ram = state.ram.iter();
            let mut single = only_file.and_then(|id| state.ram.get(&id).map(|stripes| (id, stripes)));
            let entries_by_file = std::iter::from_fn(|| match only_file {
                Some(_) => single.take(),
                None => ram.next().map(|(&id, stripes)| (id, stripes)),
            });
            'files: for (file, stripes) in entries_by_file {
                if state.overlay.deleted_set.contains(&file)
                    || (!sync_full && state.publishing_ram_files.contains(&file))
                {
                    continue;
                }
                for (&idx, stripe) in stripes {
                    if ram_spill_pinned(pipeline.as_deref(), file, idx, stripe.ver) {
                        continue;
                    }
                    if bytes + stripe.data.len() > limit {
                        break 'files;
                    }
                    entries.push((file, idx, stripe.clone()));
                    bytes += stripe.data.len();
                }
            }
            let overlay = if sync_full {
                let files = only_file
                    .into_iter()
                    .chain(entries.iter().map(|&(file, _, _)| file))
                    .collect();
                self.spill_overlay(&state, &committed, files, true, shutting_down)?
            } else {
                SpillOverlay::default()
            };
            (entries, overlay)
        };
        if snapshot_entries.is_empty() && overlay.nodes.is_empty() && overlay.deletes.is_empty() {
            if sync_full && stage.has_unsynced_wal() {
                stage.sync_durable()?;
            }
            return Ok(());
        }
        if sync_full {
            // Keep clean deletes ordered with the FULL snapshot and its save.
            let entries = Stage::prepare_entries(self.storage.mask, snapshot_entries);
            return self.save_spill_chunk(stage, entries, overlay, true);
        }
        drop(stage_guard);
        let entries = Stage::prepare_entries(self.storage.mask, snapshot_entries);

        // Budget by stripe width so short rows also bound the work per transaction.
        // A nondefault stripe wider than the budget is stored on its own.
        let stripes_per_chunk = (AUTO_SPILL_COMMIT_BYTES / self.storage.stripe).max(1);
        let mut entries = entries.into_iter().peekable();
        while entries.peek().is_some() {
            let chunk = entries.by_ref().take(stripes_per_chunk).collect();
            self.spill_ram_chunk(chunk)?;
            if entries.peek().is_some() {
                thread::yield_now();
            }
        }
        Ok(())
    }

    fn spill_ram_chunk(&self, mut entries: Vec<PreparedStripe>) -> Result<()> {
        // Publication completion takes both locks in this order. Release both
        // after indexing each committed chunk so it can settle between chunks.
        let _spill = self.stage_spill.lock().unwrap();
        let mut guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stage) = guard.as_mut() else {
            return Ok(());
        };
        let overlay = {
            let pipeline = self
                .pipeline
                .as_ref()
                .map(|pipeline| pipeline.state.lock().unwrap());
            let state = self.lock_mutable();
            if state.closed {
                return Ok(());
            }
            // The planner, writers and destructive operations can run between
            // snapshot and commit. Only move still-current, unpinned RAM rows.
            entries.retain(|entry| {
                let PreparedStripe {
                    file,
                    idx,
                    ram_version,
                    ..
                } = *entry;
                !state.overlay.deleted_set.contains(&file)
                    && !state.publishing_ram_files.contains(&file)
                    && state
                        .ram
                        .get(&file)
                        .and_then(|rows| rows.get(&idx))
                        .is_some_and(|stripe| stripe.ver == ram_version)
                    && !ram_spill_pinned(pipeline.as_deref(), file, idx, ram_version)
            });
            let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let files = entries.iter().map(|entry| entry.file).collect();
            self.spill_overlay(&state, &committed, files, false, false)?
        };
        self.save_spill_chunk(stage, entries, overlay, false)
    }

    fn spill_overlay(
        &self,
        state: &Mutable,
        committed: &View,
        mut files: BTreeSet<u64>,
        sync_full: bool,
        shutting_down: bool,
    ) -> Result<SpillOverlay> {
        let mut overlay = SpillOverlay::default();
        if shutting_down {
            files.extend(
                state
                    .overlay
                    .created
                    .keys()
                    .chain(state.overlay.updated.keys())
                    .chain(state.overlay.size_override.keys())
                    .chain(state.overlay.truncate_floor.keys())
                    .copied(),
            );
            overlay.deletes.extend(
                state
                    .overlay
                    .deletes
                    .iter()
                    .copied()
                    .filter(|id| committed.nodes.contains_key(id)),
            );
        }
        let mut visited = BTreeSet::new();
        while let Some(file) = files.pop_first() {
            if file == 1 || !visited.insert(file) || state.overlay.deleted_set.contains(&file) {
                continue;
            }
            let floor = state.overlay.truncate_floor.get(&file).copied();
            let size = state.overlay.size_override.get(&file).copied();
            let epoch = state
                .overlay
                .created
                .get(&file)
                .or_else(|| state.overlay.updated.get(&file))
                .map(|(epoch, _)| *epoch)
                .into_iter()
                .chain(size.map(|(epoch, _)| epoch))
                .chain(floor.map(|(epoch, _)| epoch))
                .max();
            let mut entry = self.stat_visible(state, committed, file)?;
            // A partial spill only persists the selected data. The dirty index
            // restores data-driven bounds without extending past those stripes.
            if !sync_full {
                entry.size = size.map_or_else(
                    || committed.nodes.get(&file).map_or(0, |node| node.size),
                    |(_, size)| size,
                );
            }
            files.insert(entry.parent_id);
            if let Some(epoch) = epoch {
                // An overlay rename can replace or move a committed sibling.
                // Its local replay needs the same dependency as the USB commit.
                if let Some(other) = committed
                    .child(entry.parent_id, &entry.name)
                    .filter(|&id| id != file)
                {
                    if state.overlay.deleted_set.contains(&other) {
                        overlay.deletes.insert(other);
                    } else {
                        files.insert(other);
                    }
                }
                overlay
                    .epochs
                    .insert(file, (epoch, floor.map(|(epoch, _)| epoch)));
                overlay.nodes.push(StagedNode {
                    entry,
                    truncate_floor: floor.map(|(_, floor)| floor),
                });
            }
        }
        Ok(overlay)
    }

    fn save_spill_chunk(
        &self,
        stage: &mut Stage,
        entries: Vec<PreparedStripe>,
        overlay: SpillOverlay,
        sync_full: bool,
    ) -> Result<()> {
        if entries.is_empty() && overlay.nodes.is_empty() && overlay.deletes.is_empty() {
            return Ok(());
        }
        let spill_bytes = entries.iter().map(|entry| entry.data.len()).sum();
        let saved_metas = stage.save_entries(
            entries,
            &overlay.nodes,
            &overlay.epochs,
            &overlay.deletes,
            sync_full,
        )?;
        {
            let mut state = self.lock_mutable();
            for node in &overlay.nodes {
                if state.overlay.created.contains_key(&node.entry.id) {
                    state.staged_local_nodes.insert(node.entry.id);
                }
            }
            for (file, idx, meta) in saved_metas {
                let previous = state.staged.entry(file).or_default().insert(idx, meta);
                if let Some(ram_map) = state.ram.get_mut(&file) {
                    if ram_map.get(&idx).is_some_and(|s| Some(s.ver) == meta.ram_version) {
                        ram_map.remove(&idx);
                    }
                    if ram_map.is_empty() {
                        state.ram.remove(&file);
                    }
                }
                if previous.is_some_and(|old| {
                    old.modified > meta.modified || old.logical_end > meta.logical_end
                }) {
                    state.refresh_dirty_bounds(file);
                }
            }
            self.refresh_counters(&state);
        }
        self.reclaimer.note_spill(spill_bytes);
        Ok(())
    }

    fn take_overlay_snapshot(&self) -> OverlaySnapshot {
        let mut state = self.lock_mutable();
        let epoch = state.overlay.epoch;
        let created: BTreeMap<u64, FileEntry> = state
            .overlay
            .created
            .iter()
            .map(|(&id, (_, n))| (id, n.clone()))
            .collect();
        state
            .overlay
            .in_flight_created
            .extend(created.keys().copied());
        let updated: BTreeMap<u64, FileEntry> = state
            .overlay
            .updated
            .iter()
            .map(|(&id, (_, n))| (id, n.clone()))
            .collect();
        let size_override: BTreeMap<u64, u64> = state
            .overlay
            .size_override
            .iter()
            .map(|(&id, &(_, s))| (id, s))
            .collect();
        let truncate_floor: BTreeMap<u64, u64> = state
            .overlay
            .truncate_floor
            .iter()
            .map(|(&id, &(_, f))| (id, f))
            .collect();
        let deletes = state.overlay.deletes.clone();
        OverlaySnapshot {
            epoch,
            created,
            updated,
            size_override,
            truncate_floor,
            deferred_sizes: BTreeSet::new(),
            deletes,
        }
    }

    fn rollback_overlay_snapshot(&self, snap: &OverlaySnapshot) {
        let mut state = self.lock_mutable();
        state.dir_cache.clear();
        for id in snap.created.keys() {
            state.overlay.in_flight_created.remove(id);
            // If deleted while in-flight, it was never committed to USB, so drop from deleted_set!
            if state.overlay.deleted_set.remove(id) {
                state.overlay.deletes.retain(|d| d != id);
            }
        }
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        state.overlay.rebuild_child_deltas(&committed);
    }

    fn finish_overlay_snapshot(&self, snap: &OverlaySnapshot) {
        let mut state = self.lock_mutable();
        let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
        state.dir_cache.clear();
        for (&id, _) in &snap.created {
            state.overlay.in_flight_created.remove(&id);
            state.staged_local_nodes.remove(&id);
            if let Some(&(ep, _)) = state.overlay.created.get(&id) {
                if ep <= snap.epoch {
                    state.overlay.created.remove(&id);
                } else if let Some((_, newer)) = state.overlay.created.remove(&id) {
                    // Modified concurrently while being created: promote to `updated`.
                    state.overlay.updated.insert(id, (ep, newer));
                }
            }
        }
        for (&id, _) in &snap.updated {
            if state
                .overlay
                .updated
                .get(&id)
                .is_some_and(|&(ep, _)| ep <= snap.epoch)
            {
                state.overlay.updated.remove(&id);
            }
        }
        for (&id, _) in &snap.size_override {
            if state
                .overlay
                .size_override
                .get(&id)
                .is_some_and(|&(ep, _)| ep <= snap.epoch)
            {
                state.overlay.size_override.remove(&id);
            }
        }
        for (&id, _) in &snap.truncate_floor {
            if state
                .overlay
                .truncate_floor
                .get(&id)
                .is_some_and(|&(ep, _)| ep <= snap.epoch)
            {
                state.overlay.truncate_floor.remove(&id);
            }
        }
        if !snap.deletes.is_empty() {
            let committed_dels: BTreeSet<u64> = snap.deletes.iter().copied().collect();
            state
                .overlay
                .deletes
                .retain(|id| !committed_dels.contains(id));
            for id in &committed_dels {
                state.overlay.deleted_set.remove(id);
                state.ram.remove(id);
                state.staged.remove(id);
                state.dirty_bounds.remove(id);
            }
        }
        state.overlay.rebuild_child_deltas(&committed);
        self.refresh_counters(&state);
        if state.overlay.op_count() == 0 {
            let mut wake = self.wakeup.0.lock().unwrap();
            wake.meta_deadline = None;
            wake.meta_max_deadline = None;
        }
    }

    /// Flushes any pending WriteBack metadata overlay (creates, updates, renames, sizes, deletes)
    /// into ONE batched `commit.v5` record.
    fn flush_overlay_with_publisher(
        &self,
        pub_guard: &mut Publisher,
        include_data: bool,
    ) -> Result<bool> {
        if include_data {
            return self.destage_one_batch(pub_guard, None, false, false);
        }
        let snap = self.take_overlay_snapshot();
        if snap.is_empty() {
            return Ok(false);
        }
        let result = self.commit_batch_with_overlay(pub_guard, &snap, Vec::new(), Vec::new());
        match result {
            Ok(()) => Ok(true),
            Err(error) => {
                self.rollback_overlay_snapshot(&snap);
                Err(error)
            }
        }
    }

    /// Destages one batch (up to 16 MiB across up to 256 files) PLUS any pending metadata overlay
    /// in a SINGLE `commit.v5` record.
    ///
    /// When `staged_only` is false, drains from `stage.db` first and then directly from `RAM`
    /// without double-writing BLOBs through SQLite.
    fn destage_one_batch(
        &self,
        pub_guard: &mut Publisher,
        only_file: Option<u64>,
        staged_only: bool,
        skip_hot: bool,
    ) -> Result<bool> {
        let max_bytes = writer::destage_batch_bytes().max(self.storage.stripe);
        let skip_files: BTreeSet<u64> = if skip_hot && self.auto_tier_active() {
            self.lock_mutable().hot_files.keys().copied().collect()
        } else {
            BTreeSet::new()
        };
        let snap = self.take_overlay_snapshot();

        let stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let stage_batches = match stage_guard
            .as_ref()
            .map(|stage| {
                stage.freeze_multi(
                    only_file,
                    max_bytes,
                    DESTAGE_MAX_FILES_PER_COMMIT,
                    &skip_files,
                    &BTreeSet::new(),
                )
            })
            .transpose()
        {
            Ok(batches) => batches,
            Err(error) => {
                self.rollback_overlay_snapshot(&snap);
                return Err(error);
            }
        };
        let staged_bytes = stage_batches.as_ref().map_or(0, |rows| rows.bytes());

        // 2. If not staged_only and we still have batch capacity, pull directly from RAM!
        let ram_batches = if !staged_only && staged_bytes < max_bytes {
            let remaining_bytes = max_bytes - staged_bytes;
            let staged_files: BTreeSet<u64> =
                stage_batches.iter().flat_map(|rows| rows.files()).collect();
            let mut state = self.lock_mutable();
            let mut taken_bytes = 0;
            let mut taken_rows = 0;
            let mut out = Vec::new();
            for (&file_id, stripes_map) in state
                .ram
                .iter()
                .filter(|(f, _)| only_file.is_none_or(|id| id == **f))
            {
                if snap.deletes.contains(&file_id)
                    || state.overlay.deleted_set.contains(&file_id)
                    || skip_files.contains(&file_id)
                {
                    continue;
                }
                if staged_files.contains(&file_id) {
                    // Don't mix stage + RAM for the same file in one commit to keep version ordering trivial.
                    continue;
                }
                if out.len() + staged_files.len() >= DESTAGE_MAX_FILES_PER_COMMIT {
                    break;
                }
                if taken_bytes >= remaining_bytes || taken_rows >= 8192 {
                    break;
                }
                let mut batch = RamDrainBatch {
                    file_id,
                    size: 0,
                    modified: i64::MIN,
                    stripes: Stripes::new(),
                    ram_versions: Vec::new(),
                };
                for (&idx, s) in stripes_map {
                    if taken_bytes + s.data.len() > remaining_bytes || taken_rows >= 8192 {
                        break;
                    }
                    batch.size = batch.size.max(s.end);
                    batch.modified = batch.modified.max(s.modified);
                    batch.ram_versions.push((idx, s.ver));
                    batch.stripes.insert(idx, s.data.clone());
                    taken_bytes += s.data.len();
                    taken_rows += 1;
                }
                if !batch.stripes.is_empty() {
                    out.push(batch);
                }
            }
            state
                .publishing_ram_files
                .extend(out.iter().map(|batch| batch.file_id));
            out
        } else {
            Vec::new()
        };

        drop(stage_guard);
        let stage_batches = match stage_batches.map(|rows| rows.decode()).transpose() {
            Ok(batches) => batches.unwrap_or_default(),
            Err(error) => {
                self.lock_mutable().publishing_ram_files.clear();
                self.rollback_overlay_snapshot(&snap);
                return Err(error);
            }
        };

        if snap.is_empty() && stage_batches.is_empty() && ram_batches.is_empty() {
            self.rollback_overlay_snapshot(&snap);
            return Ok(false);
        }

        let result = self.commit_batch_with_overlay(pub_guard, &snap, stage_batches, ram_batches);
        self.lock_mutable().publishing_ram_files.clear();
        match result {
            Ok(()) => Ok(true),
            Err(error) => {
                self.rollback_overlay_snapshot(&snap);
                Err(error)
            }
        }
    }

    fn commit_batch_with_overlay(
        &self,
        pub_guard: &mut Publisher,
        snap: &OverlaySnapshot,
        stage_batches: Vec<super::stage::Batch>,
        ram_batches: Vec<RamDrainBatch>,
    ) -> Result<()> {
        let batch = self.build_batch(snap, stage_batches, ram_batches, None)?;
        if batch.ops.is_empty() {
            self.finish_overlay_snapshot(snap);
            return Ok(());
        }
        self.publish_internal(
            pub_guard,
            batch.ops,
            batch.stripes,
            &batch.staged,
            &batch.ram,
            std::slice::from_ref(snap),
        )
    }

    fn build_batch(
        &self,
        snap: &OverlaySnapshot,
        stage_batches: Vec<super::stage::Batch>,
        ram_batches: Vec<RamDrainBatch>,
        planned: Option<(&View, Option<&BTreeMap<u64, FileEntry>>)>,
    ) -> Result<BatchInput> {
        let stripe_u64 = self.storage.stripe as u64;
        let deleted_set: BTreeSet<u64> = snap.deletes.iter().copied().collect();

        // Build per-file Node + Stripes + Zero ops cleanly from `committed` + `snap` + batches.
        let mut nodes_by_id = BTreeMap::<u64, FileEntry>::new();
        let mut file_stripes = FileStripes::new();
        let mut ops = Vec::<Operation>::new();
        let mut staged_versions = Vec::<(u64, u64, u64)>::new();
        let mut ram_versions = Vec::<(u64, u64, u64)>::new();

        for &id in &snap.deletes {
            ops.push(Operation::Delete(id));
        }

        // Snapshot committed sizes & mappings for any touched files.
        let mut touched_ids = BTreeSet::<u64>::new();
        touched_ids.extend(snap.created.keys().copied());
        touched_ids.extend(snap.updated.keys().copied());
        touched_ids.extend(snap.size_override.keys().copied());
        touched_ids.extend(snap.truncate_floor.keys().copied());
        for b in &stage_batches {
            if !deleted_set.contains(&b.file_id) {
                touched_ids.insert(b.file_id);
            }
        }
        for b in &ram_batches {
            if !deleted_set.contains(&b.file_id) {
                touched_ids.insert(b.file_id);
            }
        }

        let mut base_nodes = BTreeMap::<u64, (FileEntry, u64)>::new(); // (node, committed_size)
        let mut boundary_reads = Vec::<(u64, u64, usize)>::new();
        let mut suspect_check_stripes = Vec::<(u64, u64)>::new();

        {
            let guard;
            let (committed, pending_nodes) = match planned {
                Some(planned) => planned,
                None => {
                    guard = self.committed.read().unwrap_or_else(|e| e.into_inner());
                    (&*guard, None)
                }
            };
            for &id in &touched_ids {
                if deleted_set.contains(&id) {
                    continue;
                }
                let base_node = pending_nodes
                    .and_then(|nodes| nodes.get(&id))
                    .or_else(|| committed.nodes.get(&id));
                let committed_size = base_node.map_or(0, |n| n.size);
                let mut node = if let Some(created) = snap.created.get(&id) {
                    created.clone()
                } else if let Some(updated) = snap.updated.get(&id) {
                    let mut n = updated.clone();
                    n.size = committed_size;
                    n
                } else {
                    base_node.cloned().ok_or(PoolError::NotFound)?
                };
                if node.kind == NodeKind::Directory {
                    node.size = 0;
                    nodes_by_id.insert(id, node);
                    continue;
                }
                base_nodes.insert(id, (node, committed_size));
            }

            // Collect any boundary stripes needed for partial truncates not already covered by batch stripes.
            let mut batch_stripe_keys = BTreeSet::<(u64, u64)>::new();
            for b in &stage_batches {
                for &idx in b.stripes.keys() {
                    batch_stripe_keys.insert((b.file_id, idx));
                    if self.groups_for_stripe(&committed, b.file_id, idx).next().is_some()
                    {
                        suspect_check_stripes.push((b.file_id, idx));
                    }
                }
            }
            for b in &ram_batches {
                for &idx in b.stripes.keys() {
                    batch_stripe_keys.insert((b.file_id, idx));
                    if self.groups_for_stripe(&committed, b.file_id, idx).next().is_some()
                    {
                        suspect_check_stripes.push((b.file_id, idx));
                    }
                }
            }
            for (&id, &floor) in &snap.truncate_floor {
                if deleted_set.contains(&id) {
                    continue;
                }
                let committed_size = committed.nodes.get(&id).map_or(0, |n| n.size);
                if floor < committed_size && floor % stripe_u64 != 0 {
                    let b_idx = floor / stripe_u64;
                    if !batch_stripe_keys.contains(&(id, b_idx))
                        && self.groups_for_stripe(&committed, id, b_idx).next().is_some()
                    {
                        boundary_reads.push((id, b_idx, (floor % stripe_u64) as usize));
                    }
                }
            }
        }

        // Perform any suspect checks / partial truncate reads outside all locks.
        for (fid, idx) in suspect_check_stripes {
            let suspect_hit = {
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                let hit = self.groups_for_stripe(&committed, fid, idx).any(|gid| {
                        self.suspect
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .contains(&gid)
                    });
                hit
            };
            if suspect_hit {
                return Err(invalid("write touches an unprotected GROUP"));
            }
        }
        for (fid, b_idx, tail) in boundary_reads {
            let mut plain = Arc::unwrap_or_clone(self.read_committed_stripe(fid, b_idx, true)?);
            plain[tail..].fill(0);
            file_stripes
                .entry(fid)
                .or_default()
                .insert(b_idx, plain.into());
        }

        // Merge stage batches and RAM batches.
        let mut batch_sizes = BTreeMap::<u64, (u64, i64)>::new();
        for batch in stage_batches {
            if deleted_set.contains(&batch.file_id) {
                continue;
            }
            for (idx, ver) in batch.versions {
                staged_versions.push((batch.file_id, idx, ver));
            }
            let entry = batch_sizes.entry(batch.file_id).or_insert((0, i64::MIN));
            entry.0 = entry.0.max(batch.size);
            entry.1 = entry.1.max(batch.modified);
            file_stripes
                .entry(batch.file_id)
                .or_default()
                .extend(batch.stripes);
        }
        for batch in ram_batches {
            if deleted_set.contains(&batch.file_id) {
                continue;
            }
            for (idx, ver) in batch.ram_versions {
                ram_versions.push((batch.file_id, idx, ver));
            }
            let entry = batch_sizes.entry(batch.file_id).or_insert((0, i64::MIN));
            entry.0 = entry.0.max(batch.size);
            entry.1 = entry.1.max(batch.modified);
            file_stripes
                .entry(batch.file_id)
                .or_default()
                .extend(batch.stripes);
        }

        // Compute final size & explicit ZERO gaps for every touched file.
        for (id, (mut node, committed_size)) in base_nodes {
            let floor = snap
                .truncate_floor
                .get(&id)
                .copied()
                .unwrap_or(committed_size)
                .min(committed_size);
            let explicit_size = snap.size_override.get(&id).copied();
            let batch_info = batch_sizes.get(&id).copied();

            let mut target_size = explicit_size.unwrap_or(floor).max(floor);
            if let Some((b_size, b_mod)) = batch_info {
                target_size = target_size.max(b_size);
                if !snap.updated.contains_key(&id) {
                    node.modified_ns = node.modified_ns.max(b_mod);
                    node.last_write_ns = node.modified_ns;
                }
            }
            // Drop any stripes beyond target_size (e.g. if truncated).
            let target_limit = target_size.div_ceil(stripe_u64);
            if let Some(stripes) = file_stripes.get_mut(&id) {
                stripes.split_off(&target_limit);
                if stripes.is_empty() {
                    file_stripes.remove(&id);
                }
            }

            // A truncate followed by an extension must discard old bytes even
            // when the final size reaches the old EOF again.
            let clear_end = committed_size.min(target_size);
            let mut cursor = floor.div_ceil(stripe_u64) * stripe_u64;
            if cursor < clear_end {
                for idx in file_stripes.get(&id).into_iter().flat_map(|stripes| stripes.keys()) {
                    let start = idx * stripe_u64;
                    if start >= cursor && start < clear_end {
                        clear_extents(&mut ops, id, cursor, start);
                        cursor = start + stripe_u64;
                    }
                }
                clear_extents(&mut ops, id, cursor, clear_end);
            }
            node.size = target_size;
            nodes_by_id.insert(id, node);
        }

        for mut node in nodes_by_id.into_values() {
            node.tier = FileTier::Normal;
            ops.push(Operation::Node(node));
        }

        Ok(BatchInput {
            ops,
            stripes: file_stripes,
            staged: staged_versions,
            ram: ram_versions,
        })
    }

    pub(super) fn publish_direct(
        &self,
        pub_guard: &mut Publisher,
        ops: Vec<Operation>,
        file_stripes: FileStripes,
    ) -> Result<()> {
        self.flush_overlay_with_publisher(pub_guard, false)?;
        self.publish_internal(pub_guard, ops, file_stripes, &[], &[], &[])
    }

    fn publish_internal(
        &self,
        pub_guard: &mut Publisher,
        ops: Vec<Operation>,
        file_stripes: FileStripes,
        staged_versions: &[(u64, u64, u64)],
        ram_versions: &[(u64, u64, u64)],
        snapshots: &[OverlaySnapshot],
    ) -> Result<()> {
        if let Some(fault) = self.reclaimer.fault() {
            return Err(PoolError::PoolFaulted(fault.reason));
        }
        let writer = match pub_guard.writer.as_mut() {
            Some(w) => {
                if let Some(tx_id) = w.unknown {
                    return Err(PoolError::OutcomeUnknown {
                        tx_id,
                        source: Box::new(invalid("publisher requires reopening")),
                    });
                }
                if w.blocked {
                    return Err(PoolError::UnsupportedV5Operation(
                        "write to a read-only or closed pool",
                    ));
                }
                w
            }
            None => {
                return Err(PoolError::UnsupportedV5Operation(
                    "write to a read-only or closed pool",
                ));
            }
        };

        let tx = Uuid::new_v4();
        let deleted: Vec<u64> = ops
            .iter()
            .filter_map(|op| match op {
                Operation::Delete(id) => Some(*id),
                _ => None,
            })
            .collect();
        let mut retired = super::replay::RetiredBackings::default();
        let raw_streaks = {
            let state = self.lock_mutable();
            file_stripes
                .keys()
                .filter_map(|file| state.raw_streaks.get(file).map(|&streak| (*file, streak)))
                .collect()
        };

        let mut node_epochs = NodeEpochs::new();
        for snap in snapshots {
            snap.record_node_epochs(&mut node_epochs);
        }
        let commit_result = writer.commit(
            &self.storage,
            &self.manifest,
            &self.committed,
            tx,
            ops,
            file_stripes,
            &raw_streaks,
            self.io_timeout,
            |parent| self.record_pending(tx, parent, staged_versions, &node_epochs),
        );

        let (updated_raw_streaks, cursors, retired_packs, committed_bytes) = match commit_result {
            Ok(res) => res,
            Err(error) => {
                self.sync_writer_flags(pub_guard);
                return Err(error);
            }
        };
        retired.packs = retired_packs;
        let result = self
            .complete_publication(
                writer,
                tx,
                staged_versions,
                ram_versions,
                &deleted,
                updated_raw_streaks,
                &node_epochs,
                snapshots,
                committed_bytes,
            )
            .map(|_| self.enqueue_reclaim(retired, cursors));
        if let Some(pipeline) = &self.pipeline {
            let view = self
                .committed
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let mut state = pipeline.state.lock().unwrap();
            state.planned_view = Arc::new(view);
            state.placement = writer.placement.clone();
            state.head = writer.head;
            state.raw_streaks = self.lock_mutable().raw_streaks.clone();
            if writer.blocked {
                state.faulted = true;
            }
        }
        self.sync_writer_flags(pub_guard);
        result
    }

    fn record_pending(
        &self,
        tx: Uuid,
        parent: codec::Hash,
        staged: &[(u64, u64, u64)],
        node_epochs: &NodeEpochs,
    ) -> Result<()> {
        let bindings = stage::PendingBindings::new(staged, node_epochs);
        if let Some(stage) = self
            .stage_db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            stage.pending(tx, parent, &bindings)?;
        }
        Ok(())
    }

    fn complete_publication(
        &self,
        writer: &mut Writer,
        tx: Uuid,
        staged_versions: &[(u64, u64, u64)],
        ram_versions: &[(u64, u64, u64)],
        deleted: &[u64],
        updated_raw_streaks: BTreeMap<u64, u8>,
        node_epochs: &NodeEpochs,
        snapshots: &[OverlaySnapshot],
        committed_bytes: u64,
    ) -> Result<()> {
        let _spill = self.stage_spill.lock().unwrap();
        // A local flush can copy pinned RAM while USB is busy. Retire those
        // copies only if they still represent the RAM version that committed.
        let mut stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let mut committed_versions = staged_versions.to_vec();
        {
            let state = self.lock_mutable();
            for &(file, idx, version) in ram_versions {
                if let Some(meta) = state.staged.get(&file).and_then(|map| map.get(&idx)) {
                    if meta.ram_version == Some(version) {
                        committed_versions.push((file, idx, meta.version));
                    }
                }
            }
        }
        {
            if let Some(stage) = stage_guard.as_mut() {
                if let Err(source) =
                    self.storage
                        .publication
                        .sqlite(super::publication::Target::Stage, || {
                            stage.complete(
                                tx,
                                writer.head.hash,
                                &committed_versions,
                                deleted.iter().copied(),
                                node_epochs.keys().copied(),
                            )
                        })
                {
                    writer.unknown = Some(tx);
                    let error = PoolError::OutcomeUnknown {
                        tx_id: tx,
                        source: Box::new(source),
                    };
                    writer.block(&self.storage, &error);
                    return Err(error);
                }
            }
        }

        // Remove completed versions from RAM & staged_index under brief mutable lock.
        {
            let mut state = self.lock_mutable();
            for (id, streak) in updated_raw_streaks {
                if streak == 0 {
                    state.raw_streaks.remove(&id);
                } else {
                    state.raw_streaks.insert(id, streak);
                }
            }
            for &(file, idx, ver) in &committed_versions {
                if let Some(map) = state.staged.get_mut(&file) {
                    if map.get(&idx).is_some_and(|m| m.version == ver) {
                        map.remove(&idx);
                    }
                    if map.is_empty() {
                        state.staged.remove(&file);
                    }
                }
            }
            for &(file, idx, ver) in ram_versions {
                if let Some(map) = state.ram.get_mut(&file) {
                    if map.get(&idx).is_some_and(|s| s.ver == ver) {
                        map.remove(&idx);
                    }
                    if map.is_empty() {
                        state.ram.remove(&file);
                    }
                }
            }
            for &id in deleted {
                state.staged_local_nodes.remove(&id);
                state.ram.remove(&id);
                state.staged.remove(&id);
                state.dirty_bounds.remove(&id);
                state.raw_streaks.remove(&id);
                state.hot_files.remove(&id);
                state.random_writes.remove(&id);
                state.last_write_end.remove(&id);
            }
            for file in committed_versions
                .iter()
                .chain(ram_versions)
                .map(|&(file, _, _)| file)
                .collect::<BTreeSet<_>>()
            {
                state.refresh_dirty_bounds(file);
            }
            self.refresh_counters(&state);
            // Cached writes maintain the logical byte count incrementally.
            if !self.is_writeback_cached() {
                let committed = self.committed.read().unwrap_or_else(|e| e.into_inner());
                self.logical_usb_bytes
                    .store(compute_logical_bytes(&committed), Relaxed);
            }
        }
        for snap in snapshots {
            self.finish_overlay_snapshot(snap);
        }
        self.destage_committed_bytes
            .fetch_add(committed_bytes, Relaxed);
        Ok(())
    }

    fn enqueue_reclaim(
        &self,
        retired: RetiredBackings,
        cursors: super::storage::BackingCursors,
    ) {
        if let Some(pipeline) = self
            .pipeline
            .as_ref()
            .filter(|_| !cursors.is_empty() || !retired.packs.is_empty())
        {
            let mut state = pipeline.state.lock().unwrap();
            state.reserved_cursors.extend(cursors);
            for &(member, pack) in &retired.packs {
                let member = u32::from(member);
                let root = &self.storage.roots[&member];
                let path = super::storage::pack_path(root, pack);
                state.reserved_cursors.remove(&(member, path));
            }
        }
        self.reclaimer.enqueue(retired);
    }

    fn schedule(&self, delay: Duration) {
        let (lock, ready) = &*self.wakeup;
        let mut wake = lock.lock().unwrap();
        let now = Instant::now();
        let when = now.checked_add(delay).unwrap_or(now);
        if wake.deadline.is_none_or(|old| when < old) {
            wake.deadline = Some(when);
            ready.notify_one();
        }
    }

    fn schedule_meta(&self) {
        let state = self.lock_mutable();
        let ops = state.overlay.op_count();
        if ops == 0 {
            return;
        }
        let (lock, ready) = &*self.wakeup;
        let mut wake = lock.lock().unwrap();
        let now = Instant::now();
        if wake.meta_deadline.is_none_or(|old| old > now) {
            let deadline = if ops >= META_BATCH_MAX_OPS {
                now
            } else {
                let max = wake
                    .meta_max_deadline
                    .get_or_insert(now + META_BATCH_MAX_DELAY);
                (now + META_BATCH_DELAY).min(*max)
            };
            wake.meta_deadline = Some(deadline);
            ready.notify_one();
        }
    }

    fn epoch_max_age(&self) -> Duration {
        if self.grace.is_zero() {
            Duration::from_millis(150)
        } else {
            epoch::EPOCH_MAX_AGE
        }
    }

    fn epoch_warmup(&self, state: &PipelineState, urgent: bool) -> bool {
        !urgent
            && state.warmup_committed_bytes < epoch::STREAM_SLICE_BYTES as u64
            && self.storage.has_unmeasured_member()
    }

    fn epoch_close_goal(&self, state: &PipelineState, urgent: bool) -> (u64, Duration) {
        let target = if self.epoch_warmup(state, urgent) {
            epoch::STREAM_SLICE_BYTES as u64
        } else {
            writer::destage_batch_bytes() as u64
        };
        let max_age = self.epoch_max_age();
        if !urgent && state.usb_idle() {
            (target.min(4 * 1024 * 1024), max_age.min(Duration::from_millis(500)))
        } else {
            (target, max_age)
        }
    }

    fn close_open_epoch<'a>(
        &'a self,
        planning: MutexGuard<'_, ()>,
        mut state: MutexGuard<'a, PipelineState>,
        urgent: bool,
    ) -> MutexGuard<'a, PipelineState> {
        let Some(mut epoch) = state.open_epoch.take() else {
            return state;
        };
        // Keep the detached epoch in flight while preparing its append offsets.
        self.preparing_epoch.store(true, Relaxed);
        let view = Arc::clone(&state.planned_view);
        let placement = state.placement.clone();
        let raw = state.raw_streaks.clone();
        let cursors = state.reserved_cursors.clone();
        let unpublished = state.inflight_log_bytes.saturating_sub(epoch.log_estimate as u64);
        drop(state);
        drop(planning);

        let prepare_started = self.epoch_prepare_timings.as_ref().map(|_| Instant::now());
        let prepared = self.prepare_epoch(&mut epoch, &view, &placement, &raw, &cursors, unpublished);
        if let (Some(timings), Some(started)) = (&self.epoch_prepare_timings, prepare_started) {
            timings.lock().unwrap().insert(epoch.id, started.elapsed());
        }
        drop(view);
        let pipeline = self.pipeline.as_ref().unwrap();
        let mut state = pipeline.state.lock().unwrap();
        let io = self.storage.io.as_ref().unwrap();
        let tickets = prepared.and_then(|(prepared, plan)| {
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            for (member, writes) in prepared.writes {
                for append in &writes {
                    *epoch.members.entry(member).or_default() += append.bytes.len();
                    let end = append.expected_offset + append.bytes.len() as u64;
                    state.reserved_cursors.insert((member, append.path.clone()), end);
                }
                io.enqueue_writes(member, writes)
                    .map_err(|reason| PoolError::NotCommitted(Box::new(reason)))?;
            }
            Arc::make_mut(&mut state.planned_view).apply_plan(plan);
            state.raw_streaks.extend(prepared.raw_streaks.iter().map(|(&id, &streak)| (id, streak)));
            state.placement = prepared.placement.clone();
            epoch.ops = prepared.ops;
            epoch.raw_streaks = prepared.raw_streaks;
            epoch.placement = Some(prepared.placement);
            Ok(epoch.members.keys().map(|&id| io.sync_barrier(id, urgent)).collect())
        });
        if let Err(error) = &tickets {
            self.capture_epoch_failure(&mut state, error);
        }
        self.preparing_epoch.store(false, Relaxed);
        if let Err(message) = pipeline.sender.lock().unwrap().as_ref()
            .expect("epoch sender is open while preparing").send(ClosingEpoch { epoch, tickets })
        {
            if let Some(timings) = &self.epoch_prepare_timings {
                timings.lock().unwrap().remove(&message.0.epoch.id);
            }
            state.faulted = true;
            state.release(&message.0.epoch);
            io.cancel_pending_writes();
        }
        pipeline.changed.notify_all();
        if !state.faulted && self.unique_local_bytes.load(Relaxed) != 0 {
            self.schedule(Duration::ZERO);
        }
        state
    }

    fn capture_epoch_failure(&self, state: &mut PipelineState, error: &PoolError) {
        state.faulted = true;
        if state.failure.is_none() {
            self.storage.publication.flight.capture_fault(&error.to_string());
            let mut mutable = self.lock_mutable();
            mutable.blocked = true;
            if mutable.last_fault.is_none() {
                mutable.last_fault = Some(PoolFaultInfo::from_error(error));
            }
            if let PoolError::OutcomeUnknown { tx_id, .. } = error {
                mutable.unknown = Some(*tx_id);
            }
            state.failure = Some(epoch::EpochFailure::capture(error));
        }
    }

    fn prepare_epoch(
        &self,
        epoch: &mut OpenEpoch,
        view: &View,
        placement: &super::placement::V5Placement,
        raw: &BTreeMap<u64, u8>,
        cursors: &super::storage::BackingCursors,
        unpublished: u64,
    ) -> Result<(writer::PreparedEpochData, super::replay::CommitPlan)> {
        let mut prepared = Writer::prepare_epoch_data(
            &self.storage,
            &self.manifest,
            view,
            placement,
            epoch.coalesce_ops(),
            std::mem::take(&mut epoch.stripes),
            raw,
            cursors,
            unpublished,
        )?;
        let plan = prepared.plan(&self.storage, &self.manifest, view)?;
        Ok((prepared, plan))
    }

    fn wait_mutation(
        &self,
        target: impl Fn() -> Result<Option<u64>>,
    ) -> Result<MutexGuard<'_, ()>> {
        loop {
            let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
            let Some(pipeline) = &self.pipeline else {
                return Ok(planning);
            };
            let Some(id) = target()? else {
                return Ok(planning);
            };
            let mut state = pipeline.state.lock().unwrap();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            if !state.inflight_files.contains_key(&id) {
                let creating = self.lock_mutable().overlay.in_flight_created.contains(&id);
                if creating && self.publishing_metadata.load(Relaxed) {
                    drop(state);
                    drop(planning);
                    drop(self.publisher.lock().unwrap_or_else(|e| e.into_inner()));
                    continue;
                }
                return Ok(planning);
            }
            if state
                    .open_epoch
                    .as_ref()
                    .is_some_and(|open| open.files.contains(&id))
            {
                state = self.close_open_epoch(planning, state, true);
            } else {
                drop(planning);
            }
            drop(pipeline.changed.wait(state).unwrap());
        }
    }

    pub(super) fn stream_slice(
        &self,
        only_file: Option<u64>,
        skip_hot: bool,
        urgent: bool,
    ) -> Result<bool> {
        let pipeline = self.pipeline.as_ref().unwrap();
        let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
        if self.preparing_epoch.load(Relaxed) || self.publishing_metadata.load(Relaxed) {
            self.schedule(Duration::from_millis(20));
            return Ok(false);
        }
        let stripe = self.storage.stripe as u64;
        let limit = (self.manifest.ram_cache_bytes / 2)
            .min(epoch::MAX_INFLIGHT_BYTES)
            .max(stripe);
        let (
            planned,
            pending_nodes,
            mut stage_pins,
            ram_pins,
            open_stripes,
            capacity,
        ) = {
            let state = pipeline.state.lock().unwrap();
            let mutable = self.lock_mutable();
            if let Some(error) = &state.failure {
                return Err(error.to_error());
            }
            mutable.require_writer()?;
            if state.stopping {
                return Err(PoolError::UnsupportedV5Operation(
                    "v5 epoch planner is stopping",
                ));
            }
            let destructive =
                !mutable.overlay.deletes.is_empty() || !mutable.overlay.truncate_floor.is_empty();
            let small_create_burst = (2..=32).contains(&mutable.overlay.created.len())
                && self.ram_dirty_bytes.load(Relaxed) < 1024 * 1024;
            drop(mutable);
            if destructive {
                drop(self.close_open_epoch(planning, state, urgent));
                return Ok(false);
            }
            if state.faulted {
                return Err(PoolError::PoolFaulted(
                    "v5 epoch publisher requires reopening".into(),
                ));
            }
            let (target, max_age) = self.epoch_close_goal(&state, urgent);
            if state
                .open_epoch
                .as_ref()
                .is_some_and(|open| open.should_close(target, max_age))
            {
                drop(self.close_open_epoch(planning, state, urgent));
                return Ok(true);
            }
            // A slice pins newly created nodes against renames. Let a small burst
            // finish its create/write/rename sequence before taking that snapshot.
            if !urgent && only_file.is_none() && small_create_burst {
                let deadline = self.wakeup.0.lock().unwrap().meta_deadline;
                let now = Instant::now();
                if let Some(deadline) = deadline.filter(|&deadline| deadline > now) {
                    let until = state.open_epoch.as_ref().map_or(deadline - now, |open| {
                        (deadline - now).min(max_age.saturating_sub(open.started_at.elapsed()))
                    });
                    self.schedule(until);
                    return Ok(false);
                }
            }
            let max_epochs = if self.epoch_warmup(&state, urgent) {
                1
            } else {
                epoch::MAX_INFLIGHT_EPOCHS
            };
            let available = limit.saturating_sub(state.inflight_bytes);
            let target = self.epoch_close_goal(&state, urgent).0.max(stripe);
            let remaining = target.saturating_sub(state.open_epoch.as_ref().map_or(0, |open| open.data_bytes));
            if available < stripe
                || (state.open_epoch.is_none() && state.inflight_epochs >= max_epochs)
            {
                drop(self.close_open_epoch(planning, state, urgent));
                return Ok(false);
            }
            let stage_pins = state
                .inflight_stage_pins
                .values()
                .flatten()
                .copied()
                .collect::<BTreeSet<_>>();
            let ram_pins = state
                .inflight_ram_pins
                .values()
                .flat_map(|pins| pins.iter().map(|(&(file, idx), &ver)| (file, idx, ver)))
                .collect::<BTreeSet<_>>();
            let open_stripes = state
                .open_epoch
                .as_ref()
                .into_iter()
                .flat_map(|open| {
                    open.staged
                        .iter()
                        .chain(&open.ram)
                        .map(|&(file, idx, _)| (file, idx))
                })
                .collect::<BTreeSet<_>>();
            (
                Arc::clone(&state.planned_view),
                state.open_epoch.as_ref().map(|open| Arc::clone(&open.nodes)),
                stage_pins,
                ram_pins,
                open_stripes,
                available.min(remaining.max(stripe)),
            )
        };
        let max = capacity as usize;
        let stage_guard = self.stage_db.lock().unwrap_or_else(|e| e.into_inner());
        let skip_files = {
            let state = self.lock_mutable();
            for &(file, idx, ver) in &ram_pins {
                if let Some(meta) = state.staged.get(&file).and_then(|map| map.get(&idx)) {
                    if meta.ram_version == Some(ver) {
                        stage_pins.insert((file, idx, meta.version));
                    }
                }
            }
            for &(file, idx) in &open_stripes {
                if let Some(meta) = state
                    .staged
                    .get(&file)
                    .and_then(|stripes| stripes.get(&idx))
                {
                    stage_pins.insert((file, idx, meta.version));
                }
            }
            let mut skip = state.overlay.deleted_set.clone();
            skip.extend(state.overlay.truncate_floor.keys().copied());
            if skip_hot && self.auto_tier_active() {
                skip.extend(state.hot_files.keys().copied());
            }
            skip
        };
        let frozen = if self.stage_dirty_stripes.load(Relaxed) == 0 {
            None
        } else {
            stage_guard
                .as_ref()
                .map(|stage| {
                    stage.freeze_multi(
                        only_file,
                        max,
                        DESTAGE_MAX_FILES_PER_COMMIT,
                        &skip_files,
                        &stage_pins,
                    )
                })
                .transpose()?
        };
        let staged_files: BTreeSet<_> = frozen.iter().flat_map(|rows| rows.files()).collect();
        let mut left = max - frozen.as_ref().map_or(0, |rows| rows.bytes());
        let mut selected_rows = 0;
        let (ram, current_hot) = {
            let state = self.lock_mutable();
            // A file can be promoted while SQLite is yielding raw rows. Take
            // the tier and RAM version snapshot together so a post-promotion
            // write cannot be picked with a stale cold-file decision.
            let current_hot: BTreeSet<_> = if skip_hot && self.auto_tier_active() {
                state.hot_files.keys().copied().collect()
            } else {
                BTreeSet::new()
            };
            let mut batches = Vec::new();
            for (&file, stripes) in &state.ram {
                if left == 0 || batches.len() + staged_files.len() == DESTAGE_MAX_FILES_PER_COMMIT {
                    break;
                }
                if only_file.is_some_and(|id| id != file)
                    || skip_files.contains(&file)
                    || current_hot.contains(&file)
                    || staged_files.contains(&file)
                {
                    continue;
                }
                let mut batch = RamDrainBatch {
                    file_id: file,
                    size: 0,
                    modified: i64::MIN,
                    stripes: Stripes::new(),
                    ram_versions: Vec::new(),
                };
                for (&idx, buffered) in stripes {
                    if buffered.data.len() > left || selected_rows >= 8192 {
                        break;
                    }
                    if ram_pins.contains(&(file, idx, buffered.ver))
                        || open_stripes.contains(&(file, idx))
                    {
                        continue;
                    }
                    batch.size = batch.size.max(buffered.end);
                    batch.modified = batch.modified.max(buffered.modified);
                    batch.stripes.insert(idx, Arc::clone(&buffered.data));
                    batch.ram_versions.push((idx, buffered.ver));
                    left -= buffered.data.len();
                    selected_rows += 1;
                }
                if !batch.stripes.is_empty() {
                    batches.push(batch);
                }
            }
            (batches, current_hot)
        };
        pipeline
            .state
            .lock()
            .unwrap()
            .preparing_ram_pins
            .extend(ram.iter().flat_map(|batch| {
                batch
                    .ram_versions
                    .iter()
                    .map(|&(idx, ver)| (batch.file_id, idx, ver))
            }));
        drop(stage_guard);
        let mut staged = match frozen.map(|rows| rows.decode()).transpose() {
            Ok(batches) => batches.unwrap_or_default(),
            Err(error) => {
                pipeline.state.lock().unwrap().preparing_ram_pins.clear();
                return Err(error);
            }
        };
        staged.retain(|batch| !current_hot.contains(&batch.file_id));
        let consumed = staged.iter().flat_map(|batch| batch.stripes.values())
            .chain(ram.iter().flat_map(|batch| batch.stripes.values()))
            .map(|bytes| bytes.len() as u64).sum::<u64>();
        if staged.is_empty() && ram.is_empty() {
            drop(planned);
            drop(pending_nodes);
            let state = pipeline.state.lock().unwrap();
            if let Some(open) = &state.open_epoch {
                let (target, max_age) = self.epoch_close_goal(&state, urgent);
                if urgent || open.should_close(target, max_age) {
                    drop(self.close_open_epoch(planning, state, urgent));
                } else {
                    self.schedule(max_age.saturating_sub(open.started_at.elapsed()));
                }
            }
            return Ok(false);
        }
        let mut snap = self.take_overlay_snapshot();
        // Destructive metadata uses the synchronous lane after all earlier
        // epochs settle. It may retire a shared parity suffix.
        snap.deletes.clear();
        snap.truncate_floor.clear();
        snap.size_override.retain(|id, _| {
            if skip_files.contains(id) {
                snap.deferred_sizes.insert(*id);
                false
            } else {
                true
            }
        });
        let BatchInput {
            ops,
            stripes,
            staged,
            ram,
        } = match self.build_batch(&snap, staged, ram, Some((&planned, pending_nodes.as_deref()))) {
            Ok(input) => input,
            Err(error) => {
                pipeline.state.lock().unwrap().preparing_ram_pins.clear();
                self.rollback_overlay_snapshot(&snap);
                return Err(error);
            }
        };
        drop(planned);
        drop(pending_nodes);
        let mut state = pipeline.state.lock().unwrap();
        state.preparing_ram_pins.clear();
        if state.faulted {
            drop(state);
            self.rollback_overlay_snapshot(&snap);
            return Err(PoolError::PoolFaulted("v5 epoch publisher requires reopening".into()));
        }
        let (target, max_age) = self.epoch_close_goal(&state, urgent);
        let mut open = state.open_epoch.take().unwrap_or_else(|| {
            state.next_id += 1;
            state.inflight_epochs += 1;
            OpenEpoch::new(state.next_id)
        });
        state.inflight_bytes += consumed;
        state.inflight_log_bytes -= open.log_estimate as u64;
        open.data_bytes += consumed;
        for op in &ops {
            if let Operation::Node(node) = op {
                if open.files.insert(node.id) {
                    *state.inflight_files.entry(node.id).or_default() += 1;
                }
            }
        }
        state
            .inflight_stage_pins
            .entry(open.id)
            .or_default()
            .extend(staged.iter().copied());
        state
            .inflight_ram_pins
            .entry(open.id)
            .or_default()
            .extend(ram.iter().map(|&(f, i, v)| ((f, i), v)));
        open.extend_ops(ops, ram.len() + staged.len());
        state.inflight_log_bytes += open.log_estimate as u64;
        open.staged.extend(staged);
        open.ram.extend(ram);
        open.stripes.extend_aligned(stripes);
        open.snapshots.push(snap);
        let close = open.should_close(target, max_age) || state.inflight_bytes == limit;
        let remaining = max_age.saturating_sub(open.started_at.elapsed());
        state.open_epoch = Some(open);
        if close {
            drop(self.close_open_epoch(planning, state, urgent));
        } else {
            self.schedule(remaining);
        }
        Ok(true)
    }

    fn start_committer(self: &Arc<Self>) -> Result<()> {
        let Some(pipeline) = &self.pipeline else {
            return Ok(());
        };
        let (sender, receiver) = mpsc::channel();
        *pipeline.sender.lock().unwrap() = Some(sender);
        let pool = Arc::downgrade(self);
        let handle = thread::Builder::new()
            .name("usbpool-v5-commit".into())
            .spawn(move || {
                while let Ok(closing) = receiver.recv() {
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    pool.commit_epoch(closing);
                }
            })?;
        *self.commit_worker.lock().unwrap() = Some(handle);
        Ok(())
    }

    fn close_commit_queue(&self, discard_open: bool) {
        if let Some(pipeline) = &self.pipeline {
            let open = {
                let _planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
                let mut state = pipeline.changed.wait_while(pipeline.state.lock().unwrap(), |_| {
                    self.preparing_epoch.load(Relaxed)
                }).unwrap();
                state.stopping = true;
                let open = if discard_open {
                    state.open_epoch.take()
                } else {
                    None
                };
                if let Some(open) = &open {
                    state.release(open);
                }
                pipeline.sender.lock().unwrap().take();
                pipeline.changed.notify_all();
                open
            };
            if let Some(open) = open {
                for snap in &open.snapshots {
                    self.rollback_overlay_snapshot(snap);
                }
            }
        }
    }

    fn join_committer(&self) {
        if let Some(worker) = self.commit_worker.lock().unwrap().take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }

    fn commit_epoch(&self, ClosingEpoch { mut epoch, tickets }: ClosingEpoch) {
        let pipeline = self.pipeline.as_ref().unwrap();
        let io = self.storage.io.as_ref().unwrap();
        let prepare_time = self.epoch_prepare_timings.as_ref()
            .and_then(|timings| timings.lock().unwrap().remove(&epoch.id));
        let mut wait_time = None;
        let mut result = tickets.and_then(|tickets| {
            if pipeline.state.lock().unwrap().faulted {
                return Err(PoolError::PoolFaulted("v5 epoch publisher requires reopening".into()));
            }
            let timeout = writer::append_timeout(
                self.io_timeout, &io.limits(),
                epoch.members.iter().map(|(&id, &bytes)| (id, bytes)),
            );
            let started = prepare_time.map(|_| Instant::now());
            let result = io.wait_epoch(tickets, timeout);
            wait_time = started.map(|started| started.elapsed());
            result.map_err(|error| PoolError::NotCommitted(Box::new(error.reason)))
        });
        let mut writer = self.publisher.lock().unwrap().writer.take().unwrap();
        let mut publish_time = None;
        if result.is_ok() {
            let started = prepare_time.map(|_| Instant::now());
            result = self.publish_epoch(&mut writer, &mut epoch);
            publish_time = started.map(|started| started.elapsed());
        }
        if let Some(prepare_time) = prepare_time {
            let _ = writeln!(
                io::stderr().lock(),
                "v5_epoch_timing epoch={} prepare_ms={:.3} wait_epoch_ms={:.3} publish_ms={:.3} data_mib={:.3} member_bytes={:?} ok={}",
                epoch.id,
                prepare_time.as_secs_f64() * 1_000.0,
                wait_time.unwrap_or_default().as_secs_f64() * 1_000.0,
                publish_time.unwrap_or_default().as_secs_f64() * 1_000.0,
                epoch.data_bytes as f64 / (1024.0 * 1024.0),
                epoch.members,
                result.is_ok(),
            );
        }
        if let Err(error) = &result {
            {
                let mut state = pipeline.state.lock().unwrap();
                self.capture_epoch_failure(&mut state, error);
                io.cancel_pending_writes();
            }
            writer.block(&self.storage, error);
            *self.background_error.lock().unwrap() = Some(error.to_string());
        }
        {
            let mut publisher = self.publisher.lock().unwrap();
            if !writer.blocked {
                if let Some(error) = pipeline.state.lock().unwrap().failure.as_ref() {
                    writer.block(&self.storage, &error.to_error());
                }
            }
            publisher.writer = Some(writer);
            self.sync_writer_flags(&publisher);
        }
        if result.is_err() {
            for snap in &epoch.snapshots {
                self.rollback_overlay_snapshot(snap);
            }
        }
        let mut state = pipeline.state.lock().unwrap();
        let probe_target = epoch::STREAM_SLICE_BYTES as u64;
        if result.is_ok() && state.warmup_committed_bytes < probe_target {
            // Idle epochs can publish the probe in several smaller batches.
            state.warmup_committed_bytes += epoch.data_bytes;
            if state.warmup_committed_bytes >= probe_target || !self.storage.has_unmeasured_member() {
                state.warmup_committed_bytes = probe_target;
            }
        }
        state.release(&epoch);
        if state.faulted {
            if let Some(open) = state.open_epoch.take() {
                state.release(&open);
                drop(state);
                for snap in &open.snapshots {
                    self.rollback_overlay_snapshot(snap);
                }
                state = pipeline.state.lock().unwrap();
            }
        }
        let (target, max_age) = self.epoch_close_goal(&state, false);
        let due_open = state
            .open_epoch
            .as_ref()
            .is_some_and(|open| open.should_close(target, max_age));
        pipeline.changed.notify_all();
        drop(state);
        if result.is_ok() {
            self.schedule_meta();
            if due_open || self.has_cold_dirty_stripes() {
                self.schedule(Duration::ZERO);
            }
        }
    }

    fn publish_epoch(&self, writer: &mut Writer, epoch: &mut OpenEpoch) -> Result<()> {
        if let Some(fault) = self.reclaimer.fault() {
            return Err(PoolError::PoolFaulted(fault.reason));
        }
        writer.require_members(&self.storage, self.io_timeout)?;
        let ops = std::mem::take(&mut epoch.ops);
        let pool =
            Uuid::parse_str(&self.manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
        let seq = codec::end(writer.head.seq, 1)?;
        let bytes = codec::encode_commit(
            pool,
            seq,
            epoch.tx,
            writer.head.hash,
            &ops,
            self.storage.mask,
        )?;
        let record = codec::decode(&bytes, self.storage.mask)?;
        let plan = self
            .committed
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .plan(
                &record,
                self.storage.stripe as u64,
                self.storage.roots.len(),
                self.manifest.raid_mode,
            )?;
        super::placement::SpaceLedger {
            members: self
                .storage
                .cached_member_space(self.manifest.reserve_percent)?,
            log_budget: 0,
        }
        .settle(bytes.len() as u64, std::iter::empty())?;
        let mut node_epochs = NodeEpochs::new();
        for snap in &epoch.snapshots {
            snap.record_node_epochs(&mut node_epochs);
        }
        self.record_pending(epoch.tx, writer.head.hash, &epoch.staged, &node_epochs)?;
        let retired = super::replay::RetiredBackings {
            packs: plan.retired_packs.clone(),
        };
        let committed_bytes = writer.publish(
            &self.storage,
            &self.committed,
            epoch.tx,
            record,
            bytes,
            plan,
            self.io_timeout,
        )?;
        if let Some(placement) = epoch.placement.take() {
            writer.placement = placement;
        }
        self.complete_publication(
            writer,
            epoch.tx,
            &epoch.staged,
            &epoch.ram,
            &[],
            std::mem::take(&mut epoch.raw_streaks),
            &node_epochs,
            &epoch.snapshots,
            committed_bytes,
        )?;
        self.enqueue_reclaim(retired, Default::default());
        Ok(())
    }

    fn flush_background_metadata(&self) -> Result<()> {
        let planning = self.planning.lock().unwrap_or_else(|e| e.into_inner());
        let destructive = {
            let mutable = self.lock_mutable();
            if mutable.overlay.op_count() == 0 {
                return Ok(());
            }
            !mutable.overlay.deletes.is_empty() || !mutable.overlay.truncate_floor.is_empty()
        };
        let inflight = self.pipeline.as_ref().is_some_and(|pipeline| {
            pipeline.state.lock().unwrap().inflight_epochs != 0
        });
        let cold_dirty = self.has_cold_dirty_stripes();
        if inflight || cold_dirty {
            self.schedule(Duration::ZERO);
        }
        if inflight || (cold_dirty && !destructive) {
            return Ok(());
        }
        let Ok(mut publisher) = self.publisher.try_lock() else {
            self.schedule_meta();
            return Ok(());
        };
        let snap = self.take_overlay_snapshot();
        self.publishing_metadata.store(true, Relaxed);
        drop(planning);
        let result = self.commit_batch_with_overlay(&mut publisher, &snap, Vec::new(), Vec::new());
        if result.is_err() {
            self.rollback_overlay_snapshot(&snap);
        } else {
            self.schedule_meta();
            if self.has_cold_dirty_stripes() {
                self.schedule(Duration::ZERO);
            }
        }
        self.publishing_metadata.store(false, Relaxed);
        result
    }

    fn start_spill_worker(self: &Arc<Self>) -> Result<()> {
        let wakeup = Arc::clone(&self.spill_wakeup);
        let pool = Arc::downgrade(self);
        let worker = thread::Builder::new()
            .name("usbpool-v5-spill".into())
            .spawn(move || {
                let (signal, ready) = &*wakeup;
                loop {
                    let mut wake = ready
                        .wait_while(signal.lock().unwrap(), |wake| !wake.pending && !wake.stop)
                        .unwrap();
                    if wake.stop {
                        break;
                    }
                    wake.pending = false;
                    drop(wake);
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    let before = pool.ram_dirty_bytes.load(Relaxed);
                    if before == 0 || before < pool.spill_watermark() {
                        continue;
                    }
                    match pool.spill_ram_to_stage(None, false) {
                        Ok(()) => {
                            let after = pool.ram_dirty_bytes.load(Relaxed);
                            if after < before && after >= pool.spill_watermark() {
                                signal.lock().unwrap().pending = true;
                            }
                        }
                        Err(error) => {
                            *pool.background_error.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some(error.to_string());
                        }
                    }
                }
            })?;
        *self.spill_worker.lock().unwrap() = Some(worker);
        Ok(())
    }

    fn stop_spill_worker(&self) {
        let (signal, ready) = &*self.spill_wakeup;
        signal.lock().unwrap().stop = true;
        ready.notify_one();
        if let Some(worker) = self.spill_worker.lock().unwrap().take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }

    fn start_worker(self: &Arc<Self>) -> Result<()> {
        let wakeup = Arc::clone(&self.wakeup);
        let pool = Arc::downgrade(self);
        let worker = thread::Builder::new()
            .name("usbpool-v5-destage".into())
            .spawn(move || {
                let (signal, ready) = &*wakeup;
                loop {
                    let mut wake = signal.lock().unwrap();
                    while !wake.stop {
                        if let Some(deadline) = wake
                            .deadline
                            .into_iter()
                            .chain(wake.meta_deadline)
                            .min()
                        {
                            let until = deadline.saturating_duration_since(Instant::now());
                            if until.is_zero() {
                                break;
                            }
                            wake = ready.wait_timeout(wake, until).unwrap().0;
                        } else {
                            wake = ready.wait(wake).unwrap();
                        }
                    }
                    if wake.stop {
                        break;
                    }
                    let now = Instant::now();
                    let destage = wake.deadline.is_some_and(|d| d <= now);
                    if destage {
                        wake.deadline = None;
                    }
                    let meta = wake.meta_deadline.is_some_and(|d| d <= now);
                    if meta {
                        wake.meta_deadline = None;
                        wake.meta_max_deadline = None;
                    }
                    drop(wake);
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    let next_tier_wake = if destage { pool.maintain_tiers() } else { None };
                    let data_result = (|| {
                        let mut did_data = false;
                        if destage {
                            while pool.stream_slice(None, true, false)? {
                                did_data = true;
                            }
                        }
                        Ok(did_data)
                    })();
                    let meta_result = if meta {
                        pool.flush_background_metadata()
                    } else {
                        Ok(())
                    };
                    let result = data_result.and_then(|did_data| meta_result.map(|()| did_data));
                    match result {
                        Ok(did_data) => {
                            *pool
                                .background_error
                                .lock()
                                .unwrap_or_else(|e| e.into_inner()) = None;
                            if did_data && pool.has_cold_dirty_stripes() {
                                pool.schedule(pool.cooldown);
                            } else if let Some(wait) = next_tier_wake {
                                pool.schedule(wait);
                            }
                        }
                        Err(error) => {
                            *pool
                                .background_error
                                .lock()
                                .unwrap_or_else(|e| e.into_inner()) = Some(error.to_string());
                            if !pool.is_read_only() {
                                pool.schedule(pool.grace.max(Duration::from_secs(1)));
                            }
                        }
                    }
                }
            })?;
        *self.worker.lock().unwrap() = Some(worker);
        Ok(())
    }

    fn stop_worker(&self) {
        let (lock, ready) = &*self.wakeup;
        lock.lock().unwrap().stop = true;
        ready.notify_one();
        if let Some(worker) = self.worker.lock().unwrap().take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}

impl Drop for V5Pool {
    fn drop(&mut self) {
        self.stop_spill_worker();
        self.stop_worker();
        self.close_commit_queue(true);
        self.join_committer();
        self.reclaimer.stop();
    }
}

fn extend_dirty_bounds(bounds: &mut BTreeMap<u64, (u64, i64)>, file: u64, end: u64, modified: i64) {
    let entry = bounds.entry(file).or_insert((0, i64::MIN));
    entry.0 = entry.0.max(end);
    entry.1 = entry.1.max(modified);
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct RmwSource {
    stage_version: Option<u64>,
    truncate_floor: Option<u64>,
    mapping_revision: Option<u64>,
}

impl Mutable {
    fn refresh_dirty_bounds(&mut self, file: u64) {
        self.dirty_bounds.remove(&file);
        if let Some(stripes) = self.staged.get(&file) {
            for meta in stripes.values() {
                extend_dirty_bounds(
                    &mut self.dirty_bounds,
                    file,
                    meta.logical_end,
                    meta.modified,
                );
            }
        }
        if let Some(stripes) = self.ram.get(&file) {
            for stripe in stripes.values() {
                extend_dirty_bounds(&mut self.dirty_bounds, file, stripe.end, stripe.modified);
            }
        }
    }

    fn rmw_source(&self, id: u64, idx: u64, mapping_revision: Option<u64>) -> RmwSource {
        RmwSource {
            stage_version: self
                .staged
                .get(&id)
                .and_then(|map| map.get(&idx))
                .map(|m| m.version),
            truncate_floor: self
                .overlay
                .truncate_floor
                .get(&id)
                .map(|&(_, floor)| floor),
            mapping_revision,
        }
    }

    pub(super) fn require_writer(&self) -> Result<()> {
        if let Some(tx_id) = self.unknown {
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        if self.closed || !self.has_writer || self.blocked {
            return Err(PoolError::UnsupportedV5Operation(
                "write to a read-only or closed pool",
            ));
        }
        Ok(())
    }

    pub(super) fn guard_target(&self, parent: u64, name: &str) -> Result<()> {
        if self
            .imports
            .values()
            .any(|s| s.parent == parent && name_key(&s.name) == name_key(name))
        {
            return Err(PoolError::Busy);
        }
        Ok(())
    }

    pub(super) fn guard_node(&self, committed: &View, id: u64) -> Result<()> {
        if id == 1 || self.overlay.hidden(committed, id) {
            return Err(PoolError::InvalidPath);
        }
        if self.imports.values().any(|s| {
            if s.victim.as_ref().is_some_and(|node| node.id == id) {
                return true;
            }
            let mut ancestor = s.parent;
            while ancestor != 1 {
                if ancestor == id {
                    return true;
                }
                if let Ok(n) = self.overlay.node(committed, ancestor) {
                    ancestor = n.parent_id;
                } else {
                    break;
                }
            }
            false
        }) {
            return Err(PoolError::Busy);
        }
        Ok(())
    }
}

fn compute_logical_bytes(view: &View) -> u64 {
    view.nodes
        .values()
        .filter(|node| node.kind == NodeKind::File && !view.hidden(node.id))
        .fold(0u64, |sum, node| sum.saturating_add(node.size))
}

pub(super) fn new_node(
    view: &View,
    parent_id: u64,
    name: String,
    kind: NodeKind,
    attributes: u32,
) -> Result<FileEntry> {
    let now = now_ns();
    let attributes = if kind == NodeKind::Directory {
        attributes | 0x10
    } else {
        attributes & !0x10
    };
    Ok(FileEntry {
        id: codec::end(view.max_node, 1)?,
        parent_id,
        name,
        kind,
        size: 0,
        created_ns: now,
        modified_ns: now,
        accessed_ns: now,
        attributes,
        tier: FileTier::Normal,
        last_write_ns: now,
        random_writes: 0,
        incompressible: false,
    })
}

pub(super) fn target(view: &View, path: &str) -> Result<(u64, String)> {
    let parts = path_parts(path)?;
    let (name, parents) = parts.split_last().ok_or(PoolError::InvalidPath)?;
    if !valid_name(name) {
        return Err(PoolError::InvalidPath);
    }
    let parent = view.lookup(&parents.join("/"))?;
    if view.node(parent)?.kind != NodeKind::Directory {
        return Err(PoolError::NotADirectory);
    }
    if parent == 1 && super::reserved_import_name(name) {
        return Err(PoolError::InvalidPath);
    }
    Ok((parent, (*name).to_owned()))
}

fn check_delete(view: &View, id: u64) -> Result<()> {
    if view.has_children(id) {
        return Err(PoolError::NotEmpty);
    }
    Ok(())
}

fn copy_padded(data: &[u8], start: usize, output: &mut [u8]) {
    let present = data.len().saturating_sub(start).min(output.len());
    if present != 0 {
        output[..present].copy_from_slice(&data[start..start + present]);
    }
    output[present..].fill(0);
}

fn clear_extents(ops: &mut Vec<Operation>, file_id: u64, range_start: u64, range_end: u64) {
    if range_start < range_end {
        ops.push(Operation::SetExtents { file_id, range_start, range_end, extents: Vec::new() });
    }
}

#[cfg(test)]
mod speed_tests {
    use super::*;
    use crate::{CompressionCodec, PoolEngine, PoolFormat, PoolInitOptions, RaidMode};
    use std::sync::Barrier;

    const STRIPE: usize = 256 * 1024;

    fn fixture(roots: &[PathBuf], meta: &Path, ram: u64, stage: u64) -> Arc<V5Pool> {
        PoolEngine::init(
            roots,
            PoolInitOptions {
                format: PoolFormat::V5,
                raid_mode: RaidMode::Raid5,
                cache_mode: CacheMode::WriteBack,
                stripe_size: STRIPE,
                compression: CompressionCodec::Zstd,
                payload_mask: false,
                reserve_percent: 0,
                meta_dir: Some(meta.to_path_buf()),
                ram_cache_bytes: ram,
                max_cache_bytes: stage,
                destage_grace_secs: 3600,
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = V5Pool::open(roots, PoolOpenOptions::default(), false).unwrap();
        pool.stop_worker();
        pool
    }

    fn create(pool: &V5Pool, name: &str) -> u64 {
        pool.create(name, NodeKind::File, 0, false).unwrap().id
    }

    #[test]
    fn shared_directory_listing_tracks_writeback_and_committed_changes() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let id = create(&pool, "listed");
        let first = pool.list_dir_shared_by_id(1).unwrap();
        assert!(Arc::ptr_eq(&first, &pool.list_dir_shared_by_id(1).unwrap()));
        pool.write_at(id, 0, b"new size").unwrap();
        assert_eq!(pool.list_dir_shared_by_id(1).unwrap()[0].size, 8);
        assert_eq!(pool.stats().destage_committed_bytes, 0);
        pool.sync_usb(id).unwrap();
        assert_eq!(pool.list_dir_shared_by_id(1).unwrap()[0].size, 8);
        assert_eq!(pool.stats().destage_committed_bytes, 8);
        pool.delete_path("listed").unwrap();
        assert_eq!(pool.stats().destage_committed_bytes, 8);
        assert!(pool.list_dir_shared_by_id(1).unwrap().is_empty());
        assert_eq!(first[0].size, 0);
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn successive_slices_share_one_packed_block_at_checkpoint() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 128 << 20, 64 << 20);
        let first = create(&pool, "first");
        let second = create(&pool, "second");
        pool.flush_local().unwrap();
        pool.write_at(first, 0, &[3; 68]).unwrap();
        assert!(pool.stream_slice(None, true, false).unwrap());
        pool.write_at(second, 0, &[4; 68]).unwrap();
        assert!(pool.stream_slice(None, true, false).unwrap());
        pool.drain_all().unwrap();
        {
            let view = pool.committed.read().unwrap();
            assert_eq!(view.block_slots.len(), 1);
            assert_eq!(view.maps[&first][&0].block_id, view.maps[&second][&0].block_id);
            assert_eq!(view.maps[&second][&0].offset_in_block, 68);
        }
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn idle_epoch_closes_at_four_mib_and_counts_towards_warmup() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 128 << 20, 64 << 20);
        pool.set_member_metrics_override_for_test(0, 0, 0, false, 0);
        let id = create(&pool, "stream.bin");
        let batch = vec![5; 4 << 20];
        let pipeline = pool.pipeline.as_ref().unwrap();
        for i in 0..4 {
            pool.write_at(id, i * batch.len() as u64, &batch).unwrap();
            assert!(pool.stream_slice(None, true, false).unwrap());
            assert!(pipeline.state.lock().unwrap().open_epoch.is_none());
            pool.sync_usb(id).unwrap();
        }
        {
            let state = pipeline.state.lock().unwrap();
            assert_eq!(state.warmup_committed_bytes, epoch::STREAM_SLICE_BYTES as u64);
            assert!(!pool.epoch_warmup(&state, false));
        }
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn nonurgent_empty_slice_keeps_epoch_open_for_following_writes() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 128 << 20, 64 << 20);
        let id = create(&pool, "stream.bin");
        pool.flush_local().unwrap();
        let before = pool.publication_metrics().commits;
        let batch = vec![5; 1 << 20];
        let pipeline = pool.pipeline.as_ref().unwrap();

        // Explorer may pause between writes. An empty poll inside the age
        // window must leave the same epoch available for the next batch.
        pool.write_at(id, 0, &batch).unwrap();
        assert!(pool.stream_slice(None, true, false).unwrap());
        let first = pipeline
            .state
            .lock()
            .unwrap()
            .open_epoch
            .as_ref()
            .unwrap()
            .id;
        assert!(!pool.stream_slice(None, true, false).unwrap());
        {
            let state = pipeline.state.lock().unwrap();
            let open = state.open_epoch.as_ref().unwrap();
            assert_eq!(open.id, first);
            assert_eq!(open.data_bytes, batch.len() as u64);
            assert!(open.started_at.elapsed() < epoch::EPOCH_MAX_AGE);
        }
        pool.write_at(id, batch.len() as u64, &batch).unwrap();
        assert!(pool.stream_slice(None, true, false).unwrap());
        {
            let state = pipeline.state.lock().unwrap();
            let open = state.open_epoch.as_ref().unwrap();
            assert_eq!(open.id, first);
            assert_eq!(open.data_bytes, 2 * batch.len() as u64);
            let node = Operation::Node(open.nodes[&id].clone());
            let estimate = codec::commit_len(&[node]).unwrap() + 272 * open.ram.len();
            assert_eq!(open.nodes.len(), 1);
            assert_eq!(open.log_estimate, estimate);
            assert_eq!(state.inflight_log_bytes, estimate as u64);
        }
        pool.sync_usb(id).unwrap();
        assert_eq!(pool.publication_metrics().commits, before + 1);
        assert_eq!(pool.pending_stripes().unwrap(), 0);
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn metadata_batch_at_limit_wakes_data_without_rearming_itself() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let dirty = create(&pool, "dirty.bin");
        pool.write_at(dirty, 0, &[7; 4096]).unwrap();
        for i in 0..META_BATCH_MAX_OPS {
            create(&pool, &format!("pending-{i}.bin"));
        }
        assert!(pool.lock_mutable().overlay.op_count() > META_BATCH_MAX_OPS);
        {
            let mut wake = pool.wakeup.0.lock().unwrap();
            assert!(wake.meta_deadline.take().unwrap() <= Instant::now());
            wake.meta_max_deadline = None;
            wake.deadline = None;
        }

        pool.flush_background_metadata().unwrap();
        {
            let wake = pool.wakeup.0.lock().unwrap();
            assert!(wake.meta_deadline.is_none());
            assert!(wake.deadline.unwrap() <= Instant::now());
        }
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn extending_file_does_not_wait_for_the_planner() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let id = create(&pool, "allocate.bin");
        let (done, result) = mpsc::channel();
        thread::scope(|scope| {
            // Hold the guard used for stream encoding. Growth only publishes
            // a size override, so the request must finish with the guard held.
            let planning = pool.planning.lock().unwrap();
            let pool = &pool;
            scope.spawn(move || done.send(pool.set_file_size(id, 1 << 20)).unwrap());
            let result = result.recv_timeout(Duration::from_secs(1));
            drop(planning);
            assert_eq!(result.unwrap().unwrap().size, 1 << 20);
        });
        pool.flush_local().unwrap();
        assert_eq!(pool.stat_id(id).unwrap().size, 1 << 20);
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn small_overwrites_keep_the_ram_allocation_and_charge_only_new_stripes() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let cap = 4 * STRIPE as u64;
        let pool = fixture(&roots, &temp.path().join("meta"), cap, cap);
        pool.stop_spill_worker();
        let id = create(&pool, "updates.bin");
        pool.write_at(id, 0, &vec![1; cap as usize]).unwrap();
        pool.spill_ram_to_stage(None, false).unwrap();
        pool.write_at(id, cap, &vec![1; cap as usize]).unwrap();
        let before = pool.publication_metrics().commits;
        let allocation = pool.lock_mutable().ram[&id][&4].data.as_ptr();
        for turn in 0..24 {
            pool.write_at(id, cap + (turn % 4) * 4096, &[7; 4096])
                .unwrap();
        }
        assert_eq!(pool.lock_mutable().ram[&id][&4].data.as_ptr(), allocation);
        assert_eq!(pool.publication_metrics().commits, before);
        assert_eq!(pool.stats().pending_dirty_stripes, 8);
        // Patch an SSD-staged stripe at the combined cache limit as well.
        pool.write_at(id, 16, &[8; 4096]).unwrap();
        assert_eq!(pool.stats().pending_dirty_stripes, 8);
        assert_eq!(pool.publication_metrics().commits, before);
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn concurrent_partial_writes_merge_after_both_read_the_same_source() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let id = create(&pool, "partial.bin");
        pool.write_at(id, 0, &vec![1; STRIPE]).unwrap();
        pool.sync_usb(id).unwrap();

        *pool.rmw_test_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
        thread::scope(|scope| {
            scope.spawn(|| pool.write_at(id, 4096, &[2; 4096]).unwrap());
            scope.spawn(|| pool.write_at(id, 8192, &[3; 4096]).unwrap());
        });
        *pool.rmw_test_barrier.lock().unwrap() = None;
        let mut expected = vec![1; STRIPE];
        expected[4096..8192].fill(2);
        expected[8192..12288].fill(3);
        pool.sync_usb(id).unwrap();
        assert_eq!(
            pool.read_committed_stripe(id, 0, false).unwrap().as_slice(),
            expected
        );
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn pressure_spills_one_chunk_and_explicit_flush_spills_the_rest() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 36 << 20, 64 << 20);
        pool.stop_spill_worker();
        let id = create(&pool, "spill.bin");
        let batch = vec![2; 4 << 20];
        for i in 0..10 {
            pool.write_at(id, (i * batch.len()) as u64, &batch).unwrap();
        }
        assert_eq!(pool.stats().pending_stage_bytes, 32 << 20);
        assert_eq!(pool.stats().ram_dirty_bytes, 8 << 20);
        pool.flush_local().unwrap();
        assert_eq!(pool.stats().pending_stage_bytes, 40 << 20);
        assert_eq!(pool.stats().ram_dirty_bytes, 0);
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn background_spill_runs_at_the_watermark_before_ram_fills() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 10 << 20, 16 << 20);
        let id = create(&pool, "background-spill.bin");
        let data = vec![2; 7 << 20];
        pool.write_at(id, 0, &data[..6 << 20]).unwrap();
        assert_eq!(pool.stats().pending_stage_bytes, 0);
        pool.write_at(id, 6 << 20, &data[6 << 20..]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while pool.stats().pending_stage_bytes == 0 {
            assert!(Instant::now() < deadline, "spill worker did not make progress");
            thread::sleep(Duration::from_millis(5));
        }
        let mut actual = vec![0; data.len()];
        assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), data.len());
        assert_eq!(actual, data);
        pool.shutdown(false).unwrap();
        assert!(pool.spill_worker.lock().unwrap().is_none());
    }

    #[test]
    fn spill_error_keeps_committed_chunks_but_full_flush_rolls_back() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let id = create(&pool, "spill-error.bin");
        let data = vec![7; 2 * AUTO_SPILL_COMMIT_BYTES];
        pool.write_at(id, 0, &data).unwrap();

        let db = rusqlite::Connection::open(pool.meta_dir.join(stage::DB_NAME)).unwrap();
        db.execute_batch(
            "CREATE TRIGGER fail_second_chunk BEFORE INSERT ON dirty
             WHEN NEW.idx = 16 BEGIN SELECT RAISE(ABORT, 'spill test failure'); END;",
        )
        .unwrap();

        assert!(pool.flush_file(id).is_err());
        assert_eq!(pool.stats().pending_stage_bytes, 0);
        assert_eq!(pool.stats().ram_dirty_bytes, data.len() as u64);

        assert!(pool.spill_ram_to_stage(None, false).is_err());
        assert_eq!(
            pool.stats().pending_stage_bytes,
            AUTO_SPILL_COMMIT_BYTES as u64
        );
        assert_eq!(pool.stats().ram_dirty_bytes, AUTO_SPILL_COMMIT_BYTES as u64);
        let persisted: usize = db
            .query_row("SELECT count(*) FROM dirty", [], |row| row.get(0))
            .unwrap();
        assert_eq!(persisted, 16);

        db.execute_batch("DROP TRIGGER fail_second_chunk").unwrap();
        drop(db);
        pool.flush_file(id).unwrap();
        assert_eq!(pool.stats().pending_stage_bytes, data.len() as u64);
        assert_eq!(pool.stats().ram_dirty_bytes, 0);
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn automatic_spill_skips_ram_that_is_publishing_but_keeps_other_files_moving() {
        use super::super::publication::{Point, Target};

        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let publishing = create(&pool, "publishing.bin");
        let waiting = create(&pool, "waiting.bin");
        pool.flush_local().unwrap();
        pool.write_at(publishing, 0, &vec![3; STRIPE]).unwrap();

        let (entered, reached) = std::sync::mpsc::channel();
        let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let wait = Arc::clone(&release);
        *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.target == Target::Data && event.point == Point::Sync {
                entered.send(()).unwrap();
                let (lock, ready) = &*wait;
                let (guard, timeout) = ready
                    .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(5), |done| !*done)
                    .unwrap();
                assert!(*guard && !timeout.timed_out());
            }
            None
        }));
        thread::scope(|scope| {
            let commit = scope.spawn(|| {
                let mut guard = pool.lock_publisher();
                pool.destage_one_batch(&mut guard, Some(publishing), false, false)
            });
            reached.recv_timeout(Duration::from_secs(3)).unwrap();
            pool.write_at(publishing, 4096, &[4; 4096]).unwrap();
            pool.write_at(waiting, 0, &[6; 4096]).unwrap();
            pool.spill_ram_to_stage(None, false).unwrap();
            let (lock, ready) = &*release;
            *lock.lock().unwrap() = true;
            ready.notify_all();
            assert!(commit.join().unwrap().unwrap());
        });
        *pool.storage.publication.hook.lock().unwrap() = None;
        {
            let state = pool.lock_mutable();
            assert!(state.ram.contains_key(&publishing));
            assert!(!state.staged.contains_key(&publishing));
            assert!(state.staged.contains_key(&waiting));
        }
        pool.sync_usb(publishing).unwrap();
        let stripe = pool.read_committed_stripe(publishing, 0, false).unwrap();
        assert_eq!(&stripe[..4096], &[3; 4096]);
        assert_eq!(&stripe[4096..8192], &[4; 4096]);
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn flush_file_saves_pinned_ram_and_unpublished_tree_during_member_sync() {
        use super::super::publication::{Point, Target};
        use std::sync::mpsc;

        // Hold a real epoch at its data sync. A flush of either the pinned
        // file or an unrelated new tree must finish while that gate is closed.
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let meta = temp.path().join("meta");
        let pool = fixture(&roots, &meta, 16 << 20, 16 << 20);
        let pinned = create(&pool, "pinned.bin");
        let (entered, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(Some(gate));
        *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.target == Target::Data && event.point == Point::Sync {
                if let Some(gate) = gate.lock().unwrap().take() {
                    entered.send(()).unwrap();
                    let _ = gate.recv_timeout(Duration::from_secs(5));
                }
            }
            None
        }));
        pool.write_at(pinned, 0, &[9; 4096]).unwrap();
        assert!(pool.stream_slice(Some(pinned), false, true).unwrap());
        assert!(!pool.stream_slice(Some(pinned), false, true).unwrap());
        started.recv_timeout(Duration::from_secs(3)).unwrap();

        let parent = pool
            .create("local", NodeKind::Directory, 0, false)
            .unwrap()
            .id;
        let fresh = create(&pool, "local/file.bin");
        let bytes = [0x4c; 4096];
        pool.write_at(fresh, 0, &bytes).unwrap();
        for id in [pinned, fresh] {
            let start = Instant::now();
            pool.flush_file(id).unwrap();
            let elapsed = start.elapsed();
            assert!(
                elapsed < Duration::from_millis(200),
                "flush took {elapsed:?}"
            );
        }
        {
            let guard = pool.stage_db.lock().unwrap();
            let stage = guard.as_ref().unwrap();
            let nodes: BTreeSet<_> = stage
                .load_staged_nodes()
                .unwrap()
                .into_iter()
                .map(|node| node.entry.id)
                .collect();
            assert_eq!(nodes, BTreeSet::from([pinned, parent, fresh]));
            assert_eq!(
                &stage.stripe(fresh, 0).unwrap().unwrap()[..bytes.len()],
                &bytes
            );
            assert!(stage.stripe(pinned, 0).unwrap().is_some());
        }
        assert!(!pool.committed.read().unwrap().nodes.contains_key(&fresh));
        release.send(()).unwrap();
        assert_eq!(pool.shutdown(false).unwrap(), 1);
        assert!(!pool.committed.read().unwrap().nodes.contains_key(&fresh));
        let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
        assert_eq!(reopened.stat_path("local/file.bin").unwrap().id, fresh);
        let mut observed = [0; 4096];
        assert_eq!(
            reopened.read_at(fresh, 0, &mut observed).unwrap(),
            bytes.len()
        );
        assert_eq!(observed, bytes);
        reopened.shutdown(false).unwrap();
    }

    #[test]
    fn fast_reopen_restores_flushed_metadata_and_truncate_floor() {
        // Shrink at a stripe boundary and re-extend to the committed size.
        // No dirty stripe carries this truncation, so only the staged node
        // can prevent the old committed tail from reappearing.
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let meta = temp.path().join("meta");
        let pool = fixture(&roots, &meta, 16 << 20, 16 << 20);
        let id = create(&pool, "old.bin");
        pool.write_at(id, 0, &vec![0x57; STRIPE * 2]).unwrap();
        pool.sync_usb(id).unwrap();
        pool.set_file_size(id, STRIPE as u64).unwrap();
        pool.set_file_size(id, (STRIPE * 2) as u64).unwrap();
        pool.rename("old.bin", "new.bin", false).unwrap();
        pool.set_file_times_and_attrs(id, Some(0x21), Some(100), Some(200), Some(300))
            .unwrap();
        pool.flush_file(id).unwrap();
        assert_eq!(pool.shutdown(false).unwrap(), 0);

        let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
        reopened.stop_worker();
        let entry = reopened.stat_path("new.bin").unwrap();
        assert_eq!(
            (entry.id, entry.size, entry.attributes),
            (id, (2 * STRIPE) as u64, 0x21)
        );
        assert_eq!(
            (entry.created_ns, entry.modified_ns, entry.accessed_ns),
            (100, 200, 300)
        );
        assert!(matches!(
            reopened.stat_path("old.bin"),
            Err(PoolError::NotFound)
        ));
        let mut bytes = vec![0; 2 * STRIPE];
        assert_eq!(reopened.read_at(id, 0, &mut bytes).unwrap(), bytes.len());
        assert!(bytes[..STRIPE].iter().all(|&byte| byte == 0x57));
        assert!(bytes[STRIPE..].iter().all(|&byte| byte == 0));
        reopened.sync_usb(id).unwrap();
        assert!(reopened
            .stage_db
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .load_staged_nodes()
            .unwrap()
            .is_empty());
        reopened.shutdown(false).unwrap();
    }

    #[test]
    fn flush_file_checkpoints_existing_normal_spill_without_ram() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let meta = temp.path().join("meta");
        let pool = fixture(&roots, &meta, 16 << 20, 16 << 20);
        let id = create(&pool, "durable.bin");
        pool.flush_local().unwrap();
        pool.write_at(id, 0, &[7; 4096]).unwrap();
        pool.spill_ram_to_stage(None, false).unwrap();
        assert_eq!(pool.stats().ram_dirty_bytes, 0);
        let main_db = meta.join(super::super::stage::DB_NAME);
        let dirty_on_disk = |name: &str| {
            let copy = temp.path().join(name);
            std::fs::copy(&main_db, &copy).unwrap();
            let conn = rusqlite::Connection::open(copy).unwrap();
            conn.query_row("SELECT count(*) FROM dirty", [], |row| row.get::<_, u64>(0))
                .unwrap()
        };
        assert_eq!(dirty_on_disk("before.db"), 0);
        pool.flush_file(id).unwrap();
        assert_eq!(dirty_on_disk("after.db"), 1);
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn shrink_replaces_a_staged_boundary_before_reextending() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let id = create(&pool, "truncate.bin");
        pool.write_at(id, 0, &vec![5; 2 * STRIPE]).unwrap();
        pool.spill_ram_to_stage(None, false).unwrap();
        let size = (STRIPE + 32) as u64;
        assert_eq!(pool.set_file_size(id, size).unwrap().size, size);
        pool.set_file_size(id, (2 * STRIPE) as u64).unwrap();
        pool.sync_usb(id).unwrap();
        let boundary = pool.read_committed_stripe(id, 1, false).unwrap();
        assert_eq!(&boundary[..32], &[5; 32]);
        assert!(boundary[32..].iter().all(|&byte| byte == 0));
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn verified_plaintext_cache_hits_and_overwrite_uses_a_new_frame() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let id = create(&pool, "cache.bin");
        let old = vec![3; STRIPE];
        pool.write_at(id, 0, &old).unwrap();
        pool.sync_usb(id).unwrap();
        let cached = || {
            let view = pool.committed.read().unwrap();
            let block = view.block(view.maps[&id][&0].block_id).unwrap().1;
            pool.storage.read_plaintext_cached(block).unwrap()
        };
        let first = cached();
        let hit = cached();
        assert!(Arc::ptr_eq(&first, &hit));

        let new = vec![5; STRIPE];
        pool.write_at(id, 0, &new).unwrap();
        pool.sync_usb(id).unwrap();
        let overwritten = cached();
        assert_eq!(overwritten.as_slice(), new);
        assert_eq!(first.as_slice(), old);
        assert!(!Arc::ptr_eq(&first, &overwritten));
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn writeback_zero_range_does_not_wait_for_the_publisher() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let id = create(&pool, "zero.bin");
        pool.write_at(id, 0, &vec![9; 3 * STRIPE]).unwrap();
        pool.sync_usb(id).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let start = (STRIPE - 8) as u64;
        let end = (2 * STRIPE + 8) as u64;
        thread::scope(|scope| {
            let publisher = pool.lock_publisher();
            scope.spawn(|| tx.send(pool.zero_range(id, start, end)).unwrap());
            let result = rx.recv_timeout(Duration::from_secs(3));
            drop(publisher);
            result.unwrap().unwrap();
        });
        let mut data = vec![0; 3 * STRIPE];
        assert_eq!(pool.read_at(id, 0, &mut data).unwrap(), data.len());
        let mut expected = vec![9; 3 * STRIPE];
        expected[start as usize..end as usize].fill(0);
        assert_eq!(data, expected);
        pool.shutdown(true).unwrap();
    }

    #[test]
    fn compression_skips_game_assets_and_persists_raw_streak_across_batches() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
        let pak = create(&pool, "game.PAK");
        let raw = create(&pool, "stream.bin");
        let control = create(&pool, "control.bin");

        let repeated = vec![3; STRIPE];
        for id in [pak, control] {
            pool.write_at(id, 0, &repeated).unwrap();
            pool.sync_usb(id).unwrap();
        }

        let imported_data = vec![6; STRIPE];
        let import = pool
            .begin_import(
                "imported.uasset",
                STRIPE as u64,
                codec::digest(&imported_data),
                false,
            )
            .unwrap();
        pool.append_import(import, &imported_data).unwrap();
        let imported = pool.finish_import(import).unwrap().id;

        let mut seed = 17u64;
        let noisy: Vec<_> = (0..STRIPE)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        for idx in 0..4 {
            pool.write_at(raw, idx * STRIPE as u64, &noisy).unwrap();
            pool.sync_usb(raw).unwrap();
        }
        pool.write_at(raw, 4 * STRIPE as u64, &repeated).unwrap();
        pool.sync_usb(raw).unwrap();

        let view = pool.committed.read().unwrap();
        for (id, idx, expected) in [
            (pak, 0, crate::StoredCodec::Raw),
            (control, 0, crate::StoredCodec::Zstd),
            (raw, 4, crate::StoredCodec::Raw),
            (imported, 0, crate::StoredCodec::Raw),
        ] {
            let (_, extent) = view.extents_in(id, idx * STRIPE as u64, (idx + 1) * STRIPE as u64).next().unwrap();
            assert_eq!(view.block(extent.block_id).unwrap().1.codec, expected);
        }
        drop(view);
        pool.shutdown(true).unwrap();
    }
}
