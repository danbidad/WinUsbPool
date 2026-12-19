use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::codec::{self, Operation};
use super::counters::compute_logical_bytes;
use super::epoch::{EpochCommitCoordinator, PipelineState};
use super::overlay::Overlay;
use super::reclaim::Reclaimer;
use super::replay::{Scan, View, scan_v5};
use super::spill::SpillWakeup;
use super::stage::{self, Stage, StagedNode, StagedStripeMeta};
use super::storage::{Storage, VerificationReport};
use super::tiering::HotFileInfo;
use super::writer::{self, Writer};
use super::{LOG_NAME, hex, index, invalid};

use crate::common::durable_fs::{
    absolute_directory_path, check_meta_dir_overlap, prospective_canonical_path, resolve_meta_dir,
    sync_parent,
};
use crate::common::flight::{IoFlightSnapshot, PoolFaultInfo};
use crate::common::manifest::{
    MANIFEST_NAME, hold_manifest_with_access, load_rebuild_members, read_manifest, write_manifest,
};
use crate::common::model::{name_key, now_ns, path_parts, valid_name};
use crate::{
    CacheMode, FileEntry, FileTier, NodeKind, PoolError, PoolManifest, PoolOpenOptions, Result,
};

pub(super) use super::overlay::OverlaySnapshot;

pub(super) const META_BATCH_DELAY: Duration = Duration::from_millis(100);
pub(super) const META_BATCH_MAX_DELAY: Duration = Duration::from_millis(250);
pub(super) const META_BATCH_MAX_OPS: usize = 2048;
pub(super) const DESTAGE_MAX_FILES_PER_COMMIT: usize = 8192;
pub(super) const AUTO_SPILL_SNAPSHOT_BYTES: usize = 32 * 1024 * 1024;
pub(super) const AUTO_SPILL_COMMIT_BYTES: usize = 4 * 1024 * 1024;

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
    pub(super) rmw_test_barrier: Mutex<Option<Arc<std::sync::Barrier>>>,
    pub(super) committed: RwLock<View>,
    pub(super) publisher: Mutex<Publisher>,
    shutdown_lock: Mutex<()>,
    pub(super) planning: Mutex<()>,
    pub(super) pipeline: Option<EpochCommitCoordinator>,
    pub(super) epoch_prepare_timings: Option<Mutex<BTreeMap<u64, Duration>>>,
    pub(super) commit_worker: Mutex<Option<JoinHandle<()>>>,
    pub(super) stage_db: Mutex<Option<Stage>>,
    pub(super) stage_spill: Mutex<()>,
    pub(super) spill_wakeup: Arc<(Mutex<SpillWakeup>, Condvar)>,
    pub(super) spill_worker: Mutex<Option<JoinHandle<()>>>,
    pub(super) preparing_epoch: AtomicBool,
    pub(super) publishing_metadata: AtomicBool,
    pub(super) mutable: Arc<Mutex<Mutable>>,
    pub(super) backing_readers: Arc<RwLock<()>>,
    pub(super) reclaimer: Reclaimer,
    pub(super) suspect: Mutex<BTreeSet<u64>>,
    initial_report: VerificationReport,
    pub(super) meta_dir: PathBuf,
    pub(super) cache_mode: CacheMode,
    writeback_cached: bool,
    locks: Mutex<Option<Arc<Vec<File>>>>,
    meta_lock: Mutex<Option<File>>,
    pub(super) wakeup: Arc<(Mutex<Wakeup>, Condvar)>,
    pub(super) worker: Mutex<Option<JoinHandle<()>>>,
    pub(super) grace: Duration,
    pub(super) cooldown: Duration,
    pub(super) io_timeout: Duration,
    pub(super) client_bytes_read: AtomicU64,
    pub(super) client_bytes_written: AtomicU64,
    pub(super) logical_usb_bytes: AtomicU64,
    pub(super) destage_committed_bytes: AtomicU64,
    pub(super) ram_dirty_stripes: AtomicU64,
    pub(super) ram_dirty_bytes: AtomicU64,
    pub(super) stage_dirty_bytes: AtomicU64,
    pub(super) unique_local_bytes: AtomicU64,
    pub(super) stage_dirty_stripes: AtomicU64,
    pub(super) unique_local_stripes: AtomicU64,
    pub(super) hot_files_count: AtomicU64,
    pub(super) hot_tier_bytes: AtomicU64,
    pub(super) background_error: Mutex<Option<String>>,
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
    pub(super) staged: BTreeMap<u64, BTreeMap<u64, StagedStripeMeta>>,
    pub(super) staged_local_nodes: BTreeSet<u64>,
    pub(super) dir_cache_generation: Option<(u64, u64, u64)>,
    pub(super) dir_cache: BTreeMap<u64, Arc<[FileEntry]>>,
    pub(super) overlay: Overlay,
    pub(super) raw_streaks: BTreeMap<u64, u8>,
    pub(super) hot_files: BTreeMap<u64, HotFileInfo>,
    pub(super) random_writes: BTreeMap<u64, u32>,
    pub(super) last_write_end: HashMap<u64, u64>,
    pub(super) ram_ver: u64,
    pub(super) mtime_pins: BTreeMap<u64, (u64, i64)>, // (ram_ver at explicit update, mtime)
    pub(super) publishing_ram_files: BTreeSet<u64>,
    pub(super) dirty_bounds: BTreeMap<u64, (u64, i64)>,
    has_stage: bool,
    has_writer: bool,
    pub(super) blocked: bool,
    pub(super) last_fault: Option<PoolFaultInfo>,
    pub(super) unknown: Option<Uuid>,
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
pub(super) struct Wakeup {
    pub(super) deadline: Option<Instant>,
    pub(super) meta_deadline: Option<Instant>,
    pub(super) meta_max_deadline: Option<Instant>,
    pub(super) stop: bool,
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
    manifest.commit_schema = 1;
    manifest.member_ids = (0..roots.len() as u32).collect();
    manifest.genesis_sha256 = hex(&codec::digest(&genesis[..genesis.len() - 32]));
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
    let ids = &manifest.member_ids;
    if manifest.raid_mode == crate::RaidMode::Raid5 && members.len() + 1 < ids.len() {
        return Err(PoolError::MissingMembers {
            member_ids: ids
                .iter()
                .copied()
                .filter(|id| !members.iter().any(|(member, _)| member.member_id == *id))
                .collect(),
        });
    }
    let mut locks = Vec::new();
    let mut paths = BTreeMap::new();
    for (member, root) in members {
        let path = root.join(MANIFEST_NAME);
        let member_io = |op, source| {
            crate::common::flight::member_io_with_context(member.member_id, op, source)
        };
        let lock = hold_manifest_with_access(&path, read_only || roots.len() != ids.len())
            .map_err(|source| member_io(crate::MemberOp::Open, source))?;
        super::maintenance::guard_transition(&root)?;
        if read_manifest(&lock)? != member
            || !fs::symlink_metadata(root.join("data"))
                .map_err(|source| member_io(crate::MemberOp::Probe, source))?
                .is_dir()
        {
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
        if let Some(percent) = options.usb_speed_limit_percent_override {
            crate::config::validate_speed_limit_percent(percent)?;
            manifest.usb_speed_limit_percent = percent;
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
        crate::config::validate_options(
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
                return Err(PoolError::InvalidPoolState("opening a v5 WriteBack stage with WriteThrough".into()));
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
                let (total, free) = crate::common::durable_fs::disk_space(root)
                    .map_err(|error| {
                        crate::common::flight::member_io_with_context(
                            member,
                            crate::MemberOp::Space,
                            error,
                        )
                    })?;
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
        let (staged_count, staged_bytes) = if stage.is_none() {
            Stage::pending_summary_read_only(&dir, storage.stripe)?
        } else {
            let count = staged_index.values().map(|rows| rows.len() as u64).sum();
            let bytes = staged_index
                .values()
                .flat_map(|rows| rows.iter())
                .map(|(&idx, row)| stage::valid_len(storage.stripe, idx, row.logical_end) as u64)
                .sum();
            (count, bytes)
        };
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
                mtime_pins: BTreeMap::new(),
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

    pub(crate) fn stage_db_bytes(&self) -> Result<u64> {
        crate::common::model::usage_file_len(&self.meta_dir.join(stage::DB_NAME))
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

    pub(super) fn spill_watermark(&self) -> u64 {
        (u128::from(self.manifest.ram_cache_bytes) * 70 / 100) as u64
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

    pub(super) fn sync_writer_flags(&self, pub_guard: &Publisher) {
        let mut state = self.lock_mutable();
        state.has_writer = pub_guard.writer.is_some();
        state.blocked |= pub_guard.writer.as_ref().is_some_and(|w| w.blocked);
        state.unknown = pub_guard.writer.as_ref().and_then(|w| w.unknown);
        if state.last_fault.is_none() {
            state.last_fault = pub_guard.writer.as_ref().and_then(|w| w.last_fault.clone());
        }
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

pub(super) fn extend_dirty_bounds(bounds: &mut BTreeMap<u64, (u64, i64)>, file: u64, end: u64, modified: i64) {
    let entry = bounds.entry(file).or_insert((0, i64::MIN));
    entry.0 = entry.0.max(end);
    entry.1 = entry.1.max(modified);
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct RmwSource {
    pub(super) stage_version: Option<u64>,
    pub(super) truncate_floor: Option<u64>,
    mapping_revision: Option<u64>,
}

impl Mutable {
    pub(super) fn pinned_batch_times(
        &self,
        staged: &[(u64, u64, u64)],
        ram: &[(u64, u64, u64)],
    ) -> BTreeMap<u64, i64> {
        let mut times = BTreeMap::new();
        if self.mtime_pins.is_empty() {
            return times;
        }
        // Stage row versions are SQLite counters. A pin still present covers
        // staged writes because the first new write removes that file's pin.
        for &(file, _, _) in staged {
            if let Some(&(_, time)) = self.mtime_pins.get(&file) {
                times.insert(file, time);
            }
        }
        for &(file, _, version) in ram {
            if let Some(&(pin_ver, time)) = self.mtime_pins.get(&file) {
                debug_assert!(version <= pin_ver);
                if version <= pin_ver {
                    times.insert(file, time);
                }
            }
        }
        times
    }

    pub(super) fn refresh_dirty_bounds(&mut self, file: u64) {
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

    pub(super) fn rmw_source(&self, id: u64, idx: u64, mapping_revision: Option<u64>) -> RmwSource {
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
            return Err(PoolError::NotWritable);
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

pub(super) fn check_delete(view: &View, id: u64) -> Result<()> {
    if view.has_children(id) {
        return Err(PoolError::NotEmpty);
    }
    Ok(())
}

pub(super) fn copy_padded(data: &[u8], start: usize, output: &mut [u8]) {
    let present = data.len().saturating_sub(start).min(output.len());
    if present != 0 {
        output[..present].copy_from_slice(&data[start..start + present]);
    }
    output[present..].fill(0);
}

pub(super) fn clear_extents(ops: &mut Vec<Operation>, file_id: u64, range_start: u64, range_end: u64) {
    if range_start < range_end {
        ops.push(Operation::SetExtents { file_id, range_start, range_end, extents: Vec::new() });
    }
}
