use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex, MutexGuard,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use lru::LruCache;
use uuid::Uuid;

use crate::compress::{self, StoredCodec};
use crate::config::{
    validate_cache, validate_geometry, validate_manifests, validate_v3, FORMAT_VERSION,
};
use crate::error::member_io;
use crate::io::{rename_durable, shard_path, DiskBackend, FsDiskBackend, PendingIo};
use crate::layout::{DiskReadOp, DiskWriteOp, LayoutEngine, Raid0Layout};
use crate::mask::{PayloadMask, DOMAIN_STRIPE};
use crate::meta::{
    now_ns, remove_if_present, require_file, FileEntry, FileTier, MetaStore, NodeKind,
    StripeExtent, DB_NAME,
};
use crate::placement::CapacityPlacement;
use crate::stage::{self, DirtyEntry, StageStore, StripeKey};
use crate::stats::PoolStatsSnapshot;
use crate::tail::{self, TailCache};
use crate::{
    AutoTierConfig, CacheMode, CompressionCodec, MemberRecord, MemberState, PoolError,
    PoolInitOptions, PoolManifest, PoolOpenOptions, Result,
};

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
    pub reserved_total_bytes: u64,
    pub members: Vec<MemberSpace>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolInfo {
    pub manifest: PoolManifest,
    pub members: Vec<MemberSpace>,
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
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
    mutations: Mutex<()>,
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
    cap: u64,
    grace: Duration,
    compression: CompressionCodec,
    compression_level: i32,
    reserve_percent: u8,
    placement: Mutex<(CapacityPlacement, Instant)>,
    destage_bytes_per_sec: u64,
    cooldown: Duration,
    auto_tier: AutoTierConfig,
    reserved_usb_bytes: u64,
    layout: Raid0Layout,
    backend: FsDiskBackend,
    faulted: Arc<AtomicBool>,
    cancel_compaction: Arc<AtomicBool>,
    state: Mutex<State>,
    changed: Condvar,
}

struct State {
    meta: Option<MetaStore>,
    dirty: BTreeMap<StripeKey, DirtyEntry>,
    stage: StageStore,
    tail_cache: TailCache,
    pending_files: BTreeMap<u64, PendingFile>,
    // New stripes are written to stage immediately. Overwrites of indexed
    // stripes remain in memory until a durable undo record protects them.
    pending_stripes: BTreeMap<StripeKey, Option<Vec<u8>>>,
    destaged: BTreeSet<StripeKey>,
    pending_extents: BTreeMap<StripeKey, StripeExtent>,
    compact: BTreeMap<(u64, usize), Option<u64>>,
    compacting: bool,
    compaction_failed: Option<u64>,
    compression_failures: BTreeMap<u64, u8>,
    space_error: Option<String>,
    reclaim_at: Option<Instant>,
    last_stage_write: Option<Instant>,
    commit_failed: bool,
    in_flight: Vec<StripeKey>,
    write_gen: u64,
    urgent: bool,
    draining: bool,
    closing: bool,
    stop: bool,
    worker_error: Option<PoolError>,
    reads: LruCache<u64, SequentialRead>,
    stats: PoolStatsSnapshot,
}

struct PendingFile {
    saved_size: u64,
}

impl State {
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

struct WriteBuffer {
    stripes: Vec<u64>,
    data: Vec<u8>,
}

impl PoolEngine {
    pub fn init(member_roots: &[PathBuf], mut opts: PoolInitOptions) -> Result<PoolManifest> {
        validate_geometry(member_roots.len(), opts.stripe_size, opts.raid_mode)?;
        u32::try_from(member_roots.len())
            .map_err(|_| PoolError::InvalidConfig("too many members".into()))?;
        validate_cache(member_roots.len(), opts.stripe_size, opts.max_cache_bytes)?;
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
            created_at_unix_ms: now_ns() / 1_000_000,
            meta_dir,
            cache_mode: opts.cache_mode,
            max_cache_bytes: opts.max_cache_bytes,
            compression: opts.compression,
            compression_level: opts.compression_level,
            destage_grace_secs: opts.destage_grace_secs,
            reserve_percent: opts.reserve_percent,
            destage_limit_mbps: opts.destage_limit_mbps,
            destage_cooldown_ms: opts.destage_cooldown_ms,
            auto_tier: opts.auto_tier,
            payload_mask_key: opts.payload_mask.then(|| PayloadMask::random().to_hex()),
        };
        if manifest.meta_dir.join(DB_NAME).try_exists()? {
            return Err(PoolError::AlreadyExists);
        }
        for directory in ["tails", "stage"] {
            let path = manifest.meta_dir.join(directory);
            if path.exists() && fs::read_dir(&path)?.next().transpose()?.is_some() {
                return Err(PoolError::AlreadyExists);
            }
        }
        protect_directory(&manifest.meta_dir);
        MetaStore::initialize(&manifest.meta_dir, &manifest, roots.len())?.sync()?;
        for directory in ["tails", "stage"] {
            fs::create_dir_all(manifest.meta_dir.join(directory))?;
        }
        for (idx, root) in roots.iter().enumerate() {
            prepare_root(root, opts.force).map_err(|err| member_io(idx, err))?;
            let mut member = manifest.clone();
            member.member_id = idx as u32;
            write_manifest(root, &member)?;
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
            reserved_total_bytes,
        } = space(&members, manifest.reserve_percent)?;
        Ok(PoolInfo {
            ssd_stage_bytes: pending_dirty_stripes * manifest.stripe_size as u64,
            manifest,
            members,
            effective_total_bytes,
            effective_free_bytes,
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
        let LockedPool {
            manifest,
            meta_dir,
            members,
            locks: member_locks,
            mut meta,
        } = lock_pool(member_roots, opts.meta_dir_override.as_deref())?;
        let mode = opts.cache_mode_override.unwrap_or(manifest.cache_mode);
        let cap = opts
            .max_cache_bytes_override
            .unwrap_or(manifest.max_cache_bytes);
        validate_cache(1, manifest.stripe_size, cap)?;
        let active = members
            .iter()
            .filter(|(_, _, state)| *state == MemberState::Active)
            .count();
        let layout = Raid0Layout::new(active, manifest.stripe_size)?;
        let faulted = Arc::new(AtomicBool::new(false));
        let backend = FsDiskBackend::with_members(&members, Arc::clone(&faulted))?;
        let size = layout.stripe_size() as u64;
        let payload_mask = manifest
            .payload_mask_key
            .as_deref()
            .map(PayloadMask::from_hex)
            .transpose()?;
        let mut stage = StageStore::new(meta_dir.clone(), payload_mask);
        restore_undo(
            &mut meta,
            &meta_dir,
            &mut stage,
            size,
            payload_mask.as_ref(),
        )?;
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
                },
            );
        }
        validate_extents(&meta, manifest.stripe_size, backend.member_ids())?;
        recover_backing(&mut meta, &meta_dir, &mut stage, size, &backend, &dirty)?;
        let mut auto_tier = manifest.auto_tier.clone();
        auto_tier.enabled = opts.auto_tier_enabled_override.unwrap_or(auto_tier.enabled);
        auto_tier.cold_after_secs = opts
            .cold_after_secs_override
            .unwrap_or(auto_tier.cold_after_secs);
        let volume = space(&members, manifest.reserve_percent)?;
        let placement = CapacityPlacement::new(manifest.stripe_size, &active_free(&volume));
        let shared = Arc::new(Shared {
            meta_dir,
            payload_mask,
            members: members.clone(),
            placement: Mutex::new((placement, Instant::now())),
            mode,
            cap,
            grace: opts.destage_grace_ms.map_or_else(
                || Duration::from_secs(manifest.destage_grace_secs),
                Duration::from_millis,
            ),
            compression: manifest.compression,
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
            layout,
            backend,
            faulted,
            cancel_compaction: Arc::new(AtomicBool::new(false)),
            state: Mutex::new(State {
                meta: Some(meta),
                dirty,
                stage,
                tail_cache: TailCache::new(),
                pending_files: BTreeMap::new(),
                pending_stripes: BTreeMap::new(),
                destaged: BTreeSet::new(),
                pending_extents: BTreeMap::new(),
                compact: BTreeMap::new(),
                compacting: false,
                compaction_failed: None,
                compression_failures: BTreeMap::new(),
                space_error: None,
                reclaim_at: None,
                last_stage_write: None,
                commit_failed: false,
                in_flight: Vec::new(),
                write_gen: 0,
                urgent: false,
                draining: false,
                closing: false,
                stop: false,
                worker_error: None,
                reads: LruCache::new(NonZeroUsize::new(64).unwrap()),
                stats: PoolStatsSnapshot::default(),
            }),
            changed: Condvar::new(),
        });
        if mode == CacheMode::WriteThrough {
            // Replay outstanding Normal data before accepting write-through mutations.
            shared.replay_write_back()?;
        }
        let core = Arc::clone(&shared);
        let worker = Some(
            thread::Builder::new()
                .name("usbpool-destager".into())
                .spawn(move || core.destage_loop())?,
        );
        Ok(Self {
            manifest,
            members,
            shared,
            mutations: Mutex::new(()),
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
        self.create(path, attributes, NodeKind::File)
    }

    pub fn create_dir(&self, path: &str, attributes: u32) -> Result<FileEntry> {
        self.create(path, attributes, NodeKind::Directory)
    }

    fn create(&self, path: &str, attributes: u32, kind: NodeKind) -> Result<FileEntry> {
        let _mutation = self.mutations.lock().unwrap();
        let tier = self.shared.rule_tier(path, kind, 0);
        let mut state = self.shared.lock_write()?;
        let entry = state
            .meta_mut()
            .create_with_tier(path, kind, attributes, tier)?;
        self.shared.changed.notify_all();
        Ok(entry)
    }

    pub fn read_at(&self, file_id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.shared
            .observe(self.shared.read_at(file_id, offset, buf))
    }

    pub fn write_at(&self, file_id: u64, offset: u64, data: &[u8]) -> Result<usize> {
        let _mutation = self.mutations.lock().unwrap();
        let entry = self.shared.write_entry(file_id)?;
        if !data.is_empty() {
            let end = offset
                .checked_add(data.len() as u64)
                .ok_or_else(size_error)?;
            validate_size(end)?;
            let new_size = entry.size.max(end);
            self.shared
                .observe(self.shared.grow_or_write(entry, offset, data, new_size))?;
        }
        Ok(data.len())
    }

    pub fn set_file_size(&self, file_id: u64, new_size: u64) -> Result<FileEntry> {
        let _mutation = self.mutations.lock().unwrap();
        validate_size(new_size)?;
        let entry = self.shared.write_entry(file_id)?;
        let result = match new_size.cmp(&entry.size) {
            std::cmp::Ordering::Greater => {
                self.shared.grow_or_write(entry, new_size, &[], new_size)
            }
            std::cmp::Ordering::Less => {
                let mut state = self.shared.lock_write()?;
                self.shared.flush_pending(&mut state, Some(file_id), true)?;
                drop(state);
                self.shared.shrink(entry, new_size)
            }
            std::cmp::Ordering::Equal => Ok(entry),
        };
        let entry = self.shared.observe(result)?;
        let mut state = self.shared.lock_write()?;
        self.shared.flush_pending(&mut state, Some(file_id), true)?;
        Ok(entry)
    }

    pub fn set_file_times_and_attrs(
        &self,
        file_id: u64,
        attrs: Option<u32>,
        created_ns: Option<i64>,
        modified_ns: Option<i64>,
        accessed_ns: Option<i64>,
    ) -> Result<FileEntry> {
        let _mutation = self.mutations.lock().unwrap();
        let mut state = self.shared.lock_write()?;
        self.shared.flush_pending(&mut state, Some(file_id), true)?;
        state
            .meta_mut()
            .set_times_and_attrs(file_id, attrs, created_ns, modified_ns, accessed_ns)
    }

    pub fn rename(&self, old_path: &str, new_path: &str, replace_if_exists: bool) -> Result<()> {
        let _mutation = self.mutations.lock().unwrap();
        let mut state = self.shared.lock_write()?;
        let source = state.meta().stat_path(old_path)?;
        self.shared
            .flush_pending(&mut state, Some(source.id), true)?;
        let tier = self.shared.rule_tier(new_path, source.kind, source.size);
        let tier = if source.tier == FileTier::HotAuto && tier == FileTier::Normal {
            None
        } else {
            Some(tier)
        };
        let replaced =
            state
                .meta_mut()
                .rename_with_tier(old_path, new_path, replace_if_exists, tier)?;
        if replaced.is_some() {
            state.compression_failures.remove(&source.id);
        }
        self.shared.changed.notify_all();
        self.shared.sync_metadata(&mut state)?;
        if let Some(entry) = replaced.filter(|entry| entry.kind == NodeKind::File) {
            self.shared.finish_delete(state, entry.id)?;
        }
        Ok(())
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        let _mutation = self.mutations.lock().unwrap();
        let mut state = self.shared.lock_write()?;
        let entry = state.meta_mut().delete(path)?;
        self.shared.sync_metadata(&mut state)?;
        if entry.kind == NodeKind::File {
            self.shared.finish_delete(state, entry.id)?;
        }
        Ok(())
    }

    pub fn flush_file(&self, file_id: u64) -> Result<()> {
        let _mutation = self.mutations.lock().unwrap();
        let mut state = self.shared.lock_write()?;
        require_file(&state.meta().stat_id(file_id)?)?;
        self.shared.flush_pending(&mut state, Some(file_id), true)?;
        self.shared.sync_metadata(&mut state)
    }

    pub fn flush_all(&self) -> Result<()> {
        let _mutation = self.mutations.lock().unwrap();
        let mut state = self.shared.lock_write()?;
        self.shared.flush_pending(&mut state, None, true)?;
        self.shared.sync_metadata(&mut state)
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        self.shared
            .observe(space(&self.members, self.manifest.reserve_percent))
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        let state = self.shared.state.lock().unwrap();
        self.shared.stats_snapshot(&state)
    }

    /// Return the member IDs in the same order as `stats().disks`.
    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.members.iter().map(|&(id, _, _)| id)
    }

    pub fn is_faulted(&self) -> bool {
        self.shared.faulted.load(Ordering::Acquire)
    }

    /// Persist SSD data and drain Normal files to USB. Hot files remain on SSD.
    pub fn drain_cache(&self) -> Result<()> {
        let _mutation = self.mutations.lock().unwrap();
        self.shared.drain(false)
    }

    /// Move all Hot files to Normal and drain their staged stripes to the members.
    pub fn drain_all(&self) -> Result<()> {
        let _mutation = self.mutations.lock().unwrap();
        let mut state = self.shared.lock_write()?;
        let ids: Vec<_> = state.meta().hot_entries().map(|entry| entry.id).collect();
        state.meta_mut().demote(&ids)?;
        drop(state);
        self.shared.drain(false)
    }

    pub fn shutdown(&self) -> Result<()> {
        self.shutdown_with_mode(true)
    }

    /// Close the engine after persisting dirty SSD data. With drain enabled,
    /// Normal stripes are also written to USB and Hot stripes stay on SSD.
    pub fn shutdown_with_mode(&self, drain: bool) -> Result<()> {
        let mut lifecycle = self.lifecycle.lock().unwrap();
        if lifecycle.member_locks.is_empty() {
            return lifecycle
                .shutdown_error
                .as_ref()
                .map_or(Ok(()), |err| Err(PoolError::PoolFaulted(err.clone())));
        }
        {
            let mut state = self.shared.state.lock().unwrap();
            state.closing = true;
            state.stop = !drain;
            if !drain {
                self.shared.cancel_compaction.store(true, Ordering::Release);
            }
            self.shared.changed.notify_all();
        }
        // Closing wakes a foreground writer that may hold the mutation lock while waiting for space.
        let _mutation = self.mutations.lock().unwrap();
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
        let mut state = self.shared.state.lock().unwrap();
        let synced = if state.commit_failed {
            Err(PoolError::PoolFaulted("SSD commit failed".into()))
        } else {
            self.shared
                .flush_pending(&mut state, None, true)
                .and_then(|()| self.shared.sync_metadata(&mut state))
        };
        state.stats = self.shared.stats_snapshot(&state);
        state.stage.close();
        state.reads.clear();
        state.meta.take();
        drop(state);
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
            .join("usbpool")
            .join("pools")
            .join(pool_id);
    }
    std::env::temp_dir().join("usbpool").join(pool_id)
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
type ManifestRoot = (PoolManifest, PathBuf);

fn load_members(input: &[PathBuf], allow_empty: bool) -> Result<(Vec<ManifestRoot>, Vec<PathBuf>)> {
    let roots = resolve_roots(input, false)?;
    let mut manifests = Vec::with_capacity(roots.len());
    for (idx, root) in roots.iter().enumerate() {
        let bytes = fs::read(root.join(MANIFEST_NAME)).map_err(|err| member_io(idx, err))?;
        manifests.push(read_manifest(bytes.as_slice())?);
    }
    if !manifests.is_empty() || !allow_empty {
        validate_manifests(&manifests)?;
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
    let (manifests, roots) = load_members(input, override_dir.is_some())?;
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
    meta.check_settings(&manifest)?;
    let members = bind_members(manifests, &meta.members()?)?;
    if !members
        .iter()
        .any(|(_, _, state)| *state == MemberState::Active)
    {
        return Err(PoolError::InvalidPoolState(
            "pool has no active members".into(),
        ));
    }
    protect_directory(&meta_dir);
    for (_, root, _) in &members {
        protect_directory(root);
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
    for name in [MANIFEST_NAME, MANIFEST_TEMP]
        .into_iter()
        .chain(META_ARTIFACTS.iter().copied())
    {
        match fs::symlink_metadata(root.join(name)) {
            Ok(_) if !force => return Err(PoolError::AlreadyExists),
            Ok(info) if !info.is_file() => {
                return Err(PoolError::InvalidPoolState(format!(
                    "unexpected pool artifact {name}"
                )));
            }
            Ok(_) if name == MANIFEST_NAME => drop(hold_manifest(&root.join(name))?),
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    let data = root.join("data");
    match fs::symlink_metadata(&data) {
        Ok(info) if !info.is_dir() => Err(PoolError::InvalidPoolState(
            "invalid member data directory".into(),
        )),
        Ok(_) if !force && fs::read_dir(data)?.next().transpose()?.is_some() => {
            Err(PoolError::AlreadyExists)
        }
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

pub(crate) fn prepare_root(root: &Path, force: bool) -> std::io::Result<()> {
    let data = root.join("data");
    if force {
        for name in [MANIFEST_NAME, MANIFEST_TEMP]
            .into_iter()
            .chain(META_ARTIFACTS.iter().copied())
        {
            remove_if_present(&root.join(name))?;
        }
        match fs::remove_dir_all(&data) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    protect_directory(root);
    fs::create_dir_all(data)
}

#[cfg(windows)]
fn protect_directory(path: &Path) {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileAttributesW, SetFileAttributesW, FILE_ATTRIBUTE_HIDDEN,
        FILE_ATTRIBUTE_NOT_CONTENT_INDEXED, INVALID_FILE_ATTRIBUTES,
    };

    let mut flags = FILE_ATTRIBUTE_NOT_CONTENT_INDEXED;
    if path
        .file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case(".usbpool"))
    {
        flags |= FILE_ATTRIBUTE_HIDDEN;
    }
    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    // The path is NUL-terminated and remains valid for both calls.
    unsafe {
        let current = GetFileAttributesW(path.as_ptr());
        if current != INVALID_FILE_ATTRIBUTES && current & flags != flags {
            SetFileAttributesW(path.as_ptr(), current | flags);
        }
    }
}

#[cfg(not(windows))]
fn protect_directory(_: &Path) {}

pub(crate) fn space(roots: &[MemberRoot], reserve_percent: u8) -> Result<VolumeSpace> {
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
    Ok(volume_from_members(members))
}

pub(crate) fn volume_from_members(members: Vec<MemberSpace>) -> VolumeSpace {
    let sum = |f: fn(&MemberSpace) -> u64| {
        members
            .iter()
            .filter(|m| m.state == MemberState::Active)
            .map(f)
            .fold(0u64, u64::saturating_add)
    };
    VolumeSpace {
        effective_total_bytes: sum(|m| m.usable_total_bytes),
        effective_free_bytes: sum(|m| m.usable_free_bytes),
        reserved_total_bytes: sum(|m| m.reserved_bytes),
        members,
    }
}

pub(crate) fn active_free(volume: &VolumeSpace) -> Vec<(u32, u64)> {
    volume
        .members
        .iter()
        .filter(|m| m.state == MemberState::Active)
        .map(|m| (m.member_id, m.usable_free_bytes))
        .collect()
}

fn reserved(total: u64, percent: u8) -> u64 {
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
            pending_stage_bytes: self.pending_bytes(state),
            pending_dirty_stripes: (state.dirty.len() + state.destaged.len()) as u64,
            reserved_usb_bytes: self.reserved_usb_bytes,
            ..state.stats.clone()
        };
        if let Some(meta) = &state.meta {
            for (_, extent) in meta.all_extents() {
                snapshot.logical_usb_bytes += self.stripe();
                snapshot.physical_usb_bytes += extent.stored_len as u64;
                snapshot.zero_stripes_skipped += u64::from(extent.codec == StoredCodec::Zero);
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
        self.layout.stripe_size() as u64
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
        self.ensure_healthy()?;
        Ok(state)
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
        if matches!(result, Err(PoolError::MemberDisconnected { .. })) {
            let _state = self.state.lock().unwrap();
            self.faulted.store(true, Ordering::Release);
            self.changed.notify_all();
        }
        result
    }

    fn pending_bytes(&self, state: &State) -> u64 {
        (state.dirty.len() + state.destaged.len()) as u64 * self.stripe()
    }

    fn write_entry(&self, id: u64) -> Result<FileEntry> {
        let entry = self.lock_write()?.meta().stat_id(id)?;
        require_file(&entry)?;
        Ok(entry)
    }

    fn read_tail(&self, state: &mut State, id: u64, offset: u64, buf: &mut [u8]) -> Result<()> {
        if let Some(data) = state.tail_cache.get(id) {
            buf.copy_from_slice(&data[offset as usize..][..buf.len()]);
        } else {
            tail::read(&self.meta_dir, self.payload_mask.as_ref(), id, offset, buf)?;
        }
        state.stats.tail_bytes_read += buf.len() as u64;
        Ok(())
    }

    fn read_stage(&self, state: &mut State, id: u64, offset: u64, buf: &mut [u8]) -> Result<()> {
        let stripe = self.stripe();
        let key = (id, offset / stripe);
        debug_assert!(state.dirty.contains_key(&key));
        debug_assert!(buf.len() as u64 <= stripe - offset % stripe);
        if let Some(Some(data)) = state.pending_stripes.get(&key) {
            buf.copy_from_slice(&data[(offset % stripe) as usize..][..buf.len()]);
        } else {
            state.stage.read(id, offset, buf)?;
        }
        state.stats.stage_bytes_read += buf.len() as u64;
        Ok(())
    }

    fn read_at(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let (ahead, pending, len) = {
            let mut state = self.lock_open()?;
            let entry = state.meta().stat_id(id)?;
            require_file(&entry)?;
            let len = entry.size.saturating_sub(offset).min(buf.len() as u64) as usize;
            if len == 0 {
                return Ok(0);
            }
            let stripe = self.stripe();
            let full_end = entry.size / stripe * stripe;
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
            let mut copied = cached;
            while copied < full_len {
                let position = offset + copied as u64;
                let count = (full_len - copied).min((stripe - position % stripe) as usize);
                if state.dirty.contains_key(&(id, position / stripe)) {
                    self.read_stage(&mut state, id, position, &mut buf[copied..copied + count])?;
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
            if full_len < len {
                self.read_tail(
                    &mut state,
                    id,
                    offset + full_len as u64 - full_end,
                    &mut buf[full_len..len],
                )?;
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
                && ahead.is_none()
                && end < full_end
                && !self.faulted.load(Ordering::Acquire)
            {
                let row = stripe * self.layout.total_disks() as u64;
                let limit = (end + row).min(full_end);
                let first_dirty = state
                    .dirty
                    .range((id, end / stripe)..=(id, (limit - 1) / stripe))
                    .next();
                let limit = first_dirty.map_or(limit, |(&(_, idx), _)| limit.min(idx * stripe));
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
            (ahead, pending, len)
        };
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

    fn grow_or_write(
        &self,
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
        let random = !data.is_empty() && offset < entry.size;
        let mut write_time = None;
        let staged = self.mode == CacheMode::WriteBack || {
            let state = self.lock_write()?;
            self.tier_after_write(&entry, random, target) != FileTier::Normal
                || state.dirty.range((id, 0)..=(id, u64::MAX)).next().is_some()
        };
        while first < last {
            let mut state = self.wait_for_space(id, first, staged)?;
            state.reads.pop(&id);
            let mut batch_end = last.min(first + self.layout.total_disks() as u64);
            if staged {
                let mut available = self.cap.saturating_sub(self.pending_bytes(&state)) / stripe;
                for idx in first..batch_end {
                    if !state.dirty.contains_key(&(id, idx)) && !state.destaged.contains(&(id, idx))
                    {
                        if available == 0 {
                            batch_end = idx;
                            break;
                        }
                        available -= 1;
                    }
                }
            }
            state.refresh_write_policy(&mut entry)?;
            let (mut buffer, pending) =
                self.prepare_write(&mut state, &entry, first..batch_end, offset, data)?;
            if let Some(pending) = pending {
                drop(state);
                pending.read_into(&mut buffer.data)?;
                for (index, &idx) in buffer.stripes.iter().enumerate() {
                    self.patch_stripe(
                        &mut buffer.data[index * stripe as usize..][..stripe as usize],
                        idx,
                        offset,
                        data,
                    );
                }
                state = self.lock_write()?;
                state.refresh_write_policy(&mut entry)?;
            }
            state.reads.pop(&id);
            let promoted_tail =
                !entry.size.is_multiple_of(stripe) && batch_end * stripe > entry.size;
            let was_hot = entry.tier != FileTier::Normal;
            self.record_write(&mut entry, random, target, &mut write_time);
            entry.size = entry.size.max(batch_end * stripe);
            if staged {
                self.buffer_stripes(&mut state, &entry, &buffer)?;
                state.last_stage_write = Some(Instant::now());
                if promoted_tail {
                    state.tail_cache.take(id);
                }
                if state.pending_stripes.len() >= self.publish_limit() {
                    self.flush_pending(&mut state, None, false)?;
                }
            } else {
                self.write_through(&mut state, &entry, &buffer, promoted_tail)?;
            }
            if was_hot || entry.tier != FileTier::Normal || !state.compact.is_empty() {
                self.changed.notify_all();
            }
            first = batch_end;
        }
        let full_end = new_full * stripe;
        if target > full_end && (target != entry.size || (end > full_end && !data.is_empty())) {
            let mut state = self.lock_write()?;
            state.refresh_write_policy(&mut entry)?;
            state.reads.pop(&id);
            let mut tail = if let Some(data) = state.tail_cache.take(id) {
                data
            } else {
                let mut data = vec![0; entry.size.saturating_sub(full_end) as usize];
                if !data.is_empty() {
                    self.read_tail(&mut state, id, 0, &mut data)?;
                }
                data
            };
            tail.resize((target - full_end) as usize, 0);
            self.patch_stripe(&mut tail, new_full, offset, data);
            self.record_write(&mut entry, random, target, &mut write_time);
            entry.size = target;
            state.update_live(&entry)?;
            state.tail_cache.insert(id, tail);
            if entry.tier != FileTier::Normal {
                self.changed.notify_all();
            }
            while let Some(oldest) = state.tail_cache.over_limit() {
                self.flush_pending(&mut state, Some(oldest), true)?;
            }
        }
        Ok(entry)
    }

    fn wait_for_space(&self, id: u64, first: u64, staged: bool) -> Result<MutexGuard<'_, State>> {
        let mut state = self.lock_write()?;
        while staged
            && !state.dirty.contains_key(&(id, first))
            && !state.destaged.contains(&(id, first))
            && self.pending_bytes(&state).saturating_add(self.stripe()) > self.cap
        {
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
        }
        Ok(state)
    }

    fn prepare_write(
        &self,
        state: &mut State,
        entry: &FileEntry,
        stripes: std::ops::Range<u64>,
        offset: u64,
        data: &[u8],
    ) -> Result<(WriteBuffer, Option<PendingRead>)> {
        let stripe = self.stripe();
        let mut buffer = WriteBuffer::empty();
        let mut reads = ReadPlan::default();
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
                if state.dirty.contains_key(&(entry.id, idx)) {
                    self.read_stage(state, entry.id, pos, chunk)?;
                } else if in_existing_full {
                    reads.push(
                        idx,
                        state.extent(entry.id, idx),
                        0,
                        buf_offset,
                        stripe as usize,
                    );
                } else if pos < entry.size {
                    self.read_tail(
                        state,
                        entry.id,
                        0,
                        &mut chunk[..(entry.size - pos) as usize],
                    )?;
                }
            }
            self.patch_stripe(chunk, idx, offset, data);
        }
        let pending = if reads.ops.is_empty() {
            None
        } else {
            Some(reads.dispatch(self, entry.id)?)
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

    fn write_through(
        &self,
        state: &mut State,
        entry: &FileEntry,
        buffer: &WriteBuffer,
        promoted_tail: bool,
    ) -> Result<()> {
        let id = entry.id;
        // Keep the old index until the appended data is durable. Recovery trims
        // unpublished appends to the last committed extent.
        state.meta().prepare_usb_append(id)?;
        self.sync_metadata(state)?;
        let stripes = buffer
            .stripes
            .iter()
            .copied()
            .zip(buffer.data.chunks_exact(self.stripe() as usize));
        let encoded = stripes.map(|(idx, data)| {
            if data.iter().all(|&byte| byte == 0) {
                (idx, StoredCodec::Zero, &[][..])
            } else {
                (idx, StoredCodec::Raw, data)
            }
        });
        let (extents, _) = match self.append_stripes(id, encoded) {
            Ok(batch) => batch,
            Err(error @ PoolError::OutOfSpace(_)) => {
                state.meta_mut().clear_cleanup(id)?;
                return Err(error);
            }
            Err(error) => {
                self.faulted.store(true, Ordering::Release);
                self.changed.notify_all();
                return Err(error);
            }
        };
        state.update_live(entry)?;
        if promoted_tail {
            state.tail_cache.take(id);
        }
        for (key, extent) in extents {
            state.queue_overwrite(id, extent, state.extent(id, key.1));
            state.pending_extents.insert(key, extent);
        }
        self.flush_pending(state, Some(id), true)?;
        Ok(())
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

    fn append_stripes<'a>(
        &self,
        id: u64,
        stripes: impl IntoIterator<Item = (u64, StoredCodec, &'a [u8])>,
    ) -> Result<(Vec<(StripeKey, StripeExtent)>, u64)> {
        let mut placement = self.placement.lock().unwrap();
        if placement.1.elapsed() >= Duration::from_secs(1) {
            let volume = space(&self.members, self.reserve_percent)?;
            placement.0.refresh(&active_free(&volume));
            placement.1 = Instant::now();
        }
        let mut next = placement.0.clone();
        let mut per_disk = BTreeMap::<usize, Vec<u8>>::new();
        let mut extents = Vec::new();
        for (idx, codec, data) in stripes {
            let disk_idx = next.place(data.len() as u64)? as usize;
            let destination = per_disk.entry(disk_idx).or_default();
            let start = destination.len();
            extents.push((
                (id, idx),
                StripeExtent {
                    disk_idx,
                    disk_offset: if data.is_empty() { 0 } else { start as u64 },
                    stored_len: data.len(),
                    codec,
                },
            ));
            destination.extend_from_slice(data);
            if let Some(mask) = &self.payload_mask {
                mask.apply(DOMAIN_STRIPE, id, idx, 0, &mut destination[start..]);
            }
        }
        let length = per_disk.values().map(Vec::len).sum();
        let mut data = Vec::with_capacity(length);
        let mut ops = Vec::new();
        let mut offsets = BTreeMap::new();
        for (disk, bytes) in per_disk {
            if bytes.is_empty() {
                continue;
            }
            let shard_offset = self.shard_len(id, disk)?;
            offsets.insert(disk, shard_offset);
            ops.push(DiskWriteOp {
                disk_idx: disk,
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
        placement.0 = next;
        for (_, extent) in &mut extents {
            if extent.stored_len != 0 {
                extent.disk_offset += offsets[&extent.disk_idx];
            }
        }
        Ok((extents, length as u64))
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
    ) -> Result<()> {
        let id = entry.id;
        let stripe = self.stripe();
        let was_empty = state.dirty.is_empty();
        state.update_live(entry)?;
        let now = Instant::now();
        state.write_gen += 1;
        for (&idx, data) in buffer
            .stripes
            .iter()
            .zip(buffer.data.chunks_exact(stripe as usize))
        {
            let key = (id, idx);
            let published = match state.pending_stripes.get(&key) {
                Some(pending) => pending.is_some(),
                None => {
                    let removed = state.destaged.remove(&key);
                    if removed {
                        state.pending_extents.remove(&key);
                    }
                    state.dirty.contains_key(&key) || removed
                }
            };
            if published {
                state.pending_stripes.insert(key, Some(data.to_vec()));
            } else {
                state.stage.write(id, idx * stripe, data).inspect_err(|_| {
                    state.commit_failed = true;
                    self.faulted.store(true, Ordering::Release);
                    self.changed.notify_all();
                })?;
                state.pending_stripes.insert(key, None);
            }
            state.dirty.insert(
                key,
                DirtyEntry {
                    write_gen: state.write_gen,
                    dirty_since: now,
                },
            );
        }
        state.stats.stage_bytes_written += buffer.data.len() as u64;
        if !buffer.stripes.is_empty() && (was_empty || self.pending_bytes(state) >= self.cap / 2) {
            self.changed.notify_all();
        }
        Ok(())
    }

    fn commit_result(&self, state: &mut State, result: Result<()>) -> Result<()> {
        result.inspect_err(|_| {
            state.commit_failed = true;
            self.faulted.store(true, Ordering::Release);
            self.changed.notify_all();
        })
    }

    fn sync_metadata(&self, state: &mut State) -> Result<()> {
        let result = state.meta_mut().sync();
        self.commit_result(state, result)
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
        let stripe = self.stripe();
        let ids = file.map_or((0, u64::MAX), |id| (id, id));
        let key_range = (ids.0, 0)..=(ids.1, u64::MAX);
        let mut entries = Vec::new();
        let mut added = Vec::new();
        let mut overwritten = Vec::new();
        let mut undo = Vec::new();
        for (&id, pending) in state.pending_files.range(ids.0..=ids.1) {
            let mut stripes = state
                .pending_stripes
                .range((id, 0)..=(id, u64::MAX))
                .peekable();
            if !include_tails && stripes.peek().is_none() {
                continue;
            }
            let mut entry = state.meta().stat_id(id)?;
            if !include_tails {
                // Publish the full-stripe prefix so the worker can drain it.
                // Leave the unflushed suffix and its live EOF in memory.
                entry.size = pending.saved_size.max(entry.size / stripe * stripe);
            }
            if include_tails && state.tail_cache.peek(id).is_some() {
                let mut before = vec![0; (pending.saved_size % stripe) as usize];
                if !before.is_empty() {
                    tail::read(
                        &self.meta_dir,
                        self.payload_mask.as_ref(),
                        id,
                        0,
                        &mut before,
                    )?;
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
        let removed: Vec<_> = state.destaged.range(key_range).copied().collect();
        if entries.is_empty() && removed.is_empty() {
            return Ok(());
        }
        state.meta_mut().save_undo(&undo)?;
        for &(id, idx) in &overwritten {
            let data = state.pending_stripes[&(id, idx)].as_ref().unwrap();
            state.stage.write(id, idx * stripe, data)?;
        }
        for entry in &entries {
            let id = entry.id;
            if include_tails {
                if let Some(data) = state.tail_cache.peek(id) {
                    tail::replace(&self.meta_dir, self.payload_mask.as_ref(), id, data)?;
                    state.stats.tail_bytes_written += data.len() as u64;
                }
            }
            state.stage.sync(id)?;
        }
        let extents: Vec<_> = state
            .pending_extents
            .range((ids.0, 0)..=(ids.1, u64::MAX))
            .map(|(&key, &extent)| (key, extent))
            .collect();
        state
            .meta_mut()
            .publish_batch(&entries, &added, &removed, &extents)?;
        // Reclaiming old backing requires the index and undo deletion to
        // survive a power loss, even with SQLite running in WAL NORMAL mode.
        state.meta_mut().sync()?;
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
            if include_tails {
                state.tail_cache.take(id);
            }
            if state.tail_cache.peek(id).is_some() {
                state.pending_files.get_mut(&id).unwrap().saved_size = entry.size;
            } else {
                state.pending_files.remove(&id);
            }
        }
        self.reclaim_destaged(state, &removed)?;
        self.changed.notify_all();
        Ok(())
    }

    fn shrink(&self, mut entry: FileEntry, new_size: u64) -> Result<FileEntry> {
        let id = entry.id;
        let stripe = self.stripe();
        let full = new_size / stripe;
        let full_end = full * stripe;
        let mut new_tail = vec![0; (new_size - full_end) as usize];
        if !new_tail.is_empty() {
            self.read_at(id, full_end, &mut new_tail)?;
        }
        let shrink = (full < entry.size / stripe).then_some((full, full_end));
        let mut state = self.lock_write()?;
        state.reads.pop(&id);
        let old_tail_len = (entry.size % stripe) as usize;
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
            if !new_tail.is_empty() {
                if old_tail_len != 0 {
                    let mut old = vec![0; old_tail_len];
                    tail::read(&self.meta_dir, self.payload_mask.as_ref(), id, 0, &mut old)?;
                    state.meta_mut().save_undo(&[(id, -1, old)])?;
                }
                tail::replace(&self.meta_dir, self.payload_mask.as_ref(), id, &new_tail)?;
                state.stats.tail_bytes_written += new_tail.len() as u64;
            }
            state.meta_mut().publish_shrink(entry.clone(), shrink)?;
            state.meta_mut().sync()
        })();
        self.commit_result(&mut state, result)?;
        let tail_result = if new_tail.is_empty() {
            self.remove_tail(id)
        } else {
            Ok(())
        };
        if shrink.is_some() {
            state
                .dirty
                .retain(|&(file, idx), _| file != id || idx < full);
            let result = tail_result.and(self.trim_stage(&mut state, id));
            self.finish_cleanup(state, id, Some(full_end), result)?;
        } else {
            tail_result?;
        }
        Ok(entry)
    }

    fn remove_tail(&self, id: u64) -> Result<()> {
        remove_if_present(&tail::path(&self.meta_dir, id))
            .inspect_err(|_| self.faulted.store(true, Ordering::Release))?;
        Ok(())
    }

    fn trim_stage(&self, state: &mut State, id: u64) -> Result<()> {
        state
            .stage
            .trim(id, stage_end(&state.dirty, id, self.stripe()))?;
        Ok(())
    }

    fn finish_delete(&self, mut state: MutexGuard<'_, State>, id: u64) -> Result<()> {
        state.reads.pop(&id);
        state.tail_cache.take(id);
        state.pending_files.remove(&id);
        state.pending_stripes.retain(|&(file, _), _| file != id);
        state.destaged.retain(|&(file, _)| file != id);
        state.pending_extents.retain(|&(file, _), _| file != id);
        state.compact.retain(|&(file, _), _| file != id);
        state.compression_failures.remove(&id);
        let had_dirty = state.dirty.range((id, 0)..=(id, u64::MAX)).next().is_some();
        if had_dirty {
            state.dirty.retain(|&(file, _), _| file != id);
        }
        let result = self.remove_tail(id).and(self.trim_stage(&mut state, id));
        self.finish_cleanup(state, id, None, result)
    }

    fn finish_cleanup(
        &self,
        mut state: MutexGuard<'_, State>,
        id: u64,
        full_bytes: Option<u64>,
        ssd: Result<()>,
    ) -> Result<()> {
        self.changed.notify_all();
        // The index is committed already. No subsequent batch will select a removed stripe.
        while state.in_flight.iter().any(|&(file, _)| file == id) {
            state = self.changed.wait(state).unwrap();
        }
        let usb = match full_bytes {
            Some(_) => self
                .commit_destaged(&mut state)
                .and_then(|()| self.shrink_backing(state.meta(), id)),
            None => self.backend.delete_shards(id),
        };
        let result = ssd
            .and(usb)
            .and_then(|()| state.meta_mut().clear_cleanup(id));
        if result.is_err() {
            self.faulted.store(true, Ordering::Release);
        }
        self.changed.notify_all();
        result
    }

    fn shrink_backing(&self, meta: &MetaStore, id: u64) -> Result<()> {
        let sizes = meta.shard_sizes(id, self.backend.member_ids());
        self.backend.truncate_shards(id, &sizes)?;
        self.backend.flush_file(id)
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
            if state.dirty.keys().all(|&(id, _)| state.meta().is_hot(id))
                && state.destaged.is_empty()
                && state.compact.is_empty()
                && !state.compacting
                && state.in_flight.is_empty()
            {
                break Ok(());
            }
            state = self.changed.wait(state).unwrap();
        };
        state.draining = false;
        self.changed.notify_all();
        if result.is_ok() {
            self.flush_pending(&mut state, None, true)?;
        }
        drop(state);
        result?;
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
            self.cap.saturating_sub(self.stripe())
        } else {
            self.cap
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

    fn destage_loop(&self) {
        let result = (|| {
            let mut state = self.state.lock().unwrap();
            let mut pause = Duration::ZERO;
            let mut pause_started = Instant::now();
            while !state.stop && !self.faulted.load(Ordering::Acquire) {
                let reclaim_delay = state
                    .reclaim_at
                    .map(|time| time.saturating_duration_since(Instant::now()));
                if state.draining || state.urgent || reclaim_delay == Some(Duration::ZERO) {
                    self.commit_destaged(&mut state)?;
                }
                let paused = pause.saturating_sub(pause_started.elapsed());
                if state.destaged.is_empty() && (state.draining || paused.is_zero()) {
                    state = self.compact_ready(state)?;
                    if state.stop {
                        break;
                    }
                }
                let cold_delay = if !state.closing && !state.draining {
                    self.maintain_tiers(&mut state)?
                } else {
                    None
                };
                let paused = pause.saturating_sub(pause_started.elapsed());
                let (batch, delay) = if !state.draining && !paused.is_zero() {
                    (None, Some(paused))
                } else {
                    let force = state.draining
                        || state.urgent
                        || self.pending_bytes(&state) >= self.cap / 2;
                    self.select_batch(&mut state, force)?
                };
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
                            state.in_flight.clear();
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
        let mut state = self.state.lock().unwrap();
        state.in_flight.clear();
        state.compacting = false;
        if let Err(err) = result {
            self.faulted.store(true, Ordering::Release);
            state.worker_error = Some(err);
        }
        self.changed.notify_all();
    }

    fn select_batch(
        &self,
        state: &mut State,
        force: bool,
    ) -> Result<(Option<DestageBatch>, Option<Duration>)> {
        if !state.in_flight.is_empty() {
            return Ok((None, None));
        }
        let size = self.stripe() as usize;
        let now = Instant::now();
        if !force && self.grace < DESTAGE_BATCH_DELAY && !state.dirty.is_empty() {
            if let Some(last_write) = state.last_stage_write {
                let remaining = DESTAGE_BATCH_DELAY.saturating_sub(now.duration_since(last_write));
                if !remaining.is_zero() {
                    return Ok((None, Some(remaining)));
                }
            }
        }
        let mut delay = None;
        let mut items: Vec<DestageStripe> = Vec::new();
        let mut publish = false;
        let limit = DESTAGE_BATCH_STRIPES.min((DESTAGE_BATCH_BYTES / size).max(1));
        for (&(id, idx), entry) in &state.dirty {
            if let Some(last) = items.last() {
                if last.key.0 != id || last.key.1 + 1 != idx {
                    break;
                }
            }
            if state.meta().is_hot(id) {
                continue;
            }
            let needs_publish = matches!(state.pending_stripes.get(&(id, idx)), Some(None));
            let grace = if needs_publish {
                self.grace.max(DESTAGE_BATCH_DELAY)
            } else {
                self.grace
            };
            let remaining = grace.saturating_sub(now.duration_since(entry.dirty_since));
            if !force && !remaining.is_zero() {
                delay = Some(delay.map_or(remaining, |current: Duration| current.min(remaining)));
                if !items.is_empty() {
                    break;
                }
                continue;
            }
            publish |= needs_publish;
            items.push(DestageStripe {
                key: (id, idx),
                write_gen: entry.write_gen,
            });
            if items.len() == limit {
                break;
            }
        }
        let Some(first) = items.first() else {
            return Ok((None, delay));
        };
        let id = first.key.0;
        let entry = state.meta().stat_id(id)?;
        if publish {
            self.flush_pending(state, None, false)?;
        }
        let mut data = vec![0; items.len() * size];
        for (item, chunk) in items.iter().zip(data.chunks_exact_mut(size)) {
            self.read_stage(state, id, item.key.1 * size as u64, chunk)?;
        }
        state.in_flight = items.iter().map(|item| item.key).collect();
        let failures = state.compression_failures.get(&id).copied().unwrap_or(0);
        let skip = entry.incompressible || compress::compressed_extension(&entry.name);
        Ok((
            Some(DestageBatch {
                items,
                data,
                failures,
                skip,
                name: entry.name,
                parent_id: entry.parent_id,
            }),
            None,
        ))
    }

    fn transfer_batch(&self, batch: DestageBatch) -> Result<u64> {
        let id = batch.items[0].key.0;
        let mut failures = batch.failures;
        let encoded: Vec<_> = batch
            .data
            .chunks_exact(self.stripe() as usize)
            .map(|data| {
                compress::encode(
                    data,
                    self.compression,
                    self.compression_level,
                    batch.skip,
                    &mut failures,
                )
            })
            .collect::<Result<_>>()?;
        let (extents, bytes) = self.append_stripes(
            id,
            batch
                .items
                .iter()
                .zip(&encoded)
                .map(|(item, (codec, data))| (item.key.1, *codec, data.as_ref())),
        )?;
        // Keep the SSD copy and its SQLite entry until the USB copy is durable.
        let mut state = self.state.lock().unwrap();
        if !state.commit_failed {
            state.stats.destaged_bytes += batch.items.len() as u64 * self.stripe();
            let mut accepted = false;
            for (item, (key, extent)) in batch.items.iter().zip(extents) {
                let previous = state.meta().extent(key);
                // A concurrent writer, promotion, shrink or delete can supersede this copy.
                if !state.meta().is_hot(id)
                    && state
                        .dirty
                        .get(&key)
                        .is_some_and(|current| current.write_gen == item.write_gen)
                {
                    state.dirty.remove(&key);
                    state.pending_stripes.remove(&key);
                    state.destaged.insert(key);
                    state.pending_extents.insert(key, extent);
                    accepted = true;
                    state.queue_overwrite(id, extent, previous);
                } else if extent.stored_len != 0 && state.meta().entry(id).is_ok() {
                    state.queue_compaction(id, extent);
                }
            }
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
        state.in_flight.clear();
        if !state.destaged.is_empty() {
            state
                .reclaim_at
                .get_or_insert_with(|| Instant::now() + DESTAGE_BATCH_DELAY);
            if state.destaged.len() >= self.publish_limit() || state.draining || state.urgent {
                self.commit_destaged(&mut state)?;
            }
        }
        self.changed.notify_all();
        Ok(bytes)
    }

    fn commit_destaged(&self, state: &mut State) -> Result<()> {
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
            state
                .meta_mut()
                .publish_batch(&[], &[], &completed, &extents)?;
            state.meta_mut().sync()?;
            for key in &completed {
                state.pending_extents.remove(key);
            }
            self.reclaim_destaged(state, &completed)
        })();
        self.commit_result(state, result)
    }

    fn compact_ready<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        while let Some(((id, disk), end_hint)) = state.compact.pop_first() {
            if !self.backend.is_writable(disk) {
                continue;
            }
            let live = state.meta().live_disk_bytes(id, disk);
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
            state = self.compact_shard(state, id, disk, live)?;
            if state.stop {
                break;
            }
        }
        self.changed.notify_all();
        Ok(state)
    }

    fn compact_shard<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        id: u64,
        disk: usize,
        live: u64,
    ) -> Result<MutexGuard<'a, State>> {
        let before: Vec<_> = state
            .meta()
            .extents(id)
            .filter(|(_, extent)| extent.disk_idx == disk && extent.stored_len != 0)
            .collect();
        let CompactionPlan { extents, ranges } = compaction_plan(before.clone());
        state.meta_mut().begin_compaction(id, disk)?;
        state.compacting = true;
        drop(state);
        let copied =
            self.backend
                .prepare_compact(id, disk, ranges, Arc::clone(&self.cancel_compaction));
        let mut state = self.state.lock().unwrap();
        if state.stop && self.cancel_compaction.load(Ordering::Acquire) {
            // Recovery will remove the temporary file using the durable copy intent.
            state.compacting = false;
            return Ok(state);
        }
        copied?;
        let unchanged = state
            .meta()
            .extents(id)
            .filter(|(_, extent)| extent.disk_idx == disk && extent.stored_len != 0)
            .eq(before);
        if state.stop || self.faulted.load(Ordering::Acquire) || !unchanged {
            self.backend.discard_compact(id, disk)?;
        } else {
            let installed = state
                .meta_mut()
                .prepare_compaction(id, disk, &extents)
                .and_then(|()| self.backend.install_compact(id, disk, live));
            if let Err(err) = installed {
                state.compaction_failed = Some(id);
                self.faulted.store(true, Ordering::Release);
                return Err(err);
            }
        }
        state.meta_mut().clear_compaction(id, disk)?;
        state.compacting = false;
        Ok(state)
    }

    fn reclaim_destaged(&self, state: &mut State, completed: &[StripeKey]) -> Result<()> {
        for key in completed {
            state.destaged.remove(key);
        }
        let stripe = self.stripe();
        let mut gaps = BTreeSet::new();
        for &(id, idx) in completed {
            if let Some((&(_, next), _)) = state.dirty.range((id, idx)..=(id, u64::MAX)).next() {
                let start = stage_end_before(&state.dirty, id, idx, stripe);
                gaps.insert((id, start, next * stripe));
            }
        }
        // Merge previously cleaned stripes into each range so NTFS can release
        // whole allocation units even when a stripe is smaller than one unit.
        for (id, start, end) in gaps {
            state.stage.punch(id, start, end);
        }
        for id in completed.iter().map(|&(id, _)| id).collect::<BTreeSet<_>>() {
            self.trim_stage(state, id)?;
        }
        if state.destaged.is_empty() {
            state.reclaim_at = None;
        }
        if self.pending_bytes(state).saturating_add(self.stripe()) <= self.cap {
            state.urgent = false;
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
        .next_back()
        .map_or(0, |(&(_, idx), _)| (idx + 1) * stripe)
}

fn restore_undo(
    meta: &mut MetaStore,
    dir: &Path,
    stage: &mut StageStore,
    stripe: u64,
    mask: Option<&PayloadMask>,
) -> Result<()> {
    let undo = meta.undo()?;
    if undo.is_empty() {
        return Ok(());
    }
    for (id, idx, data) in undo {
        let entry = meta.stat_id(id)?;
        require_file(&entry)?;
        if idx == -1 {
            if data.len() as u64 != entry.size % stripe {
                return Err(PoolError::InvalidPoolState(
                    "invalid tail undo record".into(),
                ));
            }
            tail::replace(dir, mask, id, &data)?;
        } else {
            if !(0..entry.size / stripe).contains(&(idx as u64)) || data.len() as u64 != stripe {
                return Err(PoolError::InvalidPoolState(
                    "invalid stripe undo record".into(),
                ));
            }
            stage.write(id, idx as u64 * stripe, &data)?;
            stage.sync(id)?;
        }
    }
    meta.clear_undo()?;
    meta.sync()
}

pub(crate) struct CompactionPlan {
    pub extents: Vec<(StripeKey, StripeExtent)>,
    pub ranges: Vec<(u64, u64)>,
}

pub(crate) fn compaction_plan(mut extents: Vec<(StripeKey, StripeExtent)>) -> CompactionPlan {
    extents.sort_unstable_by_key(|(_, extent)| extent.disk_offset);
    let mut next = 0;
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    for (_, extent) in &mut extents {
        let len = extent.stored_len as u64;
        if let Some((_, previous)) = ranges
            .last_mut()
            .filter(|(start, len)| *start + *len == extent.disk_offset)
        {
            *previous += len;
        } else {
            ranges.push((extent.disk_offset, len));
        }
        extent.disk_offset = next;
        next += len;
    }
    CompactionPlan { extents, ranges }
}

pub(crate) fn recover_usb(meta: &mut MetaStore, backend: &FsDiskBackend) -> Result<()> {
    for (id, disk, ready) in meta.compactions()? {
        if backend.member_ids().binary_search(&disk).is_err()
            || (ready && meta.stat_id(id).is_err())
        {
            return Err(PoolError::InvalidPoolState(
                "invalid pending compaction".into(),
            ));
        }
        if ready {
            backend.install_compact(id, disk, meta.shard_end(id, disk))?;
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
            backend.truncate_shards(id, &meta.shard_sizes(id, backend.member_ids()))?;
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
        backend.truncate_shards(id, &meta.shard_sizes(id, backend.member_ids()))?;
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

    fn staged_pool(dir: &Path) -> PoolEngine {
        let roots = [dir.join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: SIZE,
                compression: CompressionCodec::None,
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

    fn snapshot_batch(pool: &PoolEngine) -> DestageBatch {
        let mut state = pool.shared.state.lock().unwrap();
        pool.shared
            .select_batch(&mut state, true)
            .unwrap()
            .0
            .unwrap()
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
        let batch = snapshot_batch(&pool);
        pool.write_at(id, SIZE as u64, &vec![2; SIZE]).unwrap();
        pool.shared.transfer_batch(batch).unwrap();
        pool.flush_file(id).unwrap();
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
}
