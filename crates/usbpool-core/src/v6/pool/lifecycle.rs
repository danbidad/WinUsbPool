//! Pool initialization, shutdown, and member recovery.

use crate::v6::{
    degraded::redo_image,
    slab_io::{active_hub_permits, member_op_gated, HubOpKind},
};

use super::{
    namespace::new_node,
    snapshot::{validate_storage_layout, RESTORE_MANIFEST},
    *,
};

struct ResyncRowGuard<'a> {
    inner: &'a Inner,
    key: RowKey,
}

impl Drop for ResyncRowGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self.inner.state.lock().unwrap();
        if let Some(state) = guard.as_mut() {
            debug_assert_eq!(state.resyncing_row, Some(self.key));
            state.resyncing_row = None;
            state.admitting_rows.remove(&self.key);
        }
        self.inner.resync_done.notify_all();
        self.inner.wake_drain();
    }
}

pub(super) const EVIDENCE_KEY: &str = "v6_degraded_evidence";
pub(super) const REPLACEMENT_KEY: &str = "v6_replacement";

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct UsbEvidence {
    pub(super) epoch: u64,
    pub(super) active: Option<meta_db::DegradedEvidence>,
}

pub(super) fn block_setting<T: serde::de::DeserializeOwned>(
    block: &SuperblockV6,
    name: &str,
) -> Result<Option<T>> {
    let mut config: serde_json::Value = serde_json::from_str(&block.config_json)?;
    config
        .as_object_mut()
        .and_then(|object| object.remove(name))
        .map(serde_json::from_value)
        .transpose()
        .map_err(Into::into)
}

fn set_block_setting<T: Serialize>(block: &mut SuperblockV6, name: &str, value: T) -> Result<()> {
    let mut config: serde_json::Value = serde_json::from_str(&block.config_json)?;
    config[name] = serde_json::to_value(value)?;
    block.config_json = config.to_string();
    Ok(())
}

pub(super) fn raid_number(mode: RaidMode) -> u8 {
    match mode {
        RaidMode::Raid0 => 0,
        RaidMode::Raid5 => 5,
    }
}

static ZOMBIE_WORKERS: Mutex<BTreeMap<PathBuf, usize>> = Mutex::new(BTreeMap::new());
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn zombie_worker_count(meta_dir: &Path) -> usize {
    canonicalize(meta_dir).map_or(0, |dir| {
        ZOMBIE_WORKERS
            .lock()
            .unwrap()
            .get(&dir)
            .copied()
            .unwrap_or(0)
    })
}

fn monitor_zombie(meta_dir: &Path, reap: impl FnOnce() + Send + 'static) {
    let dir = meta_dir.to_path_buf();
    *ZOMBIE_WORKERS
        .lock()
        .unwrap()
        .entry(dir.clone())
        .or_default() += 1;
    thread::spawn(move || {
        reap();
        let mut workers = ZOMBIE_WORKERS.lock().unwrap();
        let count = workers.get_mut(&dir).unwrap();
        *count -= 1;
        if *count == 0 {
            workers.remove(&dir);
        }
    });
}

pub(crate) fn watch_zombie(
    meta_dir: &Path,
    lock_file: Option<Arc<impl Send + Sync + 'static>>,
    worker: JoinHandle<()>,
) {
    monitor_zombie(meta_dir, move || {
        let _ = worker.join();
        drop(lock_file);
    });
}

fn try_lock_until<T>(mutex: &Mutex<T>, deadline: Instant) -> Option<MutexGuard<'_, T>> {
    loop {
        match mutex.try_lock() {
            Ok(guard) => return Some(guard),
            Err(std::sync::TryLockError::Poisoned(error)) => return Some(error.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => {}
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return None;
        }
        thread::sleep(remaining.min(Duration::from_millis(5)));
    }
}

struct ScopeGuard<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for ScopeGuard<F> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.0.take() {
            cleanup();
        }
    }
}

const MEMBER_LOCK: &str = "member_v6.lock";
const META_LOCK: &str = "pool_v6.lock";

#[derive(Default)]
pub(super) struct PoolLocks {
    _meta: Option<File>,
    members: Mutex<BTreeMap<PathBuf, File>>,
    _superblocks: Vec<File>,
    _temp: Option<TempDirGuard>,
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new() -> Result<Self> {
        let path = std::env::temp_dir().join(format!("usbpool-ro-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn lock_error(error: std::fs::TryLockError) -> PoolError {
    match error {
        std::fs::TryLockError::WouldBlock => PoolError::Busy,
        std::fs::TryLockError::Error(error) => share_error(error),
    }
}

fn share_error(error: io::Error) -> PoolError {
    if cfg!(windows) && error.raw_os_error() == Some(32) {
        PoolError::Busy
    } else {
        error.into()
    }
}

fn shared_lock(path: &Path) -> Result<Option<File>> {
    match OpenOptions::new().read(true).open(path) {
        Ok(file) => {
            file.try_lock_shared().map_err(lock_error)?;
            Ok(Some(file))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(share_error(error)),
    }
}

fn probe_superblock(root: &Path) -> Result<()> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.join(SUPERBLOCK_FILE))
        .map_err(share_error)?;
    Ok(())
}

fn protect_superblock(root: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
        options.share_mode(FILE_SHARE_READ);
    }
    Ok(options
        .open(root.join(SUPERBLOCK_FILE))
        .map_err(share_error)?)
}

impl PoolLocks {
    fn acquire_writable(&self, root: &Path, existing: bool) -> Result<()> {
        let mut members = self.members.lock().unwrap();
        let root = canonicalize(root)?;
        if members.contains_key(&root) {
            return Ok(());
        }
        let path = root.join(MEMBER_LOCK);
        // For legacy members, detect an existing reader before creating a lock
        // file and repeat the mandatory probe under the exclusive lock.
        if existing && !path.try_exists()? {
            probe_superblock(&root)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(share_error)?;
        file.try_lock().map_err(lock_error)?;
        if existing {
            probe_superblock(&root)?;
        }
        members.insert(root, file);
        Ok(())
    }
}

fn copy_inspection_files(from: &Path, to: &Path) -> Result<()> {
    const FILES: [&str; 5] = [
        META_DB_FILE,
        "meta_core.db-wal",
        STAGE_FILE,
        "stage_v6.db-wal",
        REDO_FILE,
    ];
    let stamps = || -> Result<Vec<_>> {
        FILES
            .iter()
            .map(|name| match fs::metadata(from.join(name)) {
                Ok(meta) => Ok(Some((meta.len(), meta.modified()?))),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error.into()),
            })
            .collect()
    };
    for _ in 0..3 {
        let before = stamps()?;
        let mut changed = false;
        for (name, stamp) in FILES.iter().zip(&before) {
            let target = to.join(name);
            if stamp.is_some() {
                let copy = || -> io::Result<u64> {
                    let mut source = File::open(from.join(name))?;
                    io::copy(&mut source, &mut File::create(&target)?)
                };
                match copy() {
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        changed = true;
                        break;
                    }
                    Err(error) => return Err(error.into()),
                }
            } else {
                remove_if_present(&target)?;
            }
        }
        if !changed && before == stamps()? && before[0].is_some() {
            return Ok(());
        }
    }
    Err(PoolError::Busy)
}

pub(crate) fn open_lock(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir)?;
    if zombie_worker_count(dir) != 0 {
        return Err(PoolError::Busy);
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(META_LOCK))?;
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => PoolError::Busy,
        std::fs::TryLockError::Error(error) => error.into(),
    })?;
    Ok(file)
}

pub(crate) fn remove_db(dir: &Path, name: &str) -> Result<()> {
    for suffix in ["", "-wal", "-shm", "-journal"] {
        remove_if_present(&dir.join(format!("{name}{suffix}")))?;
    }
    Ok(())
}

pub(super) fn io_runtime(
    roots: &BTreeMap<u32, SlabMember>,
    meta_dir: &Path,
    limiter: Arc<HubWriteLimiter>,
    flight: Arc<IoFlightRecorder>,
    read_only: bool,
) -> Result<SlabIoRuntime> {
    SlabIoRuntime::with_recorder(
        roots.values().cloned().collect(),
        meta_dir,
        NonZeroUsize::new(DEFAULT_HANDLE_CACHE).unwrap(),
        limiter,
        flight,
        read_only,
    )
}

fn supplied_members(members: Vec<SlabMember>, dir: &Path) -> Result<BTreeMap<u32, SlabMember>> {
    let mut roots = BTreeMap::<u32, SlabMember>::new();
    let mut unique = BTreeSet::new();
    for mut member in members {
        let id = member.location.member_id;
        member.location.root = match canonicalize(&member.location.root) {
            Ok(root) => root,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                std::path::absolute(&member.location.root)?
            }
            Err(e) => return Err(member.location.error(MemberOp::Probe, e)),
        };
        if !unique.insert(member.location.root.clone()) {
            return Err(invalid("member paths must refer to distinct directories"));
        }
        if let Some(previous) = roots.insert(id, member) {
            return Err(PoolError::DuplicateMember {
                member_id: id,
                paths: vec![previous.location.root, roots[&id].location.root.clone()],
            });
        }
    }
    check_meta_dir_overlap(
        dir,
        &roots
            .values()
            .map(|m| m.location.root.clone())
            .collect::<Vec<_>>(),
    )?;
    Ok(roots)
}

pub(super) fn store_member_write_speeds(
    tx: &Transaction<'_>,
    speeds: &BTreeMap<u32, u64>,
) -> Result<()> {
    if !speeds.is_empty() {
        let mut stmt = tx.prepare("INSERT OR REPLACE INTO v6_member_perf VALUES (?1, ?2)")?;
        for (&id, &speed) in speeds {
            stmt.execute(params![id, speed])?;
        }
    }
    Ok(())
}

fn scan(
    nearby: &BTreeMap<u32, SlabMember>,
    flight: &IoFlightRecorder,
    limiter: &HubWriteLimiter,
) -> Result<BTreeMap<u32, SuperblockV6>> {
    let mut blocks = BTreeMap::<u32, SuperblockV6>::new();
    for (&id, member) in nearby {
        match member_op_gated(
            limiter,
            flight,
            member,
            HubOpKind::Read,
            0,
            "superblock",
            &AtomicBool::new(false),
            || SuperblockV6::read_from_root(&member.location),
        ) {
            Ok(block) => {
                if let Some(first) = blocks.values().next() {
                    if !block.same_membership(first) {
                        let err = member.location.format_error(
                            MemberOp::Manifest,
                            invalid("superblock belongs to a different membership"),
                        );
                        capture(flight, id, member.hub_id, &err, true);
                        return Err(err);
                    }
                }
                blocks.insert(id, block);
            }
            Err(
                e @ PoolError::MemberIo {
                    disconnected: true, ..
                },
            ) => capture(flight, id, member.hub_id, &e, false),
            Err(e)
                if e.io_error()
                    .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) =>
            {
                capture(flight, id, member.hub_id, &e, false)
            }
            Err(e) => {
                capture(flight, id, member.hub_id, &e, true);
                return Err(e);
            }
        }
    }
    Ok(blocks)
}

impl Drop for V6Pool {
    fn drop(&mut self) {
        self.stop_workers();
        for worker in self.threads.get_mut().unwrap().drain(..) {
            let _ = worker.join();
        }
    }
}

impl State {
    pub(super) fn member_statuses(&self) -> Vec<crate::MemberStatus> {
        self.expected
            .keys()
            .map(|&member_id| crate::MemberStatus {
                member_id,
                connected: self.roots.contains_key(&member_id),
                stale: self.stale.contains(&member_id),
                member_gen: self.blocks.get(&member_id).map(|b| b.member_gen),
                pool_gen: self.generation,
            })
            .collect()
    }

    fn save_for_fast_shutdown(&mut self) -> std::result::Result<(), String> {
        self.clear_cu_cache();
        if self.read_only {
            return Ok(());
        }
        let mut errors = Vec::new();
        let mut record = |step: &str, result: Result<()>| {
            if let Err(error) = result {
                errors.push(format!("{step}: {error}"));
            }
        };
        if self.pending {
            // Leave unpublished Redo transactions for recovery.
            record(
                "spill writeback rows",
                self.scheduler.spill_rows_durable(|_| true).map(|_| ()),
            );
            if self.wb_rows.values().any(|row| row.prepared.is_some()) {
                record(
                    "preserve writeback rows",
                    Err(invalid("prepared rows remain")),
                );
            }
        } else {
            record(
                "sync local writeback",
                self.sync_wb_locally(None).map(|_| ()),
            );
        }
        for id in self.streams.ids() {
            record(
                &format!("save stream tail for file {id}"),
                self.stage_stream_tail(id, false, SyncMode::Full)
                    .map(|_| ()),
            );
        }
        if !self.pending {
            record(
                "save member write speeds",
                self.persist_member_write_speeds_on_close(),
            );
        }
        record(
            "sync metadata database",
            self.db.flush_durable().map_err(Into::into),
        );
        record(
            "sync stage database",
            self.stage.flush_durable().map_err(Into::into),
        );
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

impl State {
    fn assemble(
        db: MetaDb,
        dir: &Path,
        nearby: BTreeMap<u32, SlabMember>,
        blocks: BTreeMap<u32, SuperblockV6>,
        init_io: Option<SlabIoRuntime>,
        limiter: Arc<HubWriteLimiter>,
        flight: Arc<IoFlightRecorder>,
        locks: PoolLocks,
        options: V6OpenOptions,
    ) -> Result<Self> {
        let V6OpenOptions {
            read_only,
            auto_backup_snapshot,
            ..
        } = options;
        let (pool_id, local_gen, tx_seq, json, raid) = db.connection().query_row(
            "SELECT pool_id,pool_gen,last_tx_seq,config_json,raid_mode FROM pool_state WHERE id=1",
            [],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get::<_, u64>(1)?,
                    r.get(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, u8>(4)?,
                ))
            },
        )?;
        let config = serde_json::from_str::<V6PoolConfig>(&json)?;
        if raid != raid_number(config.raid_mode) {
            return Err(invalid(
                "metadata RAID mode does not match its configuration",
            ));
        }
        let settings: serde_json::Value = serde_json::from_str(&json)?;
        let cache_mode = serde_json::from_value(settings["cache_mode"].clone()).unwrap_or_default();
        let ram_cache_bytes = settings["ram_cache_bytes"]
            .as_u64()
            .unwrap_or(crate::DEFAULT_RAM_CACHE_BYTES);
        let reserve_percent = settings["reserve_percent"].as_u64().unwrap_or(0).min(50) as u8;
        let reserve_backed_up = blocks.values().all(|block| {
            serde_json::from_str::<serde_json::Value>(&block.config_json).is_ok_and(|config| {
                config["reserve_percent"].as_u64().unwrap_or(0).min(50)
                    == u64::from(reserve_percent)
            })
        });
        let expected: BTreeMap<_, _> = {
            let mut stmt = db.connection().prepare(
                "SELECT member_id,COALESCE(label,''),member_uuid,capacity_bytes FROM members
                 LEFT JOIN v6_member_labels USING (member_id)",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    (
                        r.get::<_, String>(1)?,
                        r.get::<_, [u8; 16]>(2)?,
                        r.get::<_, u64>(3)?,
                    ),
                ))
            })?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let hash = member_uuids_hash(
            &expected
                .iter()
                .map(|(&id, v)| (id, v.1))
                .collect::<Vec<_>>(),
        );
        for (&id, b) in &blocks {
            if expected.get(&id).is_none_or(|v| v.1 != b.member_uuid)
                || hash != b.member_uuids_hash
                || b.member_count as usize != expected.len()
                || b.pool_id != pool_id
                || b.raid_mode != config.raid_mode
            {
                let error = nearby[&id].location.format_error(
                    MemberOp::Manifest,
                    invalid("superblock does not match local membership"),
                );
                capture(&flight, id, nearby[&id].hub_id, &error, true);
                return Err(error);
            }
        }
        let allocation = validate_storage_layout(db.connection(), config.raid_mode, |id| {
            expected.contains_key(&id)
        })?;
        let generation = blocks
            .values()
            .map(|b| b.pool_gen)
            .max()
            .unwrap_or(local_gen);
        let stale = blocks
            .iter()
            .filter_map(|(&id, b)| (b.member_gen < generation).then_some(id))
            .collect();
        let roots = nearby
            .iter()
            .filter(|(id, _)| blocks.contains_key(id))
            .map(|(&id, m)| (id, m.clone()))
            .collect();
        let io = match init_io {
            Some(io) => io,
            None => io_runtime(&roots, dir, Arc::clone(&limiter), Arc::clone(&flight), read_only)?,
        };
        flight.set_member_labels(
            expected
                .iter()
                .map(|(&id, (label, _, _))| {
                    (
                        id,
                        nearby
                            .get(&id)
                            .map_or_else(|| label.clone(), |m| m.location.label.clone()),
                    )
                })
                .collect(),
        );
        let timings = Some(Arc::new(Timings::for_mount()));
        let mut db = db;
        db.timings = timings.clone();
        super::space::install_stats_cache(&db)?;
        let mut stage = StageStore::open_for_pool(dir, pool_id)?;
        stage.timings = timings.clone();
        let scheduler = Arc::new(MemberWriteScheduler::new(
            SpillStore::new(dir, pool_id, generation)?,
            ram_cache_bytes,
            config.max_cache_bytes,
        ));
        scheduler.register_members(expected.keys().copied());
        let io = io.with_wb_wake(Arc::clone(&scheduler.wb_wake));
        let mut state = Self {
            summary: Arc::default(),
            scheduler,
            wb_rows: WbRows::default(),
            wb_extents: BTreeMap::new(),
            wb_epochs: 0..0,
            wb_reserved: BTreeMap::new(),
            wb_flush_requests: 0,
            quarantine_owner: Weak::new(),
            wb_sealed_tails: BTreeSet::new(),
            quarantine_rows: BTreeMap::new(),
            quarantine_fifo: VecDeque::new(),
            quarantine_slots: BTreeMap::new(),
            wb_transitioning: false,
            admitting_rows: BTreeSet::new(),
            resyncing_row: None,
            conservative_small_writable: None,
            timings,
            db,
            compression: config.compression,
            decoder_reserved: config.compression != CompressionCodec::None,
            compress_jobs: HashMap::new(),
            next_compress_job: 0,
            config,
            cache_mode,
            ram_cache_bytes,
            ram_budget: Arc::new(RamBudgetCondvar {
                ledger: Mutex::default(),
                changed: Condvar::new(),
                zstd_decoders: ZstdDecoderPool::new(decoder_slots(ram_cache_bytes)),
                shutting_down: AtomicBool::new(false),
            }),
            file_content_gen: HashMap::new(),
            pool_format_gen: 0,
            cu_mapping_gen: 0,
            cu_cache: CuReadCache::new(),
            space_reclaim_gen: 0,
            compaction_failed_slabs: HashMap::new(),
            large_stream_rows: BTreeMap::new(),
            assembly_reserved_bytes: 0,
            reserve_percent,
            reservations: Arc::default(),
            device_identities: BTreeMap::new(),
            resolved_identities: RefCell::new(BTreeMap::new()),
            compacted_slabs: 0,
            open_files: BTreeMap::new(),
            nodes: RefCell::default(),
            extent_free_files: HashSet::new(),
            hub_assignments: nearby
                .iter()
                .filter_map(|(&id, member)| member.hub_id.map(|hub| (id, hub)))
                .collect(),
            hub_policy_applied: false,
            roots,
            nearby,
            blocks,
            expected,
            stale,
            io: Arc::new(io),
            draining_files: BTreeSet::new(),
            flushing_files: BTreeSet::new(),
            unflushed_files: BTreeSet::new(),
            flight,
            limiter,
            locks: Arc::new(locks),
            generation,
            pool_id,
            tx_seq,
            next_seq: tx_seq,
            redo_in_flight: false,
            active_cow_batch: false,
            read_only,
            pending: false,
            fault: None,
            last_member_error: None,
            fatal_fault: false,
            cached_row_tolerance_exceeded: Default::default(),
            synced_runtime_gen: BTreeMap::new(),
            stage,
            streams: SequentialStreamTracker::default(),
            redo: RedoJournal::open(dir)?,
            inflight_rows: VecDeque::new(),
            detached_drain_rows: 0,
            unflushed_rows: 0,
            diagnostic_unflushed_clusters: 0,
            committed_slabs: super::space::count_committed_slabs(&allocation.slabs),
            slab_cache: allocation.slabs,
            abandoned_slab_creates: BTreeMap::new(),
            stripe_masks_cache: allocation.masks,
            free_rows_fifo: allocation.free_rows,
            disk_free_cache: None,
            has_pending_stage_cleanup: false,
            has_pending_range_cleanup: false,
            pending_size_cleanup: BTreeSet::new(),
            completed_size_cleanup: BTreeSet::new(),
            completed_range_cleanup: BTreeSet::new(),
            last_root_probe: None,
            unflushed_members: BTreeSet::new(),
            last_activity: Instant::now(),
            wt_drain_grace: None,
            auto_backup_snapshot,
            backup_at: Instant::now(),
            backed_up_tx: reserve_backed_up.then_some(tx_seq),
            maintained_tx: tx_seq,
        };
        {
            let mut stmt = state
                .db
                .connection()
                .prepare("SELECT member_id, ewma_kib_s FROM v6_member_perf")?;
            let persisted = stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<BTreeMap<u32, u64>>>()?;
            state.io.seed_member_write_speeds(&persisted);
        }
        state.decoder_reserved |= state.has_any_compressed_extents()?;
        state.reload_stage_cleanup()?;
        state.load_recovery_targets()?;
        if !state.read_only {
            state.advance_next_slab_id_past_existing()?;
        }
        Ok(state)
    }

    pub(super) fn restore_flight_labels(&self) {
        self.flight.set_member_labels(
            self.expected
                .iter()
                .map(|(&id, (label, _, _))| {
                    (
                        id,
                        self.nearby
                            .get(&id)
                            .map_or_else(|| label.clone(), |m| m.location.label.clone()),
                    )
                })
                .collect(),
        );
    }

    pub(super) fn missing_ids(&self) -> Vec<u32> {
        self.expected
            .keys()
            .filter(|id| !self.roots.contains_key(id))
            .copied()
            .collect()
    }

    fn validate_replacement_devices(&self, blocks: &BTreeMap<u32, SuperblockV6>) -> Result<()> {
        let conn = self.db.connection();
        let pending: BTreeMap<_, _> = meta_db::pending_rebuilds(conn)?.into_iter().collect();
        let mut stmt = conn.prepare("SELECT member_id,token FROM v6_replacement_identity")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id: u32 = row.get(0)?;
            let token: [u8; 16] = row.get(1)?;
            if let Some(block) = blocks.get(&id) {
                let found = block_setting::<[u8; 16]>(block, REPLACEMENT_KEY)?;
                // An initial block can be durable before its rebuild transaction.
                let initial_rebuild =
                    !pending.contains_key(&id) && block.member_gen == 0 && found.is_some();
                if found != Some(token) && !initial_rebuild {
                    return Err(invalid(format!(
                        "member {id} is not the registered replacement device"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(super) fn load_recovery_targets(&mut self) -> Result<()> {
        self.validate_replacement_devices(&self.blocks)?;
        let pending: BTreeMap<_, _> = meta_db::pending_rebuilds(self.db.connection())?
            .into_iter()
            .collect();
        let replacements: Vec<_> = self
            .blocks
            .iter()
            .filter(|(_, block)| block.member_gen == 0)
            .filter_map(|(&id, block)| {
                block_setting::<[u8; 16]>(block, REPLACEMENT_KEY)
                    .transpose()
                    .map(|setting| setting.map(|uuid| (id, uuid)))
            })
            .collect::<Result<_>>()?;
        for (id, token) in replacements {
            self.invalidate_capacity();
            self.stale.insert(id);
            match pending.get(&id) {
                Some(expected) if *expected == token => {}
                Some(_) => {
                    return Err(invalid("replacement identity differs from pending rebuild"))
                }
                None if !self.read_only => self.initialize_rebuild(id, token)?,
                None => {}
            }
        }
        self.stale
            .extend(pending.into_keys().filter(|id| self.roots.contains_key(id)));
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        if let Some(evidence) = self.newer_usb_evidence(epoch, active)?.or(active) {
            self.stale.insert(evidence.missing_member_id);
        }
        let conn = self.db.connection();
        let sql = if meta_db::has_intent_epoch(conn)? {
            "SELECT DISTINCT member_id FROM write_intent_bitmap WHERE expected_epoch=0"
        } else {
            "SELECT DISTINCT member_id FROM write_intent_bitmap"
        };
        let mut stmt = conn.prepare(sql)?;
        let dirty = stmt
            .query_map([], |row| row.get::<_, u32>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        self.invalidate_capacity();
        for id in dirty {
            if self.roots.contains_key(&id) {
                self.stale.insert(id);
            }
        }
        Ok(())
    }

    fn initialize_rebuild(&mut self, id: u32, token: [u8; 16]) -> Result<()> {
        let rows: Vec<_> = self
            .stripe_masks_cache
            .keys()
            .copied()
            .filter(|(slab, _)| self.slab_cache[slab].members.contains(&id))
            .collect();
        self.commit(|tx| {
            meta_db::set_pending_rebuild(tx, id, Some(token))?;
            tx.execute(
                "INSERT OR REPLACE INTO v6_replacement_identity VALUES (?1,?2)",
                params![id, token],
            )?;
            for (slab, row) in rows {
                meta_db::set_write_intent(tx, slab, row, id, true)?;
            }
            Ok(())
        })
    }

    pub(super) fn persist_degraded_evidence(
        &mut self,
    ) -> Result<Option<meta_db::DegradedEvidence>> {
        if self.config.raid_mode != RaidMode::Raid5 {
            return Ok(None);
        }
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        let unavailable: BTreeSet<_> = self
            .missing_ids()
            .into_iter()
            .chain(self.stale.iter().copied())
            .collect();
        if unavailable.is_empty() && active.is_none() {
            return Ok(None);
        }
        let published = self.newer_usb_evidence(epoch, active)?;
        let Some(id) = active
            .map(|e| e.missing_member_id)
            .or_else(|| published.map(|e| e.missing_member_id))
            .or_else(|| unavailable.first().copied())
        else {
            return Ok(None);
        };
        if unavailable.iter().any(|&candidate| candidate != id) {
            return Err(PoolError::MissingMembers {
                member_ids: unavailable.into_iter().collect(),
            });
        }
        let evidence = active.or(published).unwrap_or(meta_db::DegradedEvidence {
            epoch: epoch
                .checked_add(1)
                .filter(|&next| next < SQLITE_END)
                .ok_or_else(|| invalid("degraded evidence epoch exhausted"))?,
            missing_member_id: id,
            missing_member_uuid: self.expected[&id].1,
        });
        let marker = UsbEvidence {
            epoch: evidence.epoch,
            active: Some(evidence),
        };
        self.publish_usb_evidence(marker, Some(id))?;
        Ok(Some(evidence))
    }

    pub(super) fn newer_usb_evidence(
        &self,
        epoch: u64,
        active: Option<meta_db::DegradedEvidence>,
    ) -> Result<Option<meta_db::DegradedEvidence>> {
        let mut published = None;
        for (&id, block) in &self.blocks {
            let Some(stored) = block_setting::<UsbEvidence>(block, EVIDENCE_KEY)? else {
                continue;
            };
            if stored.epoch == epoch && stored.active.is_some() && stored.active != active {
                return Err(invalid(
                    "USB degraded evidence conflicts with local metadata",
                ));
            }
            if stored.epoch <= epoch {
                continue;
            }
            let Some(evidence) = stored.active else {
                return Err(invalid(
                    "USB recovery completion is ahead of local metadata",
                ));
            };
            if active.is_some()
                || evidence.epoch != stored.epoch
                || evidence.missing_member_id == id
                || !self
                    .expected
                    .get(&evidence.missing_member_id)
                    .is_some_and(|(_, uuid, _)| *uuid == evidence.missing_member_uuid)
                || published.is_some_and(|previous| previous != evidence)
            {
                return Err(invalid("USB degraded evidence conflicts"));
            }
            published = Some(evidence);
        }
        Ok(published)
    }

    fn publish_usb_evidence(&mut self, marker: UsbEvidence, exclude: Option<u32>) -> Result<()> {
        let roots: Vec<_> = self
            .roots
            .values()
            .map(|member| member.location.clone())
            .collect();
        for root in roots.iter().filter(|root| Some(root.member_id) != exclude) {
            let mut block = self.blocks[&root.member_id].clone();
            if block_setting::<UsbEvidence>(&block, EVIDENCE_KEY)? == Some(marker) {
                continue;
            }
            set_block_setting(&mut block, EVIDENCE_KEY, marker)?;
            self.observe(block.write_gated(
                &self.roots[&root.member_id],
                &self.limiter,
                &self.flight,
                &AtomicBool::new(false),
            ))?;
            self.blocks.insert(root.member_id, block);
            #[cfg(test)]
            if marker.active.is_some() {
                mirror_crash_hooks::crash("partial-evidence");
                mirror_crash_hooks::crash("partial-evidence-before-redo");
            }
        }
        Ok(())
    }

    pub(crate) fn check_recovery_evidence(&self) -> Result<()> {
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        for (&id, block) in &self.blocks {
            if !self.roots.contains_key(&id) {
                continue;
            }
            let marker = block_setting::<UsbEvidence>(block, EVIDENCE_KEY)?.unwrap_or_default();
            let conflicts = marker.epoch > epoch
                || (marker.epoch == epoch && marker.active.is_some() && marker.active != active);
            let stale_survivor =
                active.is_some_and(|e| e.missing_member_id != id && marker.epoch < epoch);
            if conflicts || stale_survivor {
                return Err(invalid(format!(
                    "member {id} has conflicting or incomplete degraded evidence"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn finish_member_recovery(&mut self, id: u32) -> Result<()> {
        #[cfg(test)]
        mirror_crash_hooks::crash("last-bitmap");
        let (epoch, active) = meta_db::degraded_evidence(self.db.connection())?;
        if active.is_some_and(|e| e.missing_member_id == id)
            && self.roots.len() != self.expected.len()
        {
            return Err(PoolError::MissingMembers {
                member_ids: self.missing_ids(),
            });
        }
        let replacement = meta_db::pending_rebuilds(self.db.connection())?
            .iter()
            .any(|&(member, _)| member == id);
        if replacement && self.blocks[&id].member_gen == 0 {
            self.advance_generation()?;
        }
        self.publish_member_generation(id)?;
        if active.is_some_and(|e| e.missing_member_id == id) {
            self.publish_usb_evidence(
                UsbEvidence {
                    epoch,
                    active: None,
                },
                None,
            )?;
        }
        self.commit(|tx| {
            meta_db::set_pending_rebuild(tx, id, None)?;
            if active.is_some_and(|e| e.missing_member_id == id) {
                meta_db::clear_degraded_evidence(tx, epoch)?;
            }
            Ok(())
        })
    }

    pub(super) fn probe_roots(&mut self) {
        self.last_root_probe = Some(Instant::now());
        let offline: Vec<_> = self
            .roots
            .iter()
            .filter_map(|(&id, root)| (!root.location.root.exists()).then_some(id))
            .collect();
        for id in offline {
            self.invalidate_capacity();
            self.disk_free_cache = None;
            self.roots.remove(&id);
            self.invalidate_capacity();
            self.stale.insert(id);
            let _ = self.scheduler.mark_stale(id);
            self.member_failure(id, MemberOp::Write, "member root disappeared".into());
        }
    }

    fn persist_member_write_speeds_on_close(&mut self) -> Result<()> {
        let speeds = self.io.member_write_speeds();
        if speeds.is_empty() {
            return Ok(());
        }
        self.db
            .run_tx(SyncMode::Full, |tx| store_member_write_speeds(tx, &speeds))?;
        Ok(())
    }

    pub(crate) fn publish_member_generation(&mut self, id: u32) -> Result<()> {
        let generation = self.generation;
        let mut block = self.blocks[&id].clone();
        block.member_gen = generation;
        block.pool_gen = generation;
        let result = block.write_gated(
            &self.roots[&id],
            &self.limiter,
            &self.flight,
            &AtomicBool::new(false),
        );
        self.observe(result)?;
        self.blocks.insert(id, block);
        self.commit(|tx| {
            tx.execute(
                "UPDATE members SET member_gen=?1,is_online=1 WHERE member_id=?2",
                params![generation, id],
            )?;
            Ok(())
        })?;
        if self.stale.remove(&id) {
            self.invalidate_capacity();
            self.disk_free_cache = None;
            self.scheduler.reactivate(id);
        }
        self.publish_health_summary();
        Ok(())
    }

    fn apply_mount_compression(&mut self, override_codec: Option<CompressionCodec>) -> Result<()> {
        let codec = override_codec.unwrap_or(self.compression);
        self.decoder_reserved |= codec != CompressionCodec::None;
        let value = serde_json::to_value(codec)?;
        if codec != self.compression {
            self.db.commit_full(self.tx_seq, |tx| {
                let raw: String =
                    tx.query_row("SELECT config_json FROM pool_state WHERE id=1", [], |row| {
                        row.get(0)
                    })?;
                let mut config: serde_json::Value = serde_json::from_str(&raw)?;
                config["compression"] = value.clone();
                tx.execute(
                    "UPDATE pool_state SET config_json=?1 WHERE id=1",
                    [config.to_string()],
                )?;
                Ok(())
            })?;
            self.compression = codec;
            self.backed_up_tx = None;
        }

        // The generation update publishes these blocks, including any member
        // left with an old policy after an interrupted open.
        for id in self.roots.keys() {
            let block = self.blocks.get_mut(id).unwrap();
            let mut config: serde_json::Value = serde_json::from_str(&block.config_json)?;
            let saved: CompressionCodec =
                serde_json::from_value(config["compression"].clone()).unwrap_or_default();
            if saved != codec {
                config["compression"] = value.clone();
                block.config_json = config.to_string();
                self.backed_up_tx = None;
            }
        }
        Ok(())
    }

    fn advance_generation(&mut self) -> Result<()> {
        self.writable()?;
        let generation = self
            .generation
            .checked_add(1)
            .filter(|&g| g < SQLITE_END)
            .ok_or_else(|| invalid("pool generation exhausted"))?;
        let online: Vec<_> = self.roots.keys().copied().collect();
        for id in online {
            let mut block = self.blocks[&id].clone();
            block.pool_gen = generation;
            if !self.stale.contains(&id) {
                block.member_gen = generation;
            }
            let result = block.write_gated(
                &self.roots[&id],
                &self.limiter,
                &self.flight,
                &AtomicBool::new(false),
            );
            self.observe(result)?;
            self.blocks.insert(id, block);
        }
        let speeds = self.io.member_write_speeds();
        self.commit(|tx| {
            tx.execute("UPDATE pool_state SET pool_gen=?1 WHERE id=1", [generation])?;
            store_member_write_speeds(tx, &speeds)
        })?;
        self.generation = generation;
        self.scheduler.set_generation(generation);
        self.publish_health_summary();
        Ok(())
    }

    fn reconnect(&mut self, inner: &Inner, members: Vec<SlabMember>) -> Result<()> {
        self.writable()?;
        self.clear_wb_reservations()?;
        self.flush_pending_usb_batch()?;
        let mut nearby = self.nearby.clone();
        nearby.extend(members.into_iter().map(|m| (m.location.member_id, m)));
        if self.hub_policy_applied {
            for (&id, member) in &mut nearby {
                member.hub_id = self.hub_assignments.get(&id).copied();
            }
        }
        let blocks = scan(&nearby, &self.flight, &self.limiter)?;
        for (&id, b) in &blocks {
            if b.pool_id != self.pool_id
                || b.pool_gen > self.generation
                || self.expected.get(&id).is_none_or(|m| m.1 != b.member_uuid)
            {
                return Err(nearby[&id].location.format_error(
                    MemberOp::Manifest,
                    invalid("unexpected or newer member returned"),
                ));
            }
        }
        for id in blocks.keys() {
            self.locks
                .acquire_writable(&nearby[id].location.root, true)?;
        }
        self.validate_replacement_devices(&blocks)?;
        let roots = nearby
            .iter()
            .filter(|(id, _)| blocks.contains_key(id))
            .map(|(&id, m)| (id, m.clone()))
            .collect();
        let io = io_runtime(
            &roots,
            &inner.meta_dir,
            Arc::clone(&self.limiter),
            Arc::clone(&self.flight),
            self.read_only,
        )?;
        io.seed_member_write_speeds(&self.io.member_write_speeds());
        self.clear_cu_cache();
        self.roots = roots;
        self.resolved_identities.get_mut().clear();
        self.invalidate_capacity();
        self.disk_free_cache = None;
        self.last_root_probe = None;
        inner.replace_io_runtime(self, io);
        self.stale = blocks
            .iter()
            .filter_map(|(&id, b)| (b.member_gen < self.generation).then_some(id))
            .collect();
        self.blocks = blocks;
        self.nearby = nearby;
        self.scheduler.wb_wake.notify();
        let recovery = self.load_recovery_targets();
        if recovery.is_err() {
            self.publish_health_summary();
        }
        recovery?;
        for id in self.expected.keys() {
            if self.scheduler.is_stale(*id) {
                self.stale.insert(*id);
            }
        }
        self.restore_flight_labels();
        self.publish_health_summary();
        Ok(())
    }
}

impl V6Pool {
    pub(super) fn stop_workers(&self) {
        *self.stop.0.lock().unwrap() = true;
        self.stop.1.notify_all();
        self.inner.compress_queue.0.lock().unwrap().take();
        self.inner.compress_queue.1.notify_all();
        self.inner.scheduler.wb_wake.stop();
        self.inner.wake_drain();
    }

    pub fn init(members: Vec<SlabMember>, meta_dir: &Path, config: V6PoolConfig) -> Result<Self> {
        Self::init_registered(
            members,
            meta_dir,
            config,
            *uuid::Uuid::new_v4().as_bytes(),
            CacheMode::WriteBack,
            crate::DEFAULT_RAM_CACHE_BYTES,
            0,
        )
    }

    pub(crate) fn init_registered(
        members: Vec<SlabMember>,
        meta_dir: &Path,
        config: V6PoolConfig,
        pool_id: [u8; 16],
        cache_mode: CacheMode,
        ram_cache_bytes: u64,
        reserve_percent: u8,
    ) -> Result<Self> {
        let roots = supplied_members(members, meta_dir)?;
        let minimum = if config.raid_mode == RaidMode::Raid5 {
            2
        } else {
            1
        };
        if roots.len() < minimum || config.pool_name.trim().is_empty() {
            return Err(PoolError::InvalidConfig(
                "invalid v6 pool name or member count".into(),
            ));
        }
        let locks = PoolLocks {
            _meta: Some(open_lock(meta_dir)?),
            ..Default::default()
        };
        if meta_dir.join(META_DB_FILE).try_exists()? {
            return Err(PoolError::AlreadyExists);
        }
        let flight = Arc::new(IoFlightRecorder::default());
        let limiter = Arc::new(HubWriteLimiter::default());
        for member in roots.values() {
            let root = &member.location;
            for name in [
                SUPERBLOCK_FILE,
                META_SNAPSHOT_FILE,
                SuperblockV6::snapshot_slot_file_name(0),
                SuperblockV6::snapshot_slot_file_name(1),
            ] {
                if root
                    .root
                    .join(name)
                    .try_exists()
                    .map_err(|e| root.error(MemberOp::Probe, e))?
                {
                    return Err(PoolError::AlreadyExists);
                }
            }
        }
        for member in roots.values() {
            fs::create_dir_all(&member.location.root)?;
            locks.acquire_writable(&member.location.root, false)?;
        }
        for member in roots.values() {
            if member.location.root.join(SUPERBLOCK_FILE).try_exists()? {
                return Err(PoolError::AlreadyExists);
            }
        }
        let io = io_runtime(&roots, meta_dir, Arc::clone(&limiter), Arc::clone(&flight), false)?;
        let ids: Vec<_> = roots
            .keys()
            .map(|&id| (id, *uuid::Uuid::new_v4().as_bytes()))
            .collect();
        let hash = member_uuids_hash(&ids);
        let mut json = serde_json::to_value(&config)?;
        json["meta_dir"] = serde_json::to_value(meta_dir)?;
        json["cache_mode"] = serde_json::to_value(cache_mode)?;
        json["ram_cache_bytes"] = ram_cache_bytes.into();
        json["reserve_percent"] = reserve_percent.into();
        let json = serde_json::to_string(&json)?;
        let mut sizes = BTreeMap::new();
        for (&id, member) in &roots {
            let (size, _) = disk_space(&member.location.root)
                .map_err(|e| member.location.error(MemberOp::Space, e))?;
            let capacity = size.min(config.member_quota(id).unwrap_or(u64::MAX));
            sizes.insert(id, capacity);
        }
        let mut blocks = BTreeMap::new();
        let mut db = MetaDb::open(&meta_dir.join(META_DB_FILE))?;
        db.ensure_extension_schema()?;
        db.commit_full(0, |tx| {
            tx.execute(
                "INSERT INTO pool_state VALUES (1,?1,?2,?3,1,2,1,0,0,?4)",
                params![
                    pool_id,
                    config.pool_name,
                    raid_number(config.raid_mode),
                    json
                ],
            )?;
            meta_db::upsert_node(tx, &new_node(ROOT, 0, "", NodeKind::Directory, 0x10))?;
            for &(id, uuid) in &ids {
                tx.execute(
                    "INSERT INTO members VALUES (?1,?2,1,?3,1)",
                    params![id, uuid, sizes[&id]],
                )?;
                tx.execute(
                    "INSERT INTO v6_member_labels VALUES (?1,?2)",
                    params![id, roots[&id].location.label],
                )?;
                blocks.insert(
                    id,
                    SuperblockV6 {
                        flags: 0,
                        pool_id,
                        pool_name: config.pool_name.clone(),
                        raid_mode: config.raid_mode,
                        member_id: id,
                        member_uuid: uuid,
                        member_count: roots.len() as u32,
                        member_uuids_hash: hash,
                        pool_gen: 1,
                        member_gen: 1,
                        meta_snapshot_gen: 0,
                        meta_snapshot_sha256: [0; 32],
                        config_json: json.clone(),
                    },
                );
            }
            Ok(())
        })?;
        let mut state = State::assemble(
            db,
            meta_dir,
            roots,
            blocks,
            Some(io),
            limiter,
            flight,
            locks,
            V6OpenOptions::default(),
        )?;
        state.snapshot()?;
        state
            .stage
            .set_sync_full(state.cache_mode == CacheMode::WriteThrough)?;
        Self::start(state, meta_dir)
    }

    pub fn open(members: Vec<SlabMember>, meta_dir: &Path, options: V6OpenOptions) -> Result<Self> {
        Self::open_with_device_identities(members, meta_dir, options, BTreeMap::new())
    }

    /// Open with session-only physical identity overrides for member paths.
    pub fn open_with_device_identities(
        members: Vec<SlabMember>,
        meta_dir: &Path,
        options: V6OpenOptions,
        device_identities: BTreeMap<PathBuf, crate::MemberDeviceIdentity>,
    ) -> Result<Self> {
        Self::open_with_hub_limiter(
            members,
            meta_dir,
            options,
            device_identities,
            Arc::default(),
        )
    }

    pub(crate) fn open_with_hub_limiter(
        members: Vec<SlabMember>,
        meta_dir: &Path,
        options: V6OpenOptions,
        device_identities: BTreeMap<PathBuf, crate::MemberDeviceIdentity>,
        limiter: Arc<HubWriteLimiter>,
    ) -> Result<Self> {
        let nearby = supplied_members(members, meta_dir)?;
        if options.read_only {
            return Self::open_read_only_isolated(
                nearby,
                meta_dir,
                options,
                device_identities,
                limiter,
            );
        }
        let locks = PoolLocks {
            _meta: Some(open_lock(meta_dir)?),
            ..Default::default()
        };
        let flight = Arc::new(IoFlightRecorder::default());
        let blocks = scan(&nearby, &flight, &limiter)?;
        for id in blocks.keys() {
            locks.acquire_writable(&nearby[id].location.root, true)?;
        }
        let blocks = scan(&nearby, &flight, &limiter)?;
        if blocks.keys().any(|id| {
            !locks
                .members
                .lock()
                .unwrap()
                .contains_key(&nearby[id].location.root)
        }) {
            return Err(PoolError::Busy);
        }
        resolve_restore_manifest(meta_dir)?;
        let latest = blocks
            .values()
            .max_by_key(|b| b.pool_gen)
            .ok_or(PoolError::NotFound)?
            .clone();
        let local_path = meta_dir.join(META_DB_FILE);
        let mut local = None;
        let mut stale_generation = None;
        if local_path.try_exists()? {
            let db = MetaDb::open(&local_path)?;
            let identity = db
                .connection()
                .query_row(
                    "SELECT pool_id,pool_gen FROM pool_state WHERE id=1",
                    [],
                    |r| Ok((r.get::<_, [u8; 16]>(0)?, r.get::<_, u64>(1)?)),
                )
                .optional()?;
            match identity {
                Some((id, _)) if id != latest.pool_id => {
                    return Err(PoolError::MemberMismatch(
                        "local metadata belongs to another pool".into(),
                    ));
                }
                Some((_, generation)) if generation == latest.pool_gen => local = Some(db),
                Some((_, generation)) if generation > latest.pool_gen => {
                    return Err(PoolError::FencingMismatch {
                        local_gen: generation,
                        usb_gen: latest.pool_gen,
                    });
                }
                Some((_, generation)) => stale_generation = Some(generation),
                None => {}
            }
        }
        let matched = local.is_some();
        let mut db = if let Some(db) = local {
            db
        } else {
            if let Some(local_gen) = stale_generation {
                if blocks.values().all(|block| block.meta_snapshot_gen == 0) {
                    return Err(PoolError::FencingMismatch {
                        local_gen,
                        usb_gen: latest.pool_gen,
                    });
                }
            }
            let missing_members: Vec<_> = latest
                .member_ids()
                .into_iter()
                .filter(|id| !blocks.contains_key(id))
                .collect();
            restore_snapshot(
                meta_dir,
                meta_dir,
                &nearby,
                &blocks,
                &missing_members,
                &crate::RebuildOptions {
                    force: true,
                    dry_run: false,
                },
                Arc::clone(&limiter),
                Arc::clone(&flight),
            )?;
            MetaDb::open(&local_path)?
        };
        db.ensure_extension_schema()?;
        let mut state = State::assemble(
            db, meta_dir, nearby, blocks, None, limiter, flight, locks, options,
        )?;
        state.device_identities = device_identities;
        if state.pool_id != latest.pool_id {
            return Err(invalid(
                "snapshot pool ID differs from the member superblocks",
            ));
        }
        if matched {
            state.replay_member_spill(meta_dir)?;
            state.replay()?;
            state.recover_wb_intents()?;
        }
        state.scheduler.discard_old_segments()?;
        state.purge_orphan_stage()?;
        if matched {
            state.restore_staged_sizes()?;
        }
        state.apply_mount_compression(options.compression_override)?;
        state.advance_generation()?;
        state
            .stage
            .set_sync_full(state.cache_mode == CacheMode::WriteThrough)?;
        Self::start(state, meta_dir)
    }

    fn open_read_only_isolated(
        nearby: BTreeMap<u32, SlabMember>,
        meta_dir: &Path,
        options: V6OpenOptions,
        device_identities: BTreeMap<PathBuf, crate::MemberDeviceIdentity>,
        limiter: Arc<HubWriteLimiter>,
    ) -> Result<Self> {
        if meta_dir.join(RESTORE_MANIFEST).try_exists()? {
            return Err(PoolError::PoolFaulted(
                "incomplete metadata restore requires writable recovery".into(),
            ));
        }
        let flight = Arc::new(IoFlightRecorder::default());
        let scanned = scan(&nearby, &flight, &limiter)?;
        let mut locks = PoolLocks::default();
        for id in scanned.keys() {
            locks
                ._superblocks
                .push(protect_superblock(&nearby[id].location.root)?);
        }
        for id in scanned.keys() {
            let root = &nearby[id].location.root;
            if let Some(file) = shared_lock(&root.join(MEMBER_LOCK))? {
                locks.members.get_mut().unwrap().insert(root.clone(), file);
            } else if !cfg!(windows) {
                return Err(PoolError::Busy);
            }
        }
        let roots = scanned
            .keys()
            .map(|&id| (id, nearby[&id].clone()))
            .collect();
        let io = io_runtime(&roots, meta_dir, Arc::clone(&limiter), Arc::clone(&flight), true)?;
        locks._meta = shared_lock(&meta_dir.join(META_LOCK))?;
        if meta_dir.join(RESTORE_MANIFEST).try_exists()? {
            return Err(PoolError::PoolFaulted(
                "incomplete metadata restore requires writable recovery".into(),
            ));
        }
        let blocks = scan(&roots, &flight, &limiter)?;
        let latest = blocks
            .values()
            .max_by_key(|b| b.pool_gen)
            .ok_or(PoolError::NotFound)?;
        let pool_id = latest.pool_id;
        let generation = latest.pool_gen;
        let temp = TempDirGuard::new()?;
        let isolated = temp.0.clone();
        let path = isolated.join(META_DB_FILE);
        let mut local = None;
        if meta_dir.join(META_DB_FILE).try_exists()? {
            copy_inspection_files(meta_dir, &isolated)?;
            let db = MetaDb::open_isolated(&path)?;
            let (id, local_gen) = db.connection().query_row(
                "SELECT pool_id,pool_gen FROM pool_state WHERE id=1",
                [],
                |r| Ok((r.get::<_, [u8; 16]>(0)?, r.get::<_, u64>(1)?)),
            )?;
            if id != pool_id {
                return Err(PoolError::MemberMismatch(
                    "local metadata belongs to another pool".into(),
                ));
            }
            if local_gen > generation
                || (local_gen < generation && blocks.values().all(|b| b.meta_snapshot_gen == 0))
            {
                return Err(PoolError::FencingMismatch {
                    local_gen,
                    usb_gen: generation,
                });
            }
            if local_gen == generation {
                local = Some(db);
            }
        }
        let mut db = if let Some(db) = local {
            db
        } else {
            let missing: Vec<_> = latest
                .member_ids()
                .into_iter()
                .filter(|id| !blocks.contains_key(id))
                .collect();
            restore_snapshot(
                &isolated,
                meta_dir,
                &nearby,
                &blocks,
                &missing,
                &crate::RebuildOptions {
                    force: true,
                    dry_run: false,
                },
                Arc::clone(&limiter),
                Arc::clone(&flight),
            )?;
            MetaDb::open_isolated(&path)?
        };
        db.ensure_extension_schema()?;
        db.seal_isolated_copy()?;
        locks._temp = Some(temp);
        let mut state = State::assemble(
            db,
            &isolated,
            nearby,
            blocks,
            Some(io),
            limiter,
            flight,
            locks,
            options,
        )?;
        // Assembly validates the storage layout using the isolated copy.
        if !state
            .redo
            .replay_pending(pool_id, generation)
            .map_err(|error| {
                PoolError::PoolFaulted(format!("pending Redo requires a writable open: {error}"))
            })?
            .is_empty()
        {
            return Err(PoolError::PoolFaulted(
                "pending Redo requires a writable open".into(),
            ));
        }
        for table in ["v6_pending_row", "v6_pending_batch"] {
            let exists: bool = state.db.connection().query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                [table],
                |row| row.get(0),
            )?;
            if exists
                && state.db.connection().query_row(
                    &format!("SELECT EXISTS(SELECT 1 FROM {table})"),
                    [],
                    |row| row.get::<_, bool>(0),
                )?
            {
                return Err(PoolError::PoolFaulted(
                    "pending Redo requires a writable open".into(),
                ));
            }
        }
        state.device_identities = device_identities;
        Self::start(state, meta_dir)
    }

    pub fn compression(&self) -> CompressionCodec {
        self.with(|state| Ok(state.compression)).unwrap_or_default()
    }

    fn start(mut state: State, meta_dir: &Path) -> Result<Self> {
        let timings = state.timings.clone();
        let pool_id = uuid::Uuid::from_bytes(state.pool_id).to_string();
        let flight = Arc::clone(&state.flight);
        let read_only = state.read_only;
        let compression = state.compression;
        let is_write_through = state.cache_mode == CacheMode::WriteThrough;
        let members = state.expected.keys().copied().collect::<Vec<_>>();
        if !read_only {
            for &id in &members {
                if !state.roots.contains_key(&id) || state.stale.contains(&id) {
                    state.scheduler.mark_stale(id)?;
                }
            }
        }
        state
            .cached_row_tolerance_exceeded
            .set(state.row_tolerance_exceeded().unwrap_or(true));
        *state.summary.write().unwrap() = CachedEngineSummary::from_state(&state);
        let canonical_meta_dir = if read_only {
            crate::common::durable_fs::prospective_canonical_path(meta_dir)?
        } else {
            canonicalize(meta_dir)?
        };
        let pool = Self {
            inner: Arc::new_cyclic(|inner| {
                state.quarantine_owner = inner.clone();
                Inner {
                    timings,
                    scheduler: Arc::clone(&state.scheduler),
                    limiter: RwLock::new(Arc::clone(&state.limiter)),
                    runtime_swap_lock: TimedLock::default(),
                    wb_quiesce: Default::default(),
                    summary: Arc::clone(&state.summary),
                    runtime: RwLock::new(Arc::downgrade(&state.io)),
                    wb_flush_requests: AtomicUsize::new(state.wb_flush_requests),
                    has_quarantine: AtomicBool::new(state.has_quarantine()),
                    io_cancel: AtomicBool::new(false),
                    meta_dir: canonical_meta_dir,
                    ram_budget: Arc::clone(&state.ram_budget),
                    compress_queue: (Mutex::new(Some(VecDeque::new())), Condvar::new()),
                    state: Mutex::new(Some(state)),
                    drain_lock: TimedLock::default(),
                    drain_done: Condvar::new(),
                    resync_done: Condvar::new(),
                    online_resync: Mutex::default(),
                    drain_wake: (Mutex::default(), Condvar::new()),
                    flight,
                    foreground_writes: AtomicUsize::new(0),
                }
            }),
            threads: Mutex::default(),
            stop: Arc::new((Mutex::new(false), Condvar::new())),
            shutdown: Mutex::default(),
        };
        if !read_only {
            if compression != CompressionCodec::None {
                for worker_id in 0..compression_workers() {
                    let inner = Arc::clone(&pool.inner);
                    let worker = thread::Builder::new()
                        .name(format!("v6-compress-{worker_id}"))
                        .spawn(move || inner.compress_worker())?;
                    pool.threads.lock().unwrap().push(worker);
                }
            }
            for id in members {
                let inner = Arc::clone(&pool.inner);
                let worker = thread::Builder::new()
                    .name(format!("v6-wb-{id}"))
                    .spawn(move || inner.member_writer(id))?;
                pool.threads.lock().unwrap().push(worker);
            }
            for (name, maintenance) in [("v6-drain", false), ("v6-maintenance", true)] {
                let inner = Arc::clone(&pool.inner);
                let stop = Arc::clone(&pool.stop);
                let mut reclaim_again = false;
                let worker = thread::Builder::new()
                    .name(name.into())
                    .spawn(move || loop {
                        if maintenance {
                            let mut done = stop.0.lock().unwrap();
                            if !*done
                                && (!reclaim_again
                                    || inner.foreground_writes.load(Ordering::Acquire) != 0)
                            {
                                (done, _) = stop
                                    .1
                                    .wait_timeout_while(done, Duration::from_secs(1), |done| !*done)
                                    .unwrap();
                            }
                            if *done {
                                break;
                            }
                        } else {
                            let poll = if is_write_through {
                                WT_DRAIN_POLL
                            } else {
                                Duration::from_secs(1)
                            };
                            let timeout = inner
                                .with(|state| {
                                    let now = Instant::now();
                                    let poll = state
                                        .wb_small_wait(now)
                                        .into_iter()
                                        .chain(state.wb_quarantine_wait(now))
                                        .fold(poll, Duration::min);
                                    Ok(state.wt_drain_grace.as_ref().map_or(poll, |grace| {
                                        poll.min(
                                            grace
                                                .deadline
                                                .saturating_duration_since(Instant::now()),
                                        )
                                    }))
                                })
                                .unwrap_or(poll);
                            let (mut wake, _) = inner
                                .drain_wake
                                .1
                                .wait_timeout_while(
                                    inner.drain_wake.0.lock().unwrap(),
                                    timeout,
                                    |wake| !*wake,
                                )
                                .unwrap();
                            *wake = false;
                        }
                        if *stop.0.lock().unwrap() {
                            break;
                        }
                        reclaim_again = false;
                        let result = if maintenance {
                            if inner.foreground_writes.load(Ordering::Acquire) != 0 {
                                continue;
                            }
                            debug_assert_eq!(active_hub_permits(), 0);
                            let Some(_drain) = inner.drain_lock.try_lock() else {
                                continue;
                            };
                            inner.with(|state| {
                                if inner.foreground_writes.load(Ordering::Acquire) == 0 {
                                    reclaim_again = state.background_maintenance()?;
                                }
                                Ok(())
                            })
                        } else {
                            let _drain = inner.lock_drain_during_resync("background_poll");
                            inner.background_drain()
                        };
                        if let Err(error) = result {
                            let _ = inner.with(|state| {
                                state.remember(&error);
                                Ok(())
                            });
                        }
                    })?;
                pool.threads.lock().unwrap().push(worker);
            }
        }
        {
            let mut mounts = DIAGNOSTIC_MOUNTS.lock().unwrap();
            mounts.retain(|_, inner| inner.strong_count() != 0);
            mounts.insert(
                (pool_id, meta_dir.to_path_buf()),
                Arc::downgrade(&pool.inner),
            );
        }
        Ok(pool)
    }

    pub fn is_read_only(&self) -> bool {
        self.inner
            .state
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|s| s.read_only)
    }

    pub fn shutdown(&self, drain: bool) -> Result<()> {
        self.shutdown_report(drain, false).map(|_| ())
    }

    fn cancel_shutdown_io(&self) {
        self.stop_workers();
        self.signal_io_cancel();
        self.inner.limiter.read().unwrap().cancel_all();
        let runtime = self.inner.runtime.read().unwrap().upgrade();
        if let Some(runtime) = runtime {
            runtime.cancel_pending();
        }
        self.inner.drain_done.notify_all();
    }

    pub(super) fn signal_io_cancel(&self) {
        // Serialize with the predicate check so the wake cannot be lost.
        let _quiesce = self.inner.wb_quiesce.0.lock().unwrap();
        self.inner.io_cancel.store(true, Ordering::Release);
        self.inner.ram_budget.notify_all();
        self.inner.drain_lock.notify_all();
        self.inner.runtime_swap_lock.notify_all();
        self.inner.wb_quiesce.1.notify_all();
        self.inner.resync_done.notify_all();
    }

    fn finish_shutdown(&self, state: Option<State>) -> usize {
        self.cancel_shutdown_io();
        let threads = std::mem::take(&mut *self.threads.lock().unwrap());
        let Some(state) = state else {
            return 0;
        };
        let dir = &self.inner.meta_dir;
        let lock = Arc::clone(&state.locks);
        let mut detached = 0;
        for worker in threads {
            let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
            while !worker.is_finished() && Instant::now() < deadline {
                thread::sleep(
                    Duration::from_millis(5)
                        .min(deadline.saturating_duration_since(Instant::now())),
                );
            }
            if worker.is_finished() {
                let _ = worker.join();
            } else {
                detached += 1;
                watch_zombie(dir, Some(Arc::clone(&lock)), worker);
            }
        }
        let io = Arc::clone(&state.io);
        drop(state);
        detached + io.shutdown_bounded(SHUTDOWN_TIMEOUT, dir, lock)
    }

    fn defer_shutdown(&self) -> ShutdownReport {
        let pool = Self {
            inner: Arc::clone(&self.inner),
            threads: Mutex::new(std::mem::take(&mut *self.threads.lock().unwrap())),
            stop: Arc::clone(&self.stop),
            shutdown: Mutex::default(),
        };
        monitor_zombie(&self.inner.meta_dir, move || {
            let drain = pool
                .inner
                .drain_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut guard = pool.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(state) = guard.as_mut() {
                state.publish_health_summary();
                let _ = state.save_for_fast_shutdown();
                *state.summary.write().unwrap() = CachedEngineSummary::from_state(state);
            }
            let old_state = guard.take();
            drop(guard);
            drop(drain);
            pool.finish_shutdown(old_state);
        });
        ShutdownReport {
            detached_workers: 1,
            local_sync_error: Some("Local synchronization is pending in a detached worker".into()),
            ..Default::default()
        }
    }

    pub(crate) fn shutdown_report(
        &self,
        drain: bool,
        backup_snapshot: bool,
    ) -> Result<ShutdownReport> {
        let _serial = self.shutdown.lock().unwrap();
        let mut report = ShutdownReport {
            local_synced: true,
            ..Default::default()
        };
        if self.inner.io_cancel.load(Ordering::Acquire) {
            let detached_workers = zombie_worker_count(&self.inner.meta_dir);
            return Ok(ShutdownReport {
                detached_workers,
                local_synced: detached_workers == 0,
                local_sync_error: (detached_workers != 0)
                    .then(|| "Local synchronization is pending in a detached worker".into()),
                ..report
            });
        }
        // Wake foreground COW before waiting for its drain guard.
        self.inner
            .ram_budget
            .shutting_down
            .store(true, Ordering::Release);
        self.inner.ram_budget.notify_all();
        let _reset_ram_shutdown = ScopeGuard(Some(|| {
            self.inner
                .ram_budget
                .shutting_down
                .store(false, Ordering::Release);
            self.inner.ram_budget.notify_all();
        }));
        let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
        let _drain = if drain {
            self.inner.lock_drain("shutdown")
        } else {
            self.cancel_shutdown_io();
            // Fast shutdown has already cancelled I/O and still needs the drain guard.
            let Ok(guard) = self
                .inner
                .drain_lock
                .lock_until(deadline, &AtomicBool::new(false))
            else {
                return Ok(self.defer_shutdown());
            };
            guard
        };
        let mut guard = if drain {
            self.inner.state.lock().unwrap()
        } else {
            let Some(guard) = try_lock_until(&self.inner.state, deadline) else {
                drop(_drain);
                return Ok(self.defer_shutdown());
            };
            guard
        };

        if let Some(state) = guard.as_mut() {
            state.clear_cu_cache();
        }

        // A rejected drain leaves the live pool available for a subsequent fast shutdown.
        if drain {
            if let Some(state) = guard.as_ref().filter(|state| !state.read_only) {
                state.writable()?;
            }
        }
        if let Some(state) = guard.as_ref() {
            state.publish_health_summary();
        }

        let detached = std::cell::Cell::new(0);
        let state_guard = RefCell::new(Some(guard));
        let cleanup = ScopeGuard(Some(|| {
            let mut guard = state_guard
                .take()
                .unwrap_or_else(|| self.inner.state.lock().unwrap());
            self.signal_io_cancel();
            if let Some(state) = guard.as_ref() {
                *state.summary.write().unwrap() = CachedEngineSummary::from_state(state);
            }
            let old_state = guard.take();
            drop(guard);
            drop(_drain);
            detached.set(self.finish_shutdown(old_state));
        }));
        // Keep the current guard in a cell so the drain path can release and reacquire it.
        let result: Result<()> = (|| {
            if drain {
                loop {
                    let slot = state_guard.borrow();
                    let Some(state) = slot.as_ref().unwrap().as_ref() else {
                        break;
                    };
                    if state.read_only {
                        break;
                    }
                    state.writable()?;
                    if state.pending_stage_bytes()? == 0 && state.wb_rows.is_empty() {
                        break;
                    }
                    drop(slot);
                    drop(state_guard.take());
                    self.inner.wait_wb_usb()?;
                    self.inner.drain_locked(None, "shutdown")?;
                    state_guard.replace(Some(self.inner.state.lock().unwrap()));
                }
            }
            if let Some(state) = state_guard.borrow_mut().as_mut().unwrap().as_mut() {
                if !drain {
                    report.local_sync_error = state.save_for_fast_shutdown().err();
                    match state.pending_stage_bytes() {
                        Ok(bytes) => report.pending_stage_bytes = bytes,
                        Err(error) => {
                            let detail = format!("read pending stage bytes: {error}");
                            if let Some(previous) = &mut report.local_sync_error {
                                previous.push_str("; ");
                                previous.push_str(&detail);
                            } else {
                                report.local_sync_error = Some(detail);
                            }
                        }
                    }
                    report.local_synced = report.local_sync_error.is_none();
                } else if !state.read_only {
                    state.clear_wb_reservations()?;
                    state.flush_pending_usb_batch()?;
                    state.clean_stage()?;
                    state.advance_generation()?;
                    if backup_snapshot && state.roots.len() >= state.expected.len().min(3) {
                        state.snapshot()?;
                        report.snapshot_backed_up = true;
                    }
                    state.flush_write_back_databases()?;
                    report.pending_stage_bytes = state.pending_stage_bytes()?;
                }
            }
            Ok(())
        })();
        drop(cleanup);
        report.detached_workers = detached.get();
        result.map(|()| report)
    }

    pub(crate) fn member_statuses(&self) -> Vec<crate::MemberStatus> {
        self.with(|s| Ok(s.member_statuses())).unwrap_or_default()
    }

    pub(crate) fn missing_members(&self) -> Vec<u32> {
        self.with(|s| {
            Ok(s.missing_ids()
                .into_iter()
                .chain(s.stale.iter().copied())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect())
        })
        .unwrap_or_default()
    }

    pub(crate) fn member_roots_with_ids(&self) -> Vec<(u32, PathBuf)> {
        self.with(|s| {
            Ok(s.roots
                .iter()
                .map(|(&id, root)| (id, root.location.root.clone()))
                .collect())
        })
        .unwrap_or_default()
    }

    pub(crate) fn member_generations(&self, id: u32) -> Result<(u64, u64)> {
        self.with(|s| {
            Ok((
                s.generation,
                s.blocks.get(&id).map_or(0, |block| block.member_gen),
            ))
        })
    }

    /// Reconnect returning RAID 5 members and recover their dirty rows while mounted.
    /// An incomplete report preserves the remaining intents for a subsequent invocation.
    pub fn resync_member_incremental(
        &self,
        members: Vec<SlabMember>,
        batch_rows: usize,
        cancel: &AtomicBool,
    ) -> Result<crate::ResyncReport> {
        self.resync_incremental(members, batch_rows, cancel, |_| {})
    }

    pub(super) fn resync_incremental(
        &self,
        members: Vec<SlabMember>,
        batch_rows: usize,
        cancel: &AtomicBool,
        mut row_started: impl FnMut(RowKey),
    ) -> Result<crate::ResyncReport> {
        let _serial = self
            .inner
            .online_resync
            .try_lock()
            .map_err(|_| PoolError::Busy)?;
        let mut report = crate::ResyncReport::default();
        let ids = if cancel.load(Ordering::Acquire) {
            Vec::new()
        } else {
            let _drain = self.inner.lock_drain("online_reconnect");
            self.inner.replace_io_runtime_safely(|s| {
                if cancel.load(Ordering::Acquire) {
                    return Ok(Vec::new());
                }
                if s.config.raid_mode != RaidMode::Raid5 {
                    return Err(invalid("online resync requires RAID 5"));
                }
                if s.is_faulted()? {
                    return Err(PoolError::PoolFaulted(
                        "online resync requires a degraded writable pool".into(),
                    ));
                }
                let stale = s.stale.clone();
                s.reconnect(&self.inner, members)?;
                s.stale.extend(stale);
                s.invalidate_capacity();
                s.publish_health_summary();
                s.check_recovery_evidence()?;
                let ids: Vec<_> = s
                    .stale
                    .iter()
                    .copied()
                    .filter(|id| s.roots.contains_key(id))
                    .collect();
                if meta_db::pending_rebuilds(s.db.connection())?
                    .iter()
                    .any(|(id, _)| ids.contains(id))
                {
                    return Err(invalid(
                        "online resync requires returning members, not replacements",
                    ));
                }
                Ok(ids)
            })?
        };
        let batch_rows = i64::try_from(batch_rows.max(1)).unwrap_or(i64::MAX);
        'members: for id in ids {
            let mut after = (-1_i64, -1_i64);
            loop {
                if cancel.load(Ordering::Acquire) {
                    break 'members;
                }
                let rows = self.with(|s| {
                    let mut stmt = s.db.connection().prepare_cached(
                        "SELECT slab_id,stripe_idx,expected_epoch FROM write_intent_bitmap
                         WHERE member_id=?1 AND (slab_id,stripe_idx)>(?2,?3)
                         ORDER BY slab_id,stripe_idx LIMIT ?4",
                    )?;
                    let rows = stmt.query_map(params![id, after.0, after.1, batch_rows], |r| {
                        Ok((
                            RowKey {
                                slab_id: r.get(0)?,
                                stripe_idx: r.get(1)?,
                            },
                            r.get::<_, u64>(2)?,
                        ))
                    })?;
                    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
                })?;
                if rows.is_empty() {
                    let _drain = self.inner.lock_drain("finish_online_resync");
                    if cancel.load(Ordering::Acquire) {
                        break 'members;
                    }
                    if self.with(|s| {
                        s.writable()?;
                        if !s.roots.contains_key(&id) {
                            return Err(s.member_failure(
                                id,
                                MemberOp::Write,
                                "member is offline".into(),
                            ));
                        }
                        if !meta_db::write_intents(s.db.connection(), id)?.is_empty() {
                            return Ok(false);
                        }
                        if s.stale.contains(&id) {
                            s.finish_member_recovery(id)?;
                            s.rearm_fault_capture_if_recovered()?;
                        }
                        Ok(true)
                    })? {
                        break;
                    }
                    // A busy row or a newer intent may precede the end of this pass.
                    after = (-1, -1);
                    thread::sleep(Duration::from_millis(2));
                    continue;
                }
                for (key, epoch) in rows {
                    let yield_until = Instant::now() + Duration::from_millis(20);
                    while self.inner.foreground_writes.load(Ordering::Acquire) != 0
                        && Instant::now() < yield_until
                        && !cancel.load(Ordering::Acquire)
                    {
                        thread::sleep(Duration::from_millis(1));
                    }
                    let drain = loop {
                        if cancel.load(Ordering::Acquire) {
                            break 'members;
                        }
                        if let Some(drain) = self.inner.drain_lock.try_lock() {
                            break drain;
                        }
                        thread::sleep(Duration::from_millis(1));
                    };
                    let work = self.with(|s| {
                        s.writable()?;
                        if cancel.load(Ordering::Acquire)
                            || !s.stale.contains(&id)
                            || s.scheduler.has_pending_row(key)
                            || s.admitting_rows.contains(&key)
                            || s.wb_reservation(key.slab_id, key.stripe_idx)
                            || s.db
                                .connection()
                                .query_row(
                                    "SELECT expected_epoch FROM write_intent_bitmap
                                 WHERE slab_id=?1 AND stripe_idx=?2 AND member_id=?3",
                                    params![key.slab_id, key.stripe_idx, id],
                                    |row| row.get::<_, u64>(0),
                                )
                                .optional()?
                                != Some(epoch)
                        {
                            return Ok(None);
                        }
                        if !s.roots.contains_key(&id) {
                            return Err(s.member_failure(
                                id,
                                MemberOp::Write,
                                "member is offline".into(),
                            ));
                        }
                        let slab = s.slab(key.slab_id)?;
                        if !slab.members.contains(&id) {
                            return Err(invalid(
                                "write intent refers to a member outside the slab",
                            ));
                        }
                        s.wait_inflight_target(key.slab_id, key.stripe_idx)?;
                        // Share the WB reservation exclusion with allocators and slab reclaim.
                        s.resyncing_row = Some(key);
                        s.admitting_rows.insert(key);
                        let reads = s.enqueue_row_images_excluding(&slab, key.stripe_idx, Some(id));
                        Ok(Some((slab, Arc::clone(&s.io), reads)))
                    })?;
                    drop(drain);
                    after = (i64::from(key.slab_id), i64::from(key.stripe_idx));
                    let Some((slab, io, reads)) = work else {
                        continue;
                    };
                    let _row = ResyncRowGuard {
                        inner: &self.inner,
                        key,
                    };
                    row_started(key);
                    if cancel.load(Ordering::Acquire) {
                        break 'members;
                    }
                    let result = (|| {
                        let reads = reads?.wait();
                        if cancel.load(Ordering::Acquire) {
                            return Ok(false);
                        }
                        let image = self.with(|s| {
                            let mut images =
                                s.finish_row_images(&slab, key.stripe_idx, Some(id), reads)?;
                            images
                                .images
                                .remove(&id)
                                .ok_or_else(|| invalid("missing reconstructed image"))
                        })?;
                        if cancel.load(Ordering::Acquire) {
                            return Ok(false);
                        }
                        let redo = redo_image(id, u16::MAX, &image);
                        let write = if layout(RaidMode::Raid5, slab.kind) == SlabLayout::Mirror2 {
                            io.enqueue_mirror_patch(
                                key.slab_id,
                                key.stripe_idx,
                                IoPriority::Meta,
                                redo,
                                true,
                            )
                            .and_then(Completion::wait)
                        } else {
                            io.apply_redo(key.slab_id, key.stripe_idx, IoPriority::Meta, redo)
                        };
                        let checked = write.and_then(|()| io.flush_member(id)).and_then(|()| {
                            State::enqueue_rebuild_member_read(
                                &io,
                                key.slab_id,
                                key.stripe_idx,
                                id,
                                u16::MAX,
                            )?
                            .wait()
                        });
                        self.with(|s| {
                            let (bytes, _) = s.observe(checked)?;
                            if bytes != image {
                                return Err(invalid(format!(
                                    "member {id}, slab {}, row {}: recovery verification mismatch",
                                    key.slab_id, key.stripe_idx
                                )));
                            }
                            let cleared = s.commit(|tx| {
                                meta_db::clear_write_intent_if_epoch(
                                    tx,
                                    key.slab_id,
                                    key.stripe_idx,
                                    id,
                                    epoch,
                                )
                            })?;
                            if cleared {
                                s.wb_member_recovered(key.slab_id, key.stripe_idx, id);
                            }
                            Ok(cleared)
                        })
                    })();
                    match result {
                        Ok(cleared) => report.completed_rows += u64::from(cleared),
                        Err(error) => {
                            report.failed_rows += 1;
                            report.faults.push(error.to_string());
                            break 'members;
                        }
                    }
                }
                thread::yield_now();
            }
        }
        self.with(|s| {
            s.clear_cu_cache();
            let unavailable: BTreeSet<_> = s
                .missing_ids()
                .into_iter()
                .chain(s.stale.iter().copied())
                .collect();
            for &id in &unavailable {
                report.remaining_dirty_rows += s.db.connection().query_row(
                    "SELECT count(*) FROM write_intent_bitmap WHERE member_id=?1",
                    [id],
                    |row| row.get::<_, u64>(0),
                )?;
            }
            report.complete = !cancel.load(Ordering::Acquire)
                && unavailable.is_empty()
                && report.failed_rows == 0;
            Ok(report)
        })
    }

    pub fn resync_members(&self, members: Vec<SlabMember>) -> Result<u64> {
        self.resync_members_report(members)?.completed_count()
    }

    pub fn resync_members_report(&self, members: Vec<SlabMember>) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("resync_members");
        self.inner.replace_io_runtime_safely(|s| {
            s.reconnect(&self.inner, members)?;
            let mut total = crate::ResyncReport {
                complete: true,
                ..Default::default()
            };
            for id in s
                .stale
                .iter()
                .filter(|id| s.roots.contains_key(id))
                .copied()
                .collect::<Vec<_>>()
            {
                let mut report = s.synchronize_member(id)?;
                total.completed_rows += report.completed_rows;
                total.remaining_dirty_rows += report.remaining_dirty_rows;
                total.failed_rows += report.failed_rows;
                total.lost_ranges.append(&mut report.lost_ranges);
                total.faults.append(&mut report.faults);
                total.complete &= report.complete;
            }
            for id in s.missing_ids() {
                let count = meta_db::write_intents(s.db.connection(), id)?.len() as u64;
                total.remaining_dirty_rows += count;
                total.complete = false;
                total.faults.push(format!("member {id} is offline"));
            }
            if total.complete && total.completed_rows != 0 {
                s.rearm_fault_capture_if_recovered()?;
            }
            Ok(total)
        })
    }

    pub fn resync_member(&self, member: SlabMember) -> Result<u64> {
        self.resync_member_report(member)?.completed_count()
    }

    pub fn resync_member_report(&self, member: SlabMember) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("resync_member");
        self.inner.replace_io_runtime_safely(|s| {
            let id = member.location.member_id;
            s.reconnect(&self.inner, vec![member])?;
            let report = s.synchronize_member(id)?;
            if report.complete && report.completed_rows != 0 {
                s.rearm_fault_capture_if_recovered()?;
            }
            Ok(report)
        })
    }

    pub fn rebuild_replaced_member(&self, member: SlabMember) -> Result<u64> {
        self.rebuild_replaced_member_report(member)?
            .completed_count()
    }

    pub fn rebuild_replaced_member_report(
        &self,
        mut member: SlabMember,
    ) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("rebuild_replaced_member");
        self.inner.replace_io_runtime_safely(|s| {
            s.writable()?;
            s.flush_pending_usb_batch()?;
            s.clear_lookup_caches();
            let id = member.location.member_id;
            if s.hub_policy_applied {
                member.hub_id = s.hub_assignments.get(&id).copied();
            }
            let expected = s.expected.get(&id).ok_or(PoolError::NotFound)?;
            if s.config.raid_mode != RaidMode::Raid5 {
                return Err(PoolError::UnsupportedRaidMode(s.config.raid_mode));
            }
            let pending = meta_db::pending_rebuilds(s.db.connection())?
                .into_iter()
                .find_map(|(target, token)| (target == id).then_some(token));
            if member.location.root.join(SUPERBLOCK_FILE).try_exists()? {
                let existing = SuperblockV6::read_member_root(&member.location.root)?;
                let token = block_setting::<[u8; 16]>(&existing, REPLACEMENT_KEY)?;
                if existing.pool_id != s.pool_id
                    || existing.member_id != id
                    || existing.member_uuid != expected.1
                    || token.is_none()
                    || pending.is_some_and(|pending| Some(pending) != token)
                    || (pending.is_none() && existing.member_gen != 0)
                {
                    return Err(PoolError::AlreadyExists);
                }
                s.reconnect(&self.inner, vec![member])?;
                return s.synchronize_member(id);
            }
            if s.roots.contains_key(&id) || pending.is_some() {
                return Err(PoolError::AlreadyExists);
            }
            let mut block = s.blocks.values().next().ok_or(PoolError::NotFound)?.clone();
            block.member_id = id;
            block.member_uuid = expected.1;
            block.member_gen = 0;
            block.meta_snapshot_gen = 0;
            block.meta_snapshot_sha256 = [0; 32];
            let token = *uuid::Uuid::new_v4().as_bytes();
            set_block_setting(&mut block, REPLACEMENT_KEY, token)?;
            s.locks.acquire_writable(&member.location.root, false)?;
            let mut roots = s.roots.clone();
            roots.insert(id, member.clone());
            let io = io_runtime(&roots, &self.inner.meta_dir, Arc::clone(&s.limiter), Arc::clone(&s.flight), false)?;
            io.seed_member_write_speeds(&s.io.member_write_speeds());
            s.observe(block.write_gated(&member, &s.limiter, &s.flight, &AtomicBool::new(false)))?;
            s.initialize_rebuild(id, token)?;
            s.clear_cu_cache();
            s.roots = roots;
            s.invalidate_capacity();
            s.disk_free_cache = None;
            s.last_root_probe = None;
            self.inner.replace_io_runtime(s, io);
            s.stale.insert(id);
            s.blocks.insert(id, block);
            s.nearby.insert(id, member);
            s.restore_flight_labels();
            s.publish_health_summary();
            s.synchronize_member(id)
        })
    }

    pub fn set_hub_write_limits(
        &self,
        hubs: BTreeMap<u32, u32>,
        limits: BTreeMap<u32, usize>,
    ) -> Result<()> {
        self.update_hub_runtime(hubs, |current| {
            Arc::new(current.with_updated_limits(limits))
        })
    }

    pub(crate) fn set_hub_policy(
        &self,
        hubs: BTreeMap<u32, u32>,
        limiter: Arc<HubWriteLimiter>,
    ) -> Result<()> {
        self.update_hub_runtime(hubs, |_| limiter)
    }

    fn update_hub_runtime(
        &self,
        hubs: BTreeMap<u32, u32>,
        limiter: impl FnOnce(&HubWriteLimiter) -> Arc<HubWriteLimiter>,
    ) -> Result<()> {
        self.update_hub_runtime_with_timeout(RUNTIME_SWAP_TIMEOUT, hubs, limiter)
    }

    pub(super) fn update_hub_runtime_with_timeout(
        &self,
        timeout: Duration,
        hubs: BTreeMap<u32, u32>,
        limiter: impl FnOnce(&HubWriteLimiter) -> Arc<HubWriteLimiter>,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let _drain = self.inner.lock_drain_until("hub_limits", deadline)?;
        self.inner.replace_io_runtime_safely_until(deadline, |s| {
            let mut roots = s.roots.clone();
            for (&id, root) in &mut roots {
                root.hub_id = hubs.get(&id).copied();
            }
            let limiter = limiter(&s.limiter);
            let io = io_runtime(
                &roots,
                &self.inner.meta_dir,
                Arc::clone(&limiter),
                Arc::clone(&s.flight),
                s.read_only,
            )?;
            io.seed_member_write_speeds(&s.io.member_write_speeds());
            time_remaining(deadline, &self.inner.io_cancel, "preparing the hub policy")?;
            s.limiter = Arc::clone(&limiter);
            *self.inner.limiter.write().unwrap() = limiter;
            if self.inner.io_cancel.load(Ordering::Acquire) {
                s.limiter.cancel_all();
            }
            for (&id, member) in &mut s.nearby {
                member.hub_id = hubs.get(&id).copied();
            }
            s.hub_assignments = hubs;
            s.hub_policy_applied = true;
            s.roots = roots;
            self.inner.replace_io_runtime(s, io);
            s.invalidate_capacity();
            s.restore_flight_labels();
            s.publish_health_summary();
            Ok(())
        })
    }
}

#[cfg(all(test, windows))]
mod shutdown_tests {
    use super::*;

    #[test]
    fn fast_shutdown_saves_faulted_state_without_member_io() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("member");
        fs::create_dir(&root).unwrap();
        let pool = V6Pool::init(
            vec![SlabMember {
                hub_id: None,
                location: MemberRoot {
                    member_id: 0,
                    label: "member".into(),
                    root,
                },
            }],
            &dir.path().join("meta"),
            V6PoolConfig {
                raid_mode: RaidMode::Raid0,
                ..Default::default()
            },
        )
        .unwrap();
        pool.with(|state| {
            state.pending = true;
            assert!(state.writable().is_err());
            Ok(())
        })
        .unwrap();
        let before = pool.io_flight_snapshot();
        let runtime = pool.inner.runtime.read().unwrap().clone();
        let report = pool.shutdown_report(false, false).unwrap();
        assert!(report.local_synced);
        assert_eq!(report.detached_workers, 0);
        assert!(pool.inner.state.lock().unwrap().is_none());
        assert!(pool.threads.lock().unwrap().is_empty());
        assert!(runtime.upgrade().is_none());
        let after = pool.io_flight_snapshot();
        assert_eq!(before.events, after.events);
        assert!(after.in_flight.is_empty());
    }
}
