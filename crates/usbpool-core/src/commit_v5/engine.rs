use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::codec::{self, Operation};
use super::index;
use super::replay::{scan_v5, Scan, View};
use super::storage::{Storage, VerificationReport};
use super::writer::{self, Stripes, Writer};
use super::{hex, invalid, LOG_NAME};
use crate::io::sync_parent;
use crate::meta::{name_key, now_ns, path_parts, valid_name};
use crate::pool::{
    absolute_directory_path, check_meta_dir_overlap, hold_manifest_with_access,
    load_rebuild_members, prospective_canonical_path, read_manifest, resolve_meta_dir,
    write_manifest, MANIFEST_NAME,
};
use crate::{
    CacheMode, FileEntry, FileTier, NodeKind, PoolError, PoolFormat, PoolManifest, PoolOpenOptions,
    Result,
};

/// Append-only RAID5 engine for format v5 member directories.
pub struct V5Pool {
    pub(super) manifest: PoolManifest,
    pub(super) storage: Storage,
    pub(super) view: RwLock<Arc<View>>,
    pub(super) mutable: Mutex<Mutable>,
    suspect: Mutex<BTreeSet<u64>>,
    checked_groups: Mutex<BTreeSet<u64>>,
    initial_report: VerificationReport,
    meta_dir: PathBuf,
    cache_mode: CacheMode,
    locks: Mutex<Option<Arc<Vec<File>>>>,
    meta_lock: Mutex<Option<File>>,
    wakeup: Arc<(Mutex<Wakeup>, Condvar)>,
    worker: Mutex<Option<JoinHandle<()>>>,
    grace: Duration,
    cooldown: Duration,
    io_timeout: Duration,
}

pub(super) struct Mutable {
    pub writer: Option<Writer>,
    pub opened: BTreeMap<u64, usize>,
    pub imports: BTreeMap<Uuid, super::import::Session>,
    pub stage: Option<super::stage::Stage>,
    ram: BTreeMap<u64, BTreeMap<u64, BufferedStripe>>,
    background_error: Option<String>,
    pub closed: bool,
}

pub(super) struct BufferedStripe {
    pub data: Vec<u8>,
    pub end: u64,
    pub modified: i64,
}

#[derive(Default)]
struct Wakeup {
    deadline: Option<Instant>,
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
    for root in roots.iter().take(2) {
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
        super::stage::Stage::open(
            &manifest.meta_dir,
            &conn,
            &scan,
            pool,
            manifest.stripe_size,
            storage.mask,
        )?;
    }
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
    if members.len() + 1 < ids.len() {
        return Err(PoolError::MemberMismatch(
            "more than one v5 member missing".into(),
        ));
    }
    let mut locks = Vec::new();
    let mut paths = BTreeMap::new();
    for (member, root) in members {
        let path = root.join(MANIFEST_NAME);
        let lock = hold_manifest_with_access(&path, read_only || roots.len() != ids.len())?;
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
    let pool = Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
    index::guard_owner(&prospective)?;
    let report = storage.report(&scan, true)?;
    if dry_run {
        index::validate_existing(&prospective.join(index::DB_NAME), pool, scan.records())?;
        super::stage::Stage::check_existing(&prospective, &scan, pool, manifest.stripe_size)?;
        return Ok((report, Arc::new(scan.view), 0));
    }
    fs::create_dir_all(&target)?;
    let dir = resolve_meta_dir(&target, &member_paths)?;
    let _lock = index::lock(&dir)?;
    index::guard_owner(&dir)?;
    super::stage::Stage::check_existing(&dir, &scan, pool, manifest.stripe_size)?;
    index::replay_to_db(&dir.join(index::DB_NAME), &manifest, &scan, storage.mask)?;
    let db_bytes = fs::metadata(dir.join(index::DB_NAME))?.len();
    Ok((report, Arc::new(scan.view), db_bytes))
}

impl V5Pool {
    pub fn open(roots: &[PathBuf], options: PoolOpenOptions, read_only: bool) -> Result<Arc<Self>> {
        if options.auto_tier_enabled_override == Some(true)
            || options.throughput_placement == Some(true)
        {
            return Err(PoolError::UnsupportedV5Operation(
                "tiering or throughput placement",
            ));
        }
        let (mut manifest, storage, mut scan, locks) = load(roots, read_only)?;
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
        let members = manifest
            .member_ids
            .as_ref()
            .expect("validated manifest")
            .len();
        crate::config::validate_ram_cache(members, manifest.stripe_size, manifest.ram_cache_bytes)?;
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
        let mut meta_lock = None;
        let mut stage = None;
        let writer = if !read_only && scan.repairable() {
            fs::create_dir_all(&target)?;
            dir = resolve_meta_dir(&target, &paths)?;
            meta_lock = Some(index::lock(&dir)?);
            index::guard_owner(&dir)?;
            index::validate_existing(&dir.join(index::DB_NAME), pool, scan.records())?;
            super::stage::Stage::check_existing(&dir, &scan, pool, manifest.stripe_size)?;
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
            if cache_mode == CacheMode::WriteBack {
                stage = Some(super::stage::Stage::open(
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
                view: Arc::new(scan.view.clone()),
                index: connection,
                blocked: false,
                unknown: None,
            })
        } else {
            index::guard_owner(&dir)?;
            index::validate_existing(&dir.join(index::DB_NAME), pool, scan.records())?;
            super::stage::Stage::check_existing(&dir, &scan, pool, manifest.stripe_size)?;
            None
        };
        let initial_report = storage.report(&scan, false)?;
        let view = Arc::new(scan.view);
        let engine = Arc::new(Self {
            manifest,
            storage,
            view: RwLock::new(view),
            initial_report,
            meta_dir: dir,
            cache_mode,
            mutable: Mutex::new(Mutable {
                writer,
                opened: BTreeMap::new(),
                imports: BTreeMap::new(),
                stage,
                ram: BTreeMap::new(),
                background_error: None,
                closed: false,
            }),
            suspect: Mutex::new(BTreeSet::new()),
            checked_groups: Mutex::new(BTreeSet::new()),
            locks: Mutex::new(Some(Arc::new(locks))),
            meta_lock: Mutex::new(meta_lock),
            wakeup: Arc::default(),
            worker: Mutex::new(None),
            grace,
            cooldown,
            io_timeout: options.member_io_timeout_override.unwrap_or_else(|| {
                Duration::from_millis(crate::config::DEFAULT_MEMBER_IO_TIMEOUT_MS)
            }),
        });
        engine.cleanup_imports()?;
        if cache_mode == CacheMode::WriteBack
            && !engine.is_read_only()
            && engine.manifest.max_cache_bytes > 0
        {
            engine.start_worker()?;
            if engine.pending_stripes()? != 0 {
                engine.schedule(grace);
            }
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
        *self.storage.hubs.lock().unwrap() = super::storage::HubWriteLimits {
            member_hubs,
            limits,
        };
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, Mutable> {
        self.mutable
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    pub(super) fn snapshot(&self) -> Arc<View> {
        self.view
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn is_faulted(&self) -> bool {
        self.lock().writer.as_ref().is_some_and(|w| w.blocked)
    }

    pub fn is_read_only(&self) -> bool {
        let state = self.lock();
        state.closed || state.writer.as_ref().is_none_or(|w| w.blocked)
    }

    pub fn report(&self, verify_data: bool) -> Result<VerificationReport> {
        let _state = self.lock();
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
        let state = self.lock();
        if state
            .writer
            .as_ref()
            .is_some_and(|writer| writer.unknown == Some(tx))
        {
            return Err(PoolError::OutcomeUnknown {
                tx_id: tx,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        let scan = scan_v5(&self.manifest, &self.storage.roots, self.storage.mask)?;
        Ok(scan
            .records()
            .iter()
            .find(|record| record.tx_id == tx)
            .map(|record| record.seq))
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        let state = self.lock();
        let view = self.snapshot();
        self.stat_visible(&state, &view, view.lookup(path)?)
    }

    pub fn stat_id(&self, id: u64) -> Result<FileEntry> {
        let state = self.lock();
        let view = self.snapshot();
        if view.hidden(id) {
            return Err(PoolError::NotFound);
        }
        self.stat_visible(&state, &view, id)
    }

    pub fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        let mut state = self.lock();
        let view = self.snapshot();
        let entry = self.stat_visible(&state, &view, view.lookup(path)?)?;
        if entry.kind == NodeKind::File {
            *state.opened.entry(entry.id).or_default() += 1;
        }
        Ok(entry)
    }

    fn stat_visible(&self, state: &Mutable, view: &View, id: u64) -> Result<FileEntry> {
        let mut node = view.node(id)?.clone();
        if let Some(stage) = &state.stage {
            stage.overlay_node(&mut node)?;
        }
        if let Some(buffered) = state.ram.get(&id) {
            for stripe in buffered.values() {
                node.size = node.size.max(stripe.end);
                node.modified_ns = node.modified_ns.max(stripe.modified);
            }
            node.last_write_ns = node.modified_ns;
        }
        Ok(node)
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<FileEntry>> {
        self.list_dir_by_id(self.snapshot().lookup(path)?)
    }

    pub fn list_dir_by_id(&self, id: u64) -> Result<Vec<FileEntry>> {
        let state = self.lock();
        let view = self.snapshot();
        if view.hidden(id) {
            return Err(PoolError::NotFound);
        }
        if view.node(id)?.kind != NodeKind::Directory {
            return Err(PoolError::NotADirectory);
        }
        let mut nodes = view
            .nodes
            .range(2..)
            .filter(|(_, n)| n.parent_id == id && !view.hidden(n.id))
            .map(|(&id, _)| self.stat_visible(&state, &view, id))
            .collect::<Result<Vec<_>>>()?;
        nodes.sort_by_cached_key(|node| name_key(&node.name));
        Ok(nodes)
    }

    pub fn note_file_opened(&self, id: u64) {
        let mut state = self.lock();
        if self.snapshot().nodes.contains_key(&id) {
            *state.opened.entry(id).or_default() += 1;
        }
    }

    pub fn note_file_closed(&self, id: u64) {
        let mut state = self.lock();
        if let Some(count) = state.opened.get_mut(&id) {
            *count -= 1;
            if *count == 0 {
                state.opened.remove(&id);
            }
        }
    }

    fn read_stripe(&self, view: &View, id: u64, idx: u64, writing: bool) -> Result<Vec<u8>> {
        let Some(group_id) = view.mapping(id, idx).and_then(|m| m.group) else {
            return Ok(vec![0; self.storage.stripe]);
        };
        let group = &view.groups[&group_id];
        if self
            .checked_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&group_id)
        {
            if writing
                && self
                    .suspect
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(&group_id)
            {
                return Err(invalid("write touches an unprotected GROUP"));
            }
            let entry = group
                .stripes
                .iter()
                .find(|entry| entry.stripe_idx == idx)
                .expect("validated group mapping");
            if let Ok(plain) = self.storage.read_stripe(id, entry) {
                if self.storage.check_eof(view, group, idx, &plain).is_ok() {
                    return Ok(plain);
                }
            }
        }
        let check = self.storage.check_group(view, group, Some(idx));
        self.checked_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(group_id);
        let mut suspect = self.suspect.lock().unwrap_or_else(|e| e.into_inner());
        if check.unprotected {
            suspect.insert(group_id);
        }
        if writing && suspect.contains(&group_id) {
            return Err(invalid("write touches an unprotected GROUP"));
        }
        check.target.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("committed stripe {id}:{idx} is unreadable"),
            )
            .into()
        })
    }

    pub(super) fn read_committed(
        &self,
        view: &View,
        id: u64,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<usize> {
        self.read_view(view, None, view.node(id)?, offset, buf)
    }

    pub fn read_at(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        if self.cache_mode == CacheMode::WriteThrough {
            let view = self.snapshot();
            if view.hidden(id) {
                return Err(PoolError::NotFound);
            }
            return self.read_committed(&view, id, offset, buf);
        }
        let state = self.lock();
        let view = self.snapshot();
        if view.hidden(id) {
            return Err(PoolError::NotFound);
        }
        let node = self.stat_visible(&state, &view, id)?;
        self.read_view(&view, Some(&state), &node, offset, buf)
    }

    fn read_view(
        &self,
        view: &View,
        state: Option<&Mutable>,
        node: &FileEntry,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<usize> {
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
            let staged = state
                .map(|state| state.local_stripe(node.id, idx))
                .transpose()?
                .flatten();
            let data = match staged {
                Some(data) => data,
                None => self.read_stripe(view, node.id, idx, false)?,
            };
            buf[done..done + count].copy_from_slice(&data[within..within + count]);
            done += count;
        }
        Ok(done)
    }

    pub fn create(
        &self,
        path: &str,
        kind: NodeKind,
        attributes: u32,
        opened: bool,
    ) -> Result<FileEntry> {
        let mut state = self.lock();
        let view = self.snapshot();
        let (parent, name) = target(&view, path)?;
        state.guard_target(parent, &name)?;
        if view.child(parent, &name).is_some() {
            return Err(PoolError::AlreadyExists);
        }
        let node = new_node(&view, parent, name, kind, attributes)?;
        self.commit(
            &mut state,
            node.id,
            vec![Operation::Node(node.clone())],
            Stripes::new(),
            &[],
        )?;
        if opened {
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
        let mut state = self.lock();
        let view = self.snapshot();
        if view.hidden(id) {
            return Err(PoolError::NotFound);
        }
        state.guard_node(&view, id)?;
        state.require_writer()?;
        let size = self.stat_visible(&state, &view, id)?.size;
        let offset = if write_to_eof { size } else { offset };
        let count = if constrained {
            size.saturating_sub(offset).min(data.len() as u64) as usize
        } else {
            data.len()
        };
        self.write_inner(&mut state, id, offset, &data[..count], false)
            .map(|node| (count, node))
    }

    pub(super) fn write_inner(
        &self,
        state: &mut Mutable,
        id: u64,
        offset: u64,
        data: &[u8],
        immediate: bool,
    ) -> Result<FileEntry> {
        let view = self.snapshot();
        let mut result = self.stat_visible(state, &view, id)?;
        if result.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        codec::end(offset, data.len() as u64)?;
        let stripe = self.storage.stripe;
        let batch = (writer::BATCH_BYTES / stripe).max(1) * stripe;
        let mut written = 0;
        while written < data.len() {
            let start = offset + written as u64;
            let within = (start % stripe as u64) as usize;
            let last = (data.len() - written).min(batch - within);
            let view = self.snapshot();
            let mut stripes = Stripes::new();
            let mut copied = 0;
            while copied < last {
                let position = start + copied as u64;
                let idx = position / stripe as u64;
                let within = (position % stripe as u64) as usize;
                let count = (stripe - within).min(last - copied);
                let staged = state.local_stripe(id, idx)?;
                let mut plain = match staged {
                    Some(bytes) => bytes,
                    None => self.read_stripe(&view, id, idx, true)?,
                };
                plain[within..within + count]
                    .copy_from_slice(&data[written + copied..written + copied + count]);
                stripes.insert(idx, plain);
                copied += count;
            }
            let prior = result.size;
            result.size = result.size.max(start + last as u64);
            result.modified_ns = now_ns();
            result.last_write_ns = result.modified_ns;
            if !immediate && state.stage.is_some() && self.manifest.max_cache_bytes > 0 {
                state.require_writer()?;
                let local_limit = self.manifest.max_cache_bytes
                    + self
                        .manifest
                        .ram_cache_bytes
                        .min(u64::MAX - self.manifest.max_cache_bytes);
                let prepared_bytes = (stripes.len() * stripe) as u64;
                if self.local_bytes(state)?.saturating_add(prepared_bytes) > local_limit {
                    self.drain_locked(state, None)?;
                }
                if self.ram_bytes(state).saturating_add(prepared_bytes)
                    > self.manifest.ram_cache_bytes
                {
                    self.spill(state, None)?;
                }
                let slots = state.ram.entry(id).or_default();
                for (idx, data) in stripes {
                    slots.insert(
                        idx,
                        BufferedStripe {
                            data,
                            end: result.size.min((idx + 1) * stripe as u64),
                            modified: result.modified_ns,
                        },
                    );
                }
                self.schedule(self.grace);
            } else {
                let mut ops = vec![Operation::Node(result.clone())];
                let start_idx = start / stripe as u64;
                add_gap(&mut ops, id, prior.div_ceil(stripe as u64), start_idx);
                self.commit(state, id, ops, stripes, &[])?;
            }
            written += last;
        }
        Ok(result)
    }

    pub fn set_file_size(&self, id: u64, size: u64) -> Result<FileEntry> {
        codec::end(0, size)?;
        let mut state = self.lock();
        let view = self.snapshot();
        state.guard_node(&view, id)?;
        self.drain_locked(&mut state, Some(id))?;
        let view = self.snapshot();
        let mut node = view.node(id)?.clone();
        if node.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        if size == node.size {
            return Ok(node);
        }
        let stripe = self.storage.stripe as u64;
        let mut stripes = Stripes::new();
        let mut ops = Vec::new();
        if size < node.size
            && size % stripe != 0
            && view
                .mapping(id, size / stripe)
                .is_some_and(|m| m.group.is_some())
        {
            let mut plain = self.read_stripe(&view, id, size / stripe, true)?;
            plain[(size % stripe) as usize..].fill(0);
            stripes.insert(size / stripe, plain);
        }
        add_gap(
            &mut ops,
            id,
            node.size.div_ceil(stripe),
            size.div_ceil(stripe),
        );
        node.size = size;
        node.modified_ns = now_ns();
        node.last_write_ns = node.modified_ns;
        ops.push(Operation::Node(node.clone()));
        self.commit(&mut state, id, ops, stripes, &[])?;
        Ok(node)
    }

    pub fn zero_range(&self, id: u64, start: u64, end: u64) -> Result<()> {
        let mut state = self.lock();
        let view = self.snapshot();
        state.guard_node(&view, id)?;
        self.drain_locked(&mut state, Some(id))?;
        let view = self.snapshot();
        let mut node = view.node(id)?.clone();
        if node.kind != NodeKind::File {
            return Err(PoolError::IsADirectory);
        }
        let end = end.min(node.size);
        if start >= end {
            return Ok(());
        }
        let stripe = self.storage.stripe as u64;
        let mut stripes = Stripes::new();
        let mut ops = Vec::new();
        let full_start = start.div_ceil(stripe);
        let full_end = end / stripe;
        for idx in BTreeSet::from([start / stripe, (end - 1) / stripe]) {
            if (full_start..full_end).contains(&idx) {
                continue;
            }
            if view.mapping(id, idx).and_then(|m| m.group).is_some() {
                let mut plain = self.read_stripe(&view, id, idx, true)?;
                let position = idx * stripe;
                let from = start.saturating_sub(position) as usize;
                let to = (end - position).min(stripe) as usize;
                plain[from..to].fill(0);
                stripes.insert(idx, plain);
            }
        }
        if full_start < full_end {
            for (&idx, mapping) in view
                .maps
                .get(&id)
                .into_iter()
                .flat_map(|m| m.range(full_start..full_end))
            {
                if mapping.group.is_some() {
                    self.read_stripe(&view, id, idx, true)?;
                }
            }
            add_gap(&mut ops, id, full_start, full_end);
        }
        node.modified_ns = now_ns();
        ops.push(Operation::Node(node));
        self.commit(&mut state, id, ops, stripes, &[])
    }

    pub fn set_file_times_and_attrs(
        &self,
        id: u64,
        attributes: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        let mut state = self.lock();
        let view = self.snapshot();
        state.guard_node(&view, id)?;
        self.drain_locked(&mut state, Some(id))?;
        let mut node = self.snapshot().node(id)?.clone();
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
        self.commit(
            &mut state,
            id,
            vec![Operation::Node(node.clone())],
            Stripes::new(),
            &[],
        )?;
        Ok(node)
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        let state = self.lock();
        let view = self.snapshot();
        let id = view.lookup(path)?;
        state.guard_node(&view, id)?;
        check_delete(&view, id)
    }

    pub(crate) fn clear_offline(&self) -> Result<()> {
        let mut state = self.lock();
        state.require_writer()?;
        self.drain_locked(&mut state, None)?;
        let view = self.snapshot();
        let mut children = std::collections::BTreeMap::<u64, Vec<u64>>::new();
        for (&id, node) in view.nodes.range(2..) {
            if !view.hidden(id) {
                state.guard_node(&view, id)?;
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
        drop(view);
        order[1..].reverse();
        for ids in order[1..].chunks(1024) {
            let ops = ids.iter().copied().map(Operation::Delete).collect();
            self.commit(&mut state, ids[0], ops, Stripes::new(), &[])?;
        }
        Ok(())
    }

    pub fn delete_path(&self, path: &str) -> Result<()> {
        let mut state = self.lock();
        let view = self.snapshot();
        let id = view.lookup(path)?;
        state.guard_node(&view, id)?;
        check_delete(&view, id)?;
        self.drain_locked(&mut state, Some(id))?;
        self.commit(
            &mut state,
            id,
            vec![Operation::Delete(id)],
            Stripes::new(),
            &[],
        )
    }

    pub fn rename(&self, old: &str, new: &str, replace: bool) -> Result<()> {
        let mut state = self.lock();
        let view = self.snapshot();
        let id = view.lookup(old)?;
        state.guard_node(&view, id)?;
        let (parent, name) = target(&view, new)?;
        state.guard_target(parent, &name)?;
        let mut ops = Vec::new();
        if let Some(victim) = view.child(parent, &name).filter(|&v| v != id) {
            state.guard_node(&view, victim)?;
            if !replace {
                return Err(PoolError::AlreadyExists);
            }
            if view.node(victim)?.kind != view.node(id)?.kind {
                return Err(PoolError::InvalidPath);
            }
            if state.opened.contains_key(&victim) {
                return Err(PoolError::Busy);
            }
            check_delete(&view, victim)?;
            self.drain_locked(&mut state, Some(victim))?;
            ops.push(Operation::Delete(victim));
        }
        self.drain_locked(&mut state, Some(id))?;
        let view = self.snapshot();
        let mut node = view.node(id)?.clone();
        node.parent_id = parent;
        node.name = name;
        ops.push(Operation::Node(node));
        self.commit(&mut state, id, ops, Stripes::new(), &[])
    }

    pub fn sync_usb(&self, id: u64) -> Result<()> {
        let mut state = self.lock();
        state.require_writer()?;
        let view = self.snapshot();
        if view.hidden(id) {
            return Err(PoolError::NotFound);
        }
        crate::meta::require_file(view.node(id)?)?;
        self.drain_locked(&mut state, Some(id))
    }

    pub fn drain_all(&self) -> Result<()> {
        self.drain_locked(&mut self.lock(), None)
    }

    pub fn pending_stripes(&self) -> Result<u64> {
        let state = self.lock();
        Ok(self.local_bytes(&state)? / self.storage.stripe as u64)
    }

    pub fn flush_local(&self) -> Result<()> {
        let mut state = self.lock();
        if let Some(tx_id) = state.writer.as_ref().and_then(|w| w.unknown) {
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        self.spill(&mut state, None)
    }

    pub fn flush_file(&self, id: u64) -> Result<()> {
        let mut state = self.lock();
        let view = self.snapshot();
        if view.hidden(id) {
            return Err(PoolError::NotFound);
        }
        crate::meta::require_file(&self.stat_visible(&state, &view, id)?)?;
        if state
            .writer
            .as_ref()
            .is_some_and(|writer| writer.unknown.is_some())
        {
            state.require_writer()?;
        }
        self.spill(&mut state, Some(id))
    }

    pub fn stats(&self) -> crate::PoolStatsSnapshot {
        let view = self.snapshot();
        let logical = view
            .nodes
            .values()
            .filter(|node| node.kind == NodeKind::File && !view.hidden(node.id))
            .fold(0u64, |sum, node| sum.saturating_add(node.size));
        let physical = self.storage.physical_bytes();
        let state = self.lock();
        let ram = self.ram_bytes(&state);
        let pending_stage = state
            .stage
            .as_ref()
            .and_then(|s| s.dirty_bytes().ok())
            .unwrap_or(0);
        let pending = self.local_bytes(&state).unwrap_or(0) / self.storage.stripe as u64;
        let allocated = physical.as_ref().copied().unwrap_or(0);
        crate::PoolStatsSnapshot {
            logical_usb_bytes: logical,
            physical_usb_bytes: allocated,
            allocated_usb_bytes: allocated,
            pending_dirty_stripes: pending,
            pending_stage_bytes: pending_stage,
            ram_dirty_bytes: ram,
            ram_dirty_stripes: ram / self.storage.stripe as u64,
            ram_cache_cap_bytes: self.manifest.ram_cache_bytes,
            pending_drain_bytes: pending.saturating_mul(self.storage.stripe as u64),
            stage_cache_cap_bytes: self.manifest.max_cache_bytes,
            stats_incomplete: physical.is_err(),
            last_stats_error: physical
                .err()
                .map(|err| err.to_string())
                .or_else(|| state.background_error.clone()),
            ..Default::default()
        }
    }

    #[cfg(any(test, debug_assertions))]
    pub fn set_member_free_bytes_for_test(&self, free: &[(u32, u64)]) {
        *self.storage.free_override.lock().unwrap() = free.iter().copied().collect();
    }

    pub fn shutdown(&self, drain: bool) -> Result<u64> {
        self.stop_worker();
        let mut state = self.lock();
        if let Some(tx_id) = state.writer.as_ref().and_then(|writer| writer.unknown) {
            self.spill(&mut state, None)?;
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        if !state.closed {
            if drain {
                self.drain_locked(&mut state, None)?;
            } else {
                self.spill(&mut state, None)?;
            }
        }
        let pending = state.stage.as_ref().map_or(Ok(0), |stage| stage.count())?;
        state.closed = true;
        state.writer.take();
        state.stage.take();
        self.locks.lock().unwrap().take();
        self.meta_lock.lock().unwrap().take();
        Ok(pending)
    }

    pub(super) fn drain_locked(&self, state: &mut Mutable, file: Option<u64>) -> Result<()> {
        if let Some(tx_id) = state.writer.as_ref().and_then(|w| w.unknown) {
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        self.spill(state, file)?;
        while self.drain_one(state, file)? {}
        Ok(())
    }

    fn drain_one(&self, state: &mut Mutable, file: Option<u64>) -> Result<bool> {
        let max = (writer::BATCH_BYTES / self.storage.stripe).max(1);
        if let Some(batch) = state
            .stage
            .as_ref()
            .map(|s| s.freeze(file, max))
            .transpose()?
            .flatten()
        {
            let view = self.snapshot();
            let mut node = view.node(batch.file_id)?.clone();
            let stripe = self.storage.stripe as u64;
            let mut cursor = node.size.div_ceil(stripe);
            let mut ops = Vec::new();
            for &idx in batch.stripes.keys() {
                add_gap(&mut ops, node.id, cursor, idx);
                cursor = cursor.max(idx + 1);
                if view.mapping(node.id, idx).and_then(|m| m.group).is_some() {
                    self.read_stripe(&view, node.id, idx, true)?;
                }
            }
            node.size = node.size.max(batch.size);
            node.modified_ns = node.modified_ns.max(batch.modified);
            node.last_write_ns = node.modified_ns;
            ops.push(Operation::Node(node.clone()));
            self.commit(state, node.id, ops, batch.stripes, &batch.versions)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn ram_bytes(&self, state: &Mutable) -> u64 {
        state
            .ram
            .values()
            .map(|stripes| stripes.len() as u64 * self.storage.stripe as u64)
            .sum()
    }

    fn local_bytes(&self, state: &Mutable) -> Result<u64> {
        let Some(stage) = &state.stage else {
            return Ok(0);
        };
        let mut staged = stage.count()?;
        if staged == 0 {
            return Ok(self.ram_bytes(state));
        }
        for (&file, stripes) in &state.ram {
            for &idx in stripes.keys() {
                staged -= u64::from(stage.contains(file, idx)?);
            }
        }
        Ok(self
            .ram_bytes(state)
            .saturating_add(staged.saturating_mul(self.storage.stripe as u64)))
    }

    fn spill(&self, state: &mut Mutable, file: Option<u64>) -> Result<()> {
        let Some(stage) = &mut state.stage else {
            return Ok(());
        };
        if state.ram.is_empty() || file.is_some_and(|id| !state.ram.contains_key(&id)) {
            return Ok(());
        }
        stage.save(&state.ram, file)?;
        if let Some(id) = file {
            state.ram.remove(&id);
        } else {
            state.ram.clear();
        }
        Ok(())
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
                        if let Some(deadline) = wake.deadline {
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
                    wake.deadline = None;
                    drop(wake);
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    let mut state = pool.lock();
                    if state.require_writer().is_err() {
                        continue;
                    }
                    let result = pool
                        .spill(&mut state, None)
                        .and_then(|()| pool.drain_one(&mut state, None));
                    match result {
                        Ok(more) => {
                            state.background_error = None;
                            if more {
                                pool.schedule(pool.cooldown);
                            }
                        }
                        Err(error) => {
                            state.background_error = Some(error.to_string());
                            if state.require_writer().is_ok() {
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

    pub(super) fn commit(
        &self,
        state: &mut Mutable,
        file: u64,
        ops: Vec<Operation>,
        stripes: Stripes,
        versions: &[(u64, u64)],
    ) -> Result<()> {
        state.require_writer()?;
        let writer = state.writer.as_mut().expect("checked writer");
        let tx = Uuid::new_v4();
        if let Some(stage) = &mut state.stage {
            stage.pending(tx, writer.head.hash, file, versions)?;
        }
        let locks = self
            .locks
            .lock()
            .unwrap()
            .as_ref()
            .cloned()
            .ok_or_else(|| invalid("member locks already released"))?;
        if let Err(error) = writer.commit(
            &self.storage,
            &self.manifest,
            tx,
            ops,
            stripes,
            locks,
            self.io_timeout,
        ) {
            if !matches!(error, PoolError::OutcomeUnknown { .. }) {
                if let Some(stage) = &mut state.stage {
                    if let Err(error) = stage.discard_pending(tx) {
                        writer.blocked = true;
                        return Err(error);
                    }
                }
            }
            return Err(error);
        }
        *self.view.write().unwrap_or_else(|e| e.into_inner()) = Arc::clone(&writer.view);
        if let Some(stage) = &mut state.stage {
            if let Err(source) = self
                .storage
                .publication
                .sqlite(super::publication::Target::Stage, || {
                    stage.complete(tx, writer.head.hash, file, versions)
                })
            {
                writer.blocked = true;
                writer.unknown = Some(tx);
                return Err(PoolError::OutcomeUnknown {
                    tx_id: tx,
                    source: Box::new(source),
                });
            }
        }
        Ok(())
    }
}

impl Drop for V5Pool {
    fn drop(&mut self) {
        self.stop_worker();
    }
}

impl Mutable {
    fn local_stripe(&self, file: u64, idx: u64) -> Result<Option<Vec<u8>>> {
        if let Some(buffered) = self.ram.get(&file).and_then(|stripes| stripes.get(&idx)) {
            return Ok(Some(buffered.data.clone()));
        }
        self.stage
            .as_ref()
            .map_or(Ok(None), |stage| stage.stripe(file, idx))
    }
    pub(super) fn require_writer(&self) -> Result<()> {
        if let Some(tx_id) = self.writer.as_ref().and_then(|w| w.unknown) {
            return Err(PoolError::OutcomeUnknown {
                tx_id,
                source: Box::new(invalid("publisher requires reopening")),
            });
        }
        if self.closed || self.writer.as_ref().is_none_or(|w| w.blocked) {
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

    pub(super) fn guard_node(&self, view: &View, id: u64) -> Result<()> {
        if id == 1 || view.hidden(id) {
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
                ancestor = view.nodes[&ancestor].parent_id;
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

fn check_delete(view: &View, id: u64) -> Result<()> {
    if view.has_children(id) {
        return Err(PoolError::NotEmpty);
    }
    Ok(())
}

fn add_gap(ops: &mut Vec<Operation>, file: u64, first: u64, end: u64) {
    if first < end {
        ops.push(Operation::Zero {
            file_id: file,
            first_stripe: first,
            count: end - first,
        });
    }
}
