use crate::common::{
    durable_fs::{
        absolute_directory_path, check_meta_dir_overlap, collect_member_paths, default_meta_dir,
        prospective_canonical_path, protect_directory,
    },
    flight::member_io_with_context,
    model::usage_file_len,
};
use crate::device_id::{
    evaluate_fault_domains, inspect_member_devices_with_overrides, resolve_member_identity,
    MemberDeviceReport,
};
use crate::v6::{
    meta_db::META_DB_FILE, pool::open_lock, slab_io::SlabMember, stage::STAGE_FILE,
    superblock::MemberRoot, V6OpenOptions, V6Pool, V6PoolConfig, SLAB_STRIPES,
};
use crate::{
    CompressionCodec, DeviceFaultDomainReport, FileEntry, IoFlightSnapshot, MemberDeviceIdentity,
    MemberOp, NodeKind, PoolError, PoolFaultInfo, PoolInfo, PoolInitOptions, PoolIoCounters,
    PoolMetadata, PoolOpenAccess, PoolOpenOptions, PoolStatsSnapshot, RaidMode, RebuildOptions,
    RebuildReport, Result, ScrubOptions, ScrubReport, ShutdownOptions, ShutdownReport,
    SpaceReservationGuard, SuperblockV6, VolumeSpace, CLUSTER_SIZE, DEFAULT_STRIPE_SIZE,
    FORMAT_VERSION_V6,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

type MemberBlocks = BTreeMap<u32, (SlabMember, SuperblockV6)>;

#[derive(Clone, Default)]
struct Hubs {
    groups: BTreeMap<u32, String>,
    limits: BTreeMap<String, usize>,
}

impl Hubs {
    fn ids(&self) -> BTreeMap<&String, u32> {
        self.groups
            .values()
            .chain(self.limits.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .zip(1u32..)
            .collect()
    }
}

/// An open pool. Call [Self::shutdown] to drain writes before closing it.
pub struct PoolEngine {
    pool: Arc<V6Pool>,
    metadata: PoolMetadata,
    stats_cache: Mutex<Option<(Instant, PoolStatsSnapshot)>>,
    file_read_bytes: AtomicU64,
    file_written_bytes: AtomicU64,
    hubs: Mutex<Hubs>,
    device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
}

fn slab_member(member_id: u32, root: PathBuf) -> SlabMember {
    SlabMember {
        location: MemberRoot {
            member_id,
            label: root.display().to_string(),
            root,
        },
        hub_id: None,
    }
}

fn read_members(roots: &[PathBuf]) -> Result<MemberBlocks> {
    let mut members = MemberBlocks::new();
    for root in roots {
        let (block, path) = match SuperblockV6::read_member_location(root) {
            Ok(member) => member,
            Err(error)
                if error.io_error().is_some_and(|e| {
                    e.kind() == std::io::ErrorKind::NotFound
                        || crate::error::is_device_disconnect(e)
                }) =>
            {
                continue
            }
            Err(error) => return Err(error),
        };
        let id = block.member_id;
        let minimum = if block.raid_mode == RaidMode::Raid5 {
            2
        } else {
            1
        };
        if !(minimum..=256).contains(&block.member_count) || id >= block.member_count {
            return Err(PoolError::CorruptData {
                member_id: Some(id),
                detail: "invalid superblock member ID or count".into(),
            });
        }
        if members
            .values()
            .next()
            .is_some_and(|(_, first)| !block.same_membership(first))
        {
            return Err(PoolError::CorruptData {
                member_id: Some(id),
                detail: format!("{} belongs to a different membership", path.display()),
            });
        }
        if let Some((previous, _)) = members.get(&id) {
            return Err(PoolError::DuplicateMember {
                member_id: id,
                paths: vec![previous.location.root.clone(), path],
            });
        }
        members.insert(id, (slab_member(id, path), block));
    }
    if members.is_empty() {
        return Err(PoolError::NotFound);
    }
    Ok(members)
}

fn missing_members(members: &MemberBlocks) -> Vec<u32> {
    members
        .values()
        .next()
        .unwrap()
        .1
        .member_ids()
        .into_iter()
        .filter(|id| !members.contains_key(id))
        .collect()
}

fn metadata(
    block: &SuperblockV6,
    meta_dir: PathBuf,
    opts: &PoolOpenOptions,
) -> Result<PoolMetadata> {
    let config: V6PoolConfig = serde_json::from_str(&block.config_json)?;
    let json: serde_json::Value = serde_json::from_str(&block.config_json)?;
    Ok(PoolMetadata {
        format_version: FORMAT_VERSION_V6,
        pool_id: block.pool_id_string(),
        pool_name: block.pool_name.clone(),
        raid_mode: block.raid_mode,
        cluster_size: CLUSTER_SIZE,
        stripe_size: DEFAULT_STRIPE_SIZE,
        slab_stripes: SLAB_STRIPES,
        member_id: block.member_id,
        member_ids: block.member_ids(),
        pool_gen: block.pool_gen,
        member_gen: block.member_gen,
        meta_dir,
        cache_mode: opts
            .cache_mode_override
            .unwrap_or(serde_json::from_value(json["cache_mode"].clone()).unwrap_or_default()),
        ram_cache_bytes: opts.ram_cache_bytes_override.unwrap_or(
            json["ram_cache_bytes"]
                .as_u64()
                .unwrap_or(crate::DEFAULT_RAM_CACHE_BYTES),
        ),
        max_cache_bytes: opts
            .max_cache_bytes_override
            .unwrap_or(config.max_cache_bytes),
        reserve_percent: json["reserve_percent"].as_u64().unwrap_or(0).min(50) as u8,
        compression: CompressionCodec::None,
        member_quota_bytes: config.member_quota_bytes,
    })
}

impl PoolEngine {
    pub fn init(member_roots: &[PathBuf], opts: PoolInitOptions) -> Result<PoolMetadata> {
        let minimum = if opts.raid_mode == RaidMode::Raid5 {
            2
        } else {
            1
        };
        if !(minimum..=256).contains(&member_roots.len())
            || opts.stripe_size != DEFAULT_STRIPE_SIZE
            || opts.pool_name.trim().is_empty()
            || opts.pool_name.len() > 64
            || opts.reserve_percent > 50
        {
            return Err(PoolError::InvalidConfig(
                "invalid member count, stripe size, pool name or reserve percentage".into(),
            ));
        }
        let id = opts.pool_id_override.unwrap_or_else(uuid::Uuid::new_v4);
        let meta = opts
            .meta_dir
            .unwrap_or_else(|| default_meta_dir(&id.to_string()));
        let meta = prospective_canonical_path(&absolute_directory_path(&meta)?)?;
        let roots = collect_member_paths(member_roots, |id, path| {
            prospective_member_path(id as u32, path)
        })?;
        check_meta_dir_overlap(&meta, &roots)?;
        let topology =
            inspect_member_devices_with_overrides(&roots, &opts.device_identity_overrides, minimum);
        if opts.raid_mode == RaidMode::Raid5
            && !opts.allow_shared_device_for_test
            && !topology.protection_fault_domain_satisfied
        {
            return Err(PoolError::InvalidConfig(
                "RAID5 requires independent member devices".into(),
            ));
        }
        for (id, path) in roots.iter().enumerate() {
            match SuperblockV6::read_member_root(path) {
                Err(PoolError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
                Ok(_) => return Err(PoolError::AlreadyExists),
                Err(PoolError::Io(error)) => {
                    return Err(member_io_with_context(id as u32, MemberOp::Probe, error))
                }
                Err(error) => return Err(error),
            }
        }
        for (id, path) in roots.iter().enumerate() {
            fs::create_dir_all(path)
                .map_err(|e| member_io_with_context(id as u32, MemberOp::Directory, e))?;
        }
        fs::create_dir_all(&meta)?;
        protect_directory(&meta);
        let pool = V6Pool::init_registered(
            roots
                .iter()
                .enumerate()
                .map(|(id, root)| slab_member(id as u32, root.clone()))
                .collect(),
            &meta,
            V6PoolConfig {
                pool_name: opts.pool_name,
                raid_mode: opts.raid_mode,
                member_quota_bytes: opts.member_quota_bytes,
                member_quotas_bytes: opts.member_quotas_bytes,
                max_cache_bytes: opts.max_cache_bytes,
            },
            *id.as_bytes(),
            opts.cache_mode,
            opts.ram_cache_bytes,
            opts.reserve_percent,
        )?;
        pool.shutdown(false)?;
        metadata(
            &SuperblockV6::read_member_root(&roots[0])?,
            meta,
            &PoolOpenOptions::default(),
        )
    }

    pub fn open(roots: &[PathBuf]) -> Result<Self> {
        Self::open_with_options(roots, PoolOpenOptions::default())
    }

    pub fn open_with_options(
        roots: &[PathBuf],
        options: impl Into<PoolOpenAccess>,
    ) -> Result<Self> {
        Self::open_members(read_members(roots)?, options.into(), false)
    }

    pub fn open_degraded(roots: &[PathBuf], options: impl Into<PoolOpenAccess>) -> Result<Self> {
        Self::open_members(read_members(roots)?, options.into(), true)
    }

    fn open_members(members: MemberBlocks, access: PoolOpenAccess, degraded: bool) -> Result<Self> {
        let latest = &members.values().max_by_key(|(_, b)| b.pool_gen).unwrap().1;
        let missing = missing_members(&members);
        let allowed = usize::from(degraded && latest.raid_mode == RaidMode::Raid5);
        if missing.len() > allowed {
            return Err(PoolError::MissingMembers {
                member_ids: missing,
            });
        }
        let member = &members.values().next().unwrap().1;
        let opts = access.options;
        if opts
            .reserve_percent_override
            .is_some_and(|percent| percent > 50)
        {
            return Err(PoolError::InvalidConfig(
                "reserve percent must be 0 through 50".into(),
            ));
        }
        let meta = opts
            .meta_dir_override
            .clone()
            .or_else(|| latest.meta_dir())
            .unwrap_or_else(|| default_meta_dir(&latest.pool_id_string()));
        let meta = absolute_directory_path(&meta)?;
        let mut metadata = metadata(member, meta.clone(), &opts)?;
        let pool = Arc::new(V6Pool::open_with_device_identities(
            members.into_values().map(|(member, _)| member).collect(),
            &meta,
            V6OpenOptions {
                read_only: access.read_only,
                auto_backup_snapshot: opts.auto_backup_snapshot,
            },
            opts.device_identity_overrides.clone(),
        )?);
        pool.override_cache(
            opts.cache_mode_override,
            opts.ram_cache_bytes_override,
            opts.max_cache_bytes_override,
        )?;
        if let Some(percent) = opts.reserve_percent_override {
            pool.set_reserve_percent(percent, false)?;
        }
        metadata.reserve_percent = pool.reserve_percent();
        (metadata.pool_gen, metadata.member_gen) = pool.member_generations(metadata.member_id)?;
        Ok(Self {
            pool,
            metadata,
            stats_cache: Mutex::default(),
            file_read_bytes: AtomicU64::default(),
            file_written_bytes: AtomicU64::default(),
            hubs: Mutex::default(),
            device_identity_overrides: opts.device_identity_overrides,
        })
    }

    pub fn format_contents(
        roots: &[PathBuf],
        expected_id: &str,
        options: PoolOpenOptions,
    ) -> Result<()> {
        let members = read_members(roots)?;
        if members.values().next().unwrap().1.pool_id_string() != expected_id {
            return Err(PoolError::MemberMismatch(
                "format requires the selected pool".into(),
            ));
        }
        let engine = Self::open_members(members, options.into(), false)?;
        let result = engine.pool.format_contents();
        engine.invalidate_snapshots();
        result.and(engine.shutdown())
    }

    pub fn inspect(roots: &[PathBuf]) -> Result<PoolInfo> {
        Self::inspect_with_meta(roots, None)
    }

    pub fn inspect_with_meta(roots: &[PathBuf], meta_dir: Option<&Path>) -> Result<PoolInfo> {
        let access = PoolOpenOptions {
            meta_dir_override: meta_dir.map(Path::to_path_buf),
            ..Default::default()
        }
        .with_read_only(true);
        let engine = Self::open_degraded(roots, access)?;
        let volume = engine.volume_space()?;
        let stats = engine.pool.stats()?;
        let metadata = engine.metadata().clone();
        let meta_dir = metadata.meta_dir.clone();
        let info = PoolInfo {
            metadata,
            members: volume.members,
            device_topology: engine.device_topology_report(),
            effective_total_bytes: volume.effective_total_bytes,
            effective_free_bytes: volume.effective_free_bytes,
            small_writable_bytes: volume.small_writable_bytes,
            large_writable_bytes: volume.large_writable_bytes,
            physical_usable_total_bytes: volume.physical_usable_total_bytes,
            physical_usable_free_bytes: volume.physical_usable_free_bytes,
            ssd_meta_bytes: db_file_bytes(&meta_dir, META_DB_FILE)?,
            ssd_stage_bytes: db_file_bytes(&meta_dir, STAGE_FILE)?,
            logical_usb_bytes: stats.logical_usb_bytes,
            physical_usb_bytes: stats.physical_usb_bytes,
            dirty_write_intent_rows: stats.dirty_write_intent_rows,
            reserved_usb_bytes: volume.reserved_total_bytes,
            meta_dir,
        };
        engine.shutdown()?;
        Ok(info)
    }

    pub fn inspect_member_devices(roots: &[PathBuf]) -> DeviceFaultDomainReport {
        crate::device_id::inspect_member_devices(roots)
    }

    pub fn device_topology_report(&self) -> DeviceFaultDomainReport {
        let members = self
            .member_roots_with_ids()
            .into_iter()
            .map(|(id, root)| MemberDeviceReport {
                member_idx: id as usize,
                identity: self.member_device_identity(&root),
                root,
            })
            .collect();
        evaluate_fault_domains(
            members,
            if self.metadata.raid_mode == RaidMode::Raid5 {
                self.metadata.member_ids.len()
            } else {
                1
            },
        )
    }

    /// Resolve the current backing device using this open session's fixture identities.
    pub fn member_device_identity(&self, root: &Path) -> MemberDeviceIdentity {
        resolve_member_identity(root, &self.device_identity_overrides)
    }

    /// The member and generation identify the pool as of the open.
    pub fn metadata(&self) -> &PoolMetadata {
        &self.metadata
    }

    /// Return the pool metadata with the current reserve percentage and generations.
    pub fn live_metadata(&self) -> Result<PoolMetadata> {
        let mut metadata = self.metadata.clone();
        metadata.reserve_percent = self.pool.reserve_percent();
        (metadata.pool_gen, metadata.member_gen) =
            self.pool.member_generations(metadata.member_id)?;
        Ok(metadata)
    }

    pub fn reserve_percent(&self) -> u8 {
        self.pool.reserve_percent()
    }

    pub fn set_reserve_percent(&self, percent: u8) -> Result<()> {
        let result = self.pool.set_reserve_percent(percent, true);
        self.invalidate_snapshots();
        result
    }

    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.metadata.member_ids.iter().copied()
    }

    pub fn member_roots_with_ids(&self) -> Vec<(u32, PathBuf)> {
        self.pool.member_roots_with_ids()
    }
    pub fn is_read_only(&self) -> bool {
        self.pool.is_read_only()
    }
    pub fn is_degraded(&self) -> bool {
        !self.missing_members().is_empty()
    }
    pub fn member_statuses(&self) -> Vec<crate::MemberStatus> {
        self.pool.member_statuses()
    }
    pub fn missing_members(&self) -> Vec<u32> {
        self.pool.missing_members()
    }
    pub fn is_faulted(&self) -> bool {
        self.pool.is_faulted()
    }
    pub fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        self.pool.io_flight_snapshot()
    }
    pub fn set_io_flight_member_labels(&self, labels: BTreeMap<u32, String>) {
        self.pool.set_io_flight_member_labels(labels);
    }
    pub fn last_fault(&self) -> Option<PoolFaultInfo> {
        self.pool.last_fault()
    }

    fn invalidate_snapshots(&self) {
        *self.stats_cache.lock().unwrap() = None;
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        self.pool.volume_space()
    }

    pub fn volume_space_snapshot(&self, refresh: Duration) -> Result<VolumeSpace> {
        self.pool.volume_space_snapshot(refresh)
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.pool.stats().unwrap_or_else(incomplete_stats)
    }

    /// Sample throughput counters without waiting for metadata or member I/O.
    pub fn io_counters(&self) -> PoolIoCounters {
        let (usb_read_bytes, usb_written_bytes) = self.pool.member_io_bytes();
        PoolIoCounters {
            file_read_bytes: self.file_read_bytes.load(Ordering::Relaxed),
            file_written_bytes: self.file_written_bytes.load(Ordering::Relaxed),
            usb_read_bytes,
            usb_written_bytes,
        }
    }

    pub fn read_at(&self, file_id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let read = self.pool.read_at(file_id, offset, buf)?;
        self.file_read_bytes
            .fetch_add(read as u64, Ordering::Relaxed);
        Ok(read)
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
        let (written, entry) =
            self.pool
                .write_at_info(file_id, offset, data, write_to_eof, constrained_io)?;
        self.file_written_bytes
            .fetch_add(written as u64, Ordering::Relaxed);
        Ok((written, entry))
    }

    pub fn stats_snapshot(&self, refresh: Duration) -> PoolStatsSnapshot {
        let mut cache = self.stats_cache.lock().unwrap();
        if refresh > Duration::ZERO {
            if let Some((_, stats)) = cache.as_ref().filter(|(at, _)| at.elapsed() <= refresh) {
                return stats.clone();
            }
        }
        match self.pool.stats_nonblocking() {
            Ok(stats) => {
                *cache = Some((Instant::now(), stats.clone()));
                stats
            }
            Err(error) => incomplete_stats(error),
        }
    }

    pub fn compact_slabs(&self, threshold_percent: u8) -> Result<u64> {
        let result = self.pool.compact_slabs(threshold_percent);
        self.invalidate_snapshots();
        result
    }

    pub fn try_reserve_space(
        &self,
        file: Option<u64>,
        additional: u64,
    ) -> Result<SpaceReservationGuard> {
        let guard = self.pool.reserve_write_space(file, None, additional)?;
        Ok(guard)
    }

    pub fn replace_space_reservation(
        &self,
        previous: &mut SpaceReservationGuard,
        additional: u64,
    ) -> Result<()> {
        *previous = self
            .pool
            .reserve_write_space(None, Some(previous), additional)?;
        Ok(())
    }

    pub fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        self.pool.stat_security_path(path)
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<FileEntry>> {
        self.list_dir_by_id(self.stat_path(path)?.id)
    }

    pub fn list_dir_shared_by_id(&self, id: u64) -> Result<Arc<[FileEntry]>> {
        self.list_dir_by_id(id).map(Arc::from)
    }

    pub fn sync_usb(&self, file: u64) -> Result<()> {
        self.flush_file(file)
    }
    pub fn drain_cache(&self) -> Result<()> {
        self.drain_all()
    }

    pub fn set_member_hub_groups(&self, groups: BTreeMap<u32, String>) -> Result<()> {
        self.update_hubs(|hubs| hubs.groups = groups)
    }

    pub fn set_hub_write_limits(&self, limits: BTreeMap<String, usize>) -> Result<()> {
        self.update_hubs(|hubs| hubs.limits = limits)
    }

    fn update_hubs(&self, set: impl FnOnce(&mut Hubs)) -> Result<()> {
        let mut hubs = self.hubs.lock().unwrap();
        let mut next = hubs.clone();
        set(&mut next);
        let ids = next.ids();
        self.pool.set_hub_write_limits(
            next.groups
                .iter()
                .map(|(&member, name)| (member, ids[name]))
                .collect(),
            next.limits
                .iter()
                .map(|(name, &limit)| (ids[name], limit))
                .collect(),
        )?;
        *hubs = next;
        Ok(())
    }

    pub fn resync_members(&self, roots: &[PathBuf]) -> Result<u64> {
        self.resync_members_report(roots)?.completed_count()
    }

    pub fn resync_members_report(&self, roots: &[PathBuf]) -> Result<crate::ResyncReport> {
        let members = read_members(roots)?;
        if members
            .values()
            .any(|(_, block)| block.pool_id_string() != self.metadata.pool_id)
        {
            return Err(PoolError::MemberMismatch(
                "resync requires members of the open pool".into(),
            ));
        }
        let hubs = self.hubs.lock().unwrap();
        let ids = hubs.ids();
        let result = self.pool.resync_members_report(
            members
                .into_values()
                .map(|(mut member, _)| {
                    member.hub_id = hubs
                        .groups
                        .get(&member.location.member_id)
                        .map(|name| ids[name]);
                    member
                })
                .collect(),
        );
        self.invalidate_snapshots();
        result
    }

    pub fn rebuild_replaced_member(&self, member_id: u32, new_root: &Path) -> Result<u64> {
        self.rebuild_replaced_member_report(member_id, new_root)?
            .completed_count()
    }

    pub fn rebuild_replaced_member_report(
        &self,
        member_id: u32,
        new_root: &Path,
    ) -> Result<crate::ResyncReport> {
        if !self.metadata.member_ids.contains(&member_id) {
            return Err(PoolError::NotFound);
        }
        if self.is_read_only() {
            return Err(PoolError::NotWritable);
        }
        let path = prospective_member_path(member_id, new_root)?;
        // Serialize the check and publication against resync and other replacements.
        let hubs = self.hubs.lock().unwrap();
        let roots = self
            .member_roots_with_ids()
            .into_iter()
            .filter_map(|(id, root)| (id != member_id || root != path).then_some(root))
            .chain(std::iter::once(path.clone()))
            .collect::<Vec<_>>();
        collect_member_paths(&roots, |_, p| Ok(p.to_owned()))?;
        check_meta_dir_overlap(&self.metadata.meta_dir, &roots)?;
        if self.metadata.raid_mode == RaidMode::Raid5 {
            let replacement = self.member_device_identity(&path);
            if !replacement.is_verified()
                || roots[..roots.len() - 1]
                    .iter()
                    .any(|peer| !replacement.is_independent_of(&self.member_device_identity(peer)))
            {
                return Err(PoolError::InvalidConfig(
                    "replacement requires a verified device independent of every surviving member"
                        .into(),
                ));
            }
        }
        fs::create_dir_all(&path)
            .map_err(|e| member_io_with_context(member_id, MemberOp::Directory, e))?;
        let mut member = slab_member(member_id, path);
        member.hub_id = hubs.groups.get(&member_id).map(|name| hubs.ids()[name]);
        let result = self.pool.rebuild_replaced_member_report(member);
        self.invalidate_snapshots();
        result
    }

    pub fn scrub(&self) -> Result<ScrubReport> {
        self.scrub_with_repair(true)
    }

    pub fn scrub_with_repair(&self, repair: bool) -> Result<ScrubReport> {
        self.scrub_cancellable(ScrubOptions { repair }, &AtomicBool::new(false))
    }

    pub fn scrub_cancellable(
        &self,
        options: ScrubOptions,
        cancel: &AtomicBool,
    ) -> Result<ScrubReport> {
        let report = self.pool.scrub(options.repair, cancel)?;
        Ok(ScrubReport {
            stripes_checked: report.rows_checked,
            stripes_corrupt: report.damaged_rows,
            stripes_repaired: report.repaired_rows,
            parity_checked: report.parity_checked,
            parity_corrupt: report.parity_corrupt,
            parity_repaired: report.parity_repaired,
            parity_degraded: report.parity_degraded,
            mirror_checked: report.mirror_checked,
            mirror_corrupt: report.mirror_corrupt,
            mirror_repaired: report.mirror_repaired,
            mirror_degraded: report.mirror_degraded,
            mirror_unrecoverable: report.mirror_unrecoverable,
            cancelled: report.cancelled,
            errors: report.faults,
        })
    }

    pub fn shutdown(&self) -> Result<()> {
        self.shutdown_with_options(ShutdownOptions::default())
            .map(|_| ())
    }
    pub fn shutdown_with_mode(&self, drain: bool) -> Result<()> {
        self.shutdown_with_options(ShutdownOptions {
            drain,
            backup_snapshot: false,
        })
        .map(|_| ())
    }
    pub fn shutdown_with_options(&self, options: ShutdownOptions) -> Result<ShutdownReport> {
        self.pool
            .shutdown_report(options.drain, options.backup_snapshot)
    }
}

macro_rules! delegate {
    ($(fn $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
        impl PoolEngine {
            $(pub fn $name(&self, $($arg: $ty),*) -> $ret {
                self.pool.$name($($arg),*)
            })*
        }
    };
}

delegate! {
    fn stat_path(path: &str) -> Result<FileEntry>;
    fn stat_path_opened(path: &str) -> Result<FileEntry>;
    fn stat_child(parent_id: u64, name: &str) -> Result<FileEntry>;
    fn stat_id(file_id: u64) -> Result<FileEntry>;
    fn list_dir_by_id(dir_id: u64) -> Result<Vec<FileEntry>>;
    fn create_file(path: &str, attrs: u32) -> Result<FileEntry>;
    fn create_file_opened(path: &str, attrs: u32) -> Result<FileEntry>;
    fn create_dir(path: &str, attrs: u32) -> Result<FileEntry>;
    fn zero_range(file_id: u64, start: u64, end: u64) -> Result<()>;
    fn set_file_size(file_id: u64, size: u64) -> Result<FileEntry>;
    fn set_file_times_and_attrs(file_id: u64, attrs: Option<u32>, created: Option<i64>, modified: Option<i64>, accessed: Option<i64>) -> Result<FileEntry>;
    fn can_delete_path(path: &str) -> Result<()>;
    fn delete_path(path: &str) -> Result<()>;
    fn rename(old: &str, new: &str, replace: bool) -> Result<()>;
    fn note_file_opened(file_id: u64) -> ();
    fn note_file_closed(file_id: u64) -> ();
    fn flush_file(file_id: u64) -> Result<()>;
    fn flush_all() -> Result<()>;
    fn drain_all() -> Result<()>;
    fn set_auto_backup_snapshot(enabled: bool) -> Result<()>;
    fn backup_metadata_snapshot() -> Result<()>;
}

fn incomplete_stats(error: PoolError) -> PoolStatsSnapshot {
    PoolStatsSnapshot {
        stats_incomplete: true,
        last_stats_error: Some(error.to_string()),
        ..Default::default()
    }
}

fn prospective_member_path(id: u32, path: &Path) -> Result<PathBuf> {
    let path = absolute_directory_path(path)
        .map_err(|e| member_io_with_context(id, MemberOp::Probe, e))?;
    prospective_canonical_path(&path).map_err(|e| match e {
        PoolError::Io(source) => member_io_with_context(id, MemberOp::Probe, source),
        error => error,
    })
}

fn db_file_bytes(dir: &Path, name: &str) -> Result<u64> {
    ["", "-wal", "-shm", "-journal"]
        .into_iter()
        .try_fold(0u64, |size, suffix| {
            Ok(size.saturating_add(usage_file_len(&dir.join(format!("{name}{suffix}")))?))
        })
}

pub fn rebuild_meta_from_members(
    roots: &[PathBuf],
    meta_dir: &Path,
    force: bool,
) -> Result<RebuildReport> {
    rebuild_meta_with_options(
        roots,
        meta_dir,
        RebuildOptions {
            force,
            dry_run: false,
        },
    )
}

pub fn rebuild_meta_with_options(
    roots: &[PathBuf],
    meta_dir: &Path,
    options: RebuildOptions,
) -> Result<RebuildReport> {
    let members = read_members(roots)?;
    let meta_dir = absolute_directory_path(meta_dir)?;
    let roots: Vec<_> = members
        .values()
        .map(|(m, _)| m.location.root.clone())
        .collect();
    check_meta_dir_overlap(&meta_dir, &roots)?;
    let _lock = if options.dry_run {
        None
    } else {
        Some(open_lock(&meta_dir)?)
    };
    let missing_members = missing_members(&members);
    let (roots, blocks): (BTreeMap<_, _>, BTreeMap<_, _>) = members
        .into_iter()
        .map(|(id, (member, block))| ((id, member), (id, block)))
        .unzip();
    crate::v6::pool::restore_snapshot(&meta_dir, &roots, &blocks, &missing_members, &options)
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn pool_id_override_initializes_empty_v6_pool() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        let id = uuid::Uuid::new_v4();
        let meta = PoolEngine::init(
            &roots,
            PoolInitOptions {
                pool_id_override: Some(id),
                meta_dir: Some(temp.path().join("meta")),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(meta.pool_id, id.to_string());
        assert_eq!(
            SuperblockV6::read_member_root(&roots[0]).unwrap().pool_id,
            *id.as_bytes()
        );
        let pool = PoolEngine::open(&roots).unwrap();
        assert!(pool.list_dir("/").unwrap().is_empty());
        pool.shutdown().unwrap();
    }

    #[test]
    fn inspect_reports_local_stage_after_fast_shutdown_until_drain() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        let meta_dir = temp.path().join("meta");
        let initialized = PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta_dir.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let file = pool.create_file("staged", 0).unwrap();
        pool.write_at(file.id, 0, b"staged content").unwrap();
        let report = pool
            .shutdown_with_options(ShutdownOptions {
                drain: false,
                backup_snapshot: false,
            })
            .unwrap();
        assert!(report.local_synced);
        assert!(!report.snapshot_backed_up);
        assert!(report.pending_stage_bytes > 0);

        let info = PoolEngine::inspect(&roots).unwrap();
        assert_eq!(info.metadata.pool_id, initialized.pool_id);
        assert!(info.ssd_stage_bytes > 0);
        let block = SuperblockV6::read_member_root(&roots[0]).unwrap();
        assert_eq!(block.pool_gen, info.metadata.pool_gen);

        let pool = PoolEngine::open(&roots).unwrap();
        assert!(pool.stats().staged_bytes > 0);
        let report = pool
            .shutdown_with_options(ShutdownOptions {
                drain: true,
                backup_snapshot: true,
            })
            .unwrap();
        assert!(report.snapshot_backed_up);
        assert_eq!(report.pending_stage_bytes, 0);
    }

    #[test]
    fn reserve_percent_is_live_persistent_and_overridable() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();

        let pool = PoolEngine::open(&roots).unwrap();
        assert_eq!(pool.volume_space().unwrap().reserved_total_bytes, 0);
        assert!(matches!(
            pool.set_reserve_percent(51),
            Err(PoolError::InvalidConfig(_))
        ));
        pool.set_reserve_percent(20).unwrap();
        assert_eq!(pool.reserve_percent(), 20);
        let space = pool.volume_space().unwrap();
        assert!(space.reserved_total_bytes > 0);
        assert_eq!(
            space.reserved_total_bytes,
            crate::common::durable_fs::reserved(space.members[0].total_bytes, 20)
        );
        pool.shutdown_with_options(ShutdownOptions {
            backup_snapshot: true,
            ..Default::default()
        })
        .unwrap();

        let options = |percent| PoolOpenOptions {
            reserve_percent_override: Some(percent),
            ..Default::default()
        };
        assert!(matches!(
            PoolEngine::open_with_options(&roots, options(51)),
            Err(PoolError::InvalidConfig(_))
        ));
        let pool = PoolEngine::open_with_options(&roots, options(0).with_read_only(true)).unwrap();
        assert_eq!(pool.reserve_percent(), 0);
        assert_eq!(pool.metadata().reserve_percent, 0);
        assert_eq!(pool.volume_space().unwrap().reserved_total_bytes, 0);
        assert!(matches!(
            pool.set_reserve_percent(20),
            Err(PoolError::NotWritable)
        ));
        pool.shutdown().unwrap();

        let pool = PoolEngine::open(&roots).unwrap();
        assert_eq!(pool.reserve_percent(), 20);
        assert_eq!(pool.metadata().reserve_percent, 20);
        assert_eq!(
            pool.volume_space().unwrap().reserved_total_bytes,
            space.reserved_total_bytes
        );
        pool.shutdown().unwrap();

        let target = temp.path().join("recovered");
        rebuild_meta_from_members(&roots, &target, false).unwrap();
        let recovered = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                meta_dir_override: Some(target),
                ..Default::default()
            }
            .with_read_only(true),
        )
        .unwrap();
        assert_eq!(recovered.reserve_percent(), 20);
        recovered.shutdown().unwrap();
    }

    #[test]
    fn live_metadata_matches_read_only_reopen_after_reserve_change_and_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let mut roots = [0, 1, 2].map(|i| temp.path().join(format!("member-{i}")));
        let replacement = temp.path().join("replacement");
        let identities: BTreeMap<_, _> = roots
            .iter()
            .chain(std::iter::once(&replacement))
            .enumerate()
            .map(|(i, root)| {
                (
                    root.clone(),
                    MemberDeviceIdentity {
                        volume_id: Some(format!("vol-{i}")),
                        physical_disk_id: Some(i as u32),
                        transport: crate::device_id::StorageTransport::Usb {
                            device_id: format!("usb-{i}"),
                            hub_id: "hub-shared".into(),
                        },
                    },
                )
            })
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: RaidMode::Raid5,
                meta_dir: Some(temp.path().join("meta")),
                reserve_percent: 0,
                device_identity_overrides: identities.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        let options = PoolOpenOptions {
            device_identity_overrides: identities,
            ..Default::default()
        };
        let pool = PoolEngine::open_degraded(&roots[..2], options.clone()).unwrap();
        let opened = pool.metadata();
        pool.set_reserve_percent(20).unwrap();
        assert_eq!(pool.live_metadata().unwrap().reserve_percent, 20);
        pool.rebuild_replaced_member(2, &replacement).unwrap();
        let updated = pool.live_metadata().unwrap();
        assert!(updated.pool_gen > opened.pool_gen);
        assert!(updated.member_gen > opened.member_gen);
        assert_eq!(opened.reserve_percent, 0);
        pool.shutdown_with_mode(false).unwrap();

        roots[2] = replacement;
        let reopened = PoolEngine::open_with_options(&roots, options.with_read_only(true)).unwrap();
        assert_eq!(&updated, reopened.metadata());
        assert_eq!(updated, reopened.live_metadata().unwrap());
        reopened.shutdown().unwrap();
    }

    #[test]
    fn default_shutdown_leaves_usb_snapshot_unchanged() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                ..Default::default()
            },
        )
        .unwrap();

        let open_options = PoolOpenOptions::default();
        let shutdown_options = ShutdownOptions::default();
        assert!(!open_options.auto_backup_snapshot);
        assert!(!shutdown_options.backup_snapshot);
        let snapshot_path = roots[0].join(crate::v6::META_SNAPSHOT_FILE);
        let snapshot = std::fs::read(&snapshot_path).unwrap();
        let block = SuperblockV6::read_member_root(&roots[0]).unwrap();

        let pool = PoolEngine::open_with_options(&roots, open_options).unwrap();
        let file = pool.create_file("changed", 0).unwrap();
        pool.write_at(file.id, 0, b"staged content").unwrap();
        let report = pool.shutdown_with_options(shutdown_options).unwrap();
        assert!(!report.snapshot_backed_up);
        assert_eq!(report.pending_stage_bytes, 0);

        let pool = PoolEngine::open(&roots).unwrap();
        pool.create_file("another change", 0).unwrap();
        pool.shutdown().unwrap();
        let current = SuperblockV6::read_member_root(&roots[0]).unwrap();
        assert_eq!(current.meta_snapshot_gen, block.meta_snapshot_gen);
        assert_eq!(std::fs::read(snapshot_path).unwrap(), snapshot);
    }

    #[test]
    fn rebuilds_metadata_from_the_latest_valid_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let volume = temp.path().join("volume");
        let roots = [volume.join(".usbpool")];
        let original = temp.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(original),
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(std::slice::from_ref(&volume)).unwrap();
        let file = pool.create_file("portable", 0).unwrap();
        pool.write_at(file.id, 0, b"portable").unwrap();
        pool.shutdown_with_options(ShutdownOptions {
            drain: true,
            backup_snapshot: true,
        })
        .unwrap();

        let target = temp.path().join("recovered");
        let preview = rebuild_meta_with_options(
            &roots,
            &target,
            RebuildOptions {
                dry_run: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(preview.dry_run);
        assert_eq!(preview.recovered_files, 1);
        assert!(!target.exists());
        let report = rebuild_meta_from_members(&roots, &target, false).unwrap();
        assert_eq!(report.recovered_files, 1);
        assert!(report.estimated_meta_bytes > 0);
        let recovered = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                meta_dir_override: Some(target.clone()),
                ..Default::default()
            }
            .with_read_only(true),
        )
        .unwrap();
        let mut bytes = [0; 8];
        assert_eq!(
            recovered.read_at(file.id, 0, &mut bytes).unwrap(),
            bytes.len()
        );
        assert_eq!(&bytes, b"portable");
        recovered.shutdown().unwrap();
        assert!(matches!(
            rebuild_meta_from_members(&roots, &target, false),
            Err(PoolError::AlreadyExists)
        ));
    }

    #[test]
    fn degraded_open_can_write_and_reports_the_absent_member() {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..3)
            .map(|i| temp.path().join(format!("member-{i}")))
            .collect();
        let identities: BTreeMap<_, _> = roots
            .iter()
            .enumerate()
            .map(|(i, root)| {
                (
                    root.clone(),
                    MemberDeviceIdentity {
                        volume_id: Some(format!("vol-{i}")),
                        physical_disk_id: Some(i as u32),
                        transport: crate::device_id::StorageTransport::Usb {
                            device_id: format!("usb-{i}"),
                            hub_id: "hub-shared".into(),
                        },
                    },
                )
            })
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: RaidMode::Raid5,
                meta_dir: Some(temp.path().join("meta")),
                device_identity_overrides: identities.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        let open_options = PoolOpenOptions {
            device_identity_overrides: identities,
            ..Default::default()
        };
        assert!(matches!(
            PoolEngine::open_with_options(&roots[..2], open_options.clone()),
            Err(PoolError::MissingMembers { member_ids }) if member_ids == [2]
        ));
        let pool = PoolEngine::open_degraded(&roots[..2], open_options).unwrap();
        assert_eq!(pool.missing_members(), [2]);
        let file = pool.create_file("degraded", 0).unwrap();
        pool.write_at(file.id, 0, b"degraded").unwrap();
        let report = pool
            .shutdown_with_options(ShutdownOptions {
                drain: true,
                backup_snapshot: true,
            })
            .unwrap();
        assert_eq!(report.pending_stage_bytes, 0);
        assert!(report.local_synced);
        assert!(!report.snapshot_backed_up);
    }
}
