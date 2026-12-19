use crate::v5::{ImportHandle, V5Pool, VerificationReport};
use crate::common::{
    durable_fs::*,
    flight::member_io_with_context,
    manifest::*,
    model::now_ns,
    space::{space_with_identities, sum_space_bytes, volume_from_domains, SpaceReservationLedger},
};
use crate::config::{
    validate_options, validate_ram_cache, validate_speed_limit_percent, validate_stage_cache,
    validate_v5_geometry, FORMAT_VERSION_V5,
};
use crate::{
    DeviceFaultDomainReport, FileEntry, IoFlightSnapshot, MemberDeviceIdentity, MemberSpace,
    MemberState, NodeKind, PayloadMask, PoolError, PoolFaultInfo, PoolInfo, PoolInitOptions,
    PoolManifest, PoolOpenAccess, PoolOpenOptions, PoolStatsSnapshot, RaidMode, Result,
    ScrubOptions, ScrubReport, ShutdownOptions, ShutdownReport, VolumeSpace,
};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use uuid::Uuid;
/// An open pool. Call [Self::shutdown] to drain writes and observe the result.
pub struct PoolEngine {
    pub(crate) pool: Arc<V5Pool>,
    pub(crate) reservations: Arc<Mutex<SpaceReservationLedger>>,
    pub(crate) volume_domains: BTreeMap<u32, u32>,
    device_identity_overrides: BTreeMap<PathBuf, MemberDeviceIdentity>,
}

// Forward operations whose signatures match the v5 engine.
macro_rules! dispatch {
    ($(fn $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {$(
        pub fn $name(&self, $($arg: $ty),*) -> $ret {
            self.pool.$name($($arg),*)
        }
    )*};
}

impl PoolEngine {
    dispatch! {
        fn manifest() -> &PoolManifest;
        fn stat_path(path: &str) -> Result<FileEntry>;
        fn stat_security_path(path: &str) -> Result<(NodeKind, u32)>;
        fn stat_child(parent_id: u64, name: &str) -> Result<FileEntry>;
        fn stat_id(file_id: u64) -> Result<FileEntry>;
        fn list_dir(path: &str) -> Result<Vec<FileEntry>>;
        fn list_dir_by_id(dir_id: u64) -> Result<Vec<FileEntry>>;
        fn can_delete_path(path: &str) -> Result<()>;
        fn read_at(file_id: u64, offset: u64, buf: &mut [u8]) -> Result<usize>;
        fn note_file_opened(file_id: u64) -> ();
        fn note_file_closed(file_id: u64) -> ();
        fn write_at_info(file_id: u64, offset: u64, data: &[u8], write_to_eof: bool, constrained_io: bool) -> Result<(usize, FileEntry)>;
        fn zero_range(file_id: u64, start: u64, end: u64) -> Result<()>;
        fn set_file_size(file_id: u64, new_size: u64) -> Result<FileEntry>;
        fn set_file_times_and_attrs(file_id: u64, attrs: Option<u32>, created: Option<i64>, modified: Option<i64>, accessed: Option<i64>) -> Result<FileEntry>;
        fn rename(old: &str, new: &str, replace: bool) -> Result<()>;
        fn delete_path(path: &str) -> Result<()>;
        fn is_read_only() -> bool;
        fn is_faulted() -> bool;
        fn drain_all() -> Result<()>;
    }

    pub fn init(member_roots: &[PathBuf], mut opts: PoolInitOptions) -> Result<PoolManifest> {
        validate_v5_geometry(member_roots.len(), opts.stripe_size, opts.raid_mode)?;
        validate_speed_limit_percent(opts.usb_speed_limit_percent)?;
        validate_ram_cache(member_roots.len(), opts.stripe_size, opts.ram_cache_bytes)?;
        validate_stage_cache(member_roots.len(), opts.stripe_size, opts.max_cache_bytes)?;
        if opts.max_cache_bytes == 0 {
            opts.auto_tier.enabled = false;
        }
        opts.auto_tier.normalize();
        validate_options(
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
            .map(|(idx, root)| {
                absolute_directory_path(root).map_err(|err| member_io_with_context(idx as u32, crate::MemberOp::Directory, err))
            })
            .collect::<Result<Vec<_>>>()?;
        let prospective_meta = prospective_canonical_path(&meta_dir)?;
        let prospective_roots = collect_member_paths(&member_paths, |id, root| {
            prospective_canonical_path(root).map_err(|error| match error {
                PoolError::Io(source) => member_io_with_context(id as u32, crate::MemberOp::Probe, source),
                error => error,
            })
        })?;
        check_meta_dir_overlap(&prospective_meta, &prospective_roots)?;
        validate_device_fault_domains(
            &prospective_roots,
            &opts.device_identity_overrides,
            opts.raid_mode,
            opts.allow_shared_device_for_test,
        )?;

        for (idx, root) in prospective_roots.iter().enumerate() {
            preflight_init_owner(root).map_err(|error| match error {
                PoolError::Io(source) => member_io_with_context(idx as u32, crate::MemberOp::Manifest, source),
                error => error,
            })?;
        }
        preflight_init_meta(&prospective_meta)?;

        for (idx, root) in member_paths.iter().enumerate() {
            fs::create_dir_all(root).map_err(|err| member_io_with_context(idx as u32, crate::MemberOp::Directory, err))?;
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
            format_version: FORMAT_VERSION_V5,
            pool_id,
            pool_name: opts.pool_name,
            member_id: 0,
            stripe_size: opts.stripe_size,
            raid_mode: opts.raid_mode,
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
            commit_schema: 1,
            member_ids: Vec::new(),
            genesis_sha256: String::new(),
        };
        for (idx, root) in roots.iter().enumerate() {
            prepare_root(root).map_err(|err| member_io_with_context(idx as u32, crate::MemberOp::Directory, err))?;
        }
        protect_directory(&manifest.meta_dir);
        crate::v5::initialize(&mut manifest, &roots)?;
        Ok(manifest)
    }

    /// Logical format under exclusive member locks. Keep the pool identity,
    /// geometry and registration. An interruption can leave a partial deletion.
    pub fn format_contents(
        roots: &[PathBuf],
        expected_id: &str,
        mut options: PoolOpenOptions,
    ) -> Result<()> {
        // No per-file acknowledgement escapes an offline format. The caller
        // sees success only after flush_all and shutdown have both completed.
        options.batch_file_deletes = true;
        options.auto_tier_enabled_override = Some(false);
        let engine = Self::open_with_options(roots, options)?;
        let result = (|| {
            if engine.manifest().pool_id != expected_id
                || engine.is_degraded()
                || engine.is_read_only()
            {
                return Err(PoolError::MemberMismatch(
                    "format requires the complete selected pool".into(),
                ));
            }
            engine.pool.clear_offline()?;
            engine.flush_all()?;
            if !engine.list_dir("")?.is_empty() {
                return Err(PoolError::NotEmpty);
            }
            Ok(())
        })();
        let shutdown = engine.shutdown();
        result.and(shutdown)
    }

    pub fn inspect_member_devices(roots: &[PathBuf]) -> DeviceFaultDomainReport {
        pool_device_report(roots, &BTreeMap::new(), RaidMode::Raid5)
    }

    pub fn inspect(roots: &[PathBuf]) -> Result<PoolInfo> {
        Self::inspect_with_meta(roots, None)
    }

    pub fn inspect_with_meta(roots: &[PathBuf], meta_dir: Option<&Path>) -> Result<PoolInfo> {
        let pool = Self::open_with_options(
            roots,
            PoolOpenOptions {
                meta_dir_override: meta_dir.map(Path::to_path_buf),
                ..Default::default()
            }
            .with_read_only(true),
        )?;
        let v5 = &pool.pool;
        let volume = pool.volume_space()?;
        let stats = pool.stats();
        let ssd_meta_bytes = crate::v5::meta_bytes(v5.meta_dir())?;
        Ok(PoolInfo {
            manifest: v5.manifest().clone(),
            members: volume.members,
            device_topology: pool.device_topology_report(),
            effective_total_bytes: volume.effective_total_bytes,
            effective_free_bytes: volume.effective_free_bytes,
            physical_usable_total_bytes: volume.physical_usable_total_bytes,
            physical_usable_free_bytes: volume.physical_usable_free_bytes,
            meta_dir: v5.meta_dir().to_path_buf(),
            ssd_meta_bytes,
            ssd_tail_bytes: 0,
            ssd_stage_bytes: v5.stage_db_bytes()?,
            pending_dirty_stripes: stats.pending_dirty_stripes,
            logical_usb_bytes: stats.logical_usb_bytes,
            physical_usb_bytes: stats.physical_usb_bytes,
            zero_stripes_skipped: 0,
            incompressible_files_skipped: 0,
            hot_files_count: stats.hot_files_count,
            hot_tier_bytes: stats.hot_tier_bytes,
            reserved_usb_bytes: volume.reserved_total_bytes,
        })
    }

    pub fn open(roots: &[PathBuf]) -> Result<Self> {
        Self::open_with_options(roots, PoolOpenOptions::default())
    }

    pub fn open_with_options(roots: &[PathBuf], opts: impl Into<PoolOpenAccess>) -> Result<Self> {
        Self::open_v5(roots, opts.into())
    }

    pub fn open_degraded(roots: &[PathBuf], opts: impl Into<PoolOpenAccess>) -> Result<Self> {
        Self::open_v5(roots, opts.into())
    }

    fn open_v5(roots: &[PathBuf], access: PoolOpenAccess) -> Result<Self> {
        let device_identity_overrides = access.options.device_identity_overrides.clone();
        let pool = V5Pool::open(roots, access.options, access.read_only)?;
        let members = member_roots(&pool);
        let topology = topology_for_members(&members, &device_identity_overrides, pool.manifest());
        let mut seen = BTreeMap::new();
        let volume_domains = members
            .iter()
            .zip(topology.members)
            .map(|(&(id, _, _), member)| {
                let domain = member
                    .identity
                    .volume_id
                    .map_or(id, |volume| *seen.entry(volume).or_insert(id));
                (id, domain)
            })
            .collect();
        Ok(Self {
            pool,
            reservations: Arc::new(Mutex::new(SpaceReservationLedger::default())),
            volume_domains,
            device_identity_overrides,
        })
    }

    pub fn v5_report(&self, verify_data: bool) -> Result<VerificationReport> {
        self.pool.report(verify_data)
    }
    pub fn v5_publication_metrics(&self) -> Result<crate::v5::PublicationMetrics> {
        Ok(self.pool.publication_metrics())
    }

    pub fn transaction_seq(&self, tx: Uuid) -> Result<Option<u64>> {
        self.pool.transaction_seq(tx)
    }

    pub fn begin_import(
        &self,
        path: &str,
        len: u64,
        digest: [u8; 32],
        replace: bool,
    ) -> Result<ImportHandle> {
        self.pool.begin_import(path, len, digest, replace)
    }

    pub fn append_import(&self, handle: ImportHandle, bytes: &[u8]) -> Result<()> {
        self.pool.append_import(handle, bytes)
    }
    pub fn finish_import(&self, handle: ImportHandle) -> Result<FileEntry> {
        self.pool.finish_import(handle)
    }
    pub fn abort_import(&self, handle: ImportHandle) -> Result<()> {
        self.pool.abort_import(handle)
    }

    pub fn list_dir_shared_by_id(&self, id: u64) -> Result<Arc<[FileEntry]>> {
        self.pool.list_dir_shared_by_id(id)
    }

    pub fn create_file(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.pool.create(path, NodeKind::File, attrs, false)
    }

    pub fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        self.pool.stat_path_opened(path)
    }

    pub fn create_file_opened(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.pool.create(path, NodeKind::File, attrs, true)
    }

    pub fn create_dir(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        self.pool.create(path, NodeKind::Directory, attrs, false)
    }

    pub fn write_at(&self, id: u64, offset: u64, data: &[u8]) -> Result<usize> {
        self.write_at_info(id, offset, data, false, false)
            .map(|(count, _)| count)
    }

    pub fn flush_file(&self, id: u64) -> Result<()> {
        self.pool.flush_file(id)
    }

    /// Whether new file handles can use the v5 WriteBack flush path.
    pub fn is_writeback_cached(&self) -> bool {
        self.pool.is_writeback_cached()
    }

    pub fn flush_all(&self) -> Result<()> {
        self.pool.flush_local()
    }

    pub fn sync_usb(&self, id: u64) -> Result<()> {
        self.pool.sync_usb(id)
    }

    pub fn device_topology_report(&self) -> DeviceFaultDomainReport {
        let pool = &self.pool;
        topology_for_members(
            &member_roots(pool),
            &self.device_identity_overrides,
            pool.manifest(),
        )
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        self.volume_space_snapshot(Duration::ZERO)
    }

    pub fn volume_space_snapshot(&self, refresh: Duration) -> Result<VolumeSpace> {
        let volume_domains = &self.volume_domains;
        let reservations = &self.reservations;
        let pool = &self.pool;
        let measured = if refresh.is_zero() {
            Some(pool.usable_member_space()?)
        } else {
            pool.usable_member_space_cached().ok()
        };
        let mut space = if let Some(measured) = measured {
            let roots = pool.member_roots();
            let members = measured
                .into_iter()
                .map(|(member_id, space)| MemberSpace {
                    member_id,
                    state: MemberState::Active,
                    root: roots[&member_id].clone(),
                    total_bytes: space.total_bytes,
                    free_bytes: space.os_free_bytes,
                    reserved_bytes: space.reserve_bytes,
                    usable_total_bytes: space.total_bytes.saturating_sub(space.reserve_bytes),
                    usable_free_bytes: space.usable_free_bytes(),
                })
                .collect();
            volume_from_domains(
                members,
                pool.manifest().raid_mode,
                pool.manifest().stripe_size as u64,
                volume_domains,
            )
        } else {
            let members = member_roots(pool);
            let topology = topology_for_members(
                &members,
                &self.device_identity_overrides,
                pool.manifest(),
            );
            space_with_identities(
                &members,
                pool.manifest().reserve_percent,
                pool.manifest().raid_mode,
                pool.manifest().stripe_size as u64,
                topology.members.into_iter().map(|member| member.identity.volume_id),
            )?
        };
        let mut ledger = reservations.lock().unwrap();
        ledger.expire();
        let reserved = sum_space_bytes(&ledger.held_bytes(None, None));
        space.reserved_write_bytes = reserved;
        space.effective_free_bytes = space.effective_free_bytes.saturating_sub(reserved);
        space.conservative_writable_bytes = space
            .conservative_writable_bytes
            .min(space.effective_free_bytes);
        if pool.is_read_only() {
            space.effective_free_bytes = 0;
            space.conservative_writable_bytes = 0;
        }
        Ok(space)
    }

    #[cfg(any(test, debug_assertions))]
    #[doc(hidden)]
    pub fn set_member_free_bytes_for_test(&self, free: &[(u32, u64)]) {
        self.pool.set_member_free_bytes_for_test(free)
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.pool.stats()
    }

    pub fn stats_snapshot(&self, _refresh: Duration) -> PoolStatsSnapshot {
        self.pool.stats()
    }

    pub fn dirty_scheduler_metrics(&self) -> (u64, Duration) {
        (self.pool.pending_stripes().unwrap_or(0), Duration::ZERO)
    }

    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.pool.member_roots().keys().copied()
    }

    pub fn member_roots_with_ids(&self) -> Vec<(u32, PathBuf)> {
        self.pool
            .member_roots()
            .iter()
            .map(|(&id, root)| (id, root.clone()))
            .collect()
    }

    pub fn is_degraded(&self) -> bool {
        self.pool.is_degraded()
    }

    pub fn missing_members(&self) -> Vec<u32> {
        self.pool.missing_members().to_vec()
    }

    pub fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        self.pool.io_flight_snapshot()
    }

    /// Attach display names to member IDs in v5 diagnostic logs.
    pub fn set_io_flight_member_labels(&self, labels: BTreeMap<u32, String>) {
        self.pool.set_io_flight_member_labels(labels);
    }

    pub fn last_fault(&self) -> Option<PoolFaultInfo> {
        self.pool.last_fault()
    }

    pub fn drain_cache(&self) -> Result<()> {
        self.pool.drain_all()
    }

    pub fn set_member_hub_groups(&self, groups: BTreeMap<u32, u32>) {
        self.pool.set_member_hub_groups(groups)
    }

    pub fn set_hub_write_limits(&self, hubs: BTreeMap<u32, u32>, limits: BTreeMap<u32, usize>) {
        self.pool.set_hub_write_limits(hubs, limits)
    }

    pub fn shutdown(&self) -> Result<()> {
        self.shutdown_with_mode(true)
    }
    pub fn shutdown_with_mode(&self, drain: bool) -> Result<()> {
        self.shutdown_with_options(ShutdownOptions { drain })
            .map(|_| ())
    }

    pub fn shutdown_with_options(&self, options: ShutdownOptions) -> Result<ShutdownReport> {
        Ok(ShutdownReport {
            local_synced: true,
            v5_pending_stripes: Some(self.pool.shutdown(options.drain)?),
        })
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
        if cancel.load(Ordering::Relaxed) {
            return Ok(ScrubReport {
                cancelled: true,
                ..Default::default()
            });
        }
        if options.repair {
            return self.pool.repair_groups(cancel);
        }
        let report = self.pool.report(true)?;
        let mut errors: Vec<_> = report
            .lost_ranges
            .iter()
            .map(|range| {
                format!(
                    "{}: unreadable bytes {}..{}",
                    range.path,
                    range.offset,
                    range.offset + range.len
                )
            })
            .collect();
        if report.uncertain_tail {
            errors.push("v5 completion history may be incomplete".into());
        }
        if !report.unprotected_groups.is_empty() {
            errors.push(format!(
                "{} v5 groups have reduced protection",
                report.unprotected_groups.len()
            ));
        }
        Ok(ScrubReport {
            parity_degraded: report.unprotected_groups.len() as u64,
            stripes_corrupt: report.lost_ranges.len() as u64,
            errors,
            v5: Some(report),
            ..ScrubReport::default()
        })
    }
}

fn member_roots(pool: &V5Pool) -> Vec<MemberRoot> {
    pool.member_roots()
        .iter()
        .map(|(&id, root)| (id, root.clone(), MemberState::Active))
        .collect()
}

use crate::v5::maintenance::{self as v5, Change};
use crate::{
    MaintenancePreflightReport, MemberTarget, RebalanceSummary, RebuildOptions, RebuildReport,
    RemoveSummary, TransferProgress, TransferReport,
};

pub fn remove_member_cancellable<F>(
    meta_dir: &Path,
    member_roots: &[PathBuf],
    target: MemberTarget,
    cancel: &AtomicBool,
    on_progress: F,
) -> Result<TransferReport>
where
    F: FnMut(TransferProgress),
{
    PoolEngine::remove_member_cancellable(meta_dir, member_roots, target, cancel, on_progress)
}

/// Redistribute extents offline, honoring cancellation at committed batch boundaries.
pub fn rebalance_cancellable<F>(
    meta_dir: &Path,
    member_roots: &[PathBuf],
    cancel: &AtomicBool,
    on_progress: F,
) -> Result<TransferReport>
where
    F: FnMut(TransferProgress),
{
    PoolEngine::rebalance_cancellable(meta_dir, member_roots, cancel, on_progress)
}

impl PoolEngine {
    pub fn preflight_rebalance(
        meta_dir: &Path,
        member_roots: &[PathBuf],
    ) -> Result<MaintenancePreflightReport> {
        v5::preflight(meta_dir, member_roots, Change::Compact)
    }

    pub fn preflight_remove_member(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
    ) -> Result<MaintenancePreflightReport> {
        v5::preflight(meta_dir, member_roots, Change::Remove(target))
    }

    pub fn preflight_replace_member(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
    ) -> Result<MaintenancePreflightReport> {
        v5::preflight(meta_dir, member_roots, Change::Replace(target, new_disk))
    }

    pub fn replace_member(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
        force: bool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<TransferReport> {
        Self::replace_member_cancellable(
            meta_dir,
            existing_roots,
            target,
            new_disk,
            force,
            &AtomicBool::new(false),
            on_progress,
        )
    }

    pub fn replace_member_cancellable(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
        force: bool,
        cancel: &AtomicBool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<TransferReport> {
        Self::replace_member_with_options(
            meta_dir,
            existing_roots,
            target,
            new_disk,
            force,
            false,
            cancel,
            on_progress,
        )
    }

    pub fn replace_member_with_options(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        target: MemberTarget,
        new_disk: &Path,
        force: bool,
        allow_shared_device_for_test: bool,
        cancel: &AtomicBool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<TransferReport> {
        v5::check(cancel)?;
        if force {
            return Err(PoolError::InvalidConfig(
                "overwrite replacement volume".into(),
            ));
        }
        v5::rewrite(
            meta_dir,
            existing_roots,
            Change::Replace(target, new_disk),
            allow_shared_device_for_test,
            cancel,
            on_progress,
        )
    }

    pub fn add_member(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        new_disk: &Path,
        force: bool,
    ) -> Result<u32> {
        Self::add_member_with_options(meta_dir, existing_roots, new_disk, force, false)
    }

    pub fn add_member_with_options(
        meta_dir: &Path,
        existing_roots: &[PathBuf],
        new_disk: &Path,
        force: bool,
        allow_shared_device_for_test: bool,
    ) -> Result<u32> {
        if force {
            return Err(PoolError::InvalidConfig("overwrite new volume".into()));
        }
        Self::add_v5_member_cancellable(
            meta_dir,
            existing_roots,
            new_disk,
            allow_shared_device_for_test,
            &AtomicBool::new(false),
            |_| {},
        )
    }

    pub fn remove_member(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<RemoveSummary> {
        let report = v5::rewrite(
            meta_dir,
            member_roots,
            Change::Remove(target),
            false,
            &AtomicBool::new(false),
            on_progress,
        )?;
        Ok(RemoveSummary {
            removed_member_id: report.removed_member_id.unwrap_or(0),
            moved_stripes: report.moved_stripes,
            moved_bytes: report.moved_bytes,
        })
    }

    pub fn remove_member_cancellable<F>(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        target: MemberTarget,
        cancel: &AtomicBool,
        on_progress: F,
    ) -> Result<TransferReport>
    where
        F: FnMut(TransferProgress),
    {
        v5::rewrite(
            meta_dir,
            member_roots,
            Change::Remove(target),
            false,
            cancel,
            on_progress,
        )
    }

    pub fn rebalance(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<RebalanceSummary> {
        Self::rebalance_inner(meta_dir, member_roots, &AtomicBool::new(false), on_progress)
    }

    pub fn rebalance_cancellable<F>(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        cancel: &AtomicBool,
        on_progress: F,
    ) -> Result<TransferReport>
    where
        F: FnMut(TransferProgress),
    {
        let summary = Self::rebalance_inner(meta_dir, member_roots, cancel, on_progress)?;
        Ok(TransferReport {
            moved_stripes: summary.moved_stripes,
            moved_bytes: summary.moved_bytes,
            compacted_shards: summary.compacted_shards,
            ..Default::default()
        })
    }

    fn rebalance_inner(
        meta_dir: &Path,
        member_roots: &[PathBuf],
        cancel: &AtomicBool,
        on_progress: impl FnMut(TransferProgress),
    ) -> Result<RebalanceSummary> {
        v5::check(cancel)?;
        let report = v5::rewrite(
            meta_dir,
            member_roots,
            Change::Compact,
            false,
            cancel,
            on_progress,
        )?;
        Ok(RebalanceSummary {
            moved_stripes: report.moved_stripes,
            moved_bytes: report.moved_bytes,
            compacted_shards: report.compacted_shards,
        })
    }

    pub fn resume_maintenance(meta: &Path, roots: &[PathBuf]) -> Result<()> {
        Self::resume_v5_maintenance(meta, roots)
    }
}

/// Reconstruct metadata from offline pool members. When using a new metadata directory,
/// pass it as the metadata override when opening the pool.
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

/// Analyze an offline pool and, unless previewing, publish the rebuilt metadata.
pub fn rebuild_meta_with_options(
    roots: &[PathBuf],
    meta_dir: &Path,
    options: RebuildOptions,
) -> Result<RebuildReport> {
    crate::v5::rebuild(roots, meta_dir, options.dry_run)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inspect_reports_local_stage_after_fast_shutdown_until_drain() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("a"), temp.path().join("b")];
        let meta = temp.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: RaidMode::Raid5,
                cache_mode: crate::CacheMode::WriteBack,
                meta_dir: Some(meta.clone()),
                ram_cache_bytes: 16 << 20,
                max_cache_bytes: 16 << 20,
                destage_grace_secs: 3600,
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();

        let pool = PoolEngine::open(&roots).unwrap();
        let file = pool.create_file("fast.bin", 0).unwrap();
        let data = [7; 4096];
        pool.write_at(file.id, 0, &data).unwrap();
        pool.flush_file(file.id).unwrap();
        pool.shutdown_with_mode(false).unwrap();
        drop(pool);

        let db_paths = [meta.join("commit-v5.db"), meta.join("commit-v5-stage.db")];
        let before = db_paths.each_ref().map(|path| fs::read(path).unwrap());
        let info = PoolEngine::inspect(&roots).unwrap();
        assert_eq!(info.pending_dirty_stripes, 1);
        assert_eq!(info.ssd_stage_bytes, before[1].len() as u64);
        let read_only =
            PoolEngine::open_with_options(&roots, PoolOpenOptions::default().with_read_only(true))
                .unwrap();
        assert_eq!(read_only.stats().pending_stage_bytes, data.len() as u64);
        drop(read_only);
        assert_eq!(db_paths.each_ref().map(|path| fs::read(path).unwrap()), before);

        let pool = PoolEngine::open(&roots).unwrap();
        pool.shutdown_with_mode(true).unwrap();
        drop(pool);
        assert_eq!(PoolEngine::inspect(&roots).unwrap().pending_dirty_stripes, 0);
    }
}
