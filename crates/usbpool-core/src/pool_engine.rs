use super::*;
use crate::commit_v5::placement::{
    stripe_budget, v5_min_data_width, MemberSpace as V5MemberSpace, GROUP_LOG_BYTES, STRIPE_LOG_BYTES,
};
use crate::commit_v5::{log_members, ImportHandle, V5Pool, VerificationReport};

/// An open pool. Call [Self::shutdown] to drain writes and observe the result.
pub struct PoolEngine(Backend);

enum Backend {
    V4(Box<LegacyPoolEngine>),
    V5 {
        pool: Arc<V5Pool>,
        reservations: Arc<Mutex<SpaceReservationLedger>>,
        space_cache: Mutex<Option<(Instant, VolumeSpace)>>,
        volume_domains: BTreeMap<u32, u32>,
    },
}

// These operations have the same meaning and signature in both formats.
macro_rules! dispatch {
    ($(fn $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {$(
        pub fn $name(&self, $($arg: $ty),*) -> $ret {
            match &self.0 {
                Backend::V4(pool) => pool.$name($($arg),*),
                Backend::V5 { pool, .. } => pool.$name($($arg),*),
            }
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

    pub fn init(roots: &[PathBuf], opts: PoolInitOptions) -> Result<PoolManifest> {
        LegacyPoolEngine::init(roots, opts)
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
        options.group_delete_sync = true;
        options.auto_tier_enabled_override = Some(false);
        let engine = Self::open_with_options(roots, options)?;
        let result = (|| {
            if engine.manifest().pool_id != expected_id || engine.is_degraded() || engine.is_read_only() {
                return Err(PoolError::MemberMismatch("format requires the complete selected pool".into()));
            }
            match &engine.0 {
                Backend::V5 { pool, .. } => pool.clear_offline()?,
                Backend::V4(pool) => {
                    // Visit children before parents without recursion or touching host paths.
                    let mut stack = vec![(String::new(), false)];
                    while let Some((path, visited)) = stack.pop() {
                        if visited {
                            pool.delete_path(&path)?;
                            continue;
                        }
                        let entries = pool.list_dir(&path)?;
                        let prefix = if path.is_empty() {
                            String::new()
                        } else {
                            let prefix = format!("{path}/");
                            stack.push((path, true));
                            prefix
                        };
                        for entry in entries {
                            let child = format!("{prefix}{}", entry.name);
                            if entry.kind == NodeKind::Directory {
                                stack.push((child, false));
                            } else {
                                pool.delete_path(&child)?;
                            }
                        }
                    }
                }
            }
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
        LegacyPoolEngine::inspect_member_devices(roots)
    }

    pub fn member_format(roots: &[PathBuf]) -> Result<PoolFormat> {
        Ok(if v5_members(roots)? {
            PoolFormat::V5
        } else {
            PoolFormat::V4
        })
    }

    pub fn inspect(roots: &[PathBuf]) -> Result<PoolInfo> {
        Self::inspect_with_meta(roots, None)
    }

    pub fn inspect_with_meta(roots: &[PathBuf], meta_dir: Option<&Path>) -> Result<PoolInfo> {
        if !v5_members(roots)? {
            return LegacyPoolEngine::inspect_with_meta(roots, meta_dir);
        }
        let pool = Self::open_with_options(
            roots,
            PoolOpenOptions {
                meta_dir_override: meta_dir.map(Path::to_path_buf),
                ..Default::default()
            }
            .with_read_only(true),
        )?;
        let v5 = pool.v5()?;
        let volume = pool.volume_space()?;
        let stats = pool.stats();
        let ssd_meta_bytes = crate::commit_v5::meta_bytes(v5.meta_dir())?;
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
            ssd_stage_bytes: 0,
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
        Self::open_with_retry_delays(roots, opts, crate::config::default_retry_delays())
    }

    pub fn open_with_retry_delays(
        roots: &[PathBuf],
        opts: impl Into<PoolOpenAccess>,
        retries: Vec<Duration>,
    ) -> Result<Self> {
        if v5_members(roots)? {
            return Self::open_v5(roots, opts.into());
        }
        Ok(Self(Backend::V4(Box::new(
            LegacyPoolEngine::open_with_retry_delays(roots, opts, retries)?,
        ))))
    }

    pub fn open_degraded(roots: &[PathBuf], opts: impl Into<PoolOpenAccess>) -> Result<Self> {
        if v5_members(roots)? {
            return Self::open_v5(roots, opts.into());
        }
        Ok(Self(Backend::V4(Box::new(
            LegacyPoolEngine::open_degraded(roots, opts)?,
        ))))
    }

    fn open_v5(roots: &[PathBuf], access: PoolOpenAccess) -> Result<Self> {
        let pool = V5Pool::open(roots, access.options, access.read_only)?;
        let members = member_roots(&pool);
        let topology = topology_for_members(&members, &BTreeMap::new(), pool.manifest());
        let mut seen = BTreeMap::new();
        let volume_domains = members
            .iter()
            .zip(topology.members)
            .map(|(&(id, _, _), member)| {
                let domain = member.identity.volume_id.map_or(id, |volume| {
                    *seen.entry(volume).or_insert(id)
                });
                (id, domain)
            })
            .collect();
        Ok(Self(Backend::V5 {
            pool,
            reservations: Arc::new(Mutex::new(SpaceReservationLedger::default())),
            space_cache: Mutex::new(None),
            volume_domains,
        }))
    }

    pub(crate) fn v5(&self) -> Result<&V5Pool> {
        match &self.0 {
            Backend::V5 { pool, .. } => Ok(pool),
            Backend::V4(_) => Err(PoolError::UnsupportedFormat(
                "operation requires format v5".into(),
            )),
        }
    }

    pub fn v5_report(&self, verify_data: bool) -> Result<VerificationReport> {
        self.v5()?.report(verify_data)
    }
    pub fn v5_publication_metrics(&self) -> Result<crate::commit_v5::PublicationMetrics> {
        Ok(self.v5()?.publication_metrics())
    }

    pub fn transaction_seq(&self, tx: Uuid) -> Result<Option<u64>> {
        self.v5()?.transaction_seq(tx)
    }

    pub fn begin_import(
        &self,
        path: &str,
        len: u64,
        digest: [u8; 32],
        replace: bool,
    ) -> Result<ImportHandle> {
        self.v5()?.begin_import(path, len, digest, replace)
    }

    pub fn append_import(&self, handle: ImportHandle, bytes: &[u8]) -> Result<()> {
        self.v5()?.append_import(handle, bytes)
    }
    pub fn finish_import(&self, handle: ImportHandle) -> Result<FileEntry> {
        self.v5()?.finish_import(handle)
    }
    pub fn abort_import(&self, handle: ImportHandle) -> Result<()> {
        self.v5()?.abort_import(handle)
    }

    pub fn pack_protection_status(&self) -> PackProtectionStatus {
        match &self.0 {
            Backend::V4(pool) => pool.pack_protection_status(),
            Backend::V5 { .. } => PackProtectionStatus::default(),
        }
    }

    pub fn re_replicate_packs(&self) -> Result<PackReReplicationReport> {
        match &self.0 {
            Backend::V4(pool) => pool.re_replicate_packs(),
            Backend::V5 { .. } => Err(PoolError::UnsupportedV5Operation("pack replication")),
        }
    }

    pub fn list_dir_shared_by_id(&self, id: u64) -> Result<Arc<[FileEntry]>> {
        match &self.0 {
            Backend::V4(pool) => pool.list_dir_shared_by_id(id),
            Backend::V5 { pool, .. } => pool.list_dir_shared_by_id(id),
        }
    }

    pub fn create_file(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        match &self.0 {
            Backend::V4(pool) => pool.create_file(path, attrs),
            Backend::V5 { pool, .. } => pool.create(path, NodeKind::File, attrs, false),
        }
    }

    pub fn stat_path_opened(&self, path: &str) -> Result<FileEntry> {
        match &self.0 {
            Backend::V4(pool) => pool.stat_path(path),
            Backend::V5 { pool, .. } => pool.stat_path_opened(path),
        }
    }

    pub fn create_file_opened(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        match &self.0 {
            Backend::V4(pool) => pool.create_file_opened(path, attrs),
            Backend::V5 { pool, .. } => pool.create(path, NodeKind::File, attrs, true),
        }
    }

    pub fn create_dir(&self, path: &str, attrs: u32) -> Result<FileEntry> {
        match &self.0 {
            Backend::V4(pool) => pool.create_dir(path, attrs),
            Backend::V5 { pool, .. } => pool.create(path, NodeKind::Directory, attrs, false),
        }
    }

    pub fn read_stale_at(&self, id: u64, offset: u64, buf: &mut [u8]) -> Result<usize> {
        match &self.0 {
            Backend::V4(pool) => pool.read_stale_at(id, offset, buf),
            Backend::V5 { .. } => Err(PoolError::UnsupportedV5Operation("read stale stripes")),
        }
    }

    pub fn write_at(&self, id: u64, offset: u64, data: &[u8]) -> Result<usize> {
        self.write_at_info(id, offset, data, false, false)
            .map(|(count, _)| count)
    }

    pub fn flush_file(&self, id: u64) -> Result<()> {
        match &self.0 {
            Backend::V4(pool) => pool.flush_file(id),
            Backend::V5 { pool, .. } => pool.flush_file(id),
        }
    }

    /// Whether new file handles can use the v5 WriteBack flush path.
    pub fn is_writeback_cached(&self) -> bool {
        matches!(&self.0, Backend::V5 { pool, .. } if pool.is_writeback_cached())
    }

    pub fn flush_all(&self) -> Result<()> {
        match &self.0 {
            Backend::V4(pool) => pool.flush_all(),
            Backend::V5 { pool, .. } => pool.flush_local(),
        }
    }

    pub fn sync_usb(&self, id: u64) -> Result<()> {
        match &self.0 {
            Backend::V4(_) => Err(PoolError::UnsupportedFormat(
                "USB completion requires format v5".into(),
            )),
            Backend::V5 { pool, .. } => pool.sync_usb(id),
        }
    }

    pub fn device_topology_report(&self) -> DeviceFaultDomainReport {
        match &self.0 {
            Backend::V4(pool) => pool.device_topology_report(),
            Backend::V5 { pool, .. } => {
                topology_for_members(&member_roots(pool), &BTreeMap::new(), pool.manifest())
            }
        }
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        match &self.0 {
            Backend::V4(pool) => pool.volume_space(),
            Backend::V5 { .. } => self.volume_space_snapshot(Duration::ZERO),
        }
    }

    pub fn volume_space_snapshot(&self, refresh: Duration) -> Result<VolumeSpace> {
        match &self.0 {
            Backend::V4(pool) => pool.volume_space_snapshot(refresh),
            Backend::V5 {
                pool,
                reservations,
                space_cache,
                volume_domains,
            } => {
                let mut space = if !refresh.is_zero() {
                    pool.usable_member_space_cached().ok().map(|cached| {
                        let roots = pool.member_roots();
                        let members = cached
                            .into_iter()
                            .map(|(member_id, space)| MemberSpace {
                                member_id,
                                state: MemberState::Active,
                                root: roots.get(&member_id).cloned().unwrap_or_default(),
                                total_bytes: space.total_bytes,
                                free_bytes: space.os_free_bytes,
                                reserved_bytes: space.reserve_bytes,
                                usable_total_bytes: space
                                    .total_bytes
                                    .saturating_sub(space.reserve_bytes),
                                usable_free_bytes: space.usable_free_bytes(),
                            })
                            .collect();
                        volume_from_domains(
                            members,
                            pool.manifest().raid_mode,
                            pool.manifest().stripe_size as u64,
                            volume_domains,
                        )
                    })
                } else {
                    None
                };
                if space.is_none() {
                    let members = member_roots(pool);
                    let identities =
                        topology_for_members(&members, &BTreeMap::new(), pool.manifest());
                    let fresh = space_with_identities(
                        &members,
                        pool.manifest().reserve_percent,
                        pool.manifest().raid_mode,
                        pool.manifest().stripe_size as u64,
                        identities
                            .members
                            .into_iter()
                            .map(|member| member.identity.volume_id),
                    )?;
                    *space_cache.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some((Instant::now(), fresh.clone()));
                    space = Some(fresh);
                }
                let mut space = space.unwrap();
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
        }
    }

    pub fn estimate_required_physical_bytes(
        &self,
        file: Option<u64>,
        hint: Option<usize>,
        additional: u64,
    ) -> Result<u64> {
        match &self.0 {
            Backend::V4(pool) => pool.estimate_required_physical_bytes(file, hint, additional),
            Backend::V5 { pool, .. } => {
                let members = pool.usable_member_space()?;
                Ok(Self::estimate_v5(pool, file, additional, &members)?.0)
            }
        }
    }

    // The second value is the budget for each fixed log replica. Use the
    // one-stripe GROUP cost so a batch can narrow as members fill up.
    fn estimate_v5(
        pool: &V5Pool,
        file: Option<u64>,
        additional: u64,
        members: &BTreeMap<u32, V5MemberSpace>,
    ) -> Result<(u64, u64)> {
        validate_size(additional)?;
        let size = file
            .map(|id| pool.stat_id(id))
            .transpose()?
            .map_or(0, |node| node.size);
        let manifest = pool.manifest();
        let stripe = manifest.stripe_size as u64;
        let stripes = append_stripe_count(size, additional, stripe);
        let member_count = manifest.member_ids.as_ref().expect("v5 manifest").len();
        let logs = log_members(member_count);
        if stripes == 0 {
            return Ok((0, 0));
        }

        // Covers commit framing and the updated file node for each planned
        // stripe, even if the input is split across separate writes.
        let log = stripes
            .checked_mul(1024 + GROUP_LOG_BYTES + STRIPE_LOG_BYTES)
            .ok_or_else(size_error)?;
        let data = stripes
            .checked_mul(stripe + STRIPE_HEADER_LEN as u64)
            .ok_or_else(size_error)?;
        let parity = if manifest.raid_mode == RaidMode::Raid5 {
            let minimum = stripe_budget(stripe, manifest.raid_mode);
            let eligible = members.iter()
                .filter(|(id, space)| space.data_free_bytes(logs.contains(id), 0) >= minimum)
                .count();
            let width = v5_min_data_width(member_count).min(eligible.saturating_sub(1).max(1));
            stripes.div_ceil(width as u64)
                .checked_mul(stripe + parity::HEADER_LEN as u64)
                .ok_or_else(size_error)?
        } else {
            0
        };
        let physical = data
            .checked_add(parity)
            .and_then(|bytes| bytes.checked_add(log.checked_mul(logs.len() as u64)?))
            .ok_or_else(size_error)?;
        Ok((physical, log))
    }

    pub fn try_reserve_space(
        &self,
        file: Option<u64>,
        additional: u64,
    ) -> Result<SpaceReservationGuard> {
        self.try_reserve_space_with_ttl(file, additional, SPACE_RESERVATION_TTL)
    }

    pub fn try_reserve_space_with_ttl(
        &self,
        file: Option<u64>,
        additional: u64,
        ttl: Duration,
    ) -> Result<SpaceReservationGuard> {
        match &self.0 {
            Backend::V4(pool) => pool.try_reserve_space_with_ttl(file, additional, ttl),
            Backend::V5 { .. } => self.reserve_v5(file, additional, ttl, None),
        }
    }

    pub fn replace_space_reservation(
        &self,
        previous: &mut SpaceReservationGuard,
        additional: u64,
    ) -> Result<()> {
        match &self.0 {
            Backend::V4(pool) => pool.replace_space_reservation(previous, additional),
            Backend::V5 { reservations, .. } => {
                if previous
                    .v5
                    .as_ref()
                    .is_none_or(|ledger| !ledger.ptr_eq(&Arc::downgrade(reservations)))
                {
                    return Err(PoolError::InvalidPoolState(
                        "reservation belongs to another pool".into(),
                    ));
                }
                *previous = self.reserve_v5(
                    previous.file_id,
                    additional,
                    SPACE_RESERVATION_TTL,
                    Some(previous.id),
                )?;
                Ok(())
            }
        }
    }

    fn reserve_v5(
        &self,
        file: Option<u64>,
        additional: u64,
        ttl: Duration,
        prior: Option<u64>,
    ) -> Result<SpaceReservationGuard> {
        let Backend::V5 {
            pool,
            reservations,
            volume_domains,
            ..
        } = &self.0
        else {
            unreachable!()
        };
        if pool.is_read_only() {
            return Err(PoolError::UnsupportedV5Operation(
                "reserve space on a read-only pool",
            ));
        }
        let members = pool.usable_member_space_cached()?;
        let mut distinct_free = BTreeMap::new();
        for (&id, space) in &members {
            let free = space.usable_free_bytes();
            let sample = distinct_free.entry(volume_domains[&id]).or_insert(free);
            *sample = (*sample).min(free);
        }
        let volume_free = distinct_free.into_values().fold(0u64, u64::saturating_add);
        let evaluate = |members: &BTreeMap<u32, V5MemberSpace>, volume_free| {
            let mut ledger = reservations.lock().unwrap();
            ledger.expire();
            let held = ledger.held_bytes(prior, None);
            let budget = Self::check_v5_reservation(pool, file, additional, members, volume_free, &held)?;
            Ok::<_, PoolError>((ledger, budget))
        };
        let (mut ledger, (physical_bytes, log_bytes)) = match evaluate(&members, volume_free) {
            Err(PoolError::OutOfSpace(_)) => {
                // Reclamation can make the cached sample too pessimistic. Do
                // the live I/O before retaking the ledger and rechecking holds.
                let members = pool.usable_member_space()?;
                let volume = self.volume_space_snapshot(Duration::ZERO)?;
                evaluate(&members, volume.physical_usable_free_bytes)?
            }
            result => result?,
        };
        let logs = log_members(pool.manifest().member_ids.as_ref().expect("v5 manifest").len());
        let mut member_bytes: BTreeMap<_, _> = logs.iter().map(|&id| (id, log_bytes)).collect();
        // Data and parity are planned later. Only the replica shares are tied to member IDs.
        member_bytes.insert(u32::MAX, physical_bytes - log_bytes * logs.len() as u64);
        let expires_at = Instant::now()
            .checked_add(ttl)
            .ok_or_else(|| PoolError::InvalidConfig("space reservation TTL is too large".into()))?;
        let id = ledger.next_id;
        ledger.next_id = id.checked_add(1).ok_or_else(size_error)?;
        ledger.entries.insert(
            id,
            SpaceReservation {
                file_id: file,
                logical_bytes: additional,
                expires_at,
                member_bytes,
            },
        );
        if let Some(id) = prior {
            ledger.entries.remove(&id);
        }
        Ok(SpaceReservationGuard {
            pool: Weak::new(),
            v5: Some(Arc::downgrade(reservations)),
            id,
            file_id: file,
            logical_bytes: additional,
            physical_bytes,
        })
    }

    fn check_v5_reservation(
        pool: &V5Pool,
        file: Option<u64>,
        additional: u64,
        members: &BTreeMap<u32, V5MemberSpace>,
        volume_free: u64,
        held: &BTreeMap<u32, u64>,
    ) -> Result<(u64, u64)> {
        let (physical_bytes, log_bytes) = Self::estimate_v5(pool, file, additional, members)?;
        let manifest = pool.manifest();
        let logs = log_members(manifest.member_ids.as_ref().expect("v5 manifest").len());
        let mut sum_free = 0u64;
        let mut max_free = 0;
        let mut eligible = 0;
        let minimum = stripe_budget(manifest.stripe_size as u64, manifest.raid_mode);
        for (&id, member) in members {
            let free = member.usable_free_bytes();
            sum_free = sum_free.saturating_add(free);
            max_free = max_free.max(free);
            let is_log = logs.contains(&id);
            let replica_bytes = log_bytes.saturating_add(held.get(&id).copied().unwrap_or(0));
            if member.data_free_bytes(is_log, replica_bytes) >= minimum {
                eligible += 1;
            }
        }
        let raid5 = manifest.raid_mode == RaidMode::Raid5;
        if raid5 {
            sum_free = sum_free.min(sum_free.saturating_sub(max_free).saturating_mul(2));
        }
        sum_free = sum_free.min(volume_free);
        if physical_bytes != 0
            && ((raid5 && eligible < 2)
                || physical_bytes > sum_free.saturating_sub(sum_space_bytes(held))
                || logs.iter().any(|id| {
                    members.get(id).is_none_or(|member| {
                        log_bytes > member.usable_free_bytes()
                            .saturating_sub(held.get(id).copied().unwrap_or(0))
                    })
                }))
        {
            return Err(write_space_error(additional));
        }
        Ok((physical_bytes, log_bytes))
    }

    pub fn reserved_space_bytes(&self) -> u64 {
        match &self.0 {
            Backend::V4(pool) => pool.reserved_space_bytes(),
            Backend::V5 { reservations, .. } => {
                let mut ledger = reservations.lock().unwrap();
                ledger.expire();
                sum_space_bytes(&ledger.held_bytes(None, None))
            }
        }
    }

    #[cfg(any(test, debug_assertions))]
    #[doc(hidden)]
    pub fn set_member_free_bytes_for_test(&self, free: &[(u32, u64)]) {
        match &self.0 {
            Backend::V4(pool) => pool.set_member_free_bytes_for_test(free),
            Backend::V5 { pool, .. } => pool.set_member_free_bytes_for_test(free),
        }
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        match &self.0 {
            Backend::V4(pool) => pool.stats(),
            Backend::V5 { pool, .. } => pool.stats(),
        }
    }

    pub fn stats_snapshot(&self, refresh: Duration) -> PoolStatsSnapshot {
        match &self.0 {
            Backend::V4(pool) => pool.stats_snapshot(refresh),
            Backend::V5 { pool, .. } => pool.stats(),
        }
    }

    pub fn dirty_scheduler_metrics(&self) -> (u64, Duration) {
        match &self.0 {
            Backend::V4(pool) => pool.dirty_scheduler_metrics(),
            Backend::V5 { pool, .. } => (pool.pending_stripes().unwrap_or(0), Duration::ZERO),
        }
    }

    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        match &self.0 {
            Backend::V4(pool) => pool.member_ids().collect::<Vec<_>>(),
            Backend::V5 { pool, .. } => pool.member_roots().keys().copied().collect(),
        }
        .into_iter()
    }

    pub fn member_roots_with_ids(&self) -> Vec<(u32, PathBuf)> {
        match &self.0 {
            Backend::V4(pool) => pool.member_roots_with_ids(),
            Backend::V5 { pool, .. } => pool
                .member_roots()
                .iter()
                .map(|(&id, root)| (id, root.clone()))
                .collect(),
        }
    }

    pub fn is_degraded(&self) -> bool {
        match &self.0 {
            Backend::V4(pool) => pool.is_degraded(),
            Backend::V5 { pool, .. } => pool.is_degraded(),
        }
    }

    pub fn missing_members(&self) -> Vec<u32> {
        match &self.0 {
            Backend::V4(pool) => pool.missing_members(),
            Backend::V5 { pool, .. } => pool.missing_members().to_vec(),
        }
    }

    pub fn io_flight_snapshot(&self) -> IoFlightSnapshot {
        match &self.0 {
            Backend::V4(pool) => pool.io_flight_snapshot(),
            Backend::V5 { pool, .. } => pool.io_flight_snapshot(),
        }
    }

    /// Attach display names to member IDs in v5 diagnostic logs.
    pub fn set_io_flight_member_labels(&self, labels: BTreeMap<u32, String>) {
        if let Backend::V5 { pool, .. } = &self.0 {
            pool.set_io_flight_member_labels(labels);
        }
    }

    pub fn last_fault(&self) -> Option<PoolFaultInfo> {
        match &self.0 {
            Backend::V4(pool) => pool.last_fault(),
            Backend::V5 { pool, .. } => pool.last_fault(),
        }
    }

    pub fn drain_cache(&self) -> Result<()> {
        match &self.0 {
            Backend::V4(pool) => pool.drain_cache(),
            Backend::V5 { pool, .. } => pool.drain_all(),
        }
    }

    pub fn set_member_hub_groups(&self, groups: BTreeMap<u32, u32>) {
        match &self.0 {
            Backend::V4(pool) => pool.set_member_hub_groups(groups),
            Backend::V5 { pool, .. } => pool.set_member_hub_groups(groups),
        }
    }

    pub fn set_hub_write_limits(&self, hubs: BTreeMap<u32, u32>, limits: BTreeMap<u32, usize>) {
        match &self.0 {
            Backend::V4(pool) => pool.set_hub_write_limits(hubs, limits),
            Backend::V5 { pool, .. } => pool.set_hub_write_limits(hubs, limits),
        }
    }

    pub fn set_metadata_backup_intervals(&self, snapshot: Duration, delta: Duration) {
        if let Backend::V4(pool) = &self.0 {
            pool.set_metadata_backup_intervals(snapshot, delta);
        }
    }

    pub fn shutdown(&self) -> Result<()> {
        self.shutdown_with_mode(true)
    }
    pub fn shutdown_with_mode(&self, drain: bool) -> Result<()> {
        self.shutdown_with_options(ShutdownOptions {
            drain,
            require_usb_backup: false,
        })
        .map(|_| ())
    }

    pub fn shutdown_with_options(&self, options: ShutdownOptions) -> Result<ShutdownReport> {
        match &self.0 {
            Backend::V4(pool) => pool.shutdown_with_options(options),
            Backend::V5 { pool, .. } => {
                if options.require_usb_backup {
                    return Err(PoolError::UnsupportedV5Operation("USB metadata backup"));
                }
                Ok(ShutdownReport {
                    local_synced: true,
                    v5_pending_stripes: Some(pool.shutdown(options.drain)?),
                    ..ShutdownReport::default()
                })
            }
        }
    }

    pub fn scrub(&self) -> Result<ScrubReport> {
        self.scrub_with_repair(true)
    }
    pub fn scrub_with_repair(&self, repair: bool) -> Result<ScrubReport> {
        self.scrub_cancellable(
            ScrubOptions {
                repair,
                ..Default::default()
            },
            &AtomicBool::new(false),
        )
    }

    pub fn scrub_cancellable(
        &self,
        options: ScrubOptions,
        cancel: &AtomicBool,
    ) -> Result<ScrubReport> {
        match &self.0 {
            Backend::V4(pool) => pool.scrub_cancellable(options, cancel),
            Backend::V5 { pool, .. } => {
                if options.resume
                    || options.include_local_cache
                    || options.mode != ScrubMode::Full
                {
                    return Err(PoolError::UnsupportedV5Operation(
                        "incremental scrub or local cache scrub",
                    ));
                }
                if cancel.load(Ordering::Relaxed) {
                    return Ok(ScrubReport {
                        cancelled: true,
                        ..Default::default()
                    });
                }
                if options.repair {
                    return pool.repair_groups(cancel);
                }
                let report = pool.report(true)?;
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
    }
}

fn v5_members(roots: &[PathBuf]) -> Result<bool> {
    for root in roots {
        let file = match fs::File::open(root.join(MANIFEST_NAME)) {
            Ok(file) => file,
            Err(_) => continue,
        };
        match read_manifest(file) {
            Ok(manifest) if manifest.format_version == crate::config::FORMAT_VERSION_V5 => {
                return Ok(true)
            }
            Err(error @ PoolError::UnsupportedFormat(_)) => return Err(error),
            _ => {}
        }
    }
    Ok(false)
}

fn member_roots(pool: &V5Pool) -> Vec<MemberRoot> {
    pool.member_roots()
        .iter()
        .map(|(&id, root)| (id, root.clone(), MemberState::Active))
        .collect()
}
