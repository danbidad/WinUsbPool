//! Pool initialization, shutdown, and member recovery.

use super::{namespace::new_node, snapshot::validate_storage_layout, *};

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

pub(crate) fn open_lock(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("pool_v6.lock"))?;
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
    limiter: Arc<HubWriteLimiter>,
    flight: Arc<IoFlightRecorder>,
) -> Result<SlabIoRuntime> {
    SlabIoRuntime::with_recorder(
        roots.values().cloned().collect(),
        NonZeroUsize::new(DEFAULT_HANDLE_CACHE).unwrap(),
        limiter,
        flight,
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

pub(super) fn store_member_write_speeds(tx: &Transaction<'_>, speeds: &BTreeMap<u32, u64>) -> Result<()> {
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
) -> Result<BTreeMap<u32, SuperblockV6>> {
    let mut blocks = BTreeMap::<u32, SuperblockV6>::new();
    for (&id, member) in nearby {
        match SuperblockV6::read_from_root(&member.location) {
            Ok(block) => {
                if let Some(first) = blocks.values().next() {
                    if !block.same_membership(first) {
                        let err = member.location.format_error(
                            MemberOp::Manifest,
                            invalid("superblock belongs to a different membership"),
                        );
                        capture(flight, id, &err);
                        return Err(err);
                    }
                }
                blocks.insert(id, block);
            }
            Err(
                e @ PoolError::MemberIo {
                    disconnected: true, ..
                },
            ) => capture(flight, id, &e),
            Err(e)
                if e.io_error()
                    .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) =>
            {
                capture(flight, id, &e)
            }
            Err(e) => {
                capture(flight, id, &e);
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
    fn assemble(
        db: MetaDb,
        dir: &Path,
        nearby: BTreeMap<u32, SlabMember>,
        blocks: BTreeMap<u32, SuperblockV6>,
        init_io: Option<SlabIoRuntime>,
        limiter: Arc<HubWriteLimiter>,
        flight: Arc<IoFlightRecorder>,
        lock: File,
        options: V6OpenOptions,
    ) -> Result<Self> {
        let V6OpenOptions {
            read_only,
            auto_backup_snapshot,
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
                capture(&flight, id, &error);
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
            None => io_runtime(&roots, Arc::clone(&limiter), Arc::clone(&flight))?,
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
        let timings = diagnostics::enabled().then(Arc::default);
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
            scheduler,
            wb_rows: BTreeMap::new(),
            wb_extents: BTreeMap::new(),
            wb_epochs: 0..0,
            wb_reserved: BTreeMap::new(),
            wb_flush_requests: 0,
            wb_sealed_tails: BTreeSet::new(),
            quarantine_rows: BTreeMap::new(),
            quarantine_fifo: VecDeque::new(),
            quarantine_slots: BTreeMap::new(),
            wb_transitioning: false,
            admitting_rows: BTreeSet::new(),
            conservative_small_writable: None,
            timings,
            db,
            config,
            cache_mode,
            ram_cache_bytes,
            assembly_reserved_bytes: 0,
            reserve_percent,
            reservations: Arc::default(),
            device_identities: BTreeMap::new(),
            resolved_identities: RefCell::new(BTreeMap::new()),
            compacted_slabs: 0,
            open_files: BTreeMap::new(),
            nodes: RefCell::default(),
            extent_free_files: HashSet::new(),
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
            _lock: lock,
            generation,
            pool_id,
            tx_seq,
            next_seq: tx_seq,
            redo_in_flight: false,
            read_only,
            pending: false,
            fault: None,
            stage,
            streams: SequentialStreamTracker::default(),
            redo: RedoJournal::open(dir)?,
            inflight_rows: VecDeque::new(),
            detached_drain_rows: 0,
            unflushed_rows: 0,
            diagnostic_unflushed_clusters: 0,
            committed_slabs: super::space::count_committed_slabs(&allocation.slabs),
            slab_cache: allocation.slabs,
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
        state.reload_stage_cleanup()?;
        state.load_recovery_targets()?;
        if !state.read_only {
            state.advance_next_slab_id_past_existing()?;
        }
        for id in state.missing_ids() {
            state.member_failure(id, MemberOp::Open, "member is offline".to_owned());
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
        let mut stmt = self
            .db
            .connection()
            .prepare("SELECT DISTINCT member_id FROM write_intent_bitmap WHERE expected_epoch=0")?;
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

    pub(super) fn persist_degraded_evidence(&mut self) -> Result<Option<meta_db::DegradedEvidence>> {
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
            self.observe(block.write_atomic(root))?;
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
        let result = block.write_atomic(&self.roots[&id].location);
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
            let result = block.write_atomic(&self.roots[&id].location);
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
        Ok(())
    }

    fn reconnect(&mut self, members: Vec<SlabMember>) -> Result<()> {
        self.writable()?;
        self.clear_wb_reservations()?;
        self.flush_pending_usb_batch()?;
        let mut nearby = self.nearby.clone();
        nearby.extend(members.into_iter().map(|m| (m.location.member_id, m)));
        let blocks = scan(&nearby, &self.flight)?;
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
        self.validate_replacement_devices(&blocks)?;
        let roots = nearby
            .iter()
            .filter(|(id, _)| blocks.contains_key(id))
            .map(|(&id, m)| (id, m.clone()))
            .collect();
        let io = io_runtime(&roots, Arc::clone(&self.limiter), Arc::clone(&self.flight))?;
        io.seed_member_write_speeds(&self.io.member_write_speeds());
        self.roots = roots;
        self.resolved_identities.get_mut().clear();
        self.invalidate_capacity();
        self.disk_free_cache = None;
        self.last_root_probe = None;
        self.io = Arc::new(io.with_wb_wake(Arc::clone(&self.scheduler.wb_wake)));
        self.stale = blocks
            .iter()
            .filter_map(|(&id, b)| (b.member_gen < self.generation).then_some(id))
            .collect();
        self.blocks = blocks;
        self.nearby = nearby;
        self.scheduler.wb_wake.notify();
        self.load_recovery_targets()?;
        for id in self.expected.keys() {
            if self.scheduler.is_stale(*id) {
                self.stale.insert(*id);
            }
        }
        self.restore_flight_labels();
        Ok(())
    }
}

impl V6Pool {
    pub(super) fn stop_workers(&self) {
        *self.stop.0.lock().unwrap() = true;
        self.stop.1.notify_all();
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
        let lock = open_lock(meta_dir)?;
        if meta_dir.join(META_DB_FILE).try_exists()? {
            return Err(PoolError::AlreadyExists);
        }
        let flight = Arc::new(IoFlightRecorder::default());
        let limiter = Arc::new(HubWriteLimiter::default());
        for member in roots.values() {
            let root = &member.location;
            for name in [SUPERBLOCK_FILE, META_SNAPSHOT_FILE] {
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
        let io = io_runtime(&roots, Arc::clone(&limiter), Arc::clone(&flight))?;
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
            lock,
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
        let nearby = supplied_members(members, meta_dir)?;
        let lock = open_lock(meta_dir)?;
        let flight = Arc::new(IoFlightRecorder::default());
        let blocks = scan(&nearby, &flight)?;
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
                &nearby,
                &blocks,
                &missing_members,
                &crate::RebuildOptions {
                    force: true,
                    dry_run: false,
                },
            )?;
            MetaDb::open(&local_path)?
        };
        db.ensure_extension_schema()?;
        let limiter = Arc::new(HubWriteLimiter::default());
        let mut state = State::assemble(
            db, meta_dir, nearby, blocks, None, limiter, flight, lock, options,
        )?;
        state.device_identities = device_identities;
        if state.pool_id != latest.pool_id {
            return Err(invalid(
                "snapshot pool ID differs from the member superblocks",
            ));
        }
        if matched && options.read_only {
            let pending = state.redo.replay_pending(state.pool_id, state.generation)?;
            if !pending.is_empty() {
                return Err(PoolError::PoolFaulted(
                    "pending Redo requires a writable open".into(),
                ));
            }
        } else if matched {
            state.replay_member_spill(meta_dir)?;
            state.replay()?;
            state.recover_wb_intents()?;
        }
        if !options.read_only {
            state.scheduler.discard_old_segments()?;
            state.purge_orphan_stage()?;
            if matched {
                state.restore_staged_sizes()?;
            }
            state.advance_generation()?;
            state
                .stage
                .set_sync_full(state.cache_mode == CacheMode::WriteThrough)?;
        }
        Self::start(state, meta_dir)
    }

    fn start(state: State, meta_dir: &Path) -> Result<Self> {
        let timings = state.timings.clone();
        let pool_id = uuid::Uuid::from_bytes(state.pool_id).to_string();
        let flight = Arc::clone(&state.flight);
        let read_only = state.read_only;
        let is_write_through = state.cache_mode == CacheMode::WriteThrough;
        let members = state.expected.keys().copied().collect::<Vec<_>>();
        if !read_only {
            for &id in &members {
                if !state.roots.contains_key(&id) || state.stale.contains(&id) {
                    state.scheduler.mark_stale(id)?;
                }
            }
        }
        let pool = Self {
            inner: Arc::new(Inner {
                timings,
                scheduler: Arc::clone(&state.scheduler),
                state: Mutex::new(Some(state)),
                drain_lock: Mutex::default(),
                drain_done: Condvar::new(),
                drain_wake: (Mutex::default(), Condvar::new()),
                flight,
                foreground_writes: AtomicUsize::new(0),
            }),
            threads: Mutex::default(),
            stop: Arc::new((Mutex::new(false), Condvar::new())),
            shutdown: Mutex::default(),
        };
        if !read_only {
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
                            let Ok(_drain) = inner.drain_lock.try_lock() else {
                                continue;
                            };
                            inner.with(|state| {
                                if inner.foreground_writes.load(Ordering::Acquire) == 0 {
                                    reclaim_again = state.background_maintenance()?;
                                }
                                Ok(())
                            })
                        } else {
                            let _drain = inner.lock_drain("background_poll");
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
        if pool.inner.timings.is_some() {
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
        {
            let _drain = self.inner.lock_drain("shutdown");
            let mut guard = self.inner.state.lock().unwrap();
            if drain {
                while let Some(state) = guard.as_ref() {
                    if state.read_only {
                        break;
                    }
                    state.writable()?;
                    if state.pending_stage_bytes()? == 0 && state.wb_rows.is_empty() {
                        break;
                    }
                    drop(guard);
                    self.inner.wait_wb_usb()?;
                    self.inner.drain_locked(None, "shutdown")?;
                    guard = self.inner.state.lock().unwrap();
                }
            }
            if let Some(state) = guard.as_mut() {
                if !drain && !state.read_only && state.pending {
                    // Leave recovery records and stage cleanup markers for replay.
                    // Only checkpoint existing local transactions.
                    state.db.flush_durable()?;
                    state.stage.flush_durable()?;
                    report.pending_stage_bytes = state.stage.used_bytes()?;
                    report.local_synced = state.streams.ids().into_iter().all(|id| {
                        let stream = state.streams.get(id).unwrap();
                        stream.staged_until >= stream.offset + stream.bytes.len() as u64
                    }) && state.wb_rows.values().all(|row| row.prepared.is_none());
                } else {
                    if !state.read_only {
                        state.writable()?;
                        if !drain && state.cache_mode == CacheMode::WriteBack {
                            state.sync_wb_locally(None)?;
                        }
                        state.clear_wb_reservations()?;
                        state.flush_pending_usb_batch()?;
                        state.clean_stage()?;
                    }
                    if drain && !state.read_only {
                        state.advance_generation()?;
                        if backup_snapshot && state.roots.len() >= state.expected.len().min(3) {
                            state.snapshot()?;
                            report.snapshot_backed_up = true;
                        }
                    } else if !state.read_only {
                        for id in state.streams.ids() {
                            state.stage_stream_tail(id, false, SyncMode::Full)?;
                            state.streams.forget(id);
                        }
                        if state.cache_mode == CacheMode::WriteThrough {
                            state.stage.flush_durable()?;
                        }
                        state.flush_size_cleanup(None, SyncMode::Full)?;
                        state.flush_range_cleanup(None, SyncMode::Full)?;
                        state.persist_member_write_speeds_on_close()?;
                    }
                    state.flush_write_back_databases()?;
                    report.pending_stage_bytes = state.pending_stage_bytes()?;
                }
                guard.take();
            }
        }
        self.stop_workers();
        for worker in self.threads.lock().unwrap().drain(..) {
            worker
                .join()
                .map_err(|_| invalid("v6 background worker panicked"))?;
        }
        Ok(report)
    }

    pub(crate) fn member_statuses(&self) -> Vec<crate::MemberStatus> {
        self.with(|s| {
            Ok(s.expected
                .keys()
                .map(|&member_id| crate::MemberStatus {
                    member_id,
                    connected: s.roots.contains_key(&member_id),
                    stale: s.stale.contains(&member_id),
                    member_gen: s.blocks.get(&member_id).map(|b| b.member_gen),
                    pool_gen: s.generation,
                })
                .collect())
        })
        .unwrap_or_default()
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

    pub fn resync_members(&self, members: Vec<SlabMember>) -> Result<u64> {
        self.resync_members_report(members)?.completed_count()
    }

    pub fn resync_members_report(&self, members: Vec<SlabMember>) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("resync_members");
        self.with(|s| {
            s.reconnect(members)?;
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
            Ok(total)
        })
    }

    pub fn resync_member(&self, member: SlabMember) -> Result<u64> {
        self.resync_member_report(member)?.completed_count()
    }

    pub fn resync_member_report(&self, member: SlabMember) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("resync_member");
        self.with(|s| {
            let id = member.location.member_id;
            s.reconnect(vec![member])?;
            s.synchronize_member(id)
        })
    }

    pub fn rebuild_replaced_member(&self, member: SlabMember) -> Result<u64> {
        self.rebuild_replaced_member_report(member)?
            .completed_count()
    }

    pub fn rebuild_replaced_member_report(
        &self,
        member: SlabMember,
    ) -> Result<crate::ResyncReport> {
        let _drain = self.inner.lock_drain("rebuild_replaced_member");
        self.with(|s| {
            s.writable()?;
            s.flush_pending_usb_batch()?;
            s.clear_lookup_caches();
            let id = member.location.member_id;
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
                s.reconnect(vec![member])?;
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
            let mut roots = s.roots.clone();
            roots.insert(id, member.clone());
            let io = io_runtime(&roots, Arc::clone(&s.limiter), Arc::clone(&s.flight))?;
            io.seed_member_write_speeds(&s.io.member_write_speeds());
            s.observe(block.write_atomic(&member.location))?;
            s.initialize_rebuild(id, token)?;
            s.roots = roots;
            s.invalidate_capacity();
            s.disk_free_cache = None;
            s.last_root_probe = None;
            s.io = Arc::new(io.with_wb_wake(Arc::clone(&s.scheduler.wb_wake)));
            s.stale.insert(id);
            s.blocks.insert(id, block);
            s.nearby.insert(id, member);
            s.restore_flight_labels();
            s.synchronize_member(id)
        })
    }

    pub fn set_hub_write_limits(
        &self,
        hubs: BTreeMap<u32, u32>,
        limits: BTreeMap<u32, usize>,
    ) -> Result<()> {
        let _drain = self.inner.drain_lock.lock().unwrap();
        self.with(|s| {
            let mut roots = s.roots.clone();
            for (&id, root) in &mut roots {
                root.hub_id = hubs.get(&id).copied();
            }
            let io = io_runtime(&roots, Arc::clone(&s.limiter), Arc::clone(&s.flight))?;
            io.seed_member_write_speeds(&s.io.member_write_speeds());
            s.limiter.set_limits(limits);
            for (&id, member) in &mut s.nearby {
                member.hub_id = hubs.get(&id).copied();
            }
            s.roots = roots;
            s.io = Arc::new(io.with_wb_wake(Arc::clone(&s.scheduler.wb_wake)));
            s.invalidate_capacity();
            s.restore_flight_labels();
            Ok(())
        })
    }
}
