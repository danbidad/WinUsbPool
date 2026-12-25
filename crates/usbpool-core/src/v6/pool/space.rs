//! Slab allocation, capacity accounting, and space statistics.

use super::{lifecycle::store_member_write_speeds, *};

fn kind_number(kind: SlabKind) -> u8 {
    match kind {
        SlabKind::Large => 0,
        SlabKind::Small => 1,
    }
}

pub(super) fn decode_slab(row: &rusqlite::Row<'_>) -> Result<Slab> {
    let k: usize = row.get(2)?;
    let blob: Vec<u8> = row.get(3)?;
    if !(1..=super::super::K_MAX).contains(&k) || blob.len() != k * 4 {
        return Err(invalid("invalid slab membership"));
    }
    let members = blob
        .chunks_exact(4)
        .map(|b| u32::from_le_bytes(b.try_into().unwrap()))
        .collect();
    Ok(Slab {
        slab_id: row.get(0)?,
        kind: match row.get::<_, u8>(1)? {
            0 => SlabKind::Large,
            1 => SlabKind::Small,
            _ => return Err(invalid("unknown stored slab kind")),
        },
        members,
        state: match row.get::<_, u8>(4)? {
            0 => SlabState::Active,
            // Draining, creating and reclaiming are all excluded from placement.
            1..=3 => SlabState::Draining,
            _ => return Err(invalid("unknown stored slab state")),
        },
    })
}

pub(super) fn load_slabs(db: &rusqlite::Connection) -> Result<BTreeMap<u32, Slab>> {
    let mut stmt =
        db.prepare("SELECT slab_id,kind,k,members_blob,state FROM slabs ORDER BY slab_id")?;
    let mut rows = stmt.query([])?;
    let mut slabs = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let slab = decode_slab(row)?;
        slabs.insert(slab.slab_id, slab);
    }
    Ok(slabs)
}

pub(super) fn count_committed_slabs(slabs: &BTreeMap<u32, Slab>) -> BTreeMap<u32, u64> {
    let mut counts = BTreeMap::new();
    for id in slabs.values().flat_map(|slab| &slab.members) {
        *counts.entry(*id).or_default() += 1;
    }
    counts
}

pub(super) struct StoredLayout {
    pub(super) slabs: BTreeMap<u32, Slab>,
    pub(super) masks: BTreeMap<(u32, u8), u128>,
    pub(super) free_rows: VecDeque<(u32, u8)>,
}

impl StoredLayout {
    pub(super) fn load(db: &rusqlite::Connection) -> Result<Self> {
        let slabs = load_slabs(db)?;
        let mut stmt =
            db.prepare("SELECT slab_id,stripe_idx,used_mask,live_clusters FROM stripe_alloc")?;
        let mut rows = stmt.query([])?;
        let mut masks = BTreeMap::new();
        while let Some(row) = rows.next()? {
            let key = (row.get(0)?, row.get(1)?);
            let mask = u128::from_le_bytes(row.get(2)?);
            if mask.count_ones() != row.get::<_, u32>(3)? {
                return Err(invalid(format!(
                    "invalid live cluster count for row {key:?}"
                )));
            }
            masks.insert(key, mask);
        }
        let mut stmt = db.prepare(
            "SELECT slab_id,stripe_idx FROM free_rows ORDER BY freed_tx,slab_id,stripe_idx",
        )?;
        let free_rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            slabs,
            masks,
            free_rows,
        })
    }
}

pub(super) fn change_mask(
    tx: &Transaction<'_>,
    changes: &mut MaskChanges,
    id: u32,
    row: u8,
    bits: u128,
    set: bool,
    seq: u64,
) -> Result<()> {
    let old = meta_db::stripe_mask(tx, id, row)?.unwrap_or(0);
    let new = if set { old | bits } else { old & !bits };
    meta_db::set_stripe_mask(tx, id, row, new)?;
    changes.0.push(((id, row), old, new));
    if new != 0 {
        tx.execute(
            "DELETE FROM free_rows WHERE slab_id=?1 AND stripe_idx=?2",
            params![id, row],
        )?;
    } else if old != 0 {
        tx.execute(
            "INSERT OR IGNORE INTO free_rows VALUES (?1,?2,?3)",
            params![id, row, seq],
        )?;
        tx.execute(
            "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2
             AND (expected_epoch<>0 OR EXISTS(
                 SELECT 1 FROM slabs,pool_state WHERE slab_id=?1 AND kind=1 AND raid_mode=5))",
            params![id, row],
        )?;
    }
    Ok(())
}

pub(super) fn release_runs(
    tx: &Transaction<'_>,
    changes: &mut MaskChanges,
    runs: &[ExtentRun],
    seq: u64,
) -> Result<()> {
    for run in runs {
        let mut first = run.slab_slot_start;
        let mut len = run.physical_len;
        while len != 0 {
            let row = (first / SLOTS_PER_ROW) as u8;
            let slot = first % SLOTS_PER_ROW;
            let count = len.min(SLOTS_PER_ROW - slot);
            let mask = (u128::MAX >> (128 - count)) << slot;
            change_mask(tx, changes, run.slab_id, row, mask, false, seq)?;
            first += count;
            len -= count;
        }
    }
    Ok(())
}

fn placement_disk_space(root: &Path, commitments: Option<&[PathBuf]>) -> io::Result<(u64, u64)> {
    let mut unallocated = 0u64;
    for path in commitments.into_iter().flatten() {
        let expected = super::super::SLAB_BYTES;
        let allocated = match allocated_file_bytes(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        unallocated = unallocated.saturating_add(expected.saturating_sub(allocated));
    }
    let (total, free) = disk_space(root)?;
    Ok((total, free.saturating_sub(unallocated)))
}

#[cfg(windows)]
fn allocated_file_bytes(path: &Path) -> io::Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::{
        Foundation::GetLastError, Storage::FileSystem::GetCompressedFileSizeW,
    };

    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    let mut high = 0;
    // The NUL-terminated path and high-word output are valid for this call.
    let low = unsafe { GetCompressedFileSizeW(path.as_ptr(), &mut high) };
    if low == u32::MAX {
        let error = unsafe { GetLastError() };
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error as i32));
        }
    }
    Ok((u64::from(high) << 32) | u64::from(low))
}

#[cfg(unix)]
fn allocated_file_bytes(path: &Path) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(fs::metadata(path)?.blocks().saturating_mul(512))
}

const SLAB_STATS: &str = "SELECT count(CASE WHEN kind=0 THEN 1 END),
    count(CASE WHEN kind=1 THEN 1 END),COALESCE(sum(k),0)*?1 FROM slabs WHERE state<>2";
const USED_STATS: &str =
    "SELECT COALESCE(sum(CASE WHEN s.kind=0 THEN sa.live_clusters ELSE 0 END),0)*?1,
    COALESCE(sum(CASE WHEN s.kind=1 THEN sa.live_clusters ELSE 0 END),0)*?1
    FROM stripe_alloc sa JOIN slabs s ON s.slab_id=sa.slab_id WHERE s.state<>2";
const LOGICAL_STATS: &str = "SELECT COALESCE(sum(cluster_len),0)*?1 FROM file_extents";
const COMPRESSION_STATS: &str = "SELECT
    COALESCE(sum(CASE WHEN codec<>0 THEN cluster_len ELSE 0 END),0)*?1,
    COALESCE(sum(CASE WHEN codec<>0 THEN physical_len ELSE 0 END),0)*?1,
    COALESCE(sum(CASE WHEN codec<>0 THEN compressed_bytes ELSE 0 END),0)
    FROM file_extents";

fn intent_stats(db: &rusqlite::Connection) -> Result<&'static str> {
    Ok(if meta_db::has_intent_epoch(db)? {
        "SELECT count(*) FROM
    (SELECT DISTINCT slab_id,stripe_idx FROM write_intent_bitmap AS i
     WHERE expected_epoch=0 OR EXISTS (SELECT 1 FROM stripe_alloc AS s
     WHERE s.slab_id=i.slab_id AND s.stripe_idx=i.stripe_idx AND s.live_clusters>0))"
    } else {
        "SELECT count(*) FROM (SELECT DISTINCT slab_id,stripe_idx FROM write_intent_bitmap)"
    })
}

fn compression_stats(
    row: &rusqlite::Row<'_>,
    start: usize,
) -> rusqlite::Result<crate::stats::CompressionStats> {
    Ok(crate::stats::CompressionStats {
        compressed_logical_bytes: row.get(start)?,
        compressed_stored_bytes: row.get(start + 1)?,
        compressed_payload_bytes: row.get(start + 2)?,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::v6) struct DbStats {
    slabs_large: u64,
    slabs_small: u64,
    physical_usb_bytes: u64,
    large_used_bytes: u64,
    small_used_bytes: u64,
    logical_usb_bytes: u64,
    compression: crate::stats::CompressionStats,
    dirty_write_intent_rows: u64,
}

impl DbStats {
    #[cfg(test)]
    pub(in crate::v6) fn oracle(db: &rusqlite::Connection) -> Result<Self> {
        let (slabs_large, slabs_small, physical_usb_bytes) =
            db.query_row(SLAB_STATS, [SLAB_DISK_BYTES], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        let (large_used_bytes, small_used_bytes) =
            db.query_row(USED_STATS, [CLUSTER], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(Self {
            slabs_large,
            slabs_small,
            physical_usb_bytes,
            large_used_bytes,
            small_used_bytes,
            logical_usb_bytes: db.query_row(LOGICAL_STATS, [CLUSTER], |r| r.get(0))?,
            compression: if meta_db::has_extent_columns(db)? {
                db.query_row(COMPRESSION_STATS, [CLUSTER], |r| compression_stats(r, 0))?
            } else {
                Default::default()
            },
            dirty_write_intent_rows: db.query_row(intent_stats(db)?, [], |r| r.get(0))?,
        })
    }

    pub(in crate::v6) fn cached(db: &rusqlite::Connection) -> Result<Self> {
        let (slabs_dirty, intents_dirty) = db
            .prepare_cached("SELECT slabs_dirty,intents_dirty FROM temp.v6_stats")?
            .query_row([], |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)))?;
        if slabs_dirty {
            db.prepare_cached(&format!(
                "UPDATE temp.v6_stats SET slabs_dirty=0,(slabs_large,slabs_small,physical)=({SLAB_STATS}),
                 (large_used,small_used)=({USED_STATS})"
            ))?.execute([1])?;
        }
        if intents_dirty {
            let intents = intent_stats(db)?;
            db.prepare_cached(&format!(
                "UPDATE temp.v6_stats SET intents_dirty=0,intents=({intents})"
            ))?
            .execute([])?;
        }
        Ok(db.prepare_cached(
            "SELECT slabs_large,slabs_small,physical*?1,large_used*?2,small_used*?2,logical*?2,intents,
                    comp_logical*?2,comp_stored*?2,comp_payload
             FROM temp.v6_stats"
        )?.query_row(params![SLAB_DISK_BYTES, CLUSTER], |r| Ok(Self {
            slabs_large: r.get(0)?, slabs_small: r.get(1)?, physical_usb_bytes: r.get(2)?,
            large_used_bytes: r.get(3)?, small_used_bytes: r.get(4)?, logical_usb_bytes: r.get(5)?,
            dirty_write_intent_rows: r.get(6)?,
            compression: compression_stats(r, 7)?,
        }))?)
    }
}

pub(in crate::v6) fn install_stats_cache(db: &MetaDb) -> Result<()> {
    // TEMP triggers share the metadata transaction and its rollback semantics.
    // The cache is local to this connection and never goes into a snapshot.
    let tx = db.connection().unchecked_transaction()?;
    tx.execute_batch(
        "CREATE TEMP TABLE v6_stats (
             slabs_dirty INTEGER DEFAULT 1, intents_dirty INTEGER DEFAULT 1,
             slabs_large INTEGER DEFAULT 0, slabs_small INTEGER DEFAULT 0, physical INTEGER DEFAULT 0,
             large_used INTEGER DEFAULT 0, small_used INTEGER DEFAULT 0,
             logical INTEGER DEFAULT 0, intents INTEGER DEFAULT 0,
             comp_logical INTEGER DEFAULT 0, comp_stored INTEGER DEFAULT 0,
             comp_payload INTEGER DEFAULT 0
         );
         INSERT INTO temp.v6_stats DEFAULT VALUES;"
    )?;
    tx.execute(
        &format!("UPDATE temp.v6_stats SET logical=({LOGICAL_STATS})"),
        [1],
    )?;
    let v8 = meta_db::has_extent_columns(&tx)?;
    if v8 {
        tx.execute(
            &format!("UPDATE temp.v6_stats SET (comp_logical,comp_stored,comp_payload)=({COMPRESSION_STATS})"),
            [1],
        )?;
    }
    for (event, old, new) in [
        ("insert", false, true),
        ("update", true, true),
        ("delete", true, false),
    ] {
        let delta = |value: &dyn Fn(&str) -> String| {
            let before = if old { value("OLD") } else { "0".into() };
            let after = if new { value("NEW") } else { "0".into() };
            format!("{after}-{before}")
        };
        let logical = delta(&|row| format!("{row}.cluster_len"));
        let compressed = |field| {
            if v8 {
                delta(&|row| format!("CASE WHEN {row}.codec<>0 THEN {row}.{field} ELSE 0 END"))
            } else {
                "0".into()
            }
        };
        let comp_logical = compressed("cluster_len");
        let comp_stored = compressed("physical_len");
        let comp_payload = compressed("compressed_bytes");
        let live = |kind| {
            delta(&|row| {
                format!(
                    "CASE WHEN EXISTS (SELECT 1 FROM main.slabs WHERE slab_id={row}.slab_id
                    AND kind={kind} AND state<>2) THEN {row}.live_clusters ELSE 0 END"
                )
            })
        };
        let large = live(0);
        let small = live(1);
        let liveness_changed = match event {
            "insert" => "NEW.live_clusters>0",
            "delete" => "OLD.live_clusters>0",
            _ => {
                "(OLD.live_clusters>0)<>(NEW.live_clusters>0)
                  OR NEW.slab_id<>OLD.slab_id OR NEW.stripe_idx<>OLD.stripe_idx"
            }
        };
        tx.execute_batch(&format!(
            "CREATE TEMP TRIGGER v6_stats_slabs_{event} AFTER {event} ON main.slabs BEGIN
                 UPDATE v6_stats SET slabs_dirty=1 WHERE slabs_dirty=0;
             END;
             CREATE TEMP TRIGGER v6_stats_extents_{event} AFTER {event} ON main.file_extents BEGIN
                 UPDATE v6_stats SET logical=logical+{logical},
                     comp_logical=comp_logical+{comp_logical},comp_stored=comp_stored+{comp_stored},
                     comp_payload=comp_payload+{comp_payload};
             END;
             CREATE TEMP TRIGGER v6_stats_stripes_{event} AFTER {event} ON main.stripe_alloc BEGIN
                 UPDATE v6_stats SET large_used=large_used+{large},small_used=small_used+{small}
                     WHERE slabs_dirty=0;
                 UPDATE v6_stats SET intents_dirty=1 WHERE intents_dirty=0 AND ({liveness_changed});
             END;
             CREATE TEMP TRIGGER v6_stats_intents_{event} AFTER {event} ON main.write_intent_bitmap BEGIN
                 UPDATE v6_stats SET intents_dirty=1 WHERE intents_dirty=0;
             END;"
        ))?;
    }
    tx.commit()?;
    Ok(())
}

impl State {
    pub(super) fn stats_summary(&self) -> Result<PoolStatsSnapshot> {
        self.stats_summary_with_scheduler(self.scheduler.stats())
    }

    fn stats_summary_with_scheduler(
        &self,
        wb: crate::v6::member_spill::SchedulerStats,
    ) -> Result<PoolStatsSnapshot> {
        let DbStats {
            slabs_large,
            slabs_small,
            physical_usb_bytes,
            large_used_bytes,
            small_used_bytes,
            logical_usb_bytes,
            compression,
            dirty_write_intent_rows,
        } = DbStats::cached(self.db.connection())?;
        Ok(PoolStatsSnapshot {
            staged_bytes: {
                self.pending_stage_bytes()?
                    .saturating_add(wb.ram_bytes)
                    .saturating_add(wb.spill_bytes)
            },
            slabs_large,
            slabs_small,
            large_used_bytes,
            small_used_bytes,
            dirty_write_intent_rows,
            compacted_slabs: self.compacted_slabs,
            logical_usb_bytes,
            physical_usb_bytes,
            compression,
            disks: self.flight.disk_stats(self.expected.keys().copied()),
            ..Default::default()
        })
    }

    pub(super) fn reload_allocation_cache(&mut self) -> Result<()> {
        let allocation = StoredLayout::load(self.db.connection())?;
        self.invalidate_capacity();
        self.committed_slabs = count_committed_slabs(&allocation.slabs);
        self.slab_cache = allocation.slabs;
        self.stripe_masks_cache = allocation.masks;
        self.free_rows_fifo = allocation.free_rows;
        self.free_rows_fifo.retain(|&(slab_id, stripe_idx)| {
            let key = RowKey {
                slab_id,
                stripe_idx,
            };
            !self.wb_rows.contains_key(&key)
                && !self.quarantine_rows.contains_key(&key)
                && !self.quarantine_slots.contains_key(&key)
                && !self.admitting_rows.contains(&key)
        });
        self.reload_stage_cleanup()
    }

    pub(crate) fn remove_cached_slab(&mut self, id: u32) {
        if let Some(slab) = self.slab_cache.remove(&id) {
            for id in slab.members {
                let count = self.committed_slabs.get_mut(&id).unwrap();
                *count -= 1;
                if *count == 0 {
                    self.committed_slabs.remove(&id);
                }
            }
        }
        self.invalidate_capacity();
    }

    pub(crate) fn slabs(&self) -> Result<Vec<Slab>> {
        Ok(self.slab_cache.values().cloned().collect())
    }

    pub(crate) fn slab(&self, id: u32) -> Result<Slab> {
        self.slab_cache
            .get(&id)
            .cloned()
            .ok_or_else(|| invalid(format!("unknown slab {id}")))
    }

    pub(super) fn apply_mask_changes(&mut self, changes: MaskChanges) {
        if changes.0.iter().any(|&(_, old, new)| old & !new != 0) {
            self.space_reclaim_gen += 1;
        }
        // The FIFO uses slab and row order to break ties within one commit.
        let mut freed = BTreeSet::new();
        let mut removed = BTreeSet::new();
        for (key, old, new) in changes.0 {
            if self.slab_cache[&key.0].kind == SlabKind::Small {
                self.debit_small_capacity(u64::from((new & !old).count_ones()) * CLUSTER);
            }
            self.stripe_masks_cache.insert(key, new);
            if new != 0 {
                if old == 0 {
                    removed.insert(key);
                }
                freed.remove(&key);
                let released = old & !new;
                if self.cache_mode == CacheMode::WriteBack && released != 0 {
                    let (slab_id, stripe_idx) = key;
                    *self
                        .quarantine_slots
                        .entry(RowKey {
                            slab_id,
                            stripe_idx,
                        })
                        .or_default() |= released;
                    self.update_quarantine_flag();
                }
            } else if old != 0 {
                freed.insert(key);
            }
        }
        if !removed.is_empty() {
            self.free_rows_fifo.retain(|key| !removed.contains(key));
        }
        if self.cache_mode == CacheMode::WriteBack {
            for (slab_id, stripe_idx) in freed {
                let key = RowKey {
                    slab_id,
                    stripe_idx,
                };
                self.debit_small_row(key);
                self.quarantine_slots.remove(&key);
                self.quarantine_row(
                    key,
                    QuarantineEntry {
                        intent_cleared: true,
                        db_synced: false,
                    },
                );
                if self.wb_rows.remove(&key).is_some() {
                    if let Err(error) = self.scheduler.cancel_row(key) {
                        self.remember(&error);
                    }
                }
            }
        } else {
            self.free_rows_fifo.extend(freed);
        }
    }

    fn sparse_commitments(&self) -> BTreeMap<PathBuf, Vec<PathBuf>> {
        let mut paths = BTreeMap::new();
        for slab in self.slab_cache.values() {
            for id in &slab.members {
                if let Some(member) = self.roots.get(id).filter(|_| !self.stale.contains(id)) {
                    let root = &member.location.root;
                    let files: &mut Vec<PathBuf> = paths.entry(root.clone()).or_default();
                    let data = root.join(super::super::DATA_DIR_NAME);
                    files.push(data.join(super::super::slab_bin_name(slab.slab_id)));
                }
            }
        }
        paths
    }

    pub(super) fn refresh_disk_free(&mut self) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.space.refresh_disk_free.inclusive", None);
        let commitments = self.sparse_commitments();
        let mut seen = BTreeSet::new();
        let roots: Vec<_> = self
            .roots
            .values()
            .map(|member| &member.location)
            .filter(|root| !self.stale.contains(&root.member_id) && seen.insert(&root.root))
            .cloned()
            .collect();
        let probe = |root: &MemberRoot| {
            placement_disk_space(&root.root, commitments.get(&root.root).map(Vec::as_slice))
                .map_err(|e| root.error(MemberOp::Space, e))
        };
        let values: Vec<_> = if roots.len() < 2 {
            roots.iter().map(probe).collect()
        } else {
            std::thread::scope(|scope| {
                let workers: Vec<_> = roots
                    .iter()
                    .map(|root| scope.spawn(move || probe(root)))
                    .collect();
                workers
                    .into_iter()
                    .map(|worker| worker.join().unwrap())
                    .collect()
            })
        };
        let mut disk = BTreeMap::new();
        for (root, value) in roots.into_iter().zip(values) {
            let (_, free) = self.observe(value)?;
            disk.insert(root.root, free);
        }
        self.invalidate_capacity();
        self.disk_free_cache = Some((Instant::now(), disk));
        Ok(())
    }

    pub(crate) fn allocator(&mut self) -> Result<SlabAllocator> {
        let _timer = diagnostics::time(&self.timings, "v6.space.allocator.inclusive", None);
        if self
            .disk_free_cache
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= Duration::from_secs(2))
        {
            self.refresh_disk_free()?;
        }
        self.allocator_from_disk_cache()
    }

    pub(super) fn allocator_from_disk_cache(&self) -> Result<SlabAllocator> {
        self.allocator_with_slab_counts(|id| self.committed_slabs.get(&id).copied().unwrap_or(0))
    }

    #[cfg(test)]
    pub(super) fn allocator_from_disk_cache_oracle(&self) -> Result<SlabAllocator> {
        self.allocator_with_slab_counts(|id| {
            self.slab_cache
                .values()
                .filter(|s| s.members.contains(&id))
                .count() as u64
        })
    }

    fn allocator_with_slab_counts(&self, count: impl Fn(u32) -> u64) -> Result<SlabAllocator> {
        let disk = &self.disk_free_cache.as_ref().unwrap().1;
        let speeds = self.io.member_write_speeds();
        let mut capacities = Vec::new();
        for (&id, &(_, _, capacity)) in &self.expected {
            let quota = self.config.member_quota(id);
            let capacity = capacity.min(quota.unwrap_or(u64::MAX));
            let root = self.roots.get(&id);
            let online = root.is_some() && !self.stale.contains(&id);
            let available = root
                .filter(|_| online)
                .and_then(|r| disk.get(&r.location.root))
                .copied()
                .unwrap_or(0);
            capacities.push(MemberCapacity {
                member_id: id,
                hub_id: root.and_then(|r| r.hub_id),
                write_speed_kib_s: speeds.get(&id).copied(),
                capacity_bytes: capacity,
                available_bytes: available,
                committed_slabs: count(id),
                reserve_bytes: crate::common::durable_fs::reserved(capacity, self.reserve_percent),
                quota_bytes: quota,
                online,
            });
        }
        self.apply_placement_eligibility(&mut capacities);
        let mut allocator = SlabAllocator::new(self.config.raid_mode, capacities)?;
        allocator.set_hub_limits(self.limiter.limits_snapshot());
        for slab in self.slab_cache.values() {
            let mut masks = [0; SLAB_STRIPES];
            for (&(_, row), &mask) in self
                .stripe_masks_cache
                .range((slab.slab_id, 0)..=(slab.slab_id, u8::MAX))
            {
                *masks
                    .get_mut(row as usize)
                    .ok_or_else(|| invalid("row outside slab"))? = mask;
            }
            allocator.load_slab(slab.clone(), &masks)?;
        }
        allocator.order_free_rows(self.free_rows_fifo.clone());
        allocator.exclude_rows(
            self.wb_rows
                .keys()
                .chain(self.quarantine_rows.keys())
                .chain(self.wb_reserved.keys())
                .chain(&self.admitting_rows)
                .map(|key| (key.slab_id, key.stripe_idx)),
        );
        allocator.exclude_slots(
            self.quarantine_slots
                .iter()
                .map(|(key, &mask)| ((key.slab_id, key.stripe_idx), mask)),
        );
        Ok(allocator)
    }

    pub(super) fn placement_members(&self) -> BTreeSet<u32> {
        let mut accepted = Vec::new();
        let mut eligible = BTreeSet::new();
        for (&id, member) in &self.roots {
            if self.stale.contains(&id) || self.scheduler.is_stale(id) {
                continue;
            }
            if self.config.raid_mode == RaidMode::Raid5 {
                let overrides_len = self.device_identities.len();
                let identity = {
                    let mut cache = self.resolved_identities.borrow_mut();
                    match cache.get(&id) {
                        Some((cached_root, cached_len, cached_id))
                            if *cached_len == overrides_len
                                && cached_root == &member.location.root =>
                        {
                            cached_id.clone()
                        }
                        _ => {
                            let resolved = crate::device_id::resolve_member_identity(
                                &member.location.root,
                                &self.device_identities,
                            );
                            cache.insert(
                                id,
                                (
                                    member.location.root.clone(),
                                    overrides_len,
                                    resolved.clone(),
                                ),
                            );
                            resolved
                        }
                    }
                };
                if !identity.is_verified()
                    || !accepted.iter().all(|peer| identity.is_independent_of(peer))
                {
                    continue;
                }
                accepted.push(identity);
            }
            eligible.insert(id);
        }
        eligible
    }

    fn apply_placement_eligibility(&self, capacities: &mut [MemberCapacity]) {
        let eligible = self.placement_members();
        let speeds = self.io.member_write_speeds();
        for cap in capacities {
            cap.online = eligible.contains(&cap.member_id);
            cap.write_speed_kib_s = speeds.get(&cap.member_id).copied();
        }
    }

    fn max_existing_slab_id(&self) -> Result<Option<u32>> {
        let mut max_id: Option<u32> = None;
        for (&member_id, member) in &self.roots {
            let data_dir = member.location.root.join(super::super::DATA_DIR_NAME);
            let entries = match fs::read_dir(&data_dir) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(member
                        .location
                        .format_error(MemberOp::Probe, PoolError::Io(error)));
                }
            };
            for entry in entries {
                let entry = entry.map_err(|error| {
                    member
                        .location
                        .format_error(MemberOp::Probe, PoolError::Io(error))
                })?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                if let Some(id) = super::super::parse_slab_file_id(name) {
                    max_id = Some(max_id.map_or(id, |current| current.max(id)));
                }
            }
            let _ = member_id;
        }
        Ok(max_id)
    }

    pub(super) fn advance_next_slab_id_past_existing(&mut self) -> Result<()> {
        let Some(max_id) = self.max_existing_slab_id()? else {
            return Ok(());
        };
        let next_min = max_id
            .checked_add(1)
            .ok_or_else(|| invalid("slab id space exhausted"))?;
        let current: u32 = self.db.connection().query_row(
            "SELECT next_slab_id FROM pool_state WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if next_min > current {
            self.commit(|tx| {
                tx.execute(
                    "UPDATE pool_state SET next_slab_id=?1 WHERE id=1",
                    [next_min],
                )?;
                Ok(())
            })?;
        }
        Ok(())
    }

    pub(super) fn ensure_slab_id_unused(&mut self, slab: &Slab) -> Result<()> {
        for &id in &slab.members {
            let Some(member) = self.roots.get(&id) else {
                return Err(self.member_failure(
                    id,
                    MemberOp::Write,
                    "member offline while creating slab".into(),
                ));
            };
            let data_dir = member.location.root.join(super::super::DATA_DIR_NAME);
            let path = data_dir.join(super::super::slab_bin_name(slab.slab_id));
            match path.try_exists() {
                Ok(true) => {
                    return Err(member.location.format_error(
                        MemberOp::Write,
                        PoolError::Io(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            format!("slab file already exists: {}", path.display()),
                        )),
                    ));
                }
                Ok(false) => {}
                Err(error) => {
                    return Err(member
                        .location
                        .format_error(MemberOp::Probe, PoolError::Io(error)));
                }
            }
        }
        Ok(())
    }

    pub(super) fn create_slab(
        &mut self,
        allocator: &mut SlabAllocator,
        kind: SlabKind,
    ) -> Result<Slab> {
        let (io, slab) = self.begin_create_slab(allocator, kind)?;
        let results = io.ensure_slab_members(slab.members.iter().copied(), slab.slab_id, true);
        self.complete_creating(&slab, true, results)?;
        Ok(slab)
    }

    pub(super) fn begin_create_slab(
        &mut self,
        allocator: &mut SlabAllocator,
        kind: SlabKind,
    ) -> Result<(Arc<SlabIoRuntime>, Slab)> {
        self.begin_create_slab_with_placement(allocator, kind, false)
    }

    pub(super) fn begin_create_slab_with_placement(
        &mut self,
        allocator: &mut SlabAllocator,
        kind: SlabKind,
        healthy_only: bool,
    ) -> Result<(Arc<SlabIoRuntime>, Slab)> {
        self.begin_create_slab_for_placement(allocator, kind, healthy_only, None)
    }

    pub(super) fn begin_create_slab_excluding(
        &mut self,
        abandoned: u32,
        excluded: &BTreeSet<u32>,
    ) -> Result<(Arc<SlabIoRuntime>, Slab)> {
        // The current cache accounts for the first slab. A refresh could wait
        // on the very member this allocation needs to bypass.
        if self.disk_free_cache.is_none() {
            return Err(PoolError::OutOfSpace(
                "no cached capacity for slab replacement".into(),
            ));
        }
        let mut allocator = self.allocator_from_disk_cache()?;
        self.begin_create_slab_for_placement(
            &mut allocator,
            SlabKind::Large,
            false,
            Some((abandoned, excluded)),
        )
    }

    fn begin_create_slab_for_placement(
        &mut self,
        allocator: &mut SlabAllocator,
        kind: SlabKind,
        healthy_only: bool,
        replacement: Option<(u32, &BTreeSet<u32>)>,
    ) -> Result<(Arc<SlabIoRuntime>, Slab)> {
        let id = self.db.connection().query_row(
            "SELECT next_slab_id FROM pool_state WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if replacement.is_none() {
            self.probe_roots();
        }
        self.check_write_members()?;
        let excluded = replacement.map(|(_, members)| members);
        let speeds = self.io.member_write_speeds();
        self.apply_placement_eligibility(allocator.members_mut());
        let mut slab =
            match self.allocate_slab_with_placement(allocator, id, kind, healthy_only, excluded) {
                Ok(slab) => slab,
                Err(PoolError::OutOfSpace(_)) if replacement.is_none() => {
                    self.refresh_disk_free()?;
                    let disk = &self.disk_free_cache.as_ref().unwrap().1;
                    for capacity in allocator.members_mut() {
                        capacity.available_bytes = self
                            .roots
                            .get(&capacity.member_id)
                            .and_then(|member| disk.get(&member.location.root))
                            .copied()
                            .unwrap_or(0);
                    }
                    self.apply_placement_eligibility(allocator.members_mut());
                    self.allocate_slab_with_placement(allocator, id, kind, healthy_only, excluded)?
                }
                Err(error) => return Err(error),
            };
        if kind == SlabKind::Large {
            let pending = self.pending_write_bytes(None, None)?;
            if allocator.small_writable_bytes() < pending {
                let promised_space = || {
                    PoolError::OutOfSpace(
                        "large slab would consume space promised to small writes".into(),
                    )
                };
                if !self.has_quarantine() {
                    return Err(promised_space());
                }
                self.sync_meta_wal_and_release_quarantine()?;
                let mut retry = if replacement.is_some() {
                    self.allocator_from_disk_cache()?
                } else {
                    self.allocator()?
                };
                let retry_slab = self.allocate_slab_with_placement(
                    &mut retry,
                    id,
                    kind,
                    healthy_only,
                    excluded,
                )?;
                if retry.small_writable_bytes() < pending {
                    return Err(promised_space());
                }
                *allocator = retry;
                slab = retry_slab;
            }
        }
        self.ensure_slab_id_unused(&slab)?;
        let members: Vec<_> = slab
            .members
            .iter()
            .flat_map(|id| id.to_le_bytes())
            .collect();
        self.commit(|tx| {
            if let Some((abandoned, _)) = replacement {
                let changed = tx.execute(
                    "UPDATE slabs SET state=3 WHERE slab_id=?1 AND state=2",
                    [abandoned],
                )?;
                if changed != 1 {
                    return Err(invalid("slab replacement requires a Creating slab"));
                }
            }
            tx.execute(
                "UPDATE pool_state SET next_slab_id=next_slab_id+1 WHERE id=1",
                [],
            )?;
            tx.execute(
                "INSERT INTO slabs VALUES (?1,?2,?3,?4,2)",
                params![id, kind_number(kind), slab.members.len(), members],
            )?;
            store_member_write_speeds(tx, &speeds)
        })?;
        if let Some((abandoned, _)) = replacement {
            // Like ordinary reclaim, state=3 maps to Draining in the placement cache.
            self.slab_cache.get_mut(&abandoned).unwrap().state = SlabState::Draining;
        }
        // Test fixtures can refresh the slab map from SQL at commit time.
        self.remove_cached_slab(id);
        for &id in &slab.members {
            *self.committed_slabs.entry(id).or_default() += 1;
        }
        self.slab_cache.insert(
            id,
            Slab {
                state: SlabState::Draining,
                ..slab.clone()
            },
        );
        if let Some((_, disk)) = &mut self.disk_free_cache {
            for id in &slab.members {
                if let Some(free) = disk.get_mut(&self.roots[id].location.root) {
                    *free = free.saturating_sub(SLAB_DISK_BYTES);
                }
            }
        }
        self.check_creating_members(&slab)?;
        Ok((Arc::clone(&self.io), slab))
    }

    fn allocate_slab_with_placement(
        &self,
        allocator: &mut SlabAllocator,
        id: u32,
        kind: SlabKind,
        healthy_only: bool,
        excluded: Option<&BTreeSet<u32>>,
    ) -> Result<Slab> {
        let allocate = |allocator: &mut SlabAllocator, stragglers: &BTreeSet<u32>| {
            self.apply_placement_eligibility(allocator.members_mut());
            for member in allocator.members_mut() {
                member.online &= !stragglers.contains(&member.member_id)
                    && excluded.is_none_or(|ids| !ids.contains(&member.member_id));
            }
            let result = allocator.allocate_slab(id, kind);
            self.apply_placement_eligibility(allocator.members_mut());
            result
        };
        if self.wb_enabled() || healthy_only {
            let stragglers = self.scheduler.straggler_members();
            if !stragglers.is_empty() || healthy_only {
                let result = allocate(allocator, &stragglers);
                if healthy_only || !matches!(result, Err(PoolError::OutOfSpace(_))) {
                    return result;
                }
            }
        }
        allocate(allocator, &BTreeSet::new())
    }

    fn check_creating_members(&mut self, slab: &Slab) -> Result<()> {
        for &id in &slab.members {
            if !self.roots.contains_key(&id) {
                return Err(self.member_failure(
                    id,
                    MemberOp::Write,
                    "member offline while creating slab".into(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn finish_creating(&mut self, slab: &Slab, create_new: bool) -> Result<()> {
        self.check_creating_members(slab)?;
        let results =
            self.io
                .ensure_slab_members(slab.members.iter().copied(), slab.slab_id, create_new);
        self.complete_creating(slab, create_new, results)
    }

    pub(super) fn complete_creating(
        &mut self,
        slab: &Slab,
        create_new: bool,
        results: Vec<Result<()>>,
    ) -> Result<()> {
        if create_new {
            let any_already_exists = results.iter().any(|res| {
                matches!(res, Err(PoolError::MemberIo { source, .. }) if source.kind() == io::ErrorKind::AlreadyExists)
            });
            let any_succeeded = results.iter().any(Result::is_ok);
            if any_already_exists && !any_succeeded {
                self.commit(|tx| {
                    tx.execute(
                        "DELETE FROM slabs WHERE slab_id=?1 AND state=2",
                        [slab.slab_id],
                    )?;
                    Ok(())
                })?;
                self.remove_cached_slab(slab.slab_id);
            }
        }
        self.observe_member_results(results)?;
        let seq = self.next_tx()?;
        self.commit(|tx| {
            tx.execute("UPDATE slabs SET state=0 WHERE slab_id=?1", [slab.slab_id])?;
            for row in 0..SLAB_STRIPES as u8 {
                tx.execute(
                    "INSERT OR IGNORE INTO free_rows VALUES (?1,?2,?3)",
                    params![slab.slab_id, row, seq],
                )?;
            }
            Ok(())
        })?;
        self.invalidate_capacity();
        self.slab_cache.get_mut(&slab.slab_id).unwrap().state = SlabState::Active;
        self.space_reclaim_gen += 1;
        self.free_rows_fifo
            .extend((0..SLAB_STRIPES as u8).map(|row| (slab.slab_id, row)));
        Ok(())
    }

    pub(crate) fn invalidate_capacity(&mut self) {
        self.conservative_small_writable = None;
    }

    fn debit_small_capacity(&mut self, bytes: u64) {
        if let Some(writable) = &mut self.conservative_small_writable {
            *writable = writable.saturating_sub(bytes);
        }
    }

    pub(super) fn debit_small_row(&mut self, key: RowKey) {
        if let Some(slab) = self
            .slab_cache
            .get(&key.slab_id)
            .filter(|s| s.kind == SlabKind::Small)
        {
            self.debit_small_capacity(slab.row_clusters(self.config.raid_mode) as u64 * CLUSTER);
        }
    }

    #[cfg(test)]
    pub(super) fn allocate_wb_fresh_row(&mut self, kind: SlabKind) -> Result<RowKey> {
        if let Some(key) = self.find_wb_fresh_row(kind)? {
            return Ok(key);
        }
        let mut allocator = self.allocator()?;
        let slab = self.create_slab(&mut allocator, kind)?;
        Ok(RowKey {
            slab_id: slab.slab_id,
            stripe_idx: 0,
        })
    }

    pub(super) fn find_wb_fresh_row(&mut self, kind: SlabKind) -> Result<Option<RowKey>> {
        if let Some(&key) = self
            .wb_reserved
            .keys()
            .find(|&&key| self.valid_wb_reservation(key, kind))
        {
            return Ok(Some(key));
        }
        let eligible = self.placement_members();
        if let Some(key) = self.free_wb_row(kind, &eligible) {
            return Ok(Some(key));
        }
        if self.has_placeable_quarantined_row(kind, &eligible) {
            self.sync_meta_wal_and_release_quarantine()?;
            return Ok(self.free_wb_row(kind, &eligible));
        }
        Ok(None)
    }

    fn free_wb_row(&self, kind: SlabKind, eligible: &BTreeSet<u32>) -> Option<RowKey> {
        self.free_rows_fifo
            .iter()
            .map(|&(slab_id, stripe_idx)| RowKey {
                slab_id,
                stripe_idx,
            })
            .find(|&key| !self.general_busy_row(key) && self.row_placeable(key, kind, eligible))
    }

    pub(super) fn has_placeable_quarantined_row(
        &self,
        kind: SlabKind,
        eligible: &BTreeSet<u32>,
    ) -> bool {
        self.quarantine_rows.iter().any(|(&key, entry)| {
            entry.intent_cleared
                && !self.scheduler.has_pending_row(key)
                && self.row_placeable(key, kind, eligible)
        })
    }

    fn row_placeable(&self, key: RowKey, kind: SlabKind, eligible: &BTreeSet<u32>) -> bool {
        self.slab_cache.get(&key.slab_id).is_some_and(|slab| {
            slab.kind == kind
                && slab.state == SlabState::Active
                && slab.members.iter().all(|id| eligible.contains(id))
        })
    }

    pub(crate) fn allocate_small(
        &mut self,
        allocator: &mut SlabAllocator,
        allow_new: bool,
    ) -> Result<Address> {
        let slot = match allocator.allocate_clusters(SlabKind::Small, 1) {
            Ok(slot) => slot,
            Err(PoolError::OutOfSpace(_)) if allow_new => {
                self.create_slab(allocator, SlabKind::Small)?;
                allocator.allocate_clusters(SlabKind::Small, 1)?
            }
            Err(error) => return Err(error),
        };
        Ok(Address {
            slab: slot.slab_id,
            row: slot.stripe_idx,
            slot: slot.cluster_mask.trailing_zeros() as u8,
        })
    }

    fn active_disk_roots(&self) -> BTreeMap<u32, PathBuf> {
        self.roots
            .iter()
            .filter(|(id, _)| !self.stale.contains(id))
            .map(|(&id, member)| (id, member.location.root.clone()))
            .collect()
    }

    pub(super) fn consume_reservation(&self, file: u64, offset: u64, len: usize) {
        if len != 0 {
            self.reservations.lock().unwrap().consume(
                file,
                offset / CLUSTER..(offset + len as u64).div_ceil(CLUSTER),
            );
        }
    }

    pub(super) fn pending_write_bytes(
        &self,
        except: Option<u64>,
        requested: Option<(Option<u64>, &[Range<u64>])>,
    ) -> Result<u64> {
        let _timer = diagnostics::time(&self.timings, "v6.space.pending_write_bytes", None);
        let mut pending = BTreeMap::<u64, Vec<Range<u64>>>::new();
        self.stage.append_cluster_ranges(&mut pending);
        for file in self.streams.ids() {
            let stream = self.streams.get(file).unwrap();
            let end = stream.offset + stream.bytes.len() as u64;
            let start = stream.offset.max(stream.staged_until);
            if start < end {
                let bytes = &stream.bytes[(start - stream.offset) as usize..];
                let mut offset = start;
                let mut bytes = bytes;
                while !bytes.is_empty() {
                    let len = (CLUSTER_SIZE - (offset % CLUSTER) as usize).min(bytes.len());
                    if bytes[..len].iter().any(|&byte| byte != 0) {
                        let logical = offset / CLUSTER;
                        pending.entry(file).or_default().push(logical..logical + 1);
                    }
                    offset += len as u64;
                    bytes = &bytes[len..];
                }
            }
        }
        let mut anonymous = 0u64;
        let mut add = |file, ranges: &[Range<u64>]| {
            if let Some(file) = file {
                pending.entry(file).or_default().extend_from_slice(ranges);
            } else {
                for range in ranges {
                    anonymous = anonymous.saturating_add(range.end - range.start);
                }
            }
        };
        for (&id, entry) in &self.reservations.lock().unwrap().entries {
            if Some(id) != except {
                add(entry.file, &entry.ranges);
            }
        }
        if let Some((file, ranges)) = requested {
            add(file, ranges);
        }
        let mut clusters = anonymous;
        let mut charged_compressed_cus = HashSet::new();
        for (file, mut ranges) in pending {
            let extent_free =
                self.extent_free_files.contains(&file) && !self.wb_extents.contains_key(&file);
            if !extent_free
                && !self.nodes.borrow().by_id.contains_key(&file)
                && meta_db::get_node(self.db.connection(), file)?.is_none()
            {
                continue;
            }
            ranges.retain(|range| range.start < range.end);
            ranges.sort_unstable_by_key(|range| range.start);
            let mut normalized: Vec<Range<u64>> = Vec::new();
            for range in ranges {
                if let Some(last) = normalized.last_mut().filter(|last| range.start <= last.end) {
                    last.end = last.end.max(range.end);
                } else {
                    normalized.push(range);
                }
            }
            let mut remaining = normalized.as_slice();
            while let Some(first) = remaining.first() {
                let mut count = 1;
                let mut span_end = first.end;
                while let Some(next) = remaining
                    .get(count)
                    .filter(|next| next.start - span_end <= 64)
                {
                    span_end = next.end;
                    count += 1;
                }
                let mut runs = if extent_free {
                    Vec::new()
                } else {
                    meta_db::extents_overlapping(self.db.connection(), file, first.start, span_end)?
                };
                if let Some(buffered) = self.wb_extents.get(&file) {
                    runs.extend(
                        buffered
                            .range(..first.start)
                            .next_back()
                            .map(|(_, &run)| run),
                    );
                    runs.extend(buffered.range(first.start..span_end).map(|(_, &run)| run));
                }
                runs.sort_unstable_by_key(|run| run.logical_cluster);
                for range in &remaining[..count] {
                    let mut first = range.start;
                    for run in &runs {
                        if run.logical_cluster >= range.end {
                            break;
                        }
                        let run_end = run.end()?;
                        if run_end <= range.start {
                            continue;
                        }
                        if run.is_compressed()
                            && charged_compressed_cus.insert((file, run.logical_cluster))
                        {
                            clusters = clusters.saturating_add(u64::from(run.cluster_len));
                        }
                        if run_end > first {
                            clusters =
                                clusters.saturating_add(run.logical_cluster.saturating_sub(first));
                            first = run_end;
                        }
                    }
                    clusters = clusters.saturating_add(range.end.saturating_sub(first));
                }
                remaining = &remaining[count..];
            }
        }
        Ok(clusters.saturating_mul(CLUSTER))
    }

    pub(super) fn small_writable_cached(&mut self, requested: u64) -> Result<u64> {
        if self
            .disk_free_cache
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= Duration::from_secs(2))
        {
            self.refresh_disk_free()?;
        }
        if let Some(bytes) = self
            .conservative_small_writable
            .filter(|&bytes| requested <= bytes)
        {
            return Ok(bytes);
        }
        let mut bytes = self.allocator_from_disk_cache()?.small_writable_bytes();
        // Seed with occupied WB rows and unused WB intent reservations both excluded.
        // Row transitions debit this bound. Freed space is credited on the next
        // exact calculation, and placement changes invalidate the bound outright.
        self.conservative_small_writable = Some(bytes);
        if self.wb_enabled() {
            for key in self
                .wb_reserved
                .keys()
                .copied()
                .filter(|&key| self.valid_wb_reservation(key, SlabKind::Small))
            {
                bytes = bytes.saturating_add(
                    self.slab_cache[&key.slab_id].row_clusters(self.config.raid_mode) as u64
                        * CLUSTER,
                );
            }
        }
        Ok(bytes)
    }

    pub(super) fn has_any_compressed_extents(&self) -> Result<bool> {
        if self.wb_rows.has_compressed() {
            return Ok(true);
        }
        Ok(self
            .db
            .connection()
            .prepare_cached("SELECT comp_logical>0 FROM temp.v6_stats")?
            .query_row([], |row| row.get(0))?)
    }

    pub(super) fn ensure_write_space(
        &mut self,
        file: Option<u64>,
        except: Option<u64>,
        ranges: &[Range<u64>],
    ) -> Result<()> {
        let _timer = diagnostics::time(&self.timings, "v6.space.ensure_write_space", None);
        let upper_raw = self.stage.used_bytes()?.saturating_add(
            self.streams
                .unstaged_clusters_upper_bound()
                .saturating_add(
                    self.reservations
                        .lock()
                        .unwrap()
                        .total_clusters_except(except),
                )
                .saturating_add(ranges.iter().fold(0u64, |sum, range| {
                    sum.saturating_add(range.end - range.start)
                }))
                .saturating_mul(CLUSTER),
        );
        // The mount reservation also covers any compressed mappings that might
        // inflate pending COW ranges. It lets us bound them without querying SQL.
        let fast_upper = if self.decoder_reserved {
            upper_raw.checked_mul(super::super::STRIPE_CLUSTERS as u64)
        } else {
            Some(upper_raw)
        };
        if let Some(upper) = fast_upper {
            if upper <= self.small_writable_cached(upper)? {
                return Ok(());
            }
        }
        let requested = self.pending_write_bytes(except, Some((file, ranges)))?;
        let writable = self.small_writable_cached(requested)?;
        if requested <= writable || requested <= self.pending_write_bytes(except, None)? {
            return Ok(());
        }
        if self.has_quarantine() {
            self.sync_meta_wal_and_release_quarantine()?;
            if requested <= self.small_writable_cached(requested)? {
                return Ok(());
            }
        }
        self.refresh_disk_free()?;
        if requested <= self.small_writable_cached(requested)? {
            return Ok(());
        }
        Err(PoolError::OutOfSpace(
            "insufficient placement capacity for write".into(),
        ))
    }

    fn volume_space(&self) -> Result<VolumeSpace> {
        let mut allocator = self.allocator_from_disk_cache()?;
        let stat = allocator.statfs();
        let mut members = Vec::new();
        let mut total = 0u64;
        let mut free = 0u64;
        let mut reserved = 0u64;
        for cap in allocator.members_mut() {
            let root = self
                .nearby
                .get(&cap.member_id)
                .map_or_else(PathBuf::new, |m| m.location.root.clone());
            let usable_free = cap.free_slabs().saturating_mul(SLAB_DISK_BYTES);
            let usable_total = cap.capacity_bytes.saturating_sub(cap.reserve_bytes);
            let free_bytes = match cap.quota_bytes {
                Some(_) => cap.available_bytes.min(
                    cap.capacity_bytes
                        .saturating_sub(cap.committed_slabs.saturating_mul(SLAB_DISK_BYTES)),
                ),
                None => cap.available_bytes,
            };
            total = total.saturating_add(usable_total);
            reserved = reserved.saturating_add(cap.reserve_bytes);
            free = free.saturating_add(usable_free);
            members.push(MemberSpace {
                member_id: cap.member_id,
                state: crate::MemberState::Active,
                root,
                total_bytes: cap.capacity_bytes,
                free_bytes,
                reserved_bytes: cap.reserve_bytes,
                usable_total_bytes: usable_total,
                usable_free_bytes: usable_free,
            });
        }
        let staged = self.pending_write_bytes(None, None)?;
        let available = stat.effective_free_bytes.saturating_sub(staged);
        Ok(VolumeSpace {
            effective_total_bytes: stat.effective_total_bytes,
            effective_free_bytes: available,
            theoretical_free_bytes: stat.effective_free_bytes,
            reserved_write_bytes: staged,
            physical_reserved_write_bytes: staged.saturating_mul(
                if self.config.raid_mode == RaidMode::Raid5 {
                    2
                } else {
                    1
                },
            ),
            small_writable_bytes: stat.small_writable_bytes,
            large_writable_bytes: stat.large_writable_bytes,
            conservative_writable_bytes: available,
            physical_usable_total_bytes: total,
            physical_usable_free_bytes: free,
            reserved_total_bytes: reserved,
            members,
        })
    }
}

impl V6Pool {
    pub fn reserve_percent(&self) -> u8 {
        self.with(|s| Ok(s.reserve_percent)).unwrap_or(0)
    }

    pub fn set_reserve_percent(&self, percent: u8, persist: bool) -> Result<()> {
        if percent > 50 {
            return Err(PoolError::InvalidConfig(
                "reserve percent must be 0 through 50".into(),
            ));
        }
        self.with(|s| {
            if persist {
                s.writable()?;
                let changed = s.commit_meta_full(s.tx_seq, |tx| {
                    let raw: String =
                        tx.query_row("SELECT config_json FROM pool_state WHERE id=1", [], |row| {
                            row.get(0)
                        })?;
                    let mut config: serde_json::Value = serde_json::from_str(&raw)?;
                    if config["reserve_percent"].as_u64() == Some(u64::from(percent)) {
                        return Ok(false);
                    }
                    config["reserve_percent"] = percent.into();
                    tx.execute(
                        "UPDATE pool_state SET config_json=?1 WHERE id=1",
                        [config.to_string()],
                    )?;
                    Ok(true)
                })?;
                if changed {
                    s.backed_up_tx = None;
                }
            }
            s.invalidate_capacity();
            if s.reserve_percent != percent {
                s.reserve_percent = percent;
                s.publish_health_summary();
            }
            Ok(())
        })
    }

    pub(crate) fn stats(&self) -> Result<PoolStatsSnapshot> {
        let _drain = self.inner.lock_drain("stats");
        self.inner.flush_queued_rows_locked("stats")?;
        self.inner.wait_wb_usb()?;
        let files = self.with(|s| Ok(s.wb_sealed_tails.iter().copied().collect::<Vec<_>>()))?;
        for file in files {
            self.inner.drain_locked(Some(file), "stats")?;
            self.with(|s| {
                if !s.stage.has_file(file) {
                    s.wb_sealed_tails.remove(&file);
                }
                Ok(())
            })?;
        }
        self.with(|s| {
            s.reap_inflight()?;
            s.stats_summary()
        })
    }

    pub(crate) fn refresh_stats_summary_nonblocking(&self) {
        let Ok(guard) = self.inner.state.try_lock() else {
            return;
        };
        let Some(state) = guard.as_ref() else {
            return;
        };
        let Some(wb) = state.scheduler.try_stats() else {
            return;
        };
        let snapshot = state
            .stats_summary_with_scheduler(wb)
            .unwrap_or_else(|error| PoolStatsSnapshot {
                stats_incomplete: true,
                last_stats_error: Some(error.to_string()),
                ..Default::default()
            });
        self.inner.summary.write().unwrap().stats_snapshot = snapshot;
    }

    pub(crate) fn stats_nonblocking(&self) -> Result<PoolStatsSnapshot> {
        Ok(self.with_summary(|summary| summary.stats_snapshot.clone()))
    }

    pub(crate) fn reserve_write_space(
        &self,
        file: Option<u64>,
        previous: Option<&SpaceReservationGuard>,
        additional: u64,
    ) -> Result<SpaceReservationGuard> {
        self.with(|state| {
            state.can_write()?;
            let previous_id = previous.map(|guard| guard.id);
            let file = if let Some(guard) = previous {
                if !guard.ledger.ptr_eq(&Arc::downgrade(&state.reservations)) {
                    return Err(invalid("reservation belongs to another pool"));
                }
                state.reservations.lock().unwrap().entries[&guard.id].file
            } else {
                file
            };
            let offset = file
                .map(|id| state.require_file(id).map(|node| node.size))
                .transpose()?
                .unwrap_or(0);
            let end = offset
                .checked_add(additional)
                .filter(|&end| end <= SQLITE_END)
                .ok_or_else(|| PoolError::OutOfSpace("reservation range is too large".into()))?;
            let ranges = if additional == 0 {
                Vec::new()
            } else {
                vec![offset / CLUSTER..end.div_ceil(CLUSTER)]
            };
            state.ensure_write_space(file, previous_id, &ranges)?;
            let physical_bytes = ranges
                .iter()
                .map(|r| (r.end - r.start) * CLUSTER)
                .sum::<u64>()
                .saturating_mul(if state.config.raid_mode == RaidMode::Raid5 {
                    2
                } else {
                    1
                });
            let mut ledger = state.reservations.lock().unwrap();
            let id = ledger.next_id;
            ledger.next_id += 1;
            if let Some(previous) = previous_id {
                ledger.remove(previous);
            }
            ledger.insert(id, SpaceReservation { file, ranges });
            Ok(SpaceReservationGuard {
                ledger: Arc::downgrade(&state.reservations),
                id,
                logical_bytes: additional,
                physical_bytes,
            })
        })
    }

    pub fn volume_space(&self) -> Result<VolumeSpace> {
        self.volume_space_snapshot(Duration::ZERO)
    }

    pub(crate) fn volume_space_snapshot(&self, refresh: Duration) -> Result<VolumeSpace> {
        if refresh != Duration::ZERO {
            let cached = self.with(|state| {
                if state
                    .disk_free_cache
                    .as_ref()
                    .is_some_and(|(at, _)| at.elapsed() <= refresh)
                {
                    state.volume_space().map(Some)
                } else {
                    Ok(None)
                }
            })?;
            if let Some(space) = cached {
                return Ok(space);
            }
        }
        let _timer = diagnostics::time(&self.inner.timings, "v6.space.volume.inclusive", None);
        loop {
            let (roots, previous_cache, commitments) = self.with(|state| {
                Ok((
                    state.active_disk_roots(),
                    state.disk_free_cache.clone(),
                    state.sparse_commitments(),
                ))
            })?;
            let mut spaces = BTreeMap::new();
            for root in roots.values() {
                spaces.entry(root.clone()).or_insert_with(|| {
                    placement_disk_space(root, commitments.get(root).map(Vec::as_slice))
                });
            }
            let space = self.with(|state| {
                // Do not replace free space debited by a concurrent slab reservation.
                if state.active_disk_roots() != roots
                    || state.disk_free_cache != previous_cache
                    || state.sparse_commitments() != commitments
                {
                    return Ok(None);
                }
                let mut disk = BTreeMap::new();
                for (id, root) in roots {
                    if let Some(space) = spaces.remove(&root) {
                        let result = space.map_err(|error| {
                            state.roots[&id].location.error(MemberOp::Space, error)
                        });
                        let (_, free) = state.observe(result)?;
                        disk.insert(root, free);
                    }
                }
                state.invalidate_capacity();
                state.disk_free_cache = Some((Instant::now(), disk));
                state.volume_space().map(Some)
            })?;
            if let Some(space) = space {
                return Ok(space);
            }
        }
    }
}
