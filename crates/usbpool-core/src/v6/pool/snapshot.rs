//! Metadata snapshot backup, validation, and restoration.

use crate::v6::slab_io::{member_op_gated, write_atomic_gated, HubOpKind};

use super::{
    lifecycle::{
        block_setting, io_runtime, raid_number, UsbEvidence, EVIDENCE_KEY, REPLACEMENT_KEY,
    },
    read::row_lost_ranges,
    space::{decode_slab, StoredLayout},
    *,
};

/// Stage and validate a USB snapshot before publishing it over local state.
pub(crate) fn restore_snapshot(
    dir: &Path,
    nearby: &BTreeMap<u32, SlabMember>,
    blocks: &BTreeMap<u32, SuperblockV6>,
    missing_members: &[u32],
    options: &crate::RebuildOptions,
    limiter: Arc<HubWriteLimiter>,
    flight: Arc<IoFlightRecorder>,
) -> Result<crate::RebuildReport> {
    let sidecars = [
        "meta_core.db-wal",
        "meta_core.db-shm",
        "meta_core.db-journal",
        STAGE_FILE,
        "stage_v6.db-wal",
        "stage_v6.db-shm",
        "stage_v6.db-journal",
        REDO_FILE,
    ];
    let target = dir.join(META_DB_FILE);
    if !options.dry_run && !options.force {
        for path in
            std::iter::once(target.clone()).chain(sidecars.iter().map(|name| dir.join(name)))
        {
            if path.try_exists()? {
                return Err(PoolError::AlreadyExists);
            }
        }
    }
    let parent = if options.dry_run {
        std::env::temp_dir()
    } else {
        dir.to_path_buf()
    };
    let temp = parent.join(format!("usbpool-rebuild-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&temp)?;
    let staged = temp.join(META_DB_FILE);
    let result = (|| {
        let mut candidates: Vec<_> = blocks
            .values()
            .filter(|block| block.meta_snapshot_gen > 0)
            .collect();
        candidates
            .sort_by_key(|block| (std::cmp::Reverse(block.meta_snapshot_gen), block.member_id));
        let usb_gen = blocks
            .values()
            .map(|block| block.pool_gen)
            .max()
            .ok_or(PoolError::NotFound)?;
        let mut warnings = Vec::new();
        let mut last = None;
        for block in candidates {
            let member = &nearby[&block.member_id];
            let root = &member.location;
            let snapshot = root.root.join(META_SNAPSHOT_FILE);
            let result = (|| {
                let db = member_op_gated(
                    &limiter,
                    &flight,
                    member,
                    HubOpKind::Read,
                    0,
                    "snapshot",
                    &AtomicBool::new(false),
                    || MetaDb::restore_from_zst(&snapshot, &staged, block.meta_snapshot_sha256),
                )?;
                validate_snapshot(db.connection(), block, usb_gen, blocks)?;
                Ok(db)
            })();
            let mut db = match result {
                Ok(db) => db,
                Err(error) => {
                    let error = root.format_error(MemberOp::Read, error);
                    warnings.push(error.to_string());
                    last = Some(error);
                    remove_db(&temp, META_DB_FILE)?;
                    continue;
                }
            };
            let unavailable = restore_degraded_evidence(&mut db, blocks, missing_members)?;
            let mut report =
                snapshot_recovery_report(db.connection(), block.raid_mode, &unavailable)?;
            verify_snapshot_mirrors(
                db.connection(),
                nearby,
                blocks,
                &unavailable,
                &mut report,
                Arc::clone(&limiter),
                Arc::clone(&flight),
            )?;
            drop(db);
            report.estimated_meta_bytes = fs::metadata(&staged)?.len();
            report.dry_run = options.dry_run;
            warnings.append(&mut report.warnings);
            report.warnings = warnings;
            if !options.dry_run {
                publish_rebuilt_metadata(&staged, &target, &sidecars, options.force)?;
            }
            return Ok(report);
        }
        Err(last.unwrap_or_else(|| invalid("no USB metadata snapshot available")))
    })();
    // A failed rollback can leave the former sidecars here for manual recovery.
    let _ = remove_db(&temp, META_DB_FILE);
    let _ = fs::remove_dir(&temp);
    result
}

fn restore_degraded_evidence(
    db: &mut MetaDb,
    blocks: &BTreeMap<u32, SuperblockV6>,
    missing: &[u32],
) -> Result<Vec<u32>> {
    let (db_epoch, db_active) = meta_db::degraded_evidence(db.connection())?;
    let markers: BTreeMap<_, _> = blocks
        .iter()
        .map(|(&id, block)| {
            Ok((
                id,
                block_setting::<UsbEvidence>(block, EVIDENCE_KEY)?.unwrap_or_default(),
            ))
        })
        .collect::<Result<_>>()?;
    let latest = markers
        .values()
        .max_by_key(|marker| marker.epoch)
        .copied()
        .unwrap_or_default();
    if latest.epoch < db_epoch {
        return Err(invalid(
            "snapshot degraded evidence is newer than the connected USB evidence",
        ));
    }
    let mut unavailable: BTreeSet<_> = missing.iter().copied().collect();
    for (&id, block) in blocks {
        if block.member_gen == 0 && block_setting::<[u8; 16]>(block, REPLACEMENT_KEY)?.is_some() {
            unavailable.insert(id);
        }
    }
    let target = latest.active.map(|e| e.missing_member_id);
    if let Some(evidence) = latest.active {
        let expected: [u8; 16] = db.connection().query_row(
            "SELECT member_uuid FROM members WHERE member_id=?1",
            [evidence.missing_member_id],
            |row| row.get(0),
        )?;
        if expected != evidence.missing_member_uuid
            || evidence.epoch != latest.epoch
            || unavailable.iter().any(|id| Some(*id) != target)
            || (db_epoch == latest.epoch && db_active != latest.active)
        {
            return Err(invalid(
                "degraded evidence cannot identify an authoritative survivor",
            ));
        }
        unavailable.insert(evidence.missing_member_id);
    }
    let generation = blocks
        .values()
        .map(|block| block.pool_gen)
        .max()
        .unwrap_or_default();
    if markers.iter().any(|(&id, marker)| {
        if Some(id) == target {
            marker.epoch >= latest.epoch && marker != &latest
        } else {
            marker != &latest || (target.is_some() && blocks[&id].member_gen != generation)
        }
    }) {
        return Err(invalid(
            "conflicting USB evidence or member generations require manual recovery",
        ));
    }
    let seq =
        db.connection()
            .query_row("SELECT last_tx_seq FROM pool_state WHERE id=1", [], |row| {
                row.get(0)
            })?;
    let mut dirt = Vec::new();
    if let Some(id) = target {
        let mut stmt = db.connection().prepare(
            "SELECT slab_id,kind,k,members_blob,state,stripe_idx
             FROM slabs JOIN stripe_alloc USING (slab_id)",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let slab = decode_slab(row)?;
            if slab.members.contains(&id) {
                dirt.push((slab.slab_id, row.get::<_, u8>(5)?, id));
            }
        }
    }
    db.commit_full(seq, |tx| {
        if db_active.is_some() && db_active != latest.active {
            meta_db::clear_degraded_evidence(tx, db_epoch)?;
        }
        if let Some(evidence) = latest.active {
            meta_db::record_degraded_evidence(tx, evidence)?;
        } else if latest.epoch > db_epoch {
            tx.execute(
                "UPDATE degraded_evidence SET epoch=?1 WHERE id=1",
                [latest.epoch],
            )?;
        }
        for (slab, row, id) in dirt {
            meta_db::set_write_intent(tx, slab, row, id, true)?;
        }
        Ok(())
    })?;
    Ok(unavailable.into_iter().collect())
}

fn verify_snapshot_mirrors(
    db: &rusqlite::Connection,
    nearby: &BTreeMap<u32, SlabMember>,
    blocks: &BTreeMap<u32, SuperblockV6>,
    unavailable: &[u32],
    report: &mut crate::RebuildReport,
    limiter: Arc<HubWriteLimiter>,
    flight: Arc<IoFlightRecorder>,
) -> Result<()> {
    if !blocks
        .values()
        .any(|block| block.raid_mode == RaidMode::Raid5)
    {
        return Ok(());
    }
    let roots = nearby
        .iter()
        .filter(|(id, _)| blocks.contains_key(id))
        .map(|(&id, member)| (id, member.clone()))
        .collect();
    let io = io_runtime(&roots, limiter, flight)?;
    let mut stmt = db.prepare(
        "SELECT slab_id,kind,k,members_blob,state,stripe_idx
         FROM slabs JOIN stripe_alloc USING (slab_id) WHERE kind=1 AND live_clusters>0",
    )?;
    let mut rows = stmt.query([])?;
    let initial_losses = report.lost_ranges.len();
    while let Some(row) = rows.next()? {
        let slab = decode_slab(row)?;
        let stripe = row.get(5)?;
        let live = meta_db::stripe_mask(db, slab.slab_id, stripe)?.unwrap_or(0) as u16;
        let sources: Vec<_> = slab
            .members
            .iter()
            .copied()
            .filter(|id| !unavailable.contains(id))
            .collect();
        if sources.is_empty() {
            continue;
        }
        let mut full = Vec::new();
        let mut fallback = false;
        for &id in &sources {
            match io.read_clusters(id, slab.slab_id, stripe, live) {
                Ok(bytes) => full.push(bytes),
                Err(PoolError::MemberIo { .. }) => fallback = true,
                Err(error) => return Err(error),
            }
        }
        if !fallback && full.windows(2).all(|pair| pair[0] == pair[1]) {
            continue;
        }
        let mut lost = 0u128;
        for slot in 0..super::super::STRIPE_CLUSTERS {
            let bit = 1 << slot;
            if live & bit == 0 {
                continue;
            }
            let mut good = None;
            for &id in &sources {
                match io.read_clusters(id, slab.slab_id, stripe, bit) {
                    Ok(bytes) if good.as_ref().is_some_and(|copy| copy != &bytes) => {
                        return Err(invalid(format!("mirror copies disagree at slab {}, row {stripe}, slot {slot}; no authoritative source", slab.slab_id)));
                    }
                    Ok(bytes) => good = Some(bytes),
                    Err(PoolError::MemberIo { .. }) => {}
                    Err(error) => return Err(error),
                }
            }
            if good.is_none() {
                lost |= u128::from(bit);
            }
        }
        if lost != 0 {
            report.recovered_stripes = report.recovered_stripes.saturating_sub(1);
            let ranges = row_lost_ranges(db, slab.slab_id, stripe, lost)?;
            report.lost_bytes += ranges.iter().map(|range| range.len).sum::<u64>();
            report.lost_ranges.extend(ranges);
        }
    }
    if report.lost_ranges.len() != initial_losses {
        report
            .lost_ranges
            .sort_by_key(|range| (range.file_id, range.offset));
        let mut files = BTreeMap::<u64, u64>::new();
        for range in &report.lost_ranges {
            *files.entry(range.file_id).or_default() += range.len;
        }
        let total: u64 =
            db.query_row("SELECT count(*) FROM nodes WHERE kind=0", [], |r| r.get(0))?;
        report.recovered_files = total.saturating_sub(files.len() as u64);
        report.partial_files = 0;
        report.unrecoverable_files = 0;
        for (file, bytes) in files {
            let size: u64 =
                db.query_row("SELECT size FROM nodes WHERE file_id=?1", [file], |r| {
                    r.get(0)
                })?;
            report.partial_files += u64::from(bytes < size);
            report.unrecoverable_files += u64::from(bytes >= size);
        }
    }
    Ok(())
}

fn snapshot_recovery_report(
    db: &rusqlite::Connection,
    raid_mode: RaidMode,
    missing_members: &[u32],
) -> Result<crate::RebuildReport> {
    let file_count: u64 =
        db.query_row("SELECT count(*) FROM nodes WHERE kind=0", [], |r| r.get(0))?;
    let recovered_stripes = db.query_row(
        "SELECT count(*) FROM stripe_alloc WHERE live_clusters>0",
        [],
        |r| r.get(0),
    )?;
    let mut report = crate::RebuildReport {
        recovered_files: file_count,
        recovered_stripes,
        missing_members: missing_members.to_vec(),
        ..Default::default()
    };
    if missing_members.is_empty() {
        return Ok(report);
    }

    let allowed = usize::from(raid_mode == RaidMode::Raid5);
    let missing_set: BTreeSet<_> = missing_members.iter().copied().collect();
    let mut slabs = db.prepare("SELECT slab_id,kind,k,members_blob,state FROM slabs")?;
    let mut live_stripes =
        db.prepare("SELECT count(*) FROM stripe_alloc WHERE slab_id=?1 AND live_clusters>0")?;
    let mut extents = db.prepare(
        "SELECT n.file_id,n.size,e.logical_cluster,e.cluster_len
         FROM file_extents e JOIN nodes n ON n.file_id=e.file_id
         WHERE e.slab_id=?1 AND n.kind=0",
    )?;
    let mut file_losses = BTreeMap::new();
    let mut slab_rows = slabs.query([])?;
    while let Some(row) = slab_rows.next()? {
        let slab = decode_slab(row)?;
        let missing = slab
            .members
            .iter()
            .filter(|id| missing_set.contains(id))
            .count();
        if missing == 1 && allowed == 1 {
            report.unprotected_stripes +=
                live_stripes.query_row([slab.slab_id], |r| r.get::<_, u64>(0))?;
        }
        if missing <= allowed {
            continue;
        }
        report.recovered_stripes -=
            live_stripes.query_row([slab.slab_id], |r| r.get::<_, u64>(0))?;
        let mut rows = extents.query([slab.slab_id])?;
        while let Some(row) = rows.next()? {
            let file_id: u64 = row.get(0)?;
            let size: u64 = row.get(1)?;
            let offset = row.get::<_, u64>(2)?.saturating_mul(CLUSTER);
            let len = row
                .get::<_, u64>(3)?
                .saturating_mul(CLUSTER)
                .min(size.saturating_sub(offset));
            if len == 0 {
                continue;
            }
            let (file_lost, _, path) = match file_losses.entry(file_id) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((0, size, snapshot_file_path(db, file_id)?))
                }
            };
            *file_lost += len;
            report.lost_bytes += len;
            report.lost_ranges.push(crate::LostRange {
                file_id,
                path: path.clone(),
                offset,
                len,
                kind: crate::LostRangeKind::Missing,
            });
        }
    }
    report
        .lost_ranges
        .sort_unstable_by_key(|range| (range.file_id, range.offset));
    if !file_losses.is_empty() {
        report.partial_files = file_losses
            .values()
            .filter(|(lost, size, _)| lost < size)
            .count() as u64;
        report.unrecoverable_files = file_losses.len() as u64 - report.partial_files;
        report.recovered_files -= file_losses.len() as u64;
        report
            .warnings
            .push("missing member count exceeds RAID fault tolerance".into());
    }
    Ok(report)
}

pub(super) fn snapshot_file_path(db: &rusqlite::Connection, mut id: u64) -> Result<String> {
    let mut parts = Vec::new();
    let mut seen = BTreeSet::new();
    while id != ROOT {
        if !seen.insert(id) {
            return Err(invalid("cycle in snapshot file path"));
        }
        let node =
            meta_db::get_node(db, id)?.ok_or_else(|| invalid("missing snapshot path node"))?;
        parts.push(node.name);
        id = node.parent_id;
    }
    parts.reverse();
    Ok(parts.join("/"))
}

fn validate_snapshot(
    db: &rusqlite::Connection,
    block: &SuperblockV6,
    usb_gen: u64,
    blocks: &BTreeMap<u32, SuperblockV6>,
) -> Result<()> {
    let (pool_id, raid, generation, snapshot_gen, config_json) = db.query_row(
        "SELECT pool_id,raid_mode,pool_gen,last_backup_gen,config_json FROM pool_state WHERE id=1",
        [],
        |r| {
            Ok((
                r.get::<_, [u8; 16]>(0)?,
                r.get::<_, u8>(1)?,
                r.get::<_, u64>(2)?,
                r.get::<_, u64>(3)?,
                r.get::<_, String>(4)?,
            ))
        },
    )?;
    if generation > usb_gen {
        return Err(PoolError::FencingMismatch {
            local_gen: generation,
            usb_gen,
        });
    }
    let mut stmt = db.prepare("SELECT member_id,member_uuid FROM members ORDER BY member_id")?;
    let ids = stmt
        .query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, [u8; 16]>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let config: V6PoolConfig = serde_json::from_str(&config_json)?;
    if pool_id != block.pool_id
        || raid != raid_number(block.raid_mode)
        || config.raid_mode != block.raid_mode
        || snapshot_gen != block.meta_snapshot_gen
        || ids.len() != block.member_count as usize
        || member_uuids_hash(&ids) != block.member_uuids_hash
        || blocks
            .iter()
            .any(|(&id, b)| ids.binary_search(&(id, b.member_uuid)).is_err())
    {
        return Err(PoolError::MemberMismatch(
            "snapshot identity, generation or membership does not match USB superblocks".into(),
        ));
    }
    validate_storage_layout(db, block.raid_mode, |id| {
        ids.binary_search_by_key(&id, |&(id, _)| id).is_ok()
    })?;
    Ok(())
}

fn publish_rebuilt_metadata(
    staged: &Path,
    target: &Path,
    sidecars: &[&str],
    force: bool,
) -> Result<()> {
    let parent = target.parent().unwrap();
    let staging = staged.parent().unwrap();
    let mut moved = Vec::new();
    let result = (|| {
        for name in sidecars {
            let source = parent.join(name);
            if source.try_exists()? {
                if !force {
                    return Err(PoolError::AlreadyExists);
                }
                let backup = staging.join(format!("old-{name}"));
                rename_durable(&source, &backup, false)?;
                moved.push((source, backup));
            }
        }
        if force {
            rename_durable(staged, target, true)?;
        } else {
            fs::hard_link(staged, target)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        for (source, backup) in moved.into_iter().rev() {
            rename_durable(&backup, &source, false)?;
        }
        return Err(error);
    }
    for (_, backup) in moved {
        crate::common::model::remove_if_present(&backup)?;
    }
    sync_parent(target)?;
    Ok(())
}

pub(super) fn validate_storage_layout(
    db: &rusqlite::Connection,
    mode: RaidMode,
    registered: impl Fn(u32) -> bool,
) -> Result<StoredLayout> {
    let allocation = StoredLayout::load(db)?;
    let mut row_layouts = BTreeMap::new();
    for (&id, slab) in &allocation.slabs {
        let mask = slab_row_mask(mode, slab)?;
        if slab.members.iter().any(|&member| !registered(member)) {
            return Err(invalid(format!("unregistered member for slab {id}")));
        }
        row_layouts.insert(id, (mask, 0_usize));
    }
    let mut stmt = db.prepare("SELECT slab_id,state FROM slabs WHERE state IN (2,3)")?;
    let transitions = stmt
        .query_map([], |row| Ok((row.get::<_, u32>(0)?, row.get::<_, u8>(1)?)))?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    for (&(id, row), &mask) in &allocation.masks {
        let (allowed, accounted) = row_layouts
            .get_mut(&id)
            .ok_or_else(|| invalid(format!("allocation references unknown slab {id}")))?;
        if usize::from(row) >= SLAB_STRIPES
            || mask & !*allowed != 0
            || transitions.get(&id) == Some(&2)
            || (transitions.get(&id) == Some(&3) && mask != 0)
        {
            return Err(invalid(format!(
                "invalid stripe allocation for slab {id}, row {row}"
            )));
        }
        *accounted += usize::from(mask != 0);
    }
    for &(id, row) in &allocation.free_rows {
        let (_, accounted) = row_layouts
            .get_mut(&id)
            .ok_or_else(|| invalid(format!("free row references unknown slab {id}")))?;
        let mask = allocation.masks.get(&(id, row)).copied();
        // Fresh rows have no stripe_alloc entry. Reclaim removes the FIFO entries,
        // but format_contents can requeue explicit zero masks before deletion resumes.
        if usize::from(row) >= SLAB_STRIPES
            || mask.unwrap_or(0) != 0
            || transitions.get(&id) == Some(&2)
            || (transitions.get(&id) == Some(&3) && mask.is_none())
        {
            return Err(invalid(format!(
                "invalid free row for slab {id}, row {row}"
            )));
        }
        *accounted += 1;
    }
    for (&id, &(_, accounted)) in &row_layouts {
        if !transitions.contains_key(&id) && accounted != SLAB_STRIPES {
            return Err(invalid(format!("incomplete allocation for slab {id}")));
        }
    }
    let mut stmt = db.prepare("SELECT slab_id,stripe_idx,member_id FROM write_intent_bitmap")?;
    let mut intents = stmt.query([])?;
    while let Some(intent) = intents.next()? {
        let id: u32 = intent.get(0)?;
        let row: u8 = intent.get(1)?;
        let member: u32 = intent.get(2)?;
        if usize::from(row) >= SLAB_STRIPES
            || allocation
                .slabs
                .get(&id)
                .is_none_or(|slab| !slab.members.contains(&member))
        {
            return Err(invalid(format!(
                "invalid write intent for slab {id}, row {row}"
            )));
        }
    }
    validate_extent_mappings(db, &allocation.masks)?;
    Ok(allocation)
}

fn validate_extent_mappings(
    db: &rusqlite::Connection,
    masks: &BTreeMap<(u32, u8), u128>,
) -> Result<()> {
    let mut remaining = masks.clone();
    let mut stmt = db.prepare(
        "SELECT e.file_id,e.logical_cluster,e.cluster_len,e.slab_id,e.slab_slot_start,n.kind
         FROM file_extents e LEFT JOIN nodes n USING(file_id)
         ORDER BY e.file_id,e.logical_cluster",
    )?;
    let mut rows = stmt.query([])?;
    let mut previous = None;
    while let Some(row) = rows.next()? {
        let file: u64 = row.get(0)?;
        let logical: u64 = row.get(1)?;
        let len: u32 = row.get(2)?;
        let slab: u32 = row.get(3)?;
        let mut start: u32 = row.get(4)?;
        let file_kind: Option<u8> = row.get(5)?;
        let logical_end = logical + u64::from(len);
        if len == 0
            || logical_end > SQLITE_END.div_ceil(CLUSTER)
            || start
                .checked_add(len)
                .is_none_or(|end| end > SLAB_STRIPES as u32 * SLOTS_PER_ROW)
            || file_kind != Some(0)
            || previous.is_some_and(|(id, end)| file == id && logical < end)
        {
            return Err(invalid(format!(
                "invalid extent range for file {file}, cluster {logical}"
            )));
        }
        previous = Some((file, logical_end));
        let end = start + len;
        while start < end {
            let row = (start / SLOTS_PER_ROW) as u8;
            let slot = start % SLOTS_PER_ROW;
            let count = (end - start).min(SLOTS_PER_ROW - slot);
            let bits = (u128::MAX >> (SLOTS_PER_ROW - count)) << slot;
            let Some(mask) = remaining
                .get_mut(&(slab, row))
                .filter(|mask| **mask & bits == bits)
            else {
                return Err(invalid(format!(
                    "invalid extent slots for slab {slab}, row {row}"
                )));
            };
            *mask &= !bits;
            start += count;
        }
    }
    if let Some((key, _)) = remaining.into_iter().find(|(_, mask)| *mask != 0) {
        return Err(invalid(format!(
            "allocated slots without extents for row {key:?}"
        )));
    }
    Ok(())
}

impl State {
    pub(super) fn snapshot(&mut self) -> Result<()> {
        self.flush_pending_usb_batch()?;
        if self.pending
            || self.stage.used_bytes()? != 0
            || !self.streams.ids().is_empty()
            || !self.wb_rows.is_empty()
        {
            return Err(invalid(
                "metadata snapshot requires a clean stage and Redo journal",
            ));
        }
        let roots: Vec<_> = self.roots.values().map(|m| m.location.clone()).collect();
        let required = self.expected.len().min(3);
        if roots.len() < required {
            return Err(PoolError::MissingMembers {
                member_ids: self.missing_ids(),
            });
        }
        self.clean_stage()?;
        self.flush_size_cleanup(None, SyncMode::Full)?;
        self.flush_range_cleanup(None, SyncMode::Full)?;
        self.clear_wb_reservations()?;
        self.flush_write_back_databases()?;
        let (snapshot_gen, sha, compressed) = self.db.prepare_snapshot()?;
        let raw: String = self.db.connection().query_row(
            "SELECT config_json FROM pool_state WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        let settings: serde_json::Value = serde_json::from_str(&raw)?;
        for root in roots {
            // Publish the matching superblock before replacing another member's snapshot.
            let result = write_atomic_gated(
                &self.limiter,
                &self.flight,
                &self.roots[&root.member_id],
                &root.root.join(META_SNAPSHOT_FILE),
                &compressed,
                "snapshot",
                &AtomicBool::new(false),
            );
            self.observe(result)?;
            let mut block = self.blocks[&root.member_id].clone();
            let mut config: serde_json::Value = serde_json::from_str(&block.config_json)?;
            config["reserve_percent"] = settings["reserve_percent"].clone();
            block.config_json = config.to_string();
            block.meta_snapshot_gen = snapshot_gen;
            block.meta_snapshot_sha256 = sha;
            let result = block.write_gated(
                &self.roots[&root.member_id],
                &self.limiter,
                &self.flight,
                &AtomicBool::new(false),
            );
            self.observe(result)?;
            self.blocks.insert(root.member_id, block);
        }
        self.backed_up_tx = Some(self.tx_seq);
        self.backup_at = Instant::now();
        Ok(())
    }
}

impl V6Pool {
    pub fn set_auto_backup_snapshot(&self, enabled: bool) -> Result<()> {
        self.with(|s| {
            s.auto_backup_snapshot = enabled;
            Ok(())
        })
    }

    pub fn backup_metadata_snapshot(&self) -> Result<()> {
        let _drain = self.inner.lock_drain("backup_metadata_snapshot");
        self.inner.wait_wb_usb()?;
        self.inner.drain_locked(None, "backup")?;
        self.with(|s| s.snapshot())
    }
}
