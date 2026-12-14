use super::*;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct PackUsageBreakdown {
    pub logical_bytes: u64,
    pub payload_bytes: u64,
    pub pack_physical_bytes: u64,
    pub pending_reclaim_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SmallPackRecord {
    pub pack_id: u64,
    pub disk_idx: u32,
    pub replica_disk_idx: Option<u32>,
    // Payload length, excluding the fixed header.
    pub stored_len: usize,
    pub raw_len: usize,
    pub codec: StoredCodec,
    pub live_bytes: u64,
    pub live_count: u64,
    pub total_count: u64,
    pub total_bytes: u64,
    pub created_ns: i64,
}

impl SmallPackRecord {
    pub fn physical_len(self) -> u64 {
        (crate::pack::HEADER_LEN + self.stored_len) as u64
    }
}

pub(crate) fn pack_physical_signature(pack: &SmallPackRecord) -> String {
    let replica = pack.replica_disk_idx.map(i64::from).unwrap_or(-1);
    format!(
        "v2:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
        pack.pack_id,
        pack.disk_idx,
        replica,
        pack.stored_len,
        pack.raw_len,
        pack.codec as u8,
        pack.total_count,
        pack.total_bytes,
        pack.live_count,
        pack.live_bytes,
        pack.created_ns,
    )
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SmallPackEntry {
    pub file_id: u64,
    pub pack_id: u64,
    pub file_offset: u64,
    pub offset_in_pack: usize,
    pub len: usize,
    pub write_gen: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct PackCandidate {
    pub id: u64,
    parent_id: i64,
    modified_ns: i64,
}

pub(super) fn ensure_pack_schema(conn: &Connection) -> Result<()> {
    let tx = Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS pack_state (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            next_pack_id INTEGER NOT NULL DEFAULT 1,
            next_write_gen INTEGER NOT NULL DEFAULT 1,
            last_backup_gen INTEGER NOT NULL DEFAULT 0
        );
        INSERT OR IGNORE INTO pack_state VALUES (1, 1, 1, 0);
        CREATE TABLE IF NOT EXISTS pending_delete_log (
            write_gen INTEGER PRIMARY KEY CHECK(write_gen > 0),
            target INTEGER NOT NULL,
            second_target INTEGER CHECK(second_target <> target),
            frame BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS small_packs (
            pack_id INTEGER PRIMARY KEY,
            disk_idx INTEGER NOT NULL REFERENCES members(member_id),
            stored_len INTEGER NOT NULL CHECK(stored_len >= 0),
            raw_len INTEGER NOT NULL CHECK(raw_len > 0),
            codec INTEGER NOT NULL CHECK(codec IN (0, 1, 2)),
            live_bytes INTEGER NOT NULL CHECK(live_bytes >= 0),
            live_count INTEGER NOT NULL CHECK(live_count >= 0),
            created_ns INTEGER NOT NULL,
            replica_disk_idx INTEGER,
            total_count INTEGER NOT NULL DEFAULT 0,
            total_bytes INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS small_pack_entries (
            file_id INTEGER PRIMARY KEY REFERENCES nodes(id) ON DELETE CASCADE,
            pack_id INTEGER NOT NULL REFERENCES small_packs(pack_id),
            offset_in_pack INTEGER NOT NULL CHECK(offset_in_pack >= 0),
            len INTEGER NOT NULL CHECK(len > 0),
            write_gen INTEGER NOT NULL,
            file_offset INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS pending_pack_cleanup (
            pack_id INTEGER PRIMARY KEY, disk_idx INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pending_pack_replica_cleanup (
            pack_id INTEGER PRIMARY KEY REFERENCES pending_pack_cleanup(pack_id) ON DELETE CASCADE,
            disk_idx INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pending_pack_cleanup_sizes (
            pack_id INTEGER PRIMARY KEY REFERENCES pending_pack_cleanup(pack_id) ON DELETE CASCADE,
            frame_len INTEGER NOT NULL CHECK(frame_len >= 0)
        );
        CREATE INDEX IF NOT EXISTS idx_small_pack_entries_pack ON small_pack_entries(pack_id);
        CREATE INDEX IF NOT EXISTS idx_small_packs_disk ON small_packs(disk_idx);
        DROP INDEX IF EXISTS idx_pack_candidate_nodes;
        CREATE INDEX IF NOT EXISTS idx_pack_candidates_by_age
            ON nodes(modified_ns, parent_id, id, last_write_ns, size)
            WHERE kind = 0 AND tier = 0 AND size > 0;
        CREATE INDEX IF NOT EXISTS idx_pack_candidates_by_parent
            ON nodes(parent_id, modified_ns, id, last_write_ns, size)
            WHERE kind = 0 AND tier = 0 AND size > 0;",
    )?;
    let present: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('small_packs') WHERE name = 'replica_disk_idx')",
        [],
        |row| row.get(0),
    )?;
    if !present {
        tx.execute("ALTER TABLE small_packs ADD COLUMN replica_disk_idx INTEGER", [])?;
    }
    for column in ["total_count", "total_bytes"] {
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('small_packs') WHERE name = ?1)",
            [column],
            |row| row.get(0),
        )?;
        if !present {
            tx.execute(&format!("ALTER TABLE small_packs ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0"), [])?;
        }
    }
    let present: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('small_pack_entries') WHERE name = 'file_offset')",
        [],
        |row| row.get(0),
    )?;
    if !present {
        tx.execute("ALTER TABLE small_pack_entries ADD COLUMN file_offset INTEGER NOT NULL DEFAULT 0", [])?;
    }
    // An entry can change without affecting the pack's physical signature.
    tx.execute_batch(
        "CREATE TRIGGER IF NOT EXISTS invalidate_pack_scrub_after_entry_update
         AFTER UPDATE OF pack_id, file_id, file_offset, offset_in_pack, len, write_gen
         ON small_pack_entries
         WHEN (NEW.pack_id, NEW.file_id, NEW.file_offset, NEW.offset_in_pack, NEW.len, NEW.write_gen)
           IS NOT (OLD.pack_id, OLD.file_id, OLD.file_offset, OLD.offset_in_pack, OLD.len, OLD.write_gen)
         BEGIN
             DELETE FROM pack_scrub_state WHERE pack_id IN (OLD.pack_id, NEW.pack_id);
         END;",
    )?;
    tx.commit()?;
    Ok(())
}

const PACK_COLUMNS: &str =
    "pack_id, disk_idx, stored_len, raw_len, codec, live_bytes, live_count, created_ns, replica_disk_idx, total_count, total_bytes";
const ENTRY_COLUMNS: &str = "file_id, pack_id, offset_in_pack, len, write_gen, file_offset";
const ELIGIBLE: &str = "kind = 0 AND tier = 0 AND size > 0 AND (size % ?1) > 0
    AND NOT EXISTS (SELECT 1 FROM small_pack_entries WHERE file_id = nodes.id)";

pub(super) fn load_entries(conn: &Connection) -> Result<HashMap<u64, SmallPackEntry>> {
    let mut stmt = conn.prepare(&format!("SELECT {ENTRY_COLUMNS} FROM small_pack_entries"))?;
    let rows = stmt.query_map([], |row| {
        let entry = read_entry(row)?;
        Ok((entry.file_id, entry))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn allocate_write_gens(conn: &Connection, count: usize) -> Result<u64> {
    let count = i64::try_from(count)
        .map_err(|_| PoolError::InvalidPoolState("write generation exhausted".into()))?;
    let mut stmt = conn.prepare_cached(
        "UPDATE pack_state SET next_write_gen = next_write_gen + ?1
         WHERE id = 1 AND next_write_gen BETWEEN 1 AND (9223372036854775807 - ?1)
         RETURNING next_write_gen - ?1",
    )?;
    let mut rows = stmt.query([count])?;
    let generation = rows.next()?
        .ok_or_else(|| PoolError::InvalidPoolState("write generation exhausted".into()))?
        .get(0)?;
    // Step to completion so SQLite can report an autocommit failure.
    rows.next()?;
    Ok(generation)
}

impl MetaStore {
    pub(crate) fn allocate_write_gens(&mut self, count: usize) -> Result<u64> {
        allocate_write_gens(&self.conn, count)
    }

    pub(crate) fn allocate_pack_id_and_gens(&mut self, entry_count: usize) -> Result<(u64, u64)> {
        let tx = self.conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let (pack, first): (i64, i64) = tx.query_row(
            "SELECT next_pack_id, next_write_gen FROM pack_state WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let exhausted = || PoolError::InvalidPoolState("pack sequence exhausted".into());
        let next_pack = pack.checked_add(1).ok_or_else(exhausted)?;
        let next_gen = first
            .checked_add(i64::try_from(entry_count).map_err(|_| exhausted())?)
            .ok_or_else(exhausted)?;
        if pack <= 0 || first <= 0 {
            return Err(exhausted());
        }
        tx.execute(
            "UPDATE pack_state SET next_pack_id = ?1, next_write_gen = ?2 WHERE id = 1",
            params![next_pack, next_gen],
        )?;
        tx.commit()?;
        Ok((pack as u64, first as u64))
    }

    pub(crate) fn get_small_pack_entry(&self, file_id: u64) -> Result<Option<SmallPackEntry>> {
        Ok(self.pack_entries.get(&file_id).cloned())
    }

    pub(crate) fn small_pack(&self, id: u64) -> Result<SmallPackRecord> {
        Ok(self
            .conn
            .prepare_cached(&format!(
                "SELECT {PACK_COLUMNS} FROM small_packs WHERE pack_id = ?1"
            ))?
            .query_row([id], read_pack)?)
    }

    pub(crate) fn commit_small_pack(
        &mut self,
        pack: &SmallPackRecord,
        entries: &[(SmallPackEntry, FileEntry, bool)],
    ) -> Result<Vec<u64>> {
        let stripe = self.stripe_size;
        let mut changes = UsageSqlChanges { pack: true, ..Default::default() };
        let mut committed = Vec::new();
        let mut packed_entries = Vec::new();
        let mut changed_ranges = BTreeMap::new();
        for (entry, node, from_ram) in entries {
            if *from_ram {
                self.publish_loss_clears(&mut changed_ranges, node.id, entry.file_offset, node.size);
            }
        }
        self.commit_full(|tx| {
            insert_pack(tx, pack)?;
            let mut live_bytes = 0usize;
            for (entry, node, from_ram) in entries {
                if node.id != entry.file_id || node.kind != NodeKind::File
                    || node.tier != FileTier::Normal || node.size / stripe * stripe != entry.file_offset
                    || node.size % stripe != entry.len as u64
                {
                    return Err(PoolError::InvalidPoolState("pack tail does not match file size".into()));
                }
                if *from_ram {
                    changes.tail |= invalidate_entry(tx, node.id)?.is_some();
                    changes.tail |= update_with_tail_usage(tx, node, stripe)?;
                }
                let changed = tx.execute(
                    "INSERT INTO small_pack_entries (file_id, pack_id, offset_in_pack, len, write_gen, file_offset)
                     SELECT id, ?2, ?3, ?4, ?5, ?6 FROM nodes
                     WHERE id = ?1 AND size = ?7 AND modified_ns = ?8 AND kind = 0 AND tier = 0
                     AND NOT EXISTS (SELECT 1 FROM small_pack_entries WHERE file_id = ?1)
                     AND NOT EXISTS (SELECT 1 FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?6 / ?9)",
                    params![
                        entry.file_id, pack.pack_id, entry.offset_in_pack, entry.len,
                        entry.write_gen, entry.file_offset, node.size, node.modified_ns, stripe
                    ],
                )?;
                if changed != 0 {
                    changes.tail = true;
                    put_local_tail(tx, entry.file_id, None)?;
                    committed.push(entry.file_id);
                    packed_entries.push((
                        entry.file_id,
                        SmallPackEntry { pack_id: pack.pack_id, ..*entry },
                    ));
                    live_bytes += entry.len;
                    if let Some(ranges) = changed_ranges.get(&node.id) {
                        put_lost_ranges(tx, node.id, ranges)?;
                    }
                } else {
                    changed_ranges.remove(&node.id);
                }
            }
            publish_pack_counts(tx, pack, live_bytes, committed.len())
        })?;
        for (entry, _, from_ram) in entries {
            if *from_ram {
                self.pack_entries.remove(&entry.file_id);
            }
        }
        self.pack_entries.extend(packed_entries);
        for id in &committed {
            self.local_tails.remove(id);
        }
        for (id, ranges) in changed_ranges {
            self.update_lost_ranges(id, ranges);
        }
        if entries.iter().any(|(_, _, from_ram)| *from_ram) {
            self.usage.get_mut().meta_stats_rev += 1;
        }
        self.invalidate_sql_usage(changes);
        Ok(committed)
    }

    #[cfg(test)]
    pub(crate) fn unpack_small_file(&mut self, file_id: u64) -> Result<Option<u64>> {
        if self.get_small_pack_entry(file_id)?.is_none() {
            return Ok(None);
        }
        let mut removed = None;
        self.commit(self.next_file_id, |tx| {
            removed = invalidate_entry(tx, file_id)?;
            Ok(())
        })?;
        self.pack_entries.remove(&file_id);
        self.invalidate_sql_usage(UsageSqlChanges { pack: true, tail: true, ..Default::default() });
        Ok(removed)
    }

    pub(crate) fn pack_candidates_page(
        &self,
        stripe_size: u64,
        cutoff_ns: i64,
        limit: usize,
        after: Option<PackCandidate>,
    ) -> Result<Vec<PackCandidate>> {
        let by_age = cutoff_ns == i64::MAX;
        let (order, index) = if by_age {
            ("modified_ns, parent_id, id", "idx_pack_candidates_by_age")
        } else {
            ("parent_id, modified_ns, id", "idx_pack_candidates_by_parent")
        };
        let cursor = if after.is_some() {
            format!("AND ({order}) > (?4, ?5, ?6)")
        } else {
            String::new()
        };
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT id, parent_id, modified_ns FROM nodes INDEXED BY {index} WHERE {ELIGIBLE}
             AND modified_ns <= ?2 AND last_write_ns <= ?2 {cursor}
             ORDER BY {order} LIMIT ?3"
        ))?;
        let mut rows = if let Some(after) = after {
            let (first, second) = if by_age {
                (after.modified_ns, after.parent_id)
            } else {
                (after.parent_id, after.modified_ns)
            };
            stmt.query(params![stripe_size, cutoff_ns, limit, first, second, after.id])?
        } else {
            stmt.query(params![stripe_size, cutoff_ns, limit])?
        };
        let mut page = Vec::with_capacity(limit);
        while let Some(row) = rows.next()? {
            page.push(PackCandidate { id: row.get(0)?, parent_id: row.get(1)?, modified_ns: row.get(2)? });
        }
        Ok(page)
    }

    pub(crate) fn unpacked_tail_bytes(
        &self,
        stripe: u64,
        include: impl Fn(u64) -> bool,
    ) -> Result<u64> {
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT id, size % ?1 FROM nodes WHERE {ELIGIBLE}"
        ))?;
        let mut rows = stmt.query([stripe])?;
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            if include(row.get(0)?) {
                bytes += row.get::<_, u64>(1)?;
            }
        }
        Ok(bytes)
    }

    pub(crate) fn has_pack_backlog(&self, stripe: u64, files: u64, bytes: u64) -> Result<bool> {
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT size % ?1 FROM nodes WHERE {ELIGIBLE} LIMIT ?2"
        ))?;
        let mut rows = stmt.query(params![stripe, files])?;
        let mut count = 0;
        let mut total = 0;
        while let Some(row) = rows.next()? {
            count += 1;
            total += row.get::<_, u64>(0)?;
            if count >= files || total >= bytes {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn packs(
        &self,
        condition: &str,
        params: impl rusqlite::Params,
    ) -> Result<Vec<SmallPackRecord>> {
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT {PACK_COLUMNS} FROM small_packs {condition} ORDER BY pack_id"
        ))?;
        let rows = stmt.query_map(params, read_pack)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn list_empty_packs(&self) -> Result<Vec<SmallPackRecord>> {
        // Drain an interrupted relocation's cleanup before queuing the remaining copies.
        self.packs(
            "WHERE live_count = 0 AND NOT EXISTS (SELECT 1 FROM pending_delete_log)
            AND NOT EXISTS (
                SELECT 1 FROM pending_pack_cleanup c WHERE c.pack_id = small_packs.pack_id
            )",
            [],
        )
    }

    pub(crate) fn list_gc_candidate_packs(&self) -> Result<Vec<SmallPackRecord>> {
        self.packs(
            "WHERE live_count > 0 AND NOT EXISTS (SELECT 1 FROM pending_delete_log) AND (
                (total_count > 0 AND live_count < total_count
                    AND (live_bytes * 2 <= total_bytes OR live_count * 2 <= total_count))
                OR (total_count = 0 AND live_bytes * 2 <= raw_len)
            )",
            [],
        )
    }

    pub(crate) fn backfill_pack_totals(&self, id: u64, count: u64, bytes: u64) -> Result<()> {
        let changed = self.conn.execute(
            "UPDATE small_packs SET total_count = ?2, total_bytes = ?3
             WHERE pack_id = ?1 AND (total_count, total_bytes) IS NOT (?2, ?3)",
            params![id, count, bytes],
        )?;
        if changed != 0 {
            self.invalidate_sql_usage(UsageSqlChanges { pack: true, ..Default::default() });
        }
        Ok(())
    }

    pub(crate) fn list_pack_entries(&self, id: u64) -> Result<Vec<SmallPackEntry>> {
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT {ENTRY_COLUMNS} FROM small_pack_entries WHERE pack_id = ?1 ORDER BY offset_in_pack"
        ))?;
        let rows = stmt.query_map([id], read_entry)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn commit_gc_repack(
        &mut self,
        pack: &SmallPackRecord,
        entries: &[SmallPackEntry],
        old_pack_ids: &[u64],
    ) -> Result<()> {
        let mut moved = Vec::new();
        self.commit_full(|tx| {
            insert_pack(tx, pack)?;
            let mut live_bytes = 0;
            let mut live_count = 0;
            for entry in entries {
                let Some((old, len, generation)) = tx.query_row(
                    "SELECT pack_id, len, write_gen FROM small_pack_entries WHERE file_id = ?1",
                    [entry.file_id],
                    |row| Ok((row.get::<_, u64>(0)?, row.get::<_, usize>(1)?, row.get::<_, u64>(2)?)),
                ).optional()? else { continue };
                if !old_pack_ids.contains(&old) || len != entry.len || generation != entry.write_gen {
                    continue;
                }
                tx.execute(
                    "UPDATE small_pack_entries SET pack_id = ?2, offset_in_pack = ?3 WHERE file_id = ?1",
                    params![entry.file_id, pack.pack_id, entry.offset_in_pack],
                )?;
                debit_pack(tx, old, len)?;
                moved.push((entry.file_id, entry.offset_in_pack));
                live_bytes += len;
                live_count += 1;
            }
            publish_pack_counts(tx, pack, live_bytes, live_count)
        })?;
        for (id, offset) in moved {
            let entry = self.pack_entries.get_mut(&id).expect("pack index matches SQLite");
            entry.pack_id = pack.pack_id;
            entry.offset_in_pack = offset;
        }
        self.invalidate_sql_usage(UsageSqlChanges { pack: true, ..Default::default() });
        Ok(())
    }

    pub(crate) fn mark_pack_cleanup(&mut self, pack: SmallPackRecord) -> Result<()> {
        let id = pack.pack_id;
        let disk = pack.disk_idx;
        self.with_full_sync(|meta| {
            let tx = meta.conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let removed = tx.execute(
                "DELETE FROM small_packs WHERE pack_id = ?1 AND disk_idx = ?2 AND live_count = 0",
                params![id, disk],
            )?;
            if removed != 1 {
                return Err(PoolError::InvalidPoolState(format!(
                    "pack {id} is not empty on member {disk}"
                )));
            }
            schedule_pack_cleanup(&tx, pack)?;
            tx.commit()?;
            meta.invalidate_sql_usage(UsageSqlChanges { pack: true, ..Default::default() });
            Ok(())
        })
    }

    pub(crate) fn finish_pack_cleanup(&self, id: u64) -> Result<()> {
        let changed = self.conn
            .execute("DELETE FROM pending_pack_cleanup WHERE pack_id = ?1", [id])?;
        if changed != 0 {
            self.invalidate_sql_usage(UsageSqlChanges { pack: true, ..Default::default() });
        }
        Ok(())
    }

    pub(crate) fn pending_pack_cleanups(&self) -> Result<Vec<(u64, u32, Option<u32>)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT pack_id, p.disk_idx, r.disk_idx
                FROM pending_pack_cleanup p LEFT JOIN pending_pack_replica_cleanup r USING (pack_id)
                WHERE NOT EXISTS (SELECT 1 FROM pending_delete_log)")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn packs_on_member(&self, disk: u32) -> Result<Vec<SmallPackRecord>> {
        self.packs("WHERE disk_idx = ?1", [disk])
    }

    pub(crate) fn packs_touching_member(&self, disk: u32) -> Result<Vec<SmallPackRecord>> {
        self.packs("WHERE disk_idx = ?1 OR replica_disk_idx = ?1", [disk])
    }

    /// Count replicated packs affected when fewer than two independent members would remain.
    pub(crate) fn count_blocking_replicated_packs(
        &self,
        target_disk: u32,
        independent_candidates: usize,
    ) -> Result<usize> {
        if independent_candidates >= 2 {
            return Ok(0);
        }
        Ok(self.conn.query_row(
            "SELECT count(*) FROM small_packs
             WHERE replica_disk_idx IS NOT NULL AND (disk_idx = ?1 OR replica_disk_idx = ?1)",
            [target_disk],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn all_small_packs(&self) -> Result<Vec<SmallPackRecord>> {
        self.packs("", [])
    }

    pub(crate) fn scrub_packs_page(
        &self,
        after_pack_id: u64,
        limit: usize,
    ) -> Result<Vec<SmallPackRecord>> {
        self.scrub_packs_in_range(after_pack_id, i64::MAX as u64, limit)
    }

    pub(crate) fn next_scrub_packs_page(
        &self,
        bounds: &ScrubPageBounds,
        after_pack_id: u64,
        limit: usize,
    ) -> Result<Vec<SmallPackRecord>> {
        self.scrub_packs_in_range(after_pack_id, bounds.last_pack, limit)
    }

    fn scrub_packs_in_range(
        &self,
        after_pack_id: u64,
        last_pack_id: u64,
        limit: usize,
    ) -> Result<Vec<SmallPackRecord>> {
        if after_pack_id >= last_pack_id || limit == 0 {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT {PACK_COLUMNS} FROM small_packs
             WHERE pack_id > ?1 AND pack_id <= ?2 ORDER BY pack_id LIMIT ?3",
        ))?;
        let rows = stmt.query_map(
            params![
                after_pack_id,
                last_pack_id,
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            read_pack,
        )?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn set_pack_replica(&mut self, id: u64, replica_disk: u32) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            let updated = tx.execute(
                "UPDATE small_packs SET replica_disk_idx = ?2
                 WHERE pack_id = ?1 AND replica_disk_idx IS NULL
                   AND live_count > 0 AND disk_idx <> ?2",
                params![id, replica_disk],
            )?;
            if updated != 1 {
                return Err(PoolError::InvalidPoolState(format!(
                    "pack {id} cannot accept a replica on member {replica_disk}"
                )));
            }
            Ok(())
        })?;
        self.invalidate_sql_usage(UsageSqlChanges { pack: true, ..Default::default() });
        Ok(())
    }

    pub(crate) fn update_pack_disk(&mut self, id: u64, new_disk: u32) -> Result<()> {
        let pack = self.small_pack(id)?;
        if pack.disk_idx == new_disk {
            return Ok(());
        }
        self.commit(self.next_file_id, |tx| {
            tx.execute(
                "UPDATE small_packs SET disk_idx = ?2 WHERE pack_id = ?1",
                params![id, new_disk],
            )?;
            schedule_pack_cleanup(tx, SmallPackRecord { replica_disk_idx: None, ..pack })?;
            Ok(())
        })?;
        self.invalidate_sql_usage(UsageSqlChanges { pack: true, ..Default::default() });
        Ok(())
    }

    pub(crate) fn update_pack_replica_disk(&mut self, id: u64, new_replica_disk: u32) -> Result<()> {
        let pack = self.small_pack(id)?;
        if pack.disk_idx == new_replica_disk {
            return Err(PoolError::InvalidPoolState(format!(
                "pack {id} already has its primary on member {new_replica_disk}"
            )));
        }
        let old_replica_disk = pack.replica_disk_idx;
        if old_replica_disk == Some(new_replica_disk) {
            return Ok(());
        }
        self.commit_full(|tx| {
            let updated = tx.execute(
                "UPDATE small_packs SET replica_disk_idx = ?2
                 WHERE pack_id = ?1 AND disk_idx = ?3 AND replica_disk_idx IS ?4",
                params![id, new_replica_disk, pack.disk_idx, old_replica_disk],
            )?;
            if updated != 1 {
                return Err(PoolError::InvalidPoolState(format!(
                    "pack {id} changed during replica relocation"
                )));
            }
            if let Some(disk_idx) = old_replica_disk {
                schedule_pack_cleanup(tx, SmallPackRecord {
                    disk_idx,
                    replica_disk_idx: None,
                    ..pack
                })?;
            }
            Ok(())
        })?;
        self.invalidate_sql_usage(UsageSqlChanges { pack: true, ..Default::default() });
        Ok(())
    }

    pub(crate) fn packed_usage(&self) -> Result<(u64, u64)> {
        packed_usage(&self.conn)
    }

    pub(crate) fn last_backup_gen(&self) -> Result<u64> {
        Ok(self.conn.query_row(
            "SELECT last_backup_gen FROM pack_state WHERE id = 1",
            [],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn set_last_backup_gen(&self, generation: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE pack_state SET last_backup_gen = ?1 WHERE id = 1",
            [generation],
        )?;
        Ok(())
    }

    pub(crate) fn backup_to_members(
        &mut self,
        meta_dir: &Path,
        roots: &[(u32, PathBuf)],
        mask: Option<&crate::PayloadMask>,
    ) -> Result<crate::meta_backup::SnapshotPublishReport> {
        self.sync()?;
        crate::meta_backup::backup_meta_report(&self.conn, meta_dir, roots, mask)
    }

    pub(crate) fn node_path(&self, id: u64) -> Result<String> {
        let mut parts = Vec::new();
        let mut id = id;
        while id != ROOT_ID {
            let entry = self.entry(id)?;
            parts.push(entry.name.as_str());
            id = entry.parent_id;
        }
        parts.reverse();
        Ok(parts.join("/"))
    }
}

pub(super) fn packed_usage(conn: &Connection) -> Result<(u64, u64)> {
    let replicated: bool = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('small_packs') WHERE name = 'replica_disk_idx')",
    )?.query_row([], |row| row.get(0))?;
    let sql = if replicated {
        "SELECT COALESCE(SUM(live_bytes), 0),
                COALESCE(SUM((stored_len + ?1) * CASE WHEN replica_disk_idx IS NULL THEN 1 ELSE 2 END), 0)
         FROM small_packs"
    } else {
        "SELECT COALESCE(SUM(live_bytes), 0), COALESCE(SUM(stored_len + ?1), 0) FROM small_packs"
    };
    Ok(conn.prepare_cached(sql)?.query_row([crate::pack::HEADER_LEN], |row| Ok((row.get(0)?, row.get(1)?)))?)
}

pub(super) fn packed_usage_breakdown(conn: &Connection) -> Result<PackUsageBreakdown> {
    packed_usage_with_pending_copies(conn, |_, _, len| len)
}

pub(super) fn packed_usage_with_pending_copies(
    conn: &Connection,
    mut pending_copy: impl FnMut(u32, u64, u64) -> u64,
) -> Result<PackUsageBreakdown> {
    let mut usage = PackUsageBreakdown::default();
    let mut packs = conn.prepare_cached(&format!("SELECT {PACK_COLUMNS} FROM small_packs"))?;
    for pack in packs.query_map([], read_pack)? {
        let pack = pack?;
        let copies = 1 + u64::from(pack.replica_disk_idx.is_some());
        let stored_len = pack.stored_len as u64;
        if pack.live_bytes == 0 {
            for disk in [Some(pack.disk_idx), pack.replica_disk_idx].into_iter().flatten() {
                usage.pending_reclaim_bytes +=
                    pending_copy(disk, pack.pack_id, pack.physical_len());
            }
            continue;
        }
        usage.logical_bytes += pack.live_bytes;
        // Older pack rows can lack the original total. All of their payload
        // is attributed to the live entries until the pack is rewritten.
        usage.payload_bytes += if pack.total_bytes <= pack.live_bytes {
            stored_len
        } else {
            (u128::from(stored_len) * u128::from(pack.live_bytes) / u128::from(pack.total_bytes)) as u64
        };
        usage.pack_physical_bytes += pack.physical_len() * copies;
    }

    let mut cleanup = conn.prepare_cached(
        "WITH copies AS (
            SELECT pack_id, disk_idx FROM pending_pack_cleanup
            UNION
            SELECT pack_id, disk_idx FROM pending_pack_replica_cleanup
        )
        SELECT c.pack_id, c.disk_idx, coalesce(s.frame_len, p.stored_len + ?1, 0)
        FROM copies c
        LEFT JOIN pending_pack_cleanup_sizes s USING (pack_id)
        LEFT JOIN small_packs p USING (pack_id)
        WHERE p.pack_id IS NULL OR (c.disk_idx != p.disk_idx AND c.disk_idx IS NOT p.replica_disk_idx)",
    )?;
    let mut rows = cleanup.query([crate::pack::HEADER_LEN])?;
    while let Some(row) = rows.next()? {
        usage.pending_reclaim_bytes +=
            pending_copy(row.get(1)?, row.get(0)?, row.get(2)?);
    }
    Ok(usage)
}

fn read_pack(row: &rusqlite::Row<'_>) -> rusqlite::Result<SmallPackRecord> {
    let codec = match row.get::<_, u8>(4)? {
        0 => StoredCodec::Raw,
        1 => StoredCodec::Lz4,
        2 => StoredCodec::Zstd,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(SmallPackRecord {
        pack_id: row.get(0)?,
        disk_idx: row.get(1)?,
        stored_len: row.get(2)?,
        raw_len: row.get(3)?,
        codec,
        live_bytes: row.get(5)?,
        live_count: row.get(6)?,
        created_ns: row.get(7)?,
        replica_disk_idx: row.get(8)?,
        total_count: row.get(9)?,
        total_bytes: row.get(10)?,
    })
}

fn read_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<SmallPackEntry> {
    Ok(SmallPackEntry {
        file_id: row.get(0)?,
        pack_id: row.get(1)?,
        offset_in_pack: row.get(2)?,
        len: row.get(3)?,
        write_gen: row.get(4)?,
        file_offset: row.get(5)?,
    })
}

fn insert_pack(tx: &Transaction<'_>, pack: &SmallPackRecord) -> Result<()> {
    tx.execute(
        &format!("INSERT INTO small_packs ({PACK_COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, ?6, ?7, ?8, ?9)"),
        params![
            pack.pack_id,
            pack.disk_idx,
            pack.stored_len,
            pack.raw_len,
            pack.codec as u8,
            pack.created_ns,
            pack.replica_disk_idx,
            pack.total_count,
            pack.total_bytes,
        ],
    )?;
    Ok(())
}

fn schedule_pack_cleanup(tx: &Transaction<'_>, pack: SmallPackRecord) -> Result<()> {
    tx.execute("INSERT INTO pending_pack_cleanup VALUES (?1, ?2)", params![pack.pack_id, pack.disk_idx])?;
    tx.execute(
        "INSERT INTO pending_pack_cleanup_sizes VALUES (?1, ?2)",
        params![pack.pack_id, pack.physical_len()],
    )?;
    if let Some(replica) = pack.replica_disk_idx {
        tx.execute("INSERT INTO pending_pack_replica_cleanup VALUES (?1, ?2)", params![pack.pack_id, replica])?;
    }
    Ok(())
}

fn publish_pack_counts(
    tx: &Transaction<'_>,
    pack: &SmallPackRecord,
    bytes: usize,
    count: usize,
) -> Result<()> {
    if count == 0 {
        tx.execute("DELETE FROM small_packs WHERE pack_id = ?1", [pack.pack_id])?;
        schedule_pack_cleanup(tx, *pack)?;
    } else {
        tx.execute(
            "UPDATE small_packs SET live_bytes = ?2, live_count = ?3 WHERE pack_id = ?1",
            params![pack.pack_id, bytes, count],
        )?;
    }
    Ok(())
}

fn debit_pack(tx: &Transaction<'_>, pack_id: u64, len: usize) -> Result<()> {
    tx.execute("UPDATE small_packs SET live_bytes = live_bytes - ?2, live_count = live_count - 1 WHERE pack_id = ?1",
        params![pack_id, len])?;
    Ok(())
}

pub(super) fn invalidate_entry(tx: &Transaction<'_>, file: u64) -> Result<Option<u64>> {
    let old = tx
        .prepare_cached("DELETE FROM small_pack_entries WHERE file_id = ?1 RETURNING pack_id, len")?
        .query_row([file], |row| {
            Ok((row.get::<_, u64>(0)?, row.get::<_, usize>(1)?))
        })
        .optional()?;
    if let Some((pack, len)) = old {
        debit_pack(tx, pack, len)?;
        Ok(Some(pack))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
#[path = "../tests/phase1/meta_index_sync.rs"]
mod index_sync_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PoolEngine, PoolInitOptions};

    fn setup(dir: &Path) -> PoolManifest {
        let roots = [dir.join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(dir.join("ssd")),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn insert_scrub_test_pack(store: &mut MetaStore, pack_id: u64) -> SmallPackRecord {
        let pack = SmallPackRecord {
            pack_id,
            disk_idx: 0,
            replica_disk_idx: None,
            stored_len: 100,
            raw_len: 120,
            codec: StoredCodec::Lz4,
            live_bytes: 0,
            live_count: 0,
            total_count: 2,
            total_bytes: 110,
            created_ns: 25,
        };
        let tx = store.conn.transaction().unwrap();
        insert_pack(&tx, &pack).unwrap();
        tx.commit().unwrap();
        pack
    }

    #[test]
    fn pack_member_queries_include_either_copy_and_count_blockers() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = setup(dir.path());
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        store.register_member(1).unwrap();
        let primary = insert_scrub_test_pack(&mut store, 1);
        let replica = insert_scrub_test_pack(&mut store, 2);
        let single = insert_scrub_test_pack(&mut store, 3);
        store.update_pack_replica_disk(primary.pack_id, 1).unwrap();
        store.update_pack_disk(replica.pack_id, 1).unwrap();
        store.finish_pack_cleanup(replica.pack_id).unwrap();
        store.update_pack_replica_disk(replica.pack_id, 0).unwrap();

        let ids = |packs: Vec<SmallPackRecord>| {
            packs.into_iter().map(|pack| pack.pack_id).collect::<Vec<_>>()
        };
        assert_eq!(ids(store.packs_on_member(0).unwrap()), [primary.pack_id, single.pack_id]);
        assert_eq!(ids(store.packs_touching_member(0).unwrap()), [1, 2, 3]);
        assert_eq!(ids(store.packs_touching_member(1).unwrap()), [1, 2]);
        assert!(store.packs_touching_member(2).unwrap().is_empty());
        assert!(store.pending_pack_cleanups().unwrap().is_empty());
        assert_eq!(store.count_blocking_replicated_packs(0, 0).unwrap(), 2);
        assert_eq!(store.count_blocking_replicated_packs(1, 1).unwrap(), 2);
        assert_eq!(store.count_blocking_replicated_packs(0, 2).unwrap(), 0);
        assert_eq!(store.count_blocking_replicated_packs(2, 0).unwrap(), 0);
    }

    #[test]
    fn pack_replica_relocation_journals_only_the_old_replica_and_invalidates_usage() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = setup(dir.path());
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        for disk in [1, 2, 3] {
            store.register_member(disk).unwrap();
        }
        let mut file = store.create("packed", NodeKind::File, 0).unwrap();
        file.size = 100;
        store.publish_batch(&[file.clone()], &[], &[], &[]).unwrap();
        let (id, write_gen) = store.allocate_pack_id_and_gens(1).unwrap();
        let pack = SmallPackRecord {
            pack_id: id,
            disk_idx: 0,
            replica_disk_idx: Some(1),
            stored_len: 100,
            raw_len: 120,
            codec: StoredCodec::Lz4,
            live_bytes: 0,
            live_count: 0,
            total_count: 1,
            total_bytes: 100,
            created_ns: 25,
        };
        let entry = SmallPackEntry {
            file_id: file.id,
            pack_id: id,
            file_offset: 0,
            offset_in_pack: 20,
            len: 100,
            write_gen,
        };
        assert_eq!(store.commit_small_pack(&pack, &[(entry, file, false)]).unwrap(), [entry.file_id]);
        let usage = |store: &mut MetaStore| store.cached_meta_usage_summary(store.stripe_size).unwrap().pack_usage;
        assert_eq!(usage(&mut store).pending_reclaim_bytes, 0);
        let rev = store.usage_rev();
        let generation = store.generation();
        assert!(matches!(store.update_pack_replica_disk(id, 0), Err(PoolError::InvalidPoolState(_))));
        store.update_pack_replica_disk(id, 1).unwrap();
        assert_eq!(store.usage_rev(), rev);
        assert_eq!(store.generation(), generation);
        assert!(store.pending_pack_cleanups().unwrap().is_empty());

        store.update_pack_replica_disk(id, 2).unwrap();
        assert_eq!(store.usage_rev().1, rev.1 + 1);
        assert_eq!(usage(&mut store).pack_physical_bytes, pack.physical_len() * 2);
        assert_eq!(usage(&mut store).pending_reclaim_bytes, pack.physical_len());
        assert!(store.packs_touching_member(1).unwrap().is_empty());
        assert_eq!(store.packs_touching_member(2).unwrap()[0].pack_id, id);

        // A retry is harmless, and a second move cannot overwrite the queued cleanup.
        drop(store);
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        store.update_pack_replica_disk(id, 2).unwrap();
        let rev = store.usage_rev();
        assert!(store.update_pack_replica_disk(id, 3).is_err());
        assert_eq!(store.usage_rev(), rev);
        let moved = store.small_pack(id).unwrap();
        assert_eq!((moved.disk_idx, moved.replica_disk_idx), (0, Some(2)));
        assert_eq!(store.get_small_pack_entry(entry.file_id).unwrap().unwrap().pack_id, id);
        assert_eq!(store.pending_pack_cleanups().unwrap(), [(id, 1, None)]);
        store.unpack_small_file(entry.file_id).unwrap();
        assert!(store.list_empty_packs().unwrap().is_empty());
        store.finish_pack_cleanup(id).unwrap();
        store.mark_pack_cleanup(store.list_empty_packs().unwrap()[0]).unwrap();
        assert_eq!(store.pending_pack_cleanups().unwrap(), [(id, 0, Some(2))]);
    }

    #[test]
    fn pack_scrub_state_persists_and_rechecks_changes_failures_and_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = setup(dir.path());
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let pack = insert_scrub_test_pack(&mut store, 1);
        let sig = pack_physical_signature(&pack);
        let generation = store.generation();
        assert!(!store.should_skip_incremental_pack(&pack, 10, None).unwrap());
        store.record_pack_scrub_outcome(1, &sig, 10, true).unwrap();
        assert_eq!(
            store.pack_scrub_state(1).unwrap().unwrap(),
            PhysicalScrubState {
                last_verified_sig: String::new(),
                last_verified_at_ns: 0,
                unresolved: true,
            }
        );
        store.record_pack_scrub_outcome(1, &sig, 20, false).unwrap();
        assert!(store
            .should_skip_incremental_pack(&pack, 29, Some(10))
            .unwrap());
        assert!(!store
            .should_skip_incremental_pack(&pack, 30, Some(10))
            .unwrap());
        store
            .record_pack_scrub_outcome(1, "changed", 30, true)
            .unwrap();
        store
            .record_pack_scrub_outcome(1, "changed again", 31, true)
            .unwrap();
        drop(store);

        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        assert_eq!(store.generation(), generation);
        let state = store.pack_scrub_state(1).unwrap().unwrap();
        assert_eq!(state.last_verified_sig, sig);
        assert_eq!(state.last_verified_at_ns, 20);
        assert!(state.unresolved);
        assert!(!store.should_skip_incremental_pack(&pack, 31, None).unwrap());
        store.record_pack_scrub_outcome(1, &sig, 32, false).unwrap();
        assert!(store.should_skip_incremental_pack(&pack, 32, None).unwrap());

        for changed in [
            SmallPackRecord {
                replica_disk_idx: Some(1),
                ..pack
            },
            SmallPackRecord {
                disk_idx: 1,
                ..pack
            },
            SmallPackRecord {
                created_ns: pack.created_ns + 1,
                ..pack
            },
            SmallPackRecord { pack_id: 2, ..pack },
        ] {
            assert_ne!(pack_physical_signature(&changed), sig);
            assert!(!store
                .should_skip_incremental_pack(&changed, 32, None)
                .unwrap());
        }
        store.delete_pack_scrub_state(1).unwrap();
        assert!(store.pack_scrub_state(1).unwrap().is_none());
        store.record_pack_scrub_outcome(1, &sig, 32, false).unwrap();
        store.mark_pack_cleanup(pack).unwrap();
        store.record_pack_scrub_outcome(1, &sig, 33, false).unwrap();
        assert!(store.pack_scrub_state(1).unwrap().is_none());
    }

    #[test]
    fn pack_scrub_pages_follow_keys_and_exclude_new_generations() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = setup(dir.path());
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        for id in [9, 1, 4] {
            insert_scrub_test_pack(&mut store, id);
        }
        let bounds = store.scrub_page_bounds().unwrap();
        insert_scrub_test_pack(&mut store, 12);

        let mut after = 0;
        let mut ids = Vec::new();
        loop {
            let page = store.next_scrub_packs_page(&bounds, after, 2).unwrap();
            let Some(last) = page.last() else { break };
            assert!(last.pack_id > after);
            after = last.pack_id;
            ids.extend(page.into_iter().map(|pack| pack.pack_id));
        }
        assert_eq!(ids, [1, 4, 9]);
        assert!(store.scrub_packs_page(0, 0).unwrap().is_empty());
        assert_eq!(store.scrub_packs_page(9, 2).unwrap()[0].pack_id, 12);
    }

    #[test]
    fn opens_legacy_v4_without_pack_tables() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = setup(dir.path());
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let id = store.create("old-file", NodeKind::File, 0).unwrap().id;
        let generation = store.generation();
        store
            .conn
            .execute_batch(
                "DROP TABLE small_pack_entries;
             DROP TABLE small_packs;
             DROP TABLE pack_state;
             DROP TABLE pending_pack_cleanup;",
            )
            .unwrap();
        drop(store);
        assert_eq!(manifest.format_version, 4);
        MetaStore::inspect_stats(&manifest.meta_dir, &manifest.pool_id, 4096).unwrap();
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        assert_eq!(store.stat_path("old-file").unwrap().id, id);
        assert_eq!(store.generation(), generation);
        assert_eq!(store.last_backup_gen().unwrap(), 0);
        assert!(store.all_small_packs().unwrap().is_empty());
        assert_eq!(store.allocate_pack_id_and_gens(2).unwrap(), (1, 1));
        assert_eq!(store.allocate_pack_id_and_gens(1).unwrap(), (2, 3));
    }

    #[test]
    fn optimistic_commit_skips_changed_dirty_and_already_packed_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = setup(dir.path());
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let nodes: Vec<_> = ["unpack", "delete", "changed", "dirty"]
            .into_iter()
            .map(|path| {
                let mut entry = store.create(path, NodeKind::File, 0).unwrap();
                entry.size = 100;
                store
                    .publish_batch(&[entry.clone()], &[], &[], &[])
                    .unwrap();
                entry
            })
            .collect();
        let id = nodes[2].id;
        store
            .set_times_and_attrs(id, None, None, Some(nodes[2].modified_ns + 1), None)
            .unwrap();
        store
            .publish_batch(&[], &[(nodes[3].id, 0)], &[], &[])
            .unwrap();
        let (pack_id, first) = store.allocate_pack_id_and_gens(nodes.len()).unwrap();
        let pack = SmallPackRecord {
            replica_disk_idx: None,
            pack_id,
            disk_idx: 0,
            raw_len: 1000,
            stored_len: 501,
            codec: StoredCodec::Zstd,
            live_bytes: 1234,
            live_count: 1234,
            total_count: nodes.len() as u64,
            total_bytes: 100 * nodes.len() as u64,
            created_ns: now_ns(),
        };
        let entries: Vec<_> = nodes
            .iter()
            .enumerate()
            .map(|(i, entry)| {
                (
                    SmallPackEntry {
                        file_id: entry.id,
                        pack_id,
                        file_offset: 0,
                        offset_in_pack: 100 + i * 100,
                        len: 100,
                        write_gen: first + i as u64,
                    },
                    entry.clone(),
                    false,
                )
            })
            .collect();
        let check = |store: &mut MetaStore| {
            let cached = store.cached_meta_usage_summary(store.stripe_size).unwrap();
            assert_eq!(cached, store.recompute_cached_usage_from_scratch().unwrap());
            cached
        };
        assert_eq!(check(&mut store).unpacked_tail_bytes, 400);
        assert_eq!(
            store.commit_small_pack(&pack, &entries).unwrap(),
            [nodes[0].id, nodes[1].id]
        );
        assert_eq!(check(&mut store).unpacked_tail_bytes, 200);
        let record = store.small_pack(pack_id).unwrap();
        assert_eq!((record.live_count, record.live_bytes), (2, 200));
        assert_eq!(packed_usage_breakdown(&store.conn).unwrap(), PackUsageBreakdown {
            logical_bytes: 200,
            payload_bytes: 250,
            pack_physical_bytes: pack.physical_len(),
            pending_reclaim_bytes: 0,
        });
        store.register_member(1).unwrap();
        store.set_pack_replica(pack_id, 1).unwrap();
        assert_eq!(check(&mut store).pack_usage.pack_physical_bytes, 2 * pack.physical_len());
        let other = SmallPackRecord {
            pack_id: store.allocate_pack_id_and_gens(0).unwrap().0,
            ..pack
        };
        assert!(store
            .commit_small_pack(&other, &entries)
            .unwrap()
            .is_empty());
        assert_eq!(store.pending_pack_cleanups().unwrap(), [(other.pack_id, 0, None)]);
        assert_eq!(check(&mut store).pack_usage.pending_reclaim_bytes, other.physical_len());
        assert_eq!(store.unpack_small_file(nodes[0].id).unwrap(), Some(pack_id));
        assert_eq!(check(&mut store).unpacked_tail_bytes, 300);
        assert_eq!(store.unpack_small_file(nodes[0].id).unwrap(), None);
        let record = store.small_pack(pack_id).unwrap();
        assert_eq!((record.live_count, record.live_bytes), (1, 100));
        assert_eq!(packed_usage_breakdown(&store.conn).unwrap(), PackUsageBreakdown {
            logical_bytes: 100,
            payload_bytes: 125,
            pack_physical_bytes: 2 * pack.physical_len(),
            pending_reclaim_bytes: other.physical_len(),
        });
        store.delete("delete").unwrap();
        assert_eq!(check(&mut store).pack_usage.logical_bytes, 0);
        let record = store.small_pack(pack_id).unwrap();
        assert_eq!((record.live_count, record.live_bytes), (0, 0));
        assert!(!store.needs_file_cleanup(nodes[1].id).unwrap());
        store.mark_pack_cleanup(record).unwrap();
        check(&mut store);
        store.finish_pack_cleanup(pack_id).unwrap();
        assert_eq!(check(&mut store).pack_usage.pending_reclaim_bytes, other.physical_len());
        let rev = store.usage_rev();
        store.finish_pack_cleanup(pack_id).unwrap();
        assert_eq!(store.usage_rev(), rev);
        let before_reopen = check(&mut store);
        drop(store);
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        assert_eq!(check(&mut store), before_reopen);
    }
}
