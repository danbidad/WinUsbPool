use super::*;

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

#[derive(Clone, Copy, Debug)]
pub(crate) struct SmallPackEntry {
    pub file_id: u64,
    pub pack_id: u64,
    pub file_offset: u64,
    pub offset_in_pack: usize,
    pub len: usize,
    pub write_gen: u64,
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
        CREATE INDEX IF NOT EXISTS idx_small_pack_entries_pack ON small_pack_entries(pack_id);
        CREATE INDEX IF NOT EXISTS idx_small_packs_disk ON small_packs(disk_idx);
        CREATE INDEX IF NOT EXISTS idx_pack_candidate_nodes ON nodes(size, modified_ns, parent_id, last_write_ns)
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
    tx.commit()?;
    Ok(())
}

const PACK_COLUMNS: &str =
    "pack_id, disk_idx, stored_len, raw_len, codec, live_bytes, live_count, created_ns, replica_disk_idx, total_count, total_bytes";
const ENTRY_COLUMNS: &str = "file_id, pack_id, offset_in_pack, len, write_gen, file_offset";
const ELIGIBLE: &str = "kind = 0 AND tier = 0 AND (size % ?1) > 0
    AND NOT EXISTS (SELECT 1 FROM small_pack_entries WHERE file_id = nodes.id)";

pub(super) fn load_entries(conn: &Connection) -> Result<HashMap<u64, SmallPackEntry>> {
    let mut stmt = conn.prepare(&format!("SELECT {ENTRY_COLUMNS} FROM small_pack_entries"))?;
    let rows = stmt.query_map([], |row| {
        let entry = read_entry(row)?;
        Ok((entry.file_id, entry))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

impl MetaStore {
    pub(crate) fn allocate_write_gens(&mut self, count: usize) -> Result<u64> {
        let first: i64 = self.conn.query_row(
            "SELECT next_write_gen FROM pack_state WHERE id = 1",
            [],
            |row| row.get(0),
        )?;
        let next = i64::try_from(count)
            .ok()
            .and_then(|count| first.checked_add(count));
        let next = next
            .filter(|_| first > 0)
            .ok_or_else(|| PoolError::InvalidPoolState("write generation exhausted".into()))?;
        self.conn.execute(
            "UPDATE pack_state SET next_write_gen = ?1 WHERE id = 1",
            [next],
        )?;
        Ok(first as u64)
    }

    pub(crate) fn allocate_pack_id_and_gens(&mut self, entry_count: usize) -> Result<(u64, u64)> {
        let tx = self.conn.transaction()?;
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
        let mut committed = Vec::new();
        let mut packed_entries = Vec::new();
        let mut changed_ranges: BTreeMap<_, _> = entries.iter()
            .filter(|(_, node, from_ram)| *from_ram && !self.lost_ranges(node.id).is_empty())
            .map(|(entry, node, _)| {
                let mut ranges = self.lost_ranges(node.id).to_vec();
                subtract_range(&mut ranges, entry.file_offset, node.size);
                (node.id, ranges)
            })
            .collect();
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
                    invalidate_entry(tx, node.id)?;
                    update(tx, node)?;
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
        for (id, ranges) in changed_ranges {
            self.update_lost_ranges(id, ranges);
        }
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
        Ok(removed)
    }

    pub(crate) fn list_pack_candidates(
        &self,
        stripe_size: u64,
        cutoff_ns: i64,
        limit: usize,
    ) -> Result<Vec<u64>> {
        let order = if cutoff_ns == i64::MAX {
            "modified_ns, parent_id, id"
        } else {
            "parent_id, modified_ns, id"
        };
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT id FROM nodes WHERE {ELIGIBLE}
             AND modified_ns <= ?2 AND last_write_ns <= ?2
             ORDER BY {order} LIMIT ?3"
        ))?;
        let rows = stmt.query_map(params![stripe_size, cutoff_ns, limit], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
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

    pub(crate) fn count_unpacked_small_files(&self, stripe_size: u64) -> Result<(u64, u64)> {
        Ok(self
            .conn
            .prepare_cached(&format!(
                "SELECT COUNT(*), COALESCE(SUM(size % ?1), 0) FROM nodes WHERE {ELIGIBLE}"
            ))?
            .query_row([stripe_size], |row| Ok((row.get(0)?, row.get(1)?)))?)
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
        self.packs("WHERE live_count = 0", [])
    }

    pub(crate) fn list_gc_candidate_packs(&self) -> Result<Vec<SmallPackRecord>> {
        self.packs(
            "WHERE live_count > 0 AND (
                (total_count > 0 AND live_count < total_count
                    AND (live_bytes * 2 <= total_bytes OR live_count * 2 <= total_count))
                OR (total_count = 0 AND live_bytes * 2 <= raw_len)
            )",
            [],
        )
    }

    pub(crate) fn backfill_pack_totals(&self, id: u64, count: u64, bytes: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE small_packs SET total_count = ?2, total_bytes = ?3 WHERE pack_id = ?1",
            params![id, count, bytes],
        )?;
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
        Ok(())
    }

    pub(crate) fn mark_pack_cleanup(&mut self, pack: SmallPackRecord) -> Result<()> {
        let id = pack.pack_id;
        let disk = pack.disk_idx;
        self.with_full_sync(|meta| {
            let tx = meta.conn.transaction()?;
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
            Ok(())
        })
    }

    pub(crate) fn finish_pack_cleanup(&self, id: u64) -> Result<()> {
        self.conn
            .execute("DELETE FROM pending_pack_cleanup WHERE pack_id = ?1", [id])?;
        Ok(())
    }

    pub(crate) fn pending_pack_cleanups(&self) -> Result<Vec<(u64, u32, Option<u32>)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT pack_id, p.disk_idx, r.disk_idx
                FROM pending_pack_cleanup p LEFT JOIN pending_pack_replica_cleanup r USING (pack_id)")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn packs_on_member(&self, disk: u32) -> Result<Vec<SmallPackRecord>> {
        self.packs("WHERE disk_idx = ?1", [disk])
    }

    pub(crate) fn all_small_packs(&self) -> Result<Vec<SmallPackRecord>> {
        self.packs("", [])
    }

    pub(crate) fn update_pack_disk(&mut self, id: u64, new_disk: u32) -> Result<()> {
        let source = self.small_pack(id)?.disk_idx;
        if source == new_disk {
            return Ok(());
        }
        self.commit(self.next_file_id, |tx| {
            tx.execute(
                "UPDATE small_packs SET disk_idx = ?2 WHERE pack_id = ?1",
                params![id, new_disk],
            )?;
            tx.execute(
                "INSERT INTO pending_pack_cleanup VALUES (?1, ?2)",
                params![id, source],
            )?;
            Ok(())
        })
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
    ) -> Result<()> {
        let generation = self.generation() as u64;
        if generation > self.last_backup_gen()? {
            self.sync()?;
            if crate::meta_backup::backup_meta_to_members(
                &self.conn, meta_dir, roots, generation, mask,
            )? {
                self.set_last_backup_gen(generation)?;
            } else {
                eprintln!("usbpool: no member accepted metadata backup generation {generation}");
            }
        }
        Ok(())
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
            stored_len: 500,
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
        assert_eq!(
            store.commit_small_pack(&pack, &entries).unwrap(),
            [nodes[0].id, nodes[1].id]
        );
        let record = store.small_pack(pack_id).unwrap();
        assert_eq!((record.live_count, record.live_bytes), (2, 200));
        let other = SmallPackRecord {
            pack_id: store.allocate_pack_id_and_gens(0).unwrap().0,
            ..pack
        };
        assert!(store
            .commit_small_pack(&other, &entries)
            .unwrap()
            .is_empty());
        assert_eq!(store.pending_pack_cleanups().unwrap(), [(other.pack_id, 0, None)]);
        assert_eq!(store.unpack_small_file(nodes[0].id).unwrap(), Some(pack_id));
        assert_eq!(store.unpack_small_file(nodes[0].id).unwrap(), None);
        let record = store.small_pack(pack_id).unwrap();
        assert_eq!((record.live_count, record.live_bytes), (1, 100));
        store.delete("delete").unwrap();
        let record = store.small_pack(pack_id).unwrap();
        assert_eq!((record.live_count, record.live_bytes), (0, 0));
        assert!(!store.needs_file_cleanup(nodes[1].id).unwrap());
    }
}
