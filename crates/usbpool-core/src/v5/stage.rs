use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::Arc;

use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use uuid::Uuid;

use super::codec::{self, Hash};
use super::pool::BufferedStripe;
use super::index;
use super::replay::Scan;
use super::writer::Stripes;
use crate::mask::DOMAIN_STAGE;
use crate::{FileEntry, FileTier, NodeKind, PayloadMask, PoolError, Result};

pub(super) struct PreparedStripe {
    pub file: u64,
    pub idx: u64,
    pub ram_version: u64,
    pub data: Arc<Vec<u8>>,
    end: u64,
    pub(super) modified: i64,
    hash: Hash,
}

pub(crate) const DB_NAME: &str = "commit-v5-stage.db";

const SCHEMA: &str = "
CREATE TABLE v5_base (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 pool_id BLOB NOT NULL CHECK(length(pool_id)=16),
 head_hash BLOB NOT NULL CHECK(length(head_hash)=32),
 counter INTEGER NOT NULL CHECK(counter>=0)
);
CREATE TABLE v5_pending (
 tx_id BLOB PRIMARY KEY CHECK(length(tx_id)=16),
 parent_hash BLOB NOT NULL CHECK(length(parent_hash)=32),
 file_id INTEGER NOT NULL, dirty_versions BLOB NOT NULL
);
CREATE TABLE dirty (
 file_id INTEGER NOT NULL, idx INTEGER NOT NULL, version INTEGER NOT NULL,
 logical_end INTEGER NOT NULL, modified INTEGER NOT NULL, data BLOB NOT NULL,
 data_hash BLOB NOT NULL CHECK(length(data_hash)=32),
 PRIMARY KEY(file_id, idx)
);";

// Local only. A pending publication always covers the entire queue.
const DELETE_QUEUE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS v5_deletes (
 file_id INTEGER PRIMARY KEY, parent_hash BLOB NOT NULL
);";

const STAGED_NODE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS v5_staged_nodes (
 file_id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL, name TEXT NOT NULL,
 kind INTEGER NOT NULL, size INTEGER NOT NULL, created_ns INTEGER NOT NULL,
 modified_ns INTEGER NOT NULL, accessed_ns INTEGER NOT NULL,
 attributes INTEGER NOT NULL, tier INTEGER NOT NULL, truncate_floor INTEGER
);
CREATE TABLE IF NOT EXISTS v5_staged_node_epochs (
 file_id INTEGER PRIMARY KEY, epoch INTEGER NOT NULL, truncate_epoch INTEGER
);
CREATE TABLE IF NOT EXISTS v5_pending_nodes (
 file_id INTEGER PRIMARY KEY, epoch INTEGER NOT NULL, truncates INTEGER NOT NULL
);";

pub(super) struct Stage {
    conn: Connection,
    stripe: usize,
    mask: Option<PayloadMask>,
    unsynced_wal: bool,
    // Include legacy node rows even when no epoch was recorded for them.
    staged_node_ids: BTreeSet<u64>,
    base_head: Option<Hash>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct StagedStripeMeta {
    pub version: u64,
    pub logical_end: u64,
    pub modified: i64,
    pub ram_version: Option<u64>,
}

pub(super) struct StagedNode {
    pub entry: FileEntry,
    pub truncate_floor: Option<u64>,
}

// For each published overlay node, store the snapshot epoch and whether that
// snapshot included its truncate. A concurrent local flush can supersede it.
pub(super) type NodeEpochs = BTreeMap<u64, (u64, bool)>;

pub(super) struct Batch {
    pub file_id: u64,
    pub size: u64,
    pub modified: i64,
    pub stripes: Stripes,
    pub versions: Vec<(u64, u64)>,
}

pub(super) fn valid_len(width: usize, idx: u64, end: u64) -> usize {
    end.saturating_sub(idx.saturating_mul(width as u64)).min(width as u64) as usize
}

pub(super) struct FrozenRows {
    stripe: usize,
    mask: Option<PayloadMask>,
    rows: Vec<(u64, u64, StagedStripeMeta, Vec<u8>, Vec<u8>)>,
}

impl FrozenRows {
    pub fn bytes(&self) -> usize {
        self.rows.iter().map(|row| row.3.len()).sum()
    }

    pub fn files(&self) -> impl Iterator<Item = u64> + '_ {
        self.rows.iter().map(|row| row.0)
    }

    pub fn decode(self) -> Result<Vec<Batch>> {
        let mut grouped = BTreeMap::<u64, Batch>::new();
        for (file_id, idx, meta, mut bytes, hash) in self.rows {
            if bytes.is_empty() || bytes.len() != valid_len(self.stripe, idx, meta.logical_end) || hash != codec::digest(&bytes) {
                return Err(PoolError::StaleOrForked);
            }
            if let Some(mask) = self.mask {
                mask.apply(DOMAIN_STAGE, file_id, idx, 0, &mut bytes);
            }
            let batch = grouped.entry(file_id).or_insert_with(|| Batch {
                file_id,
                size: 0,
                modified: i64::MIN,
                stripes: Stripes::new(),
                versions: Vec::new(),
            });
            batch.size = batch.size.max(meta.logical_end);
            batch.modified = batch.modified.max(meta.modified);
            batch.versions.push((idx, meta.version));
            batch.stripes.insert(idx, Arc::new(bytes));
        }
        for batch in grouped.values_mut() {
            batch.versions.sort_unstable_by_key(|&(idx, _)| idx);
        }
        Ok(grouped.into_values().collect())
    }
}

struct Pending {
    tx: Uuid,
    versions: Vec<(u64, u64, u64)>,
}

pub(super) struct PendingBindings {
    file_id: u64,
    versions: Vec<u8>,
    nodes: Vec<(u64, u64, bool)>,
}

impl PendingBindings {
    pub fn new(versions: &[(u64, u64, u64)], nodes: &NodeEpochs) -> Self {
        // Single-file pending rows use the legacy format, omitting each file ID.
        let single_file = versions
            .first()
            .map(|&(file, _, _)| file)
            .filter(|&first| versions.iter().all(|&(file, _, _)| file == first));
        let row_size = if single_file.is_some() { 16 } else { 24 };
        let mut encoded = Vec::with_capacity(4 + row_size * versions.len());
        encoded.extend((versions.len() as u32).to_le_bytes());
        for &(file, idx, version) in versions {
            if single_file.is_none() {
                encoded.extend(file.to_le_bytes());
            }
            encoded.extend(idx.to_le_bytes());
            encoded.extend(version.to_le_bytes());
        }
        Self {
            file_id: single_file.unwrap_or(0),
            versions: encoded,
            nodes: nodes
                .iter()
                .map(|(&id, &(epoch, truncates))| (id, epoch, truncates))
                .collect(),
        }
    }
}

impl Stage {
    pub fn pending_summary_read_only(dir: &Path, stripe: usize) -> Result<(u64, u64)> {
        let path = dir.join(DB_NAME);
        if !path.try_exists()? {
            return Ok((0, 0));
        }
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let has_dirty: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='dirty' AND type='table')",
            [],
            |row| row.get(0),
        )?;
        if !has_dirty {
            return Ok((0, 0));
        }

        let mut stmt = conn.prepare("SELECT idx, logical_end FROM dirty")?;
        let mut rows = stmt.query([])?;
        let (mut count, mut bytes) = (0, 0);
        while let Some(row) = rows.next()? {
            count += 1;
            bytes += valid_len(stripe, row.get(0)?, row.get(1)?) as u64;
        }
        Ok((count, bytes))
    }

    pub fn open(
        dir: &Path,
        committed: &Connection,
        scan: &Scan,
        pool: Uuid,
        stripe: usize,
        mask: Option<PayloadMask>,
    ) -> Result<Self> {
        let path = dir.join(DB_NAME);
        let existed = path.try_exists()?;
        if !existed {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
        }
        let mut conn = index::writable(&path)?;
        if !existed {
            let tx = conn.transaction()?;
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT INTO v5_base VALUES (1,?1,?2,0)",
                params![pool.as_bytes().as_slice(), scan.head().hash.as_slice()],
            )?;
            tx.commit()?;
        }
        conn.execute_batch(DELETE_QUEUE_SCHEMA)?;
        conn.execute_batch(STAGED_NODE_SCHEMA)?;
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_dirty_version ON dirty(version);
             CREATE INDEX IF NOT EXISTS idx_dirty_pick ON dirty(version, file_id, idx, logical_end, modified);",
        )?;
        let staged_node_ids = conn
            .prepare("SELECT file_id FROM v5_staged_nodes UNION SELECT file_id FROM v5_staged_node_epochs")?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut stage = Self {
            conn,
            stripe,
            mask,
            unsynced_wal: false,
            staged_node_ids,
            base_head: None,
        };
        let (base_head, pending) = stage.validate(scan, pool)?;
        stage.base_head = Some(base_head);
        if let Some(pending) = pending {
            if index::commit_seq(committed, pending.tx)?.is_some() {
                let ids = stage.pending_node_ids()?;
                stage.complete(
                    pending.tx,
                    scan.head().hash,
                    &pending.versions,
                    scan.head_deletes.iter().copied(),
                    ids,
                )?;
            } else {
                stage.discard_pending(pending.tx)?;
            }
        }
        stage.reclaim_empty_file_if_bloated();
        stage.conn.pragma_update(None, "wal_autocheckpoint", 0)?;
        Ok(stage)
    }

    pub fn checkpoint_truncate(&mut self) {
        self.reclaim_empty_file_if_bloated();
        index::checkpoint_truncate(&self.conn);
        self.unsynced_wal = false;
    }

    pub fn has_unsynced_wal(&self) -> bool {
        self.unsynced_wal
    }

    fn reclaim_empty_file_if_bloated(&mut self) {
        let empty = self
            .conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM dirty)
                      + (SELECT COUNT(*) FROM v5_staged_nodes)
                      + (SELECT COUNT(*) FROM v5_pending)
                      + (SELECT COUNT(*) FROM v5_deletes)",
                [],
                |row| row.get::<_, u64>(0),
            )
            .is_ok_and(|count| count == 0);
        if !empty {
            return;
        }
        let freelist = self
            .conn
            .query_row("PRAGMA freelist_count", [], |row| row.get::<_, u64>(0))
            .unwrap_or(0);
        if freelist > 4096 {
            let _ = self
                .conn
                .execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE);");
            self.unsynced_wal = false;
        }
    }

    pub fn load_dirty_index(&self) -> Result<BTreeMap<u64, BTreeMap<u64, StagedStripeMeta>>> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT file_id,idx,version,logical_end,modified FROM dirty")?;
        let mut rows = stmt.query([])?;
        let mut out = BTreeMap::<u64, BTreeMap<u64, StagedStripeMeta>>::new();
        while let Some(row) = rows.next()? {
            let file: u64 = row.get(0)?;
            let idx: u64 = row.get(1)?;
            let meta = StagedStripeMeta {
                version: row.get(2)?,
                logical_end: row.get(3)?,
                modified: row.get(4)?,
                ram_version: None,
            };
            out.entry(file).or_default().insert(idx, meta);
        }
        Ok(out)
    }

    pub fn delete_file_dirty(&mut self, file: u64) -> Result<()> {
        let tx = self.conn.transaction()?;
        let changed = Self::delete_file_rows(&tx, file)?;
        tx.commit()?;
        self.staged_node_ids.remove(&file);
        self.unsynced_wal |= changed;
        Ok(())
    }

    fn delete_file_rows(tx: &rusqlite::Transaction<'_>, file: u64) -> Result<bool> {
        let (dirty, node): (bool, bool) = tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM dirty WHERE file_id=?1),
                    EXISTS(SELECT 1 FROM v5_staged_nodes WHERE file_id=?1)
                    OR EXISTS(SELECT 1 FROM v5_staged_node_epochs WHERE file_id=?1)",
            )?
            .query_row([file], |row| Ok((row.get(0)?, row.get(1)?)))?;
        if dirty {
            tx.prepare_cached("DELETE FROM dirty WHERE file_id=?1")?
                .execute([file])?;
        }
        if node {
            Self::delete_node(tx, file)?;
        }
        Ok(dirty || node)
    }

    fn delete_node(tx: &rusqlite::Transaction<'_>, file: u64) -> Result<()> {
        tx.prepare_cached("DELETE FROM v5_staged_nodes WHERE file_id=?1")?
            .execute([file])?;
        tx.prepare_cached("DELETE FROM v5_staged_node_epochs WHERE file_id=?1")?
            .execute([file])?;
        Ok(())
    }

    pub fn load_staged_nodes(&self) -> Result<Vec<StagedNode>> {
        if !self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='v5_staged_nodes' AND type='table')",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT file_id,parent_id,name,kind,size,created_ns,modified_ns,accessed_ns,
                    attributes,tier,truncate_floor FROM v5_staged_nodes",
        )?;
        let mut rows = stmt.query([])?;
        let mut nodes = Vec::new();
        while let Some(row) = rows.next()? {
            let kind = match row.get::<_, u8>(3)? {
                0 => NodeKind::File,
                1 => NodeKind::Directory,
                _ => return Err(PoolError::StaleOrForked),
            };
            let tier = match row.get::<_, u8>(9)? {
                0 => FileTier::Normal,
                1 => FileTier::HotAuto,
                2 => FileTier::HotRule,
                _ => return Err(PoolError::StaleOrForked),
            };
            let modified_ns = row.get(6)?;
            let entry = FileEntry {
                id: row.get(0)?,
                parent_id: row.get(1)?,
                name: row.get(2)?,
                kind,
                size: row.get(4)?,
                created_ns: row.get(5)?,
                modified_ns,
                accessed_ns: row.get(7)?,
                attributes: row.get(8)?,
                tier,
                last_write_ns: modified_ns,
                random_writes: 0,
                incompressible: false,
            };
            nodes.push(StagedNode {
                entry,
                truncate_floor: row.get(10)?,
            });
        }
        Ok(nodes)
    }

    pub fn max_node_epoch(&self) -> Result<u64> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(MAX(epoch),0) FROM v5_staged_node_epochs",
            [],
            |row| row.get(0),
        )?)
    }

    pub(super) fn set_dirty_modified(&mut self, file: u64, modified: i64) -> Result<()> {
        let changed = self.conn.execute(
            "UPDATE dirty SET modified=?2 WHERE file_id=?1",
            params![file, modified],
        )?;
        self.unsynced_wal |= changed != 0;
        Ok(())
    }

    pub fn truncate_file_dirty(&mut self, file: u64, keep_stripes: u64) -> Result<()> {
        self.conn.execute(
            "DELETE FROM dirty WHERE file_id=?1 AND idx>=?2",
            params![file, keep_stripes],
        )?;
        self.unsynced_wal = true;
        Ok(())
    }

    pub fn queued_deletes(&self, head: Hash) -> Result<Vec<u64>> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT file_id,parent_hash FROM v5_deletes")?;
        let mut rows = stmt.query([])?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next()? {
            let id: u64 = row.get(0)?;
            if row.get::<_, Vec<u8>>(1)? != head || id < 2 {
                return Err(PoolError::StaleOrForked);
            }
            ids.push(id);
        }
        Ok(ids)
    }

    pub fn queue_delete(&mut self, id: u64, has_dirty: bool) -> Result<()> {
        if !has_dirty && !self.staged_node_ids.contains(&id) {
            if let Some(head) = self.base_head {
                self.conn
                    .prepare_cached(
                        "INSERT OR IGNORE INTO v5_deletes (file_id, parent_hash) VALUES (?1, ?2)",
                    )?
                    .execute(params![id, head.as_slice()])?;
                self.unsynced_wal = true;
                return Ok(());
            }
        }
        let txn = self.conn.transaction()?;
        txn.prepare_cached(
            "INSERT OR IGNORE INTO v5_deletes
             SELECT ?1, head_hash FROM v5_base WHERE singleton=1",
        )?
        .execute([id])?;
        if has_dirty {
            txn.prepare_cached("DELETE FROM dirty WHERE file_id=?1")?
                .execute([id])?;
        }
        if self.staged_node_ids.contains(&id) {
            Self::delete_node(&txn, id)?;
        }
        txn.commit()?;
        self.staged_node_ids.remove(&id);
        self.unsynced_wal = true;
        Ok(())
    }

    pub fn check_existing(dir: &Path, scan: &Scan, pool: Uuid, stripe: usize) -> Result<()> {
        let path = dir.join(DB_NAME);
        match std::fs::symlink_metadata(&path) {
            Ok(info) if info.is_file() => {}
            Ok(_) => return Err(PoolError::StaleOrForked),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Self {
            conn,
            stripe,
            mask: None,
            unsynced_wal: false,
            staged_node_ids: BTreeSet::new(),
            base_head: None,
        }
        .validate(scan, pool)?;
        Ok(())
    }

    fn validate(&self, scan: &Scan, pool: Uuid) -> Result<(Hash, Option<Pending>)> {
        let (base_pool, base, counter) = self
            .conn
            .query_row(
                "SELECT pool_id,head_hash,counter FROM v5_base WHERE singleton=1",
                [],
                |row| {
                    Ok((
                        row.get::<_, Vec<u8>>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, u64>(2)?,
                    ))
                },
            )
            .map_err(|_| PoolError::StaleOrForked)?;
        if base_pool != pool.as_bytes() {
            return Err(PoolError::StaleOrForked);
        }
        let base: Hash = base.try_into().map_err(|_| PoolError::StaleOrForked)?;
        let mut stmt = self
            .conn
            .prepare_cached("SELECT tx_id,parent_hash,file_id,dirty_versions FROM v5_pending")?;
        let mut rows = stmt.query([])?;
        let mut pending = None;
        if let Some(row) = rows.next()? {
            let tx: Vec<u8> = row.get(0)?;
            let tx = Uuid::from_slice(&tx).map_err(|_| PoolError::StaleOrForked)?;
            let parent: Vec<u8> = row.get(1)?;
            let parent: Hash = parent.try_into().map_err(|_| PoolError::StaleOrForked)?;
            let file: u64 = row.get(2)?;
            let raw_versions: Vec<u8> = row.get(3)?;
            if rows.next()?.is_some() || parent != base || file == 1 {
                return Err(PoolError::StaleOrForked);
            }
            let versions = if file == 0 {
                decode_multi_versions(&raw_versions)?
            } else {
                decode_versions(&raw_versions)?
                    .into_iter()
                    .map(|(idx, ver)| (file, idx, ver))
                    .collect()
            };
            match scan.records().iter().position(|index| index.tx_id == tx) {
                Some(seq)
                    if seq > 0
                        && seq as u64 == scan.head().seq
                        && scan.records()[seq - 1].hash == parent => {}
                None if scan.head().hash == parent => {}
                _ => return Err(PoolError::StaleOrForked),
            }
            for &(v_file, idx, version) in &versions {
                let current = self
                    .conn
                    .query_row(
                        "SELECT version FROM dirty WHERE file_id=?1 AND idx=?2",
                        params![v_file, idx],
                        |row| row.get::<_, u64>(0),
                    )
                    .optional()?;
                if current.is_none_or(|v| v < version) {
                    return Err(PoolError::StaleOrForked);
                }
            }
            pending = Some(Pending { tx, versions });
        } else if base != scan.head().hash {
            return Err(PoolError::StaleOrForked);
        }
        let committed_delete = pending
            .as_ref()
            .is_some_and(|pending| pending.tx == scan.head().tx_id);
        let staged_files: BTreeSet<_> = self
            .load_staged_nodes()?
            .into_iter()
            .filter(|node| node.entry.kind == NodeKind::File)
            .map(|node| node.entry.id)
            .collect();
        let mut dirty = self
            .conn
            .prepare_cached("SELECT file_id,idx,version,logical_end,length(data) FROM dirty")?;
        let mut rows = dirty.query([])?;
        while let Some(row) = rows.next()? {
            let file = row.get::<_, u64>(0)?;
            let idx = row.get::<_, u64>(1)?;
            let version = row.get::<_, u64>(2)?;
            let end = row.get::<_, u64>(3)?;
            let len = row.get::<_, usize>(4)?;
            let stripe = self.stripe as u64;
            if version == 0
                || version > counter
                || len != valid_len(self.stripe, idx, end)
                || end == 0
                || (end - 1) / stripe != idx
                || !(scan
                    .view
                    .nodes
                    .get(&file)
                    .is_some_and(|node| node.kind == crate::NodeKind::File)
                    || staged_files.contains(&file)
                    || (committed_delete && scan.head_deletes.contains(&file)))
            {
                return Err(PoolError::StaleOrForked);
            }
        }
        Ok((base, pending))
    }

    pub fn prepare_entries(
        mask: Option<PayloadMask>,
        entries: Vec<(u64, u64, BufferedStripe)>,
    ) -> Vec<PreparedStripe> {
        entries
            .into_iter()
            .map(|(file, idx, stripe)| {
                let mut data = stripe.data;
                if let Some(mask) = mask {
                    mask.apply(
                        DOMAIN_STAGE,
                        file,
                        idx,
                        0,
                        Arc::make_mut(&mut data).as_mut_slice(),
                    );
                }
                let hash = codec::digest(&data);
                PreparedStripe {
                    file,
                    idx,
                    end: stripe.end,
                    modified: stripe.modified,
                    ram_version: stripe.ver,
                    data,
                    hash,
                }
            })
            .collect()
    }

    pub fn save_entries(
        &mut self,
        entries: Vec<PreparedStripe>,
        staged_nodes: &[StagedNode],
        node_epochs: &BTreeMap<u64, (u64, Option<u64>)>,
        deletes: &BTreeSet<u64>,
        sync_full: bool,
    ) -> Result<Vec<(u64, u64, StagedStripeMeta)>> {
        self.save_entries_inner(entries, staged_nodes, node_epochs, deletes, sync_full, None)
    }

    pub fn truncate_with_boundary(
        &mut self,
        file: u64,
        idx: u64,
        stripe: BufferedStripe,
    ) -> Result<StagedStripeMeta> {
        let mut saved = self.save_entries_inner(
            Self::prepare_entries(self.mask, vec![(file, idx, stripe)]),
            &[],
            &BTreeMap::new(),
            &BTreeSet::new(),
            false,
            Some((file, idx + 1)),
        )?;
        let mut meta = saved.pop().expect("saved truncate boundary").2;
        meta.ram_version = None;
        Ok(meta)
    }

    fn save_entries_inner(
        &mut self,
        entries: Vec<PreparedStripe>,
        staged_nodes: &[StagedNode],
        node_epochs: &BTreeMap<u64, (u64, Option<u64>)>,
        deletes: &BTreeSet<u64>,
        sync_full: bool,
        truncate: Option<(u64, u64)>,
    ) -> Result<Vec<(u64, u64, StagedStripeMeta)>> {
        if entries.is_empty() && staged_nodes.is_empty() && deletes.is_empty() {
            return Ok(Vec::new());
        }
        if sync_full {
            self.conn.execute_batch("PRAGMA synchronous=FULL")?;
        }
        let result = (|| -> Result<Vec<(u64, u64, StagedStripeMeta)>> {
            let tx = self.conn.transaction()?;
            for id in deletes {
                tx.execute(
                    "INSERT OR IGNORE INTO v5_deletes SELECT ?1, head_hash FROM v5_base WHERE singleton=1",
                    [id],
                )?;
            }
            for node in staged_nodes {
                let entry = &node.entry;
                tx.execute(
                    "INSERT OR REPLACE INTO v5_staged_nodes VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    params![entry.id, entry.parent_id, entry.name, entry.kind as u8,
                        entry.size, entry.created_ns, entry.modified_ns, entry.accessed_ns,
                        entry.attributes, entry.tier as u8, node.truncate_floor],
                )?;
                let (epoch, truncate_epoch) = node_epochs[&entry.id];
                tx.execute(
                    "INSERT OR REPLACE INTO v5_staged_node_epochs VALUES (?1,?2,?3)",
                    params![entry.id, epoch, truncate_epoch],
                )?;
            }
            if let Some((file, keep_stripes)) = truncate {
                tx.execute(
                    "DELETE FROM dirty WHERE file_id=?1 AND idx>=?2",
                    params![file, keep_stripes],
                )?;
            }
            let mut counter =
                tx.query_row("SELECT counter FROM v5_base WHERE singleton=1", [], |row| {
                    row.get::<_, u64>(0)
                })?;
            let mut metas = Vec::with_capacity(entries.len());
            {
                let mut stmt = tx
                    .prepare_cached("INSERT OR REPLACE INTO dirty VALUES (?1,?2,?3,?4,?5,?6,?7)")?;
                for PreparedStripe {
                    file,
                    idx,
                    end,
                    modified,
                    ram_version,
                    data,
                    hash,
                } in entries
                {
                    counter = codec::end(counter, 1)?;
                    stmt.execute(params![
                        file,
                        idx,
                        counter,
                        end,
                        modified,
                        data.as_slice(),
                        hash.as_slice(),
                    ])?;
                    metas.push((
                        file,
                        idx,
                        StagedStripeMeta {
                            version: counter,
                            logical_end: end,
                            modified,
                            ram_version: Some(ram_version),
                        },
                    ));
                }
            }
            tx.execute("UPDATE v5_base SET counter=?1 WHERE singleton=1", [counter])?;
            tx.commit()?;
            self.staged_node_ids
                .extend(staged_nodes.iter().map(|node| node.entry.id));
            Ok(metas)
        })();
        if sync_full {
            let _ = self.conn.execute_batch("PRAGMA synchronous=NORMAL");
        } else if result.is_ok() {
            self.unsynced_wal = true;
        }
        result
    }

    pub fn sync_durable(&mut self) -> Result<()> {
        self.conn.execute_batch("PRAGMA synchronous=FULL")?;
        let checkpoint = self
            .conn
            .query_row("PRAGMA wal_checkpoint(FULL)", [], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            });
        let restore = self.conn.execute_batch("PRAGMA synchronous=NORMAL");
        let (busy, frames, checkpointed) = checkpoint?;
        restore?;
        if busy != 0 || frames != checkpointed {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "v5 stage WAL checkpoint incomplete",
            )
            .into());
        }
        self.unsynced_wal = false;
        Ok(())
    }

    #[cfg(test)]
    pub fn save(
        &mut self,
        ram: &BTreeMap<u64, BTreeMap<u64, BufferedStripe>>,
        only_file: Option<u64>,
    ) -> Result<()> {
        let mut entries = Vec::new();
        for (&file, stripes) in ram
            .iter()
            .filter(|(file, _)| only_file.is_none_or(|id| id == **file))
        {
            for (&idx, stripe) in stripes {
                entries.push((
                    file,
                    idx,
                    BufferedStripe {
                        data: stripe.data.clone(),
                        end: stripe.end,
                        modified: stripe.modified,
                        ver: stripe.ver,
                    },
                ));
            }
        }
        self.save_entries(Self::prepare_entries(self.mask, entries), &[], &BTreeMap::new(), &BTreeSet::new(), false)?;
        Ok(())
    }

    pub fn stripe(&self, file: u64, idx: u64) -> Result<Option<Vec<u8>>> {
        let bytes = self
            .conn
            .query_row(
                "SELECT data,data_hash,logical_end FROM dirty WHERE file_id=?1 AND idx=?2",
                params![file, idx],
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?, row.get::<_, u64>(2)?)),
            )
            .optional()?;
        bytes
            .map(|(bytes, hash, end)| self.decode_stripe(file, idx, end, bytes, &hash))
            .transpose()
    }

    fn decode_stripe(
        &self,
        file: u64,
        idx: u64,
        end: u64,
        mut bytes: Vec<u8>,
        hash: &[u8],
    ) -> Result<Vec<u8>> {
        if bytes.is_empty() || bytes.len() != valid_len(self.stripe, idx, end) || codec::digest(&bytes) != hash {
            return Err(PoolError::StaleOrForked);
        }
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_STAGE, file, idx, 0, &mut bytes);
        }
        Ok(bytes)
    }

    pub fn freeze_multi(
        &self,
        file: Option<u64>,
        max_bytes: usize,
        max_files: usize,
        skip_files: &BTreeSet<u64>,
        skip_versions: &BTreeSet<(u64, u64, u64)>,
    ) -> Result<FrozenRows> {
        if max_bytes == 0 || max_files == 0 {
            return Ok(FrozenRows {
                stripe: self.stripe,
                mask: self.mask,
                rows: Vec::new(),
            });
        }
        // Phase 1: pick candidate keys from metadata columns only (served by
        // `idx_dirty_pick` without reading 256 KiB BLOB overflow pages for
        // skipped/pinned stripes).
        let limited = file.is_none() && skip_files.is_empty() && skip_versions.is_empty();
        let sql = if file.is_some() {
            "SELECT file_id,idx,version,logical_end,modified FROM dirty WHERE file_id=?1 ORDER BY idx"
        } else if limited {
            "SELECT file_id,idx,version,logical_end,modified FROM dirty ORDER BY version LIMIT ?1"
        } else {
            "SELECT file_id,idx,version,logical_end,modified FROM dirty ORDER BY version"
        };
        let mut stmt = self.conn.prepare_cached(sql)?;
        let mut rows = if let Some(file_id) = file {
            stmt.query([file_id])?
        } else if limited {
            stmt.query([max_files.max(8192)])?
        } else {
            stmt.query([])?
        };
        let mut included = BTreeSet::new();
        let mut picked = Vec::new();
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            if picked.len() >= 8192 {
                break;
            }
            let file_id: u64 = row.get(0)?;
            if skip_files.contains(&file_id) {
                continue;
            }
            if !included.contains(&file_id) && included.len() >= max_files {
                continue;
            }
            let idx: u64 = row.get(1)?;
            let version: u64 = row.get(2)?;
            if skip_versions.contains(&(file_id, idx, version)) {
                continue;
            }
            included.insert(file_id);
            let meta = StagedStripeMeta {
                version,
                logical_end: row.get(3)?,
                modified: row.get(4)?,
                ram_version: None,
            };
            let len = valid_len(self.stripe, idx, meta.logical_end);
            if len == 0 {
                return Err(PoolError::StaleOrForked);
            }
            if bytes + len > max_bytes {
                if picked.is_empty() {
                    continue;
                }
                break;
            }
            bytes += len;
            picked.push((file_id, idx, meta));
        }
        drop(rows);
        drop(stmt);

        // Fetch the selected versions in batches, keeping their original order.
        let mut payloads = BTreeMap::new();
        for chunk in picked.chunks(512) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!("SELECT version,data,data_hash FROM dirty WHERE version IN ({placeholders})");
            let mut fetch = self.conn.prepare_cached(&sql)?;
            let versions = rusqlite::params_from_iter(chunk.iter().map(|(_, _, meta)| meta.version));
            let mut rows = fetch.query(versions)?;
            while let Some(row) = rows.next()? {
                payloads.insert(row.get::<_, u64>(0)?, (row.get(1)?, row.get(2)?));
            }
        }
        let frozen = picked.into_iter().map(|(file, idx, meta)| {
            let (data, hash) = payloads.remove(&meta.version).ok_or(PoolError::StaleOrForked)?;
            Ok((file, idx, meta, data, hash))
        }).collect::<Result<_>>()?;
        Ok(FrozenRows {
            stripe: self.stripe,
            mask: self.mask,
            rows: frozen,
        })
    }

    #[cfg(test)]
    pub fn freeze(&self, file: Option<u64>, max: usize) -> Result<Option<Batch>> {
        let chosen = match file {
            Some(file) => Some(file),
            None => self
                .conn
                .query_row(
                    "SELECT file_id FROM dirty ORDER BY version LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .optional()?,
        };
        let Some(file_id) = chosen else {
            return Ok(None);
        };
        let mut stmt = self.conn.prepare_cached(
            "SELECT idx,version,logical_end,modified,data,data_hash FROM dirty WHERE file_id=?1 ORDER BY idx LIMIT ?2",
        )?;
        let mut rows = stmt.query(params![file_id, max])?;
        let mut batch = Batch {
            file_id,
            size: 0,
            modified: i64::MIN,
            stripes: Stripes::new(),
            versions: Vec::new(),
        };
        while let Some(row) = rows.next()? {
            let idx = row.get(0)?;
            batch.versions.push((idx, row.get(1)?));
            batch.size = batch.size.max(row.get(2)?);
            batch.modified = batch.modified.max(row.get(3)?);
            let data = self.decode_stripe(file_id, idx, row.get(2)?, row.get(4)?, &row.get::<_, Vec<u8>>(5)?)?;
            batch.stripes.insert(idx, Arc::new(data));
        }
        Ok((!batch.versions.is_empty()).then_some(batch))
    }

    pub fn pending(
        &mut self,
        tx: Uuid,
        parent: Hash,
        bindings: &PendingBindings,
    ) -> Result<()> {
        self.conn.execute_batch("PRAGMA synchronous=FULL")?;
        let result = (|| -> Result<()> {
            let txn = self.conn.transaction()?;
            let base = txn.query_row(
                "SELECT head_hash FROM v5_base WHERE singleton=1",
                [],
                |row| row.get::<_, Vec<u8>>(0),
            )?;
            let pending: u64 =
                txn.query_row("SELECT COUNT(*) FROM v5_pending", [], |r| r.get(0))?;
            if base != parent || pending != 0 {
                return Err(PoolError::StaleOrForked);
            }
            txn.prepare_cached("INSERT INTO v5_pending VALUES (?1,?2,?3,?4)")?
                .execute(params![
                    tx.as_bytes().as_slice(),
                    parent.as_slice(),
                    bindings.file_id,
                    bindings.versions.as_slice()
                ])?;
            if !bindings.nodes.is_empty() {
                let mut insert_node =
                    txn.prepare_cached("INSERT INTO v5_pending_nodes VALUES (?1,?2,?3)")?;
                for &(id, epoch, truncates) in &bindings.nodes {
                    insert_node.execute(params![id, epoch, truncates])?;
                }
            }
            txn.commit()?;
            Ok(())
        })();
        let restore = self.conn.execute_batch("PRAGMA synchronous=NORMAL");
        result?;
        restore?;
        self.unsynced_wal = false;
        Ok(())
    }

    pub fn discard_pending(&mut self, tx: Uuid) -> Result<()> {
        let txn = self.conn.transaction()?;
        if txn.execute(
            "DELETE FROM v5_pending WHERE tx_id=?1",
            [tx.as_bytes().as_slice()],
        )? != 1
        {
            return Err(PoolError::StaleOrForked);
        }
        txn.prepare_cached("DELETE FROM v5_pending_nodes")?
            .execute([])?;
        txn.commit()?;
        self.unsynced_wal = true;
        Ok(())
    }

    fn pending_node_ids(&self) -> Result<Vec<u64>> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT file_id FROM v5_pending_nodes")?;
        let ids = stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(ids)
    }

    pub fn complete(
        &mut self,
        tx: Uuid,
        head: Hash,
        versions: &[(u64, u64, u64)],
        deleted: impl IntoIterator<Item = u64>,
        committed_node_ids: impl IntoIterator<Item = u64>,
    ) -> Result<()> {
        let txn = self.conn.transaction()?;
        if txn.execute(
            "DELETE FROM v5_pending WHERE tx_id=?1",
            [tx.as_bytes().as_slice()],
        )? != 1
        {
            return Err(PoolError::StaleOrForked);
        }
        let mut removed_nodes = Vec::new();
        {
            let mut del_queue = txn.prepare_cached("DELETE FROM v5_deletes WHERE file_id=?1")?;
            for id in deleted {
                // queue_delete already removed local rows. A delete emitted by
                // another path (e.g. rename replacement) can still have them.
                let has_node = self.staged_node_ids.contains(&id);
                if del_queue.execute([id])? == 0 || has_node {
                    Self::delete_file_rows(&txn, id)?;
                }
                if has_node {
                    removed_nodes.push(id);
                }
            }
        }
        for id in committed_node_ids {
            if !self.staged_node_ids.contains(&id) {
                continue;
            }
            let Some((epoch, truncates)) = txn
                .query_row(
                    "SELECT epoch,truncates FROM v5_pending_nodes WHERE file_id=?1",
                    [id],
                    |row| Ok((row.get::<_, u64>(0)?, row.get::<_, bool>(1)?)),
                )
                .optional()?
            else {
                continue;
            };
            let current = txn
                .query_row(
                    "SELECT epoch,truncate_epoch FROM v5_staged_node_epochs WHERE file_id=?1",
                    [id],
                    |row| Ok((row.get::<_, u64>(0)?, row.get::<_, Option<u64>>(1)?)),
                )
                .optional()?;
            if let Some((saved_epoch, floor_epoch)) = current {
                let floor_committed = truncates && floor_epoch.is_some_and(|floor| floor <= epoch);
                if saved_epoch <= epoch && (floor_epoch.is_none() || floor_committed) {
                    Self::delete_node(&txn, id)?;
                    removed_nodes.push(id);
                } else if floor_committed {
                    txn.execute(
                        "UPDATE v5_staged_nodes SET truncate_floor=NULL WHERE file_id=?1",
                        [id],
                    )?;
                    txn.execute(
                        "UPDATE v5_staged_node_epochs SET truncate_epoch=NULL WHERE file_id=?1",
                        [id],
                    )?;
                }
            }
        }
        txn.prepare_cached("DELETE FROM v5_pending_nodes")?
            .execute([])?;
        txn.execute("UPDATE v5_deletes SET parent_hash=?1", [head.as_slice()])?;
        {
            let mut delete_ver =
                txn.prepare_cached("DELETE FROM dirty WHERE file_id=?1 AND idx=?2 AND version=?3")?;
            for &(file, idx, version) in versions {
                delete_ver.execute(params![file, idx, version])?;
            }
        }
        txn.execute(
            "UPDATE v5_base SET head_hash=?1 WHERE singleton=1",
            [head.as_slice()],
        )?;
        txn.commit()?;
        self.base_head = Some(head);
        for id in removed_nodes {
            self.staged_node_ids.remove(&id);
        }
        self.unsynced_wal = true;
        Ok(())
    }

    pub fn count(&self) -> Result<u64> {
        Ok(self
            .conn
            .query_row("SELECT COUNT(*) FROM dirty", [], |row| row.get(0))?)
    }
}

fn decode_versions(bytes: &[u8]) -> Result<Vec<(u64, u64)>> {
    let Some((head, entries)) = bytes.split_at_checked(4) else {
        return Err(PoolError::StaleOrForked);
    };
    let count = u32::from_le_bytes(head.try_into().unwrap()) as usize;
    if count > codec::MAX_OPS || entries.len() != count * 16 {
        return Err(PoolError::StaleOrForked);
    }
    let versions = entries
        .chunks_exact(16)
        .map(|entry| {
            (
                u64::from_le_bytes(entry[..8].try_into().unwrap()),
                u64::from_le_bytes(entry[8..].try_into().unwrap()),
            )
        })
        .collect::<Vec<_>>();
    if !versions.windows(2).all(|v| v[0].0 < v[1].0)
        || versions
            .iter()
            .any(|&(idx, v)| idx > codec::MAX_SQL || !(1..=codec::MAX_SQL).contains(&v))
    {
        return Err(PoolError::StaleOrForked);
    }
    Ok(versions)
}

fn decode_multi_versions(bytes: &[u8]) -> Result<Vec<(u64, u64, u64)>> {
    let Some((head, entries)) = bytes.split_at_checked(4) else {
        return Err(PoolError::StaleOrForked);
    };
    let count = u32::from_le_bytes(head.try_into().unwrap()) as usize;
    if count > codec::MAX_OPS || entries.len() != count * 24 {
        return Err(PoolError::StaleOrForked);
    }
    let versions = entries
        .chunks_exact(24)
        .map(|entry| {
            (
                u64::from_le_bytes(entry[..8].try_into().unwrap()),
                u64::from_le_bytes(entry[8..16].try_into().unwrap()),
                u64::from_le_bytes(entry[16..].try_into().unwrap()),
            )
        })
        .collect::<Vec<_>>();
    if versions.iter().any(|&(f, idx, v)| {
        f < 2 || f > codec::MAX_SQL || idx > codec::MAX_SQL || !(1..=codec::MAX_SQL).contains(&v)
    }) {
        return Err(PoolError::StaleOrForked);
    }
    Ok(versions)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_preserves_newer_dirty_versions() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(DELETE_QUEUE_SCHEMA).unwrap();
        conn.execute_batch(STAGED_NODE_SCHEMA).unwrap();
        let base = [1u8; 32];
        let pool = Uuid::new_v4();
        conn.execute(
            "INSERT INTO v5_base VALUES (1,?1,?2,0)",
            params![pool.as_bytes().as_slice(), base.as_slice(),],
        )
        .unwrap();
        let mut stage = Stage {
            conn,
            stripe: 4096,
            mask: Some(PayloadMask::from_key([3; 32])),
            unsynced_wal: false,
            staged_node_ids: BTreeSet::new(),
            base_head: Some(base),
        };
        let make_ram = |value| {
            BTreeMap::from([(
                2,
                BTreeMap::from([(
                    0,
                    BufferedStripe {
                        data: Arc::new(vec![value; 4096]),
                        end: 4096,
                        modified: i64::from(value),
                        ver: u64::from(value),
                    },
                )]),
            )])
        };
        stage.save(&make_ram(0x41), Some(2)).unwrap();
        let frozen = stage.freeze(Some(2), 1).unwrap().unwrap();
        let tx = Uuid::new_v4();
        let pending_versions: Vec<_> = frozen
            .versions
            .iter()
            .map(|&(idx, v)| (2, idx, v))
            .collect();
        stage
            .pending(
                tx,
                base,
                &PendingBindings::new(&pending_versions, &NodeEpochs::new()),
            )
            .unwrap();
        stage.save(&make_ram(0x42), Some(2)).unwrap();
        stage
            .complete(tx, [2; 32], &pending_versions, [], [])
            .unwrap();
        assert_eq!(stage.count().unwrap(), 1);
        assert_eq!(stage.stripe(2, 0).unwrap().unwrap(), vec![0x42; 4096]);
        assert_eq!(
            stage.freeze(Some(2), 1).unwrap().unwrap().versions,
            [(0, 2)]
        );
    }

    #[test]
    fn freeze_multi_skips_pinned_rows_using_covering_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(DELETE_QUEUE_SCHEMA).unwrap();
        conn.execute_batch(STAGED_NODE_SCHEMA).unwrap();
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_dirty_pick ON dirty(version, file_id, idx, logical_end, modified);",
        )
        .unwrap();
        let base = [1u8; 32];
        let pool = Uuid::new_v4();
        conn.execute(
            "INSERT INTO v5_base VALUES (1,?1,?2,0)",
            params![pool.as_bytes().as_slice(), base.as_slice()],
        )
        .unwrap();
        let plan: String = conn
            .query_row(
                "EXPLAIN QUERY PLAN SELECT file_id,idx,version,logical_end,modified FROM dirty ORDER BY version",
                [],
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            plan.contains("COVERING INDEX idx_dirty_pick"),
            "expected covering index plan, got: {plan}"
        );
        let mut stage = Stage {
            conn,
            stripe: 4096,
            mask: None,
            unsynced_wal: false,
            staged_node_ids: BTreeSet::new(),
            base_head: Some(base),
        };
        let entries = (0..5u64)
            .map(|idx| {
                (
                    2,
                    idx,
                    BufferedStripe {
                        data: Arc::new(vec![(idx + 1) as u8; 4096]),
                        end: (idx + 1) * 4096,
                        modified: (idx + 1) as i64,
                        ver: idx + 1,
                    },
                )
            })
            .collect();
        stage
            .save_entries(Stage::prepare_entries(stage.mask, entries), &[], &BTreeMap::new(), &BTreeSet::new(), false)
            .unwrap();
        assert!(stage.has_unsynced_wal());
        let pinned = BTreeSet::from([(2, 0, 1), (2, 1, 2), (2, 2, 3)]);
        let frozen = stage
            .freeze_multi(None, 2 * stage.stripe, 16, &BTreeSet::new(), &pinned)
            .unwrap();
        let batches = frozen.decode().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].versions, [(3, 4), (4, 5)]);
        assert_eq!(batches[0].stripes[&3].as_slice(), &[4u8; 4096]);
        assert_eq!(batches[0].stripes[&4].as_slice(), &[5u8; 4096]);
    }
}
