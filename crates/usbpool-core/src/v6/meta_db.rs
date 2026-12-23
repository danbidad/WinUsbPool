use super::pool::diagnostics::{self, Timings};
use super::{invalid, SLAB_STRIPES};
use crate::{common::durable_fs::write_atomic, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    path::{Path, PathBuf},
};

pub const META_DB_FILE: &str = "meta_core.db";
pub const META_SCHEMA_REVISION: u32 = 7;
const EPOCH_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS v6_wb_epoch (
 id INTEGER PRIMARY KEY CHECK(id=1), next_epoch INTEGER NOT NULL);";
const SCHEMA: &str = "
CREATE TABLE pool_state (id INTEGER PRIMARY KEY CHECK(id=1), pool_id BLOB NOT NULL,
 pool_name TEXT NOT NULL, raid_mode INTEGER NOT NULL, pool_gen INTEGER NOT NULL,
 next_file_id INTEGER NOT NULL, next_slab_id INTEGER NOT NULL, last_tx_seq INTEGER NOT NULL,
 last_backup_gen INTEGER NOT NULL, config_json TEXT NOT NULL);
CREATE TABLE members (member_id INTEGER PRIMARY KEY, member_uuid BLOB NOT NULL UNIQUE,
 member_gen INTEGER NOT NULL, capacity_bytes INTEGER NOT NULL, is_online INTEGER NOT NULL);
CREATE TABLE nodes (file_id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL, name TEXT NOT NULL,
 name_folded TEXT NOT NULL, kind INTEGER NOT NULL, size INTEGER NOT NULL, attrs INTEGER NOT NULL,
 created_ns INTEGER NOT NULL, modified_ns INTEGER NOT NULL, accessed_ns INTEGER NOT NULL,
 UNIQUE(parent_id, name_folded));
CREATE INDEX idx_nodes_parent ON nodes(parent_id);
CREATE TABLE slabs (slab_id INTEGER PRIMARY KEY, kind INTEGER NOT NULL CHECK(kind IN (0,1)),
 k INTEGER NOT NULL, members_blob BLOB NOT NULL, state INTEGER NOT NULL);
CREATE TABLE stripe_alloc (slab_id INTEGER NOT NULL, stripe_idx INTEGER NOT NULL,
 used_mask BLOB NOT NULL, live_clusters INTEGER NOT NULL, PRIMARY KEY(slab_id,stripe_idx));
CREATE TABLE file_extents (file_id INTEGER NOT NULL, logical_cluster INTEGER NOT NULL,
 cluster_len INTEGER NOT NULL, slab_id INTEGER NOT NULL, slab_slot_start INTEGER NOT NULL,
 flags INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(file_id,logical_cluster));
CREATE INDEX idx_extents_slab ON file_extents(slab_id);
CREATE TABLE free_rows (slab_id INTEGER NOT NULL, stripe_idx INTEGER NOT NULL,
 freed_tx INTEGER NOT NULL, PRIMARY KEY(slab_id,stripe_idx));
CREATE TABLE write_intent_bitmap (slab_id INTEGER NOT NULL, stripe_idx INTEGER NOT NULL,
 member_id INTEGER NOT NULL, expected_epoch INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(slab_id,stripe_idx,member_id));
CREATE TABLE rebuild_pending (member_id INTEGER PRIMARY KEY,
 target_member_uuid BLOB NOT NULL CHECK(length(target_member_uuid)=16));
CREATE TABLE degraded_evidence (id INTEGER PRIMARY KEY CHECK(id=1),
 epoch INTEGER NOT NULL CHECK(epoch>=0), missing_member_id INTEGER, missing_member_uuid BLOB,
 CHECK((missing_member_id IS NULL AND missing_member_uuid IS NULL) OR
       (missing_member_id IS NOT NULL AND missing_member_uuid IS NOT NULL AND
        length(missing_member_uuid)=16)));
INSERT INTO degraded_evidence (id,epoch) VALUES (1,0);
";

pub(crate) fn open_read_only(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: u32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != META_SCHEMA_REVISION {
        return Err(crate::PoolError::UnsupportedFormat(format!(
            "metadata schema {version}"
        )));
    }
    Ok(db)
}

pub struct MetaDb {
    pub(in crate::v6) timings: Option<Arc<Timings>>,
    conn: Connection,
    path: PathBuf,
    sync_mode: SyncMode,
    has_unsynced_normal: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncMode {
    Full,
    Normal,
}

/// Proof that a metadata transaction reached the FULL durability boundary.
#[derive(Debug)]
pub struct FullCommit(u64);

impl FullCommit {
    pub fn tx_seq(&self) -> u64 {
        self.0
    }
}

pub(super) fn checkpoint_full(conn: &Connection) -> Result<()> {
    let busy: bool = conn.query_row("PRAGMA wal_checkpoint(FULL)", [], |row| row.get(0))?;
    if busy {
        return Err(invalid(
            "FULL WAL checkpoint was blocked by another connection",
        ));
    }
    Ok(())
}

impl MetaDb {
    pub(super) fn ensure_extension_schema(&mut self) -> Result<()> {
        self.run_tx(SyncMode::Full, |tx| {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS v6_member_labels (member_id INTEGER PRIMARY KEY,label TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_member_perf (member_id INTEGER PRIMARY KEY, ewma_kib_s INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_stage_size_cleanup (file_id INTEGER PRIMARY KEY);
         CREATE TABLE IF NOT EXISTS v6_pending_row (tx_seq INTEGER PRIMARY KEY, body TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_replacement_identity (member_id INTEGER PRIMARY KEY, token BLOB NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_stage_cleanup (file_id INTEGER NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL, max_dirty_seq INTEGER NOT NULL DEFAULT 9223372036854775807);
         CREATE INDEX IF NOT EXISTS v6_free_rows_fifo ON free_rows(freed_tx,slab_id,stripe_idx);",
            )?;
            let has_generation: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('v6_stage_cleanup') WHERE name='max_dirty_seq')",
                [],
                |row| row.get(0),
            )?;
            if !has_generation {
                tx.execute_batch(
                    "ALTER TABLE v6_stage_cleanup ADD COLUMN max_dirty_seq INTEGER NOT NULL DEFAULT 9223372036854775807",
                )?;
            }
            Ok(())
        })
    }

    pub fn open(path: &Path) -> Result<Self> {
        let path = std::path::absolute(path)?;
        let mut conn = Connection::open(&path)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let version: u32 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        match version {
            0 => {
                let existing: u64 = conn.query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
                    [],
                    |r| r.get(0),
                )?;
                if existing != 0 {
                    return Err(invalid("database has a schema but no v6 format version"));
                }
                let tx = conn.transaction()?;
                tx.execute_batch(SCHEMA)?;
                tx.execute_batch(EPOCH_SCHEMA)?;
                tx.pragma_update(None, "user_version", META_SCHEMA_REVISION)?;
                tx.commit()?;
            }
            META_SCHEMA_REVISION => {
                conn.pragma_update(None, "synchronous", "FULL")?;
                let tx =
                    conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                let has_epoch = {
                    let mut stmt = tx.prepare("PRAGMA table_info(write_intent_bitmap)")?;
                    let columns = stmt
                        .query_map([], |row| row.get::<_, String>(1))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    columns.iter().any(|column| column == "expected_epoch")
                };
                if !has_epoch {
                    tx.execute_batch(
                        "ALTER TABLE write_intent_bitmap
                         ADD COLUMN expected_epoch INTEGER NOT NULL DEFAULT 0",
                    )?;
                }
                tx.execute_batch(EPOCH_SCHEMA)?;
                tx.commit()?;
            }
            _ => {
                return Err(invalid(format!(
                    "unsupported metadata schema version {version}"
                )))
            }
        }
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "cache_size", -16384)?;
        conn.pragma_update(None, "wal_autocheckpoint", 8192)?;
        Ok(Self {
            conn,
            path,
            timings: None,
            sync_mode: SyncMode::Full,
            has_unsynced_normal: false,
        })
    }

    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    pub(crate) fn checkpoint_passive(&self) -> Result<()> {
        self.conn
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?;
        Ok(())
    }

    pub fn commit_full<T>(
        &mut self,
        tx_seq: u64,
        apply: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<(T, FullCommit)> {
        let value = self.commit(SyncMode::Full, tx_seq, apply)?;
        Ok((value, FullCommit(tx_seq)))
    }

    pub(crate) fn commit_normal<T>(
        &mut self,
        tx_seq: u64,
        apply: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.commit(SyncMode::Normal, tx_seq, apply)
    }

    pub(crate) fn set_sync_mode(&mut self, mode: SyncMode) -> Result<()> {
        if self.sync_mode != mode {
            let value = match mode {
                SyncMode::Full => "FULL",
                SyncMode::Normal => "NORMAL",
            };
            self.conn.pragma_update(None, "synchronous", value)?;
            self.sync_mode = mode;
        }
        Ok(())
    }

    pub(crate) fn flush_durable(&mut self) -> Result<()> {
        self.set_sync_mode(SyncMode::Full)?;
        checkpoint_full(&self.conn)?;
        self.has_unsynced_normal = false;
        Ok(())
    }

    pub(crate) fn has_unsynced_normal(&self) -> bool {
        self.has_unsynced_normal
    }

    pub(crate) fn ensure_wal_synced(&mut self, next_tx_seq: u64) -> Result<bool> {
        if !self.has_unsynced_normal {
            return Ok(false);
        }
        self.run_tx_inner(SyncMode::Full, |tx| {
            let changed = tx.execute(
                "UPDATE pool_state SET last_tx_seq=?1 WHERE id=1 AND last_tx_seq<?1",
                [next_tx_seq],
            )?;
            if changed != 1 {
                return Err(invalid(
                    "metadata WAL barrier must advance the transaction sequence",
                ));
            }
            Ok(((), true))
        })?;
        Ok(true)
    }

    pub(crate) fn run_tx<T>(
        &mut self,
        mode: SyncMode,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        // A direct FULL transaction can be a no-op. Keep any outstanding
        // NORMAL debt until a known WAL write or a FULL checkpoint.
        self.run_tx_inner(mode, |tx| operation(tx).map(|value| (value, false)))
    }

    fn commit<T>(
        &mut self,
        mode: SyncMode,
        tx_seq: u64,
        apply: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.run_tx_inner(mode, |tx| {
            let value = apply(tx)?;
            let changed = tx.execute(
                "UPDATE pool_state SET last_tx_seq=?1 WHERE id=1 AND last_tx_seq<?1",
                [tx_seq],
            )?;
            if changed == 0
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pool_state WHERE last_tx_seq>?1)",
                    [tx_seq],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Err(invalid("metadata transaction sequence regressed"));
            }
            Ok((value, changed == 1))
        })
    }

    fn run_tx_inner<T>(
        &mut self,
        mode: SyncMode,
        operation: impl FnOnce(&Transaction<'_>) -> Result<(T, bool)>,
    ) -> Result<T> {
        self.set_sync_mode(mode)?;
        let tx = self.conn.transaction()?;
        let (value, guaranteed_page_write) = operation(&tx)?;
        let name = match mode {
            SyncMode::Full => "v6.meta.commit_full.sql",
            SyncMode::Normal => "v6.meta.commit_normal.sql",
        };
        let _timer = diagnostics::time(&self.timings, name, None);
        tx.commit()?;
        match mode {
            SyncMode::Full if guaranteed_page_write => self.has_unsynced_normal = false,
            SyncMode::Normal => self.has_unsynced_normal = true,
            SyncMode::Full => {}
        }
        Ok(value)
    }

    /// Each target must identify a distinct member's snapshot file.
    pub fn backup_to_zst_atomic(&mut self, target_paths: &[PathBuf]) -> Result<(u64, [u8; 32])> {
        self.backup_impl(target_paths, None)
    }

    /// Context-aware variant for snapshots written to actual pool members.
    pub fn backup_to_members(
        &mut self,
        members: &[super::superblock::MemberRoot],
    ) -> Result<(u64, [u8; 32])> {
        let paths: Vec<_> = members
            .iter()
            .map(|m| m.root.join(super::META_SNAPSHOT_FILE))
            .collect();
        self.backup_impl(&paths, Some(members))
    }

    fn backup_impl(
        &mut self,
        targets: &[PathBuf],
        members: Option<&[super::superblock::MemberRoot]>,
    ) -> Result<(u64, [u8; 32])> {
        let required: usize = self
            .conn
            .query_row("SELECT count(*) FROM members", [], |r| r.get(0))?;
        let required = required.min(3);
        if required == 0
            || targets.len() < required
            || targets.iter().collect::<HashSet<_>>().len() != targets.len()
            || members.is_some_and(|members| {
                members
                    .iter()
                    .map(|m| m.member_id)
                    .collect::<HashSet<_>>()
                    .len()
                    != members.len()
            })
        {
            return Err(invalid(format!("snapshot requires at least {required} distinct member targets and a configured pool")));
        }
        let (generation, hash, compressed) = self.prepare_snapshot()?;
        for (index, target) in targets.iter().enumerate() {
            write_atomic(target, &compressed, true).map_err(|e| match members {
                Some(members) => members[index].error(crate::MemberOp::Write, e),
                None => crate::common::durable_fs::member_path_io(target, e),
            })?;
        }
        Ok((generation, hash))
    }

    pub(crate) fn prepare_snapshot(&mut self) -> Result<(u64, [u8; 32], Vec<u8>)> {
        // Reserve a generation even if some files get published before an error.
        self.set_sync_mode(SyncMode::Full)?;
        let generation: u64 = self.conn.query_row(
            "UPDATE pool_state SET last_backup_gen=last_backup_gen+1 WHERE id=1 RETURNING last_backup_gen",
            [], |r| r.get(0),
        )?;
        let path = self
            .path
            .with_file_name(format!("meta_snapshot_{}.sqlite", uuid::Uuid::new_v4()));
        if path.try_exists()? {
            return Err(invalid("metadata snapshot temporary path already exists"));
        }
        let temp = SnapshotTemp(path);
        let temp_str = temp
            .0
            .to_str()
            .ok_or_else(|| invalid("snapshot path is not UTF-8"))?;
        self.conn.execute("VACUUM INTO ?1", [temp_str])?;
        let compressed = zstd::stream::encode_all(File::open(&temp.0)?, 3)?;
        let hash = Sha256::digest(&compressed).into();
        Ok((generation, hash, compressed))
    }

    /// Restore to a new metadata path. Check the digest from the USB superblock first.
    pub fn restore_from_zst(
        snapshot: &Path,
        target: &Path,
        expected_sha256: [u8; 32],
    ) -> Result<Self> {
        let compressed = fs::read(snapshot)
            .map_err(|e| crate::common::durable_fs::member_path_io(snapshot, e))?;
        if <[u8; 32]>::from(Sha256::digest(&compressed)) != expected_sha256 {
            return Err(invalid(format!(
                "snapshot SHA-256 mismatch at {}",
                snapshot.display()
            )));
        }
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut path = target.as_os_str().to_os_string();
            path.push(suffix);
            if Path::new(&path).try_exists()? {
                return Err(crate::PoolError::AlreadyExists);
            }
        }
        let bytes = zstd::stream::decode_all(compressed.as_slice())?;
        let path = target.with_file_name(format!("meta_restore_{}.sqlite", uuid::Uuid::new_v4()));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let temp = SnapshotTemp(path);
        use std::io::Write;
        (&file).write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        {
            let conn = open_read_only(&temp.0)?;
            let check: String = conn.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
            if check != "ok" {
                return Err(invalid(format!(
                    "invalid metadata snapshot at {}",
                    snapshot.display()
                )));
            }
        }
        fs::hard_link(&temp.0, target)?;
        crate::common::durable_fs::sync_parent(target)?;
        Self::open(target)
    }
}

struct SnapshotTemp(PathBuf);

impl Drop for SnapshotTemp {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub file_id: u64,
    pub parent_id: u64,
    pub name: String,
    pub name_folded: String,
    pub kind: u8,
    pub size: u64,
    pub attrs: u32,
    pub created_ns: i64,
    pub modified_ns: i64,
    pub accessed_ns: i64,
}

pub fn upsert_node(tx: &Transaction<'_>, n: &Node) -> Result<()> {
    tx.execute("INSERT INTO nodes VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
        ON CONFLICT(file_id) DO UPDATE SET parent_id=excluded.parent_id,name=excluded.name,
        name_folded=excluded.name_folded,kind=excluded.kind,size=excluded.size,attrs=excluded.attrs,
        created_ns=excluded.created_ns,modified_ns=excluded.modified_ns,accessed_ns=excluded.accessed_ns",
        params![n.file_id,n.parent_id,n.name,n.name_folded,n.kind,n.size,n.attrs,n.created_ns,n.modified_ns,n.accessed_ns])?;
    Ok(())
}

pub fn get_node(conn: &Connection, file_id: u64) -> Result<Option<Node>> {
    Ok(conn
        .prepare_cached("SELECT * FROM nodes WHERE file_id=?1")?
        .query_row([file_id], read_node)
        .optional()?)
}

pub(crate) fn get_child(conn: &Connection, parent: u64, folded: &str) -> Result<Option<Node>> {
    Ok(conn
        .prepare_cached("SELECT * FROM nodes WHERE parent_id=?1 AND name_folded=?2")?
        .query_row(params![parent, folded], read_node)
        .optional()?)
}

pub(crate) fn list_child_nodes(conn: &Connection, parent: u64) -> Result<Vec<Node>> {
    let mut stmt =
        conn.prepare_cached("SELECT * FROM nodes WHERE parent_id=?1 ORDER BY name_folded")?;
    let rows = stmt.query_map([parent], read_node)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn read_node(r: &rusqlite::Row<'_>) -> rusqlite::Result<Node> {
    Ok(Node {
        file_id: r.get(0)?,
        parent_id: r.get(1)?,
        name: r.get(2)?,
        name_folded: r.get(3)?,
        kind: r.get(4)?,
        size: r.get(5)?,
        attrs: r.get(6)?,
        created_ns: r.get(7)?,
        modified_ns: r.get(8)?,
        accessed_ns: r.get(9)?,
    })
}

/// Returns detached extents for the caller to release after the FULL commit.
pub fn delete_node(tx: &Transaction<'_>, file_id: u64) -> Result<Vec<ExtentRun>> {
    let runs = extents(tx, file_id)?;
    tx.prepare_cached("DELETE FROM file_extents WHERE file_id=?1")?
        .execute([file_id])?;
    tx.prepare_cached("DELETE FROM nodes WHERE file_id=?1")?
        .execute([file_id])?;
    Ok(runs)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtentRun {
    pub file_id: u64,
    pub logical_cluster: u64,
    pub cluster_len: u32,
    pub slab_id: u32,
    pub slab_slot_start: u32,
    pub flags: u32,
}

impl ExtentRun {
    fn end(self) -> Result<u64> {
        self.logical_cluster
            .checked_add(u64::from(self.cluster_len))
            .filter(|_| {
                self.cluster_len != 0
                    && self.slab_slot_start.checked_add(self.cluster_len).is_some()
            })
            .ok_or_else(|| invalid("invalid extent bounds"))
    }

    fn slice(self, start: u64, end: u64) -> Self {
        Self {
            logical_cluster: start,
            cluster_len: (end - start) as u32,
            slab_slot_start: self.slab_slot_start + (start - self.logical_cluster) as u32,
            ..self
        }
    }
}

pub fn extents(conn: &Connection, file_id: u64) -> Result<Vec<ExtentRun>> {
    let mut stmt = conn
        .prepare_cached("SELECT * FROM file_extents WHERE file_id=?1 ORDER BY logical_cluster")?;
    let rows = stmt.query_map([file_id], |r| {
        Ok(ExtentRun {
            file_id: r.get(0)?,
            logical_cluster: r.get(1)?,
            cluster_len: r.get(2)?,
            slab_id: r.get(3)?,
            slab_slot_start: r.get(4)?,
            flags: r.get(5)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub fn put_extent(tx: &Transaction<'_>, run: ExtentRun) -> Result<Vec<ExtentRun>> {
    replace_range(tx, run.file_id, run.logical_cluster, run.end()?, Some(run))
}

pub fn remove_extent_range(
    tx: &Transaction<'_>,
    file_id: u64,
    start: u64,
    len: u64,
) -> Result<Vec<ExtentRun>> {
    let end = start
        .checked_add(len)
        .filter(|_| len != 0)
        .ok_or_else(|| invalid("invalid removal range"))?;
    replace_range(tx, file_id, start, end, None)
}

fn replace_range(
    tx: &Transaction<'_>,
    file_id: u64,
    start: u64,
    end: u64,
    new: Option<ExtentRun>,
) -> Result<Vec<ExtentRun>> {
    let mut current = Vec::<ExtentRun>::new();
    let mut removed = Vec::new();
    // Only intersecting extents and the immediate neighbors can change.
    let mut select = tx.prepare_cached(
        "SELECT logical_cluster,cluster_len,slab_id,slab_slot_start,flags
         FROM file_extents
         WHERE file_id=?1 AND (logical_cluster BETWEEN ?2 AND ?3 OR logical_cluster=(
             SELECT max(logical_cluster) FROM file_extents WHERE file_id=?1 AND logical_cluster<?2))
         ORDER BY logical_cluster",
    )?;
    let rows = select.query_map(params![file_id, start, end], |r| {
        Ok(ExtentRun {
            file_id,
            logical_cluster: r.get(0)?,
            cluster_len: r.get(1)?,
            slab_id: r.get(2)?,
            slab_slot_start: r.get(3)?,
            flags: r.get(4)?,
        })
    })?;
    let affected = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    for &run in &affected {
        let run_end = run.end()?;
        if run_end <= start || run.logical_cluster >= end {
            current.push(run);
            continue;
        }
        removed.push(run.slice(run.logical_cluster.max(start), run_end.min(end)));
        if run.logical_cluster < start {
            current.push(run.slice(run.logical_cluster, start));
        }
        if run_end > end {
            current.push(run.slice(end, run_end));
        }
    }
    current.extend(new);
    current.sort_by_key(|r| r.logical_cluster);
    let mut merged = Vec::<ExtentRun>::new();
    for run in current {
        if let Some(prev) = merged.last_mut() {
            if prev.end()? == run.logical_cluster
                && prev.slab_id == run.slab_id
                && prev.flags == run.flags
                && prev.slab_slot_start + prev.cluster_len == run.slab_slot_start
            {
                prev.cluster_len = prev
                    .cluster_len
                    .checked_add(run.cluster_len)
                    .ok_or_else(|| invalid("merged extent exceeds the supported length"))?;
                continue;
            }
        }
        merged.push(run);
    }
    let mut delete =
        tx.prepare_cached("DELETE FROM file_extents WHERE file_id=?1 AND logical_cluster=?2")?;
    for run in affected {
        delete.execute(params![file_id, run.logical_cluster])?;
    }
    let mut insert = tx.prepare_cached("INSERT INTO file_extents VALUES (?1,?2,?3,?4,?5,?6)")?;
    for r in merged {
        insert.execute(params![
            r.file_id,
            r.logical_cluster,
            r.cluster_len,
            r.slab_id,
            r.slab_slot_start,
            r.flags
        ])?;
    }
    Ok(removed)
}

fn validate_stripe(stripe_idx: u8) -> Result<()> {
    if (stripe_idx as usize) < SLAB_STRIPES {
        Ok(())
    } else {
        Err(invalid("stripe index out of range"))
    }
}

pub fn set_stripe_mask(
    tx: &Transaction<'_>,
    slab_id: u32,
    stripe_idx: u8,
    mask: u128,
) -> Result<()> {
    validate_stripe(stripe_idx)?;
    tx.prepare_cached(
        "INSERT INTO stripe_alloc VALUES (?1,?2,?3,?4)
         ON CONFLICT(slab_id,stripe_idx) DO UPDATE SET used_mask=excluded.used_mask,live_clusters=excluded.live_clusters",
    )?
    .execute(params![
        slab_id,
        stripe_idx,
        mask.to_le_bytes(),
        mask.count_ones()
    ])?;
    Ok(())
}

pub fn stripe_mask(conn: &Connection, slab_id: u32, stripe_idx: u8) -> Result<Option<u128>> {
    validate_stripe(stripe_idx)?;
    let mut stmt = conn
        .prepare_cached("SELECT used_mask FROM stripe_alloc WHERE slab_id=?1 AND stripe_idx=?2")?;
    let bytes: Option<[u8; 16]> = stmt
        .query_row(params![slab_id, stripe_idx], |r| r.get(0))
        .optional()
        .map_err(|error| match error {
            rusqlite::Error::FromSqlConversionFailure(..) => invalid("invalid stripe bitmap length"),
            error => error.into(),
        })?;
    Ok(bytes.map(u128::from_le_bytes))
}

pub fn set_write_intent(
    tx: &Transaction<'_>,
    slab_id: u32,
    stripe_idx: u8,
    member_id: u32,
    dirty: bool,
) -> Result<()> {
    validate_stripe(stripe_idx)?;
    let sql = if dirty {
        "INSERT OR IGNORE INTO write_intent_bitmap (slab_id,stripe_idx,member_id) VALUES (?1,?2,?3)"
    } else {
        "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2 AND member_id=?3"
    };
    tx.execute(sql, params![slab_id, stripe_idx, member_id])?;
    Ok(())
}

/// Reserve a nonempty range starting at the returned epoch. Commit with FULL
/// durability before using any epoch from the range.
pub fn reserve_epoch_block(tx: &Transaction<'_>, count: u64) -> Result<u64> {
    let start: u64 = tx
        .query_row("SELECT next_epoch FROM v6_wb_epoch WHERE id=1", [], |row| {
            row.get(0)
        })
        .optional()?
        .unwrap_or(1);
    let next = start
        .checked_add(count)
        .filter(|next| start != 0 && count != 0 && *next <= i64::MAX as u64)
        .ok_or_else(|| invalid("invalid write-back epoch range"))?;
    tx.execute(
        "INSERT INTO v6_wb_epoch (id,next_epoch) VALUES (1,?1)
         ON CONFLICT(id) DO UPDATE SET next_epoch=excluded.next_epoch",
        [next],
    )?;
    Ok(start)
}

pub fn set_write_intent_with_epoch(
    tx: &Transaction<'_>,
    slab_id: u32,
    stripe_idx: u8,
    member_id: u32,
    expected_epoch: u64,
) -> Result<()> {
    validate_stripe(stripe_idx)?;
    tx.execute(
        "INSERT OR REPLACE INTO write_intent_bitmap
         (slab_id,stripe_idx,member_id,expected_epoch) VALUES (?1,?2,?3,?4)",
        params![slab_id, stripe_idx, member_id, expected_epoch],
    )?;
    Ok(())
}

pub fn clear_write_intent_if_epoch(
    tx: &Transaction<'_>,
    slab_id: u32,
    stripe_idx: u8,
    member_id: u32,
    expected_epoch: u64,
) -> Result<bool> {
    Ok(tx.execute(
        "DELETE FROM write_intent_bitmap
         WHERE slab_id=?1 AND stripe_idx=?2 AND member_id=?3 AND expected_epoch=?4",
        params![slab_id, stripe_idx, member_id, expected_epoch],
    )? == 1)
}

pub fn clear_write_intents_for_member(
    tx: &Transaction<'_>,
    member_id: u32,
    rows: &[(u32, u8)],
) -> Result<usize> {
    for &(_, stripe_idx) in rows {
        validate_stripe(stripe_idx)?;
    }
    let mut stmt = tx.prepare_cached(
        "DELETE FROM write_intent_bitmap WHERE slab_id=?1 AND stripe_idx=?2 AND member_id=?3",
    )?;
    let mut cleared = 0;
    for &(slab_id, stripe_idx) in rows {
        cleared += stmt.execute(params![slab_id, stripe_idx, member_id])?;
    }
    Ok(cleared)
}

pub fn load_write_intents_with_epoch(conn: &Connection) -> Result<BTreeMap<(u32, u8, u32), u64>> {
    let has_epoch: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('write_intent_bitmap')
                       WHERE name='expected_epoch')",
        [],
        |row| row.get(0),
    )?;
    let mut stmt = conn.prepare(if has_epoch {
        "SELECT slab_id,stripe_idx,member_id,expected_epoch FROM write_intent_bitmap"
    } else {
        "SELECT slab_id,stripe_idx,member_id,0 FROM write_intent_bitmap"
    })?;
    let rows = stmt.query_map([], |row| {
        Ok(((row.get(0)?, row.get(1)?, row.get(2)?), row.get(3)?))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub fn write_intents(conn: &Connection, member_id: u32) -> Result<Vec<(u32, u8)>> {
    let mut stmt = conn.prepare("SELECT slab_id,stripe_idx FROM write_intent_bitmap WHERE member_id=?1 ORDER BY slab_id,stripe_idx")?;
    let rows = stmt.query_map([member_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DegradedEvidence {
    pub epoch: u64,
    pub missing_member_id: u32,
    pub missing_member_uuid: [u8; 16],
}

/// The last epoch is retained after the active evidence has been cleared.
pub fn degraded_evidence(conn: &Connection) -> Result<(u64, Option<DegradedEvidence>)> {
    let (epoch, id, uuid) = conn.query_row(
        "SELECT epoch,missing_member_id,missing_member_uuid FROM degraded_evidence WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let active = match (id, uuid) {
        (None, None) => None,
        (Some(missing_member_id), Some(missing_member_uuid)) => Some(DegradedEvidence {
            epoch,
            missing_member_id,
            missing_member_uuid,
        }),
        _ => return Err(invalid("incomplete degraded evidence")),
    };
    Ok((epoch, active))
}

pub fn record_degraded_evidence(tx: &Transaction<'_>, evidence: DegradedEvidence) -> Result<()> {
    let (epoch, active) = degraded_evidence(tx)?;
    if active == Some(evidence) {
        return Ok(());
    }
    if active.is_some() || evidence.epoch <= epoch {
        return Err(invalid("conflicting or regressed degraded evidence"));
    }
    tx.execute(
        "UPDATE degraded_evidence SET epoch=?1,missing_member_id=?2,missing_member_uuid=?3 WHERE id=1",
        params![evidence.epoch, evidence.missing_member_id, evidence.missing_member_uuid],
    )?;
    Ok(())
}

/// Clear evidence after publishing the recovered generation.
pub fn clear_degraded_evidence(tx: &Transaction<'_>, epoch: u64) -> Result<()> {
    let updated = tx.execute(
        "UPDATE degraded_evidence SET missing_member_id=NULL,missing_member_uuid=NULL
         WHERE id=1 AND epoch=?1",
        [epoch],
    )?;
    if updated == 0 {
        return Err(invalid("degraded evidence epoch changed"));
    }
    Ok(())
}

pub fn pending_rebuilds(conn: &Connection) -> Result<Vec<(u32, [u8; 16])>> {
    let mut stmt = conn
        .prepare("SELECT member_id,target_member_uuid FROM rebuild_pending ORDER BY member_id")?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Persist the replacement identity before copying rows. Row progress lives
/// in the write-intent bitmap and can be updated in the same transaction.
pub fn set_pending_rebuild(
    tx: &Transaction<'_>,
    member_id: u32,
    target_uuid: Option<[u8; 16]>,
) -> Result<()> {
    if let Some(uuid) = target_uuid {
        let updated = tx.execute(
            "INSERT INTO rebuild_pending VALUES (?1,?2)
             ON CONFLICT(member_id) DO UPDATE SET target_member_uuid=excluded.target_member_uuid
             WHERE target_member_uuid=excluded.target_member_uuid",
            params![member_id, uuid],
        )?;
        if updated == 0 {
            return Err(invalid("replacement UUID changed during rebuild"));
        }
    } else {
        tx.execute(
            "DELETE FROM rebuild_pending WHERE member_id=?1",
            [member_id],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_previous_metadata_revision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(META_DB_FILE);
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "user_version", crate::config::FORMAT_VERSION_V6)
            .unwrap();
        drop(db);
        assert!(MetaDb::open(&path).is_err());
        assert!(open_read_only(&path).is_err());
    }

    #[test]
    fn extent_full_snapshot_and_restore() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = MetaDb::open(&dir.path().join(META_DB_FILE)).unwrap();
        db.commit_full(1, |tx| {
            assert_eq!(
                tx.pragma_query_value(None, "synchronous", |r| r.get::<_, i64>(0))?,
                2
            );
            tx.execute(
                "INSERT INTO pool_state VALUES (1,zeroblob(16),'pool',0,1,2,2,0,0,'{}')",
                [],
            )?;
            tx.execute("INSERT INTO members VALUES (1,zeroblob(16),0,100,1)", [])?;
            let run = ExtentRun {
                file_id: 1,
                logical_cluster: 0,
                cluster_len: 4,
                slab_id: 1,
                slab_slot_start: 7,
                flags: 0,
            };
            put_extent(tx, run)?;
            put_extent(
                tx,
                ExtentRun {
                    logical_cluster: 4,
                    slab_slot_start: 11,
                    ..run
                },
            )?;
            assert_eq!(extents(tx, 1)?[0].cluster_len, 8);
            assert_eq!(remove_extent_range(tx, 1, 2, 4)?[0].slab_slot_start, 9);
            assert_eq!(extents(tx, 1)?.len(), 2);
            set_stripe_mask(tx, 1, 0, 1 << 100)?;
            set_write_intent(tx, 1, 0, 1, true)?;
            set_pending_rebuild(tx, 1, Some([3; 16]))?;
            record_degraded_evidence(
                tx,
                DegradedEvidence {
                    epoch: 1,
                    missing_member_id: 1,
                    missing_member_uuid: [2; 16],
                },
            )?;
            Ok(())
        })
        .unwrap();
        fs::write(dir.path().join("blocked"), b"file").unwrap();
        assert!(db
            .backup_to_zst_atomic(&[dir.path().join("blocked").join("snapshot")])
            .is_err());
        let snapshot = dir.path().join("snapshot.zst");
        let (generation, digest) = db
            .backup_to_zst_atomic(std::slice::from_ref(&snapshot))
            .unwrap();
        assert_eq!(generation, 2);
        let restored =
            MetaDb::restore_from_zst(&snapshot, &dir.path().join("restored.db"), digest).unwrap();
        assert_eq!(
            stripe_mask(restored.connection(), 1, 0).unwrap(),
            Some(1 << 100)
        );
        assert_eq!(write_intents(restored.connection(), 1).unwrap(), [(1, 0)]);
        assert_eq!(
            pending_rebuilds(restored.connection()).unwrap(),
            [(1, [3; 16])]
        );
        assert_eq!(
            degraded_evidence(restored.connection()).unwrap(),
            (
                1,
                Some(DegradedEvidence {
                    epoch: 1,
                    missing_member_id: 1,
                    missing_member_uuid: [2; 16],
                })
            )
        );
        assert!(fs::read_dir(dir.path()).unwrap().all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("meta_snapshot_")));
    }
    #[test]
    fn epoch_reservation_persists_across_open_and_rolls_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.db");
        let mut db = MetaDb::open(&path).unwrap();
        {
            let tx = db.conn.transaction().unwrap();
            assert_eq!(reserve_epoch_block(&tx, 10_000).unwrap(), 1);
            tx.commit().unwrap();
        }
        {
            let tx = db.conn.transaction().unwrap();
            assert_eq!(reserve_epoch_block(&tx, 5).unwrap(), 10_001);
            assert!(reserve_epoch_block(&tx, 0).is_err());
            assert!(reserve_epoch_block(&tx, u64::MAX).is_err());
            tx.rollback().unwrap();
        }
        drop(db);
        let mut db = MetaDb::open(&path).unwrap();
        let tx = db.conn.transaction().unwrap();
        assert_eq!(reserve_epoch_block(&tx, 2).unwrap(), 10_001);
    }

    #[test]
    fn epoch_intents_migrate_legacy_v7_and_clear_by_member() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.db");
        let legacy = Connection::open(&path).unwrap();
        legacy
            .execute_batch(&SCHEMA.replace(" expected_epoch INTEGER NOT NULL DEFAULT 0,", ""))
            .unwrap();
        legacy.pragma_update(None, "user_version", 7).unwrap();
        legacy
            .execute("INSERT INTO write_intent_bitmap VALUES (2,3,4)", [])
            .unwrap();
        drop(legacy);
        let before_readonly = std::fs::read(&path).unwrap();
        let readonly = open_read_only(&path).unwrap();
        let write_error = readonly
            .execute("DELETE FROM write_intent_bitmap", [])
            .unwrap_err();
        assert!(matches!(
            write_error,
            rusqlite::Error::SqliteFailure(error, _) if error.code == rusqlite::ErrorCode::ReadOnly
        ));
        assert_eq!(
            load_write_intents_with_epoch(&readonly).unwrap(),
            [((2, 3, 4), 0)].into()
        );
        drop(readonly);
        assert_eq!(std::fs::read(&path).unwrap(), before_readonly);
        let mut db = MetaDb::open(&path).unwrap();
        let tx = db.conn.transaction().unwrap();
        assert_eq!(reserve_epoch_block(&tx, 1).unwrap(), 1);
        set_write_intent_with_epoch(&tx, 2, 3, 4, 8).unwrap();
        set_write_intent_with_epoch(&tx, 2, 3, 4, 9).unwrap();
        set_write_intent(&tx, 2, 3, 4, true).unwrap();
        set_write_intent(&tx, 2, 3, 5, true).unwrap();
        assert_eq!(
            load_write_intents_with_epoch(&tx).unwrap(),
            [((2, 3, 4), 9), ((2, 3, 5), 0)].into()
        );
        assert_eq!(
            clear_write_intents_for_member(&tx, 4, &[(2, 3), (2, 3), (7, 0)]).unwrap(),
            1
        );
        tx.commit().unwrap();
        assert_eq!(
            load_write_intents_with_epoch(db.connection()).unwrap(),
            [((2, 3, 5), 0)].into()
        );
    }
}
