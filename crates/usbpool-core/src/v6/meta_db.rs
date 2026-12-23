use super::pool::diagnostics::{self, Timings};
use super::{
    compression::{self, CuFrameMeta},
    invalid,
    pool::{CLUSTER, SLOTS_PER_ROW, SQLITE_END},
    SLAB_STRIPES,
};
use crate::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub const META_DB_FILE: &str = "meta_core.db";
pub const MAX_META_SNAPSHOT_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const COPY_BUFFER_BYTES: usize = 256 * 1024;
pub const META_SCHEMA_REVISION: u32 = 8;
const LEGACY_SCHEMA_REVISION: u32 = 7;
const EPOCH_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS v6_wb_epoch (
 id INTEGER PRIMARY KEY CHECK(id=1), next_epoch INTEGER NOT NULL);";
const EXTENT_COLUMNS_V8: &str = "
ALTER TABLE file_extents ADD COLUMN physical_len INTEGER NOT NULL DEFAULT 0;
ALTER TABLE file_extents ADD COLUMN codec INTEGER NOT NULL DEFAULT 0;
ALTER TABLE file_extents ADD COLUMN compressed_bytes INTEGER NOT NULL DEFAULT 0;
UPDATE file_extents SET physical_len = cluster_len WHERE physical_len = 0;
";
const SCHEMA_V7: &str = "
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

pub(super) fn schema_version(db: &Connection) -> Result<u32> {
    Ok(db.pragma_query_value(None, "user_version", |r| r.get(0))?)
}

pub(super) fn has_intent_epoch(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('write_intent_bitmap')
                       WHERE name='expected_epoch')",
        [],
        |row| row.get(0),
    )?)
}

pub(super) fn has_extent_columns(db: &Connection) -> Result<bool> {
    Ok(schema_version(db)? == META_SCHEMA_REVISION)
}

pub(crate) fn open_read_only(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: u32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if !matches!(version, LEGACY_SCHEMA_REVISION | META_SCHEMA_REVISION) {
        return Err(crate::PoolError::UnsupportedFormat(format!(
            "metadata schema {version}"
        )));
    }
    Ok(db)
}

pub struct MetaDb {
    pub(in crate::v6) timings: Option<Arc<Timings>>,
    conn: Connection,
    version: u32,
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
        let v8 = schema_version(&self.conn)? == META_SCHEMA_REVISION;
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
            if v8 {
                tx.execute_batch("CREATE TABLE IF NOT EXISTS v6_pending_batch (
             batch_id INTEGER PRIMARY KEY, state INTEGER NOT NULL CHECK(state IN (0,1)),
             tx_seqs_json TEXT NOT NULL, publish_json TEXT NOT NULL, created_tx_seq INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS v6_restore_identity (
             id INTEGER PRIMARY KEY CHECK(id=1), token BLOB NOT NULL CHECK(length(token)=16));")?;
            }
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
                tx.execute_batch(SCHEMA_V7)?;
                tx.execute_batch(EXTENT_COLUMNS_V8)?;
                tx.execute_batch(EPOCH_SCHEMA)?;
                tx.pragma_update(None, "user_version", META_SCHEMA_REVISION)?;
                tx.commit()?;
            }
            LEGACY_SCHEMA_REVISION | META_SCHEMA_REVISION => {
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
                if version == LEGACY_SCHEMA_REVISION {
                    tx.execute_batch(EXTENT_COLUMNS_V8)?;
                    tx.pragma_update(None, "user_version", META_SCHEMA_REVISION)?;
                }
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
            version: META_SCHEMA_REVISION,
            path,
            timings: None,
            sync_mode: SyncMode::Full,
            has_unsynced_normal: false,
        })
    }

    /// Open only an isolated copy. Legacy copies keep their original schema revision.
    pub(super) fn open_isolated(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        let version = schema_version(&conn)?;
        if !matches!(version, LEGACY_SCHEMA_REVISION | META_SCHEMA_REVISION) {
            return Err(crate::PoolError::UnsupportedFormat(format!(
                "metadata schema {version}"
            )));
        }
        Ok(Self {
            conn,
            version,
            path: path.to_path_buf(),
            timings: None,
            sync_mode: SyncMode::Full,
            has_unsynced_normal: false,
        })
    }

    pub(super) fn seal_isolated_copy(&mut self) -> Result<()> {
        self.conn = open_read_only(&self.path)?;
        Ok(())
    }

    pub(super) fn extent_columns(&self) -> &'static str {
        extent_column_names(self.version == META_SCHEMA_REVISION)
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
        let snapshot = self.prepare_snapshot()?;
        for (index, target) in targets.iter().enumerate() {
            snapshot.publish(target).map_err(|e| match members {
                Some(members) => members[index].error(crate::MemberOp::Write, e),
                None => crate::common::durable_fs::member_path_io(target, e),
            })?;
        }
        Ok((snapshot.generation, snapshot.sha256))
    }

    pub(crate) fn prepare_snapshot(&mut self) -> Result<PreparedSnapshot> {
        // Reserve a generation even if some files get published before an error.
        let generation: u64 = self.run_tx(SyncMode::Full, |tx| {
            Ok(tx.query_row(
                "UPDATE pool_state SET last_backup_gen=last_backup_gen+1
                 WHERE id=1 RETURNING last_backup_gen",
                [],
                |r| r.get(0),
            )?)
        })?;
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
        let uncompressed_bytes = fs::metadata(&temp.0)?.len();
        if uncompressed_bytes > MAX_META_SNAPSHOT_BYTES {
            return Err(invalid("metadata snapshot exceeds the 4 GiB limit"));
        }
        let (_, free) = crate::common::durable_fs::disk_space(self.path.parent().unwrap())?;
        if free.saturating_mul(2) < uncompressed_bytes * 5 {
            return Err(crate::PoolError::OutOfSpace(
                "insufficient SSD space for metadata snapshot".into(),
            ));
        }
        let compressed = SnapshotTemp(temp.0.with_extension("zst"));
        let mut output =
            BufWriter::with_capacity(COPY_BUFFER_BYTES, create_snapshot_file(&compressed.0)?);
        let mut encoder = zstd::stream::write::Encoder::new(&mut output, 3)?;
        copy_snapshot(&mut File::open(&temp.0)?, &mut encoder)?;
        encoder.finish()?.flush()?;
        let compressed_bytes = output.get_ref().metadata()?.len();
        let sha256 = file_digest(&mut File::open(&compressed.0)?)?;
        Ok(PreparedSnapshot {
            generation,
            sha256,
            uncompressed_bytes,
            compressed_bytes,
            compressed,
        })
    }

    /// Restore to a new metadata path. Check the digest from the USB superblock first.
    pub fn restore_from_zst(
        snapshot: &Path,
        target: &Path,
        expected_sha256: [u8; 32],
    ) -> Result<Self> {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut path = target.as_os_str().to_os_string();
            path.push(suffix);
            if Path::new(&path).try_exists()? {
                return Err(crate::PoolError::AlreadyExists);
            }
        }
        Self::stage_snapshot(snapshot, target, expected_sha256, None)?;
        Self::open(target)
    }

    /// Verify the snapshot bytes and schema without opening it for writes.
    pub(super) fn stage_snapshot(
        snapshot: &Path,
        target: &Path,
        expected_sha256: [u8; 32],
        expected_len: Option<u64>,
    ) -> Result<()> {
        if expected_len.is_some_and(|len| len > MAX_META_SNAPSHOT_BYTES) {
            return Err(invalid("metadata snapshot length exceeds the 4 GiB limit"));
        }
        let mut compressed = File::open(snapshot)
            .map_err(|e| crate::common::durable_fs::member_path_io(snapshot, e))?;
        if file_digest(&mut compressed)? != expected_sha256 {
            return Err(invalid(format!(
                "snapshot SHA-256 mismatch at {}",
                snapshot.display()
            )));
        }
        compressed.seek(SeekFrom::Start(0))?;
        let temp = SnapshotTemp(target.with_extension("restore.sqlite"));
        let mut file = create_snapshot_file(&temp.0)?;
        let reader = BufReader::with_capacity(COPY_BUFFER_BYTES, compressed);
        let mut decoder = zstd::stream::read::Decoder::with_buffer(reader)?;
        // Read one extra byte to distinguish an exact-limit file from an oversized file.
        let cap = expected_len.unwrap_or(MAX_META_SNAPSHOT_BYTES);
        let len = copy_snapshot(&mut decoder.by_ref().take(cap + 1), &mut file)?;
        if len > cap || expected_len.is_some_and(|expected| len != expected) {
            return Err(invalid("metadata snapshot uncompressed length mismatch"));
        }
        file.sync_all()?;
        drop(file);
        {
            let conn =
                Connection::open_with_flags(&temp.0, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            let check: String = conn.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
            if check != "ok" {
                return Err(invalid(format!(
                    "invalid metadata snapshot at {}",
                    snapshot.display()
                )));
            }
            let version = schema_version(&conn)?;
            if !matches!(version, LEGACY_SCHEMA_REVISION | META_SCHEMA_REVISION) {
                return Err(crate::PoolError::UnsupportedFormat(format!(
                    "metadata schema {version}"
                )));
            }
        }
        fs::hard_link(&temp.0, target)?;
        crate::common::durable_fs::sync_parent(target)?;
        Ok(())
    }
}

pub(crate) struct PreparedSnapshot {
    pub generation: u64,
    pub sha256: [u8; 32],
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    compressed: SnapshotTemp,
}

impl PreparedSnapshot {
    pub(super) fn publish(&self, target: &Path) -> io::Result<()> {
        use crate::common::durable_fs::{rename_durable, sync_parent};
        let temp = SnapshotTemp(target.with_extension(format!("{}.tmp", uuid::Uuid::new_v4())));
        let mut output = create_snapshot_file(&temp.0)?;
        copy_snapshot(&mut File::open(&self.compressed.0)?, &mut output)?;
        output.sync_all()?;
        drop(output);
        rename_durable(&temp.0, target, true)?;
        sync_parent(target)
    }
}

fn create_snapshot_file(path: &Path) -> io::Result<File> {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

fn copy_snapshot(reader: &mut impl Read, writer: &mut impl Write) -> io::Result<u64> {
    let mut buffer = vec![0; COPY_BUFFER_BYTES];
    let mut size = 0;
    loop {
        let len = reader.read(&mut buffer)?;
        if len == 0 {
            return Ok(size);
        }
        writer.write_all(&buffer[..len])?;
        size += len as u64;
    }
}

pub(super) fn file_digest(file: &mut File) -> io::Result<[u8; 32]> {
    let mut hash = Sha256::new();
    let mut buffer = vec![0; COPY_BUFFER_BYTES];
    loop {
        let len = file.read(&mut buffer)?;
        if len == 0 {
            break;
        }
        hash.update(&buffer[..len]);
    }
    Ok(hash.finalize().into())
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
    pub physical_len: u32,
    pub codec: u8,
    pub compressed_bytes: u32,
}

impl ExtentRun {
    pub fn is_compressed(&self) -> bool {
        self.codec != 0
    }

    pub fn frame_meta(&self) -> Option<CuFrameMeta> {
        self.is_compressed().then_some(CuFrameMeta {
            cluster_len: self.cluster_len,
            physical_len: self.physical_len,
            codec: self.codec,
            compressed_bytes: self.compressed_bytes,
        })
    }

    pub(crate) fn end(self) -> Result<u64> {
        self.logical_cluster
            .checked_add(u64::from(self.cluster_len))
            .filter(|_| {
                self.cluster_len != 0
                    && self
                        .slab_slot_start
                        .checked_add(self.physical_len)
                        .is_some()
            })
            .ok_or_else(|| invalid("invalid extent bounds"))
    }

    fn slice(self, start: u64, end: u64) -> Result<Self> {
        if self.is_compressed() {
            return if start == self.logical_cluster && end == self.end()? {
                Ok(self)
            } else {
                Err(invalid("cannot partially slice a compressed extent"))
            };
        }
        let len = (end - start) as u32;
        Ok(Self {
            logical_cluster: start,
            cluster_len: len,
            physical_len: len,
            slab_slot_start: self.slab_slot_start + (start - self.logical_cluster) as u32,
            ..self
        })
    }

    pub(super) fn from_row(file_id: u64, r: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            file_id,
            logical_cluster: r.get(0)?,
            cluster_len: r.get(1)?,
            slab_id: r.get(2)?,
            slab_slot_start: r.get(3)?,
            flags: r.get(4)?,
            physical_len: r.get(5)?,
            codec: r.get(6)?,
            compressed_bytes: r.get(7)?,
        })
    }
}

pub(super) fn validate_extent(run: &ExtentRun, actual_row_clusters: u32) -> Result<()> {
    let end = run.end()?;
    let row = run.slab_slot_start / SLOTS_PER_ROW;
    let slot = run.slab_slot_start % SLOTS_PER_ROW;
    if run.physical_len == 0
        || run.flags != 0
        || end > SQLITE_END.div_ceil(CLUSTER)
        || end.checked_mul(CLUSTER).is_none()
        || row >= SLAB_STRIPES as u32
    {
        return Err(invalid("invalid extent bounds"));
    }
    match run.codec {
        0 => {
            if run.physical_len != run.cluster_len
                || run.compressed_bytes != 0
                || run.slab_slot_start + run.physical_len > SLAB_STRIPES as u32 * SLOTS_PER_ROW
            {
                return Err(invalid("invalid extent range for raw extent"));
            }
            if slot >= actual_row_clusters {
                return Err(invalid("invalid extent slots for raw extent"));
            }
            Ok(())
        }
        1 | 2 => {
            compression::validate_frame_lengths(run.frame_meta().unwrap())?;
            if run.logical_cluster % 16 != 0
                || slot
                    .checked_add(run.physical_len)
                    .is_none_or(|end| end > actual_row_clusters)
            {
                return Err(invalid("invalid compressed extent placement"));
            }
            Ok(())
        }
        _ => Err(invalid("unknown extent codec")),
    }
}

/// SQL projection for v7 databases left at their original revision.
pub(super) fn extent_columns(db: &Connection) -> Result<&'static str> {
    Ok(extent_column_names(has_extent_columns(db)?))
}

fn extent_column_names(v8: bool) -> &'static str {
    if v8 {
        "logical_cluster,cluster_len,slab_id,slab_slot_start,flags,physical_len,codec,compressed_bytes"
    } else {
        "logical_cluster,cluster_len,slab_id,slab_slot_start,flags,cluster_len,0,0"
    }
}

pub fn extents(conn: &Connection, file_id: u64) -> Result<Vec<ExtentRun>> {
    let columns = extent_columns(conn)?;
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {columns} FROM file_extents WHERE file_id=?1 ORDER BY logical_cluster"
    ))?;
    let rows = stmt.query_map([file_id], |r| ExtentRun::from_row(file_id, r))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

static EXTENTS_OVERLAPPING_QUERIES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static EXTENTS_OVERLAPPING_ROWS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn bench_reset_overlap_counts() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        EXTENTS_OVERLAPPING_QUERIES.swap(0, Relaxed),
        EXTENTS_OVERLAPPING_ROWS.swap(0, Relaxed),
    )
}

pub fn extents_overlapping(
    conn: &Connection,
    file_id: u64,
    start: u64,
    end: u64,
) -> Result<Vec<ExtentRun>> {
    use std::sync::atomic::Ordering::Relaxed;
    if start >= end {
        return Ok(Vec::new());
    }
    let columns = extent_columns(conn)?;
    let sql = format!(
        "SELECT {columns} FROM file_extents WHERE file_id=?1
         AND logical_cluster=(SELECT max(logical_cluster) FROM file_extents
                              WHERE file_id=?1 AND logical_cluster<?2)
         UNION ALL
         SELECT {columns} FROM file_extents WHERE file_id=?1
         AND logical_cluster>=?2 AND logical_cluster<?3 ORDER BY logical_cluster"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let rows = stmt.query_map(params![file_id, start, end], |r| {
        ExtentRun::from_row(file_id, r)
    })?;
    EXTENTS_OVERLAPPING_QUERIES.fetch_add(1, Relaxed);
    let mut extents = Vec::new();
    for row in rows {
        EXTENTS_OVERLAPPING_ROWS.fetch_add(1, Relaxed);
        let run = row?;
        if run.logical_cluster < end && run.end()? > start {
            extents.push(run);
        }
    }
    Ok(extents)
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
        "SELECT logical_cluster,cluster_len,slab_id,slab_slot_start,flags,physical_len,codec,compressed_bytes
         FROM file_extents
         WHERE file_id=?1 AND (logical_cluster BETWEEN ?2 AND ?3 OR logical_cluster=(
             SELECT max(logical_cluster) FROM file_extents WHERE file_id=?1 AND logical_cluster<?2))
         ORDER BY logical_cluster",
    )?;
    let rows = select.query_map(params![file_id, start, end], |r| {
        ExtentRun::from_row(file_id, r)
    })?;
    let affected = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    for &run in &affected {
        let run_end = run.end()?;
        if run_end <= start || run.logical_cluster >= end {
            current.push(run);
            continue;
        }
        removed.push(run.slice(run.logical_cluster.max(start), run_end.min(end))?);
        if run.logical_cluster < start {
            current.push(run.slice(run.logical_cluster, start)?);
        }
        if run_end > end {
            current.push(run.slice(end, run_end)?);
        }
    }
    current.extend(new);
    current.sort_by_key(|r| r.logical_cluster);
    let mut merged = Vec::<ExtentRun>::new();
    for run in current {
        if let Some(prev) = merged.last_mut() {
            if !prev.is_compressed()
                && !run.is_compressed()
                && prev.end()? == run.logical_cluster
                && prev.slab_id == run.slab_id
                && prev.flags == run.flags
                && prev.slab_slot_start + prev.cluster_len == run.slab_slot_start
            {
                prev.cluster_len = prev
                    .cluster_len
                    .checked_add(run.cluster_len)
                    .ok_or_else(|| invalid("merged extent exceeds the supported length"))?;
                prev.physical_len = prev.cluster_len;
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
    let mut insert =
        tx.prepare_cached("INSERT INTO file_extents VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)")?;
    for r in merged {
        insert.execute(params![
            r.file_id,
            r.logical_cluster,
            r.cluster_len,
            r.slab_id,
            r.slab_slot_start,
            r.flags,
            r.physical_len,
            r.codec,
            r.compressed_bytes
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
    let has_epoch = has_intent_epoch(conn)?;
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

    fn compressed_run(slab_slot_start: u32) -> ExtentRun {
        ExtentRun {
            file_id: 2,
            logical_cluster: 16,
            cluster_len: 16,
            slab_id: 1,
            slab_slot_start,
            flags: 0,
            physical_len: 1,
            codec: 1,
            compressed_bytes: 42,
        }
    }

    #[test]
    fn v7_upgrade_preserves_raw_extents_and_compression_stats_match_oracle() {
        use super::super::pool::space::{install_stats_cache, DbStats};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(META_DB_FILE);
        let legacy = Connection::open(&path).unwrap();
        legacy.execute_batch(SCHEMA_V7).unwrap();
        legacy
            .execute_batch(
                "PRAGMA user_version=7;
             INSERT INTO file_extents VALUES (2,0,1,1,0,0);",
            )
            .unwrap();
        drop(legacy);

        let mut db = MetaDb::open(&path).unwrap();
        db.ensure_extension_schema().unwrap();
        assert_eq!(schema_version(db.connection()).unwrap(), 8);
        assert_eq!(extents(db.connection(), 2).unwrap()[0].physical_len, 1);
        install_stats_cache(&db).unwrap();
        let verify = |conn: &Connection| {
            assert_eq!(
                DbStats::cached(conn).unwrap(),
                DbStats::oracle(conn).unwrap()
            )
        };
        verify(db.connection());
        db.run_tx(SyncMode::Full, |tx| {
            put_extent(tx, compressed_run(1))?;
            verify(tx);
            let counters: (u64, u64, u64) = tx.query_row(
                "SELECT comp_logical,comp_stored,comp_payload FROM temp.v6_stats",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            assert_eq!(counters, (16, 1, 42));
            tx.execute(
                "UPDATE file_extents SET compressed_bytes=43 WHERE codec=1",
                [],
            )?;
            verify(tx);
            tx.execute("DELETE FROM file_extents WHERE codec=1", [])?;
            verify(tx);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn validate_extent_fixed_stride_and_replace_range_keeps_compressed_units_whole() {
        for row in [16, 17, 127] {
            // Mirror2: 16 slots; the fixed physical stride is 128.
            validate_extent(&compressed_run(row * SLOTS_PER_ROW + 15), 16).unwrap();
            assert!(validate_extent(&compressed_run(row * SLOTS_PER_ROW + 16), 16).is_err());
            // K=3 RAID5: 32 data slots.
            validate_extent(&compressed_run(row * SLOTS_PER_ROW + 31), 32).unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let mut db = MetaDb::open(&dir.path().join(META_DB_FILE)).unwrap();
        db.run_tx(SyncMode::Full, |tx| {
            let run = compressed_run(1);
            let next = ExtentRun {
                logical_cluster: 32,
                slab_slot_start: 2,
                ..run
            };
            put_extent(tx, run)?;
            put_extent(tx, next)?;
            assert!(remove_extent_range(tx, 2, 17, 1)
                .unwrap_err()
                .to_string()
                .contains("cannot partially slice a compressed extent"));
            assert_eq!(extents(tx, 2)?, [run, next]);
            assert_eq!(remove_extent_range(tx, 2, 16, 16)?, [run]);
            let raw = ExtentRun {
                file_id: 3,
                logical_cluster: 0,
                slab_slot_start: 127,
                cluster_len: 1,
                physical_len: 1,
                codec: 0,
                compressed_bytes: 0,
                ..run
            };
            put_extent(tx, raw)?;
            put_extent(
                tx,
                ExtentRun {
                    logical_cluster: 1,
                    slab_slot_start: 128,
                    ..raw
                },
            )?;
            let merged = extents(tx, 3)?;
            assert_eq!(merged.len(), 1);
            assert_eq!((merged[0].cluster_len, merged[0].physical_len), (2, 2));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn v7_pending_row_mapping_json_round_trips_as_extent_mapping() {
        use super::super::pool::{Address, ExtentMapping, Publish};
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "PRAGMA user_version=7;
             CREATE TABLE v6_pending_row(tx_seq INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )
        .unwrap();
        let legacy = r#"{"mappings":[[2,16,{"slab":3,"row":17,"slot":4},2]],"clear_stage":[[2,16,18]],"extend":[2,294912,10]}"#;
        db.execute("INSERT INTO v6_pending_row VALUES (5,?1)", [legacy])
            .unwrap();
        let body: String = db
            .query_row("SELECT body FROM v6_pending_row WHERE tx_seq=5", [], |r| {
                r.get(0)
            })
            .unwrap();
        let publish: Publish = serde_json::from_str(&body).unwrap();
        let expected = ExtentMapping::raw(
            2,
            16,
            Address {
                slab: 3,
                row: 17,
                slot: 4,
            },
            2,
        );
        assert_eq!(publish.mappings, [expected.clone()]);
        assert_eq!(
            publish.mappings[0].to_extent_run().slab_slot_start,
            17 * 128 + 4
        );
        assert!(publish.remove_ranges.is_empty());
        assert!(publish.set_size.is_none());
        let current = serde_json::to_string(&publish).unwrap();
        assert_eq!(
            serde_json::from_str::<Publish>(&current).unwrap().mappings,
            [expected]
        );
    }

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
                physical_len: 4,
                codec: 0,
                compressed_bytes: 0,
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
            .execute_batch(&SCHEMA_V7.replace(" expected_epoch INTEGER NOT NULL DEFAULT 0,", ""))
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
