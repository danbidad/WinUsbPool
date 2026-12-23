use super::pool::diagnostics::{self, Timings};
use super::{invalid, meta_db, CLUSTER_SIZE};
use crate::Result;
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::Arc;
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    path::Path,
};

pub const STAGE_FILE: &str = "stage_v6.db";
pub const STAGE_SCHEMA_REVISION: u32 = 1;

pub struct StageStore {
    pub(in crate::v6) timings: Option<Arc<Timings>>,
    conn: Connection,
    sync_full: bool,
    stage_gen: u64,
    has_unsynced_normal: bool,
    clusters: BTreeMap<u64, BTreeSet<u64>>,
    total_clusters: u64,
    sizes: BTreeMap<u64, (u64, Option<i64>)>,
}

pub(crate) struct DirtyCluster {
    pub file: u64,
    pub logical: u64,
    pub data: Vec<u8>,
    pub dirty_seq: u64,
}

impl StageStore {
    pub fn open(dir: &Path) -> Result<Self> {
        let db = meta_db::open_read_only(&dir.join(meta_db::META_DB_FILE))?;
        let pool_id: [u8; 16] =
            db.query_row("SELECT pool_id FROM pool_state WHERE id=1", [], |r| {
                r.get(0)
            })?;
        Self::open_for_pool(dir, pool_id)
    }

    pub fn open_for_pool(dir: &Path, pool_id: [u8; 16]) -> Result<Self> {
        let mut conn = Connection::open(dir.join(STAGE_FILE))?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let revision: u32 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        match revision {
            0 if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%')",
                [],
                |r| r.get::<_, bool>(0),
            )? =>
            {
                tx.execute_batch(
                    "CREATE TABLE stage_identity (
                id INTEGER PRIMARY KEY CHECK(id=1), pool_id BLOB NOT NULL CHECK(length(pool_id)=16));
             CREATE TABLE staged_clusters (
                file_id INTEGER, logical_cluster INTEGER, data BLOB NOT NULL,
                dirty_seq INTEGER NOT NULL, PRIMARY KEY(file_id,logical_cluster));
             CREATE TABLE staged_nodes (
                file_id INTEGER PRIMARY KEY, parent_id INTEGER, name TEXT, name_folded TEXT,
                kind INTEGER, size INTEGER, attrs INTEGER, created_ns INTEGER,
                modified_ns INTEGER, accessed_ns INTEGER, op INTEGER);
             CREATE TABLE staged_truncates (
                file_id INTEGER PRIMARY KEY, min_size INTEGER NOT NULL);
             CREATE TABLE staged_sizes (
                file_id INTEGER PRIMARY KEY, size INTEGER NOT NULL, modified_ns INTEGER);",
                )?;
                tx.execute("INSERT INTO stage_identity VALUES (1,?1)", [pool_id])?;
                tx.pragma_update(None, "user_version", STAGE_SCHEMA_REVISION)?;
            }
            STAGE_SCHEMA_REVISION => {}
            _ => {
                return Err(crate::PoolError::UnsupportedFormat(format!(
                    "stage schema {revision}"
                )))
            }
        }
        let stored_id: [u8; 16] =
            tx.query_row("SELECT pool_id FROM stage_identity WHERE id=1", [], |r| {
                r.get(0)
            })?;
        if stored_id != pool_id {
            return Err(crate::PoolError::MemberMismatch(
                "staged data belongs to another pool".into(),
            ));
        }
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS stage_sync_state(
                 id INTEGER PRIMARY KEY CHECK(id=1), sync_seq INTEGER NOT NULL,
                 last_dirty_seq INTEGER NOT NULL);
             INSERT OR IGNORE INTO stage_sync_state VALUES(1, 0, 0);",
        )?;
        let stage_gen = tx.query_row(
            "SELECT max(last_dirty_seq, COALESCE((SELECT max(dirty_seq) FROM staged_clusters), 0))
             FROM stage_sync_state WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        tx.commit()?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        let mut clusters = BTreeMap::<_, BTreeSet<_>>::new();
        let mut total_clusters = 0;
        {
            let mut statement =
                conn.prepare("SELECT file_id,logical_cluster FROM staged_clusters")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                clusters.entry(row.get(0)?).or_default().insert(row.get(1)?);
                total_clusters += 1;
            }
        }
        let sizes = {
            let mut statement =
                conn.prepare("SELECT file_id,size,modified_ns FROM staged_sizes")?;
            let rows =
                statement.query_map([], |row| Ok((row.get(0)?, (row.get(1)?, row.get(2)?))))?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        Ok(Self {
            timings: None,
            conn,
            sync_full: true,
            stage_gen,
            has_unsynced_normal: false,
            clusters,
            total_clusters,
            sizes,
        })
    }

    pub fn stage_write(&mut self, file: u64, seq: u64, clusters: &[(u64, Vec<u8>)]) -> Result<()> {
        self.write(file, seq, clusters, None, &[])
    }

    pub(crate) fn stage_write_with_size_and_clear(
        &mut self,
        file: u64,
        seq: u64,
        clusters: &[(u64, Vec<u8>)],
        end_size: u64,
        modified_ns: Option<i64>,
        clear_size_files: &[u64],
    ) -> Result<()> {
        self.write(
            file,
            seq,
            clusters,
            Some((end_size, modified_ns)),
            clear_size_files,
        )
    }

    fn write(
        &mut self,
        file: u64,
        _seq: u64,
        clusters: &[(u64, Vec<u8>)],
        size: Option<(u64, Option<i64>)>,
        clear_size_files: &[u64],
    ) -> Result<()> {
        if clusters.is_empty() && size.is_none() && clear_size_files.is_empty() {
            return Ok(());
        }
        self.run_tx("v6.stage.write.commit_sql", |tx, seq| {
            if !clear_size_files.is_empty() {
                delete_staged_sizes(&tx, clear_size_files)?;
            }
            {
                let mut put = tx.prepare_cached(
                    "INSERT INTO staged_clusters VALUES (?1,?2,?3,?4)
                 ON CONFLICT DO UPDATE SET data=excluded.data,dirty_seq=excluded.dirty_seq",
                )?;
                for (logical, data) in clusters {
                    if data.len() != CLUSTER_SIZE {
                        return Err(invalid("staged cluster must contain exactly 16 KiB"));
                    }
                    put.execute(params![file, logical, data, seq])?;
                }
            }
            if let Some((end, modified)) = size {
                tx.execute(
                    "INSERT INTO staged_sizes VALUES (?1,?2,?3)
                 ON CONFLICT DO UPDATE SET size=max(size,excluded.size),
                    modified_ns=COALESCE(excluded.modified_ns,modified_ns)",
                    params![file, end, modified],
                )?;
            }
            Ok(())
        })?;
        for file in clear_size_files {
            self.sizes.remove(file);
        }
        if let Some((end, modified)) = size {
            let current = self.sizes.entry(file).or_default();
            current.0 = current.0.max(end);
            current.1 = modified.or(current.1);
        }
        if clusters.is_empty() {
            return Ok(());
        }
        let indexed = self.clusters.entry(file).or_default();
        for (logical, _) in clusters {
            self.total_clusters += u64::from(indexed.insert(*logical));
        }
        Ok(())
    }

    pub(crate) fn staged_size(&self, file: u64) -> Option<(u64, Option<i64>)> {
        self.sizes.get(&file).copied()
    }

    pub(crate) fn staged_sizes(&self) -> &BTreeMap<u64, (u64, Option<i64>)> {
        &self.sizes
    }

    pub(crate) fn staged_file_ids(&self) -> Vec<u64> {
        self.clusters
            .keys()
            .chain(self.sizes.keys())
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub(crate) fn purge_files(&mut self, files: &[u64]) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        self.set_sync_full(true)?;
        self.run_tx("v6.stage.purge_files.commit_sql", |tx, _| {
            let mut delete = tx.prepare_cached("DELETE FROM staged_clusters WHERE file_id=?1")?;
            for file in files {
                delete.execute([file])?;
            }
            delete_staged_sizes(tx, files)
        })?;
        for file in files {
            if let Some(clusters) = self.clusters.remove(file) {
                self.total_clusters -= clusters.len() as u64;
            }
            self.sizes.remove(file);
        }
        Ok(())
    }

    pub(crate) fn clear_staged_sizes(&mut self, files: &[u64]) -> Result<()> {
        if !files.iter().any(|file| self.sizes.contains_key(file)) {
            return Ok(());
        }
        // A later metadata commit can retire the cleanup marker.
        self.set_sync_full(true)?;
        self.run_tx("v6.stage.clear_sizes.commit_sql", |tx, _| {
            delete_staged_sizes(tx, files)
        })?;
        for file in files {
            self.sizes.remove(file);
        }
        Ok(())
    }

    pub fn read_staged_cluster(&self, file: u64, logical: u64) -> Result<Option<Vec<u8>>> {
        if !self.contains_cluster(file, logical) {
            return Ok(None);
        }
        Ok(self
            .conn
            .prepare_cached(
                "SELECT data FROM staged_clusters WHERE file_id=?1 AND logical_cluster=?2",
            )?
            .query_row(params![file, logical], |r| r.get(0))
            .optional()?)
    }

    pub(crate) fn checkpoint_passive(&self) -> Result<()> {
        self.conn
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?;
        Ok(())
    }

    pub(crate) fn set_sync_full(&mut self, full: bool) -> Result<()> {
        if self.sync_full != full {
            let value = if full { "FULL" } else { "NORMAL" };
            self.conn.pragma_update(None, "synchronous", value)?;
            self.sync_full = full;
        }
        Ok(())
    }

    pub fn flush_durable(&mut self) -> Result<()> {
        self.set_sync_full(true)?;
        meta_db::checkpoint_full(&self.conn)?;
        self.has_unsynced_normal = false;
        Ok(())
    }

    pub(crate) fn has_unsynced_normal(&self) -> bool {
        self.has_unsynced_normal
    }

    pub(crate) fn ensure_wal_synced(&mut self) -> Result<()> {
        if self.has_unsynced_normal() {
            self.set_sync_full(true)?;
            self.run_tx("v6.stage.wal_barrier.commit_sql", |tx, _| {
                if tx.execute(
                    "UPDATE stage_sync_state SET sync_seq=sync_seq+1 WHERE id=1",
                    [],
                )? != 1
                {
                    return Err(invalid("missing stage synchronization state"));
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn run_tx<T>(
        &mut self,
        name: &'static str,
        operation: impl FnOnce(&rusqlite::Transaction<'_>, u64) -> Result<T>,
    ) -> Result<T> {
        let seq = self
            .stage_gen
            .checked_add(1)
            .filter(|&seq| seq <= i64::MAX as u64)
            .ok_or_else(|| invalid("stage write counter exhausted"))?;
        let tx = self.conn.transaction()?;
        let value = operation(&tx, seq)?;
        if tx.execute(
            "UPDATE stage_sync_state SET last_dirty_seq=?1 WHERE id=1",
            [seq],
        )? != 1
        {
            return Err(invalid("missing stage synchronization state"));
        }
        let _timer = diagnostics::time(&self.timings, name, None);
        tx.commit()?;
        self.stage_gen = seq;
        self.has_unsynced_normal = !self.sync_full;
        Ok(value)
    }

    pub(crate) fn generation(&self) -> u64 {
        self.stage_gen
    }

    #[cfg(test)]
    pub(super) fn connection(&self) -> &Connection {
        &self.conn
    }

    /// The caller resolves physical addresses, including reservations for new S/ slots.
    pub(crate) fn take_drain_batch(
        &self,
        file: Option<u64>,
        limit: usize,
        open_files: Option<&BTreeMap<u64, u64>>,
        closed_only: bool,
    ) -> Result<Vec<DirtyCluster>> {
        if self.total_clusters == 0 || file.is_some_and(|id| !self.has_file(id)) {
            return Ok(Vec::new());
        }
        let mut by_file = self.conn.prepare_cached(
            "SELECT file_id,logical_cluster,data,dirty_seq FROM staged_clusters WHERE file_id=?1 ORDER BY logical_cluster LIMIT ?2"
        )?;
        let read_cluster = |row: &rusqlite::Row<'_>| {
            Ok(DirtyCluster {
                file: row.get(0)?,
                logical: row.get(1)?,
                data: row.get(2)?,
                dirty_seq: row.get(3)?,
            })
        };
        if let Some(id) = file {
            if closed_only && open_files.is_some_and(|files| files.contains_key(&id)) {
                return Ok(Vec::new());
            }
            let rows = by_file.query_map(params![id, limit], read_cluster)?;
            return Ok(rows.collect::<rusqlite::Result<_>>()?);
        }
        if let Some(open_files) = open_files {
            let mut batch = Vec::new();
            let closed = self
                .clusters
                .keys()
                .filter(|id| !open_files.contains_key(id));
            let open = open_files
                .keys()
                .filter(|id| !closed_only && self.has_file(**id));
            for &id in closed.chain(open) {
                let remaining = limit - batch.len();
                if remaining == 0 {
                    break;
                }
                for cluster in by_file.query_map(params![id, remaining], read_cluster)? {
                    batch.push(cluster?);
                }
            }
            return Ok(batch);
        }
        let mut all = self.conn.prepare_cached(
            "SELECT file_id,logical_cluster,data,dirty_seq FROM staged_clusters ORDER BY file_id,logical_cluster LIMIT ?1",
        )?;
        let rows = all.query_map([limit], read_cluster)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn closed_cluster_count(&self, open_files: &BTreeMap<u64, u64>) -> usize {
        self.clusters
            .iter()
            .filter(|(id, _)| !open_files.contains_key(id))
            .map(|(_, clusters)| clusters.len())
            .sum()
    }

    pub(crate) fn contains_cluster(&self, file: u64, logical: u64) -> bool {
        self.clusters
            .get(&file)
            .is_some_and(|clusters| clusters.contains(&logical))
    }

    pub(crate) fn has_file(&self, file: u64) -> bool {
        self.clusters.contains_key(&file)
    }

    pub(crate) fn overlaps(&self, file: u64, range: Range<u64>) -> Result<bool> {
        Ok(range.start < range.end
            && self
                .clusters
                .get(&file)
                .is_some_and(|clusters| clusters.range(range).next().is_some()))
    }

    pub(crate) fn remove_ranges(&mut self, ranges: &[(u64, u64, u64, u64)]) -> Result<()> {
        if !ranges.iter().any(|&(file, start, end, _)| {
            start < end
                && self
                    .clusters
                    .get(&file)
                    .is_some_and(|entries| entries.range(start..end).next().is_some())
        }) {
            return Ok(());
        }
        self.set_sync_full(true)?;
        let removals = self.run_tx("v6.stage.remove_ranges.commit_sql", |tx, _| {
            let mut delete = tx.prepare_cached(
                "DELETE FROM staged_clusters
                 WHERE file_id=?1 AND logical_cluster>=?2 AND logical_cluster<?3 AND dirty_seq<=?4
                 RETURNING logical_cluster",
            )?;
            let mut removals = Vec::new();
            for &(file, start, end, max_seq) in ranges {
                let deleted =
                    delete.query_map(params![file, start, end, max_seq], |row| row.get(0))?;
                for logical in deleted {
                    removals.push((file, logical?));
                }
            }
            Ok(removals)
        })?;
        for (file, logical) in removals {
            let entries = self.clusters.get_mut(&file).unwrap();
            self.total_clusters -= u64::from(entries.remove(&logical));
            if entries.is_empty() {
                self.clusters.remove(&file);
            }
        }
        Ok(())
    }

    pub fn used_bytes(&self) -> Result<u64> {
        Ok(self.total_clusters * CLUSTER_SIZE as u64)
    }

    pub(crate) fn append_cluster_ranges(
        &self,
        pending: &mut std::collections::BTreeMap<u64, Vec<std::ops::Range<u64>>>,
    ) {
        for (&file, clusters) in &self.clusters {
            let ranges = pending.entry(file).or_default();
            for &cluster in clusters {
                match ranges.last_mut() {
                    Some(tail) if tail.end == cluster => tail.end += 1,
                    _ => ranges.push(cluster..cluster + 1),
                }
            }
        }
    }

    pub fn needs_pressure_drain(&self, max_cache_bytes: u64) -> Result<bool> {
        let used = self.used_bytes()?;
        Ok(used != 0 && u128::from(used) * 5 >= u128::from(max_cache_bytes) * 4)
    }

    pub fn discard_all(&mut self) -> Result<()> {
        self.set_sync_full(true)?;
        self.run_tx("v6.stage.discard_all.commit_sql", |tx, _| {
            tx.execute_batch(
                "DELETE FROM staged_clusters; DELETE FROM staged_nodes;
                 DELETE FROM staged_truncates; DELETE FROM staged_sizes;",
            )?;
            Ok(())
        })?;
        self.clusters.clear();
        self.sizes.clear();
        self.total_clusters = 0;
        self.flush_durable()
    }
}

fn delete_staged_sizes(tx: &rusqlite::Transaction<'_>, files: &[u64]) -> Result<()> {
    let mut delete = tx.prepare_cached("DELETE FROM staged_sizes WHERE file_id=?1")?;
    for file in files {
        delete.execute([file])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_cannot_delete_a_newer_version_of_the_same_cluster() {
        let dir = tempfile::tempdir().unwrap();
        let mut stage = StageStore::open_for_pool(dir.path(), [1; 16]).unwrap();
        stage
            .stage_write(1, 2, &[(0, vec![0x17; CLUSTER_SIZE])])
            .unwrap();
        let old = stage
            .take_drain_batch(Some(1), 1, None, false)
            .unwrap()
            .remove(0);
        stage
            .stage_write(1, 2, &[(0, vec![0x28; CLUSTER_SIZE])])
            .unwrap();
        let newer = stage.generation();
        assert!(old.dirty_seq < newer);
        stage.remove_ranges(&[(1, 0, 1, old.dirty_seq)]).unwrap();
        assert_eq!(stage.used_bytes().unwrap(), CLUSTER_SIZE as u64);
        assert_eq!(stage.read_staged_cluster(1, 0).unwrap().unwrap()[0], 0x28);
        drop(stage);

        let mut stage = StageStore::open_for_pool(dir.path(), [1; 16]).unwrap();
        assert!(stage.generation() >= newer);
        stage.remove_ranges(&[(1, 0, 1, newer)]).unwrap();
        assert_eq!(stage.used_bytes().unwrap(), 0);
    }

    #[test]
    fn stage_size_cleanup_shares_the_write_transaction() {
        // Contract: a failed replacement write rolls back the previous file's size
        // deletion as well. A separate durable cleanup before the write would lose it.
        let dir = tempfile::tempdir().unwrap();
        let mut stage = StageStore::open_for_pool(dir.path(), [1; 16]).unwrap();
        let valid = [(0, vec![1; CLUSTER_SIZE])];
        stage
            .stage_write_with_size_and_clear(1, 1, &valid, 1, None, &[])
            .unwrap();
        assert!(stage
            .stage_write_with_size_and_clear(2, 2, &[(0, vec![2])], 1, None, &[1])
            .is_err());
        assert_eq!(stage.staged_size(1), Some((1, None)));
        let size: u64 = stage
            .conn
            .query_row("SELECT size FROM staged_sizes WHERE file_id=1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(size, 1);
        stage
            .stage_write_with_size_and_clear(2, 2, &valid, 1, None, &[1])
            .unwrap();
        assert_eq!(stage.staged_size(1), None);
        assert_eq!(stage.staged_size(2), Some((1, None)));
    }

    #[test]
    fn stage_and_meta_keep_full_sync_with_default_wal_checkpoint_threshold() {
        // Contract: changing WAL checkpoint frequency must preserve the FULL commit
        // durability used by WT. Check the actual connections because these PRAGMAs are local.
        // Stage keeps SQLite's default autocheckpoint (1000 pages); meta_db raises it
        // to 8192 pages for fewer checkpoints on the larger metadata WAL.
        let dir = tempfile::tempdir().unwrap();
        let stage = StageStore::open_for_pool(dir.path(), [1; 16]).unwrap();
        let meta = meta_db::MetaDb::open(&dir.path().join(meta_db::META_DB_FILE)).unwrap();
        for (conn, autocheckpoint) in [(&stage.conn, 1000), (meta.connection(), 8192)] {
            for (pragma, expected) in [("synchronous", 2), ("wal_autocheckpoint", autocheckpoint)] {
                assert_eq!(
                    conn.pragma_query_value(None, pragma, |row| row.get::<_, i64>(0))
                        .unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn rejects_foreign_pool_and_legacy_stage() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = meta_db::MetaDb::open(&dir.path().join(meta_db::META_DB_FILE)).unwrap();
        db.commit_full(0, |tx| {
            tx.execute(
                "INSERT INTO pool_state VALUES (1,?1,'pool',0,1,2,2,0,0,'{}')",
                [[1u8; 16]],
            )?;
            Ok(())
        })
        .unwrap();
        StageStore::open(dir.path()).unwrap();
        assert!(matches!(
            StageStore::open_for_pool(dir.path(), [2; 16]),
            Err(crate::PoolError::MemberMismatch(_))
        ));
        StageStore::open_for_pool(dir.path(), [1; 16]).unwrap();

        let legacy_dir = tempfile::tempdir().unwrap();
        let legacy = Connection::open(legacy_dir.path().join(STAGE_FILE)).unwrap();
        legacy
            .execute("CREATE TABLE staged_clusters (data BLOB)", [])
            .unwrap();
        drop(legacy);
        assert!(matches!(
            StageStore::open_for_pool(legacy_dir.path(), [1; 16]),
            Err(crate::PoolError::UnsupportedFormat(_))
        ));
    }
}
