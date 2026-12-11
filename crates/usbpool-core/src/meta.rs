use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};

use crate::compress::StoredCodec;
use crate::stage::StripeKey;
use crate::stats::PoolStatsSnapshot;
use crate::{MemberRecord, MemberState, PoolError, PoolManifest, Result};

#[path = "meta_packs.rs"]
mod packs;

pub(crate) use packs::{SmallPackEntry, SmallPackRecord};

const ROOT_ID: u64 = 1;
const META_BATCH_MAX_OPS: usize = 256;
pub(crate) const DB_NAME: &str = "meta.db";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InspectedMetaDir {
    pub pool_id: String,
    pub pool_name: String,
    pub expected_member_ids: Vec<u32>,
}

/// Read the pool identity and expected membership from an existing metadata DB.
pub fn inspect_meta_dir(root: &Path) -> Result<InspectedMetaDir> {
    let conn = Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let (pool_id, settings): (String, String) = conn.query_row(
        "SELECT pool_id, settings FROM meta_state WHERE id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let pool_name = serde_json::from_str::<PoolManifest>(&settings)
        .map(|settings| settings.pool_name)
        .unwrap_or_default();
    let expected_member_ids = read_members(&conn)?
        .into_iter()
        .map(|member| member.member_id)
        .collect();
    Ok(InspectedMetaDir {
        pool_id,
        pool_name,
        expected_member_ids,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeKind {
    File,
    Directory,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum FileTier {
    #[default]
    Normal = 0,
    HotAuto = 1,
    HotRule = 2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StripeExtent {
    // Persisted member ID, independent of worker position.
    pub disk_idx: usize,
    pub disk_offset: u64,
    pub stored_len: usize,
    pub codec: StoredCodec,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileEntry {
    pub id: u64,
    pub parent_id: u64,
    pub name: String,
    pub kind: NodeKind,
    pub size: u64,
    pub created_ns: i64,
    pub modified_ns: i64,
    pub accessed_ns: i64,
    pub attributes: u32,
    pub tier: FileTier,
    pub(crate) last_write_ns: i64,
    pub(crate) random_writes: u32,
    pub(crate) incompressible: bool,
}

enum DeferredMetaOp {
    Create(FileEntry),
    SetTimesAndAttrs {
        id: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    },
}

pub struct MetaStore {
    pub(crate) conn: Connection,
    nodes: HashMap<u64, FileEntry>,
    children: HashMap<u64, HashMap<String, u64>>,
    hot: BTreeSet<u64>,
    pack_entries: HashMap<u64, SmallPackEntry>,
    extents: BTreeMap<StripeKey, StripeExtent>,
    live_bytes: BTreeMap<(u64, usize), u64>,
    lost_ranges: BTreeMap<u64, Vec<(u64, u64)>>,
    stripe_size: u64,
    next_file_id: u64,
    generation: i64,
    defer_meta_commits: bool,
    deferred_ops: Vec<DeferredMetaOp>,
    deferred_since: Option<Instant>,
    deferred_creates: HashMap<u64, usize>,
    deferred_attrs: HashMap<u64, usize>,
}

impl MetaStore {
    pub(crate) fn can_reinitialize(db: &Path, prior_pools: &BTreeSet<String>) -> bool {
        let Ok(conn) = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY) else {
            return false;
        };
        let pool: rusqlite::Result<String> = conn.query_row(
            "SELECT pool_id FROM meta_state WHERE id = 1",
            [],
            |row| row.get(0),
        );
        pool.is_ok_and(|id| prior_pools.contains(&id))
            || conn.query_row("SELECT NOT EXISTS(SELECT 1 FROM nodes WHERE id != 1)", [], |row| {
                row.get::<_, bool>(0)
            }).unwrap_or(false)
    }

    pub(crate) fn initialize(root: &Path, manifest: &PoolManifest, count: usize) -> Result<Self> {
        let source = root.join(DB_NAME);
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&source)?;
        let mut conn = Connection::open(&source)?;
        configure(&conn)?;
        let time = now_ns();
        let tx = conn.transaction()?;
        tx.execute_batch(
            "CREATE TABLE nodes (
                id INTEGER PRIMARY KEY,
                parent_id INTEGER NOT NULL,
                name TEXT NOT NULL,
                kind INTEGER NOT NULL CHECK(kind IN (0, 1)),
                size INTEGER NOT NULL CHECK(size >= 0),
                created_ns INTEGER NOT NULL,
                modified_ns INTEGER NOT NULL,
                accessed_ns INTEGER NOT NULL,
                attributes INTEGER NOT NULL,
                tier INTEGER NOT NULL DEFAULT 0 CHECK(tier IN (0, 1, 2)),
                last_write_ns INTEGER NOT NULL DEFAULT 0,
                random_writes INTEGER NOT NULL DEFAULT 0,
                incompressible INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE meta_state (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                next_file_id INTEGER NOT NULL,
                generation INTEGER NOT NULL,
                pool_id TEXT NOT NULL,
                next_member_id INTEGER NOT NULL,
                settings TEXT NOT NULL
            );
            CREATE TABLE members (
                member_id INTEGER PRIMARY KEY,
                state INTEGER NOT NULL CHECK(state IN (0, 1)),
                added_at_unix_ms INTEGER NOT NULL
            );
            CREATE TABLE pending_add (
                member_id INTEGER PRIMARY KEY,
                root BLOB NOT NULL
            );
            CREATE TABLE pending_remove (
                member_id INTEGER PRIMARY KEY,
                root BLOB NOT NULL
            );
            CREATE TABLE pending_relocation (
                file_id INTEGER NOT NULL,
                disk_idx INTEGER NOT NULL,
                PRIMARY KEY (file_id, disk_idx)
            );
            CREATE TABLE pending_reclaim (
                file_id INTEGER NOT NULL,
                disk_idx INTEGER NOT NULL,
                PRIMARY KEY (file_id, disk_idx)
            );
            CREATE TABLE dirty_stripes (
                file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
                stripe_idx INTEGER NOT NULL CHECK(stripe_idx >= 0),
                PRIMARY KEY (file_id, stripe_idx)
            );
            CREATE TABLE stripe_map (
                file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
                stripe_idx INTEGER NOT NULL CHECK(stripe_idx >= 0),
                disk_idx INTEGER NOT NULL REFERENCES members(member_id),
                disk_offset INTEGER NOT NULL CHECK(disk_offset >= 0),
                stored_len INTEGER NOT NULL CHECK(stored_len >= 0),
                codec INTEGER NOT NULL CHECK(codec IN (0, 1, 2, 3)),
                PRIMARY KEY (file_id, stripe_idx)
            );
            CREATE TABLE pending_compaction (
                file_id INTEGER NOT NULL,
                disk_idx INTEGER NOT NULL,
                ready INTEGER NOT NULL CHECK(ready IN (0, 1)),
                PRIMARY KEY (file_id, disk_idx)
            );
            CREATE TABLE ssd_undo (
                file_id INTEGER NOT NULL,
                stripe_idx INTEGER NOT NULL CHECK(stripe_idx >= -1),
                data BLOB NOT NULL,
                PRIMARY KEY (file_id, stripe_idx)
            );
            CREATE TABLE pending_cleanup (
                file_id INTEGER PRIMARY KEY,
                full_bytes INTEGER
            );",
        )?;
        tx.execute(
            "INSERT INTO meta_state VALUES (1, 2, 1, ?1, ?2, ?3)",
            params![manifest.pool_id, count, serde_json::to_string(manifest)?],
        )?;
        for id in 0..count {
            tx.execute(
                "INSERT INTO members VALUES (?1, 0, ?2)",
                params![id, manifest.created_at_unix_ms],
            )?;
        }
        insert(
            &tx,
            &FileEntry {
                id: ROOT_ID,
                parent_id: ROOT_ID,
                name: String::new(),
                kind: NodeKind::Directory,
                size: 0,
                created_ns: time,
                modified_ns: time,
                accessed_ns: time,
                attributes: 0x10,
                tier: FileTier::Normal,
                last_write_ns: 0,
                random_writes: 0,
                incompressible: false,
            },
        )?;
        tx.commit()?;
        packs::ensure_pack_schema(&conn)?;
        crate::parity::ensure_schema(&conn)?;
        Self::load(conn)
    }

    pub(crate) fn inspect_members(root: &Path) -> Result<(String, Vec<MemberRecord>)> {
        let conn =
            Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let pool_id = conn.query_row("SELECT pool_id FROM meta_state WHERE id = 1", [], |row| {
            row.get(0)
        })?;
        Ok((pool_id, read_members(&conn)?))
    }

    pub(crate) fn members(&self) -> Result<Vec<MemberRecord>> {
        read_members(&self.conn)
    }

    pub(crate) fn check_settings(&self, manifest: &PoolManifest, meta_dir: &Path) -> Result<()> {
        let json: String =
            self.conn
                .query_row("SELECT settings FROM meta_state WHERE id = 1", [], |row| {
                    row.get(0)
                })?;
        let mut stored: PoolManifest = serde_json::from_str(&json)?;
        stored.member_id = manifest.member_id;
        if stored.meta_dir == meta_dir {
            stored.meta_dir = manifest.meta_dir.clone();
        }
        if &stored != manifest {
            return Err(PoolError::MemberMismatch(
                "manifest settings differ from metadata".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn next_member_id(&self) -> Result<u32> {
        let next: u64 = self.conn.query_row(
            "SELECT next_member_id FROM meta_state WHERE id = 1",
            [],
            |row| row.get(0),
        )?;
        u32::try_from(next).map_err(|_| PoolError::InvalidConfig("member IDs exhausted".into()))
    }

    pub(crate) fn pending_add(&self) -> Result<Option<(u32, PathBuf)>> {
        Ok(self
            .conn
            .query_row("SELECT member_id, root FROM pending_add", [], |row| {
                Ok((row.get(0)?, read_path(row.get(1)?)?))
            })
            .optional()?)
    }

    pub(crate) fn begin_add(&self, id: u32, root: &Path) -> Result<()> {
        self.conn.execute(
            "INSERT INTO pending_add VALUES (?1, ?2)",
            params![id, encode_path(root)],
        )?;
        Ok(())
    }

    pub(crate) fn register_member(&mut self, id: u32) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            tx.execute(
                "INSERT INTO members VALUES (?1, 0, ?2)",
                params![id, now_ns() / 1_000_000],
            )?;
            tx.execute(
                "UPDATE meta_state SET next_member_id = ?1 WHERE id = 1",
                [u64::from(id) + 1],
            )?;
            tx.execute("DELETE FROM pending_add WHERE member_id = ?1", [id])?;
            Ok(())
        })
    }

    pub(crate) fn mark_removing(&mut self, id: u32) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            tx.execute("UPDATE members SET state = 1 WHERE member_id = ?1", [id])?;
            Ok(())
        })
    }

    pub(crate) fn forget_member(&mut self, id: u32, root: &Path) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            tx.execute("DELETE FROM members WHERE member_id = ?1", [id])?;
            tx.execute("DELETE FROM pending_reclaim WHERE disk_idx = ?1", [id])?;
            tx.execute(
                "INSERT INTO pending_remove VALUES (?1, ?2)",
                params![id, encode_path(root)],
            )?;
            Ok(())
        })
    }

    pub(crate) fn inspect_retirements(root: &Path) -> Result<Vec<(u32, PathBuf)>> {
        let conn =
            Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Self::read_retirements(&conn)
    }

    pub(crate) fn retirements(&self) -> Result<Vec<(u32, PathBuf)>> {
        Self::read_retirements(&self.conn)
    }

    fn read_retirements(conn: &Connection) -> Result<Vec<(u32, PathBuf)>> {
        let mut stmt = conn.prepare("SELECT member_id, root FROM pending_remove")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, read_path(r.get(1)?)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn finish_retirement(&self, id: u32) -> Result<()> {
        self.conn
            .execute("DELETE FROM pending_remove WHERE member_id = ?1", [id])?;
        Ok(())
    }

    pub(crate) fn durable_maintenance(&self) -> Result<()> {
        self.conn.pragma_update(None, "synchronous", "FULL")?;
        Ok(())
    }

    pub(crate) fn with_full_sync<T>(
        &mut self,
        action: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let previous: i64 = self
            .conn
            .pragma_query_value(None, "synchronous", |row| row.get(0))?;
        if previous == 2 {
            // Offline maintenance already uses FULL throughout.
            return action(self);
        }
        self.conn.pragma_update(None, "synchronous", "FULL")?;
        let result = action(self);
        let restored = self.conn.pragma_update(None, "synchronous", "NORMAL");
        let value = result?;
        restored?;
        Ok(value)
    }

    pub(crate) fn flush_wal(&mut self) -> Result<()> {
        // Advance the generation to ensure this transaction writes a WAL frame.
        // This syncs earlier commits even while a backup reader pins the WAL.
        self.commit_full(|_| Ok(()))
    }

    pub(crate) fn begin_relocation(&mut self, destinations: &[(u64, usize)]) -> Result<()> {
        let tx = self.conn.transaction()?;
        for &(file, disk) in destinations {
            tx.execute(
                "INSERT INTO pending_relocation VALUES (?1, ?2)",
                params![file, disk],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn commit_relocation(
        &mut self,
        extents: &[(StripeKey, StripeExtent)],
        reclaim: &[(u64, usize)],
    ) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            put_extents(tx, extents)?;
            for &(file, disk) in reclaim {
                tx.execute(
                    "INSERT OR IGNORE INTO pending_reclaim VALUES (?1, ?2)",
                    params![file, disk],
                )?;
            }
            tx.execute("DELETE FROM pending_relocation", [])?;
            Ok(())
        })?;
        self.update_extents(extents);
        Ok(())
    }

    pub(crate) fn relocations(&self) -> Result<Vec<(u64, usize)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, disk_idx FROM pending_relocation")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn clear_relocations(&self) -> Result<()> {
        self.conn.execute("DELETE FROM pending_relocation", [])?;
        Ok(())
    }

    pub(crate) fn reclaims(&self) -> Result<Vec<(u64, usize)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, disk_idx FROM pending_reclaim")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn clear_reclaim(&self, file: u64, disk: usize) -> Result<()> {
        self.conn.execute(
            "DELETE FROM pending_reclaim WHERE file_id = ?1 AND disk_idx = ?2",
            params![file, disk],
        )?;
        Ok(())
    }

    pub(crate) fn open(root: &Path, pool_id: &str) -> Result<Self> {
        let conn =
            Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        check_pool_id(&conn, pool_id)?;
        let check: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
        if check != "ok" {
            return Err(PoolError::InvalidPoolState(check));
        }
        configure(&conn)?;
        packs::ensure_pack_schema(&conn)?;
        crate::parity::ensure_schema(&conn)?;
        Self::load(conn)
    }

    pub(crate) fn inspect_stats(
        root: &Path,
        pool_id: &str,
        stripe: u64,
    ) -> Result<PoolStatsSnapshot> {
        let mut conn =
            Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        check_pool_id(&conn, pool_id)?;
        let tx = conn.transaction()?;
        let (stripes, physical_usb_bytes, zero_stripes_skipped): (u64, u64, u64) = tx.query_row(
            "SELECT count(*), coalesce(sum(stored_len), 0), count(CASE WHEN codec = 3 THEN 1 END)
             FROM stripe_map",
            [],
            |row| Ok((row.get::<_, u64>(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let pending_dirty_stripes =
            tx.query_row("SELECT count(*) FROM dirty_stripes", [], |row| row.get(0))?;
        let (hot_files_count, tails) = tx.query_row(
            "SELECT count(*), coalesce(sum(size % ?1), 0) FROM nodes WHERE tier <> 0",
            [stripe],
            |row| Ok((row.get(0)?, row.get::<_, u64>(1)?)),
        )?;
        let hot_dirty: u64 = tx.query_row(
            "SELECT count(*) FROM dirty_stripes JOIN nodes ON nodes.id = file_id WHERE tier <> 0",
            [],
            |row| row.get(0),
        )?;
        let incompressible_files_skipped = tx.query_row(
            "SELECT count(*) FROM nodes WHERE incompressible <> 0",
            [],
            |row| row.get(0),
        )?;
        let has_packs: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'small_packs')",
            [], |row| row.get(0),
        )?;
        let (packed_logical, packed_physical) = if has_packs {
            packs::packed_usage(&tx)?
        } else {
            (0, 0)
        };
        Ok(PoolStatsSnapshot {
            logical_usb_bytes: stripes
                .saturating_mul(stripe)
                .saturating_add(packed_logical),
            physical_usb_bytes: physical_usb_bytes.saturating_add(packed_physical),
            zero_stripes_skipped,
            pending_dirty_stripes,
            hot_files_count,
            hot_tier_bytes: tails.saturating_add(hot_dirty.saturating_mul(stripe)),
            incompressible_files_skipped,
            ..PoolStatsSnapshot::default()
        })
    }

    fn load(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS lost_ranges (
                file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
                offset INTEGER NOT NULL CHECK(offset >= 0),
                len INTEGER NOT NULL CHECK(len > 0),
                PRIMARY KEY (file_id, offset)
            );",
        )?;
        let settings: String =
            conn.query_row("SELECT settings FROM meta_state WHERE id = 1", [], |row| {
                row.get(0)
            })?;
        let stripe_size = serde_json::from_str::<PoolManifest>(&settings)?.stripe_size as u64;
        let lost_ranges = {
            let mut query = conn
                .prepare("SELECT file_id, offset, len FROM lost_ranges ORDER BY file_id, offset")?;
            let mut rows = query.query([])?;
            let mut ranges = BTreeMap::<u64, Vec<(u64, u64)>>::new();
            while let Some(row) = rows.next()? {
                ranges
                    .entry(row.get(0)?)
                    .or_default()
                    .push((row.get(1)?, row.get(2)?));
            }
            ranges
        };
        let (next_file_id, generation): (u64, i64) = conn.query_row(
            "SELECT next_file_id, generation FROM meta_state WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let pack_entries = packs::load_entries(&conn)?;
        let mut store = Self {
            conn,
            nodes: HashMap::new(),
            children: HashMap::new(),
            hot: BTreeSet::new(),
            pack_entries,
            extents: BTreeMap::new(),
            live_bytes: BTreeMap::new(),
            lost_ranges,
            stripe_size,
            next_file_id,
            generation,
            defer_meta_commits: false,
            deferred_ops: Vec::new(),
            deferred_since: None,
            deferred_creates: HashMap::new(),
            deferred_attrs: HashMap::new(),
        };
        {
            let mut stmt = store.conn.prepare(
                "SELECT id, parent_id, name, kind, size, created_ns, modified_ns, accessed_ns, attributes, tier, last_write_ns, random_writes, incompressible FROM nodes",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let kind = match row.get::<_, i64>(3)? {
                    0 => NodeKind::File,
                    1 => NodeKind::Directory,
                    _ => return Err(invalid_tree()),
                };
                let entry = FileEntry {
                    id: row.get(0)?,
                    parent_id: row.get(1)?,
                    name: row.get(2)?,
                    kind,
                    size: row.get(4)?,
                    created_ns: row.get(5)?,
                    modified_ns: row.get(6)?,
                    accessed_ns: row.get(7)?,
                    attributes: row.get(8)?,
                    tier: match row.get::<_, u8>(9)? {
                        0 => FileTier::Normal,
                        1 => FileTier::HotAuto,
                        2 => FileTier::HotRule,
                        _ => return Err(invalid_tree()),
                    },
                    last_write_ns: row.get(10)?,
                    random_writes: row.get(11)?,
                    incompressible: row.get(12)?,
                };
                if entry.tier != FileTier::Normal {
                    store.hot.insert(entry.id);
                }
                store.nodes.insert(entry.id, entry);
            }
        }
        if generation < 1
            || !store.nodes.get(&ROOT_ID).is_some_and(|root| {
                root.kind == NodeKind::Directory
                    && root.parent_id == ROOT_ID
                    && root.name.is_empty()
            })
        {
            return Err(invalid_tree());
        }
        for entry in store.nodes.values() {
            if entry.id == 0
                || entry.id >= next_file_id
                || (entry.kind == NodeKind::Directory && entry.size != 0)
            {
                return Err(invalid_tree());
            }
            if entry.id == ROOT_ID {
                continue;
            }
            if !valid_name(&entry.name)
                || !store
                    .nodes
                    .get(&entry.parent_id)
                    .is_some_and(|parent| parent.kind == NodeKind::Directory)
                || store
                    .children
                    .entry(entry.parent_id)
                    .or_default()
                    .insert(name_key(&entry.name), entry.id)
                    .is_some()
            {
                return Err(invalid_tree());
            }
        }
        let mut pending = vec![ROOT_ID];
        let mut visited = 0;
        while let Some(id) = pending.pop() {
            visited += 1;
            if let Some(children) = store.children.get(&id) {
                pending.extend(children.values().copied());
            }
        }
        if visited != store.nodes.len() {
            return Err(invalid_tree());
        }
        {
            let mut stmt = store.conn.prepare(
                "SELECT file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec FROM stripe_map",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                store.extents.insert(
                    (row.get(0)?, row.get(1)?),
                    StripeExtent {
                        disk_idx: row.get(2)?,
                        disk_offset: row.get(3)?,
                        stored_len: row.get(4)?,
                        codec: StoredCodec::try_from(row.get::<_, u8>(5)?)?,
                    },
                );
            }
        }
        for (&(id, _), extent) in &store.extents {
            if extent.stored_len != 0 {
                let bytes = store.live_bytes.entry((id, extent.disk_idx)).or_default();
                *bytes = bytes
                    .checked_add(extent.stored_len as u64)
                    .ok_or_else(invalid_tree)?;
            }
        }
        Ok(store)
    }

    pub fn generation(&self) -> i64 {
        self.generation
    }

    pub(crate) fn start_delta_journal(&mut self) -> Result<()> {
        // Temporary triggers journal only live-engine mutations. Rebuild and
        // maintenance connections can update the same v4 schema without them.
        self.conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS meta_delta (
                seq INTEGER PRIMARY KEY, generation INTEGER NOT NULL, record TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS meta_delta_generation ON meta_delta(generation);",
        )?;
        for (event, row, filter, op, previous_size) in [
            ("INSERT", "new", "", "'Create'", "0"),
            ("DELETE", "old", "", "'Delete'", "old.size"),
            ("UPDATE", "new",
             "WHEN old.parent_id <> new.parent_id OR old.name <> new.name OR old.size <> new.size
                OR old.attributes <> new.attributes OR old.created_ns <> new.created_ns
                OR old.modified_ns <> new.modified_ns OR old.accessed_ns <> new.accessed_ns",
             "CASE WHEN old.parent_id <> new.parent_id OR old.name <> new.name THEN 'Rename'
                   WHEN old.size <> new.size THEN 'SetSize' ELSE 'SetAttrs' END",
             "old.size"),
        ] {
            self.conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER journal_nodes_{event} AFTER {event} ON main.nodes {filter}
                 BEGIN
                   INSERT INTO meta_delta(generation, record)
                   SELECT generation + 1, json_object(
                       'generation', generation + 1, 'op', {op}, 'file_id', {row}.id,
                       'parent_id', {row}.parent_id, 'name', {row}.name, 'kind', {row}.kind,
                       'attributes', {row}.attributes, 'size', {row}.size,
                       'previous_size', {previous_size}, 'created_ns', {row}.created_ns,
                       'modified_ns', {row}.modified_ns, 'accessed_ns', {row}.accessed_ns,
                       'next_write_gen', next_write_gen)
                   FROM meta_state CROSS JOIN pack_state;
                 END;"
            ))?;
        }
        self.flush_deferred()?;
        Ok(())
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        let parts = path_parts(path)?;
        self.resolve(&parts).cloned()
    }

    pub fn stat_id(&self, id: u64) -> Result<FileEntry> {
        self.entry(id).cloned()
    }

    pub(crate) fn entry(&self, id: u64) -> Result<&FileEntry> {
        self.nodes.get(&id).ok_or(PoolError::NotFound)
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<FileEntry>> {
        self.list_dir_by_id(self.stat_path(path)?.id)
    }

    pub fn list_dir_by_id(&self, dir_id: u64) -> Result<Vec<FileEntry>> {
        require_directory(self.nodes.get(&dir_id).ok_or(PoolError::NotFound)?)?;
        Ok(self
            .children
            .get(&dir_id)
            .into_iter()
            .flat_map(|children| children.values())
            .map(|id| self.nodes[id].clone())
            .collect())
    }

    fn resolve(&self, parts: &[&str]) -> Result<&FileEntry> {
        let mut node = &self.nodes[&ROOT_ID];
        for part in parts {
            require_directory(node)?;
            let id = self.child(node.id, part).ok_or(PoolError::NotFound)?;
            node = &self.nodes[&id];
        }
        Ok(node)
    }

    fn parent_and_name<'a>(&self, parts: &'a [&'a str]) -> Result<(u64, &'a str)> {
        let (&name, parents) = parts.split_last().ok_or(PoolError::InvalidPath)?;
        let parent = self.resolve(parents)?;
        require_directory(parent)?;
        Ok((parent.id, name))
    }

    fn child(&self, parent_id: u64, name: &str) -> Option<u64> {
        self.children.get(&parent_id)?.get(&name_key(name)).copied()
    }

    pub fn create(&mut self, path: &str, kind: NodeKind, attributes: u32) -> Result<FileEntry> {
        self.create_with_tier(path, kind, attributes, FileTier::Normal)
    }

    pub(crate) fn create_with_tier(
        &mut self,
        path: &str,
        kind: NodeKind,
        attributes: u32,
        tier: FileTier,
    ) -> Result<FileEntry> {
        let parts = path_parts(path)?;
        let (parent_id, name) = self.parent_and_name(&parts)?;
        if self.child(parent_id, name).is_some() {
            return Err(PoolError::AlreadyExists);
        }
        let next = self
            .next_file_id
            .checked_add(1)
            .filter(|id| *id <= i64::MAX as u64)
            .ok_or_else(|| PoolError::InvalidPoolState("file IDs exhausted".into()))?;
        let time = now_ns();
        let entry = FileEntry {
            id: self.next_file_id,
            parent_id,
            name: name.into(),
            kind,
            size: 0,
            created_ns: time,
            modified_ns: time,
            accessed_ns: time,
            attributes,
            tier,
            last_write_ns: time,
            random_writes: 0,
            incompressible: false,
        };
        if self.defer_meta_commits {
            self.next_file_id = next;
            self.deferred_creates
                .insert(entry.id, self.deferred_ops.len());
            self.deferred_ops
                .push(DeferredMetaOp::Create(entry.clone()));
        } else {
            self.commit(next, |tx| insert(tx, &entry))?;
        }
        self.add_child(&entry);
        self.update_live(entry.clone());
        if self.defer_meta_commits {
            self.schedule_deferred_flush()?;
        }
        Ok(entry)
    }

    pub fn delete(&mut self, path: &str) -> Result<FileEntry> {
        self.delete_with_cleanup(path).map(|(entry, _)| entry)
    }

    pub(crate) fn delete_with_cleanup(&mut self, path: &str) -> Result<(FileEntry, bool)> {
        let entry = self.stat_path(path)?;
        self.delete_entry_with_cleanup(entry)
    }

    pub(crate) fn delete_entry_with_cleanup(
        &mut self,
        entry: FileEntry,
    ) -> Result<(FileEntry, bool)> {
        self.require_removable(&entry)?;
        let has_extents = self.extents(entry.id).next().is_some();
        let needs_cleanup = self.commit(self.next_file_id, |tx| remove(tx, entry.id, has_extents))?;
        self.remove_entry(&entry);
        Ok((entry, needs_cleanup))
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        self.require_removable(self.resolve(&path_parts(path)?)?)
    }

    fn require_removable(&self, entry: &FileEntry) -> Result<()> {
        if entry.id == ROOT_ID {
            return Err(PoolError::InvalidPath);
        }
        if self
            .children
            .get(&entry.id)
            .is_some_and(|children| !children.is_empty())
        {
            return Err(PoolError::NotEmpty);
        }
        Ok(())
    }

    pub fn rename(
        &mut self,
        old_path: &str,
        new_path: &str,
        replace: bool,
    ) -> Result<Option<FileEntry>> {
        self.rename_with_tier(old_path, new_path, replace, None)
            .map(|target| target.map(|(entry, _)| entry))
    }

    pub(crate) fn rename_with_tier(
        &mut self,
        old_path: &str,
        new_path: &str,
        replace: bool,
        tier: Option<FileTier>,
    ) -> Result<Option<(FileEntry, bool)>> {
        let old = self.stat_path(old_path)?;
        if old.id == ROOT_ID {
            return Err(PoolError::InvalidPath);
        }
        let parts = path_parts(new_path)?;
        let (parent_id, name) = self.parent_and_name(&parts)?;
        let mut ancestor = parent_id;
        while ancestor != ROOT_ID {
            if ancestor == old.id {
                return Err(PoolError::InvalidPath);
            }
            ancestor = self.nodes[&ancestor].parent_id;
        }
        let target = self
            .child(parent_id, name)
            .filter(|id| *id != old.id)
            .map(|id| self.nodes[&id].clone());
        if let Some(entry) = &target {
            if !replace {
                return Err(PoolError::AlreadyExists);
            }
            match (old.kind, entry.kind) {
                (NodeKind::Directory, NodeKind::File) => return Err(PoolError::NotADirectory),
                (NodeKind::File, NodeKind::Directory) => return Err(PoolError::IsADirectory),
                _ => self.require_removable(entry)?,
            }
        }
        if old.parent_id == parent_id
            && old.name == name
            && tier.is_none_or(|tier| tier == old.tier)
        {
            return Ok(None);
        }
        let mut renamed = old.clone();
        renamed.parent_id = parent_id;
        renamed.name = name.into();
        renamed.tier = tier.unwrap_or(old.tier);
        if renamed.tier == FileTier::HotRule && old.tier != FileTier::HotRule {
            renamed.last_write_ns = now_ns();
        }
        if target.is_some() {
            renamed.incompressible = false;
        }
        let has_extents = target
            .as_ref()
            .is_some_and(|entry| self.extents(entry.id).next().is_some());
        let needs_cleanup = self.commit(self.next_file_id, |tx| {
            let needs_cleanup = match &target {
                Some(entry) => remove(tx, entry.id, has_extents)?,
                None => false,
            };
            tx.execute(
                "UPDATE nodes SET parent_id = ?1, name = ?2 WHERE id = ?3",
                params![parent_id, name, old.id],
            )?;
            update(tx, &renamed)?;
            Ok(needs_cleanup)
        })?;
        if let Some(entry) = &target {
            self.remove_entry(entry);
        }
        self.remove_child(&old);
        self.add_child(&renamed);
        self.update_live(renamed);
        Ok(target.map(|entry| (entry, needs_cleanup)))
    }

    fn add_child(&mut self, entry: &FileEntry) {
        self.children
            .entry(entry.parent_id)
            .or_default()
            .insert(name_key(&entry.name), entry.id);
    }

    fn remove_child(&mut self, entry: &FileEntry) {
        if let Some(children) = self.children.get_mut(&entry.parent_id) {
            children.remove(&name_key(&entry.name));
        }
    }

    fn remove_entry(&mut self, entry: &FileEntry) {
        self.pack_entries.remove(&entry.id);
        self.lost_ranges.remove(&entry.id);
        self.remove_child(entry);
        self.nodes.remove(&entry.id);
        self.hot.remove(&entry.id);
        self.remove_extents(entry.id, 0);
        self.children.remove(&entry.id);
    }

    pub fn set_times_and_attrs(
        &mut self,
        id: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        let current = self.entry(id)?;
        let attrs = attrs.filter(|&value| value != current.attributes);
        let created = created.filter(|&value| value != current.created_ns);
        let modified = modified.filter(|&value| value != current.modified_ns);
        let accessed = accessed.filter(|&value| value != current.accessed_ns);
        let mut entry = current.clone();
        if attrs.is_none() && created.is_none() && modified.is_none() && accessed.is_none() {
            return Ok(entry);
        }
        entry.attributes = attrs.unwrap_or(entry.attributes);
        entry.created_ns = created.unwrap_or(entry.created_ns);
        entry.modified_ns = modified.unwrap_or(entry.modified_ns);
        entry.accessed_ns = accessed.unwrap_or(entry.accessed_ns);
        if self.defer_meta_commits {
            if let Some(&index) = self.deferred_creates.get(&id) {
                let DeferredMetaOp::Create(create) = &mut self.deferred_ops[index] else {
                    unreachable!("deferred create index points to an attribute update");
                };
                create.attributes = entry.attributes;
                create.created_ns = entry.created_ns;
                create.modified_ns = entry.modified_ns;
                create.accessed_ns = entry.accessed_ns;
            } else if let Some(&index) = self.deferred_attrs.get(&id) {
                let DeferredMetaOp::SetTimesAndAttrs {
                    attrs: pending_attrs,
                    created: pending_created,
                    modified: pending_modified,
                    accessed: pending_accessed,
                    ..
                } = &mut self.deferred_ops[index]
                else {
                    unreachable!("deferred attribute index points to a create");
                };
                *pending_attrs = attrs.or(*pending_attrs);
                *pending_created = created.or(*pending_created);
                *pending_modified = modified.or(*pending_modified);
                *pending_accessed = accessed.or(*pending_accessed);
            } else {
                self.deferred_attrs.insert(id, self.deferred_ops.len());
                self.deferred_ops.push(DeferredMetaOp::SetTimesAndAttrs {
                    id,
                    attrs,
                    created,
                    modified,
                    accessed,
                });
            }
        } else {
            self.commit(self.next_file_id, |tx| {
                update_times_and_attrs(tx, id, attrs, created, modified, accessed)
            })?;
        }
        self.update_live(entry.clone());
        if self.defer_meta_commits {
            self.schedule_deferred_flush()?;
        }
        Ok(entry)
    }

    pub(crate) fn dirty_keys(&self) -> Result<Vec<StripeKey>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, stripe_idx FROM dirty_stripes")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn update_live(&mut self, entry: FileEntry) {
        if entry.tier == FileTier::Normal {
            self.hot.remove(&entry.id);
        } else {
            self.hot.insert(entry.id);
        }
        self.nodes.insert(entry.id, entry);
    }

    #[cfg(test)]
    pub(crate) fn publish_batch(
        &mut self,
        entries: &[FileEntry],
        added: &[StripeKey],
        removed: &[StripeKey],
        extents: &[(StripeKey, StripeExtent)],
    ) -> Result<()> {
        self.publish_cache(entries, added, removed, extents, &[], &[], &[])
    }

    pub(crate) fn publish_cache(
        &mut self,
        entries: &[FileEntry],
        added: &[StripeKey],
        removed: &[StripeKey],
        extents: &[(StripeKey, StripeExtent)],
        groups: &[crate::parity::Group],
        unpacked: &[u64],
        persisted_tails: &[(u64, u64, u64)],
    ) -> Result<()> {
        let mut changed_ranges = BTreeMap::new();
        for key in added
            .iter()
            .copied()
            .chain(extents.iter().map(|(key, _)| *key))
        {
            let (id, idx) = key;
            if !self.lost_ranges(id).is_empty() {
                let start = idx * self.stripe_size;
                let ranges = changed_ranges
                    .entry(id)
                    .or_insert_with(|| self.lost_ranges(id).to_vec());
                subtract_range(ranges, start, start + self.stripe_size);
            }
        }
        for &(id, start, len) in persisted_tails {
            if !self.lost_ranges(id).is_empty() {
                let ranges = changed_ranges
                    .entry(id)
                    .or_insert_with(|| self.lost_ranges(id).to_vec());
                subtract_range(ranges, start, start + len);
            }
        }
        let replaced_files: BTreeSet<_> = extents
            .iter()
            .filter_map(|&(key, _)| self.extent(key).map(|_| key.0))
            .collect();
        self.commit_full(|tx| {
            for entry in entries {
                update(tx, entry)?;
            }
            for &id in unpacked {
                packs::invalidate_entry(tx, id)?;
            }
            let mut insert = tx.prepare("INSERT INTO dirty_stripes VALUES (?1, ?2)")?;
            for key in added {
                insert.execute(params![key.0, key.1])?;
            }
            let mut delete =
                tx.prepare("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx = ?2")?;
            for key in removed {
                delete.execute(params![key.0, key.1])?;
            }
            put_extents(tx, extents)?;
            let published_files: BTreeSet<_> = extents.iter().map(|(key, _)| key.0).collect();
            let mut clean = tx.prepare("DELETE FROM pending_cleanup WHERE file_id = ?1")?;
            for id in published_files {
                clean.execute([id])?;
            }
            for (&id, ranges) in &changed_ranges {
                put_lost_ranges(tx, id, ranges)?;
            }
            for group in groups {
                crate::parity::insert(tx, group)?;
            }
            for file in replaced_files {
                crate::parity::prune(tx, file)?;
            }
            tx.execute("DELETE FROM ssd_undo", [])?;
            Ok(())
        })?;
        for id in unpacked {
            self.pack_entries.remove(id);
        }
        for (id, ranges) in changed_ranges {
            self.update_lost_ranges(id, ranges);
        }
        self.update_extents(extents);
        Ok(())
    }

    pub(crate) fn lost_ranges(&self, file_id: u64) -> &[(u64, u64)] {
        self.lost_ranges.get(&file_id).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn all_lost_ranges(&self) -> Vec<(u64, u64, u64)> {
        self.lost_ranges
            .iter()
            .flat_map(|(&id, ranges)| ranges.iter().map(move |&(offset, len)| (id, offset, len)))
            .collect()
    }

    fn update_lost_ranges(&mut self, id: u64, ranges: Vec<(u64, u64)>) {
        if ranges.is_empty() {
            self.lost_ranges.remove(&id);
        } else {
            self.lost_ranges.insert(id, ranges);
        }
    }

    pub(crate) fn allocate_parity_group_id(&mut self) -> Result<u64> {
        let tx = self.conn.transaction()?;
        let id = crate::parity::allocate_group_id(&tx)?;
        tx.commit()?;
        Ok(id)
    }

    pub(crate) fn commit_parity_compaction(
        &mut self,
        disk: u32,
        offsets: &[(u64, u64)],
    ) -> Result<()> {
        self.commit_full(|tx| {
            crate::parity::commit_compaction(tx, disk, offsets)
        })
    }

    pub(crate) fn replace_parity_group(
        &mut self,
        old_group_id: u64,
        new_group: &crate::parity::Group,
    ) -> Result<()> {
        self.commit_full(|tx| {
            tx.execute(
                "DELETE FROM parity_groups WHERE group_id = ?1",
                [old_group_id],
            )?;
            crate::parity::insert(tx, new_group)
        })
    }

    pub(crate) fn publish_repair(
        &mut self,
        group: u64,
        key: StripeKey,
        old: StripeExtent,
        new: StripeExtent,
    ) -> Result<()> {
        let extents = [(key, new)];
        self.commit_full(|tx| {
            put_extents(tx, &extents)?;
            tx.execute(
                "UPDATE parity_group_stripes SET disk_offset = ?1, stored_len = ?2, codec = ?3
                 WHERE group_id = ?4 AND file_id = ?5 AND stripe_idx = ?6 AND disk_offset = ?7",
                params![new.disk_offset, new.stored_len, new.codec as u8, group, key.0, key.1, old.disk_offset],
            )?;
            tx.execute("DELETE FROM pending_cleanup WHERE file_id = ?1", [key.0])?;
            Ok(())
        })?;
        self.update_extents(&extents);
        Ok(())
    }

    fn update_extents(&mut self, extents: &[(StripeKey, StripeExtent)]) {
        for &(key, extent) in extents {
            if let Some(old) = self.extents.insert(key, extent) {
                self.subtract_extent_bytes(key.0, old);
            }
            if extent.stored_len != 0 {
                *self.live_bytes.entry((key.0, extent.disk_idx)).or_default() +=
                    extent.stored_len as u64;
            }
        }
    }

    fn remove_extents(&mut self, id: u64, first: u64) {
        let keys: Vec<_> = self
            .extents
            .range((id, first)..=(id, u64::MAX))
            .map(|(&key, _)| key)
            .collect();
        for key in keys {
            let old = self.extents.remove(&key).unwrap();
            self.subtract_extent_bytes(id, old);
        }
    }

    fn subtract_extent_bytes(&mut self, id: u64, extent: StripeExtent) {
        if extent.stored_len != 0 {
            let key = (id, extent.disk_idx);
            let bytes = self.live_bytes.get_mut(&key).unwrap();
            *bytes -= extent.stored_len as u64;
            if *bytes == 0 {
                self.live_bytes.remove(&key);
            }
        }
    }

    pub(crate) fn live_disk_bytes(&self, id: u64, disk: usize) -> u64 {
        self.live_bytes.get(&(id, disk)).copied().unwrap_or(0)
    }

    pub(crate) fn extent(&self, key: StripeKey) -> Option<StripeExtent> {
        self.extents.get(&key).copied()
    }

    pub(crate) fn extents(&self, id: u64) -> impl Iterator<Item = (StripeKey, StripeExtent)> + '_ {
        self.extents
            .range((id, 0)..=(id, u64::MAX))
            .map(|(&key, &extent)| (key, extent))
    }

    pub(crate) fn all_extents(&self) -> impl Iterator<Item = (StripeKey, StripeExtent)> + '_ {
        self.extents.iter().map(|(&key, &extent)| (key, extent))
    }

    pub(crate) fn shard_end(&self, id: u64, disk: usize) -> u64 {
        self.extents(id)
            .filter(|(_, extent)| extent.disk_idx == disk)
            .map(|(_, extent)| extent.disk_offset + extent.stored_len as u64)
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn shard_sizes(&self, id: u64, members: &[usize]) -> Vec<u64> {
        let mut sizes = vec![0; members.len()];
        for (_, extent) in self.extents(id) {
            let end = extent.disk_offset + extent.stored_len as u64;
            let index = members
                .binary_search(&extent.disk_idx)
                .expect("validated member ID");
            sizes[index] = sizes[index].max(end);
        }
        sizes
    }

    pub(crate) fn is_hot(&self, id: u64) -> bool {
        self.hot.contains(&id)
    }

    pub(crate) fn hot_entries(&self) -> impl Iterator<Item = &FileEntry> {
        self.hot.iter().map(|id| &self.nodes[id])
    }

    pub(crate) fn incompressible_count(&self) -> u64 {
        self.nodes
            .values()
            .filter(|entry| entry.incompressible)
            .count() as u64
    }

    pub(crate) fn demote(&mut self, ids: &[u64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.commit(self.next_file_id, |tx| {
            let mut stmt =
                tx.prepare("UPDATE nodes SET tier = 0, random_writes = 0 WHERE id = ?1")?;
            for id in ids {
                stmt.execute([id])?;
            }
            Ok(())
        })?;
        for id in ids {
            self.hot.remove(id);
            let entry = self.nodes.get_mut(id).unwrap();
            entry.tier = FileTier::Normal;
            entry.random_writes = 0;
        }
        Ok(())
    }

    pub(crate) fn mark_incompressible(&mut self, id: u64) -> Result<()> {
        self.conn
            .execute("UPDATE nodes SET incompressible = 1 WHERE id = ?1", [id])?;
        self.nodes
            .get_mut(&id)
            .ok_or(PoolError::NotFound)?
            .incompressible = true;
        Ok(())
    }

    pub(crate) fn begin_compaction(&mut self, id: u64, disk: usize) -> Result<()> {
        // Recovery must be able to discard the temporary shard if copying stops.
        self.with_full_sync(|meta| {
            meta.conn.execute(
                "INSERT INTO pending_compaction VALUES (?1, ?2, 0)",
                params![id, disk],
            )?;
            Ok(())
        })
    }

    pub(crate) fn prepare_compaction(
        &mut self,
        id: u64,
        disk: usize,
        extents: &[(StripeKey, StripeExtent)],
        parity_moves: &[(u64, u64, u64)],
    ) -> Result<()> {
        self.commit_full(|tx| {
            tx.execute(
                "UPDATE pending_compaction SET ready = 1 WHERE file_id = ?1 AND disk_idx = ?2",
                params![id, disk],
            )?;
            crate::parity::relocate(tx, id, disk, parity_moves)?;
            put_extents(tx, extents)
        })?;
        self.update_extents(extents);
        Ok(())
    }

    pub(crate) fn compactions(&self) -> Result<Vec<(u64, usize, bool)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, disk_idx, ready FROM pending_compaction")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn clear_compaction(&mut self, id: u64, disk: usize) -> Result<()> {
        self.conn.execute(
            "DELETE FROM pending_compaction WHERE file_id = ?1 AND disk_idx = ?2",
            params![id, disk],
        )?;
        Ok(())
    }

    pub(crate) fn save_undo(&mut self, undo: &[(u64, i64, Vec<u8>)]) -> Result<()> {
        if undo.is_empty() {
            return Ok(());
        }
        self.with_full_sync(|meta| {
            let tx = meta.conn.transaction()?;
            let mut stmt = tx.prepare("INSERT INTO ssd_undo VALUES (?1, ?2, ?3)")?;
            for (id, stripe, data) in undo {
                stmt.execute(params![id, stripe, data])?;
            }
            drop(stmt);
            tx.commit()?;
            Ok(())
        })
    }

    pub(crate) fn undo(&self) -> Result<Vec<(u64, i64, Vec<u8>)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, stripe_idx, data FROM ssd_undo")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn clear_undo(&self) -> Result<()> {
        self.conn.execute("DELETE FROM ssd_undo", [])?;
        Ok(())
    }

    pub(crate) fn cleanups(&self) -> Result<Vec<(u64, Option<u64>)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, full_bytes FROM pending_cleanup")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    #[cfg(test)]
    pub(crate) fn needs_file_cleanup(&self, id: u64) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pending_cleanup WHERE file_id = ?1)",
            [id],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn clear_cleanup(&self, id: u64) -> Result<()> {
        self.conn
            .execute("DELETE FROM pending_cleanup WHERE file_id = ?1", [id])?;
        Ok(())
    }

    pub(crate) fn clear_cleanups(&mut self, ids: &[u64]) -> Result<()> {
        let tx = self.conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached("DELETE FROM pending_cleanup WHERE file_id = ?1")?;
            for id in ids {
                stmt.execute([id])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn prepare_usb_append(&self, id: u64) -> Result<bool> {
        let inserted = self
            .conn
            .execute("INSERT OR IGNORE INTO pending_cleanup VALUES (?1, 0)", [id])?;
        Ok(inserted != 0)
    }

    pub(crate) fn publish_shrink(
        &mut self,
        entry: FileEntry,
        shrink: Option<(u64, u64)>,
    ) -> Result<()> {
        let mut ranges = self.lost_ranges(entry.id).to_vec();
        subtract_range(&mut ranges, entry.size, u64::MAX);
        let changed = ranges != self.lost_ranges(entry.id);
        self.commit_full(|tx| {
            if changed {
                put_lost_ranges(tx, entry.id, &ranges)?;
            }
            packs::invalidate_entry(tx, entry.id)?;
            update(tx, &entry)?;
            if let Some((full_stripes, full_bytes)) = shrink {
                tx.execute(
                    "DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2",
                    params![entry.id, full_stripes],
                )?;
                tx.execute(
                    "DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2",
                    params![entry.id, full_stripes],
                )?;
                crate::parity::prune(tx, entry.id)?;
                tx.execute(
                    "INSERT OR REPLACE INTO pending_cleanup VALUES (?1, ?2)",
                    params![entry.id, full_bytes],
                )?;
            } else {
                tx.execute("DELETE FROM pending_cleanup WHERE file_id = ?1", [entry.id])?;
            }
            tx.execute("DELETE FROM ssd_undo WHERE file_id = ?1", [entry.id])?;
            Ok(())
        })?;
        self.pack_entries.remove(&entry.id);
        self.update_lost_ranges(entry.id, ranges);
        if let Some((full, _)) = shrink {
            self.remove_extents(entry.id, full);
        }
        self.update_live(entry);
        Ok(())
    }

    fn commit_full(&mut self, action: impl FnOnce(&Transaction<'_>) -> Result<()>) -> Result<()> {
        self.with_full_sync(|meta| meta.commit(meta.next_file_id, action))
    }

    fn commit<T>(
        &mut self,
        next: u64,
        action: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let next = next.max(self.next_file_id);
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| PoolError::InvalidPoolState("metadata generation exhausted".into()))?;
        let tx = self.conn.transaction()?;
        // The caller may refer to a deferred node. Publish the queue and
        // the dependent mutation in the same transaction.
        apply_deferred_ops(&tx, &self.deferred_ops)?;
        let value = action(&tx)?;
        tx.execute(
            "UPDATE meta_state SET next_file_id = ?1, generation = ?2 WHERE id = 1",
            params![next, generation],
        )?;
        tx.commit()?;
        self.next_file_id = next;
        self.generation = generation;
        self.deferred_ops.clear();
        self.deferred_since = None;
        self.deferred_creates.clear();
        self.deferred_attrs.clear();
        Ok(value)
    }

    pub(crate) fn set_defer_meta_commits(&mut self, enabled: bool) -> Result<()> {
        if !enabled {
            self.flush_deferred()?;
        }
        self.defer_meta_commits = enabled;
        Ok(())
    }

    fn schedule_deferred_flush(&mut self) -> Result<()> {
        self.deferred_since.get_or_insert_with(Instant::now);
        if self.deferred_ops.len() >= META_BATCH_MAX_OPS {
            self.flush_deferred()?;
        }
        Ok(())
    }

    pub(crate) fn flush_deferred(&mut self) -> Result<bool> {
        if !self.has_deferred() {
            return Ok(false);
        }
        self.commit(self.next_file_id, |_| Ok(()))?;
        Ok(true)
    }

    pub(crate) fn deferred_since(&self) -> Option<Instant> {
        self.deferred_since
    }

    pub(crate) fn has_deferred(&self) -> bool {
        !self.deferred_ops.is_empty()
    }

    pub(crate) fn checkpoint_passive(&mut self) -> Result<bool> {
        self.flush_deferred()?;
        let (busy, frames, checkpointed) =
            self.conn
                .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
                })?;
        Ok(busy == 0 && frames == checkpointed)
    }

    pub fn sync(&mut self) -> Result<()> {
        self.flush_deferred()?;
        let busy: i64 = self
            .conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if busy != 0 {
            return Err(PoolError::InvalidPoolState(
                "metadata WAL checkpoint was busy".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(windows)]
fn encode_path(path: &Path) -> Vec<u8> {
    use std::os::windows::ffi::OsStrExt as _;
    path.as_os_str()
        .encode_wide()
        .flat_map(u16::to_le_bytes)
        .collect()
}

#[cfg(windows)]
fn read_path(bytes: Vec<u8>) -> rusqlite::Result<PathBuf> {
    use std::os::windows::ffi::OsStringExt as _;
    let (units, remainder) = bytes.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let wide: Vec<_> = units.iter().copied().map(u16::from_le_bytes).collect();
    Ok(std::ffi::OsString::from_wide(&wide).into())
}

#[cfg(unix)]
fn encode_path(path: &Path) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt as _;
    path.as_os_str().as_bytes().to_vec()
}

#[cfg(unix)]
fn read_path(bytes: Vec<u8>) -> rusqlite::Result<PathBuf> {
    use std::os::unix::ffi::OsStringExt as _;
    Ok(std::ffi::OsString::from_vec(bytes).into())
}

fn read_members(conn: &Connection) -> Result<Vec<MemberRecord>> {
    let mut stmt =
        conn.prepare("SELECT member_id, state, added_at_unix_ms FROM members ORDER BY member_id")?;
    let rows = stmt.query_map([], |row| {
        Ok(MemberRecord {
            member_id: row.get(0)?,
            state: if row.get::<_, u8>(1)? == 0 {
                MemberState::Active
            } else {
                MemberState::Removing
            },
            added_at_unix_ms: row.get(2)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn check_pool_id(conn: &Connection, pool_id: &str) -> Result<()> {
    let stored: String =
        conn.query_row("SELECT pool_id FROM meta_state WHERE id = 1", [], |row| {
            row.get(0)
        })?;
    if stored != pool_id {
        return Err(PoolError::MemberMismatch(
            "metadata belongs to another pool".into(),
        ));
    }
    Ok(())
}

fn configure(conn: &Connection) -> Result<()> {
    let journal: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal.eq_ignore_ascii_case("wal") {
        return Err(PoolError::InvalidPoolState(
            "SQLite WAL mode unavailable".into(),
        ));
    }
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", true)?;
    Ok(())
}

fn invalid_tree() -> PoolError {
    PoolError::InvalidPoolState("invalid metadata tree or state".into())
}

pub(crate) fn put_extents(tx: &Transaction<'_>, extents: &[(StripeKey, StripeExtent)]) -> Result<()> {
    let mut stmt =
        tx.prepare("INSERT OR REPLACE INTO stripe_map VALUES (?1, ?2, ?3, ?4, ?5, ?6)")?;
    for &((id, stripe), extent) in extents {
        stmt.execute(params![
            id,
            stripe,
            extent.disk_idx,
            extent.disk_offset,
            extent.stored_len,
            extent.codec as u8
        ])?;
    }
    Ok(())
}

pub(crate) fn insert(tx: &Transaction<'_>, entry: &FileEntry) -> Result<()> {
    tx.execute(
        "INSERT INTO nodes VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            entry.id,
            entry.parent_id,
            entry.name,
            i64::from(entry.kind == NodeKind::Directory),
            entry.size,
            entry.created_ns,
            entry.modified_ns,
            entry.accessed_ns,
            entry.attributes,
            entry.tier as u8,
            entry.last_write_ns,
            entry.random_writes,
            entry.incompressible,
        ],
    )?;
    Ok(())
}

fn apply_deferred_ops(tx: &Transaction<'_>, ops: &[DeferredMetaOp]) -> Result<()> {
    for op in ops {
        match op {
            DeferredMetaOp::Create(entry) => insert(tx, entry)?,
            DeferredMetaOp::SetTimesAndAttrs {
                id,
                attrs,
                created,
                modified,
                accessed,
            } => {
                update_times_and_attrs(tx, *id, *attrs, *created, *modified, *accessed)?;
            }
        }
    }
    Ok(())
}

fn update_times_and_attrs(
    tx: &Transaction<'_>,
    id: u64,
    attrs: Option<u32>,
    created: Option<i64>,
    modified: Option<i64>,
    accessed: Option<i64>,
) -> Result<()> {
    tx.prepare_cached(
        "UPDATE nodes SET attributes = COALESCE(?2, attributes),
         created_ns = COALESCE(?3, created_ns), modified_ns = COALESCE(?4, modified_ns),
         accessed_ns = COALESCE(?5, accessed_ns) WHERE id = ?1",
    )?
    .execute(params![id, attrs, created, modified, accessed])?;
    Ok(())
}

fn update(tx: &Transaction<'_>, entry: &FileEntry) -> Result<()> {
    tx.execute("UPDATE nodes SET size = ?1, created_ns = ?2, modified_ns = ?3, accessed_ns = ?4, attributes = ?5,
        tier = ?7, last_write_ns = ?8, random_writes = ?9, incompressible = ?10 WHERE id = ?6",
        params![entry.size, entry.created_ns, entry.modified_ns, entry.accessed_ns, entry.attributes,
            entry.id, entry.tier as u8, entry.last_write_ns, entry.random_writes, entry.incompressible])?;
    Ok(())
}

fn remove(tx: &Transaction<'_>, id: u64, has_extents: bool) -> Result<bool> {
    let packed = packs::invalidate_entry(tx, id)?.is_some();
    let needs_cleanup = !packed || has_extents;
    if needs_cleanup {
        tx.execute(
            "INSERT OR REPLACE INTO pending_cleanup SELECT id, NULL FROM nodes WHERE id = ?1 AND kind = 0",
            [id],
        )?;
    }
    tx.execute("DELETE FROM nodes WHERE id = ?1", [id])?;
    Ok(needs_cleanup)
}

fn subtract_range(ranges: &mut Vec<(u64, u64)>, start: u64, end: u64) {
    let mut right = None;
    ranges.retain_mut(|(offset, len)| {
        let stop = *offset + *len;
        if stop <= start || *offset >= end {
            return true;
        }
        if stop > end {
            right = Some((end, stop - end));
        }
        if *offset < start {
            *len = start - *offset;
            return true;
        }
        false
    });
    if let Some(range) = right {
        let index = ranges.partition_point(|&(offset, _)| offset < range.0);
        ranges.insert(index, range);
    }
}

fn put_lost_ranges(tx: &Transaction<'_>, id: u64, ranges: &[(u64, u64)]) -> Result<()> {
    tx.execute("DELETE FROM lost_ranges WHERE file_id = ?1", [id])?;
    let mut insert = tx.prepare("INSERT INTO lost_ranges VALUES (?1, ?2, ?3)")?;
    for &(offset, len) in ranges {
        insert.execute(params![id, offset, len])?;
    }
    Ok(())
}

pub(crate) fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(crate) fn require_file(entry: &FileEntry) -> Result<()> {
    match entry.kind {
        NodeKind::File => Ok(()),
        NodeKind::Directory => Err(PoolError::IsADirectory),
    }
}

fn require_directory(entry: &FileEntry) -> Result<()> {
    match entry.kind {
        NodeKind::Directory => Ok(()),
        NodeKind::File => Err(PoolError::NotADirectory),
    }
}

pub(crate) fn path_parts(path: &str) -> Result<Vec<&str>> {
    let parts: Vec<_> = path
        .split(['/', '\\'])
        .filter(|part| !part.is_empty())
        .collect();
    if !parts.iter().all(|name| valid_name(name)) {
        return Err(PoolError::InvalidPath);
    }
    Ok(parts)
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && !name.ends_with(['.', ' '])
        && !name.chars().any(|ch| {
            ch < ' ' || matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')
        })
}

pub(crate) fn name_key(name: &str) -> String {
    name.chars()
        .map(|ch| {
            let mut upper = ch.to_uppercase();
            let first = upper.next().unwrap_or(ch);
            if upper.next().is_none() {
                first
            } else {
                ch
            }
        })
        .collect()
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod inspect_meta_dir_tests {
    use super::*;
    use crate::{PoolEngine, PoolInitOptions};

    fn make_pool(temp: &Path, members: usize) -> PoolManifest {
        let roots: Vec<_> = (0..members)
            .map(|index| temp.join(format!("member-{index}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                pool_name: "Inspected pool".into(),
                meta_dir: Some(temp.join("metadata")),
                payload_mask: false,
                ..PoolInitOptions::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn wal_sync_restores_normal_even_with_a_reader_or_an_action_error() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 2);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let synchronous = |meta: &MetaStore| {
            meta.conn
                .pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
                .unwrap()
        };
        assert_eq!(synchronous(&meta), 1);
        let reader = Connection::open(manifest.meta_dir.join(DB_NAME)).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let before: i64 = reader
            .query_row("SELECT generation FROM meta_state", [], |row| row.get(0))
            .unwrap();
        meta.create("file", NodeKind::File, 0).unwrap();
        let created = meta.generation();
        meta.flush_wal().unwrap();
        assert!(meta.generation() > created);
        assert_eq!(synchronous(&meta), 1);
        let pinned: i64 = reader
            .query_row("SELECT generation FROM meta_state", [], |row| row.get(0))
            .unwrap();
        assert_eq!(pinned, before);

        let result = meta.with_full_sync(|meta| {
            assert_eq!(synchronous(meta), 2);
            Err::<(), _>(PoolError::NotFound)
        });
        assert!(matches!(result, Err(PoolError::NotFound)));
        assert_eq!(synchronous(&meta), 1);

        meta.durable_maintenance().unwrap();
        meta.flush_wal().unwrap();
        assert_eq!(synchronous(&meta), 2);
    }

    #[test]
    fn inspect_meta_dir_reads_identity_and_members_without_changing_existing_db() {
        // Existing metadata is inspected for recovery/re-registration. Inspection must not
        // migrate or otherwise rewrite the metadata database.
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 3);
        let db_path = manifest.meta_dir.join(DB_NAME);
        let before = fs::read(&db_path).unwrap();

        let inspected = inspect_meta_dir(&manifest.meta_dir).unwrap();

        assert_eq!(inspected.pool_id, manifest.pool_id);
        assert_eq!(inspected.pool_name, "Inspected pool");
        assert_eq!(inspected.expected_member_ids, vec![0, 1, 2]);
        assert_eq!(fs::read(db_path).unwrap(), before);
    }

    #[test]
    fn inspect_meta_dir_keeps_members_when_manifest_settings_cannot_be_parsed() {
        // A damaged settings JSON should only remove the display name; pool identity and member
        // IDs still come from their independent metadata columns.
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 2);
        let db_path = manifest.meta_dir.join(DB_NAME);
        let conn = Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE meta_state SET settings = ?1 WHERE id = 1",
            ["not a manifest"],
        )
        .unwrap();
        drop(conn);

        let inspected = inspect_meta_dir(&manifest.meta_dir).unwrap();

        assert_eq!(inspected.pool_id, manifest.pool_id);
        assert_eq!(inspected.pool_name, "");
        assert_eq!(inspected.expected_member_ids, vec![0, 1]);
    }
}
