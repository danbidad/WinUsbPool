use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::path::Path;

use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use uuid::Uuid;

use super::codec::{Body, Operation, Record};
use super::replay::{read_record, CommitPlan, Index, Scan, View};
use super::{invalid, LOG_NAME};
use crate::io::{rename_durable, sync_parent};
use crate::{PayloadMask, PoolError, PoolManifest, Result};

pub(super) const DB_NAME: &str = "commit-v5.db";

const SCHEMA: &str = "
CREATE TABLE v5_head (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  pool_id BLOB NOT NULL CHECK(length(pool_id)=16),
  seq INTEGER NOT NULL CHECK(seq>=0),
  hash BLOB NOT NULL CHECK(length(hash)=32),
  log_end INTEGER NOT NULL CHECK(log_end>=0)
);
CREATE TABLE v5_applied (
  seq INTEGER PRIMARY KEY, tx_id BLOB NOT NULL UNIQUE CHECK(length(tx_id)=16),
  hash BLOB NOT NULL UNIQUE CHECK(length(hash)=32)
);
CREATE TABLE nodes (
  id INTEGER PRIMARY KEY, parent INTEGER NOT NULL, name TEXT NOT NULL, size INTEGER NOT NULL,
  kind INTEGER NOT NULL, attributes INTEGER NOT NULL, created INTEGER NOT NULL,
  modified INTEGER NOT NULL, accessed INTEGER NOT NULL
);
CREATE TABLE parity_groups (
  id INTEGER PRIMARY KEY, member INTEGER NOT NULL, offset INTEGER NOT NULL,
  codec INTEGER NOT NULL, stored_len INTEGER NOT NULL, frame_hash BLOB NOT NULL
);
CREATE TABLE blocks (
  block_id INTEGER PRIMARY KEY,
  group_id INTEGER NOT NULL REFERENCES parity_groups(id) ON DELETE CASCADE,
  slot_idx INTEGER NOT NULL, write_gen INTEGER NOT NULL, member INTEGER NOT NULL,
  pack_id INTEGER NOT NULL, codec INTEGER NOT NULL, valid_len INTEGER NOT NULL,
  stored_len INTEGER NOT NULL, payload_offset INTEGER NOT NULL,
  frame_hash BLOB NOT NULL, plain_hash BLOB NOT NULL,
  UNIQUE(group_id, slot_idx)
);
CREATE TABLE file_extents (
  file_id INTEGER NOT NULL, file_offset INTEGER NOT NULL, len INTEGER NOT NULL,
  block_id INTEGER REFERENCES blocks(block_id), offset_in_block INTEGER NOT NULL,
  PRIMARY KEY(file_id, file_offset)
);
CREATE INDEX idx_file_extents_block ON file_extents(block_id);
PRAGMA user_version=2;";

pub(super) fn lock(meta_dir: &Path) -> Result<File> {
    let path = meta_dir.join("commit-v5.lock");
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(0);
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    file.try_lock()?;
    Ok(file)
}

pub(super) fn writable(path: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;",
    )?;
    Ok(conn)
}

pub(super) fn checkpoint_truncate(conn: &Connection) {
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
}

fn put_node(tx: &Transaction<'_>, node: &crate::FileEntry) -> Result<()> {
    tx.prepare_cached("INSERT OR REPLACE INTO nodes VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)")?
        .execute(params![
            node.id,
            node.parent_id,
            node.name,
            node.size,
            node.kind as u8,
            node.attributes,
            node.created_ns,
            node.modified_ns,
            node.accessed_ns
        ])?;
    Ok(())
}

fn publish_head(tx: &Transaction<'_>, pool: Uuid, entry: Index) -> Result<()> {
    tx.execute(
        "INSERT INTO v5_applied VALUES (?1,?2,?3)",
        params![
            entry.seq,
            entry.tx_id.as_bytes().as_slice(),
            entry.hash.as_slice()
        ],
    )?;
    tx.execute(
        "INSERT OR REPLACE INTO v5_head VALUES (1,?1,?2,?3,?4)",
        params![
            pool.as_bytes().as_slice(),
            entry.seq,
            entry.hash.as_slice(),
            entry.end
        ],
    )?;
    Ok(())
}

pub(super) fn initialize(
    conn: &mut Connection,
    pool: Uuid,
    genesis: Index,
    view: &View,
) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(SCHEMA)?;
    put_node(&tx, view.node(1)?)?;
    publish_head(&tx, pool, genesis)?;
    tx.commit()?;
    Ok(())
}

pub(super) fn publish_plan(
    conn: &mut Connection,
    record: &Record,
    entry: Index,
    prior: &View,
    plan: &CommitPlan,
) -> Result<()> {
    let tx = conn.transaction()?;
    apply_plan_tx(&tx, record, entry, prior, plan)?;
    tx.commit()?;
    Ok(())
}

fn apply_plan_tx(
    tx: &Transaction<'_>,
    record: &Record,
    entry: Index,
    prior: &View,
    plan: &CommitPlan,
) -> Result<()> {
    let Body::Commit(ops) = &record.body else {
        return Err(invalid("unexpected GENESIS"));
    };
    let mut delete_node = tx.prepare_cached("DELETE FROM nodes WHERE id=?1")?;
    let mut delete_file_extents = tx.prepare_cached("DELETE FROM file_extents WHERE file_id=?1")?;
    let mut insert_group =
        tx.prepare_cached("INSERT INTO parity_groups VALUES (?1,?2,?3,?4,?5,?6)")?;
    let mut insert_block =
        tx.prepare_cached("INSERT INTO blocks VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)")?;
    let mut changed_ranges = BTreeMap::<u64, Vec<(u64, u64)>>::new();
    for op in ops {
        match op {
            Operation::Delete(id) => {
                delete_file_extents.execute([id])?;
                delete_node.execute([id])?;
            }
            Operation::Node(node) => {
                if prior
                    .nodes
                    .get(&node.id)
                    .is_some_and(|old| node.size < old.size)
                {
                    changed_ranges
                        .entry(node.id)
                        .or_default()
                        .push((node.size, super::codec::MAX_SQL));
                }
                put_node(tx, node)?;
            }
            Operation::Group(group) => {
                insert_group.execute(params![
                    group.group_id,
                    group.parity_member,
                    group.parity_offset,
                    group.parity_codec as u8,
                    group.parity_stored_len,
                    group.parity_frame_hash.as_slice()
                ])?;
                for (slot, block) in group.blocks.iter().enumerate() {
                    insert_block.execute(params![
                        block.block_id,
                        group.group_id,
                        slot,
                        block.write_gen,
                        block.member_id,
                        block.pack_id,
                        block.codec as u8,
                        block.valid_len,
                        block.stored_len,
                        block.payload_offset,
                        block.frame_hash.as_slice(),
                        block.plain_hash.as_slice(),
                    ])?;
                }
            }
            Operation::SetExtents {
                file_id,
                range_start,
                range_end,
                ..
            } => {
                changed_ranges
                    .entry(*file_id)
                    .or_default()
                    .push((*range_start, *range_end));
            }
        }
    }
    let mut insert_mapping =
        tx.prepare_cached("INSERT INTO file_extents VALUES (?1,?2,?3,?4,?5)")?;
    let mut delete_mapping =
        tx.prepare_cached("DELETE FROM file_extents WHERE file_id=?1 AND file_offset=?2")?;
    for (file, mut ranges) in changed_ranges {
        let old_map = prior.maps.get(&file);
        let new_map = plan.new_maps.get(&file);
        let mut offsets = BTreeSet::new();
        // Coalesce overlaps so a truncation and a replacement never scan the same extents twice.
        ranges.sort_unstable();
        let mut ranges = ranges.into_iter().peekable();
        while let Some((start, mut end)) = ranges.next() {
            while ranges.peek().is_some_and(|&(next, _)| next <= end) {
                end = end.max(ranges.next().unwrap().1);
            }
            for map in old_map.into_iter().chain(new_map) {
                // A mapping can be split on either side of the modified range.
                if let Some((&offset, _)) = map
                    .range(..start)
                    .next_back()
                    .filter(|(_, m)| m.end > start)
                {
                    offsets.insert(offset);
                }
                offsets.extend(map.range(start..=end).map(|(&offset, _)| offset));
            }
        }
        for start in offsets {
            let old = old_map.and_then(|map| map.get(&start));
            let new = new_map.and_then(|map| map.get(&start));
            if old == new {
                continue;
            }
            if old.is_some() {
                delete_mapping.execute(params![file, start])?;
            }
            if let Some(extent) = new {
                insert_mapping.execute(params![
                    file,
                    start,
                    extent.end - start,
                    (extent.block_id != 0).then_some(extent.block_id),
                    extent.offset_in_block
                ])?;
            }
        }
    }
    let mut delete_group = tx.prepare_cached("DELETE FROM parity_groups WHERE id=?1")?;
    for &id in &plan.removed_groups {
        delete_group.execute([id])?;
    }
    publish_head(tx, record.header.pool_id, entry)?;
    Ok(())
}

pub(super) fn validate_existing(path: &Path, pool: Uuid, chain: &[Index]) -> Result<Option<usize>> {
    let info = match fs::symlink_metadata(path) {
        Ok(info) => info,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !info.is_file() {
        return Err(PoolError::StaleOrForked);
    }
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))? != 2 {
        return Err(PoolError::UnsupportedFormat("v5 index schema (requires schema 2)".into()));
    }
    let head = conn
        .query_row(
            "SELECT pool_id, seq, hash, log_end FROM v5_head WHERE singleton=1",
            [],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, usize>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, u64>(3)?,
                ))
            },
        )
        .map_err(|_| PoolError::StaleOrForked)?;
    let (id, seq, hash, end) = head;
    if id != pool.as_bytes()
        || chain
            .get(seq)
            .is_none_or(|entry| entry.hash != hash.as_slice() || entry.end != end)
    {
        return Err(PoolError::StaleOrForked);
    }
    let mut stmt = conn.prepare("SELECT seq,tx_id,hash FROM v5_applied ORDER BY seq")?;
    let mut rows = stmt.query([])?;
    for entry in &chain[..=seq] {
        let row = rows.next()?.ok_or(PoolError::StaleOrForked)?;
        if row.get::<_, u64>(0)? != entry.seq
            || row.get::<_, Vec<u8>>(1)? != entry.tx_id.as_bytes()
            || row.get::<_, Vec<u8>>(2)? != entry.hash
        {
            return Err(PoolError::StaleOrForked);
        }
    }
    if rows.next()?.is_some() {
        return Err(PoolError::StaleOrForked);
    }
    Ok(Some(seq))
}

pub(super) fn replay_to_db(
    target: &Path,
    manifest: &PoolManifest,
    scan: &Scan,
    mask: Option<PayloadMask>,
) -> Result<Connection> {
    let pool = Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid manifest UUID"))?;
    let prior = validate_existing(target, pool, scan.records())?;
    if prior.is_some_and(|seq| seq as u64 == scan.head().seq) {
        return writable(target);
    }
    let temp = target.with_extension(format!("{}.tmp", Uuid::new_v4()));
    let path = if prior.is_some() { target } else { &temp };
    let result = (|| {
        if prior.is_none() {
            OpenOptions::new().write(true).create_new(true).open(path)?;
        }
        let mut conn = writable(path)?;
        let mut view = View::root(manifest)?;
        if prior.is_none() {
            initialize(&mut conn, pool, scan.records()[0], &view)?;
        }
        let mut source = File::open(&scan.replicas[scan.selected].path)?;
        let member_count = manifest.member_ids.as_ref().unwrap().len();
        let stripe_size = manifest.stripe_size as u64;
        let raid_mode = manifest.raid_mode;
        // Batch replay writes into one transaction per 512 records instead of
        // per-record fsyncs.
        let records = &scan.records()[1..];
        for chunk in records.chunks(512) {
            let needs_db = chunk
                .iter()
                .any(|entry| prior.is_none_or(|seq| entry.seq > seq as u64));
            if needs_db {
                let tx = conn.transaction()?;
                for &entry in chunk {
                    let record = read_record(&mut source, entry, mask)?;
                    let plan = view.plan(&record, stripe_size, member_count, raid_mode)?;
                    if prior.is_none_or(|seq| entry.seq > seq as u64) {
                        apply_plan_tx(&tx, &record, entry, &view, &plan)?;
                    }
                    view.apply_plan(plan);
                }
                tx.commit()?;
            } else {
                for &entry in chunk {
                    let record = read_record(&mut source, entry, mask)?;
                    let plan = view.plan(&record, stripe_size, member_count, raid_mode)?;
                    view.apply_plan(plan);
                }
            }
        }
        if prior.is_some() {
            return Ok(conn);
        }
        checkpoint_truncate(&conn);
        drop(conn);
        // Clean up WAL sidecar files if left next to temp before atomic rename.
        let _ = fs::remove_file(format!("{}-wal", path.display()));
        let _ = fs::remove_file(format!("{}-shm", path.display()));
        OpenOptions::new().write(true).open(path)?.sync_all()?;
        if target.try_exists()? {
            return Err(PoolError::StaleOrForked);
        }
        rename_durable(path, target, false)?;
        sync_parent(target)?;
        writable(target)
    })();
    if result.is_err() && prior.is_none() {
        let _ = fs::remove_file(&temp);
    }
    result
}

pub(super) fn commit_seq(conn: &Connection, tx: Uuid) -> Result<Option<u64>> {
    Ok(conn
        .query_row(
            "SELECT seq FROM v5_applied WHERE tx_id=?1",
            [tx.as_bytes().as_slice()],
            |row| row.get(0),
        )
        .optional()?)
}

pub(super) fn guard_owner(meta_dir: &Path) -> Result<()> {
    for name in [
        "meta.db",
        "meta.db-wal",
        "meta.db-shm",
        "meta.db-journal",
        "meta.db.tmp",
        LOG_NAME,
    ] {
        if meta_dir.join(name).try_exists()? {
            return Err(PoolError::StaleOrForked);
        }
    }
    Ok(())
}
