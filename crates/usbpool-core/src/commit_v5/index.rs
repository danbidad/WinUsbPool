use std::fs::{self, File, OpenOptions};
use std::path::Path;

use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use uuid::Uuid;

use super::codec::{Body, Operation, Record};
use super::replay::{read_record, Index, Scan, View};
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
CREATE TABLE stripe_map (
  file_id INTEGER NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL, group_id INTEGER,
  PRIMARY KEY(file_id, start)
);
CREATE TABLE parity_groups (
  id INTEGER PRIMARY KEY, file_id INTEGER NOT NULL, member INTEGER NOT NULL, offset INTEGER NOT NULL,
  frame_hash BLOB NOT NULL
);
CREATE TABLE parity_group_stripes (
  group_id INTEGER NOT NULL REFERENCES parity_groups(id) ON DELETE CASCADE,
  idx INTEGER NOT NULL, write_gen INTEGER NOT NULL, member INTEGER NOT NULL, codec INTEGER NOT NULL,
  stored_len INTEGER NOT NULL, payload_offset INTEGER NOT NULL, frame_hash BLOB NOT NULL, plain_hash BLOB NOT NULL,
  PRIMARY KEY(group_id, idx)
);";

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
    conn.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;")?;
    Ok(conn)
}

fn put_node(tx: &Transaction<'_>, node: &crate::FileEntry) -> Result<()> {
    tx.execute(
        "INSERT OR REPLACE INTO nodes VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![
            node.id,
            node.parent_id,
            node.name,
            node.size,
            node.kind as u8,
            node.attributes,
            node.created_ns,
            node.modified_ns,
            node.accessed_ns
        ],
    )?;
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

pub(super) fn publish(
    conn: &mut Connection,
    record: &Record,
    entry: Index,
    prior: &View,
    next: &View,
) -> Result<()> {
    let Body::Commit(ops) = &record.body else {
        return Err(invalid("unexpected GENESIS"));
    };
    let tx = conn.transaction()?;
    let mut insert_mapping = tx.prepare("INSERT INTO stripe_map VALUES (?1,?2,?3,?4)")?;
    for op in ops {
        match op {
            Operation::Delete(id) => {
                tx.execute("DELETE FROM nodes WHERE id=?1", [id])?;
                tx.execute("DELETE FROM stripe_map WHERE file_id=?1", [id])?;
            }
            Operation::Node(node) => {
                let id = node.id;
                let prior = prior.maps.get(&id);
                let next = next.maps.get(&id);
                put_node(&tx, node)?;
                if prior != next {
                    if let Some(prior) = prior {
                        let mut delete = tx.prepare_cached(
                            "DELETE FROM stripe_map WHERE file_id=?1 AND start=?2",
                        )?;
                        for (&start, old) in prior {
                            if next.and_then(|map| map.get(&start)) != Some(old) {
                                delete.execute(params![id, start])?;
                            }
                        }
                    }
                    if let Some(next) = next {
                        for (&start, mapping) in next {
                            if prior.and_then(|map| map.get(&start)) != Some(mapping) {
                                insert_mapping.execute(params![
                                    id,
                                    start,
                                    mapping.end,
                                    mapping.group
                                ])?;
                            }
                        }
                    }
                }
            }
            Operation::Group(group) => {
                tx.execute(
                    "INSERT INTO parity_groups VALUES (?1,?2,?3,?4,?5)",
                    params![
                        group.group_id,
                        group.file_id,
                        group.parity_member,
                        group.parity_offset,
                        group.parity_frame_hash.as_slice()
                    ],
                )?;
                let mut stmt = tx.prepare_cached(
                    "INSERT INTO parity_group_stripes VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                )?;
                for entry in &group.stripes {
                    stmt.execute(params![
                        group.group_id,
                        entry.stripe_idx,
                        entry.write_gen,
                        entry.member_id,
                        entry.codec as u8,
                        entry.stored_len,
                        entry.payload_offset,
                        entry.frame_hash.as_slice(),
                        entry.plain_hash.as_slice(),
                    ])?;
                }
            }
            Operation::Zero { .. } => {}
        }
    }
    for &id in prior
        .groups
        .keys()
        .filter(|id| !next.groups.contains_key(id))
    {
        tx.execute("DELETE FROM parity_groups WHERE id=?1", [id])?;
    }
    drop(insert_mapping);
    publish_head(&tx, record.header.pool_id, entry)?;
    tx.commit()?;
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
        for &entry in scan.records().iter().skip(1) {
            let record = read_record(&mut source, entry, mask)?;
            let next = view.apply(
                &record,
                manifest.stripe_size as u64,
                manifest.member_ids.as_ref().unwrap().len(),
            )?;
            if prior.is_none_or(|seq| entry.seq > seq as u64) {
                publish(&mut conn, &record, entry, &view, &next)?;
            }
            view = next;
        }
        if prior.is_some() {
            return Ok(conn);
        }
        drop(conn);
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
