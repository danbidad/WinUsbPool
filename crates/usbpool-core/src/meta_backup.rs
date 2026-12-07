use std::fs;
use std::io::{BufRead, BufReader, Cursor, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{ffi, Connection, OpenFlags};
use serde::{Deserialize, Serialize};

use crate::io::write_atomic;
use crate::mask::{PayloadMask, DOMAIN_META_BACKUP};
use crate::meta::{remove_if_present, DB_NAME};
use crate::pool::disk_space;
use crate::{PoolError, Result};

const DOMAIN_META_DELTA: u32 = 6;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) enum MetaDeltaOp {
    Create,
    Rename,
    Delete,
    SetAttrs,
    SetSize,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct MetaDeltaRecord {
    pub generation: u64,
    pub op: MetaDeltaOp,
    pub file_id: u64,
    pub parent_id: u64,
    pub name: String,
    pub kind: u8,
    pub attributes: u32,
    pub size: u64,
    pub previous_size: u64,
    pub created_ns: i64,
    pub modified_ns: i64,
    pub accessed_ns: i64,
    pub next_write_gen: u64,
}

/// Copy a consistent WAL snapshot through a separate read-only connection.
/// Return the generation actually published to at least one member.
pub fn backup_meta_online_to_members(
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<Option<u64>> {
    let conn = open_metadata_reader(meta_dir)?;
    let (generation, compressed) = snapshot(meta_dir, |dest| {
        copy_pages(&conn, dest)?;
        // The backup can restart between steps when a writer commits. Read the
        // generation from the finished copy to label precisely what it contains.
        Ok(
            dest.query_row("SELECT generation FROM meta_state WHERE id = 1", [], |r| {
                r.get(0)
            })?,
        )
    })?;
    Ok(publish_snapshot(member_roots, generation, mask, compressed).then_some(generation))
}

pub fn backup_meta_to_members(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    generation: u64,
    mask: Option<&PayloadMask>,
) -> Result<bool> {
    let (_, compressed) = snapshot(meta_dir, |dest| copy_pages(conn, dest))?;
    Ok(publish_snapshot(member_roots, generation, mask, compressed))
}

fn open_metadata_reader(meta_dir: &Path) -> Result<Connection> {
    let conn =
        Connection::open_with_flags(meta_dir.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(Duration::from_millis(250))?;
    Ok(conn)
}

fn snapshot<T>(
    meta_dir: &Path,
    copy: impl FnOnce(&Connection) -> Result<T>,
) -> Result<(T, Vec<u8>)> {
    let path = meta_dir.join(format!("meta_backup-{}.tmp", uuid::Uuid::new_v4()));
    let compressed = (|| -> Result<(T, Vec<u8>)> {
        let dest = Connection::open(&path)?;
        let generation = copy(&dest)?;
        dest.execute_batch("PRAGMA secure_delete = ON; DROP TABLE IF EXISTS meta_delta;")?;
        dest.close().map_err(|(_, error)| error)?;
        Ok((
            generation,
            zstd::stream::encode_all(fs::File::open(&path)?, 3)?,
        ))
    })();
    let cleanup = remove_if_present(&path);
    let compressed = compressed?;
    cleanup?;
    Ok(compressed)
}

fn copy_pages(source: &Connection, dest: &Connection) -> Result<()> {
    // SAFETY: The two live connections are borrowed exclusively by this thread.
    // The destination is unused until sqlite3_backup_finish releases the handle.
    unsafe {
        let handle = ffi::sqlite3_backup_init(
            dest.handle(),
            c"main".as_ptr(),
            source.handle(),
            c"main".as_ptr(),
        );
        if handle.is_null() {
            return Err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::sqlite3_errcode(dest.handle())),
                None,
            )
            .into());
        }
        let stall_timeout = Duration::from_secs(5);
        let mut deadline = Instant::now() + stall_timeout;
        let mut best_remaining = i32::MAX;
        let step = loop {
            let rc = ffi::sqlite3_backup_step(handle, 128);
            match rc {
                ffi::SQLITE_OK => {
                    let remaining = ffi::sqlite3_backup_remaining(handle);
                    if remaining < best_remaining {
                        best_remaining = remaining;
                        deadline = Instant::now() + stall_timeout;
                    } else if Instant::now() >= deadline {
                        break ffi::SQLITE_BUSY;
                    }
                    thread::yield_now();
                }
                ffi::SQLITE_BUSY | ffi::SQLITE_LOCKED if Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(2));
                }
                _ => break rc,
            }
        };
        let finish = ffi::sqlite3_backup_finish(handle);
        let rc = if step == ffi::SQLITE_DONE {
            finish
        } else {
            step
        };
        if rc != ffi::SQLITE_OK {
            return Err(rusqlite::Error::SqliteFailure(ffi::Error::new(rc), None).into());
        }
    }
    Ok(())
}

fn publish_snapshot(
    member_roots: &[(u32, PathBuf)],
    generation: u64,
    mask: Option<&PayloadMask>,
    mut compressed: Vec<u8>,
) -> bool {
    if let Some(mask) = mask {
        mask.apply(DOMAIN_META_BACKUP, generation, 0, 0, &mut compressed);
    }
    let name = format!("meta_{generation:016x}.db.zst");
    publish(member_roots, &name, &compressed, |dir| {
        rotate(dir)?;
        rotate_deltas(dir, |base, _| base < generation)
    })
}

fn publish(
    member_roots: &[(u32, PathBuf)],
    name: &str,
    compressed: &[u8],
    rotate: impl Fn(&Path) -> std::io::Result<()>,
) -> bool {
    let mut written = 0;
    for (id, root) in member_roots {
        if written == 2 {
            break;
        }
        let result = (|| -> Result<bool> {
            if disk_space(root)?.1 < compressed.len() as u64 {
                return Ok(false);
            }
            let dir = root.join("meta_backups");
            write_atomic(&dir.join(name), compressed, true)?;
            if let Err(error) = rotate(&dir) {
                eprintln!("usbpool: metadata backup rotation on member {id}: {error}");
            }
            Ok(true)
        })();
        match result {
            Ok(true) => written += 1,
            Ok(false) => {}
            Err(error) => eprintln!("usbpool: metadata backup on member {id}: {error}"),
        }
    }
    written != 0
}

/// Publish a cumulative journal for the current base generation. Each
/// successful write replaces the previous journal on that same member.
pub(crate) fn flush_meta_delta_to_members(
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    after: u64,
    mask: Option<&PayloadMask>,
) -> Result<Option<u64>> {
    let conn = open_metadata_reader(meta_dir)?;
    let tx = conn.unchecked_transaction()?;
    let base: u64 = tx.query_row(
        "SELECT last_backup_gen FROM pack_state WHERE id = 1",
        [],
        |r| r.get(0),
    )?;
    if base == 0 {
        return Ok(None);
    }
    let end: Option<u64> = tx.query_row(
        "SELECT max(generation) FROM meta_delta WHERE generation > ?1",
        [base.max(after)],
        |r| r.get(0),
    )?;
    let Some(end) = end else {
        return Ok(None);
    };
    let lines = {
        let mut stmt = tx.prepare(
            "SELECT record FROM meta_delta WHERE generation > ?1 ORDER BY generation, seq",
        )?;
        let rows = stmt.query_map([base], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    tx.commit()?;
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3)?;
    encoder.include_checksum(true)?;
    for line in lines {
        encoder.write_all(line.as_bytes())?;
        encoder.write_all(b"\n")?;
    }
    let mut compressed = encoder.finish()?;
    if let Some(mask) = mask {
        mask.apply(DOMAIN_META_DELTA, base, end, 0, &mut compressed);
    }
    let name = format!("delta_{base:016x}_{end:016x}.jsonl.zst");
    Ok(publish(member_roots, &name, &compressed, |dir| {
        rotate_deltas(dir, |old_base, old_end| old_base == base && old_end < end)
    })
    .then_some(end))
}

pub(crate) fn prune_meta_delta(meta_dir: &Path, generation: u64) -> Result<()> {
    let conn =
        Connection::open_with_flags(meta_dir.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.busy_timeout(Duration::from_millis(250))?;
    while conn.execute(
        "DELETE FROM meta_delta WHERE seq IN (
            SELECT seq FROM meta_delta WHERE generation <= ?1 LIMIT 512
        )",
        [generation],
    )? == 512
    {
        thread::yield_now();
    }
    Ok(())
}

fn rotate_deltas(dir: &Path, remove: impl Fn(u64, u64) -> bool) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .and_then(delta_generations)
            .is_some_and(|(base, end)| remove(base, end))
            && entry.file_type()?.is_file()
        {
            remove_if_present(&entry.path())?;
        }
    }
    Ok(())
}

pub(crate) fn delta_generations(name: &str) -> Option<(u64, u64)> {
    let (base, end) = name
        .strip_prefix("delta_")?
        .strip_suffix(".jsonl.zst")?
        .split_once('_')?;
    if base.len() != 16 || end.len() != 16 {
        return None;
    }
    let base = u64::from_str_radix(base, 16).ok()?;
    let end = u64::from_str_radix(end, 16).ok()?;
    (base < end && end < i64::MAX as u64).then_some((base, end))
}

pub(crate) fn read_delta(
    path: &Path,
    base: u64,
    end: u64,
    mask: Option<&PayloadMask>,
) -> Result<Vec<MetaDeltaRecord>> {
    let mut compressed = fs::read(path)?;
    if let Some(mask) = mask {
        mask.apply(DOMAIN_META_DELTA, base, end, 0, &mut compressed);
    }
    let decoder = zstd::stream::Decoder::new(Cursor::new(compressed))?;
    let mut records = Vec::new();
    let mut previous = base;
    for line in BufReader::new(decoder).lines() {
        let record: MetaDeltaRecord = serde_json::from_str(&line?)?;
        if record.generation <= base || record.generation < previous || record.generation > end {
            return Err(PoolError::InvalidPoolState(
                "invalid metadata delta generation".into(),
            ));
        }
        previous = record.generation;
        records.push(record);
    }
    if previous != end {
        return Err(PoolError::InvalidPoolState(
            "incomplete metadata delta journal".into(),
        ));
    }
    Ok(records)
}

fn rotate(dir: &Path) -> std::io::Result<()> {
    let mut generations = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if let Some(n) = entry.file_name().to_str().and_then(backup_generation) {
            if entry.file_type()?.is_file() {
                generations.push((n, entry.path()));
            }
        }
    }
    generations.sort_unstable_by_key(|(n, _)| std::cmp::Reverse(*n));
    for (_, path) in generations.into_iter().skip(2) {
        remove_if_present(&path)?;
    }
    Ok(())
}

pub(crate) fn backup_generation(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("meta_")?.strip_suffix(".db.zst")?;
    (hex.len() == 16)
        .then(|| u64::from_str_radix(hex, 16).ok())
        .flatten()
}
