use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Cursor, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{ffi, params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::io::{rename_durable, sync_parent, write_atomic};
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
    if member_roots.is_empty() {
        return Ok(None);
    }
    let conn = open_metadata_writer(meta_dir)?;
    let report = backup_meta_online_report(&conn, meta_dir, member_roots, mask)?;
    Ok((!report.written_members.is_empty()).then_some(report.generation))
}

pub fn backup_meta_to_members(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    _generation: u64,
    mask: Option<&PayloadMask>,
) -> Result<bool> {
    let (generation, next_write_gen, compressed) =
        snapshot(meta_dir, |dest| copy_pages(conn, dest))?;
    let report = publish_snapshot(
        conn,
        member_roots,
        generation,
        next_write_gen,
        mask,
        compressed,
    )?;
    Ok(!report.written_members.is_empty())
}

pub(crate) fn backup_meta_online_report(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<SnapshotPublishReport> {
    let source =
        Connection::open_with_flags(meta_dir.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    source.busy_timeout(Duration::from_millis(250))?;
    let (generation, next_write_gen, compressed) =
        snapshot(meta_dir, |dest| copy_pages(&source, dest))?;
    publish_snapshot(
        conn,
        member_roots,
        generation,
        next_write_gen,
        mask,
        compressed,
    )
}

pub(crate) fn open_metadata_writer(meta_dir: &Path) -> Result<Connection> {
    let conn =
        Connection::open_with_flags(meta_dir.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.busy_timeout(Duration::from_millis(250))?;
    Ok(conn)
}

fn snapshot(
    meta_dir: &Path,
    copy: impl FnOnce(&Connection) -> Result<()>,
) -> Result<(u64, u64, Vec<u8>)> {
    let path = meta_dir.join(format!("meta_backup-{}.tmp", uuid::Uuid::new_v4()));
    let compressed = (|| -> Result<_> {
        let dest = Connection::open(&path)?;
        copy(&dest)?;
        // SQLite can restart an online copy when a writer commits. Read both
        // counters from the same finished copy.
        let (generation, next_write_gen) = dest.query_row(
            "SELECT generation, next_write_gen FROM meta_state CROSS JOIN pack_state
             WHERE meta_state.id = 1 AND pack_state.id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        dest.execute_batch("PRAGMA secure_delete = ON; DROP TABLE IF EXISTS meta_delta; \
             DROP TABLE IF EXISTS member_backup_state; DROP TABLE IF EXISTS meta_delta_prune_state; \
             DROP TABLE IF EXISTS snapshot_write_gen; DROP TABLE IF EXISTS member_snapshot_write_gen;")?;
        dest.close().map_err(|(_, error)| error)?;
        Ok((
            generation,
            next_write_gen,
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

pub(crate) struct SnapshotPublishReport {
    pub generation: u64,
    pub written_members: Vec<u32>,
    pub target_replicas: usize,
    pub safe_prune_gen: u64,
    pub safe_log_prune_write_gen: u64,
    pub replicas: usize,
}

struct MemberBackup {
    id: u32,
    dir: PathBuf,
    base: u64,
    delta_end: u64,
}

fn init_backup_state(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS member_backup_state (
             member_id INTEGER PRIMARY KEY,
             last_snapshot_gen INTEGER NOT NULL DEFAULT 0,
             last_delta_end INTEGER NOT NULL DEFAULT 0
         );
         CREATE TABLE IF NOT EXISTS meta_delta_prune_state (
             id INTEGER PRIMARY KEY CHECK (id = 1),
             generation INTEGER NOT NULL
         );",
    )?;
    // Older versions pruned through the global snapshot generation. Remember
    // that boundary so a lagging member never gets a journal with a missing prefix.
    conn.execute(
        "INSERT INTO meta_delta_prune_state
         SELECT 1, last_backup_gen FROM pack_state WHERE id = 1
         AND NOT EXISTS (SELECT 1 FROM meta_delta_prune_state)",
        [],
    )?;
    Ok(())
}

fn member_backups(conn: &Connection, member_roots: &[(u32, PathBuf)]) -> Result<Vec<MemberBackup>> {
    init_backup_state(conn)?;
    let mut tracked = conn.prepare(
        "SELECT last_snapshot_gen, last_delta_end FROM member_backup_state WHERE member_id = ?1",
    )?;
    member_roots
        .iter()
        .map(|(id, root)| {
            let mut member = read_member_backup(*id, root);
            member.delta_end = tracked
                .query_row([id], |row| {
                    Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
                })
                .optional()?
                .filter(|&(snapshot, end)| {
                    snapshot == member.base
                        && end > member.base
                        && member.dir.join(delta_name(member.base, end)).is_file()
                })
                .map_or(0, |(_, end)| end);
            Ok(member)
        })
        .collect()
}

fn save_member_backup(conn: &Connection, member: &MemberBackup) -> Result<()> {
    conn.execute(
        "INSERT INTO member_backup_state VALUES (?1, ?2, ?3)
         ON CONFLICT(member_id) DO UPDATE SET
             last_snapshot_gen = excluded.last_snapshot_gen,
             last_delta_end = excluded.last_delta_end
         WHERE last_snapshot_gen <> excluded.last_snapshot_gen
            OR last_delta_end <> excluded.last_delta_end",
        params![member.id, member.base, member.delta_end],
    )?;
    Ok(())
}

fn report(
    generation: u64,
    members: &[MemberBackup],
    written_members: Vec<u32>,
) -> SnapshotPublishReport {
    let target_replicas = members.len().min(2);
    let mut bases: Vec<_> = members
        .iter()
        .map(|member| member.base)
        .filter(|base| *base > 0)
        .collect();
    bases.sort_unstable_by(|a, b| b.cmp(a));
    SnapshotPublishReport {
        generation,
        written_members,
        target_replicas,
        safe_prune_gen: target_replicas
            .checked_sub(1)
            .and_then(|index| bases.get(index).copied())
            .unwrap_or(0),
        replicas: bases.iter().filter(|&&base| base == generation).count(),
        safe_log_prune_write_gen: 0,
    }
}

fn safe_log_prune_write_gen(
    conn: &Connection,
    members: &[MemberBackup],
    target_replicas: usize,
) -> Result<u64> {
    let tracked: bool = conn.query_row(
        "SELECT count(*) = 2 FROM sqlite_schema WHERE type = 'table'
         AND name IN ('snapshot_write_gen', 'member_snapshot_write_gen')",
        [],
        |row| row.get(0),
    )?;
    if !tracked || target_replicas == 0 {
        return Ok(0);
    }
    let mut latest_write_gens = Vec::new();
    let mut oldest_kept_snapshot_write_gen = u64::MAX;
    for member in members {
        let Some((latest, oldest)) = member_snapshot_write_gens(conn, member)? else {
            return Ok(0);
        };
        if latest > 0 {
            latest_write_gens.push(latest);
            oldest_kept_snapshot_write_gen = oldest_kept_snapshot_write_gen.min(oldest);
        }
    }
    latest_write_gens.sort_unstable_by(|a, b| b.cmp(a));
    Ok(latest_write_gens
        .get(target_replicas - 1)
        .map_or(0, |&replicated_write_gen| {
            replicated_write_gen.min(oldest_kept_snapshot_write_gen)
        }))
}

fn member_snapshot_write_gens(
    conn: &Connection,
    member: &MemberBackup,
) -> Result<Option<(u64, u64)>> {
    let Ok(snapshots) = snapshots(&member.dir) else {
        return Ok(None);
    };
    if snapshots.is_empty() {
        // A disconnected mount can look like a missing backup directory.
        return Ok(member
            .dir
            .parent()
            .filter(|root| root.join("data").is_dir())
            .map(|_| (0, u64::MAX)));
    }
    if sync_parent(&snapshots[0].1).is_err() {
        return Ok(None);
    }
    let mut latest = None;
    let mut oldest = u64::MAX;
    for (generation, _) in snapshots {
        let Some(next_write_gen) = snapshot_replica_write_gen(conn, member.id, generation)? else {
            return Ok(None);
        };
        latest.get_or_insert(next_write_gen);
        oldest = oldest.min(next_write_gen);
    }
    Ok(latest.map(|latest| (latest, oldest)))
}

pub(crate) fn cap_recovery_prune_by_member(
    conn: &Connection,
    id: u32,
    root: &Path,
    cutoff: u64,
) -> Result<u64> {
    if cutoff == 0 {
        return Ok(0);
    }
    let member = read_member_backup(id, root);
    Ok(member_snapshot_write_gens(conn, &member)?.map_or(0, |(_, oldest)| cutoff.min(oldest)))
}

fn snapshot_replica_write_gen(conn: &Connection, id: u32, generation: u64) -> Result<Option<u64>> {
    // A legacy copy can share a metadata generation with a freshly published
    // snapshot and have a different write counter.
    let mut lookup = conn.prepare_cached(
        "SELECT replica.next_write_gen FROM member_snapshot_write_gen AS replica
         JOIN snapshot_write_gen USING (meta_gen)
         WHERE member_id = ?1 AND meta_gen = ?2 AND replica.next_write_gen > 0",
    )?;
    Ok(lookup
        .query_row(params![id, generation], |row| row.get(0))
        .optional()?)
}

fn last_backup_gen(conn: &Connection) -> Result<u64> {
    Ok(conn.query_row(
        "SELECT last_backup_gen FROM pack_state WHERE id = 1",
        [],
        |row| row.get(0),
    )?)
}

pub(crate) fn snapshot_status(
    conn: &Connection,
    member_roots: &[(u32, PathBuf)],
) -> Result<SnapshotPublishReport> {
    let members: Vec<_> = member_roots
        .iter()
        .map(|(id, root)| read_member_backup(*id, root))
        .collect();
    let generation = members
        .iter()
        .map(|member| member.base)
        .chain([last_backup_gen(conn)?])
        .max()
        .unwrap_or(0);
    let mut report = report(generation, &members, Vec::new());
    report.safe_log_prune_write_gen =
        safe_log_prune_write_gen(conn, &members, report.target_replicas)?;
    Ok(report)
}

fn read_member_backup(id: u32, root: &Path) -> MemberBackup {
    let dir = root.join("meta_backups");
    let base = match snapshots(&dir) {
        Ok(snapshots) => snapshots.first().map_or(0, |(generation, _)| *generation),
        Err(error) => {
            eprintln!("usbpool: list metadata snapshots on member {id}: {error}");
            0
        }
    };
    MemberBackup {
        id,
        dir,
        base,
        delta_end: 0,
    }
}

fn snapshot_name(generation: u64) -> String {
    format!("meta_{generation:016x}.db.zst")
}

fn publish_snapshot(
    conn: &Connection,
    member_roots: &[(u32, PathBuf)],
    generation: u64,
    next_write_gen: u64,
    mask: Option<&PayloadMask>,
    mut compressed: Vec<u8>,
) -> Result<SnapshotPublishReport> {
    if let Some(mask) = mask {
        mask.apply(DOMAIN_META_BACKUP, generation, 0, 0, &mut compressed);
    }
    let members = member_backups(conn, member_roots)?;
    write_snapshot_replicas(
        conn,
        members,
        generation,
        &compressed,
        true,
        Some(next_write_gen),
    )
}

fn init_snapshot_write_gens(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS snapshot_write_gen (
             meta_gen INTEGER PRIMARY KEY, next_write_gen INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS member_snapshot_write_gen (
             member_id INTEGER NOT NULL, meta_gen INTEGER NOT NULL, next_write_gen INTEGER NOT NULL,
             PRIMARY KEY (member_id, meta_gen)
         );",
    )?;
    Ok(())
}

fn write_snapshot_replicas(
    conn: &Connection,
    mut members: Vec<MemberBackup>,
    generation: u64,
    compressed: &[u8],
    overwrite_same_gen: bool,
    next_write_gen: Option<u64>,
) -> Result<SnapshotPublishReport> {
    init_snapshot_write_gens(conn)?;
    let name = snapshot_name(generation);
    let mut written = Vec::new();
    // Keep the two-replica policy: members that already hold this generation
    // count toward the target, so a healthy pool never spreads snapshots wider.
    let target_replicas = members.len().min(2);
    let mut needed = if overwrite_same_gen {
        target_replicas
    } else {
        target_replicas.saturating_sub(members.iter().filter(|m| m.base == generation).count())
    };
    for member in members.iter_mut().filter(|member| {
        if overwrite_same_gen {
            member.base <= generation
        } else {
            member.base < generation
        }
    }) {
        if needed == 0 {
            break;
        }
        // The old receipt cannot attest to a replacement if updating the local
        // DB fails after the member file has already been written.
        conn.execute(
            "DELETE FROM member_snapshot_write_gen WHERE member_id = ?1 AND meta_gen = ?2",
            params![member.id, generation],
        )?;
        if write_member_backup(member, &name, compressed) {
            member.base = generation;
            member.delta_end = 0;
            needed -= 1;
            written.push(member.id);
            save_member_backup(conn, member)?;
            if let Some(next_write_gen) = next_write_gen {
                conn.execute(
                    "INSERT INTO snapshot_write_gen VALUES (?1, ?2)
                     ON CONFLICT(meta_gen) DO UPDATE SET
                         next_write_gen = min(next_write_gen, excluded.next_write_gen)",
                    params![generation, next_write_gen],
                )?;
                conn.execute(
                    "INSERT INTO member_snapshot_write_gen VALUES (?1, ?2, ?3)",
                    params![member.id, generation, next_write_gen],
                )?;
            }
        }
    }
    let mut report = report(generation, &members, written);
    for member in members
        .iter()
        .filter(|member| report.written_members.contains(&member.id))
    {
        if let Err(error) = rotate(&member.dir).and_then(|oldest| {
            let cutoff = oldest.min(report.safe_prune_gen);
            rotate_deltas(&member.dir, |base, _| base < cutoff)
        }) {
            eprintln!(
                "usbpool: metadata backup rotation on member {}: {error}",
                member.id
            );
        }
    }
    report.safe_log_prune_write_gen =
        safe_log_prune_write_gen(conn, &members, report.target_replicas)?;
    Ok(report)
}

pub(crate) fn retry_snapshot(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    generation: u64,
    mask: Option<&PayloadMask>,
) -> Result<SnapshotPublishReport> {
    let members = member_backups(conn, member_roots)?;
    init_snapshot_write_gens(conn)?;
    let name = snapshot_name(generation);
    for member in members.iter().filter(|member| member.base == generation) {
        match fs::read(member.dir.join(&name)) {
            Ok(compressed) => {
                let next_write_gen = snapshot_replica_write_gen(conn, member.id, generation)?;
                return write_snapshot_replicas(
                    conn,
                    members,
                    generation,
                    &compressed,
                    false,
                    next_write_gen,
                );
            }
            Err(error) => {
                eprintln!(
                    "usbpool: read metadata snapshot on member {}: {error}",
                    member.id
                );
            }
        }
    }
    backup_meta_online_report(conn, meta_dir, member_roots, mask)
}

fn write_member_backup(member: &MemberBackup, name: &str, compressed: &[u8]) -> bool {
    let result = (|| -> Result<bool> {
        let root = member
            .dir
            .parent()
            .expect("member backup directory has a root");
        if disk_space(root)?.1 < compressed.len() as u64 {
            return Ok(false);
        }
        write_atomic(&member.dir.join(name), compressed, true)?;
        Ok(true)
    })();
    match result {
        Ok(written) => written,
        Err(error) => {
            eprintln!("usbpool: metadata backup on member {}: {error}", member.id);
            false
        }
    }
}

fn delta_name(base: u64, end: u64) -> String {
    format!("delta_{base:016x}_{end:016x}.jsonl.zst")
}

/// Publish cumulative journals keyed to the latest snapshot on each member.
pub(crate) fn flush_meta_delta_to_members(
    conn: &Connection,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<()> {
    let mut members = member_backups(conn, member_roots)?;
    let tx = conn.unchecked_transaction()?;
    let pruned: u64 = tx.query_row(
        "SELECT generation FROM meta_delta_prune_state WHERE id = 1",
        [],
        |row| row.get(0),
    )?;
    let end: Option<u64> = tx.query_row("SELECT max(generation) FROM meta_delta", [], |row| {
        row.get(0)
    })?;
    let Some(end) = end else { return Ok(()) };
    let mut batches = BTreeMap::new();
    for member in members
        .iter()
        .filter(|member| end > member.base.max(member.delta_end) && member.base != 0)
    {
        batches.entry(member.base).or_insert(None);
    }
    for (&base, batch) in &mut batches {
        let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3)?;
        encoder.include_checksum(true)?;
        let after = if base < pruned {
            let Some((prefix_end, records)) = delta_prefix(&members, base, pruned, end, mask)
            else {
                continue;
            };
            for record in records {
                serde_json::to_writer(&mut encoder, &record)?;
                encoder.write_all(b"\n")?;
            }
            prefix_end
        } else {
            base
        };
        let mut stmt = tx.prepare(
            "SELECT record FROM meta_delta WHERE generation > ?1 ORDER BY generation, seq",
        )?;
        let rows = stmt.query_map([after], |row| row.get::<_, String>(0))?;
        for line in rows {
            encoder.write_all(line?.as_bytes())?;
            encoder.write_all(b"\n")?;
        }
        let mut compressed = encoder.finish()?;
        if let Some(mask) = mask {
            mask.apply(DOMAIN_META_DELTA, base, end, 0, &mut compressed);
        }
        *batch = Some(compressed);
    }
    tx.commit()?;
    for member in members.iter_mut().filter(|member| end > member.delta_end) {
        if let Some(Some(compressed)) = batches.get(&member.base) {
            let name = delta_name(member.base, end);
            if write_member_backup(member, &name, compressed) {
                member.delta_end = end;
                save_member_backup(conn, member)?;
                if let Err(error) = rotate_deltas(&member.dir, |base, old_end| {
                    base == member.base && old_end < end
                }) {
                    eprintln!(
                        "usbpool: metadata delta rotation on member {}: {error}",
                        member.id
                    );
                }
            }
        }
    }
    // Seed tracking for existing backups when an older DB has no member rows yet.
    for member in members
        .iter()
        .filter(|member| member.base > 0 && member.delta_end == 0)
    {
        save_member_backup(conn, member)?;
    }
    Ok(())
}

fn delta_prefix(
    members: &[MemberBackup],
    base: u64,
    pruned: u64,
    latest: u64,
    mask: Option<&PayloadMask>,
) -> Option<(u64, Vec<MetaDeltaRecord>)> {
    for member in members {
        let Ok(entries) = fs::read_dir(&member.dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Some((start, end)) = entry.file_name().to_str().and_then(delta_generations) else {
                continue;
            };
            if start <= base && (pruned..=latest).contains(&end) {
                if let Ok(mut records) = read_delta(&entry.path(), start, end, mask) {
                    records.retain(|record| record.generation > base);
                    return Some((end, records));
                }
            }
        }
    }
    None
}

pub(crate) fn prune_meta_delta(conn: &Connection, generation: u64) -> Result<()> {
    if generation == 0 {
        return Ok(());
    }
    loop {
        let tx = conn.unchecked_transaction()?;
        // Persist the highest generation actually removed, including on a
        // restart between batches. Empty generations need no journal prefix.
        tx.execute(
            "UPDATE meta_delta_prune_state SET generation = (
                SELECT max(generation) FROM meta_delta WHERE generation <= ?1
             ) WHERE generation < (
                SELECT max(generation) FROM meta_delta WHERE generation <= ?1
             )",
            [generation],
        )?;
        let removed = tx.execute(
            "DELETE FROM meta_delta WHERE seq IN (
                SELECT seq FROM meta_delta WHERE generation <= ?1 LIMIT 512
            )",
            [generation],
        )?;
        tx.commit()?;
        if removed < 512 {
            return Ok(());
        }
        thread::yield_now();
    }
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

fn snapshots(dir: &Path) -> std::io::Result<Vec<(u64, PathBuf)>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut generations = Vec::new();
    for entry in entries {
        let entry = entry?;
        if let Some(n) = entry.file_name().to_str().and_then(backup_generation) {
            if n < i64::MAX as u64 && entry.file_type()?.is_file() {
                generations.push((n, entry.path()));
            }
        }
    }
    generations.sort_unstable_by_key(|(n, _)| std::cmp::Reverse(*n));
    Ok(generations)
}

fn rotate(dir: &Path) -> std::io::Result<u64> {
    let generations = snapshots(dir)?;
    for (_, path) in generations.iter().skip(2) {
        // The old snapshot must stop being a rebuild candidate durably before
        // its recovery log can be reclaimed. On Windows sync_parent is a no-op.
        let retired = path.with_extension("zst.retired");
        rename_durable(path, &retired, true)?;
        sync_parent(path)?;
        remove_if_present(&retired)?;
    }
    Ok(generations.iter().take(2).last().map_or(0, |(n, _)| *n))
}

pub(crate) fn backup_generation(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("meta_")?.strip_suffix(".db.zst")?;
    (hex.len() == 16)
        .then(|| u64::from_str_radix(hex, 16).ok())
        .flatten()
}
