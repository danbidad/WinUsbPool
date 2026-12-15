use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{
    ffi, params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};

use crate::io::{rename_durable, sync_parent, write_atomic};
use crate::mask::{PayloadMask, DOMAIN_META_BACKUP};
use crate::meta::{read_pool_id, remove_if_present, MetaStore, DB_NAME};
use crate::pack::crc32_update;
use crate::pool::disk_space;
use crate::rebuild::{verify_snapshot_database, PreservationSha256};
use crate::{PoolError, Result};

// Mounted backups keep their SQLite connection on one thread. Report the
// current member operation so the engine can time it without timing local SQL.
#[derive(Default)]
pub(crate) struct BackupIo {
    active: Mutex<Option<(u32, Instant)>>,
    cancelled: AtomicBool,
}

thread_local! {
    static BACKUP_IO: RefCell<Option<Arc<BackupIo>>> = const { RefCell::new(None) };
}

impl BackupIo {
    pub(crate) fn install(self: Arc<Self>) {
        BACKUP_IO.set(Some(self));
    }

    pub(crate) fn cancel_if_timed_out(&self, timeout: Duration) -> Option<u32> {
        let active = self.active.lock().unwrap();
        let (id, _) = active.filter(|&(_, started)| started.elapsed() >= timeout)?;
        self.cancel();
        Some(id)
    }

    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

pub(crate) struct BackupMemberIo(Option<Arc<BackupIo>>);

impl BackupMemberIo {
    pub(crate) fn start(id: u32) -> Result<Self> {
        BACKUP_IO.with_borrow(|slot| {
            if let Some(io) = slot {
                let mut active = io.active.lock().unwrap();
                if io.cancelled.load(Ordering::Acquire) {
                    return Err(PoolError::Cancelled);
                }
                *active = Some((id, Instant::now()));
            }
            Ok(Self(slot.clone()))
        })
    }
}

impl Drop for BackupMemberIo {
    fn drop(&mut self) {
        if let Some(io) = &self.0 {
            *io.active.lock().unwrap() = None;
        }
    }
}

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
    crate::commit_v5::reject_legacy_backup(meta_dir, member_roots)?;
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
    crate::commit_v5::reject_legacy_backup(meta_dir, member_roots)?;
    let report = backup_meta_report(conn, meta_dir, member_roots, mask)?;
    Ok(!report.written_members.is_empty())
}

pub(crate) fn backup_meta_report(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<SnapshotPublishReport> {
    let (generation, next_write_gen, compressed) =
        snapshot(meta_dir, |dest| copy_pages(conn, dest))?;
    publish_snapshot(
        conn,
        meta_dir,
        member_roots,
        generation,
        next_write_gen,
        mask,
        compressed,
    )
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
        meta_dir,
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

fn has_unpublished_deletions(conn: &Connection) -> Result<bool> {
    let has_table: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema
         WHERE type = 'table' AND name = 'pending_delete_log')",
        [],
        |row| row.get(0),
    )?;
    Ok(has_table && MetaStore::has_pending_delete_log(conn)?)
}

fn ensure_deletions_published(conn: &Connection) -> Result<()> {
    if has_unpublished_deletions(conn)? {
        return Err(PoolError::InvalidPoolState(
            "unpublished file deletion".into(),
        ));
    }
    Ok(())
}

fn snapshot(
    meta_dir: &Path,
    copy: impl FnOnce(&Connection) -> Result<()>,
) -> Result<(u64, u64, Vec<u8>)> {
    let path = meta_dir.join(format!("meta_backup-{}.tmp", uuid::Uuid::new_v4()));
    let compressed = (|| -> Result<_> {
        let dest = Connection::open(&path)?;
        copy(&dest)?;
        // SQLite can restart an online copy when a writer commits. Check the
        // finished copy that supplies both counters and the published pages.
        ensure_deletions_published(&dest)?;
        let (generation, next_write_gen) = dest.query_row(
            "SELECT generation, next_write_gen FROM meta_state CROSS JOIN pack_state
             WHERE meta_state.id = 1 AND pack_state.id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        dest.execute_batch("PRAGMA secure_delete = ON; DROP TABLE IF EXISTS meta_delta; \
             DROP TABLE IF EXISTS member_backup_state; DROP TABLE IF EXISTS meta_delta_prune_state; \
             DROP TABLE IF EXISTS snapshot_write_gen; DROP TABLE IF EXISTS member_snapshot_write_gen; \
             DROP TABLE IF EXISTS snapshot_fingerprints;")?;
        let check: String = dest.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
        if check != "ok" {
            return Err(PoolError::InvalidPoolState(check));
        }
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberBackupError {
    pub member_id: u32,
    pub reason: String,
}

impl std::fmt::Display for MemberBackupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "member {}: {}", self.member_id, self.reason)
    }
}

pub(crate) struct SnapshotPublishReport {
    pub generation: u64,
    pub written_members: Vec<u32>,
    pub target_replicas: usize,
    pub safe_prune_gen: u64,
    pub safe_log_prune_write_gen: u64,
    pub replicas: usize,
    pub latest_verified_generation: Option<u64>,
    pub latest_verified_replicas: usize,
    pub member_errors: Vec<MemberBackupError>,
}

struct MemberBackup {
    id: u32,
    dir: PathBuf,
    base: u64,
    base_sha256: [u8; 32],
    delta_end: u64,
    error: Option<String>,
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
         );
         CREATE TABLE IF NOT EXISTS snapshot_fingerprints (
             generation INTEGER NOT NULL,
             compressed_len INTEGER NOT NULL,
             compressed_sha256 BLOB NOT NULL,
             PRIMARY KEY (generation, compressed_len, compressed_sha256)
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

fn member_backups(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<Vec<MemberBackup>> {
    init_backup_state(conn)?;
    let mut tracked = conn.prepare(
        "SELECT last_snapshot_gen, last_delta_end FROM member_backup_state WHERE member_id = ?1",
    )?;
    let pool_id = read_pool_id(conn)?;
    member_roots
        .iter()
        .map(|(id, root)| {
            let mut member = read_member_backup(conn, meta_dir, *id, root, mask);
            let _io = BackupMemberIo::start(*id)?;
            member.delta_end = tracked
                .query_row([id], |row| {
                    Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
                })
                .optional()?
                .filter(|&(snapshot, end)| {
                    snapshot == member.base
                        && end > member.base
                        && stream_delta(
                            &member.dir.join(delta_name(member.base, end)),
                            (member.base, end),
                            &pool_id,
                            (member.base, member.base_sha256),
                            mask,
                            |_| Ok(()),
                        )
                        .is_ok()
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
        latest_verified_generation: bases.first().copied(),
        latest_verified_replicas: bases
            .iter()
            .take_while(|base| Some(*base) == bases.first())
            .count(),
        safe_log_prune_write_gen: 0,
        member_errors: members
            .iter()
            .filter_map(|member| {
                member.error.as_ref().map(|reason| MemberBackupError {
                    member_id: member.id,
                    reason: reason.clone(),
                })
            })
            .collect(),
    }
}

fn safe_log_prune_write_gen(
    conn: &Connection,
    meta_dir: &Path,
    mask: Option<&PayloadMask>,
    members: &[MemberBackup],
    target_replicas: usize,
) -> Result<u64> {
    if has_unpublished_deletions(conn)? {
        return Ok(0);
    }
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
        let Some((latest, oldest)) = member_snapshot_write_gens(conn, meta_dir, member, mask)?
        else {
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
    meta_dir: &Path,
    member: &MemberBackup,
    mask: Option<&PayloadMask>,
) -> Result<Option<(u64, u64)>> {
    let _io = BackupMemberIo::start(member.id)?;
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
    for (generation, path) in snapshots {
        if fs::File::open(&path)
            .map_err(PoolError::from)
            .and_then(|file| verify_snapshot(conn, meta_dir, generation, file, mask))
            .is_err()
        {
            return Ok(None);
        }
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
    meta_dir: &Path,
    mask: Option<&PayloadMask>,
) -> Result<u64> {
    if cutoff == 0 || has_unpublished_deletions(conn)? {
        return Ok(0);
    }
    let member = read_member_backup(conn, meta_dir, id, root, mask);
    Ok(member_snapshot_write_gens(conn, meta_dir, &member, mask)?
        .map_or(0, |(_, oldest)| cutoff.min(oldest)))
}

fn snapshot_replica_write_gen(conn: &Connection, id: u32, generation: u64) -> Result<Option<u64>> {
    // A legacy copy can share a metadata generation with a freshly published
    // snapshot and have a different write counter.
    let mut lookup = conn.prepare_cached(
        "SELECT min(replica.next_write_gen, snapshot_write_gen.next_write_gen) FROM member_snapshot_write_gen AS replica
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
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<SnapshotPublishReport> {
    init_backup_state(conn)?;
    let members: Vec<_> = member_roots
        .iter()
        .map(|(id, root)| read_member_backup(conn, meta_dir, *id, root, mask))
        .collect();
    let generation = members
        .iter()
        .map(|member| member.base)
        .chain([last_backup_gen(conn)?])
        .max()
        .unwrap_or(0);
    let mut report = report(generation, &members, Vec::new());
    if report.replicas != 0 {
        report.safe_log_prune_write_gen =
            safe_log_prune_write_gen(conn, meta_dir, mask, &members, report.target_replicas)?;
    }
    Ok(report)
}

fn fingerprint(mut source: impl Read) -> Result<(u64, [u8; 32])> {
    let mut hash = PreservationSha256::new();
    let mut len = 0;
    let mut buffer = [0; 64 * 1024];
    loop {
        let count = match source.read(&mut buffer) {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if count == 0 {
            return Ok((len, hash.finish()));
        }
        len += count as u64;
        hash.update(&buffer[..count]);
    }
}

fn verify_snapshot(
    conn: &Connection,
    meta_dir: &Path,
    generation: u64,
    source: impl Read,
    mask: Option<&PayloadMask>,
) -> Result<[u8; 32]> {
    let mut stmt = conn.prepare_cached(
        "SELECT compressed_len, compressed_sha256 FROM snapshot_fingerprints WHERE generation = ?1",
    )?;
    let hashes = stmt
        .query_map([generation], |row| {
            Ok((row.get::<_, u64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if hashes.is_empty() {
        return verify_snapshot_database(
            source,
            meta_dir,
            mask.copied(),
            generation,
            &read_pool_id(conn)?,
            None,
        );
    }
    let (len, hash) = fingerprint(source)?;
    if hashes
        .iter()
        .any(|(expected_len, expected_hash)| *expected_len == len && *expected_hash == hash)
    {
        return Ok(hash);
    }
    Err(PoolError::InvalidPoolState(format!(
        "metadata snapshot {generation} length or SHA-256 mismatch"
    )))
}

fn read_member_backup(
    conn: &Connection,
    meta_dir: &Path,
    id: u32,
    root: &Path,
    mask: Option<&PayloadMask>,
) -> MemberBackup {
    let mut member = MemberBackup {
        id,
        dir: root.join("meta_backups"),
        base: 0,
        base_sha256: [0; 32],
        delta_end: 0,
        error: None,
    };
    let _io = match BackupMemberIo::start(id) {
        Ok(io) => io,
        Err(error) => {
            member.error = Some(error.to_string());
            return member;
        }
    };
    match snapshots(&member.dir) {
        Ok(snapshots) => {
            for (generation, path) in snapshots {
                match fs::File::open(path)
                    .map_err(PoolError::from)
                    .and_then(|file| verify_snapshot(conn, meta_dir, generation, file, mask))
                {
                    Ok(hash) => {
                        member.base_sha256 = hash;
                        member.base = generation;
                        break;
                    }
                    Err(error) => {
                        member.error.get_or_insert_with(|| error.to_string());
                    }
                }
            }
        }
        Err(error) => member.error = Some(error.to_string()),
    }
    member
}

fn snapshot_name(generation: u64) -> String {
    format!("meta_{generation:016x}.db.zst")
}

fn publish_snapshot(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    generation: u64,
    next_write_gen: u64,
    mask: Option<&PayloadMask>,
    mut compressed: Vec<u8>,
) -> Result<SnapshotPublishReport> {
    if let Some(mask) = mask {
        mask.apply(DOMAIN_META_BACKUP, generation, 0, 0, &mut compressed);
    }
    let members = member_backups(conn, meta_dir, member_roots, mask)?;
    write_snapshot_replicas(
        conn,
        meta_dir,
        mask,
        members,
        generation,
        &compressed,
        true,
        Some(next_write_gen),
        true,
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
    meta_dir: &Path,
    mask: Option<&PayloadMask>,
    mut members: Vec<MemberBackup>,
    generation: u64,
    compressed: &[u8],
    overwrite_same_gen: bool,
    next_write_gen: Option<u64>,
    rotate_backups: bool,
) -> Result<SnapshotPublishReport> {
    init_snapshot_write_gens(conn)?;
    let name = snapshot_name(generation);
    let mut written = Vec::new();
    let (len, hash) = fingerprint(compressed)?;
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
        if let Err(error) = write_member_backup(member, &name, compressed, (len, hash)) {
            if member.base == generation {
                let current = read_member_backup(
                    conn,
                    meta_dir,
                    member.id,
                    member.dir.parent().unwrap(),
                    mask,
                );
                member.base = current.base;
                member.base_sha256 = current.base_sha256;
            }
            member.error = Some(format!("snapshot {generation}: {error}"));
            continue;
        }
        conn.execute(
            "INSERT OR IGNORE INTO snapshot_fingerprints VALUES (?1, ?2, ?3)",
            params![generation, len, hash.as_slice()],
        )?;
        {
            member.error = None;
            member.base = generation;
            member.base_sha256 = hash;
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
    if !rotate_backups {
        return Ok(report);
    }
    for member in members
        .iter()
        .filter(|member| report.written_members.contains(&member.id))
    {
        let _io = BackupMemberIo::start(member.id)?;
        if let Err(error) = rotate(conn, meta_dir, &member.dir, mask).and_then(|oldest| {
            let cutoff = oldest.min(report.safe_prune_gen);
            rotate_deltas(&member.dir, |base, _| base < cutoff).map_err(PoolError::from)
        }) {
            eprintln!(
                "usbpool: metadata backup rotation on member {}: {error}",
                member.id
            );
        }
    }
    if report.replicas != 0 {
        report.safe_log_prune_write_gen =
            safe_log_prune_write_gen(conn, meta_dir, mask, &members, report.target_replicas)?;
    }
    Ok(report)
}

pub(crate) fn retry_snapshot(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    generation: u64,
    mask: Option<&PayloadMask>,
) -> Result<SnapshotPublishReport> {
    ensure_deletions_published(conn)?;
    let members = member_backups(conn, meta_dir, member_roots, mask)?;
    init_snapshot_write_gens(conn)?;
    let name = snapshot_name(generation);
    for member in members.iter().filter(|member| member.base == generation) {
        let compressed = {
            let _io = BackupMemberIo::start(member.id)?;
            fs::read(member.dir.join(&name))
        };
        if let Ok(compressed) = compressed {
            if verify_snapshot(conn, meta_dir, generation, compressed.as_slice(), mask).is_ok() {
                let next_write_gen = snapshot_replica_write_gen(conn, member.id, generation)?;
                return write_snapshot_replicas(
                    conn,
                    meta_dir,
                    mask,
                    members,
                    generation,
                    &compressed,
                    false,
                    next_write_gen,
                    true,
                );
            }
        }
    }
    backup_meta_online_report(conn, meta_dir, member_roots, mask)
}

pub(crate) fn backup_before_retirement(
    meta: &MetaStore,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    retired_id: u32,
    mask: Option<&PayloadMask>,
) -> Result<()> {
    if member_roots.is_empty() {
        return Err(PoolError::InvalidPoolState(
            "no active member for retirement snapshot".into(),
        ));
    }
    let conn = &meta.conn;
    ensure_deletions_published(conn)?;
    init_backup_state(conn)?;
    let generation = meta.generation() as u64;
    let pool_id = read_pool_id(conn)?;
    let verify = |root: &Path| {
        let path = root.join("meta_backups").join(snapshot_name(generation));
        let compressed = fs::read(path)?;
        verify_snapshot(conn, meta_dir, generation, compressed.as_slice(), mask)?;
        verify_snapshot_database(
            compressed.as_slice(),
            meta_dir,
            mask.copied(),
            generation,
            &pool_id,
            Some(retired_id),
        )
    };
    let (saved_generation, saved_members) = meta.retirement_backup(retired_id)?;
    let mut verified = Vec::new();
    let mut missing = Vec::new();
    for (id, root) in member_roots.iter().take(2) {
        if saved_generation == Some(generation)
            && saved_members.contains(id)
            && verify(root).is_ok()
        {
            verified.push(*id);
        } else {
            missing.push((*id, root.clone()));
        }
    }
    meta.record_retirement_backup(retired_id, generation, &verified)?;
    if !missing.is_empty() {
        let (copied_generation, next_write_gen, mut compressed) =
            snapshot(meta_dir, |dest| copy_pages(conn, dest))?;
        if copied_generation != generation {
            return Err(PoolError::InvalidPoolState(
                "metadata changed during retirement backup".into(),
            ));
        }
        if let Some(mask) = mask {
            mask.apply(DOMAIN_META_BACKUP, generation, 0, 0, &mut compressed);
        }
        let members = member_backups(conn, meta_dir, &missing, mask)?;
        let publication = write_snapshot_replicas(
            conn,
            meta_dir,
            mask,
            members,
            generation,
            &compressed,
            true,
            Some(next_write_gen),
            false,
        )?;
        let mut errors = publication.member_errors;
        for (id, root) in &missing {
            if publication.written_members.contains(id) {
                match verify(root) {
                    Ok(_) => {
                        verified.push(*id);
                        meta.record_retirement_backup(retired_id, generation, &verified)?;
                    }
                    Err(error) => errors.push(MemberBackupError {
                        member_id: *id,
                        reason: error.to_string(),
                    }),
                }
            } else if !errors.iter().any(|error| error.member_id == *id) {
                errors.push(MemberBackupError {
                    member_id: *id,
                    reason: "retirement snapshot was not published".into(),
                });
            }
        }
        if !errors.is_empty() {
            return Err(PoolError::InvalidPoolState(format!(
                "retirement snapshot {generation}: {}",
                errors
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
    }
    meta.set_last_backup_gen(generation)
}

fn write_member_backup(
    member: &MemberBackup,
    name: &str,
    compressed: &[u8],
    expected: (u64, [u8; 32]),
) -> Result<()> {
    let _io = BackupMemberIo::start(member.id)?;
    let root = member
        .dir
        .parent()
        .expect("member backup directory has a root");
    if disk_space(root)?.1 < expected.0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "not enough space for metadata backup",
        )
        .into());
    }
    let path = member.dir.join(name);
    write_atomic(&path, compressed, true)?;
    if fingerprint(fs::File::open(path)?)? != expected {
        return Err(PoolError::InvalidPoolState(
            "metadata backup failed read-back verification".into(),
        ));
    }
    Ok(())
}

fn delta_name(base: u64, end: u64) -> String {
    format!("delta_{base:016x}_{end:016x}.jsonl.zst")
}

#[derive(Default)]
pub(crate) struct DeltaPublishReport {
    pub generation: Option<u64>,
    pub replicas: usize,
    pub member_errors: Vec<MemberBackupError>,
}

impl DeltaPublishReport {
    fn update_replicas(&mut self, members: &[MemberBackup]) {
        self.generation = members
            .iter()
            .map(|member| member.delta_end)
            .filter(|end| *end > 0)
            .max();
        self.replicas = members
            .iter()
            .filter(|member| self.generation == Some(member.delta_end))
            .count();
    }
}

pub(crate) fn delta_status(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<DeltaPublishReport> {
    let mut report = DeltaPublishReport::default();
    report.update_replicas(&member_backups(conn, meta_dir, member_roots, mask)?);
    Ok(report)
}

/// Publish cumulative journals keyed to the latest snapshot on each member.
pub(crate) fn flush_meta_delta_to_members(
    conn: &Connection,
    meta_dir: &Path,
    member_roots: &[(u32, PathBuf)],
    mask: Option<&PayloadMask>,
) -> Result<DeltaPublishReport> {
    let mut members = member_backups(conn, meta_dir, member_roots, mask)?;
    let tx = conn.unchecked_transaction()?;
    ensure_deletions_published(&tx)?;
    let pruned: u64 = tx.query_row(
        "SELECT generation FROM meta_delta_prune_state WHERE id = 1",
        [],
        |row| row.get(0),
    )?;
    let end: Option<u64> = tx.query_row("SELECT max(generation) FROM meta_delta", [], |row| {
        row.get(0)
    })?;
    let Some(end) = end else {
        let mut report = DeltaPublishReport::default();
        report.update_replicas(&members);
        return Ok(report);
    };
    let pool_id = read_pool_id(&tx)?;
    let mut batches = BTreeMap::new();
    for member in members
        .iter()
        .filter(|member| end > member.base.max(member.delta_end) && member.base != 0)
    {
        let key = (member.base, member.base_sha256);
        if let std::collections::btree_map::Entry::Vacant(entry) = batches.entry(key) {
            entry.insert(encode_delta(&tx, &members, &pool_id, key, pruned, end, mask)?);
        }
    }
    tx.commit()?;
    let mut report = DeltaPublishReport::default();
    for member in members
        .iter_mut()
        .filter(|member| end > member.base.max(member.delta_end))
    {
        match batches.get(&(member.base, member.base_sha256)) {
            Some(Some(compressed)) => {
                let name = delta_name(member.base, end);
                if let Err(error) = write_member_backup(
                    member,
                    &name,
                    compressed,
                    fingerprint(compressed.as_slice())?,
                ) {
                    report.member_errors.push(MemberBackupError {
                        member_id: member.id,
                        reason: format!("delta {end}: {error}"),
                    });
                    continue;
                }
                member.delta_end = end;
                save_member_backup(conn, member)?;
                let _io = BackupMemberIo::start(member.id)?;
                if let Err(error) = rotate_deltas(&member.dir, |base, old_end| {
                    base == member.base && old_end < end
                }) {
                    eprintln!(
                        "usbpool: metadata delta rotation on member {}: {error}",
                        member.id
                    );
                }
            }
            _ if member.base != 0 => report.member_errors.push(MemberBackupError {
                member_id: member.id,
                reason: format!("delta {end}: missing journal prefix"),
            }),
            _ => {}
        }
    }
    report.update_replicas(&members);
    // Seed tracking for existing backups when an older DB has no member rows yet.
    for member in members
        .iter()
        .filter(|member| member.base > 0 && member.delta_end == 0)
    {
        save_member_backup(conn, member)?;
    }
    Ok(report)
}

fn encode_delta(
    conn: &Connection,
    members: &[MemberBackup],
    pool_id: &str,
    (base, base_sha256): (u64, [u8; 32]),
    pruned: u64,
    end: u64,
    mask: Option<&PayloadMask>,
) -> Result<Option<Vec<u8>>> {
    let start = || {
        let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3)?;
        encoder.include_checksum(true)?;
        let header = DeltaHeader {
            format_version: 2,
            pool_id: pool_id.to_owned(),
            base_gen: base,
            base_snapshot_sha256: base_sha256,
        };
        let header = serde_json::to_vec(&header)?;
        encoder.write_all(&header)?;
        encoder.write_all(b"\n")?;
        Ok::<_, PoolError>(DeltaEncoder {
            encoder,
            crc: !0,
            count: 0,
            remaining: MAX_DELTA_BYTES - header.len() as u64 - 1,
        })
    };
    let (mut output, after) = if base < pruned {
        let mut prefix = None;
        'members: for member in members {
            let _io = BackupMemberIo::start(member.id)?;
            let Ok(entries) = fs::read_dir(&member.dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let Some((from, to)) = entry.file_name().to_str().and_then(delta_generations) else {
                    continue;
                };
                if from > base || !(pruned..=end).contains(&to) {
                    continue;
                }
                // Verify a v2 prefix against its own snapshot before carrying it forward.
                let source_base = if from == base {
                    (base, base_sha256)
                } else {
                    let hash = fs::File::open(member.dir.join(snapshot_name(from)))
                        .map_err(PoolError::from)
                        .and_then(fingerprint)
                        .ok()
                        .map(|(_, hash)| hash);
                    (from, hash.unwrap_or_default())
                };
                let mut candidate = start()?;
                match stream_delta(&entry.path(), (from, to), pool_id, source_base, mask, |record| {
                    if record.generation > base {
                        candidate.write_record(&serde_json::to_vec(&record)?)?;
                    }
                    Ok(())
                }) {
                    Ok(_) => {
                        prefix = Some((candidate, to));
                        break 'members;
                    }
                    Err(DeltaReadError::Record(error)) => return Err(error),
                    Err(_) => {}
                }
            }
        }
        let Some(prefix) = prefix else { return Ok(None) };
        prefix
    } else {
        (start()?, base)
    };
    let mut stmt = conn.prepare(
        "SELECT record FROM meta_delta WHERE generation > ?1 ORDER BY generation, seq",
    )?;
    for line in stmt.query_map([after], |row| row.get::<_, String>(0))? {
        output.write_record(line?.as_bytes())?;
    }
    let footer = DeltaFooter {
        end_gen: end,
        record_count: output.count,
        records_crc32: !output.crc,
    };
    let footer = serde_json::to_vec(&footer)?;
    check_delta_line(footer.len() + 1, output.remaining)?;
    output.encoder.write_all(&footer)?;
    output.encoder.write_all(b"\n")?;
    let mut compressed = output.encoder.finish()?;
    if let Some(mask) = mask {
        mask.apply(DOMAIN_META_DELTA, base, end, 0, &mut compressed);
    }
    Ok(Some(compressed))
}

struct DeltaEncoder {
    encoder: zstd::stream::Encoder<'static, Vec<u8>>,
    crc: u32,
    count: u64,
    remaining: u64,
}

impl DeltaEncoder {
    fn write_record(&mut self, line: &[u8]) -> Result<()> {
        check_delta_line(line.len() + 1, self.remaining)?;
        self.encoder.write_all(line)?;
        self.encoder.write_all(b"\n")?;
        self.crc = crc32_update(crc32_update(self.crc, line), b"\n");
        self.count += 1;
        self.remaining -= line.len() as u64 + 1;
        Ok(())
    }
}

pub(crate) fn prune_meta_delta(conn: &Connection, generation: u64) -> Result<()> {
    if generation == 0 {
        return Ok(());
    }
    loop {
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        ensure_deletions_published(&tx)?;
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

const MAX_DELTA_LINE: usize = 1024 * 1024;
const MAX_DELTA_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DeltaHeader {
    format_version: u8,
    pool_id: String,
    base_gen: u64,
    base_snapshot_sha256: [u8; 32],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DeltaFooter {
    end_gen: u64,
    record_count: u64,
    records_crc32: u32,
}

pub(crate) enum DeltaReadError {
    Unreadable,
    Corrupt,
    Foreign,
    Record(PoolError),
}

#[derive(Clone, Copy)]
pub(crate) enum DeltaFormat {
    Legacy,
    Verified,
}

struct MaskingReader<R> {
    inner: R,
    mask: Option<PayloadMask>,
    base: u64,
    end: u64,
    offset: u64,
    source_error: bool,
}

impl<R: Read> Read for MaskingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf).inspect_err(|error| {
            self.source_error = error.kind() != std::io::ErrorKind::Interrupted;
        })?;
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_META_DELTA, self.base, self.end, self.offset, &mut buf[..n]);
        }
        self.offset += n as u64;
        Ok(n)
    }
}

fn check_delta_line(len: usize, remaining: u64) -> Result<()> {
    if len > MAX_DELTA_LINE || len as u64 > remaining {
        return Err(PoolError::InvalidPoolState("metadata delta exceeds size limit".into()));
    }
    Ok(())
}

pub(crate) fn stream_delta(
    path: &Path,
    (base, end): (u64, u64),
    expected_pool_id: &str,
    expected_snapshot: (u64, [u8; 32]),
    mask: Option<&PayloadMask>,
    mut on_record: impl FnMut(MetaDeltaRecord) -> Result<()>,
) -> std::result::Result<DeltaFormat, DeltaReadError> {
    use DeltaReadError::{Corrupt, Foreign, Record, Unreadable};

    if !fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_file()) {
        return Err(Unreadable);
    }
    let source = MaskingReader {
        inner: BufReader::new(fs::File::open(path).map_err(|_| Unreadable)?),
        mask: mask.copied(),
        base,
        end,
        offset: 0,
        source_error: false,
    };
    let mut decoder = zstd::stream::Decoder::new(source).map_err(|_| Corrupt)?;
    decoder.window_log_max(27).map_err(|_| Corrupt)?;
    let mut reader = BufReader::new(decoder);
    let mut line = Vec::new();
    let mut remaining = MAX_DELTA_BYTES;
    let mut next_line = |line: &mut Vec<u8>| {
        line.clear();
        let limit = remaining.min(MAX_DELTA_LINE as u64) + 1;
        let n = (&mut reader).take(limit).read_until(b'\n', line).map_err(|_| {
            if reader.get_ref().get_ref().get_ref().source_error { Unreadable } else { Corrupt }
        })?;
        check_delta_line(n, remaining).map_err(|_| Corrupt)?;
        remaining -= n as u64;
        Ok(n != 0)
    };

    if !next_line(&mut line)? {
        return Err(Corrupt);
    }
    let first: serde_json::Value = serde_json::from_slice(&line).map_err(|_| Corrupt)?;
    let legacy = first.get("format_version").is_none();
    if !legacy {
        let header: DeltaHeader = serde_json::from_value(first).map_err(|_| Corrupt)?;
        if header.format_version != 2 || !line.ends_with(b"\n") {
            return Err(Corrupt);
        }
        if header.pool_id != expected_pool_id {
            return Err(Foreign);
        }
        if header.base_gen != base
            || (header.base_gen, header.base_snapshot_sha256) != expected_snapshot
            || !next_line(&mut line)?
        {
            return Err(Corrupt);
        }
    }

    let mut previous = base;
    let mut count = 0;
    let mut crc = !0;
    loop {
        let record: MetaDeltaRecord = match serde_json::from_slice(&line) {
            Ok(record) => record,
            Err(_) if !legacy => {
                let footer: DeltaFooter = serde_json::from_slice(&line).map_err(|_| Corrupt)?;
                if !line.ends_with(b"\n")
                    || footer.end_gen != end
                    || previous != end
                    || footer.record_count != count
                    || footer.records_crc32 != !crc
                    || next_line(&mut line)?
                {
                    return Err(Corrupt);
                }
                return Ok(DeltaFormat::Verified);
            }
            Err(_) => return Err(Corrupt),
        };
        if record.generation <= base || record.generation < previous || record.generation > end {
            return Err(Corrupt);
        }
        previous = record.generation;
        if !legacy {
            crc = crc32_update(crc, &line);
            count += 1;
        }
        on_record(record).map_err(Record)?;
        if !next_line(&mut line)? {
            return if legacy && previous == end { Ok(DeltaFormat::Legacy) } else { Err(Corrupt) };
        }
    }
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

fn rotate(
    conn: &Connection,
    meta_dir: &Path,
    dir: &Path,
    mask: Option<&PayloadMask>,
) -> Result<u64> {
    let mut generations = snapshots(dir)?;
    generations.retain(|(generation, path)| {
        fs::File::open(path)
            .map_err(PoolError::from)
            .and_then(|file| verify_snapshot(conn, meta_dir, *generation, file, mask))
            .is_ok()
    });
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
