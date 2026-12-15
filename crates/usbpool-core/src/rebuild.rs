use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use lru::LruCache;
use rusqlite::{ffi, params, Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::io::{append_parity_frame, rename_durable, shard_path, sync_parent};
use crate::mask::{PayloadMask, DOMAIN_META_BACKUP, DOMAIN_STRIPE};
use crate::meta::{
    add_zero_range, check_schema_version, insert, name_key, path_parts, put_extents,
    put_lost_ranges, put_zero_ranges, read_dirty_entries, read_pool_id, read_zero_ranges,
    remove_if_present, subtract_range, subtract_zero_range, truncate_zero_ranges, valid_name,
    validate_schema_version, LocalTailMeta, MetaStore, MetadataSnapshot, StripeExtent, DB_NAME,
};
use crate::meta_backup::{
    backup_generation, delta_generations, stream_delta, DeltaFormat, DeltaReadError, MetaDeltaOp,
    MetaDeltaRecord,
};
use crate::pack;
use crate::parity::{self, Group};
use crate::pool::{
    absolute_directory_path, check_meta_dir_overlap, disk_space, hold_manifest,
    load_rebuild_members, prospective_canonical_path, read_manifest, reserved, resolve_meta_dir,
    ManifestRoot, MANIFEST_NAME,
};
use crate::recovery_log::{
    scan_recovery_log_streaming, DirectoryState, FileState, Operation, Record, RenameState,
    StateChunk, StateMetadata,
};
use crate::shard_frame::{
    check_frame_pool, pool_fingerprint, scan_shard_file_with_config, verify_extent_frame,
    CountedReader, FileHint, PoolFingerprint, ScannedStripe,
    STRIPE_HEADER_LEN,
};
use crate::stage::StripeKey;
use crate::tail::{self, TailReadBytes, TailVerifyOutcome};
use crate::{
    FileEntry, FileTier, NodeKind, PoolError, PoolManifest, RaidMode, Result, StoredCodec,
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub enum LostRangeKind {
    #[default]
    Missing,
    StaleUsbAvailable,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct LostRange {
    pub file_id: u64,
    pub path: String,
    pub offset: u64,
    pub len: u64,
    pub kind: LostRangeKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum FileRecoveryStatus {
    Recovered,
    PartialLoss,
    StaleOnly,
    Unverifiable,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct FileRecoveryReport {
    pub file_id: u64,
    pub path: String,
    pub size: u64,
    pub status: FileRecoveryStatus,
    pub evidence_gen: Option<u64>,
    pub lost_bytes: Option<u64>,
    pub lost_ranges: Vec<LostRange>,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct RebuildReport {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub v5: Option<crate::commit_v5::VerificationReport>,
    pub dry_run: bool,
    pub estimated_meta_bytes: u64,
    pub estimated_parity_bytes: u64,
    pub preserved_backup_dir: Option<PathBuf>,
    pub used_backup_gen: Option<u64>,
    pub recovered_files: u64,
    pub partial_files: u64,
    pub stale_only_files: u64,
    pub unverifiable_files: u64,
    pub missing_members: Vec<u32>,
    pub lost_bytes: u64,
    pub loss_bytes_unknown: bool,
    pub lost_ranges: Vec<LostRange>,
    pub file_reports: Vec<FileRecoveryReport>,
    pub unprotected_stripes: u64,
    pub regenerated_parity_groups: u64,
    pub unrecoverable_files: u64,
    pub recovered_packs: u64,
    pub recovered_stripes: u64,
    pub skipped_corrupt: u64,
    pub skipped_foreign_deltas: Vec<PathBuf>,
    pub unverified_legacy_deltas: Vec<PathBuf>,
    pub warnings: Vec<String>,
    pub local_tail_io_errors: u64,
    pub unreadable_member_files: u64,
    pub unreadable_members: Vec<u32>,
}

#[derive(Clone, Debug, Default)]
pub struct RebuildOptions {
    pub force: bool,
    pub dry_run: bool,
}

impl RebuildReport {
    /// Serialize this report to a JSON writer.
    pub fn write_json(&self, writer: impl io::Write) -> serde_json::Result<()> {
        serde_json::to_writer(writer, self)
    }

    fn record_unreadable_member_file(&mut self, member_id: u32) {
        self.unreadable_member_files += 1;
        if let Err(index) = self.unreadable_members.binary_search(&member_id) {
            self.unreadable_members.insert(index, member_id);
        }
    }
}

/// Reconstruct metadata from offline pool members. When using a new metadata directory,
/// pass it as the metadata override when opening the pool.
pub fn rebuild_meta_from_members(
    roots: &[PathBuf],
    meta_dir: &Path,
    force: bool,
) -> Result<RebuildReport> {
    rebuild_meta_with_options(
        roots,
        meta_dir,
        RebuildOptions {
            force,
            dry_run: false,
        },
    )
}

/// Analyze an offline pool and, unless previewing, publish the rebuilt metadata.
pub fn rebuild_meta_with_options(
    roots: &[PathBuf],
    meta_dir: &Path,
    options: RebuildOptions,
) -> Result<RebuildReport> {
    rebuild_with_space(roots, meta_dir, options, disk_space)
}

fn rebuild_with_space(
    roots: &[PathBuf],
    meta_dir: &Path,
    options: RebuildOptions,
    measure: impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> Result<RebuildReport> {
    rebuild_with_io_stats(roots, meta_dir, options, measure, &mut RebuildIoStats::default())
}

// Shard I/O only. Backup, log, pack and parity files use separate paths.
#[derive(Default, Debug)]
struct RebuildIoStats {
    file_opens: u64,
    usb_bytes_read: u64,
    read_calls: u64,
    verified_extents_reused: u64,
}

fn rebuild_with_io_stats(
    roots: &[PathBuf],
    meta_dir: &Path,
    options: RebuildOptions,
    measure: impl Fn(&Path) -> io::Result<(u64, u64)>,
    io_stats: &mut RebuildIoStats,
) -> Result<RebuildReport> {
    let (members, roots) = load_rebuild_members(roots)?;
    if members[0].0.format_version == crate::config::FORMAT_VERSION_V5 {
        return crate::commit_v5::rebuild(&roots, meta_dir, options.dry_run);
    }
    let mut locks = Vec::with_capacity(members.len());
    for (manifest, root) in &members {
        let lock = hold_manifest(&root.join(MANIFEST_NAME))?;
        if read_manifest(&lock)? != *manifest {
            return Err(PoolError::MemberMismatch(
                "member changed during rebuild".into(),
            ));
        }
        locks.push(lock);
    }
    let mut settings = members[0].0.clone();
    let mask = settings
        .payload_mask_key
        .as_deref()
        .map(PayloadMask::from_hex)
        .transpose()?;
    let mut report = RebuildReport {
        dry_run: options.dry_run,
        ..Default::default()
    };
    let absolute = absolute_directory_path(meta_dir)?;
    let prospective = prospective_canonical_path(&absolute)?;
    check_meta_dir_overlap(&prospective, &roots)?;
    let meta_dir = if options.dry_run {
        prospective
    } else {
        fs::create_dir_all(&absolute)?;
        resolve_meta_dir(&absolute, &roots)?
    };
    let _target_lock = if options.dry_run {
        None
    } else {
        Some(lock_rebuild_target(&meta_dir)?)
    };
    let target = meta_dir.join(DB_NAME);
    let scratch_parent = if options.dry_run {
        std::env::temp_dir()
    } else {
        meta_dir.clone()
    };
    let original = check_rebuild_target(
        &target,
        (options.force || options.dry_run).then_some(settings.pool_id.as_str()),
        settings.stripe_size,
    )?;
    if !options.force && !options.dry_run && target.try_exists()? {
        return Err(PoolError::AlreadyExists);
    }
    let mut scan = Scan::default();
    scan_recovery_records(&mut scan, &members, mask, &mut report)?;
    settings.meta_dir = meta_dir.clone();
    let scratch = if options.dry_run {
        Scratch::create(&scratch_parent, "usbpool-rebuild-dryrun-")?
    } else {
        Scratch::create(&meta_dir, ".rebuild-")?
    };
    let (mut meta, snapshot_sha256) = restore_backup(&scratch.0, &members, &settings, mask, &mut report, &measure)?;
    let delta = restore_delta(&mut meta, &members, &settings, mask.as_ref(), snapshot_sha256, &mut report)?;
    scan_members(&mut scan, &members, &settings, mask, &mut report, io_stats)?;
    merge(
        &mut meta,
        &members,
        &settings,
        scan,
        &delta,
        &original.tails,
        mask,
        &mut report,
        &measure,
        io_stats,
    )?;
    meta.sync()?;
    drop(meta);

    let rebuilt = scratch.0.join(DB_NAME);
    fs::OpenOptions::new()
        .write(true)
        .open(&rebuilt)?
        .sync_all()?;
    report.estimated_meta_bytes = rebuilt.metadata()?.len();
    if options.dry_run {
        return Ok(report);
    }
    if !options.force && target.try_exists()? {
        return Err(PoolError::AlreadyExists);
    }
    if options.force {
        report.preserved_backup_dir = preserve_original(
            &meta_dir,
            original.pool_id,
            report.estimated_meta_bytes,
            &measure,
        )?;
    }
    let mut displaced = Scratch::create(&meta_dir, ".rebuild-sidecars-")?;
    replace_artifacts(&meta_dir, &mut displaced, &DB_FILES[1..], None, || {
        if options.force || cfg!(windows) {
            rename_durable(&rebuilt, &target, options.force)
        } else {
            // Atomically publish only if the target is still vacant.
            fs::hard_link(&rebuilt, &target)
        }
    })?;
    sync_parent(&target)?;
    Ok(report)
}

struct Scratch(PathBuf);

impl Scratch {
    fn create(parent: &Path, prefix: &str) -> io::Result<Self> {
        let path = parent.join(format!("{prefix}{}", Uuid::new_v4()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

const DB_FILES: [&str; 4] = [DB_NAME, "meta.db-wal", "meta.db-shm", "meta.db-journal"];
const META_ARTIFACTS: [&str; 6] = [
    DB_NAME,
    "meta.db-wal",
    "meta.db-shm",
    "meta.db-journal",
    "stage",
    "tails",
];
const PRESERVATION_MANIFEST: &str = "preservation.json";
const BACKUP_BUFFER: usize = 64 * 1024;
const MAX_DECODED_BACKUP: u64 = 64 * 1024 * 1024 * 1024;

#[derive(Default)]
struct RebuildTarget {
    pool_id: Option<String>,
    tails: HashMap<u64, Option<LocalTailMeta>>,
}

fn check_rebuild_target(
    target: &Path,
    expected_pool_id: Option<&str>,
    stripe_size: usize,
) -> Result<RebuildTarget> {
    let Some(info) = artifact(target)? else {
        return Ok(RebuildTarget::default());
    };
    if !info.is_file() {
        return Err(PoolError::InvalidPoolState(format!(
            "metadata DB is not a file: {}",
            target.display()
        )));
    }
    let meta_dir = target.parent().unwrap();
    if expected_pool_id.is_some()
        || meta_dir.join("meta.db-wal").try_exists()?
        || meta_dir.join("meta.db-journal").try_exists()?
    {
        // SQLite can recover a hot journal and consult committed WAL frames on this copy.
        let snapshot = MetadataSnapshot::copy(target)?;
        let conn = Connection::open_with_flags(&snapshot.0, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        let pool_id = if let Some(expected) = expected_pool_id {
            match read_pool_id(&conn) {
                Ok(observed) if observed != expected => {
                    return Err(PoolError::MemberMismatch(format!(
                        "metadata DB at {} belongs to pool_id {observed}, expected pool_id {expected}",
                        target.display()
                    )));
                }
                Ok(observed) => Some(observed),
                Err(err) if corrupt_sqlite(&err) || info.len() == 0 => None,
                Err(err) => return Err(err.into()),
            }
        } else {
            None
        };
        match check_schema_version(&conn) {
            Ok(_) => (),
            Err(PoolError::Sqlite(err)) if corrupt_sqlite(&err) => (),
            Err(err) => return Err(err),
        }
        let tails = if pool_id.is_some() {
            match read_target_tails(&conn, stripe_size) {
                Ok(tails) => tails,
                Err(ref error) if corrupt_sqlite(error) => HashMap::new(),
                Err(error) => return Err(error.into()),
            }
        } else {
            HashMap::new()
        };
        return Ok(RebuildTarget { pool_id, tails });
    }

    // Without a journal, the SQLite header contains the effective user_version.
    // Reading it directly avoids creating WAL sidecars on the original.
    let mut header = [0; 100];
    match File::open(target)?.read_exact(&mut header) {
        Ok(()) if header.starts_with(b"SQLite format 3\0") => {
            validate_schema_version(i32::from_be_bytes(pack::field(&header, 60)))?;
        }
        Ok(()) => (),
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => (),
        Err(err) => return Err(err.into()),
    }
    Ok(RebuildTarget::default())
}

fn read_target_tails(
    conn: &Connection,
    stripe_size: usize,
) -> rusqlite::Result<HashMap<u64, Option<LocalTailMeta>>> {
    let has_tail_index: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'local_tails')",
        [],
        |row| row.get(0),
    )?;
    let sql = if has_tail_index {
        "SELECT n.id, t.file_offset, t.tail_len, t.write_gen, t.crc32
         FROM nodes n LEFT JOIN local_tails t ON n.id = t.file_id
         WHERE n.kind = 0 AND n.size % ?1 != 0"
    } else {
        "SELECT id, NULL, NULL, NULL, NULL FROM nodes WHERE kind = 0 AND size % ?1 != 0"
    };
    let mut query = conn.prepare(sql)?;
    let rows = query.query_map([stripe_size], |row| {
        let meta = read_tail_meta(row, 1)?;
        Ok((row.get(0)?, meta))
    })?;
    rows.collect()
}

fn read_tail_meta(row: &rusqlite::Row<'_>, start: usize) -> rusqlite::Result<Option<LocalTailMeta>> {
    let Some(file_offset) = row.get(start)? else {
        return Ok(None);
    };
    Ok(Some(LocalTailMeta {
        file_offset,
        tail_len: row.get(start + 1)?,
        write_gen: row.get(start + 2)?,
        crc32: row.get(start + 3)?,
    }))
}


fn lock_rebuild_target(meta_dir: &Path) -> io::Result<File> {
    // A persistent lock alongside the target keeps its file set unchanged on failure.
    let mut name = meta_dir.file_name().unwrap_or_default().to_os_string();
    name.push(".usbpool-rebuild.lock");
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(meta_dir.with_file_name(name))?;
    lock.try_lock()?;
    Ok(lock)
}

struct MaskedReader<R: Read> {
    inner: R,
    mask: Option<PayloadMask>,
    gen: u64,
    offset: u64,
    source_error: bool,
    hash: PreservationSha256,
}

impl<R: Read> Read for MaskedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf).inspect_err(|err| {
            self.source_error = err.kind() != io::ErrorKind::Interrupted;
        })?;
        self.hash.update(&buf[..n]);
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_META_BACKUP, self.gen, 0, self.offset, &mut buf[..n]);
        }
        self.offset += n as u64;
        Ok(n)
    }
}

fn storage_full(cause: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> PoolError {
    io::Error::new(io::ErrorKind::StorageFull, cause).into()
}

enum MemberBackup<T> {
    Valid(T),
    Unreadable,
    Corrupt,
}

fn member_backup_paths(root: &Path) -> io::Result<Vec<PathBuf>> {
    match fs::read_dir(root.join("meta_backups")) {
        Ok(entries) => entries.map(|entry| entry.map(|entry| entry.path())).collect(),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

fn is_regular_backup_file(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|info| info.is_file())
}

fn decode_backup(
    source: impl Read,
    db: &Path,
    mask: Option<PayloadMask>,
    gen: u64,
    limit: u64,
) -> Result<MemberBackup<[u8; 32]>> {
    let source = MaskedReader {
        inner: BufReader::with_capacity(BACKUP_BUFFER, source),
        mask,
        gen,
        offset: 0,
        source_error: false,
        hash: PreservationSha256::new(),
    };
    let mut decoder = zstd::stream::read::Decoder::new(source)?;
    decoder.window_log_max(27)?;
    let mut file = File::create(db)?;
    let mut buf = [0; BACKUP_BUFFER];
    let mut written = 0;
    loop {
        let n = match decoder.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) if decoder.get_ref().get_ref().source_error => {
                return Ok(MemberBackup::Unreadable);
            }
            Err(_) => return Ok(MemberBackup::Corrupt),
        };
        written += n as u64;
        if written > limit {
            return Err(storage_full(
                "metadata backup exceeds the temporary decode space limit",
            ));
        }
        file.write_all(&buf[..n])?;
    }
    file.sync_all()?;
    Ok(MemberBackup::Valid(decoder.finish().into_inner().hash.finish()))
}

pub(crate) fn verify_snapshot_database(
    source: impl Read,
    meta_dir: &Path,
    mask: Option<PayloadMask>,
    generation: u64,
    pool_id: &str,
    retired_member: Option<u32>,
) -> Result<[u8; 32]> {
    let scratch = Scratch::create(meta_dir, "verify-snapshot-")?;
    let (_, available) = disk_space(&scratch.0)?;
    let decoded = decode_backup(
        source,
        &scratch.0.join(DB_NAME),
        mask,
        generation,
        available.min(MAX_DECODED_BACKUP),
    )?;
    let MemberBackup::Valid(hash) = decoded else {
        return Err(PoolError::InvalidPoolState(
            "unable to decode metadata snapshot".into(),
        ));
    };
    let meta = MetaStore::open(&scratch.0, pool_id)?;
    if meta.generation() as u64 != generation {
        return Err(PoolError::InvalidPoolState(
            "metadata snapshot generation mismatch".into(),
        ));
    }
    if let Some(id) = retired_member {
        if meta.members()?.iter().any(|member| member.member_id == id) {
            return Err(PoolError::InvalidPoolState(format!(
                "metadata snapshot still includes retired member {id}"
            )));
        }
    }
    Ok(hash)
}

fn restore_backup(
    scratch: &Path,
    members: &[ManifestRoot],
    settings: &PoolManifest,
    mask: Option<PayloadMask>,
    report: &mut RebuildReport,
    measure: &impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> Result<(MetaStore, Option<[u8; 32]>)> {
    let mut backups = Vec::new();
    for (member, root) in members {
        for path in member_backup_paths(root)? {
            if let Some(gen) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(backup_generation)
            {
                backups.push((gen, member.member_id, path));
            }
        }
    }
    backups.sort_unstable_by(|a, b| (b.0, &b.2).cmp(&(a.0, &a.2)));
    let db = scratch.join(DB_NAME);
    for (gen, member_id, path) in backups {
        let restored = (|| -> Result<MemberBackup<(MetaStore, [u8; 32])>> {
            if gen >= i64::MAX as u64 {
                return Ok(MemberBackup::Corrupt);
            }
            if !is_regular_backup_file(&path) {
                return Ok(MemberBackup::Unreadable);
            }
            let Ok(source) = File::open(&path) else {
                return Ok(MemberBackup::Unreadable);
            };
            let (_, avail) = measure(scratch)?;
            let hash = match decode_backup(source, &db, mask, gen, avail.min(MAX_DECODED_BACKUP))? {
                MemberBackup::Unreadable => return Ok(MemberBackup::Unreadable),
                MemberBackup::Corrupt => return Ok(MemberBackup::Corrupt),
                MemberBackup::Valid(hash) => hash,
            };
            match MetaStore::open(scratch, &settings.pool_id) {
                Ok(meta) if meta.generation() as u64 == gen => Ok(MemberBackup::Valid((meta, hash))),
                Ok(_) => Ok(MemberBackup::Corrupt),
                Err(PoolError::Sqlite(err))
                    if err.sqlite_error_code() == Some(ErrorCode::DiskFull) =>
                {
                    Err(storage_full("not enough temporary space to open restored metadata"))
                }
                Err(err) if invalid_backup(&err) => Ok(MemberBackup::Corrupt),
                Err(err) => Err(err),
            }
        })();
        if let Ok(MemberBackup::Valid((meta, hash))) = restored {
            report.used_backup_gen = Some(gen);
            return Ok((meta, Some(hash)));
        }
        let cleanup = DB_FILES
            .into_iter()
            .try_for_each(|name| remove_if_present(&scratch.join(name)));
        let restored = restored?;
        cleanup?;
        match restored {
            MemberBackup::Unreadable => report.record_unreadable_member_file(member_id),
            MemberBackup::Corrupt => report.skipped_corrupt += 1,
            MemberBackup::Valid(_) => unreachable!(),
        }
    }
    Ok((MetaStore::initialize(scratch, settings, 0)?, None))
}

fn corrupt_sqlite(err: &rusqlite::Error) -> bool {
    matches!(
        err.sqlite_error_code(),
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase)
    )
}

fn invalid_backup(err: &PoolError) -> bool {
    match err {
        PoolError::MemberMismatch(_) | PoolError::InvalidPoolState(_) | PoolError::Json(_) => true,
        PoolError::Sqlite(err) => {
            corrupt_sqlite(err)
                || matches!(err.sqlite_error_code(), Some(ErrorCode::Unknown))
                || matches!(
                    err,
                    rusqlite::Error::QueryReturnedNoRows
                        | rusqlite::Error::InvalidColumnType(..)
                        | rusqlite::Error::IntegralValueOutOfRange(..)
                )
        }
        _ => false,
    }
}

fn artifact(path: &Path) -> io::Result<Option<fs::Metadata>> {
    let info = match fs::symlink_metadata(path) {
        Ok(info) => info,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if info.file_attributes() & 0x400 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata artifact is a reparse point",
            ));
        }
    }
    if !info.is_file() && !info.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsupported metadata artifact",
        ));
    }
    Ok(Some(info))
}

fn visit_artifact(source: &Path, dest: Option<&Path>) -> io::Result<u64> {
    let Some(info) = artifact(source)? else {
        return Ok(0);
    };
    if info.is_file() {
        if let Some(dest) = dest {
            let mut out = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(dest)?;
            io::copy(&mut File::open(source)?, &mut out)?;
            out.sync_all()?;
        }
        return Ok(info.len());
    }
    if let Some(dest) = dest {
        fs::create_dir(dest)?;
    }
    let mut size = 0u64;
    for child in fs::read_dir(source)? {
        let child = child?;
        let dest_child = dest.map(|dir| dir.join(child.file_name()));
        size = size.saturating_add(visit_artifact(&child.path(), dest_child.as_deref())?);
    }
    if let Some(dest) = dest {
        sync_parent(&dest.join(DB_NAME))?;
    }
    Ok(size)
}

fn copy_artifacts(source: &Path, dest: &Path, names: &[&str]) -> io::Result<()> {
    for name in names {
        visit_artifact(&source.join(name), Some(&dest.join(name)))?;
    }
    sync_parent(&dest.join(DB_NAME))
}

fn sqlite_snapshot(source: &Path, dest: &Path) -> rusqlite::Result<()> {
    let open_source = || Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY);
    let check = |conn: &Connection| {
        conn.query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0))
    };
    let mut source_conn = open_source()?;
    let status = match check(&source_conn) {
        Err(rusqlite::Error::SqliteFailure(err, _))
            if err.extended_code == ffi::SQLITE_READONLY_ROLLBACK =>
        {
            // Only the temporary copy can need rollback of a hot journal.
            drop(source_conn);
            let recovery = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            check(&recovery)?;
            recovery.close().map_err(|(_, err)| err)?;
            source_conn = open_source()?;
            check(&source_conn)?
        }
        status => status?,
    };
    if status != "ok" {
        return Err(rusqlite::Error::SqliteFailure(
            ffi::Error::new(ffi::SQLITE_CORRUPT),
            Some(status),
        ));
    }
    let dest = Connection::open(dest)?;
    // SAFETY: Both connections stay alive on this thread, and no other call
    // uses the destination until the backup handle is released.
    unsafe {
        let handle = ffi::sqlite3_backup_init(
            dest.handle(),
            c"main".as_ptr(),
            source_conn.handle(),
            c"main".as_ptr(),
        );
        if handle.is_null() {
            return Err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::sqlite3_errcode(dest.handle())),
                None,
            ));
        }
        let mut rc = ffi::sqlite3_backup_step(handle, 128);
        while rc == ffi::SQLITE_OK {
            rc = ffi::sqlite3_backup_step(handle, 128);
        }
        let finish = ffi::sqlite3_backup_finish(handle);
        let rc = if rc == ffi::SQLITE_DONE { finish } else { rc };
        if rc != ffi::SQLITE_OK {
            return Err(rusqlite::Error::SqliteFailure(ffi::Error::new(rc), None));
        }
    }
    dest.close().map_err(|(_, err)| err)
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum PreservationMode {
    SqliteSnapshot,
    RawCorruptFiles,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PreservationManifest {
    #[serde(default = "legacy_preservation_version")]
    version: u32,
    mode: PreservationMode,
    pool_id: Option<String>,
    artifacts: Option<Vec<PreservedArtifact>>,
}

fn legacy_preservation_version() -> u32 {
    1
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ArtifactKind {
    File,
    Directory,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct PreservedArtifact {
    rel_path: String,
    kind: ArtifactKind,
    size: u64,
    sha256: String,
}

fn preserved_artifacts(root: &Path) -> io::Result<Vec<PreservedArtifact>> {
    fn visit(
        root: &Path,
        path: &Path,
        buffer: &mut [u8],
        artifacts: &mut Vec<PreservedArtifact>,
    ) -> io::Result<()> {
        let info = artifact(path)?.ok_or(io::ErrorKind::NotFound)?;
        // Use portable separators. Manifest paths are compared as strings and never opened.
        let rel_path = path
            .strip_prefix(root)
            .unwrap()
            .components()
            .map(|part| match part {
                Component::Normal(name) => name.to_str().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 artifact name")
                }),
                _ => unreachable!("artifact outside preservation directory"),
            })
            .collect::<io::Result<Vec<_>>>()?
            .join("/");
        let mut hash = PreservationSha256::new();
        let (kind, size) = if info.is_dir() {
            for child in fs::read_dir(path)? {
                visit(root, &child?.path(), buffer, artifacts)?;
            }
            (ArtifactKind::Directory, 0)
        } else {
            let mut file = File::open(path)?;
            let mut size = 0;
            loop {
                let read = file.read(buffer)?;
                if read == 0 {
                    break;
                }
                hash.update(&buffer[..read]);
                size += read as u64;
            }
            (ArtifactKind::File, size)
        };
        let sha256 = hash
            .finish()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        artifacts.push(PreservedArtifact {
            rel_path,
            kind,
            size,
            sha256,
        });
        Ok(())
    }

    let mut artifacts = Vec::new();
    let mut buffer = vec![0; BACKUP_BUFFER];
    for name in META_ARTIFACTS {
        let path = root.join(name);
        if let Some(info) = artifact(&path)? {
            if info.is_dir() != matches!(name, "stage" | "tails") {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected metadata artifact type: {name}"),
                ));
            }
            visit(root, &path, &mut buffer, &mut artifacts)?;
        }
    }
    artifacts.sort_unstable_by(|a, b| a.rel_path.cmp(&b.rel_path));
    Ok(artifacts)
}

fn preserve_original(
    meta_dir: &Path,
    pool_id: Option<String>,
    rebuilt_size: u64,
    measure: &impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> Result<Option<PathBuf>> {
    let mut needed = rebuilt_size;
    let mut present = false;
    for name in META_ARTIFACTS {
        let path = meta_dir.join(name);
        if let Some(info) = artifact(&path)? {
            if info.is_dir() != matches!(name, "stage" | "tails") {
                return Err(PoolError::InvalidPoolState(format!(
                    "unexpected metadata artifact type: {name}"
                )));
            }
            present = true;
            needed = needed.saturating_add(visit_artifact(&path, None)?);
        }
    }
    if !present {
        return Ok(None);
    }
    if measure(meta_dir)?.1 < needed {
        return Err(storage_full(
            "not enough space to preserve original metadata and publish rebuilt metadata",
        ));
    }
    let backups = meta_dir.join("rebuild_backups");
    match artifact(&backups)? {
        None => fs::create_dir(&backups)?,
        Some(info) if info.is_dir() => (),
        Some(_) => {
            return Err(PoolError::InvalidPoolState(
                "rebuild_backups is not a directory".into(),
            ))
        }
    }
    let staging = Scratch::create(&backups, ".tmp-")?;
    let mut mode = PreservationMode::RawCorruptFiles;
    if artifact(&meta_dir.join(DB_NAME))?.is_some_and(|info| info.len() > 0) {
        // Read-only SQLite can create or update WAL sidecars. Work against a
        // private copy of the offline file set to leave the source byte-exact.
        let source = Scratch::create(&staging.0, ".sqlite-source-")?;
        copy_artifacts(meta_dir, &source.0, &DB_FILES)?;
        let snapshot = staging.0.join(DB_NAME);
        let result = sqlite_snapshot(&source.0.join(DB_NAME), &snapshot);
        fs::remove_dir_all(&source.0)?;
        match result {
            Ok(()) => {
                fs::OpenOptions::new()
                    .write(true)
                    .open(snapshot)?
                    .sync_all()?;
                mode = PreservationMode::SqliteSnapshot;
            }
            Err(err) if corrupt_sqlite(&err) => {
                for name in DB_FILES {
                    remove_if_present(&staging.0.join(name))?;
                }
            }
            Err(err) if err.sqlite_error_code() == Some(ErrorCode::DiskFull) => {
                return Err(storage_full(
                    "not enough space for the original metadata snapshot",
                ));
            }
            Err(err) => return Err(err.into()),
        }
    }
    let names = if mode == PreservationMode::SqliteSnapshot {
        &META_ARTIFACTS[4..]
    } else {
        &META_ARTIFACTS[..]
    };
    copy_artifacts(meta_dir, &staging.0, names)?;
    let record = PreservationManifest {
        version: 2,
        mode,
        pool_id,
        artifacts: Some(preserved_artifacts(&staging.0)?),
    };
    let mut manifest = File::create(staging.0.join(PRESERVATION_MANIFEST))?;
    serde_json::to_writer(&mut manifest, &record)?;
    writeln!(manifest)?;
    manifest.sync_all()?;
    drop(manifest);
    sync_parent(&staging.0.join(DB_NAME))?;
    sync_parent(&backups)?;
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let published = backups.join(format!("backup-{timestamp}-{}", Uuid::new_v4()));
    rename_durable(&staging.0, &published, false)?;
    sync_parent(&published)?;
    Ok(Some(published))
}

fn replace_artifacts(
    meta_dir: &Path,
    displaced: &mut Scratch,
    names: &[&str],
    replacement: Option<&Path>,
    publish: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let mut saved = Vec::new();
    let mut installed = Vec::new();
    let result = (|| {
        for &name in names {
            let path = meta_dir.join(name);
            if artifact(&path)?.is_some() {
                rename_durable(&path, &displaced.0.join(name), false)?;
                saved.push(name);
            }
        }
        if let Some(replacement) = replacement {
            for &name in names {
                let path = replacement.join(name);
                if path.try_exists()? {
                    rename_durable(&path, &meta_dir.join(name), false)?;
                    installed.push(name);
                }
            }
        }
        publish()
    })();
    if let Err(error) = result {
        let mut rollback_error = None;
        if let Some(replacement) = replacement {
            for name in installed.into_iter().rev() {
                if let Err(err) =
                    rename_durable(&meta_dir.join(name), &replacement.join(name), false)
                {
                    rollback_error = Some(err);
                }
            }
        }
        for name in saved.into_iter().rev() {
            if let Err(err) = rename_durable(&displaced.0.join(name), &meta_dir.join(name), false) {
                rollback_error = Some(err);
            }
        }
        if let Err(err) = sync_parent(&meta_dir.join(DB_NAME)) {
            rollback_error = Some(err);
        }
        if let Some(rollback_error) = rollback_error {
            let retained = std::mem::take(&mut displaced.0);
            return Err(io::Error::other(format!(
                "{error}; rollback failed ({rollback_error}), retained originals at {}",
                retained.display()
            )));
        }
        return Err(error);
    }
    Ok(())
}

/// Restore a preserved metadata file set with the pool offline.
pub fn restore_preserved_meta_backup(preserved_dir: &Path, meta_dir: &Path) -> Result<()> {
    if crate::commit_v5::has_local_index(meta_dir)? {
        return Err(PoolError::UnsupportedV5Operation("restore legacy metadata backup"));
    }
    let preserved_dir = fs::canonicalize(preserved_dir)?;
    let meta_dir = fs::canonicalize(meta_dir)?;
    let manifest_path = preserved_dir.join(PRESERVATION_MANIFEST);
    if preserved_dir == meta_dir || !artifact(&manifest_path)?.is_some_and(|info| info.is_file()) {
        return Err(PoolError::InvalidPath);
    }
    let manifest: PreservationManifest =
        serde_json::from_reader(BufReader::new(File::open(manifest_path)?))?;
    let mut expected = match (manifest.version, manifest.artifacts) {
        (1, None) if manifest.pool_id.is_none() => None,
        (2, Some(artifacts)) => Some(artifacts),
        _ => {
            return Err(PoolError::InvalidPoolState(format!(
                "invalid preservation manifest for version {}",
                manifest.version
            )));
        }
    };
    let _target_lock = lock_rebuild_target(&meta_dir)?;
    let replacement = Scratch::create(&meta_dir, ".rebuild-restore-")?;
    copy_artifacts(&preserved_dir, &replacement.0, &META_ARTIFACTS)?;
    if let Some(expected) = &mut expected {
        let actual = preserved_artifacts(&replacement.0)?;
        expected.sort_unstable_by(|a, b| a.rel_path.cmp(&b.rel_path));
        for entry in expected.iter() {
            if actual
                .binary_search_by(|candidate| candidate.rel_path.cmp(&entry.rel_path))
                .is_err()
            {
                return Err(PoolError::InvalidPoolState(format!(
                    "preserved artifact is missing: {}",
                    entry.rel_path
                )));
            }
        }
        if expected.len() != actual.len()
            || expected
                .windows(2)
                .any(|pair| pair[0].rel_path == pair[1].rel_path)
        {
            return Err(PoolError::InvalidPoolState(
                "preserved artifact list does not match the manifest".into(),
            ));
        }
        for (expected, actual) in expected.iter().zip(&actual) {
            if expected != actual {
                return Err(PoolError::InvalidPoolState(format!(
                    "preserved artifact does not match the manifest: {}",
                    expected.rel_path
                )));
            }
        }
        for entry in fs::read_dir(&preserved_dir)? {
            let name = entry?.file_name();
            if name != PRESERVATION_MANIFEST
                && !META_ARTIFACTS.iter().any(|artifact| name == *artifact)
            {
                return Err(PoolError::InvalidPoolState(format!(
                    "unexpected artifact in preserved backup: {}",
                    name.to_string_lossy()
                )));
            }
        }
    }
    if fs::read_dir(&replacement.0)?.next().transpose()?.is_none() {
        return Err(PoolError::InvalidPoolState(
            "preserved backup has no artifacts".into(),
        ));
    }
    if manifest.mode == PreservationMode::SqliteSnapshot {
        validate_preserved_snapshot(&replacement.0, manifest.pool_id.as_deref())?;
    }
    let mut displaced = Scratch::create(&meta_dir, ".rebuild-previous-")?;
    replace_artifacts(
        &meta_dir,
        &mut displaced,
        &META_ARTIFACTS,
        Some(&replacement.0),
        || sync_parent(&meta_dir.join(DB_NAME)),
    )?;
    Ok(())
}

fn validate_preserved_snapshot(root: &Path, pool_id: Option<&str>) -> Result<()> {
    let db = root.join(DB_NAME);
    if !artifact(&db)?.is_some_and(|info| info.is_file() && info.len() > 0) {
        return Err(PoolError::InvalidPoolState(
            "preserved SQLite snapshot requires meta.db".into(),
        ));
    }
    for name in &DB_FILES[1..] {
        if artifact(&root.join(name))?.is_some() {
            return Err(PoolError::InvalidPoolState(format!(
                "unexpected sidecar in preserved SQLite snapshot: {name}"
            )));
        }
    }
    let conn = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let status: String = conn.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
    if status != "ok" {
        return Err(PoolError::InvalidPoolState(format!(
            "preserved SQLite snapshot failed integrity_check: {status}"
        )));
    }
    if let Some(expected) = pool_id {
        let observed = read_pool_id(&conn)?;
        if observed != expected {
            return Err(PoolError::InvalidPoolState(format!(
                "preserved SQLite snapshot has pool_id {observed}, expected {expected}"
            )));
        }
    }
    conn.close().map_err(|(_, err)| err)?;
    // Read-only SQLite may create sidecars while checking a database in WAL mode.
    for name in &DB_FILES[1..] {
        remove_if_present(&root.join(name))?;
    }
    Ok(())
}

// The core crypto module's SHA-256 is private to its authentication code.
pub(crate) struct PreservationSha256 {
    state: [u32; 8],
    pending: [u8; 64],
    len: u64,
}

impl PreservationSha256 {
    pub(crate) fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            pending: [0; 64],
            len: 0,
        }
    }

    pub(crate) fn update(&mut self, mut data: &[u8]) {
        let used = (self.len % 64) as usize;
        self.len = self.len.wrapping_add(data.len() as u64);
        if used != 0 {
            let count = data.len().min(64 - used);
            self.pending[used..used + count].copy_from_slice(&data[..count]);
            if used + count < 64 {
                return;
            }
            Self::compress(&mut self.state, &self.pending);
            data = &data[count..];
        }
        let (blocks, remainder) = data.as_chunks();
        for block in blocks {
            Self::compress(&mut self.state, block);
        }
        self.pending[..remainder.len()].copy_from_slice(remainder);
    }

    pub(crate) fn finish(mut self) -> [u8; 32] {
        let bit_len = self.len.wrapping_mul(8);
        let used = (self.len % 64) as usize;
        let mut padding = [0; 64];
        padding[0] = 0x80;
        let count = if used < 56 { 56 - used } else { 120 - used };
        self.update(&padding[..count]);
        self.update(&bit_len.to_be_bytes());
        let mut output = [0; 32];
        for (word, bytes) in self.state.into_iter().zip(output.as_chunks_mut::<4>().0) {
            *bytes = word.to_be_bytes();
        }
        output
    }

    fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
        const K: [u32; 64] = [
            0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
            0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
            0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
            0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
            0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
            0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
            0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
            0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
            0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
            0xc67178f2,
        ];
        let mut schedule = [0_u32; 64];
        for (word, bytes) in schedule.iter_mut().zip(block.as_chunks().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        for i in 16..64 {
            let x = schedule[i - 15];
            let y = schedule[i - 2];
            let sigma0 = x.rotate_right(7) ^ x.rotate_right(18) ^ (x >> 3);
            let sigma1 = y.rotate_right(17) ^ y.rotate_right(19) ^ (y >> 10);
            schedule[i] = schedule[i - 16]
                .wrapping_add(sigma0)
                .wrapping_add(schedule[i - 7])
                .wrapping_add(sigma1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
        for (constant, word) in K.into_iter().zip(schedule) {
            let choose = (e & f) ^ (!e & g);
            let sum_e = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let first = h
                .wrapping_add(sum_e)
                .wrapping_add(choose)
                .wrapping_add(constant)
                .wrapping_add(word);
            let majority = (a & b) ^ (a & c) ^ (b & c);
            let sum_a = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(first);
            d = c;
            c = b;
            b = a;
            a = first.wrapping_add(sum_a.wrapping_add(majority));
        }
        for (word, value) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *word = word.wrapping_add(value);
        }
    }
}

#[derive(Default)]
struct DeltaReplay {
    deleted: HashSet<u64>,
    files: HashMap<u64, DeltaFile>,
    path_generations: HashMap<u64, u64>,
    directory_moves: HashMap<u64, u64>,
    next_write_gen: u64,
}

#[derive(Default)]
struct DeltaFile {
    size: u64,
    next_write_gen: u64,
    shrinks: Vec<(u64, u64)>,
}

#[derive(Debug, thiserror::Error)]
#[error("delta replay ({stage}): {source}")]
struct DeltaTargetError {
    stage: &'static str,
    source: PoolError,
}

fn delta_target_error(stage: &'static str, source: impl Into<PoolError>) -> PoolError {
    let source = source.into();
    let cause = DeltaTargetError { stage, source };
    match &cause.source {
        PoolError::Sqlite(err) if err.sqlite_error_code() == Some(ErrorCode::DiskFull) => {
            storage_full(cause)
        }
        PoolError::Io(err) => io::Error::new(err.kind(), cause).into(),
        _ => io::Error::other(cause).into(),
    }
}

fn restore_delta(
    meta: &mut MetaStore,
    members: &[ManifestRoot],
    settings: &PoolManifest,
    mask: Option<&PayloadMask>,
    snapshot_sha256: Option<[u8; 32]>,
    report: &mut RebuildReport,
) -> Result<DeltaReplay> {
    let (Some(base), Some(hash)) = (report.used_backup_gen, snapshot_sha256) else {
        return Ok(DeltaReplay::default());
    };
    let mut journals = Vec::new();
    for (member, root) in members {
        for path in member_backup_paths(root)? {
            if let Some((start, end)) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(delta_generations)
                .filter(|&(start, end)| start <= base && end > base)
            {
                journals.push((end, start, member.member_id, path));
            }
        }
    }
    // A journal is cumulative. An earlier base can still cover this snapshot
    // if the snapshot reached USB before its local watermark was committed.
    journals.sort_unstable_by(|a, b| b.cmp(a));
    #[cfg(test)]
    let _test_lock = tests::DELTA_TARGET_SETUP
        .with(|setup| setup.take().and_then(|setup| setup(&mut meta.conn)));
    for (end, start, member_id, path) in journals {
        let tx = meta.conn.transaction().map_err(|err| delta_target_error("begin", err))?;
        let mut replay = DeltaReplay::default();
        let result = stream_delta(&path, (start, end), &settings.pool_id, (base, hash), mask, |record| {
            if record.generation > base {
                replay.apply(&tx, record, settings.stripe_size as u64)?;
            }
            Ok(())
        });
        match result {
            Ok(format) => {
                tx.execute("UPDATE meta_state SET generation = ?1 WHERE id = 1", [end])
                    .map_err(|err| delta_target_error("apply", err))?;
                tx.commit().map_err(|err| delta_target_error("commit", err))?;
                if matches!(format, DeltaFormat::Legacy) {
                    report.unverified_legacy_deltas.push(path);
                }
                return Ok(replay);
            }
            Err(error) => {
                // SQLITE_FULL can roll the transaction back as part of the failed write.
                if !tx.is_autocommit() {
                    tx.rollback().map_err(|err| delta_target_error("rollback", err))?;
                }
                match error {
                    DeltaReadError::Foreign => report.skipped_foreign_deltas.push(path),
                    DeltaReadError::Unreadable => report.record_unreadable_member_file(member_id),
                    DeltaReadError::Corrupt
                    | DeltaReadError::Record(PoolError::InvalidPoolState(_) | PoolError::Json(_)) => {
                        report.skipped_corrupt += 1;
                    }
                    DeltaReadError::Record(error) => return Err(delta_target_error("apply", error)),
                }
            }
        }
    }
    Ok(DeltaReplay::default())
}

impl DeltaReplay {
    fn apply(&mut self, tx: &Transaction<'_>, delta: MetaDeltaRecord, stripe: u64) -> Result<()> {
        let id = delta.file_id;
        self.next_write_gen = self.next_write_gen.max(delta.next_write_gen);
        let malformed = || PoolError::InvalidPoolState("invalid metadata delta record".into());
        if id == 0
            || id >= i64::MAX as u64
            || delta.kind > 1
            || delta.parent_id > i64::MAX as u64
            || delta.size > i64::MAX as u64
            || delta.previous_size > i64::MAX as u64
            || delta.next_write_gen > i64::MAX as u64
            || (id == 1 && !matches!(delta.op, MetaDeltaOp::SetAttrs))
        {
            return Err(malformed());
        }
        if matches!(delta.op, MetaDeltaOp::Delete) {
            tx.execute("DELETE FROM nodes WHERE id = ?1", [id])?;
            self.deleted.insert(id);
            self.files.remove(&id);
            self.path_generations.remove(&id);
            return Ok(());
        }
        if id != 1
            && (path_parts(&delta.name).ok().as_deref() != Some(&[delta.name.as_str()])
                || !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM nodes WHERE id = ?1 AND kind = 1)",
                    [delta.parent_id],
                    |row| row.get::<_, bool>(0),
                )?)
        {
            return Err(malformed());
        }
        if matches!(delta.op, MetaDeltaOp::Create) {
            let result = insert(
                tx,
                &FileEntry {
                    id,
                    parent_id: delta.parent_id,
                    name: delta.name,
                    kind: if delta.kind == 0 {
                        NodeKind::File
                    } else {
                        NodeKind::Directory
                    },
                    size: delta.size,
                    created_ns: delta.created_ns,
                    modified_ns: delta.modified_ns,
                    accessed_ns: delta.accessed_ns,
                    attributes: delta.attributes,
                    tier: FileTier::Normal,
                    last_write_ns: delta.modified_ns,
                    random_writes: 0,
                    incompressible: false,
                },
            );
            if matches!(&result, Err(PoolError::Sqlite(rusqlite::Error::SqliteFailure(err, _)))
                if err.extended_code == ffi::SQLITE_CONSTRAINT_PRIMARYKEY)
            {
                return Err(malformed());
            }
            result?;
            tx.execute(
                "UPDATE meta_state SET next_file_id = max(next_file_id, ?1) WHERE id = 1",
                [id + 1],
            )?;
        } else if tx.execute(
            "UPDATE nodes SET parent_id = ?2, name = ?3, size = ?4, attributes = ?5,
             created_ns = ?6, modified_ns = ?7, accessed_ns = ?8 WHERE id = ?1 AND kind = ?9",
            params![
                id,
                delta.parent_id,
                delta.name,
                delta.size,
                delta.attributes,
                delta.created_ns,
                delta.modified_ns,
                delta.accessed_ns,
                delta.kind
            ],
        )? != 1
        {
            return Err(malformed());
        }
        self.path_generations.insert(id, delta.next_write_gen);
        if delta.kind == 1 && matches!(delta.op, MetaDeltaOp::Rename) {
            self.directory_moves.insert(id, delta.next_write_gen);
        }
        if delta.kind == 0 {
            let file = self.files.entry(id).or_default();
            file.size = delta.size;
            file.next_write_gen = delta.next_write_gen;
            if matches!(delta.op, MetaDeltaOp::SetSize) && delta.size < delta.previous_size {
                let full = delta.size / stripe;
                file.shrinks.push((full, delta.next_write_gen));
                truncate_rebuilt_zeros(tx, id, full)?;
                tx.execute(
                    "DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2",
                    params![id, full],
                )?;
                tx.execute(
                    "DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2",
                    params![id, full],
                )?;
                tx.execute(
                    "DELETE FROM lost_ranges WHERE file_id = ?1 AND offset >= ?2",
                    params![id, delta.size],
                )?;
                tx.execute(
                    "UPDATE lost_ranges SET len = min(len, ?2 - offset) WHERE file_id = ?1",
                    params![id, delta.size],
                )?;
                tx.execute("DELETE FROM small_pack_entries WHERE file_id = ?1", [id])?;
            }
        }
        Ok(())
    }
}

fn files_under(root: &Path, recursive: bool) -> io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if dir == root && error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_file() {
                files.push(entry.path());
            } else if recursive && kind.is_dir() {
                dirs.push(entry.path());
            }
        }
    }
    files.sort_unstable();
    Ok(files)
}

fn valid_sequence(value: u64) -> bool {
    value != 0 && value < i64::MAX as u64
}

fn file_id(path: &Path, ext: &str) -> Option<u64> {
    if path.extension()?.to_str()? != ext {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    (stem.len() == 16)
        .then(|| u64::from_str_radix(stem, 16).ok())
        .flatten()
        .filter(|&id| valid_sequence(id))
}

struct PackRecord {
    disk: u32,
    replica: Option<u32>,
    encoded_crc: u32,
    stored_len: usize,
    raw_len: usize,
    total_count: u64,
    total_bytes: u64,
    codec: u8,
    created_ns: i64,
}

struct PackEntry {
    pack: u64,
    generation: u64,
    offset: usize,
    file_offset: u64,
    len: usize,
    path: String,
    modified_ns: i64,
}

#[derive(Default)]
struct ShardFile {
    hint: Option<(u64, FileHint)>,
    candidates: Vec<(u32, ScannedStripe)>,
    stripes: BTreeMap<u64, (u32, ScannedStripe)>,
    verified_replacements: HashSet<u64>,
    corrupt_stripes: BTreeMap<u64, u64>,
    corrupt_locations: HashMap<u64, (u32, u64)>,
    had_unidentified_corrupt: bool,
}

// Identity of a fully verified on-member frame. Member locks remain held through merge.
type VerifiedExtent = (u64, u64, usize, u64, usize, u8, u64);

fn extent_identity((file, idx): StripeKey, extent: StripeExtent) -> VerifiedExtent {
    (
        file,
        idx,
        extent.disk_idx,
        extent.disk_offset,
        extent.stored_len,
        extent.codec as u8,
        extent.write_gen,
    )
}

#[derive(Default)]
struct Scan {
    packs: BTreeMap<u64, PackRecord>,
    packed: BTreeMap<u64, PackEntry>,
    shards: BTreeMap<u64, ShardFile>,
    max_gen: u64,
    recovery_records: BTreeMap<u64, Record>,
    max_recovery_id: u64,
    verified_extents: HashSet<VerifiedExtent>,
}

#[derive(Default)]
struct ChunkedState {
    chunks: BTreeMap<u32, StateChunk>,
    invalid: bool,
}

fn scan_recovery_records(
    scan: &mut Scan,
    members: &[ManifestRoot],
    mask: Option<PayloadMask>,
    report: &mut RebuildReport,
) -> Result<()> {
    let mut states = BTreeMap::<(u64, u64), ChunkedState>::new();
    for (_, root) in members {
        let mut seen = HashSet::new();
        report.skipped_corrupt += scan_recovery_log_streaming(root, mask, |record| {
            let generation = record.write_gen;
            scan.max_gen = scan.max_gen.max(generation);
            scan.max_recovery_id = scan.max_recovery_id.max(record.file_id);
            if let Operation::SetStateChunk(chunk) = record.op {
                let state = states.entry((record.file_id, generation)).or_default();
                // Identical replicas are expected across members. A repeated
                // index on the same member or conflicting replicas invalidate the state.
                if !seen.insert((record.file_id, generation, chunk.index)) {
                    state.invalid = true;
                }
                match state.chunks.entry(chunk.index) {
                    std::collections::btree_map::Entry::Vacant(entry) => { entry.insert(chunk); }
                    std::collections::btree_map::Entry::Occupied(entry) => {
                        state.invalid |= *entry.get() != chunk;
                    }
                }
            } else {
                scan.recovery_records.entry(generation).or_insert(record);
            }
        })?;
    }
    for ((file_id, write_gen), state) in states {
        if scan.recovery_records.contains_key(&write_gen) {
            scan.recovery_records.remove(&write_gen);
        } else if !state.invalid {
            if let Some(op) = StateChunk::assemble(state.chunks) {
                scan.recovery_records.insert(write_gen, Record { file_id, write_gen, op });
                continue;
            }
        }
        report.skipped_corrupt += 1;
        report.warnings.push(format!(
            "incomplete or conflicting recovery state for file {file_id}, generation {write_gen}"
        ));
    }
    Ok(())
}

fn scan_members(
    scan: &mut Scan,
    members: &[ManifestRoot],
    settings: &PoolManifest,
    mask: Option<PayloadMask>,
    report: &mut RebuildReport,
    stats: &mut RebuildIoStats,
) -> Result<()> {
    let frame_pool = pool_fingerprint(&settings.pool_id);
    for (member, root) in members {
        let disk = member.member_id;
        for path in files_under(&root.join("packs"), true)? {
            if !path.extension().is_some_and(|ext| ext == "pak") {
                continue;
            }
            let Some(id) = file_id(&path, "pak").filter(|&id| path == pack::pack_path(root, id))
            else {
                report.skipped_corrupt += 1;
                continue;
            };
            let bytes = fs::read(&path)?;
            let encoded_crc = pack::crc32(&bytes);
            let codec = bytes.get(10).copied().unwrap_or_default();
            let stored_len = bytes.len().saturating_sub(pack::HEADER_LEN);
            let Ok(raw) = pack::decode(bytes, id, mask.as_ref()) else {
                report.skipped_corrupt += 1;
                continue;
            };
            let Ok(toc) = pack::parse_toc(&raw) else {
                report.skipped_corrupt += 1;
                continue;
            };
            if toc.iter().any(|entry| {
                entry.file_id < 2
                    || !valid_sequence(entry.file_id)
                    || !valid_sequence(entry.write_gen)
                    || !entry.file_offset.is_multiple_of(settings.stripe_size as u64)
                    || entry.data_len == 0
                    || entry.data_len >= settings.stripe_size
                    || entry.file_offset > i64::MAX as u64 - entry.data_len as u64
            }) {
                report.skipped_corrupt += 1;
                continue;
            }
            if let Some(primary) = scan.packs.get_mut(&id) {
                if settings.pack_replication >= 2 && primary.encoded_crc == encoded_crc
                    && primary.disk != disk && primary.replica.is_none()
                {
                    primary.replica = Some(disk);
                }
                continue;
            }
            scan.packs.insert(
                id,
                PackRecord {
                    disk,
                    replica: None,
                    encoded_crc,
                    stored_len,
                    raw_len: raw.len(),
                    total_count: toc.len() as u64,
                    total_bytes: toc.iter().map(|entry| entry.data_len as u64).sum(),
                    codec,
                    created_ns: toc.iter().map(|entry| entry.modified_ns).max().unwrap_or(0),
                },
            );
            for entry in toc {
                scan.max_gen = scan.max_gen.max(entry.write_gen);
                if scan
                    .packed
                    .get(&entry.file_id)
                    .is_none_or(|old| old.generation < entry.write_gen)
                {
                    scan.packed.insert(
                        entry.file_id,
                        PackEntry {
                            pack: id,
                            generation: entry.write_gen,
                            offset: entry.data_offset,
                            file_offset: entry.file_offset,
                            len: entry.data_len,
                            path: entry.path.into(),
                            modified_ns: entry.modified_ns,
                        },
                    );
                }
            }
        }
        for path in files_under(&root.join("data"), true)? {
            if !path.extension().is_some_and(|ext| ext == "shd") {
                continue;
            }
            let Some(id) =
                file_id(&path, "shd").filter(|&id| id >= 2 && path == shard_path(root, id))
            else {
                report.skipped_corrupt += 1;
                continue;
            };
            let shard = scan_shard_file_with_config(&path, id, settings.stripe_size, mask, Some(frame_pool))?;
            stats.file_opens += 1;
            stats.usb_bytes_read += shard.bytes_read;
            stats.read_calls += shard.read_calls;
            report.skipped_corrupt += shard.skipped_corrupt;
            let file = scan.shards.entry(id).or_default();
            file.had_unidentified_corrupt |= shard.had_unidentified_corrupt;
            for stripe in shard.corrupt_stripes {
                if !stripe.header_verified {
                    file.had_unidentified_corrupt = true;
                    continue;
                }
                scan.max_gen = scan.max_gen.max(stripe.write_gen);
                let generation = file.corrupt_stripes.entry(stripe.stripe_idx).or_default();
                if *generation < stripe.write_gen {
                    *generation = stripe.write_gen;
                    file.corrupt_locations.insert(stripe.stripe_idx, (disk, stripe.payload_offset));
                }
            }
            if let Some(hint) = shard.hint {
                let gen = shard
                    .stripes
                    .first()
                    .map_or(u64::MAX, |stripe| stripe.write_gen);
                if hint.stripe_size as usize == settings.stripe_size
                    && file.hint.as_ref().is_none_or(|(old, _)| gen < *old)
                {
                    file.hint = Some((gen, hint));
                }
            }
            for stripe in shard.stripes {
                let length = stripe.stored_len as usize;
                let valid_len = if stripe.codec == StoredCodec::Raw {
                    length == settings.stripe_size
                } else {
                    length < settings.stripe_size
                };
                if !valid_len
                    || stripe.masked != mask.is_some()
                    || !valid_sequence(stripe.write_gen)
                    || stripe.stripe_idx >= i64::MAX as u64 / settings.stripe_size as u64
                {
                    report.skipped_corrupt += 1;
                    continue;
                }
                scan.verified_extents.insert((id, stripe.stripe_idx, disk as usize,
                    stripe.payload_offset, length, stripe.codec as u8, stripe.write_gen));
                if stripe.header_verified {
                    scan.max_gen = scan.max_gen.max(stripe.write_gen);
                }
                file.candidates.push((disk, stripe));
            }
        }
    }
    report.recovered_packs = scan.packs.len() as u64;
    Ok(())
}

impl ShardFile {
    fn newest(&self) -> Option<u64> {
        self.stripes.values().map(|(_, stripe)| stripe.write_gen)
            .chain(self.corrupt_stripes.values().copied()).max()
    }
}

fn resolve_shard_candidates(
    tx: &Transaction<'_>,
    scan: &mut Scan,
    delta: &DeltaReplay,
    backup_next_gen: u64,
    stripe_size: u64,
    report: &mut RebuildReport,
) -> Result<HashSet<u64>> {
    let mut latest_records = HashMap::new();
    for record in scan.recovery_records.values() {
        if !matches!(record.op, Operation::Rename(_)) {
            latest_records.insert(record.file_id, record);
        }
    }
    let mut current = tx.prepare(
        "SELECT disk_idx, disk_offset, stored_len, codec, write_gen FROM stripe_map
         WHERE file_id = ?1 AND stripe_idx = ?2",
    )?;
    let mut conflicts = HashSet::new();
    for (&id, file) in &mut scan.shards {
        let mut candidates = std::mem::take(&mut file.candidates);
        candidates.sort_unstable_by_key(|(disk, stripe)| {
            (stripe.stripe_idx, *disk, stripe.payload_offset)
        });
        for candidates in candidates.chunk_by(|a, b| a.1.stripe_idx == b.1.stripe_idx) {
            let idx = candidates[0].1.stripe_idx;
            let best = |rejected: &[bool], verified_only: bool| {
                // Preserve the first member/offset on a generation tie.
                candidates
                    .iter()
                    .enumerate()
                    .rev()
                    .filter(|&(i, (_, stripe))| {
                        !rejected.get(i).copied().unwrap_or(false)
                            && (!verified_only || stripe.header_verified)
                    })
                    .max_by_key(|(_, (_, stripe))| stripe.write_gen)
                    .map(|(_, &candidate)| candidate)
            };
            if candidates.len() == 1 || candidates.iter().all(|(_, stripe)| stripe.header_verified)
            {
                let winner = best(&[], false).unwrap();
                scan.max_gen = scan.max_gen.max(winner.1.write_gen);
                file.stripes.insert(idx, winner);
                continue;
            }

            let snapshot = if report.used_backup_gen.is_some() {
                let location = current
                    .query_row(params![id, idx], |row| {
                        Ok((
                            row.get::<_, u32>(0)?,
                            row.get::<_, u64>(1)?,
                            row.get::<_, usize>(2)?,
                            row.get::<_, u8>(3)?,
                            row.get::<_, u64>(4)?,
                        ))
                    })
                    .optional()?;
                candidates.iter().position(|(disk, stripe)| {
                    location.is_some_and(|location| {
                        (location.0, location.1, location.2, location.3)
                            == (*disk, stripe.payload_offset, stripe.stored_len as usize, stripe.codec as u8)
                            && (location.4 == 0 || location.4 == stripe.write_gen)
                    })
                })
            } else {
                None
            };
            let mut rejected = vec![false; candidates.len()];
            let mut generation_conflict = false;
            let mut rejected_snapshot = false;
            let mut start = 0;
            for member in candidates.chunk_by(|a, b| a.0 == b.0) {
                let end = start + member.len();
                let member_rejected = &mut rejected[start..end];
                reject_inconsistent_legacy_headers(member, member_rejected);
                report.skipped_corrupt +=
                    member_rejected.iter().filter(|&&reject| reject).count() as u64;
                rejected_snapshot |=
                    snapshot.is_some_and(|i| (start..end).contains(&i) && rejected[i]);
                start = end;
            }
            // Across members, physical offsets cannot establish ordering. The journal
            // and log record file state, so they can bound a plausible write generation.
            let supported = |generation| {
                !scan.recovery_records.contains_key(&generation)
                    && (delta.files.get(&id).is_some_and(|file| {
                        generation < file.next_write_gen && idx < file.size.div_ceil(stripe_size)
                    }) || latest_records.get(&id).is_some_and(|record| {
                        generation < record.write_gen && matches!(&record.op, Operation::SetState(state)
                            if idx < state.logical_size.div_ceil(stripe_size) && !is_logged_zero(state, idx))
                    }))
            };
            if let Some(snapshot) = snapshot.filter(|&i| !rejected[i]) {
                let (snapshot_disk, snapshot_stripe) = candidates[snapshot];
                for (i, &(disk, stripe)) in candidates.iter().enumerate() {
                    if i != snapshot
                        && !rejected[i]
                        && !stripe.header_verified
                        && stripe.write_gen >= backup_next_gen
                        && (if disk == snapshot_disk {
                            stripe.payload_offset < snapshot_stripe.payload_offset
                        } else {
                            !supported(stripe.write_gen)
                        })
                    {
                        rejected[i] = true;
                        generation_conflict = true;
                    }
                }
            }
            let snapshot = snapshot.filter(|&i| !rejected[i]);

            // Among conflicting legacy copies on the same member, exclude the older
            // physical copy. A verified header or surviving snapshot can still win.
            let mut disk = None;
            let mut later_legacy_gen = u64::MAX;
            for (i, &(member, stripe)) in candidates.iter().enumerate().rev() {
                if disk != Some(member) {
                    disk = Some(member);
                    later_legacy_gen = u64::MAX;
                }
                if !rejected[i] && !stripe.header_verified {
                    if stripe.write_gen >= later_legacy_gen {
                        rejected[i] = true;
                        generation_conflict = true;
                    } else {
                        later_legacy_gen = stripe.write_gen;
                    }
                }
            }
            let winner = if generation_conflict {
                conflicts.insert(id);
                let snapshot = snapshot.filter(|&i| !rejected[i]).map(|i| candidates[i]);
                best(&rejected, true)
                    .filter(|(_, stripe)| snapshot.is_none() || stripe.write_gen >= backup_next_gen)
                    .or(snapshot)
                    .or_else(|| best(&rejected, false))
            } else {
                best(&rejected, false)
            };
            if let Some(winner) = winner {
                if rejected_snapshot && winner.1.header_verified {
                    file.verified_replacements.insert(idx);
                }
                scan.max_gen = scan.max_gen.max(winner.1.write_gen);
                file.stripes.insert(idx, winner);
            }
        }
    }
    Ok(conflicts)
}

fn reject_inconsistent_legacy_headers(member: &[(u32, ScannedStripe)], rejected: &mut [bool]) {
    let mut earlier_verified_gen = 0;
    for ((_, stripe), reject) in member.iter().zip(rejected.iter_mut()) {
        if stripe.header_verified {
            earlier_verified_gen = earlier_verified_gen.max(stripe.write_gen);
        } else if stripe.write_gen <= earlier_verified_gen {
            *reject = true;
        }
    }
    let mut later_verified_gen = u64::MAX;
    for ((_, stripe), reject) in member.iter().zip(rejected).rev() {
        if stripe.header_verified {
            later_verified_gen = later_verified_gen.min(stripe.write_gen);
        } else if stripe.write_gen >= later_verified_gen {
            *reject = true;
        }
    }
}

#[derive(Default)]
struct LoggedFile<'a> {
    state: Option<(u64, &'a FileState)>,
    metadata: Option<StateMetadata>,
    shrinks: Vec<(u64, u64)>,
    truncate: Option<(u64, u64)>,
    deleted: bool,
    path_gen: u64,
}

fn is_logged_zero(state: &FileState, idx: u64) -> bool {
    let pos = state.zero_ranges.partition_point(|&(start, _)| start <= idx);
    pos > 0 && idx - state.zero_ranges[pos - 1].0 < state.zero_ranges[pos - 1].1
}

fn replay_recovery_log<'a>(
    tx: &Transaction<'_>,
    records: &'a BTreeMap<u64, Record>,
    scan: &Scan,
    evidence: &BTreeMap<u64, u64>,
    delta: &DeltaReplay,
    backup: (u64, u64),
    stripe_size: u64,
    tree: &mut RecoveryTree,
) -> Result<BTreeMap<u64, LoggedFile<'a>>> {
    let (backup_next_gen, backup_next_id) = backup;
    let mut seed_states = HashMap::new();
    for (&gen, record) in records.range(backup_next_gen..) {
        if let Operation::SetState(state) | Operation::SetStateV2(state, _) = &record.op {
            seed_states.entry(record.file_id).or_insert((gen, state));
        }
    }
    let mut files = BTreeMap::<u64, LoggedFile<'a>>::new();
    let mut pending_paths = Vec::new();
    for (&gen, record) in records.range(backup_next_gen..) {
        let id = record.file_id;
        if delta.deleted.contains(&id) {
            continue;
        }
        let journaled = delta.files.get(&id);
        let file = files.entry(id).or_default();
        if file.deleted {
            continue;
        }
        match &record.op {
            Operation::Delete => {
                if evidence.get(&id).is_none_or(|&newest| gen > newest)
                    && journaled.is_none_or(|file| gen >= file.next_write_gen)
                {
                    file.state = None;
                    file.deleted = true;
                    if tree.nodes.get(&id).is_none_or(|node| node.kind == NodeKind::File) {
                        tree.remove_node(tx, id)?;
                    }
                }
            }
            Operation::SetState(state) | Operation::SetStateV2(state, _) => {
                if journaled.is_none_or(|file| gen >= file.next_write_gen) {
                    file.state = Some((gen, state));
                    if let Operation::SetStateV2(_, metadata) = record.op {
                        file.metadata = Some(metadata);
                    }
                    let end = state.logical_size.div_ceil(stripe_size);
                    // SetState contains the complete zero index at this generation.
                    // A missing newer write must not inherit a hole from the snapshot.
                    tx.execute("DELETE FROM zero_ranges WHERE file_id = ?1", [id])?;
                    tx.execute("DELETE FROM stripe_map WHERE file_id = ?1 AND (stripe_idx >= ?2 OR codec = ?3)",
                        params![id, end, StoredCodec::Zero as u8])?;
                    for &(start, count) in &state.zero_ranges {
                        let end = (start + count).min(state.logical_size.div_ceil(stripe_size));
                        if start >= end {
                            continue;
                        }
                        tx.execute("DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2 AND stripe_idx < ?3",
                            params![id, start, end])?;
                        tx.execute("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2 AND stripe_idx < ?3 AND write_gen < ?4",
                            params![id, start, end, gen])?;
                    }
                }
            }
            Operation::Truncate(size) => {
                let first = size / stripe_size;
                file.shrinks.push((first, gen));
                file.truncate = Some((gen, *size));
                if journaled.is_none_or(|file| gen >= file.next_write_gen) {
                    truncate_rebuilt_zeros(tx, id, first)?;
                    tx.execute("DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2", params![id, first])?;
                    tx.execute("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2 AND write_gen < ?3", params![id, first, gen])?;
                    tx.execute("DELETE FROM small_pack_entries WHERE file_id = ?1 AND file_offset >= ?2 AND write_gen < ?3",
                        params![id, first * stripe_size, gen])?;
                }
            }
            Operation::Rename(rename) if rename.kind == 0 && !tree.nodes.contains_key(&id) => {
                // The scan is complete. Establish the source ID from its file data or
                // a SetState before replaying the move, even if a later file reuses its name.
                if delta.path_generations.get(&id).is_none_or(|&latest| gen > latest) {
                    let shard = scan.shards.get(&id).and_then(|file| file.hint.as_ref());
                    let entry = seed_states.get(&id).map(|&(gen, state)| {
                        (gen, state.path.as_str(), state.logical_size, state.modified_ns)
                    }).or_else(|| scan.packed.get(&id).map(|pack| {
                        (pack.generation, pack.path.as_str(), pack.file_offset + pack.len as u64, pack.modified_ns)
                    })).or_else(|| shard.map(|(gen, hint)| {
                        (*gen, hint.path.as_str(), 0, hint.modified_ns)
                    }));
                    if let Some((gen, path, size, modified)) = entry {
                        if !tree.was_deleted(id, backup_next_id, gen, backup_next_gen) {
                            tree.ensure_file(tx, id, path, size, modified)?;
                        }
                    }
                }
            }
            Operation::Rename(_) | Operation::DirCreate(_) | Operation::DirDelete => {}
            Operation::SetStateChunk(_) => unreachable!("chunks are assembled before replay"),
        }
        if !apply_recovery_path(tx, tree, &mut files, delta, record)? {
            pending_paths.push(record);
        }
    }
    // A later record can supply a missing node or release a contested name.
    // Retry in generation order while changes are still possible.
    loop {
        let count = pending_paths.len();
        let mut blocked = Vec::new();
        for record in pending_paths {
            if !apply_recovery_path(tx, tree, &mut files, delta, record)? {
                blocked.push(record);
            }
        }
        pending_paths = blocked;
        if pending_paths.len() == count {
            break;
        }
    }
    for record in pending_paths {
        let id = record.file_id;
        if files[&id].deleted || files[&id].path_gen >= record.write_gen {
            continue;
        }
        let path = match &record.op {
            Operation::Rename(rename) => tree.path_at(rename.parent_id, &rename.name),
            Operation::SetState(state) | Operation::SetStateV2(state, _) => state.path.clone(),
            Operation::DirCreate(state) => tree.path_at(state.parent_id, &state.name),
            Operation::DirDelete => tree.nodes.get(&id)
                .map(|node| tree.path_at(node.parent, &node.name)).unwrap_or_default(),
            _ => unreachable!(),
        };
        tree.path_conflicts.insert(id, path);
    }
    Ok(files)
}

fn apply_recovery_path(
    tx: &Transaction<'_>,
    tree: &mut RecoveryTree,
    files: &mut BTreeMap<u64, LoggedFile<'_>>,
    delta: &DeltaReplay,
    record: &Record,
) -> Result<bool> {
    let id = record.file_id;
    let gen = record.write_gen;
    if files[&id].deleted || files[&id].path_gen >= gen {
        return Ok(true);
    }
    let delta_gen = delta.path_generations.get(&id).copied().unwrap_or(0);
    match &record.op {
        Operation::Rename(rename) if gen > delta_gen => {
            if !tree.rename_node(tx, id, rename)? {
                return Ok(false);
            }
            if let Some(victim) = rename.replaced_id {
                let removed = files.entry(victim).or_default();
                removed.deleted = true;
                removed.state = None;
            }
        }
        Operation::DirCreate(state) if gen >= delta_gen => {
            if !tree.place_directory(tx, id, state)? {
                return Ok(false);
            }
        }
        Operation::DirDelete if gen >= delta_gen => {
            if let Some(node) = tree.nodes.get(&id) {
                if node.kind != NodeKind::Directory
                    || tree.children.keys().any(|&(parent, _)| parent == id)
                {
                    return Ok(false);
                }
                tree.remove_node(tx, id)?;
            }
            files.get_mut(&id).unwrap().deleted = true;
        }
        Operation::SetState(state) | Operation::SetStateV2(state, _)
            if gen >= delta_gen && !state.path.is_empty() => {
            if tree.ancestors(id).any(|ancestor| {
                delta.directory_moves.get(&ancestor).is_some_and(|&newest| newest > gen)
            }) {
                // A newer journaled directory move also covers paths of its children.
                return Ok(true);
            }
            if !tree.place_file_at_path(tx, id, &state.path, state.logical_size, state.modified_ns)? {
                return Ok(false);
            }
        }
        _ => return Ok(true),
    }
    files.get_mut(&id).unwrap().path_gen = gen;
    Ok(true)
}

fn truncate_rebuilt_zeros(tx: &Transaction<'_>, id: u64, end: u64) -> Result<()> {
    let mut zeros = read_zero_ranges(tx, id)?;
    if zeros
        .last()
        .is_some_and(|&(start, count)| start + count > end)
    {
        truncate_zero_ranges(&mut zeros, end);
        put_zero_ranges(tx, id, &zeros)?;
    }
    Ok(())
}

fn record_log_gaps(
    tx: &Transaction<'_>,
    stripe_size: u64,
    known_lengths: &HashSet<u64>,
    unidentified: &HashSet<u64>,
    log: &BTreeMap<u64, LoggedFile<'_>>,
    mut inferred: BTreeMap<u64, Vec<(u64, u64)>>,
    missing_dirty: &[StripeKey],
) -> Result<()> {
    for id in query_ids(tx, "SELECT DISTINCT file_id FROM zero_ranges")? {
        for (start, count) in read_zero_ranges(tx, id)? {
            add_zero_range(inferred.entry(id).or_default(), start, count);
        }
    }
    for (&id, file) in log {
        let Some((generation, state)) = file.state else {
            continue;
        };
        let end = file
            .truncate
            .filter(|&(gen, _)| gen > generation)
            .map_or(state.logical_size / stripe_size, |(_, size)| {
                size / stripe_size
            });
        let ranges = inferred.entry(id).or_default();
        for &(start, count) in &state.zero_ranges {
            add_zero_range(
                ranges,
                start,
                (start + count).min(end).saturating_sub(start),
            );
        }
    }
    for &id in known_lengths.union(unidentified) {
        inferred.entry(id).or_default();
    }

    let mut occupied = tx.prepare(
        "SELECT stripe_idx FROM stripe_map WHERE file_id = ?1
         UNION SELECT stripe_idx FROM dirty_stripes WHERE file_id = ?1 ORDER BY stripe_idx",
    )?;
    let mut lost =
        tx.prepare("SELECT offset, len FROM lost_ranges WHERE file_id = ?1 ORDER BY offset")?;
    let mut packed = tx.prepare("SELECT file_offset FROM small_pack_entries WHERE file_id = ?1")?;
    let mut insert_loss = tx.prepare(
        "INSERT INTO lost_ranges (file_id, offset, len) VALUES (?1, ?2, ?3)
         ON CONFLICT(file_id, offset) DO UPDATE SET len = max(len, excluded.len)",
    )?;
    let mut missing_by_file = BTreeMap::<u64, Vec<u64>>::new();
    for &(id, idx) in missing_dirty {
        missing_by_file.entry(id).or_default().push(idx);
    }
    for (id, mut zeros) in inferred {
        let Some(size) = tx
            .query_row("SELECT size FROM nodes WHERE id = ?1", [id], |row| {
                row.get::<_, u64>(0)
            })
            .optional()?
        else {
            continue;
        };
        // Bounds also keep ranges disjoint from a packed or local partial tail.
        let full = size / stripe_size;
        truncate_zero_ranges(&mut zeros, full);
        if let Some(offset) = packed
            .query_row([id], |row| row.get::<_, u64>(0))
            .optional()?
        {
            truncate_zero_ranges(&mut zeros, offset / stripe_size);
        }
        let mut coverage = Vec::new();
        for idx in occupied.query_map([id], |row| row.get::<_, u64>(0))? {
            let idx = idx?;
            subtract_zero_range(&mut zeros, idx, idx + 1);
            add_zero_range(&mut coverage, idx, 1);
        }
        for range in lost.query_map([id], |row| {
            Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
        })? {
            let (start, len) = range?;
            subtract_zero_range(
                &mut zeros,
                start / stripe_size,
                start.saturating_add(len).div_ceil(stripe_size),
            );
        }
        for idx in missing_by_file.remove(&id).into_iter().flatten() {
            subtract_zero_range(&mut zeros, idx, idx + 1);
        }
        put_zero_ranges(tx, id, &zeros)?;
        if known_lengths.contains(&id) || unidentified.contains(&id) {
            for (start, count) in zeros {
                add_zero_range(&mut coverage, start, count);
            }
            let mut next = 0;
            for (start, count) in coverage {
                let end = start.min(full);
                if next < end {
                    insert_loss.execute(params![
                        id,
                        next * stripe_size,
                        (end - next) * stripe_size
                    ])?;
                }
                next = (start + count).min(full);
            }
            if next < full {
                insert_loss.execute(params![
                    id,
                    next * stripe_size,
                    (full - next) * stripe_size
                ])?;
            }
        }
    }
    Ok(())
}

fn merge(
    meta: &mut MetaStore,
    members: &[ManifestRoot],
    settings: &PoolManifest,
    mut scan: Scan,
    delta: &DeltaReplay,
    target_tails: &HashMap<u64, Option<LocalTailMeta>>,
    mask: Option<PayloadMask>,
    report: &mut RebuildReport,
    measure: &impl Fn(&Path) -> io::Result<(u64, u64)>,
    io_stats: &mut RebuildIoStats,
) -> Result<()> {
    let tx = meta.conn.transaction()?;
    let (backup_next_gen, backup_next_id): (u64, u64) = tx.query_row(
        "SELECT next_write_gen, next_file_id FROM pack_state CROSS JOIN meta_state",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let stripe_size = settings.stripe_size as u64;
    let generation_conflicts =
        resolve_shard_candidates(&tx, &mut scan, delta, backup_next_gen, stripe_size, report)?;
    let pending_dirty = pending_dirty_generations(&tx)?;
    let supersedes_dirty = |key, generation| {
        pending_dirty
            .get(&key)
            .is_none_or(|&(dirty_gen, _)| generation >= backup_next_gen && generation > dirty_gen)
    };
    let mut evidence = BTreeMap::new();
    for (&id, packed) in &scan.packed {
        evidence.insert(id, packed.generation);
    }
    for (&id, file) in &scan.shards {
        if let Some(newest) = file.newest()
        {
            let generation = evidence.entry(id).or_default();
            *generation = (*generation).max(newest);
        }
    }
    let roots: BTreeMap<_, _> = members
        .iter()
        .map(|(m, root)| (m.member_id, root))
        .collect();
    if report.used_backup_gen.is_some() {
        report.missing_members = query_ids(
            &tx,
            "SELECT member_id FROM members WHERE state = 0 ORDER BY member_id",
        )?
        .into_iter()
        .map(|id| id as u32)
        .filter(|id| !roots.contains_key(id))
        .collect();
    }
    let local_gen = target_tails.values().flatten().map(|meta| meta.write_gen)
        .filter(|&gen| valid_sequence(gen)).max().unwrap_or(0);
    let next_gen = (scan.max_gen.max(local_gen) + 1).max(backup_next_gen).max(delta.next_write_gen);
    tx.execute(
        "UPDATE pack_state SET next_write_gen = max(?1, (SELECT coalesce(max(group_id), 0) + 1 FROM parity_groups))
         WHERE id = 1",
        [next_gen + 1],
    )?;
    for (member, _) in members {
        tx.execute(
            "INSERT INTO members VALUES (?1, 0, ?2)
             ON CONFLICT(member_id) DO UPDATE SET state = 0",
            params![member.member_id, member.created_at_unix_ms],
        )?;
    }

    let mut tree = RecoveryTree::load(&tx, &scan)?;
    let log = replay_recovery_log(
        &tx, &scan.recovery_records, &scan, &evidence, delta,
        (backup_next_gen, backup_next_id), stripe_size, &mut tree,
    )?;
    let mut known_lengths = HashSet::new();
    let mut exact_sizes = HashMap::new();
    for (&id, file) in &log {
        if file.deleted {
            continue;
        }
        let newest = evidence.get(&id).copied().unwrap_or(0);
        let state = file.state;
        let truncate = file.truncate.filter(|&(gen, _)| {
            gen > newest && state.is_none_or(|(state_gen, _)| gen > state_gen)
                && delta.files.get(&id).is_none_or(|file| gen >= file.next_write_gen)
        });
        let size = truncate.map(|(_, size)| size).or_else(|| {
            state.filter(|(gen, _)| *gen > newest).map(|(_, state)| state.logical_size)
        });
        if let Some(size) = size {
            let hint = scan.shards.get(&id).and_then(|file| file.hint.as_ref()).map(|(_, hint)| hint);
            let (path, modified) = state.map(|(_, state)| (state.path.as_str(), state.modified_ns))
                .or_else(|| hint.map(|hint| (hint.path.as_str(), hint.modified_ns)))
                .unwrap_or(("", 0));
            if tree.ensure_file(&tx, id, path, size, modified)? {
                known_lengths.insert(id);
                exact_sizes.insert(id, size);
                tx.execute("UPDATE nodes SET size = ?2, modified_ns = max(modified_ns, ?3) WHERE id = ?1", params![id, size, modified])?;
            }
        }
    }
    for (&id, pack) in &scan.packs {
        tx.execute(
            "INSERT INTO small_packs (pack_id, disk_idx, stored_len, raw_len, codec, live_bytes, live_count, created_ns, replica_disk_idx, total_count, total_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, ?6, ?7, ?8, ?9)
             ON CONFLICT(pack_id) DO UPDATE SET disk_idx = excluded.disk_idx,
             replica_disk_idx = excluded.replica_disk_idx,
             stored_len = excluded.stored_len, raw_len = excluded.raw_len, codec = excluded.codec,
             total_count = excluded.total_count, total_bytes = excluded.total_bytes",
            params![
                id,
                pack.disk,
                pack.stored_len,
                pack.raw_len,
                pack.codec,
                pack.created_ns,
                pack.replica,
                pack.total_count,
                pack.total_bytes,
            ],
        )?;
    }

    let mut shards = scan.shards;
    for (&id, file) in &mut shards {
        let recovered = log.get(&id);
        let obsolete = |idx, generation| {
            let shrunk = delta.files.get(&id).into_iter().flat_map(|file| &file.shrinks)
                .chain(recovered.into_iter().flat_map(|file| &file.shrinks))
                .any(|&(first, cutoff)| idx >= first && generation < cutoff);
            shrunk || recovered.and_then(|file| file.state).is_some_and(|(gen, state)| {
                generation < gen && (idx >= state.logical_size.div_ceil(stripe_size) || is_logged_zero(state, idx))
            })
        };
        file.stripes.retain(|&idx, (_, stripe)| !obsolete(idx, stripe.write_gen));
        file.corrupt_stripes.retain(|&idx, generation| !obsolete(idx, *generation));
        file.corrupt_stripes.retain(|idx, generation| {
            file.stripes.get(idx).is_none_or(|(_, stripe)| stripe.write_gen <= *generation)
        });
        if known_lengths.contains(&id) {
            tx.execute("DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2",
                params![id, exact_sizes[&id].div_ceil(stripe_size)])?;
        }
        if tree.nodes.contains_key(&id) {
            // Ignore historical frames superseded by an indexed hole or truncate.
            let mut current = tx.prepare(
                "SELECT 1 FROM stripe_map WHERE file_id = ?1 AND stripe_idx = ?2
                 AND disk_idx = ?3 AND disk_offset = ?4 AND stored_len = ?5 AND codec = ?6
                 AND (write_gen = 0 OR write_gen = ?7)",
            )?;
            let mut keep = BTreeMap::new();
            for (idx, (disk, stripe)) in std::mem::take(&mut file.stripes) {
                if stripe.write_gen >= backup_next_gen || file.verified_replacements.contains(&idx) || current.exists(params![
                    id, idx, disk, stripe.payload_offset, stripe.stored_len, stripe.codec as u8, stripe.write_gen
                ])? {
                    keep.insert(idx, (disk, stripe));
                }
            }
            file.stripes = keep;
        }
    }
    for (id, packed) in scan.packed {
        let tail_idx = packed.file_offset / stripe_size;
        let size = packed.file_offset + packed.len as u64;
        let journaled = delta.files.get(&id);
        if pending_dirty
            .range((id, tail_idx)..=(id, u64::MAX))
            .any(|(&key, _)| !supersedes_dirty(key, packed.generation))
            || delta.deleted.contains(&id)
            || log.get(&id).is_some_and(|file| file.deleted
                || file.shrinks.iter().any(|&(first, cutoff)| tail_idx >= first && packed.generation < cutoff)
                || file.state.is_some_and(|(gen, state)| packed.generation < gen
                    && (size != state.logical_size || is_logged_zero(state, tail_idx))))
            || journaled.is_some_and(|file| {
                file.shrinks
                    .iter()
                    .any(|&(_, cutoff)| packed.generation < cutoff)
            })
        {
            continue;
        }
        let current_pack: Option<u64> = tx
            .query_row(
                "SELECT write_gen FROM small_pack_entries WHERE file_id = ?1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        if current_pack.is_some_and(|current| current >= packed.generation)
            || shards.get(&id).is_some_and(|file| {
                file.stripes.range(tail_idx..).any(|(_, (_, stripe))| stripe.write_gen >= packed.generation)
                    || file.corrupt_stripes.range(tail_idx..).any(|(_, &gen)| gen >= packed.generation)
            })
            || (tree.nodes.contains_key(&id)
                && current_pack.is_none()
                && packed.generation < backup_next_gen)
            || tree.was_deleted(id, backup_next_id, packed.generation, backup_next_gen)
            || !tree.ensure_file(&tx, id, &packed.path, size, packed.modified_ns)?
        {
            continue;
        }
        if journaled.is_none_or(|file| packed.generation >= file.next_write_gen) {
            tx.execute(
                "UPDATE nodes SET size = ?2, modified_ns = max(modified_ns, ?3), tier = 0 WHERE id = ?1",
                params![id, size, packed.modified_ns],
            )?;
        } else if journaled.is_some_and(|file| file.size != size) {
            continue;
        }
        tx.execute(
            "DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2",
            params![id, tail_idx],
        )?;
        truncate_rebuilt_zeros(&tx, id, tail_idx)?;
        clear_recovered_ranges(&tx, id, [(packed.file_offset, size)])?;
        tx.execute(
            "DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2",
            params![id, tail_idx],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO small_pack_entries (file_id, pack_id, offset_in_pack, len, write_gen, file_offset)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                id,
                packed.pack,
                packed.offset,
                packed.len,
                packed.generation,
                packed.file_offset,
            ],
        )?;
    }

    let mut inferred_zeros = BTreeMap::new();
    let mut corrupt_missing = Vec::new();
    let mut unidentified = HashSet::new();
    for (id, mut file) in shards {
        if delta.deleted.contains(&id) || log.get(&id).is_some_and(|file| file.deleted) {
            continue;
        }
        let journaled = delta.files.get(&id);
        let current_pack: Option<(u64, u64)> = tx.query_row(
            "SELECT file_offset, write_gen FROM small_pack_entries WHERE file_id = ?1",
            [id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        if let Some((offset, generation)) = current_pack {
            let first = offset / stripe_size;
            if file.stripes.range(first..).any(|(_, (_, stripe))| stripe.write_gen >= generation)
                || file.corrupt_stripes.range(first..).any(|(_, &gen)| gen >= generation) {
                tx.execute("DELETE FROM small_pack_entries WHERE file_id = ?1", [id])?;
            } else {
                file.stripes.retain(|idx, _| *idx < first);
                file.corrupt_stripes.retain(|idx, _| *idx < first);
            }
        }
        let last = file.stripes.keys().chain(file.corrupt_stripes.keys()).copied().max();
        let Some((last, newest)) = last.zip(file.newest()) else {
            if file.had_unidentified_corrupt && tree.nodes.contains_key(&id) {
                unidentified.insert(id);
            }
            continue;
        };
        if tree.was_deleted(id, backup_next_id, newest, backup_next_gen) {
            continue;
        }
        let (path, modified_ns) = file
            .hint
            .as_ref()
            .map_or(("", 0), |(_, hint)| (&hint.path, hint.modified_ns));
        let size = (last + 1) * settings.stripe_size as u64;
        let size = if known_lengths.contains(&id) {
            exact_sizes[&id]
        } else {
            journaled.filter(|file| newest < file.next_write_gen).map_or(size, |file| file.size)
        };
        if !tree.ensure_file(&tx, id, path, size, modified_ns)? {
            report.skipped_corrupt += 1;
            continue;
        }
        if file.had_unidentified_corrupt {
            unidentified.insert(id);
        }
        for idx in file.corrupt_stripes.keys().copied() {
            file.stripes.remove(&idx);
            let (disk, offset) = file.corrupt_locations[&idx];
            // A backed-up extent at this location can still be served by verified RAID5 parity.
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM stripe_map WHERE file_id = ?1 AND stripe_idx = ?2
                    AND disk_idx = ?3 AND disk_offset = ?4)",
                params![id, idx, disk, offset],
                |row| row.get::<_, bool>(0),
            )? {
                tx.execute("DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx = ?2", params![id, idx])?;
                corrupt_missing.push((id, idx));
            }
        }
        let mut extents = Vec::with_capacity(file.stripes.len());
        let mut recovered = Vec::new();
        let mut first = 0;
        let mut zeros = Vec::new();
        let mut clear_dirty =
            tx.prepare("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx = ?2")?;
        for (idx, (disk, stripe)) in file.stripes {
            if !known_lengths.contains(&id) && !file.had_unidentified_corrupt {
                add_zero_range(&mut zeros, first, idx - first);
            }
            first = idx + 1;
            if supersedes_dirty((id, idx), stripe.write_gen) {
                clear_dirty.execute(params![id, idx])?;
                if stripe.write_gen >= backup_next_gen {
                    recovered.push((idx * stripe_size, (idx + 1) * stripe_size));
                }
            }
            extents.push((
                (id, idx),
                StripeExtent {
                    disk_idx: disk as usize,
                    disk_offset: stripe.payload_offset,
                    stored_len: stripe.stored_len as usize,
                    codec: stripe.codec,
                    write_gen: stripe.write_gen,
                },
            ));
        }
        for idx in file.corrupt_stripes.keys().copied() {
            subtract_zero_range(&mut zeros, idx, idx + 1);
        }
        if !zeros.is_empty() {
            inferred_zeros.insert(id, zeros);
        }
        put_extents(&tx, &extents)?;
        clear_recovered_ranges(&tx, id, recovered)?;
        tx.execute(
            "UPDATE nodes SET size = max(size, ?2), tier = CASE WHEN EXISTS (
                SELECT 1 FROM dirty_stripes WHERE file_id = ?1
             ) THEN tier ELSE 0 END WHERE id = ?1",
            params![id, size],
        )?;
        report.recovered_stripes += extents.len() as u64;
    }

    for (&id, file) in &log {
        let Some((gen, state)) = file.state.filter(|_| !file.deleted) else {
            continue;
        };
        if let Some(metadata) = file.metadata {
            tx.execute(
                "UPDATE nodes SET attributes = ?2, created_ns = ?3, accessed_ns = ?4
                 WHERE id = ?1 AND kind = 0",
                params![id, metadata.attributes, metadata.created_ns, metadata.accessed_ns],
            )?;
        }
        if evidence.get(&id).is_none_or(|&newest| gen >= newest) {
            tx.execute(
                "UPDATE nodes SET modified_ns = ?2 WHERE id = ?1 AND kind = 0",
                params![id, state.modified_ns],
            )?;
        }
    }

    // Discard references to missing members and packs from the old snapshot.
    // A relocated pack with a valid physical copy was updated above.
    for id in query_ids(&tx, "SELECT pack_id FROM small_packs")? {
        if !scan.packs.contains_key(&id) {
            tx.execute("DELETE FROM small_pack_entries WHERE pack_id = ?1", [id])?;
            tx.execute("DELETE FROM small_packs WHERE pack_id = ?1", [id])?;
        }
    }
    let (live_dirty, missing_dirty, legacy_stage) = check_stage(&tx, settings, mask, report)?;
    let apply_writes = !report.dry_run;
    restore_protection(&tx, &roots, settings, mask, &live_dirty, report, measure, apply_writes,
        &scan.verified_extents, io_stats)?;
    corrupt_missing.retain(|key| !live_dirty.contains(key));
    record_missing_dirty(&tx, stripe_size, corrupt_missing)?;
    record_log_gaps(&tx, stripe_size, &known_lengths, &unidentified, &log, inferred_zeros, &missing_dirty)?;
    for id in query_ids(&tx, "SELECT member_id FROM members")? {
        if !roots.contains_key(&(id as u32))
            && (settings.raid_mode != RaidMode::Raid5 || !report.missing_members.contains(&(id as u32)))
        {
            tx.execute("DELETE FROM members WHERE member_id = ?1", [id])?;
        }
    }
    let local_tail_issues = clean_local_state(&tx, settings, mask, target_tails, &known_lengths, report)?;
    record_missing_dirty(&tx, stripe_size, missing_dirty)?;
    for id in query_ids(&tx, "SELECT id FROM nodes WHERE kind = 0")? {
        let gaps = crate::meta::coverage_gaps(&tx, id, stripe_size)?;
        if !gaps.is_empty() {
            let mut query = tx.prepare_cached("SELECT offset, len FROM lost_ranges WHERE file_id = ?1")?;
            let mut ranges = query.query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (start, end) in gaps {
                ranges.push((start * stripe_size, (end - start) * stripe_size));
            }
            let size = tx.query_row("SELECT size FROM nodes WHERE id = ?1", [id], |row| row.get(0))?;
            put_lost_ranges(&tx, id, &normalize_ranges(ranges.into_iter(), size))?;
        }
    }
    tree.relocate_invalid_names(&tx)?;
    tx.execute_batch(
        "UPDATE small_packs SET
            live_bytes = (SELECT coalesce(sum(len), 0) FROM small_pack_entries WHERE pack_id = small_packs.pack_id),
            live_count = (SELECT count(*) FROM small_pack_entries WHERE pack_id = small_packs.pack_id);",
    )?;
    let gen = report.used_backup_gen.unwrap_or(0);
    tx.execute(
        "UPDATE meta_state SET next_file_id = max(next_file_id, ?3, (SELECT max(id)+1 FROM nodes)),
            next_member_id = (SELECT max(member_id)+1 FROM members),
            settings = ?1, generation = max(generation, ?2) + 1, explicit_zero_coverage = 1 WHERE id = 1",
        params![serde_json::to_string(settings)?, gen, tree.next_directory],
    )?;
    tx.execute(
        "UPDATE pack_state SET next_pack_id = (SELECT coalesce(max(pack_id), 0)+1 FROM small_packs),
            next_write_gen = max(next_write_gen, (SELECT coalesce(max(write_gen), 0)+1 FROM small_pack_entries)),
            last_backup_gen = ?1 WHERE id = 1",
        [gen],
    )?;
    summarize_recovery(&tx, stripe_size, &evidence, &legacy_stage, &local_tail_issues, &known_lengths,
        &generation_conflicts, &mut tree, report)?;
    tx.commit()?;
    Ok(())
}

fn query_ids(tx: &Transaction<'_>, sql: &str) -> Result<Vec<u64>> {
    let mut stmt = tx.prepare(sql)?;
    let ids = stmt.query_map([], |row| row.get(0))?;
    Ok(ids.collect::<rusqlite::Result<_>>()?)
}

fn pending_dirty_generations(tx: &Transaction<'_>) -> Result<BTreeMap<StripeKey, (u64, Option<u32>)>> {
    Ok(read_dirty_entries(tx)?.into_iter().map(|(key, generation, crc)| (key, (generation, crc))).collect())
}

fn check_stage(
    tx: &Transaction<'_>,
    settings: &PoolManifest,
    mask: Option<PayloadMask>,
    report: &mut RebuildReport,
) -> Result<(HashSet<StripeKey>, Vec<StripeKey>, HashSet<u64>)> {
    let stripe_size = settings.stripe_size;
    let mut live = HashSet::new();
    let mut missing = Vec::new();
    let mut corrupt = Vec::new();
    let mut legacy = HashSet::new();
    let mut stage = crate::stage::StageStore::read_only(settings.meta_dir.clone(), mask);
    let mut buf = vec![0; stripe_size];
    let mut last_id = None;
    let mut available = 0;
    for ((id, idx), (_, crc)) in pending_dirty_generations(tx)? {
        if last_id != Some(id) {
            available = available_len(&crate::stage::path(&settings.meta_dir, id))? / stripe_size as u64;
            last_id = Some(id);
        }
        if idx >= available {
            missing.push((id, idx));
            continue;
        }
        if let Some(expected) = crc {
            match stage.read_verified(&settings.pool_id, id, idx, stripe_size, expected, &mut buf) {
                Ok(true) => {}
                Ok(false) => {
                    report.skipped_corrupt += 1;
                    corrupt.push((id, idx));
                    continue;
                }
                Err(error) if matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof) => {
                    missing.push((id, idx));
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            legacy.insert(id);
        }
        live.insert((id, idx));
    }
    let mut delete =
        tx.prepare("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx = ?2")?;
    for &(id, idx) in missing.iter().chain(&corrupt) {
        delete.execute(params![id, idx])?;
    }
    record_missing_dirty(tx, stripe_size as u64, corrupt)?;
    Ok((live, missing, legacy))
}

fn record_missing_dirty(
    tx: &Transaction<'_>,
    stripe_size: u64,
    missing_dirty: Vec<StripeKey>,
) -> Result<()> {
    let mut insert = tx.prepare(
        "INSERT INTO lost_ranges (file_id, offset, len)
         SELECT id, ?2, min(?3, size - ?2) FROM nodes WHERE id = ?1 AND size > ?2
         ON CONFLICT(file_id, offset) DO UPDATE SET len = max(len, excluded.len)",
    )?;
    for (id, idx) in missing_dirty {
        let offset = idx.saturating_mul(stripe_size);
        if offset < i64::MAX as u64 {
            insert.execute(params![id, offset, stripe_size])?;
        }
    }
    Ok(())
}

enum LocalTailIssue {
    UnverifiedLegacy,
    Corrupt(String),
    IoError(io::Error),
}

fn clean_local_state(
    tx: &Transaction<'_>,
    settings: &PoolManifest,
    mask: Option<PayloadMask>,
    target_tails: &HashMap<u64, Option<LocalTailMeta>>,
    known_lengths: &HashSet<u64>,
    report: &mut RebuildReport,
) -> Result<HashMap<u64, LocalTailIssue>> {
    let stripe_size = settings.stripe_size as u64;
    tx.execute(
        "DELETE FROM small_pack_entries WHERE NOT EXISTS (
            SELECT 1 FROM nodes WHERE id = file_id AND file_offset = size - size % ?1 AND len = size % ?1
        )",
        [stripe_size],
    )?;
    let mut stmt = tx.prepare(
        "SELECT id, size,
            (SELECT count(*) FROM stripe_map WHERE file_id = nodes.id) +
            (SELECT count(*) FROM dirty_stripes WHERE file_id = nodes.id) +
            (SELECT count(*) FROM lost_ranges WHERE file_id = nodes.id) +
            EXISTS(SELECT 1 FROM zero_ranges WHERE file_id = nodes.id)
            , EXISTS(SELECT 1 FROM small_pack_entries WHERE file_id = nodes.id
                AND small_pack_entries.file_offset = size - size % ?1 AND len = size % ?1),
            t.file_offset, t.tail_len, t.write_gen, t.crc32
         FROM nodes LEFT JOIN local_tails t ON nodes.id = t.file_id WHERE kind = 0 AND size > 0",
    )?;
    let files = stmt
        .query_map([stripe_size], |row| {
            Ok((
                row.get::<_, u64>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, u64>(2)?,
                row.get::<_, bool>(3)?,
                read_tail_meta(row, 4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut issues = HashMap::new();
    for (id, size, stripe_count, packed_tail, snapshot_tail) in files {
        let full_stripes = size / stripe_size;
        let tail_len = size % stripe_size;
        let offset = size - tail_len;
        let local_tail = target_tails.get(&id).copied().unwrap_or(snapshot_tail);
        let tail_ok = if tail_len == 0 || packed_tail {
            tx.execute("DELETE FROM local_tails WHERE file_id = ?1", [id])?;
            true
        } else {
            if local_tail != snapshot_tail {
                if let Some(meta) = local_tail {
                    tx.execute(
                        "INSERT OR REPLACE INTO local_tails (file_id, file_offset, tail_len, write_gen, crc32)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![id, meta.file_offset, meta.tail_len, meta.write_gen, meta.crc32],
                    )?;
                } else {
                    tx.execute("DELETE FROM local_tails WHERE file_id = ?1", [id])?;
                }
            }
            match tail::verify_local_tail(
                &settings.meta_dir, mask.as_ref(), &settings.pool_id, id, offset, tail_len as usize,
                local_tail, &mut TailReadBytes::default(),
            ) {
                TailVerifyOutcome::Valid(_) => true,
                TailVerifyOutcome::UnverifiedLegacy(_) => {
                    issues.insert(id, LocalTailIssue::UnverifiedLegacy);
                    true
                }
                TailVerifyOutcome::Corrupt(reason) => {
                    report.skipped_corrupt += 1;
                    issues.insert(id, LocalTailIssue::Corrupt(reason));
                    false
                }
                TailVerifyOutcome::IoError(error) if error.kind() == io::ErrorKind::NotFound => false,
                TailVerifyOutcome::IoError(error) => {
                    report.local_tail_io_errors += 1;
                    issues.insert(id, LocalTailIssue::IoError(error));
                    false
                }
            }
        };
        let known_length = known_lengths.contains(&id) || issues.contains_key(&id);
        if stripe_count == 0 && !packed_tail && (full_stripes > 0 || !tail_ok) && !known_length {
            tx.execute("DELETE FROM nodes WHERE id = ?1", [id])?;
            report.unrecoverable_files += 1;
        } else if !tail_ok && (full_stripes > 0 || known_length) {
            tx.execute(
                "INSERT OR REPLACE INTO lost_ranges (file_id, offset, len) VALUES (?1, ?2, ?3)",
                params![id, full_stripes * stripe_size, tail_len],
            )?;
        }
    }
    // Operations in a snapshot are historical. Replaying their cleanup
    // against the newly scanned locations can truncate or remove valid data.
    tx.execute_batch(
        "DELETE FROM pending_add; DELETE FROM pending_remove;
         DELETE FROM pending_relocation; DELETE FROM pending_reclaim;
         DELETE FROM pending_compaction; DELETE FROM pending_cleanup;
         DELETE FROM pending_pack_cleanup; DELETE FROM pending_parity_compaction; DELETE FROM ssd_undo;",
    )?;
    Ok(issues)
}

fn restore_protection(
    tx: &Transaction<'_>,
    roots: &BTreeMap<u32, &PathBuf>,
    settings: &PoolManifest,
    mask: Option<PayloadMask>,
    live_dirty: &HashSet<StripeKey>,
    report: &mut RebuildReport,
    measure: &impl Fn(&Path) -> io::Result<(u64, u64)>,
    apply_writes: bool,
    verified: &HashSet<VerifiedExtent>,
    io_stats: &mut RebuildIoStats,
) -> Result<()> {
    let mut query = tx.prepare(
        "SELECT file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec, write_gen FROM stripe_map
         WHERE codec != ?1 ORDER BY file_id, stripe_idx",
    )?;
    let rows = query.query_map([StoredCodec::Zero as u8], |row| {
        let codec = StoredCodec::try_from(row.get::<_, u8>(5)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok((
            (row.get(0)?, row.get(1)?),
            StripeExtent {
                write_gen: row.get(6)?,
                disk_idx: row.get(2)?,
                disk_offset: row.get(3)?,
                stored_len: row.get(4)?,
                codec,
            },
        ))
    })?;
    let mut extents = rows.collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    let size = settings.stripe_size;
    let groups = if settings.raid_mode == RaidMode::Raid5 {
        tx.execute(
            "DELETE FROM parity_groups WHERE parity_len != stripe_size OR write_gen != group_id",
            [],
        )?;
        parity::all_groups(tx)?
    } else {
        Vec::new()
    };
    let mut reader = ShardReaderCache::new(roots, size, mask, Some(pool_fingerprint(&settings.pool_id)), io_stats);
    let checks = extents.iter().map(|(&key, &extent)| (key, extent))
        .chain(groups.iter().flat_map(|group| group.stripes.iter().copied()));
    let mut pending = Vec::new();
    for (key, extent) in checks {
        if verified.contains(&extent_identity(key, extent)) {
            reader.stats.verified_extents_reused += 1;
        } else {
            pending.push((key, extent));
        }
    }
    let plan = ShardReadPlan::new(&mut pending, size);
    let failed: HashSet<_> = pending.into_iter()
        .filter(|&(key, extent)| reader.read_member_stripe(key, extent, &plan).is_err())
        .map(|(key, extent)| extent_identity(key, extent))
        .collect();
    let damaged: HashSet<_> = extents.iter()
        .filter_map(|(&key, &extent)| failed.contains(&extent_identity(key, extent)).then_some(key))
        .collect();

    let mut protected = HashSet::new();
    for group in groups {
        let mut disks = HashSet::from([group.disk as usize]);
        let mut current = Vec::new();
        let mut unavailable = 0;
        let mut historical_ok = true;
        let file = group.stripes.first().map(|(key, _)| key.0);
        for &(key, extent) in &group.stripes {
            if !disks.insert(extent.disk_idx)
                || Some(key.0) != file
                || extent.codec == StoredCodec::Zero
            {
                historical_ok = false;
                break;
            }
            if extents.get(&key) == Some(&extent) {
                current.push(key);
                unavailable += usize::from(damaged.contains(&key));
            } else if failed.contains(&extent_identity(key, extent)) {
                historical_ok = false;
                break;
            }
        }
        let mut valid = false;
        if group.size == size && !current.is_empty() && historical_ok && unavailable <= 1 {
            if let Some(root) = roots.get(&group.disk) {
                valid = verify_parity_file(&root.join("data/parity.par"), &group, mask).is_ok();
            }
        }
        if valid {
            protected.extend(current);
        } else {
            tx.execute("DELETE FROM parity_groups WHERE group_id = ?1", [group.id])?;
        }
    }
    let mut insert_lost = tx.prepare(
        "INSERT OR IGNORE INTO lost_ranges
         SELECT id, ?2, min(?3, size - ?2) FROM nodes WHERE id = ?1 AND size > ?2",
    )?;
    for key @ (file, idx) in damaged {
        if protected.contains(&key) && !live_dirty.contains(&key) {
            continue;
        }
        if !live_dirty.contains(&key) {
            if roots.contains_key(&(extents[&key].disk_idx as u32)) {
                report.skipped_corrupt += 1;
            }
            insert_lost.execute(params![file, idx * size as u64, size])?;
            if settings.raid_mode == RaidMode::Raid5 {
                report.unprotected_stripes += 1;
            }
        }
        tx.execute(
            "DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx = ?2",
            params![file, idx],
        )?;
        extents.remove(&key);
    }

    // A zero extent describes a hole even when its originally assigned disk is gone.
    for disk in query_ids(tx, "SELECT member_id FROM members")? {
        if !roots.contains_key(&(disk as u32)) {
            tx.execute(
                "UPDATE stripe_map SET disk_idx = ?1 WHERE disk_idx = ?2 AND codec = ?3",
                params![
                    roots.first_key_value().unwrap().0,
                    disk,
                    StoredCodec::Zero as u8
                ],
            )?;
        }
    }

    if settings.raid_mode != RaidMode::Raid5 {
        return Ok(());
    }
    let can_regenerate = report.missing_members.is_empty() && roots.len() >= 2;
    let mut unprotected = BTreeMap::<u64, BTreeMap<u32, Vec<(StripeKey, StripeExtent)>>>::new();
    for (key, extent) in extents {
        if !protected.contains(&key) {
            report.unprotected_stripes += 1;
            if can_regenerate {
                unprotected
                    .entry(key.0)
                    .or_default()
                    .entry(extent.disk_idx as u32)
                    .or_default()
                    .push((key, extent));
            }
        }
    }
    if unprotected.is_empty() {
        return Ok(());
    }
    let mut free = roots.iter().map(|(&disk, root)| {
        let (total, avail) = measure(root)
            .map_err(|err| crate::error::member_io(disk as usize, err))?;
        Ok((disk, avail.saturating_sub(reserved(total, settings.reserve_percent))))
    }).collect::<Result<BTreeMap<_, _>>>()?;
    let parity_frame_len = (parity::HEADER_LEN + size) as u64;
    for mut file in unprotected.into_values() {
        let mut reads: Vec<_> = file.values().flatten().copied().collect();
        let plan = ShardReadPlan::new(&mut reads, size);
        for extents in file.values_mut() {
            extents.sort_unstable_by_key(|(_, extent)| std::cmp::Reverse(extent.disk_offset));
        }
        while !file.is_empty() {
            let Some((&disk, avail)) = free.iter_mut()
                .filter(|(disk, avail)| **avail >= parity_frame_len
                    && (!file.contains_key(disk) || file.len() >= 2))
                .max_by_key(|(disk, avail)| (!file.contains_key(disk), **avail, std::cmp::Reverse(**disk)))
            else {
                break;
            };
            let mut xor = vec![0; size];
            let mut stripes = Vec::new();
            for (&member, extents) in &mut file {
                if member == disk {
                    continue;
                }
                let (key, extent) = extents.pop().unwrap();
                if let Ok(plain) = reader.read_member_stripe(key, extent, &plan) {
                    parity::xor_into(&mut xor, &plain);
                    stripes.push((key, extent));
                }
            }
            file.retain(|_, extents| !extents.is_empty());
            if stripes.is_empty() {
                continue;
            }
            let mut group = Group {
                id: parity::allocate_group_id(tx)?,
                disk,
                offset: 0,
                size,
                crc: 0,
                stripes,
            };
            if apply_writes {
                let frame = group.frame(xor, mask);
                group.offset = match append_parity_frame(&roots[&disk].join("data/parity.par"), &frame) {
                    Ok(offset) => offset,
                    Err(err) if err.kind() == io::ErrorKind::StorageFull => {
                        *avail = 0;
                        continue;
                    }
                    Err(err) => return Err(crate::error::member_io(disk as usize, err)),
                };
            }
            *avail -= parity_frame_len;
            parity::insert(tx, &group)?;
            report.estimated_parity_bytes += parity_frame_len;
            report.regenerated_parity_groups += 1;
            report.unprotected_stripes -= group.stripes.len() as u64;
        }
    }
    Ok(())
}

const SHARD_READ_CACHE_LIMIT: usize = 64;
const SHARD_READ_MAX_GAP: u64 = 4 * 1024;
const SHARD_READ_MAX_CHUNK: u64 = 1024 * 1024;

type ShardKey = (u32, u64);

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct ReadChunk {
    shard: ShardKey,
    start: u64,
    end: u64,
}

fn extent_bounds(extent: StripeExtent, size: usize) -> Option<(u64, u64)> {
    if extent.stored_len == 0 || extent.stored_len > size {
        return None;
    }
    Some((
        extent.disk_offset.checked_sub(STRIPE_HEADER_LEN as u64)?,
        extent.disk_offset.checked_add(extent.stored_len as u64)?,
    ))
}

struct ShardReadPlan(HashMap<VerifiedExtent, ReadChunk>);

impl ShardReadPlan {
    fn new(extents: &mut Vec<(StripeKey, StripeExtent)>, size: usize) -> Self {
        extents.sort_unstable_by_key(|&(key, extent)| {
            (
                extent.disk_idx,
                key.0,
                extent.disk_offset,
                key.1,
                extent.stored_len,
                extent.codec as u8,
            )
        });
        extents.dedup();
        let mut chunks = HashMap::new();
        let mut current: Option<ReadChunk> = None;
        let mut frames = Vec::new();
        for &(key, extent) in extents.iter() {
            let Some((start, end)) = extent_bounds(extent, size) else {
                continue;
            };
            let shard = (extent.disk_idx as u32, key.0);
            if let Some(chunk) = current.as_mut().filter(|chunk| {
                chunk.shard == shard
                    && start <= chunk.end.saturating_add(SHARD_READ_MAX_GAP)
                    && end.saturating_sub(chunk.start) <= SHARD_READ_MAX_CHUNK
            }) {
                chunk.end = chunk.end.max(end);
            } else {
                if let Some(chunk) = current {
                    chunks.extend(frames.drain(..).map(|frame| (frame, chunk)));
                }
                current = Some(ReadChunk { shard, start, end });
            }
            frames.push(extent_identity(key, extent));
        }
        if let Some(chunk) = current {
            chunks.extend(frames.into_iter().map(|frame| (frame, chunk)));
        }
        Self(chunks)
    }
}

struct ShardReaderCache<'a> {
    roots: &'a BTreeMap<u32, &'a PathBuf>,
    files: LruCache<ShardKey, File>,
    chunks: LruCache<ReadChunk, Vec<u8>>,
    missing: HashSet<ShardKey>,
    size: usize,
    mask: Option<PayloadMask>,
    frame_pool: Option<PoolFingerprint>,
    stats: &'a mut RebuildIoStats,
}

impl<'a> ShardReaderCache<'a> {
    fn new(
        roots: &'a BTreeMap<u32, &'a PathBuf>,
        size: usize,
        mask: Option<PayloadMask>,
    frame_pool: Option<PoolFingerprint>,
        stats: &'a mut RebuildIoStats,
    ) -> Self {
        let limit = NonZeroUsize::new(SHARD_READ_CACHE_LIMIT).unwrap();
        Self {
            roots,
            files: LruCache::new(limit),
            chunks: LruCache::new(limit),
            missing: HashSet::new(),
            size,
            mask,
            frame_pool,
            stats,
        }
    }

    fn read_chunk(&mut self, chunk: ReadChunk) -> io::Result<Vec<u8>> {
        let (disk, id) = chunk.shard;
        if self.missing.contains(&chunk.shard) {
            return Err(io::ErrorKind::NotFound.into());
        }
        if !self.files.contains(&chunk.shard) {
            let root = self.roots.get(&disk).ok_or(io::ErrorKind::NotFound)?;
            if self.files.len() == self.files.cap().get() {
                self.files.pop_lru();
            }
            self.stats.file_opens += 1;
            let file = File::open(shard_path(root, id)).inspect_err(|error| {
                if error.kind() == io::ErrorKind::NotFound {
                    self.missing.insert(chunk.shard);
                }
            })?;
            self.files.put(chunk.shard, file);
        }
        let mut file = CountedReader {
            inner: self.files.get_mut(&chunk.shard).unwrap(),
            bytes_read: 0,
            read_calls: 0,
        };
        file.seek(SeekFrom::Start(chunk.start))?;
        let mut frame = vec![0; (chunk.end - chunk.start) as usize];
        let result = file.read_exact(&mut frame);
        self.stats.usb_bytes_read += file.bytes_read;
        self.stats.read_calls += file.read_calls;
        // Preserve complete frames before a short read, including on a truncated shard.
        if result.is_ok() || file.bytes_read > 0 {
            frame.truncate(file.bytes_read as usize);
            Ok(frame)
        } else {
            result.map(|()| frame)
        }
    }

    fn read_member_stripe(
        &mut self,
        key @ (file, idx): StripeKey,
        extent: StripeExtent,
        plan: &ShardReadPlan,
    ) -> Result<Vec<u8>> {
        let invalid = || PoolError::InvalidPoolState(format!("unreadable stripe ({file}, {idx})"));
        let (start, end) = extent_bounds(extent, self.size).ok_or_else(invalid)?;
        let chunk = plan
            .0
            .get(&extent_identity(key, extent))
            .copied()
            .ok_or_else(invalid)?;
        let fallback;
        let frame = if chunk.end - chunk.start > SHARD_READ_MAX_CHUNK {
            fallback = self.read_chunk(chunk)?;
            &fallback
        } else {
            let window = (start - chunk.start) as usize..(end - chunk.start) as usize;
            if !self.chunks.contains(&chunk) {
                let bytes = self.read_chunk(chunk).unwrap_or_default();
                self.chunks.put(chunk, bytes);
            }
            match self.chunks.get(&chunk).and_then(|bytes| bytes.get(window)) {
                Some(frame) => frame,
                None => {
                    if chunk.start == start && chunk.end == end {
                        return Err(invalid());
                    }
                    fallback = self.read_chunk(ReadChunk {
                        start,
                        end,
                        ..chunk
                    })?;
                    &fallback
                }
            }
        };
        if frame.len() as u64 != end - start {
            return Err(invalid());
        }
        if let Some(pool) = self.frame_pool {
            check_frame_pool(frame, file, pool)?;
        }
        verify_extent_frame(frame, file, idx, extent, self.mask.is_some())?;
        let mut payload = frame[STRIPE_HEADER_LEN..].to_vec();
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_STRIPE, file, idx, 0, &mut payload);
        }
        let mut plain = vec![0; self.size];
        crate::compress::decompress_stripe(extent.codec, &payload, self.size, &mut plain)?;
        Ok(plain)
    }
}

fn verify_parity_file(path: &Path, group: &Group, mask: Option<PayloadMask>) -> Result<()> {
    let mut frame = vec![0; parity::HEADER_LEN + group.size];
    read_frame(path, group.offset, &mut frame)?;
    group.decode(frame, mask)?;
    Ok(())
}

fn read_frame(path: &Path, offset: u64, frame: &mut [u8]) -> io::Result<()> {
    let mut file = fs::File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(frame)
}

fn normalize_ranges(ranges: impl Iterator<Item = (u64, u64)>, size: u64) -> Vec<(u64, u64)> {
    let mut merged = Vec::<(u64, u64)>::new();
    for (offset, len) in ranges {
        let end = offset.saturating_add(len).min(size);
        if offset >= end {
            continue;
        }
        match merged.last_mut() {
            Some((start, len)) if offset <= *start + *len => {
                *len = (*len).max(end - *start);
            }
            _ => merged.push((offset, end - offset)),
        }
    }
    merged
}

fn clear_recovered_ranges(
    tx: &Transaction<'_>,
    id: u64,
    recovered: impl IntoIterator<Item = (u64, u64)>,
) -> Result<()> {
    let mut recovered = recovered.into_iter().peekable();
    if recovered.peek().is_none() {
        return Ok(());
    }
    let mut query = tx
        .prepare_cached("SELECT offset, len FROM lost_ranges WHERE file_id = ?1 ORDER BY offset")?;
    let rows = query
        .query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !rows.is_empty() {
        let mut ranges = normalize_ranges(rows.iter().copied(), u64::MAX);
        let repaired =
            normalize_ranges(recovered.map(|(start, end)| (start, end - start)), u64::MAX);
        for (start, len) in repaired {
            subtract_range(&mut ranges, start, start + len);
        }
        if rows != ranges {
            put_lost_ranges(tx, id, &ranges)?;
        }
    }
    Ok(())
}

fn summarize_recovery(
    tx: &Transaction<'_>,
    stripe_size: u64,
    evidence: &BTreeMap<u64, u64>,
    legacy_stage: &HashSet<u64>,
    local_tail_issues: &HashMap<u64, LocalTailIssue>,
    known_lengths: &HashSet<u64>,
    generation_conflicts: &HashSet<u64>,
    tree: &mut RecoveryTree,
    report: &mut RebuildReport,
) -> Result<()> {
    let mut query = tx.prepare(
        "WITH RECURSIVE paths(id, path) AS (
            SELECT id, '' FROM nodes WHERE id = 1
            UNION ALL
            SELECT n.id, CASE WHEN p.path = '' THEN n.name ELSE p.path || '/' || n.name END
            FROM nodes n JOIN paths p ON n.parent_id = p.id WHERE n.id != 1
         )
         SELECT n.id, p.path, n.size FROM nodes n
         JOIN paths p ON p.id = n.id WHERE n.kind = 0 ORDER BY n.id",
    )?;
    let mut losses =
        tx.prepare("SELECT file_id, offset, len FROM lost_ranges ORDER BY file_id, offset")?;
    let mut by_file = BTreeMap::<u64, Vec<_>>::new();
    let mut rows = losses.query([])?;
    while let Some(row) = rows.next()? {
        by_file
            .entry(row.get(0)?)
            .or_default()
            .push((row.get(1)?, row.get(2)?));
    }
    drop(rows);
    let mut stale = tx.prepare(
        "SELECT stripe_idx FROM stripe_map WHERE file_id = ?1
         AND stripe_idx BETWEEN ?2 AND ?3 AND codec != ?4 ORDER BY stripe_idx",
    )?;
    let mut has_pack = tx.prepare("SELECT 1 FROM small_pack_entries WHERE file_id = ?1")?;
    for file in query.query_map([], |row| {
        Ok((row.get(0)?, row.get::<_, String>(1)?, row.get(2)?))
    })? {
        let (id, path, size) = file?;
        let mut lost_ranges = Vec::new();
        if let Some(raw) = by_file.remove(&id) {
            let normalized = normalize_ranges(raw.iter().copied(), size);
            if normalized != raw {
                put_lost_ranges(tx, id, &normalized)?;
            }
            let mut push = |kind, start, end| {
                if start < end {
                    lost_ranges.push(LostRange {
                        file_id: id,
                        path: path.clone(),
                        offset: start,
                        len: end - start,
                        kind,
                    });
                }
            };
            for (start, len) in normalized {
                let end = start + len;
                // Unreadable USB extents were removed during protection recovery.
                // A surviving nonzero extent inside a lost range is an older copy,
                // including when the range was already recorded in the backup.
                let stale_usb_stripes = stale
                    .query_map(
                        params![
                            id,
                            start / stripe_size,
                            (end - 1) / stripe_size,
                            StoredCodec::Zero as u8
                        ],
                        |row| row.get::<_, u64>(0),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let stale_ranges = normalize_ranges(
                    stale_usb_stripes.into_iter().map(|idx| {
                        let stripe_start = idx * stripe_size;
                        let offset = stripe_start.max(start);
                        (offset, (stripe_start + stripe_size).min(end) - offset)
                    }),
                    size,
                );
                let mut offset = start;
                for (stale_start, stale_len) in stale_ranges {
                    push(LostRangeKind::Missing, offset, stale_start);
                    offset = stale_start + stale_len;
                    push(LostRangeKind::StaleUsbAvailable, stale_start, offset);
                }
                push(LostRangeKind::Missing, offset, end);
            }
        }
        let lost_bytes = lost_ranges.iter().map(|range| range.len).sum();
        let has_stale = lost_ranges
            .iter()
            .any(|range| range.kind == LostRangeKind::StaleUsbAvailable);
        let mut notes = Vec::new();
        if let Some(original) = tree.original_paths.remove(&id) {
            notes.push(format!("original_path: {original}"));
        }
        if has_stale {
            notes.push("stale_usb_available".into());
        }
        if legacy_stage.contains(&id) {
            notes.push("unverified_legacy_stage".into());
        }
        let tail_issue = local_tail_issues.get(&id);
        match tail_issue {
            Some(LocalTailIssue::UnverifiedLegacy) => notes.push("unverified_legacy_tail".into()),
            Some(LocalTailIssue::Corrupt(reason)) => notes.push(reason.clone()),
            Some(LocalTailIssue::IoError(error)) => notes.push(format!("local_tail_io_error: {error}")),
            None => {}
        }
        let unknown_length = report.used_backup_gen.is_none() && !known_lengths.contains(&id)
            && !has_pack.exists([id])?;
        if unknown_length {
            report.loss_bytes_unknown = true;
            notes.push("length_unverified_without_backup".into());
        }
        let generation_conflict = generation_conflicts.contains(&id);
        if generation_conflict {
            report.loss_bytes_unknown = true;
            notes.push("generation_conflict".into());
        }
        let path_conflict = tree.path_conflicts.remove(&id).is_some();
        if path_conflict {
            report.loss_bytes_unknown = true;
            notes.push("path_conflict".into());
        }
        let status = if path_conflict || generation_conflict || unknown_length || (lost_ranges.is_empty()
            && (legacy_stage.contains(&id) || matches!(tail_issue, Some(LocalTailIssue::UnverifiedLegacy)))) {
            report.unverifiable_files += 1;
            FileRecoveryStatus::Unverifiable
        } else if lost_ranges.is_empty() {
            report.recovered_files += 1;
            FileRecoveryStatus::Recovered
        } else if size > 0
            && lost_bytes == size
            && lost_ranges
                .iter()
                .all(|range| range.kind == LostRangeKind::StaleUsbAvailable)
        {
            report.stale_only_files += 1;
            FileRecoveryStatus::StaleOnly
        } else {
            report.partial_files += 1;
            FileRecoveryStatus::PartialLoss
        };
        report.lost_bytes += lost_bytes;
        report.lost_ranges.extend(lost_ranges.iter().cloned());
        report.file_reports.push(FileRecoveryReport {
            file_id: id,
            path,
            size,
            status,
            evidence_gen: evidence.get(&id).copied().or(report.used_backup_gen),
            lost_bytes: (!(unknown_length || generation_conflict || path_conflict)).then_some(lost_bytes),
            lost_ranges,
            notes,
        });
    }
    // An unresolved operation can refer to a directory or to a node with no
    // surviving entry. Include it even though it is absent from the file query.
    for (&id, path) in &tree.path_conflicts {
        report.loss_bytes_unknown = true;
        report.unverifiable_files += 1;
        report.file_reports.push(FileRecoveryReport {
            file_id: id,
            path: path.clone(),
            size: 0,
            status: FileRecoveryStatus::Unverifiable,
            evidence_gen: evidence.get(&id).copied().or(report.used_backup_gen),
            lost_bytes: None,
            lost_ranges: Vec::new(),
            notes: vec!["path_conflict".into()],
        });
    }
    report.file_reports.sort_unstable_by_key(|file| file.file_id);
    Ok(())
}

fn available_len(path: &Path) -> io::Result<u64> {
    match path.metadata() {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

struct RecoveryTree {
    nodes: HashMap<u64, RecoveryNode>,
    children: HashMap<(u64, String), u64>,
    next_directory: u64,
    path_conflicts: BTreeMap<u64, String>,
    original_paths: HashMap<u64, String>,
}

struct RecoveryNode {
    parent: u64,
    name: String,
    kind: NodeKind,
}

impl RecoveryTree {
    fn load(tx: &Transaction<'_>, scan: &Scan) -> Result<Self> {
        let mut tree = Self {
            nodes: HashMap::new(),
            children: HashMap::new(),
            path_conflicts: BTreeMap::new(),
            original_paths: HashMap::new(),
            next_directory: scan
                .packed
                .keys()
                .chain(scan.shards.keys())
                .chain([&scan.max_recovery_id, &1])
                .copied()
                .max()
                .unwrap_or(1)
                + 1,
        };
        for record in scan.recovery_records.values() {
            let reserved = match &record.op {
                Operation::Rename(rename) => rename.parent_id.max(rename.replaced_id.unwrap_or(0)),
                Operation::DirCreate(state) => state.parent_id,
                _ => continue,
            };
            tree.next_directory = tree.next_directory.max(reserved + 1);
        }
        let next_file_id = tx.query_row(
            "SELECT next_file_id FROM meta_state WHERE id = 1",
            [],
            |row| row.get(0),
        )?;
        tree.next_directory = tree.next_directory.max(next_file_id);
        let mut stmt = tx.prepare("SELECT id, parent_id, name, kind FROM nodes")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id: u64 = row.get(0)?;
            let name: String = row.get(2)?;
            let kind = if row.get::<_, u8>(3)? == 0 {
                NodeKind::File
            } else {
                NodeKind::Directory
            };
            tree.add_node(id, row.get(1)?, name, kind);
            tree.next_directory = tree.next_directory.max(id + 1);
        }
        Ok(tree)
    }

    fn was_deleted(&self, id: u64, next_id: u64, generation: u64, next_gen: u64) -> bool {
        id < next_id && generation < next_gen && !self.nodes.contains_key(&id)
    }

    fn add_node(&mut self, id: u64, parent: u64, name: String, kind: NodeKind) {
        self.children.insert((parent, name_key(&name)), id);
        self.nodes.insert(id, RecoveryNode { parent, name, kind });
    }

    fn remove_node(&mut self, tx: &Transaction<'_>, id: u64) -> Result<()> {
        tx.execute("DELETE FROM nodes WHERE id = ?1", [id])?;
        if let Some(node) = self.nodes.remove(&id) {
            self.children.remove(&(node.parent, name_key(&node.name)));
        }
        Ok(())
    }

    fn ancestors(&self, id: u64) -> impl Iterator<Item = u64> + '_ {
        std::iter::successors(self.nodes.get(&id).map(|node| node.parent), |&parent| {
            let node = self.nodes.get(&parent)?;
            (parent != 1).then_some(node.parent)
        })
        .take(self.nodes.len())
    }

    fn path_at(&self, parent: u64, name: &str) -> String {
        let mut parts = vec![name];
        for id in std::iter::once(parent).chain(self.ancestors(parent)) {
            if id == 1 {
                break;
            }
            if let Some(node) = self.nodes.get(&id) {
                parts.push(&node.name);
            }
        }
        parts.reverse();
        parts.join("/")
    }

    fn move_node(
        &mut self,
        tx: &Transaction<'_>,
        id: u64,
        parent: u64,
        name: &str,
        modified_ns: i64,
    ) -> Result<()> {
        let node = self.nodes.get_mut(&id).unwrap();
        tx.execute(
            "UPDATE nodes SET parent_id = ?2, name = ?3, modified_ns = max(modified_ns, ?4)
             WHERE id = ?1",
            params![id, parent, name, modified_ns],
        )?;
        self.children.remove(&(node.parent, name_key(&node.name)));
        self.children.insert((parent, name_key(name)), id);
        node.parent = parent;
        node.name = name.to_owned();
        Ok(())
    }

    fn rename_node(&mut self, tx: &Transaction<'_>, id: u64, rename: &RenameState) -> Result<bool> {
        let Some(node) = self.nodes.get(&id) else {
            return Ok(false);
        };
        let parent = rename.parent_id;
        if rename.kind != u8::from(node.kind == NodeKind::Directory)
            || self.nodes.get(&parent).is_none_or(|node| node.kind != NodeKind::Directory)
            || parent == id
            || (parent != 1 && !self.ancestors(parent)
                .take_while(|&ancestor| ancestor != id)
                .any(|ancestor| ancestor == 1))
        {
            return Ok(false);
        }
        let key = (parent, name_key(&rename.name));
        let occupant = self.children.get(&key).copied().filter(|&other| other != id);
        if occupant.is_some() && occupant != rename.replaced_id {
            return Ok(false);
        }
        if let Some(victim) = rename.replaced_id {
            if let Some(target) = self.nodes.get(&victim) {
                if occupant != Some(victim) || target.kind != node.kind
                    || (target.kind == NodeKind::Directory
                        && self.children.keys().any(|&(parent, _)| parent == victim))
                {
                    return Ok(false);
                }
                self.remove_node(tx, victim)?;
            }
        }
        self.move_node(tx, id, parent, &rename.name, rename.modified_ns)?;
        if rename.kind == 1 {
            tx.execute("UPDATE nodes SET modified_ns = ?2 WHERE id = ?1", params![id, rename.modified_ns])?;
        }
        Ok(true)
    }

    fn place_directory(
        &mut self,
        tx: &Transaction<'_>,
        id: u64,
        state: &DirectoryState,
    ) -> Result<bool> {
        let metadata = state.metadata;
        if let Some(node) = self.nodes.get(&id) {
            if node.kind != NodeKind::Directory || node.parent != state.parent_id || node.name != state.name {
                return Ok(false);
            }
            tx.execute(
                "UPDATE nodes SET attributes = ?2, created_ns = ?3, modified_ns = ?4, accessed_ns = ?5
                 WHERE id = ?1",
                params![id, metadata.attributes, metadata.created_ns, metadata.modified_ns, metadata.accessed_ns],
            )?;
            return Ok(true);
        }
        if self.nodes.get(&state.parent_id).is_none_or(|node| node.kind != NodeKind::Directory)
            || self.children.contains_key(&(state.parent_id, name_key(&state.name)))
        {
            return Ok(false);
        }
        let mut entry = recovered_entry(id, state.parent_id, &state.name, NodeKind::Directory, 0, metadata.modified_ns);
        entry.attributes = metadata.attributes;
        entry.created_ns = metadata.created_ns;
        entry.accessed_ns = metadata.accessed_ns;
        insert(tx, &entry)?;
        self.add_node(id, state.parent_id, state.name.clone(), NodeKind::Directory);
        Ok(true)
    }

    fn ensure_file(
        &mut self,
        tx: &Transaction<'_>,
        id: u64,
        path: &str,
        size: u64,
        modified_ns: i64,
    ) -> Result<bool> {
        if let Some(kind) = self.nodes.get(&id) {
            return Ok(kind.kind == NodeKind::File);
        }
        if self.place_file_at_path(tx, id, path, size, modified_ns)? {
            return Ok(true);
        }
        self.place_fallback_file(tx, id, size, modified_ns)
    }

    fn place_file_at_path(
        &mut self,
        tx: &Transaction<'_>,
        id: u64,
        path: &str,
        size: u64,
        time: i64,
    ) -> Result<bool> {
        if let Ok(parts) = path_parts(path) {
            if self.place_file(tx, id, &parts, size, time)? {
                return Ok(true);
            }
            if parts.iter().all(|part| valid_name(part)) {
                return Ok(false);
            }
        }
        if !self.place_fallback_file(tx, id, size, time)? {
            return Ok(false);
        }
        self.original_paths.insert(id, path.to_owned());
        Ok(true)
    }

    fn place_fallback_file(
        &mut self,
        tx: &Transaction<'_>,
        id: u64,
        size: u64,
        modified_ns: i64,
    ) -> Result<bool> {
        if self.nodes.get(&id).is_some_and(|node| node.kind != NodeKind::File) {
            return Ok(false);
        }
        let name = format!("{id:016x}.bin");
        if self.place_file(tx, id, &["recovered", &name], size, modified_ns)? {
            return Ok(true);
        }
        // Even the fallback directory or name can be claimed by a real node.
        for suffix in 0u64.. {
            let name = format!("recovered-{id:016x}-{suffix}.bin");
            if self.place_file(tx, id, &[&name], size, modified_ns)? {
                return Ok(true);
            }
        }
        unreachable!()
    }

    fn relocate_invalid_names(&mut self, tx: &Transaction<'_>) -> Result<()> {
        // Keep legacy names during replay so renames and replacements can resolve
        // their original targets. Publish only names the mount can enumerate.
        let mut invalid: Vec<_> = self.nodes.iter()
            .filter_map(|(&id, node)| (id != 1 && !valid_name(&node.name)).then_some(id))
            .collect();
        if invalid.is_empty() {
            return Ok(());
        }
        invalid.sort_unstable();
        let invalid_dirs: HashSet<_> = invalid.iter().copied()
            .filter(|id| self.nodes[id].kind == NodeKind::Directory)
            .collect();
        for (&id, node) in &self.nodes {
            if node.kind == NodeKind::File && (!valid_name(&node.name)
                || self.ancestors(id).any(|parent| invalid_dirs.contains(&parent)))
            {
                self.original_paths.insert(id, self.path_at(node.parent, &node.name));
            }
        }
        for id in invalid {
            let node = &self.nodes[&id];
            if node.kind == NodeKind::File {
                self.place_fallback_file(tx, id, 0, 0)?;
            } else {
                let parent = node.parent;
                let name = (0u64..)
                    .map(|suffix| format!("recovered-{id:016x}-{suffix}"))
                    .find(|name| !self.children.contains_key(&(parent, name_key(name))))
                    .unwrap();
                self.move_node(tx, id, parent, &name, 0)?;
            }
        }
        Ok(())
    }

    fn place_file(
        &mut self,
        tx: &Transaction<'_>,
        id: u64,
        parts: &[&str],
        size: u64,
        time: i64,
    ) -> Result<bool> {
        let Some((&name, parents)) = parts.split_last() else {
            return Ok(false);
        };
        let mut parent = 1;
        for &dir in parents {
            let key = (parent, name_key(dir));
            if let Some(&child) = self.children.get(&key) {
                if self.nodes[&child].kind != NodeKind::Directory {
                    return Ok(false);
                }
                parent = child;
            } else {
                let child = self.next_directory;
                if !valid_sequence(child) {
                    return Err(PoolError::InvalidPoolState(
                        "file ID sequence exhausted".into(),
                    ));
                }
                self.next_directory += 1;
                insert(
                    tx,
                    &recovered_entry(child, parent, dir, NodeKind::Directory, 0, time),
                )?;
                self.add_node(child, parent, dir.to_owned(), NodeKind::Directory);
                parent = child;
            }
        }
        let key = (parent, name_key(name));
        if self.children.get(&key).is_some_and(|&other| other != id) {
            return Ok(false);
        }
        if let Some(node) = self.nodes.get(&id) {
            if node.kind != NodeKind::File {
                return Ok(false);
            }
            if node.parent != parent || node.name != name {
                self.move_node(tx, id, parent, name, time)?;
            }
            return Ok(true);
        }
        insert(
            tx,
            &recovered_entry(id, parent, name, NodeKind::File, size, time),
        )?;
        self.add_node(id, parent, name.to_owned(), NodeKind::File);
        Ok(true)
    }
}

fn recovered_entry(
    id: u64,
    parent_id: u64,
    name: &str,
    kind: NodeKind,
    size: u64,
    time: i64,
) -> FileEntry {
    FileEntry {
        id,
        parent_id,
        name: name.into(),
        kind,
        size,
        created_ns: time,
        modified_ns: time,
        accessed_ns: time,
        attributes: if kind == NodeKind::Directory { 0x10 } else { 0 },
        tier: FileTier::Normal,
        last_write_ns: time,
        random_writes: 0,
        incompressible: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::time::Duration;

    type DeltaTargetSetup = fn(&mut Connection) -> Option<Connection>;
    thread_local! {
        pub(super) static DELTA_TARGET_SETUP: Cell<Option<DeltaTargetSetup>> = const { Cell::new(None) };
    }

    #[test]
    fn loss_normalization_keeps_nonadjacent_stripes_separate() {
        let stripe = 4096;
        let expected = [(stripe, stripe), (3 * stripe, stripe), (5 * stripe, stripe)];
        assert_eq!(normalize_ranges(expected.into_iter(), 6 * stripe), expected);
    }

    use crate::{CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions};

    const STRIPE: usize = 4096;

    #[test]
    fn only_complete_recovery_chunks_can_replace_the_previous_zero_map() {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        PoolEngine::init(&roots, PoolInitOptions {
            meta_dir: Some(dir.path().join("source")),
            stripe_size: STRIPE,
            cache_mode: CacheMode::WriteThrough,
            payload_mask: false,
            reserve_percent: 0,
            ..Default::default()
        }).unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let id = pool.create_file("data", 0).unwrap().id;
        pool.write_at(id, 0, &[7; STRIPE]).unwrap();
        pool.flush_file(id).unwrap();
        pool.shutdown_with_mode(false).unwrap();

        let log = roots[0].join("data/file_meta.log");
        let prior = fs::read(&log).unwrap();
        let generation = 10_000;
        let frames = Record {
            file_id: id,
            write_gen: generation,
            op: Operation::SetStateV2(
                FileState {
                    logical_size: (3 * STRIPE) as u64,
                    modified_ns: 11,
                    path: "data".into(),
                    zero_ranges: (0..1_048_576).map(|idx| (idx * 2, 1)).collect(),
                },
                StateMetadata { attributes: 0, created_ns: 10, modified_ns: 11, accessed_ns: 12 },
            ),
        }.encode_frames(None).unwrap();
        assert_eq!(frames.len(), 5);

        for (label, indices) in [
            ("complete", &[0, 1, 2, 3, 4][..]),
            ("missing-middle", &[0, 1, 3, 4]),
            ("missing-last", &[0, 1, 2, 3]),
            ("duplicate", &[0, 1, 2, 2, 3, 4]),
        ] {
            let mut bytes = prior.clone();
            for &idx in indices {
                bytes.extend_from_slice(&frames[idx]);
            }
            fs::write(&log, bytes).unwrap();
            let rebuilt = dir.path().join(label);
            let report = rebuild_meta_from_members(&roots, &rebuilt, false).unwrap();
            let db = Connection::open(rebuilt.join(DB_NAME)).unwrap();
            let size: usize = db.query_row("SELECT size FROM nodes WHERE id = ?1", [id], |row| row.get(0)).unwrap();
            let zeros = read_zero_ranges(&db, id).unwrap();
            let mapped: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 0)",
                [id], |row| row.get(0),
            ).unwrap();
            if label == "complete" {
                assert_eq!(zeros, [(0, 1), (2, 1)]);
                assert!(!mapped);
                assert_eq!(size, 3 * STRIPE);
                assert!(report.warnings.is_empty());
            } else {
                assert!(zeros.is_empty());
                assert!(mapped);
                assert_eq!(size, STRIPE);
                assert_eq!(report.warnings.len(), 1);
                assert!(report.warnings[0].contains(&generation.to_string()));
            }
        }
    }

    fn limit_delta_pages(conn: &mut Connection) -> Option<Connection> {
        let pages: u64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0)).unwrap();
        conn.pragma_update(None, "max_page_count", pages).unwrap();
        None
    }

    fn lock_delta_target(conn: &mut Connection) -> Option<Connection> {
        conn.busy_timeout(Duration::ZERO).unwrap();
        let writer = Connection::open(conn.path().unwrap()).unwrap();
        writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
        Some(writer)
    }

    fn assert_delta_storage_failure(err: PoolError, expected: ErrorCode, kind: io::ErrorKind) {
        let PoolError::Io(err) = err else {
            panic!("expected target I/O failure, got {err:?}");
        };
        assert_eq!(err.kind(), kind);
        let failure = err.get_ref().unwrap().downcast_ref::<DeltaTargetError>().unwrap();
        assert_eq!(failure.stage, "apply");
        let PoolError::Sqlite(cause) = &failure.source else {
            panic!("expected original SQLite failure, got {failure:?}");
        };
        assert_eq!(cause.sqlite_error_code(), Some(expected));
        assert!(err.to_string().contains("delta replay (apply)"));
        assert!(err.to_string().contains(&cause.to_string()));
    }

    fn delta_storage_failure_keeps_original(
        setup: DeltaTargetSetup,
        expected: ErrorCode,
        kind: io::ErrorKind,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        let target = dir.path().join("target");
        let settings = PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(target.clone()),
                payload_mask: false,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        pool.create_file("original", 0).unwrap();
        pool.shutdown().unwrap();
        let original = fs::read(target.join(DB_NAME)).unwrap();
        let (members, _) = load_rebuild_members(&roots).unwrap();
        let scratch = Scratch::create(dir.path(), "delta-test-").unwrap();
        let mut report = RebuildReport::default();
        let (mut meta, snapshot_sha256) = restore_backup(&scratch.0, &members, &settings, None, &mut report, &disk_space)
            .unwrap();
        let base = report.used_backup_gen.unwrap();
        let end = base + 1;
        let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
        encoder.include_checksum(true).unwrap();
        for file_id in 100..356 {
            let record = MetaDeltaRecord {
                generation: end,
                op: MetaDeltaOp::Create,
                file_id,
                parent_id: 1,
                name: format!("file-{file_id}-{}", "a".repeat(180)),
                kind: 0,
                size: 0,
                previous_size: 0,
                attributes: 0,
                created_ns: 0,
                modified_ns: 0,
                accessed_ns: 0,
                next_write_gen: 1,
            };
            serde_json::to_writer(&mut encoder, &record).unwrap();
            encoder.write_all(b"\n").unwrap();
        }
        fs::write(
            roots[0].join(format!("meta_backups/delta_{base:016x}_{end:016x}.jsonl.zst")),
            encoder.finish().unwrap(),
        )
        .unwrap();

        let lock = setup(&mut meta.conn);
        let err = restore_delta(&mut meta, &members, &settings, None, snapshot_sha256, &mut report)
            .err()
            .expect("target SQLite error must abort delta recovery");
        drop(lock);
        assert_delta_storage_failure(err, expected, kind);
        assert_eq!(report.skipped_corrupt, 0);
        assert_eq!(report.unreadable_member_files, 0);
        let inserted: u64 = meta.conn
            .query_row("SELECT count(*) FROM nodes WHERE id >= 100", [], |row| row.get(0))
            .unwrap();
        assert_eq!(inserted, 0);

        DELTA_TARGET_SETUP.with(|hook| hook.set(Some(setup)));
        let result = rebuild_meta_from_members(&roots, &target, true);
        assert!(DELTA_TARGET_SETUP.with(|hook| hook.take()).is_none());
        assert_delta_storage_failure(result.unwrap_err(), expected, kind);
        assert_eq!(fs::read(target.join(DB_NAME)).unwrap(), original);
        assert!(!target.join("rebuild_backups").exists());
        assert!(fs::read_dir(&target).unwrap().all(|entry| {
            !entry.unwrap().file_name().to_string_lossy().starts_with(".rebuild-")
        }));
    }

    #[test]
    fn sqlite_full_during_delta_replay_aborts_before_publication() {
        delta_storage_failure_keeps_original(
            limit_delta_pages,
            ErrorCode::DiskFull,
            io::ErrorKind::StorageFull,
        );
    }

    #[test]
    fn sqlite_busy_during_delta_replay_aborts_before_publication() {
        delta_storage_failure_keeps_original(
            lock_delta_target,
            ErrorCode::DatabaseBusy,
            io::ErrorKind::Other,
        );
    }

    #[test]
    fn insufficient_decode_or_preservation_space_keeps_the_original_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        let roots = vec![dir.path().join("member")];
        let target = dir.path().join("target");
        let settings = PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(target.clone()),
                payload_mask: false,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        pool.create_file("original", 0).unwrap();
        pool.shutdown().unwrap();
        for (name, bytes) in [
            ("meta.db-wal", b"old wal".as_slice()),
            ("stage/file", b"original stage"),
            ("tails/file", b"original tail"),
        ] {
            let path = target.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }
        let original_paths = ["meta.db", "meta.db-wal", "stage/file", "tails/file"];
        let original = original_paths.map(|name| fs::read(target.join(name)).unwrap());
        let options = RebuildOptions {
            force: true,
            dry_run: false,
        };
        let scratch = Scratch::create(dir.path(), "decode-test-").unwrap();
        let (members, _) = load_rebuild_members(&roots).unwrap();
        let mut report = RebuildReport::default();
        let err = restore_backup(&scratch.0, &members, &settings, None, &mut report, &|_| {
            Ok((1024, 1024))
        })
        .err()
        .unwrap();
        assert!(matches!(err, PoolError::Io(err) if err.kind() == io::ErrorKind::StorageFull));
        assert_eq!(report.skipped_corrupt, 0);
        assert_eq!(fs::read_dir(&scratch.0).unwrap().count(), 0);

        for fail_on_scratch in [true, false] {
            let result = rebuild_with_space(&roots, &target, options.clone(), |path| {
                let is_scratch = path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(".rebuild-");
                let avail = if is_scratch == fail_on_scratch {
                    1024
                } else {
                    u64::MAX
                };
                Ok((u64::MAX, avail))
            });
            assert!(
                matches!(result, Err(PoolError::Io(err)) if err.kind() == io::ErrorKind::StorageFull)
            );
            assert_eq!(
                original,
                original_paths.map(|name| fs::read(target.join(name)).unwrap())
            );
            assert!(!target.join("rebuild_backups").exists());
        }
    }

    #[test]
    fn publish_failure_rolls_back_displaced_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let mut displaced = Scratch::create(dir.path(), "displaced-").unwrap();
        let replacement = Scratch::create(dir.path(), "replacement-").unwrap();
        for name in DB_FILES {
            fs::write(dir.path().join(name), name).unwrap();
        }
        fs::write(replacement.0.join(DB_NAME), b"replacement").unwrap();
        let err = replace_artifacts(
            dir.path(),
            &mut displaced,
            &DB_FILES,
            Some(&replacement.0),
            || Err(io::ErrorKind::PermissionDenied.into()),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        for name in DB_FILES {
            assert_eq!(fs::read(dir.path().join(name)).unwrap(), name.as_bytes());
        }
        assert_eq!(
            fs::read(replacement.0.join(DB_NAME)).unwrap(),
            b"replacement"
        );
    }

    #[test]
    fn p2_rebuild_reuses_verified_raw_and_compressed_shards() {
        use crate::CompressionCodec;
        for codec in [
            CompressionCodec::None,
            CompressionCodec::Lz4,
            CompressionCodec::Zstd,
        ] {
            for masked in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let roots = [dir.path().join("first"), dir.path().join("second")];
                let source = dir.path().join("source");
                PoolEngine::init(
                    &roots,
                    PoolInitOptions {
                        meta_dir: Some(source.clone()),
                        stripe_size: STRIPE,
                        cache_mode: CacheMode::WriteThrough,
                        compression: codec,
                        payload_mask: masked,
                        reserve_percent: 0,
                        ..Default::default()
                    },
                )
                .unwrap();
                let pool = PoolEngine::open(&roots).unwrap();
                let id = pool.create_file("many-stripes.bin", 0).unwrap().id;
                let count = 96u64;
                let data: Vec<_> = (1..=count)
                    .flat_map(|idx| vec![idx as u8; STRIPE])
                    .collect();
                pool.write_at(id, 0, &data).unwrap();
                pool.shutdown().unwrap();

                let (old_verify_bytes, min_codec, max_codec): (u64, u8, u8) =
                    Connection::open(source.join(DB_NAME)).unwrap().query_row(
                        "SELECT sum(stored_len + ?1), min(codec), max(codec) FROM stripe_map WHERE file_id = ?2",
                        params![STRIPE_HEADER_LEN, id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    ).unwrap();
                let expected_codec = match codec {
                    CompressionCodec::None => StoredCodec::Raw,
                    CompressionCodec::Lz4 => StoredCodec::Lz4,
                    CompressionCodec::Zstd => StoredCodec::Zstd,
                } as u8;
                assert_eq!((min_codec, max_codec), (expected_codec, expected_codec));
                let scanned_bytes: u64 = roots
                    .iter()
                    .map(|root| fs::metadata(shard_path(root, id)).unwrap().len())
                    .sum();

                let mut stats = RebuildIoStats::default();
                let target = dir.path().join("rebuilt");
                let start = std::time::Instant::now();
                let report = rebuild_with_io_stats(
                    &roots,
                    &target,
                    RebuildOptions::default(),
                    disk_space,
                    &mut stats,
                )
                .unwrap();
                let old_opens = roots.len() as u64 + count;
                let old_bytes = scanned_bytes + old_verify_bytes;
                eprintln!("P2 {codec:?} masked={masked}: opens {} vs {old_opens}, bytes {} vs {old_bytes}, reads {}, {:.3} ms",
                    stats.file_opens, stats.usb_bytes_read, stats.read_calls, start.elapsed().as_secs_f64() * 1000.0);
                assert_eq!(stats.file_opens, roots.len() as u64);
                assert_eq!(stats.usb_bytes_read, scanned_bytes);
                assert_eq!(stats.verified_extents_reused, count);
                assert!(stats.file_opens * 10 < old_opens);
                assert!(stats.usb_bytes_read * 3 < old_bytes * 2);
                assert_eq!(report.skipped_corrupt, 0);
                let pool = PoolEngine::open_with_options(
                    &roots,
                    crate::PoolOpenOptions {
                        meta_dir_override: Some(target),
                        ..Default::default()
                    },
                )
                .unwrap();
                let mut actual = vec![0; data.len()];
                assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), actual.len());
                assert_eq!(actual, data);
                pool.shutdown_with_mode(false).unwrap();
            }
        }
    }

    #[test]
    fn p2_fallback_merges_reads_and_preserves_complete_frames_before_eof() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let path = shard_path(&root, 2);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut bytes = Vec::new();
        let mut extents = Vec::new();
        for idx in 0..300 {
            let payload = vec![idx as u8; STRIPE];
            let header = crate::shard_frame::encode_stripe_header(
                2,
                idx,
                idx + 1,
                StoredCodec::Raw,
                false,
                &payload,
            );
            let disk_offset = (bytes.len() + header.len()) as u64;
            bytes.extend_from_slice(&header);
            bytes.extend_from_slice(&payload);
            extents.push((
                (2, idx),
                StripeExtent {
                    write_gen: 0,
                    disk_idx: 7,
                    disk_offset,
                    stored_len: STRIPE,
                    codec: StoredCodec::Raw,
                },
            ));
        }
        extents.reverse();
        let plan = ShardReadPlan::new(&mut extents, STRIPE);
        fs::write(&path, &bytes).unwrap();
        let roots = BTreeMap::from([(7, &root)]);
        let mut stats = RebuildIoStats::default();
        let mut reader = ShardReaderCache::new(&roots, STRIPE, None, None, &mut stats);
        for &(key, extent) in &extents {
            let plain = reader.read_member_stripe(key, extent, &plan).unwrap();
            assert_eq!(plain, vec![key.1 as u8; STRIPE]);
        }
        eprintln!(
            "P2 fallback: opens {} vs 300, reads {} vs 300, bytes {}",
            stats.file_opens, stats.read_calls, stats.usb_bytes_read
        );
        assert_eq!(stats.file_opens, 1);
        assert_eq!(stats.read_calls, 2);
        assert_eq!(stats.usb_bytes_read, bytes.len() as u64);

        fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        let mut stats = RebuildIoStats::default();
        let mut reader = ShardReaderCache::new(&roots, STRIPE, None, None, &mut stats);
        let (key, extent) = extents[298];
        assert!(reader.read_member_stripe(key, extent, &plan).is_ok());
        let (key, extent) = extents[299];
        assert!(reader.read_member_stripe(key, extent, &plan).is_err());
    }

    fn raid5_without_member_parity(dir: &Path) -> (Vec<PathBuf>, u64, u32, Vec<u8>) {
        let roots: Vec<_> = (0..3).map(|id| dir.join(format!("member{id}"))).collect();
        let meta = dir.join("source-meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid5,
                allow_shared_device_for_test: true,
                reserve_percent: 0,
                cache_mode: CacheMode::WriteThrough,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let file = pool.create_file("rebuild-protection.bin", 0).unwrap();
        let data: Vec<_> = (0..STRIPE).map(|idx| (idx % 251 + 1) as u8).collect();
        assert_eq!(pool.write_at(file.id, 0, &data).unwrap(), data.len());
        pool.shutdown().unwrap();

        let locked = crate::pool::lock_pool(&roots, Some(&meta)).unwrap();
        let extent = locked.meta.extent((file.id, 0)).unwrap();
        let data_member = extent.disk_idx as u32;
        drop(locked);

        // M-04 needs rebuild to regenerate protection from valid data extents.
        // Removing member-side snapshots and parity leaves those extents intact but unprotected.
        for root in &roots {
            let backups = root.join("meta_backups");
            if backups.exists() {
                fs::remove_dir_all(backups).unwrap();
            }
            let parity_file = root.join("data/parity.par");
            if parity_file.exists() {
                fs::remove_file(parity_file).unwrap();
            }
        }
        (roots, file.id, data_member, data)
    }

    #[test]
    fn m04_rebuild_places_regenerated_parity_on_a_member_that_can_fit_it() {
        // Regression M-04: regenerated RAID5 parity must be written only to a distinct
        // member with room for the full parity frame; data remains protected when one
        // eligible parity member has exact capacity (SOURCE_REVIEW_2026-12-02.md, M-04).
        let dir = tempfile::tempdir().unwrap();
        let (roots, _file_id, data_member, _data) = raid5_without_member_parity(dir.path());
        let candidates: Vec<_> = (0..roots.len() as u32)
            .filter(|&member| member != data_member)
            .collect();
        let bad_member = *candidates.first().unwrap();
        let parity_member = *candidates.last().unwrap();
        let meta_dir = dir.path().join("rebuilt-with-space");
        let frame_len = (parity::HEADER_LEN + STRIPE) as u64;
        let report = rebuild_with_space(&roots, &meta_dir, RebuildOptions::default(), |root| {
            let member = root
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap()
                .strip_prefix("member")
                .unwrap()
                .parse::<u32>()
                .unwrap();
            if member == bad_member {
                Ok((frame_len, frame_len - 1))
            } else if member == parity_member {
                Ok((frame_len, frame_len))
            } else {
                Ok((frame_len, 0))
            }
        })
        .unwrap();

        assert_eq!(report.regenerated_parity_groups, 1, "{report:?}");
        assert_eq!(report.unprotected_stripes, 0);
        let db = rusqlite::Connection::open(meta_dir.join(DB_NAME)).unwrap();
        let (disk, len): (u32, u64) = db
            .query_row(
                "SELECT parity_disk, parity_len FROM parity_groups",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(disk, parity_member);
        assert_eq!(len, STRIPE as u64);
        assert_ne!(disk, data_member);
    }

    #[test]
    fn m04_rebuild_leaves_stripes_unprotected_when_no_member_can_fit_parity() {
        // Regression M-04: if every member is short by one byte for a parity frame,
        // rebuild must preserve the data extents and report them as unprotected instead
        // of attempting an over-capacity parity append (SOURCE_REVIEW_2026-12-02.md, M-04).
        let dir = tempfile::tempdir().unwrap();
        let (roots, file_id, _data_member, data) = raid5_without_member_parity(dir.path());
        let meta_dir = dir.path().join("rebuilt-without-space");
        let frame_len = (parity::HEADER_LEN + STRIPE) as u64;
        let report = rebuild_with_space(&roots, &meta_dir, RebuildOptions::default(), |_| {
            Ok((frame_len, frame_len - 1))
        })
        .unwrap();

        assert_eq!(report.regenerated_parity_groups, 0);
        assert_eq!(report.unprotected_stripes, 1);
        let db = rusqlite::Connection::open(meta_dir.join(DB_NAME)).unwrap();
        let groups: u64 = db
            .query_row("SELECT count(*) FROM parity_groups", [], |row| row.get(0))
            .unwrap();
        let extents: u64 = db
            .query_row("SELECT count(*) FROM stripe_map WHERE codec != ?1", [StoredCodec::Zero as u8], |row| row.get(0))
            .unwrap();
        assert_eq!(groups, 0);
        assert_eq!(extents, 1, "capacity shortage does not discard valid data");
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                meta_dir_override: Some(meta_dir),
                ..Default::default()
            },
        )
        .unwrap();
        let mut actual = vec![0; data.len()];
        assert_eq!(pool.read_at(file_id, 0, &mut actual).unwrap(), data.len());
        assert_eq!(actual, data);
        pool.shutdown().unwrap();
    }
}
