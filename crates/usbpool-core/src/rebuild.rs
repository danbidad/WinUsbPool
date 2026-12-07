use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{self, Cursor, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use rusqlite::{params, OptionalExtension, Transaction};
use uuid::Uuid;

use crate::io::{append_parity_frame, rename_durable, shard_path, sync_parent};
use crate::mask::{PayloadMask, DOMAIN_META_BACKUP, DOMAIN_STRIPE};
use crate::meta::{
    insert, name_key, path_parts, put_extents, remove_if_present, MetaStore, StripeExtent, DB_NAME,
};
use crate::meta_backup::{
    backup_generation, delta_generations, read_delta, MetaDeltaOp, MetaDeltaRecord,
};
use crate::pack;
use crate::parity::{self, Group};
use crate::pool::{
    disk_space, hold_manifest, load_rebuild_members, read_manifest, reserved, resolve_meta_dir, ManifestRoot, MANIFEST_NAME,
};
use crate::shard_frame::{
    scan_shard_file, verify_extent_frame, FileHint, ScannedStripe, STRIPE_HEADER_LEN,
};
use crate::stage::StripeKey;
use crate::{
    FileEntry, FileTier, NodeKind, PoolError, PoolManifest, RaidMode, Result, StoredCodec,
};

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct LostRange {
    pub file_id: u64,
    pub path: String,
    pub offset: u64,
    pub len: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct RebuildReport {
    pub used_backup_gen: Option<u64>,
    pub recovered_files: u64,
    pub partial_files: u64,
    pub missing_members: Vec<u32>,
    pub lost_bytes: u64,
    pub lost_ranges: Vec<LostRange>,
    pub unprotected_stripes: u64,
    pub regenerated_parity_groups: u64,
    pub unrecoverable_files: u64,
    pub recovered_packs: u64,
    pub recovered_stripes: u64,
    pub skipped_corrupt: u64,
}

/// Reconstruct metadata from offline pool members. When using a new metadata directory,
/// pass it as the metadata override when opening the pool.
pub fn rebuild_meta_from_members(
    roots: &[PathBuf],
    meta_dir: &Path,
    force: bool,
) -> Result<RebuildReport> {
    rebuild_with_space(roots, meta_dir, force, disk_space)
}

fn rebuild_with_space(
    roots: &[PathBuf],
    meta_dir: &Path,
    force: bool,
    measure: impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> Result<RebuildReport> {
    let (members, roots) = load_rebuild_members(roots)?;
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
    let absolute = std::path::absolute(meta_dir)?;
    if let Some(parent) = absolute.ancestors().find(|dir| dir.is_dir()) {
        resolve_meta_dir(parent, &roots)?;
    }
    fs::create_dir_all(meta_dir)?;
    let meta_dir = resolve_meta_dir(meta_dir, &roots)?;
    let target = meta_dir.join(DB_NAME);
    if !force && target.try_exists()? {
        return Err(PoolError::AlreadyExists);
    }
    let mut settings = members[0].0.clone();
    settings.meta_dir = meta_dir.clone();
    let mask = settings
        .payload_mask_key
        .as_deref()
        .map(PayloadMask::from_hex)
        .transpose()?;
    let scratch = Scratch(meta_dir.join(format!(".rebuild-{}", Uuid::new_v4())));
    fs::create_dir(&scratch.0)?;
    let mut report = RebuildReport::default();
    let mut meta = restore_backup(&scratch.0, &members, &settings, mask.as_ref(), &mut report)?;
    let delta = restore_delta(&mut meta, &members, &settings, mask.as_ref(), &mut report)?;
    let scan = scan_members(&members, &settings, mask.as_ref(), &mut report)?;
    merge(&mut meta, &members, &settings, scan, &delta, mask, &mut report, &measure)?;
    meta.sync()?;
    drop(meta);

    let rebuilt = scratch.0.join(DB_NAME);
    fs::OpenOptions::new()
        .write(true)
        .open(&rebuilt)?
        .sync_all()?;
    if !force && target.try_exists()? {
        return Err(PoolError::AlreadyExists);
    }
    for suffix in ["-wal", "-shm"] {
        remove_if_present(&meta_dir.join(format!("{DB_NAME}{suffix}")))?;
    }
    if force || cfg!(windows) {
        rename_durable(&rebuilt, &target, force)?;
    } else {
        // Atomically publish only if the target is still vacant.
        fs::hard_link(&rebuilt, &target)?;
    }
    sync_parent(&target)?;
    Ok(report)
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        for name in [DB_NAME, "meta.db-wal", "meta.db-shm", "meta.db-journal"] {
            let _ = remove_if_present(&self.0.join(name));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

fn restore_backup(
    scratch: &Path,
    members: &[ManifestRoot],
    settings: &PoolManifest,
    mask: Option<&PayloadMask>,
    report: &mut RebuildReport,
) -> Result<MetaStore> {
    let mut backups = Vec::new();
    for (_, root) in members {
        for path in files_under(&root.join("meta_backups"), false)? {
            if let Some(gen) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(backup_generation)
            {
                backups.push((gen, path));
            }
        }
    }
    backups.sort_unstable_by(|a, b| b.cmp(a));
    let db = scratch.join(DB_NAME);
    for (gen, path) in backups {
        let mut bytes = fs::read(path)?;
        if let Some(mask) = mask {
            mask.apply(DOMAIN_META_BACKUP, gen, 0, 0, &mut bytes);
        }
        if let Ok(data) = zstd::stream::decode_all(Cursor::new(bytes)) {
            fs::write(&db, data)?;
            if gen < i64::MAX as u64 {
                if let Ok(meta) = MetaStore::open(scratch, &settings.pool_id) {
                    report.used_backup_gen = Some(gen);
                    return Ok(meta);
                }
            }
            for name in [DB_NAME, "meta.db-wal", "meta.db-shm", "meta.db-journal"] {
                remove_if_present(&scratch.join(name))?;
            }
        }
        report.skipped_corrupt += 1;
    }
    MetaStore::initialize(scratch, settings, 0)
}

#[derive(Default)]
struct DeltaReplay {
    deleted: HashSet<u64>,
    files: HashMap<u64, DeltaFile>,
    next_write_gen: u64,
}

#[derive(Default)]
struct DeltaFile {
    size: u64,
    next_write_gen: u64,
    shrinks: Vec<(u64, u64)>,
}

fn restore_delta(
    meta: &mut MetaStore,
    members: &[ManifestRoot],
    settings: &PoolManifest,
    mask: Option<&PayloadMask>,
    report: &mut RebuildReport,
) -> Result<DeltaReplay> {
    let Some(base) = report.used_backup_gen else {
        return Ok(DeltaReplay::default());
    };
    let mut journals = Vec::new();
    for (_, root) in members {
        for path in files_under(&root.join("meta_backups"), false)? {
            if let Some((start, end)) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(delta_generations)
                .filter(|&(start, end)| start <= base && end > base)
            {
                journals.push((end, start, path));
            }
        }
    }
    // A journal is cumulative. An earlier base can still cover this snapshot
    // if the snapshot reached USB before its local watermark was committed.
    journals.sort_unstable_by(|a, b| b.cmp(a));
    for (end, start, path) in journals {
        let restored = read_delta(&path, start, end, mask).and_then(|records| {
            let tx = meta.conn.transaction()?;
            let mut replay = DeltaReplay::default();
            for record in records
                .into_iter()
                .filter(|record| record.generation > base)
            {
                replay.apply(&tx, record, settings.stripe_size as u64)?;
            }
            tx.execute("UPDATE meta_state SET generation = ?1 WHERE id = 1", [end])?;
            tx.commit()?;
            Ok(replay)
        });
        match restored {
            Ok(replay) => return Ok(replay),
            Err(_) => report.skipped_corrupt += 1,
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
            || (id == 1 && !matches!(delta.op, MetaDeltaOp::SetAttrs))
        {
            return Err(malformed());
        }
        if matches!(delta.op, MetaDeltaOp::Delete) {
            tx.execute("DELETE FROM nodes WHERE id = ?1", [id])?;
            self.deleted.insert(id);
            self.files.remove(&id);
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
            insert(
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
            )?;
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
        if delta.kind == 0 {
            let file = self.files.entry(id).or_default();
            file.size = delta.size;
            file.next_write_gen = delta.next_write_gen;
            if matches!(delta.op, MetaDeltaOp::SetSize) && delta.size < delta.previous_size {
                let full = delta.size / stripe;
                file.shrinks.push((full, delta.next_write_gen));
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
    stripes: BTreeMap<u64, (u32, ScannedStripe)>,
}

#[derive(Default)]
struct Scan {
    packs: BTreeMap<u64, PackRecord>,
    packed: BTreeMap<u64, PackEntry>,
    shards: BTreeMap<u64, ShardFile>,
    max_gen: u64,
}

fn scan_members(
    members: &[ManifestRoot],
    settings: &PoolManifest,
    mask: Option<&PayloadMask>,
    report: &mut RebuildReport,
) -> Result<Scan> {
    let mut scan = Scan::default();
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
            let Ok(raw) = pack::decode(bytes, id, mask) else {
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
            let shard = scan_shard_file(&path, id)?;
            report.skipped_corrupt += shard.skipped_corrupt;
            let file = scan.shards.entry(id).or_default();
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
                scan.max_gen = scan.max_gen.max(stripe.write_gen);
                if file
                    .stripes
                    .get(&stripe.stripe_idx)
                    .is_none_or(|(_, old)| old.write_gen < stripe.write_gen)
                {
                    file.stripes.insert(stripe.stripe_idx, (disk, stripe));
                }
            }
        }
    }
    report.recovered_packs = scan.packs.len() as u64;
    Ok(scan)
}

fn merge(
    meta: &mut MetaStore,
    members: &[ManifestRoot],
    settings: &PoolManifest,
    scan: Scan,
    delta: &DeltaReplay,
    mask: Option<PayloadMask>,
    report: &mut RebuildReport,
    measure: &impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> Result<()> {
    let tx = meta.conn.transaction()?;
    let (backup_next_gen, backup_next_id): (u64, u64) = tx.query_row(
        "SELECT next_write_gen, next_file_id FROM pack_state CROSS JOIN meta_state",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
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
    let next_gen = (scan.max_gen + 1).max(backup_next_gen).max(delta.next_write_gen);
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

    let stripe_size = settings.stripe_size as u64;
    let mut shards = scan.shards;
    for (&id, file) in &mut shards {
        if let Some(journaled) = delta.files.get(&id) {
            file.stripes.retain(|idx, (_, stripe)| {
                !journaled.shrinks.iter().any(|&(first, cutoff)| *idx >= first && stripe.write_gen < cutoff)
            });
        }
        if tree.nodes.contains_key(&id) {
            // Ignore historical frames superseded by an indexed hole or truncate.
            let mut current = tx.prepare(
                "SELECT 1 FROM stripe_map WHERE file_id = ?1 AND stripe_idx = ?2
                 AND disk_idx = ?3 AND disk_offset = ?4 AND stored_len = ?5 AND codec = ?6",
            )?;
            let mut keep = BTreeMap::new();
            for (idx, (disk, stripe)) in std::mem::take(&mut file.stripes) {
                if stripe.write_gen >= backup_next_gen || current.exists(params![
                    id, idx, disk, stripe.payload_offset, stripe.stored_len, stripe.codec as u8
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
        if delta.deleted.contains(&id)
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
                "UPDATE nodes SET size = ?2, modified_ns = ?3, tier = 0 WHERE id = ?1",
                params![id, size, packed.modified_ns],
            )?;
        } else if journaled.is_some_and(|file| file.size != size) {
            continue;
        }
        tx.execute("DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2", params![id, tail_idx])?;
        tx.execute("DELETE FROM lost_ranges WHERE file_id = ?1 AND offset >= ?2", params![id, packed.file_offset])?;
        tx.execute("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2", params![id, tail_idx])?;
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

    for (id, mut file) in shards {
        if delta.deleted.contains(&id) {
            continue;
        }
        let journaled = delta.files.get(&id);
        let current_pack: Option<(u64, u64)> = tx.query_row(
            "SELECT file_offset, write_gen FROM small_pack_entries WHERE file_id = ?1",
            [id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        if let Some((offset, generation)) = current_pack {
            let first = offset / stripe_size;
            if file.stripes.range(first..).any(|(_, (_, stripe))| stripe.write_gen >= generation) {
                tx.execute("DELETE FROM small_pack_entries WHERE file_id = ?1", [id])?;
            } else {
                file.stripes.retain(|idx, _| *idx < first);
            }
        }
        let Some((&last, _)) = file.stripes.last_key_value() else {
            continue;
        };
        let newest = file
            .stripes
            .values()
            .map(|(_, stripe)| stripe.write_gen)
            .max()
            .unwrap();
        if tree.was_deleted(id, backup_next_id, newest, backup_next_gen) {
            continue;
        }
        let (path, modified_ns) = file
            .hint
            .as_ref()
            .map_or(("", 0), |(_, hint)| (&hint.path, hint.modified_ns));
        let size = (last + 1) * settings.stripe_size as u64;
        let size = journaled
            .filter(|file| newest < file.next_write_gen)
            .map_or(size, |file| file.size);
        if !tree.ensure_file(&tx, id, path, size, modified_ns)? {
            report.skipped_corrupt += 1;
            continue;
        }
        tx.execute(
            "UPDATE nodes SET size = max(size, ?2), tier = 0 WHERE id = ?1",
            params![id, size],
        )?;

        let mut extents = Vec::with_capacity(file.stripes.len());
        let mut first = 0;
        let mut put_zero =
            tx.prepare("INSERT OR IGNORE INTO stripe_map VALUES (?1, ?2, ?3, 0, 0, ?4)")?;
        let mut clear_dirty =
            tx.prepare("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx = ?2")?;
        for (idx, (disk, stripe)) in file.stripes {
            // Very large sparse gaps already read as zero without index rows.
            if idx - first <= 1_000_000 {
                for missing in first..idx {
                    put_zero.execute(params![
                        id,
                        missing,
                        members[0].0.member_id,
                        StoredCodec::Zero as u8
                    ])?;
                }
            }
            first = idx + 1;
            clear_dirty.execute(params![id, idx])?;
            extents.push((
                (id, idx),
                StripeExtent {
                    disk_idx: disk as usize,
                    disk_offset: stripe.payload_offset,
                    stored_len: stripe.stored_len as usize,
                    codec: stripe.codec,
                },
            ));
        }
        put_extents(&tx, &extents)?;
        for &((file, idx), _) in &extents {
            let offset = idx * settings.stripe_size as u64;
            tx.execute("DELETE FROM lost_ranges WHERE file_id = ?1 AND offset = ?2", params![file, offset])?;
        }
        report.recovered_stripes += extents.len() as u64;
    }

    // Discard references to missing members and packs from the old snapshot.
    // A relocated pack with a valid physical copy was updated above.
    for id in query_ids(&tx, "SELECT pack_id FROM small_packs")? {
        if !scan.packs.contains_key(&id) {
            tx.execute("DELETE FROM small_pack_entries WHERE pack_id = ?1", [id])?;
            tx.execute("DELETE FROM small_packs WHERE pack_id = ?1", [id])?;
        }
    }
    restore_protection(&tx, &roots, settings, mask, report, measure)?;
    for id in query_ids(&tx, "SELECT member_id FROM members")? {
        if !roots.contains_key(&(id as u32))
            && (settings.raid_mode != RaidMode::Raid5 || !report.missing_members.contains(&(id as u32)))
        {
            tx.execute("DELETE FROM members WHERE member_id = ?1", [id])?;
        }
    }
    clean_local_state(&tx, settings, report)?;
    tx.execute_batch(
        "UPDATE small_packs SET
            live_bytes = (SELECT coalesce(sum(len), 0) FROM small_pack_entries WHERE pack_id = small_packs.pack_id),
            live_count = (SELECT count(*) FROM small_pack_entries WHERE pack_id = small_packs.pack_id);",
    )?;
    let gen = report.used_backup_gen.unwrap_or(0);
    tx.execute(
        "UPDATE meta_state SET next_file_id = max(next_file_id, 2, (SELECT max(id)+1 FROM nodes)),
            next_member_id = (SELECT max(member_id)+1 FROM members),
            settings = ?1, generation = max(generation, ?2) + 1 WHERE id = 1",
        params![serde_json::to_string(settings)?, gen],
    )?;
    tx.execute(
        "UPDATE pack_state SET next_pack_id = (SELECT coalesce(max(pack_id), 0)+1 FROM small_packs),
            next_write_gen = max(next_write_gen, (SELECT coalesce(max(write_gen), 0)+1 FROM small_pack_entries)),
            last_backup_gen = ?1 WHERE id = 1",
        [gen],
    )?;
    tx.execute_batch(
        "DELETE FROM lost_ranges WHERE offset >= (SELECT size FROM nodes WHERE id = file_id);
         UPDATE lost_ranges SET len = min(len, (SELECT size FROM nodes WHERE id = file_id) - offset);",
    )?;
    summarize_lost_ranges(&tx, report)?;
    tx.commit()?;
    Ok(())
}

fn query_ids(tx: &Transaction<'_>, sql: &str) -> Result<Vec<u64>> {
    let mut stmt = tx.prepare(sql)?;
    let ids = stmt.query_map([], |row| row.get(0))?;
    Ok(ids.collect::<rusqlite::Result<_>>()?)
}

fn clean_local_state(
    tx: &Transaction<'_>,
    settings: &PoolManifest,
    report: &mut RebuildReport,
) -> Result<()> {
    let mut stmt =
        tx.prepare("SELECT file_id, max(stripe_idx) FROM dirty_stripes GROUP BY file_id")?;
    let dirty = stmt
        .query_map([], |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let stripe_size = settings.stripe_size as u64;
    for (id, last) in dirty {
        let len = available_len(&crate::stage::path(&settings.meta_dir, id))?;
        if len / stripe_size <= last {
            tx.execute(
                "DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2",
                params![id, len / stripe_size],
            )?;
        }
    }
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
            (SELECT count(*) FROM lost_ranges WHERE file_id = nodes.id)
            , EXISTS(SELECT 1 FROM small_pack_entries WHERE file_id = nodes.id
                AND file_offset = size - size % ?1 AND len = size % ?1)
         FROM nodes WHERE kind = 0 AND size > 0",
    )?;
    let files = stmt
        .query_map([stripe_size], |row| {
            Ok((
                row.get::<_, u64>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, u64>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, size, stripe_count, packed_tail) in files {
        let full_stripes = size / stripe_size;
        let tail_len = size % stripe_size;
        let tail_ok =
            tail_len == 0 || packed_tail || available_len(&crate::tail::path(&settings.meta_dir, id))? >= tail_len;
        if stripe_count == 0 && !packed_tail && (full_stripes > 0 || !tail_ok) {
            tx.execute("DELETE FROM nodes WHERE id = ?1", [id])?;
            report.unrecoverable_files += 1;
        } else if full_stripes > 0 && !tail_ok {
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
    Ok(())
}

fn restore_protection(
    tx: &Transaction<'_>,
    roots: &BTreeMap<u32, &PathBuf>,
    settings: &PoolManifest,
    mask: Option<PayloadMask>,
    report: &mut RebuildReport,
    measure: &impl Fn(&Path) -> io::Result<(u64, u64)>,
) -> Result<()> {
    let mut query = tx.prepare(
        "SELECT file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec FROM stripe_map
         WHERE codec != ?1 ORDER BY file_id, stripe_idx",
    )?;
    let rows = query.query_map([StoredCodec::Zero as u8], |row| {
        let codec = StoredCodec::try_from(row.get::<_, u8>(5)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok((
            (row.get(0)?, row.get(1)?),
            StripeExtent {
                disk_idx: row.get(2)?,
                disk_offset: row.get(3)?,
                stored_len: row.get(4)?,
                codec,
            },
        ))
    })?;
    let mut extents = rows.collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    let size = settings.stripe_size;
    let read_stripe = |key, extent| read_member_stripe(roots, key, extent, size, mask);
    let damaged: HashSet<_> = extents
        .iter()
        .filter_map(|(&key, &extent)| read_stripe(key, extent).err().map(|_| key))
        .collect();

    let mut protected = HashSet::new();
    if settings.raid_mode == RaidMode::Raid5 {
        tx.execute(
            "DELETE FROM parity_groups WHERE parity_len != stripe_size OR write_gen != group_id",
            [],
        )?;
        for group in parity::all_groups(tx)? {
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
                } else if read_stripe(key, extent).is_err() {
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
    }
    let mut insert_lost = tx.prepare(
        "INSERT OR IGNORE INTO lost_ranges
         SELECT id, ?2, min(?3, size - ?2) FROM nodes WHERE id = ?1 AND size > ?2",
    )?;
    for key @ (file, idx) in damaged {
        if protected.contains(&key) {
            continue;
        }
        if roots.contains_key(&(extents[&key].disk_idx as u32)) {
            report.skipped_corrupt += 1;
        }
        insert_lost.execute(params![file, idx * size as u64, size])?;
        if settings.raid_mode == RaidMode::Raid5 {
            report.unprotected_stripes += 1;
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
                if let Ok(plain) = read_stripe(key, extent) {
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
            let frame = group.frame(xor, mask);
            group.offset = match append_parity_frame(&roots[&disk].join("data/parity.par"), &frame) {
                Ok(offset) => offset,
                Err(err) if err.kind() == io::ErrorKind::StorageFull => {
                    *avail = 0;
                    continue;
                }
                Err(err) => return Err(crate::error::member_io(disk as usize, err)),
            };
            *avail -= frame.len() as u64;
            parity::insert(tx, &group)?;
            report.regenerated_parity_groups += 1;
            report.unprotected_stripes -= group.stripes.len() as u64;
        }
    }
    Ok(())
}

fn read_member_stripe(
    roots: &BTreeMap<u32, &PathBuf>,
    (file, idx): StripeKey,
    extent: StripeExtent,
    size: usize,
    mask: Option<PayloadMask>,
) -> Result<Vec<u8>> {
    let invalid = || PoolError::InvalidPoolState(format!("unreadable stripe ({file}, {idx})"));
    let root = roots.get(&(extent.disk_idx as u32)).ok_or_else(invalid)?;
    let offset = extent
        .disk_offset
        .checked_sub(STRIPE_HEADER_LEN as u64)
        .ok_or_else(invalid)?;
    if extent.stored_len == 0 || extent.stored_len > size {
        return Err(invalid());
    }
    let mut frame = vec![0; STRIPE_HEADER_LEN + extent.stored_len];
    read_frame(&shard_path(root, file), offset, &mut frame)?;
    verify_extent_frame(&frame, file, idx, extent, mask.is_some())?;
    let payload = &mut frame[STRIPE_HEADER_LEN..];
    if let Some(mask) = mask {
        mask.apply(DOMAIN_STRIPE, file, idx, 0, payload);
    }
    let mut plain = vec![0; size];
    crate::compress::decompress_stripe(extent.codec, payload, size, &mut plain)?;
    Ok(plain)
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

fn summarize_lost_ranges(tx: &Transaction<'_>, report: &mut RebuildReport) -> Result<()> {
    let mut query = tx.prepare(
        "WITH RECURSIVE paths(id, path) AS (
            SELECT id, '' FROM nodes WHERE id = 1
            UNION ALL
            SELECT n.id, CASE WHEN p.path = '' THEN n.name ELSE p.path || '/' || n.name END
            FROM nodes n JOIN paths p ON n.parent_id = p.id WHERE n.id != 1
         )
         SELECT l.file_id, p.path, l.offset, l.len FROM lost_ranges l
         JOIN paths p ON p.id = l.file_id ORDER BY l.file_id, l.offset",
    )?;
    report.lost_ranges = query
        .query_map([], |row| {
            Ok(LostRange {
                file_id: row.get(0)?,
                path: row.get(1)?,
                offset: row.get(2)?,
                len: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    report.lost_bytes = report.lost_ranges.iter().map(|range| range.len).sum();
    (report.partial_files, report.recovered_files) = tx.query_row(
        "SELECT (SELECT count(DISTINCT file_id) FROM lost_ranges),
            (SELECT count(*) FROM nodes WHERE kind = 0 AND NOT EXISTS
                (SELECT 1 FROM lost_ranges WHERE file_id = nodes.id))",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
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
    nodes: HashMap<u64, NodeKind>,
    children: HashMap<(u64, String), u64>,
    next_directory: u64,
}

impl RecoveryTree {
    fn load(tx: &Transaction<'_>, scan: &Scan) -> Result<Self> {
        let mut tree = Self {
            nodes: HashMap::new(),
            children: HashMap::new(),
            next_directory: scan
                .packed
                .keys()
                .chain(scan.shards.keys())
                .copied()
                .max()
                .unwrap_or(1)
                + 1,
        };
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
            tree.nodes.insert(id, kind);
            tree.children.insert((row.get(1)?, name_key(&name)), id);
            tree.next_directory = tree.next_directory.max(id + 1);
        }
        Ok(tree)
    }

    fn was_deleted(&self, id: u64, next_id: u64, generation: u64, next_gen: u64) -> bool {
        id < next_id && generation < next_gen && !self.nodes.contains_key(&id)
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
            return Ok(*kind == NodeKind::File);
        }
        if let Ok(parts) = path_parts(path) {
            if self.insert_path(tx, id, &parts, size, modified_ns)? {
                return Ok(true);
            }
        }
        let name = format!("{id:016x}.bin");
        if self.insert_path(tx, id, &["recovered", &name], size, modified_ns)? {
            return Ok(true);
        }
        // Even the fallback directory or name can be claimed by a real node.
        for suffix in 0u64.. {
            let name = format!("recovered-{id:016x}-{suffix}.bin");
            if self.insert_path(tx, id, &[&name], size, modified_ns)? {
                return Ok(true);
            }
        }
        unreachable!()
    }

    fn insert_path(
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
                if self.nodes[&child] != NodeKind::Directory {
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
                self.nodes.insert(child, NodeKind::Directory);
                self.children.insert(key, child);
                parent = child;
            }
        }
        let key = (parent, name_key(name));
        if self.children.contains_key(&key) {
            return Ok(false);
        }
        insert(
            tx,
            &recovered_entry(id, parent, name, NodeKind::File, size, time),
        )?;
        self.nodes.insert(id, NodeKind::File);
        self.children.insert(key, id);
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

    use crate::{CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions};

    const STRIPE: usize = 4096;

    fn raid5_without_member_parity(dir: &Path) -> (Vec<PathBuf>, u64, u32, Vec<u8>) {
        let roots: Vec<_> = (0..3).map(|id| dir.join(format!("member{id}"))).collect();
        let meta = dir.join("source-meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid5,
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
        let report = rebuild_with_space(&roots, &meta_dir, false, |root| {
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
        let report = rebuild_with_space(&roots, &meta_dir, false, |_| {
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
