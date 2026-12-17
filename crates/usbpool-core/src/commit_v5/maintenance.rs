//! Offline v5 maintenance. Working copies live on the same volumes as their
//! destinations. The local intent is the roll-forward point; a partial switch
//! cannot be opened as a normal pool.
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::codec::{Group, Operation};
use super::engine::{initialize, new_node, V5Pool};
use super::placement::{log_headroom, GROUP_LOG_BYTES, STRIPE_LOG_BYTES};
use super::replay::{scan_v5, View};
use super::storage::{RecoveryStatus, Storage};
use super::writer::{FileStripes, BATCH_BYTES};
use super::{index, invalid, stage, LOG_NAME};
use crate::io::{rename_durable, sync_parent, write_atomic};
use crate::pool::{
    canonicalize, check_meta_dir_overlap, disk_space, load_rebuild_members, prepare_root,
    prospective_canonical_path, read_manifest, validate_device_fault_domains, MANIFEST_NAME,
};
use crate::{
    MaintenancePreflightReport, MemberTarget, NodeKind, PoolEngine, PoolError, PoolOpenOptions,
    Result, ScrubReport, TransferProgress, TransferReport,
};

pub const MAINTENANCE_MARKER: &str = ".v5-transition";
pub const MAINTENANCE_JOURNAL: &str = "commit-v5-transition.json";
use self::{MAINTENANCE_JOURNAL as JOURNAL, MAINTENANCE_MARKER as MARKER};

fn check(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Acquire) {
        Err(PoolError::Cancelled)
    } else {
        Ok(())
    }
}

pub(super) fn guard_transition(root: &Path) -> Result<()> {
    if root.join(MARKER).try_exists()? || root.join(JOURNAL).try_exists()? {
        return Err(PoolError::InvalidPoolState(
            "v5 maintenance interrupted; resume with resume-v5 and all participants".into(),
        ));
    }
    Ok(())
}

// Dead data blocks still participate in XOR as long as their group is live.
fn verified_block(source: &V5Pool, group: &Group, block_id: u64) -> Result<Vec<u8>> {
    let block = group.blocks.iter().find(|block| block.block_id == block_id)
        .expect("block belongs to group");
    source.storage.read_block(block).ok()
        .or_else(|| source.storage.check_group(group, Some(block_id)).target)
        .ok_or_else(|| invalid(format!("unrecoverable block {block_id} in group {}", group.group_id)))
}

#[derive(Clone, Copy)]
struct LiveExtent {
    file: u64,
    offset: u64,
    len: usize,
    in_block: usize,
}

fn live_extents(view: &View) -> BTreeMap<u64, Vec<LiveExtent>> {
    let mut index = BTreeMap::<_, Vec<_>>::new();
    for (&file, ranges) in &view.maps {
        for (&offset, extent) in ranges {
            if extent.block_id == 0 { continue; }
            index.entry(extent.block_id).or_default().push(LiveExtent {
                file, offset, len: (extent.end - offset) as usize,
                in_block: extent.offset_in_block as usize,
            });
        }
    }
    index
}

fn collect_fragments(
    source: &V5Pool,
    group: &Group,
    index: &BTreeMap<u64, Vec<LiveExtent>>,
    cancel: &AtomicBool,
    mut collect: impl FnMut(LiveExtent, &[u8]) -> Result<()>,
) -> Result<()> {
    for block in &group.blocks {
        check(cancel)?;
        if let Some(extents) = index.get(&block.block_id) {
            let plain = verified_block(source, group, block.block_id)?;
            for &extent in extents {
                collect(extent, &plain[extent.in_block..extent.in_block + extent.len])?;
            }
        }
    }
    Ok(())
}

impl V5Pool {
    pub(crate) fn repair_groups(&self, cancel: &AtomicBool) -> Result<ScrubReport> {
        let mut pub_guard = self.lock_publisher();
        {
            let state = self.lock_mutable();
            state.require_writer()?;
            if !state.imports.is_empty() {
                return Err(PoolError::Busy);
            }
        }
        check(cancel)?;
        self.drain_with_publisher(&mut pub_guard, None)?;
        let view = self.committed.read().unwrap_or_else(|e| e.into_inner()).clone();
        let mut result = ScrubReport::default();
        let index = live_extents(&view);
        let mut fragments = FileStripes::new();
        let mut bytes = 0;
        let mut pieces = 0;
        let mut flush = |fragments: &mut FileStripes| {
            if fragments.fragments.is_empty() {
                return Ok(());
            }
            self.publish_direct(&mut pub_guard, Vec::new(), std::mem::take(fragments))
        };

        for group in view.groups.values() {
            if cancel.load(Ordering::Acquire) {
                result.cancelled = true;
                return Ok(result);
            }
            let inspection = self.storage.check_group(group, None);
            let has_parity = group.parity_member != super::codec::NO_PARITY_MEMBER;
            result.parity_checked += u64::from(has_parity);
            result.stripes_checked += group.blocks.len() as u64;
            let lost = inspection.missing.iter().filter(|id| index.contains_key(id)).count() as u64;
            let recovered = inspection.recovered.is_some_and(|id| index.contains_key(&id));
            if inspection.unprotected {
                result.parity_corrupt += u64::from(has_parity);
                result.stripes_corrupt += lost + u64::from(recovered);
            }
            if lost != 0 {
                result.errors.push(format!("group {} has {lost} unrecoverable blocks", group.group_id));
                continue;
            }
            let compact = group.blocks.iter().any(|block| {
                let live = view.block_live_bytes[&block.block_id] as usize;
                live != 0 && live < self.storage.stripe / 2 && live < block.valid_len as usize
            });
            if !inspection.unprotected && !compact {
                continue;
            }
            collect_fragments(self, group, &index, cancel, |extent, plain| {
                if bytes + extent.len > super::writer::destage_batch_bytes() || pieces >= 16_384 {
                    flush(&mut fragments)?;
                    bytes = 0;
                    pieces = 0;
                }
                fragments.fragments.entry(extent.file).or_default()
                    .insert(extent.offset, plain.to_vec().into());
                bytes += extent.len;
                pieces += 1;
                Ok(())
            })?;
            result.stripes_repaired += u64::from(recovered);
            result.parity_repaired += u64::from(inspection.unprotected && has_parity);
        }
        flush(&mut fragments)?;
        let scan = scan_v5(&self.manifest, &self.storage.roots, self.storage.mask)?;
        let report = self.storage.report(&scan, true)?;
        result.parity_degraded = report.unprotected_groups.len() as u64;
        if report.status != RecoveryStatus::Complete {
            result.errors.push(format!(
                "v5 verification after repair: {:?}, lost {} bytes",
                report.status, report.lost_bytes
            ));
        }
        result.v5 = Some(report);
        Ok(result)
    }
}

pub(crate) enum Change<'a> {
    Compact,
    Add(&'a Path),
    Replace(MemberTarget, &'a Path),
    Remove(MemberTarget),
}

struct Layout {
    members: Vec<PathBuf>,
    old_member_ids: Vec<u32>,
    retired: Option<PathBuf>,
    replacement: Option<u32>,
    removed: Option<u32>,
    candidate: Option<PathBuf>,
}

fn resolve_target_id(
    members: &BTreeMap<u32, PathBuf>,
    count: usize,
    target: MemberTarget,
) -> Result<u32> {
    let id = match target {
        MemberTarget::Id(id) => id,
        MemberTarget::Path(p) => {
            let path = canonicalize(&p)?;
            *members
                .iter()
                .find(|(_, p)| **p == path)
                .ok_or(PoolError::NotFound)?
                .0
        }
    };
    if id as usize >= count {
        return Err(PoolError::NotFound);
    }
    Ok(id)
}

fn layout(meta: &Path, roots: &[PathBuf], change: Change<'_>, shared: bool) -> Result<Layout> {
    let (old, paths) = load_rebuild_members(roots)?;
    let first = &old.first().ok_or(PoolError::InvalidPath)?.0;
    let count = first
        .member_ids
        .as_ref()
        .ok_or(PoolError::InvalidPath)?
        .len();
    let mut members: BTreeMap<_, _> = old.into_iter().map(|(m, p)| (m.member_id, p)).collect();
    let mut retired = None;
    let mut replacement = None;
    let mut removed = None;
    let mut candidate = None;
    match change {
        Change::Compact => {}
        Change::Remove(target) => {
            let id = resolve_target_id(&members, count, target)?;
            removed = Some(id);
            retired = members.remove(&id);
            if members.len() + 1 != count {
                return Err(PoolError::MemberMismatch(
                    "connect all surviving v5 members".into(),
                ));
            }
        }
        Change::Add(path) | Change::Replace(_, path) => {
            let id = match change {
                Change::Add(_) => count as u32,
                Change::Replace(target, _) => {
                    let id = resolve_target_id(&members, count, target)?;
                    replacement = Some(id);
                    retired = members.remove(&id);
                    id
                }
                _ => unreachable!(),
            };
            let disk = prospective_canonical_path(&std::path::absolute(path)?)?;
            check_meta_dir_overlap(&disk, &paths)?;
            check_meta_dir_overlap(
                &disk,
                &[prospective_canonical_path(&std::path::absolute(meta)?)?],
            )?;
            if disk.try_exists()?
                && (!fs::symlink_metadata(&disk)?.is_dir() || fs::read_dir(&disk)?.next().is_some())
            {
                return Err(PoolError::AlreadyExists);
            }
            candidate = Some(disk.clone());
            members.insert(id, disk);
        }
    }
    let (old_member_ids, member_paths): (Vec<u32>, Vec<PathBuf>) = if removed.is_some() {
        members.into_iter().unzip()
    } else {
        let n = count + usize::from(candidate.is_some() && replacement.is_none());
        if !members.keys().copied().eq(0..n as u32) {
            return Err(PoolError::MemberMismatch(
                "connect all surviving v5 members".into(),
            ));
        }
        members.into_iter().unzip()
    };
    let n = member_paths.len();
    let m = read_manifest(fs::File::open(paths[0].join(MANIFEST_NAME))?)?;
    crate::config::validate_v5_geometry(n, m.stripe_size, m.raid_mode)?;
    crate::config::validate_ram_cache(n, m.stripe_size, m.ram_cache_bytes)?;
    crate::config::validate_stage_cache(n, m.stripe_size, m.max_cache_bytes)?;
    if candidate.is_some() {
        validate_device_fault_domains(
            &member_paths,
            &BTreeMap::new(),
            m.raid_mode,
            m.pack_replication,
            shared,
        )?;
    }
    Ok(Layout {
        members: member_paths,
        old_member_ids,
        retired,
        replacement,
        removed,
        candidate,
    })
}

fn open_options(meta: &Path) -> PoolOpenOptions {
    PoolOpenOptions {
        meta_dir_override: Some(meta.to_owned()),
        // The mount can enable WriteBack independently of its creation default.
        cache_mode_override: meta
            .join(stage::DB_NAME)
            .is_file()
            .then_some(crate::CacheMode::WriteBack),
        ..Default::default()
    }
}

fn measure(view: &View, _width: usize) -> TransferProgress {
    let total_bytes = view.block_live_bytes.values().map(|&len| u64::from(len)).sum();
    let total_stripes = view.block_live_bytes.values().filter(|&&len| len != 0).count() as u64;
    TransferProgress {
        total_stripes,
        total_bytes,
        ..Default::default()
    }
}

pub(crate) fn preflight(
    meta: &Path,
    roots: &[PathBuf],
    change: Change<'_>,
) -> Result<MaintenancePreflightReport> {
    let plan = layout(meta, roots, change, false)?;
    let pool = V5Pool::open(roots, open_options(meta), true)?;
    let view = pool.committed.read().unwrap_or_else(|e| e.into_inner());
    let width = pool.manifest.stripe_size as u64;
    let progress = measure(&view, width as usize);
    // Conservative bound: even a one-stripe RAID 5 group needs its own parity frame.
    let per_stripe = if pool.manifest.raid_mode == crate::RaidMode::Raid0 {
        width + 1024
    } else {
        2 * width + 1024
    };
    let required = progress
        .total_stripes
        .saturating_mul(per_stripe)
        .saturating_add((view.nodes.len() as u64).saturating_mul(4096));
    let log_members = super::log_members(plan.members.len());
    let batch_stripes = (BATCH_BYTES as u64 / width).max(1);
    // The shadow pool writes a new genesis, two rounds of node metadata,
    // and new GROUP records whose width can be as small as one data stripe.
    let mut log_bytes = 4096
        + progress
            .total_stripes
            .saturating_mul(GROUP_LOG_BYTES + STRIPE_LOG_BYTES);
    for (&id, node) in view.nodes.range(2..) {
        let stripes = view
            .maps
            .get(&id)
            .into_iter()
            .flat_map(|ranges| ranges.iter())
            .count() as u64;
        let node_bytes = 64 + node.name.len() as u64;
        log_bytes = log_bytes.saturating_add(512 + node_bytes).saturating_add(
            stripes
                .div_ceil(batch_stripes)
                .saturating_mul(super::codec::OVERHEAD as u64 + node_bytes),
        );
    }
    let mut available = 0u64;
    let mut log_shortfall = 0u64;
    let mut reasons = Vec::new();
    for (id, root) in plan.members.iter().enumerate() {
        let path = root
            .ancestors()
            .find(|p| p.is_dir())
            .ok_or(PoolError::InvalidPath)?;
        let (total, free) = disk_space(path)?;
        let mut usable =
            free.saturating_sub(crate::pool::reserved(total, pool.manifest.reserve_percent));
        if log_members.contains(&(id as u32)) {
            usable = usable.saturating_sub(log_headroom(total));
            if usable < log_bytes {
                log_shortfall = log_shortfall.saturating_add(log_bytes - usable);
                reasons.push(format!(
                    "insufficient space for the v5 log replica on destination member {id}"
                ));
            }
        }
        available = available.saturating_add(usable);
    }
    let mut report = MaintenancePreflightReport {
        required_bytes: required,
        available_bytes: available,
        extra_space_needed_bytes: required.saturating_sub(available).max(log_shortfall),
        reasons,
        ..Default::default()
    };
    if required > available {
        report
            .reasons
            .push("insufficient temporary space for a complete v5 rewrite".into());
    }
    let verification = pool.report(true)?;
    if verification.lost_bytes != 0 {
        report
            .reasons
            .push("unrecoverable data in v5 source".into());
    }
    if verification.hidden_imports != 0 {
        report
            .reasons
            .push("unfinished v5 imports must be resolved first".into());
    }
    if !verification.missing_members.is_empty() {
        if let Err(error) = require_clean_source(&pool, meta) {
            report.reasons.push(error.to_string());
        }
    }
    report.movable = report.reasons.is_empty();
    Ok(report)
}

// A missing log member can hide a newer commit. Do not accept a surviving
// prefix or abandon a local WriteBack transaction during replacement.
fn require_clean_source(pool: &V5Pool, meta: &Path) -> Result<()> {
    let scan = scan_v5(&pool.manifest, &pool.storage.roots, pool.storage.mask)?;
    let id = Uuid::parse_str(&pool.manifest.pool_id).map_err(|_| PoolError::StaleOrForked)?;
    if scan.replicas.iter().any(|r| {
        !matches!(
            r.status,
            super::ReplicaStatus::Clean | super::ReplicaStatus::MissingMember
        )
    }) {
        return Err(PoolError::StaleOrForked);
    }
    let seq = index::validate_existing(&meta.join(index::DB_NAME), id, scan.records())?;
    if seq != Some(scan.head().seq as usize) {
        return Err(PoolError::StaleOrForked);
    }
    let path = meta.join(stage::DB_NAME);
    if path.try_exists()? {
        let db = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let busy: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM dirty) OR EXISTS(SELECT 1 FROM v5_pending)",
            [],
            |r| r.get(0),
        )?;
        let queue: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='v5_deletes')",
            [],
            |r| r.get(0),
        )?;
        if busy
            || (queue
                && db.query_row("SELECT EXISTS(SELECT 1 FROM v5_deletes)", [], |r| {
                    r.get::<_, bool>(0)
                })?)
        {
            return Err(PoolError::Busy);
        }
    }
    if scan
        .view
        .incoming()
        .is_some_and(|parent| scan.view.has_children(parent))
    {
        return Err(PoolError::Busy);
    }
    Ok(())
}

fn copy_live(
    source: &V5Pool,
    target: &V5Pool,
    cancel: &AtomicBool,
    mut progress: impl FnMut(TransferProgress),
) -> Result<TransferReport> {
    let view = source
        .committed
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let width = source.manifest.stripe_size;
    let mut stats = measure(&view, width);
    progress(stats);
    let mut pub_guard = target.lock_publisher();
    // Preserve IDs even after moves to newer parents. Allocate placeholders in
    // ID order before linking them to their final parents. The shadow is never
    // exposed as the mounted namespace.
    let prefix = loop {
        let candidate = Uuid::new_v4().simple().to_string();
        if !view
            .nodes
            .values()
            .any(|n| n.parent_id == 1 && n.name.to_ascii_lowercase().starts_with(&candidate))
        {
            break candidate;
        }
    };
    let nodes: Vec<_> = view.nodes.range(2..).map(|(_, n)| n).collect();
    for chunk in nodes.chunks(512) {
        check(cancel)?;
        let ops = chunk
            .iter()
            .map(|n| {
                let mut node = (**n).clone();
                node.parent_id = 1;
                node.name = format!("{prefix}-{}", node.id);
                node.size = 0;
                Operation::Node(node)
            })
            .collect();
        target.publish_direct(&mut pub_guard, ops, super::writer::FileStripes::new())?;
    }
    let target_max_node = target
        .committed
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .max_node;
    if target_max_node < view.max_node {
        let mut dummy = {
            let tv = target.committed.read().unwrap_or_else(|e| e.into_inner());
            new_node(&tv, 1, prefix, NodeKind::File, 0)?
        };
        dummy.id = view.max_node;
        target.publish_direct(
            &mut pub_guard,
            vec![Operation::Node(dummy)],
            super::writer::FileStripes::new(),
        )?;
        target.publish_direct(
            &mut pub_guard,
            vec![Operation::Delete(view.max_node)],
            super::writer::FileStripes::new(),
        )?;
    }
    for chunk in nodes.chunks(512) {
        check(cancel)?;
        let ops = chunk.iter().map(|&node| Operation::Node(node.clone())).collect();
        target.publish_direct(&mut pub_guard, ops, FileStripes::new())?;
    }
    let index = live_extents(&view);
    let mut fragments = FileStripes::new();
    let mut batch_bytes = 0;
    let mut batch_pieces = 0;
    for group in view.groups.values() {
        collect_fragments(source, group, &index, cancel, |extent, plain| {
            if batch_bytes + extent.len > BATCH_BYTES && batch_bytes != 0 || batch_pieces >= 8192 {
                target.publish_direct(&mut pub_guard, Vec::new(), std::mem::take(&mut fragments))?;
                batch_bytes = 0;
                batch_pieces = 0;
            }
            fragments.fragments.entry(extent.file).or_default()
                .insert(extent.offset, plain.to_vec().into());
            batch_bytes += extent.len;
            batch_pieces += 1;
            stats.moved_bytes += extent.len as u64;
            stats.moved_stripes = stats.moved_bytes.div_ceil(width as u64);
            Ok(())
        })?;
        progress(stats);
    }
    if batch_pieces != 0 {
        target.publish_direct(&mut pub_guard, Vec::new(), fragments)?;
    }
    drop(pub_guard);
    check(cancel)?;
    let next = target
        .committed
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    if next.nodes != view.nodes || next.max_node != view.max_node {
        return Err(invalid("v5 shadow namespace mismatch"));
    }
    // Physical block boundaries may change when extents are repacked.
    for (&file, ranges) in &view.maps {
        for (&offset, extent) in ranges {
            if extent.block_id == 0 { continue; }
            check(cancel)?;
            let len = (extent.end - offset) as usize;
            let mut original = vec![0; len];
            let mut copied = vec![0; len];
            if source.read_committed(file, offset, &mut original)? != len
                || target.read_committed(file, offset, &mut copied)? != len
                || original != copied
            {
                return Err(invalid("v5 shadow contents differ from source"));
            }
        }
    }
    if target.report(true)?.status != RecoveryStatus::Complete
    {
        return Err(invalid("v5 shadow verification failed"));
    }
    Ok(TransferReport {
        moved_bytes: stats.moved_bytes,
        moved_stripes: stats.moved_stripes,
        compacted_shards: view.block_slots.len() as u64,
        ..Default::default()
    })
}

#[derive(Clone, Serialize, Deserialize)]
struct Transition {
    token: String,
    pool: String,
    old_genesis: String,
    old_end: u64,
    old_head: [u8; 32],
    new_genesis: String,
    head: String,
    members: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    old_member_ids: Vec<u32>,
    retired: Option<PathBuf>,
    fresh: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    installed: bool,
}

fn work(root: &Path, token: &str) -> PathBuf {
    root.join(format!(".v5-rewrite-{token}"))
}

fn regular_dir(path: &Path) -> Result<()> {
    let info = fs::symlink_metadata(path)?;
    if !info.is_dir() {
        return Err(PoolError::InvalidPath);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if info.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(PoolError::InvalidPath);
        }
    }
    Ok(())
}

fn move_once(from: &Path, to: &Path) -> Result<()> {
    if to.try_exists()? {
        return Err(PoolError::AlreadyExists);
    }
    rename_durable(from, to, false)?;
    sync_parent(from)?;
    sync_parent(to)?;
    Ok(())
}

// A staged file disappearing means it has already been installed. Never
// rotate an installed generation back into its own backup directory.
fn install(root: &Path, token: &str, name: &str) -> Result<()> {
    let dir = work(root, token);
    let next = dir.join("next").join(name);
    let old = dir.join("previous").join(name);
    let current = root.join(name);
    if next.try_exists()? {
        if current.try_exists()? {
            move_once(&current, &old)?;
        }
        move_once(&next, &current)?;
    }
    if !current.try_exists()? {
        return Err(PoolError::StaleOrForked);
    }
    Ok(())
}

fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

// Reject entries outside the schema-2 backing namespace before a directory swap.
fn data_inventory(dir: &Path) -> Result<Vec<PathBuf>> {
    regular_dir(dir)?;
    let packs = dir.join("packs");
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path != packs {
            return Err(invalid("unexpected entry in v5 data"));
        }
        regular_dir(&path)?;
        for entry in fs::read_dir(&path)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() || super::storage::pack_id(&entry.path()).is_none() {
                return Err(invalid("unexpected file in v5 packs"));
            }
            paths.push(entry.path());
        }
        paths.push(path);
    }
    Ok(paths)
}

fn cleanup_previous(dir: &Path) -> Result<()> {
    if !dir.try_exists()? {
        return Ok(());
    }
    regular_dir(dir)?;
    let data = dir.join("data");
    if data.try_exists()? {
        for path in data_inventory(&data)? {
            if fs::symlink_metadata(&path)?.is_dir() {
                fs::remove_dir(path)?;
            } else {
                fs::remove_file(path)?;
            }
        }
        fs::remove_dir(data)?;
    }
    for name in [
        MANIFEST_NAME,
        LOG_NAME,
        index::DB_NAME,
        stage::DB_NAME,
        "commit-v5.lock",
    ] {
        remove_if_present(&dir.join(name))?;
    }
    for name in [index::DB_NAME, stage::DB_NAME] {
        for suffix in ["-wal", "-journal", "-shm"] {
            remove_if_present(&dir.join(format!("{name}{suffix}")))?;
        }
    }
    fs::remove_dir(dir)?;
    Ok(())
}

impl Transition {
    fn old_member_id(&self, new_id: usize) -> u32 {
        self.old_member_ids
            .get(new_id)
            .copied()
            .unwrap_or(new_id as u32)
    }

    fn participants(&self) -> impl Iterator<Item = &PathBuf> {
        self.members.iter().chain(self.retired.iter())
    }

    fn mark(&self, meta: &Path) -> Result<()> {
        for root in self
            .participants()
            .map(PathBuf::as_path)
            .chain(std::iter::once(meta))
        {
            let path = root.join(MARKER);
            if path.try_exists()? {
                if fs::read(&path)? != self.token.as_bytes() {
                    return Err(PoolError::StaleOrForked);
                }
            } else {
                write_atomic(&path, self.token.as_bytes(), false)?;
            }
        }
        Ok(())
    }

    fn finish(&self, meta: &Path) -> Result<()> {
        let _local = index::lock(meta)?;
        let token = &self.token;
        if fs::read(meta.join(JOURNAL))? != serde_json::to_vec(self)? {
            return Err(PoolError::StaleOrForked);
        }
        if self.installed {
            return self.release_markers(meta);
        }
        let new_log_count = super::log_members(self.members.len()).len();
        for (id, root) in self.members.iter().enumerate() {
            let expected_old_id = self.old_member_id(id);
            let dir = work(root, token);
            let pending = dir.join("next").join(MANIFEST_NAME);
            let current = root.join(MANIFEST_NAME);
            if dir.try_exists()? {
                regular_dir(&dir)?;
            }
            if pending.try_exists()? {
                regular_dir(&dir.join("next"))?;
                regular_dir(&dir.join("previous"))?;
                if current.try_exists()? {
                    let prior = read_manifest(fs::File::open(&current)?)?;
                    if prior.pool_id != self.pool
                        || prior.member_id != expected_old_id
                        || prior.genesis_sha256.as_ref() != Some(&self.old_genesis)
                    {
                        return Err(PoolError::StaleOrForked);
                    }
                } else if self.fresh.as_ref() == Some(root) {
                    // A new member starts empty. After an interruption, only
                    // files already moved out of next may exist at the root.
                    for name in ["data", LOG_NAME] {
                        if root.join(name).try_exists()?
                            && (dir.join("next").join(name).try_exists()?
                                || (name == LOG_NAME && id >= new_log_count))
                        {
                            return Err(PoolError::AlreadyExists);
                        }
                    }
                } else {
                    let prior =
                        read_manifest(fs::File::open(dir.join("previous").join(MANIFEST_NAME))?)?;
                    if prior.pool_id != self.pool
                        || prior.member_id != expected_old_id
                        || prior.genesis_sha256.as_ref() != Some(&self.old_genesis)
                    {
                        return Err(PoolError::StaleOrForked);
                    }
                }
            }
            let m = read_manifest(fs::File::open(if pending.try_exists()? {
                pending
            } else {
                current
            })?)?;
            if m.pool_id != self.pool
                || m.member_id != id as u32
                || m.genesis_sha256.as_ref() != Some(&self.new_genesis)
            {
                return Err(PoolError::StaleOrForked);
            }
        }
        // Mark every member first. Readers check the marker after acquiring
        // their manifest handle, so they cannot observe a half-installed pool.
        self.mark(meta)?;
        // A caller may have opened the old generation before all markers
        // reached disk. Drain those handles and reject a changed old head.
        for root in self.participants() {
            let manifest_path = root.join(MANIFEST_NAME);
            if manifest_path.try_exists()? {
                let held = crate::pool::hold_manifest(&manifest_path)?;
                let m = read_manifest(&held)?;
                if m.pool_id != self.pool {
                    return Err(PoolError::StaleOrForked);
                }
                if m.genesis_sha256.as_ref() == Some(&self.old_genesis) && m.member_id < 2 {
                    let prior = work(root, token).join("previous").join(LOG_NAME);
                    let mut log = fs::File::open(if prior.try_exists()? {
                        prior
                    } else {
                        root.join(LOG_NAME)
                    })?;
                    if log.metadata()?.len() != self.old_end {
                        return Err(PoolError::StaleOrForked);
                    }
                    log.seek(SeekFrom::End(-32))?;
                    let mut digest = [0u8; 32];
                    log.read_exact(&mut digest)?;
                    if digest != self.old_head {
                        return Err(PoolError::StaleOrForked);
                    }
                }
            }
        }
        for (id, root) in self.members.iter().enumerate() {
            install(root, token, "data")?;
            if id < new_log_count {
                install(root, token, LOG_NAME)?;
            } else {
                let current_log = root.join(LOG_NAME);
                let prev_log = work(root, token).join("previous").join(LOG_NAME);
                if current_log.try_exists()? && !prev_log.try_exists()? {
                    move_once(&current_log, &prev_log)?;
                }
            }
            install(root, token, MANIFEST_NAME)?;
        }
        if let Some(old) = &self.retired {
            let path = old.join(MANIFEST_NAME);
            if path.try_exists()? {
                let m = read_manifest(fs::File::open(&path)?)?;
                if m.pool_id != self.pool || m.genesis_sha256.as_ref() != Some(&self.old_genesis) {
                    return Err(PoolError::StaleOrForked);
                }
                // Keep the removed device's data, but stop advertising a second
                // active member with the replacement's ID.
                move_once(&path, &old.join(format!("pool.retired-{token}.json")))?;
            }
        }
        let (members, _) = load_rebuild_members(&self.members)?;
        let manifest = &members[0].0;
        let storage = Storage::new(
            manifest,
            members
                .iter()
                .map(|(m, p)| (m.member_id, p.clone()))
                .collect(),
        )?;
        let scan = scan_v5(manifest, &storage.roots, storage.mask)?;
        if super::hex(&scan.head().hash) != self.head
            || !scan
                .replicas
                .iter()
                .all(|r| r.status == super::ReplicaStatus::Clean)
            || storage.report(&scan, true)?.status != RecoveryStatus::Complete
        {
            return Err(invalid("installed v5 generation failed verification"));
        }
        // A read-only degraded source can have a committed, uncheckpointed
        // WAL. Keep it with its own database until the new index is verified.
        let local = work(meta, token);
        for name in [index::DB_NAME, stage::DB_NAME] {
            let retire_stage =
                name == stage::DB_NAME && manifest.cache_mode != crate::CacheMode::WriteBack;
            if local.join("next").join(name).try_exists()? || retire_stage {
                for suffix in ["-wal", "-journal", "-shm"] {
                    let sidecar = format!("{name}{suffix}");
                    let path = meta.join(&sidecar);
                    if path.try_exists()? {
                        move_once(&path, &local.join("previous").join(sidecar))?;
                    }
                }
            }
            if retire_stage {
                let old = meta.join(name);
                if old.try_exists()? {
                    move_once(&old, &local.join("previous").join(name))?;
                }
            } else {
                install(meta, token, name)?;
            }
        }
        let uuid = Uuid::parse_str(&self.pool).map_err(|_| PoolError::InvalidPath)?;
        if index::validate_existing(&meta.join(index::DB_NAME), uuid, scan.records())?
            != Some(scan.head().seq as usize)
        {
            return Err(PoolError::StaleOrForked);
        }
        stage::Stage::check_existing(meta, &scan, uuid, manifest.stripe_size)?;
        for root in self
            .members
            .iter()
            .map(PathBuf::as_path)
            .chain(std::iter::once(meta))
        {
            let dir = work(root, token);
            if dir.try_exists()? {
                cleanup_previous(&dir.join("previous"))?;
                let next = dir.join("next");
                if next.try_exists()? {
                    remove_if_present(&next.join("commit-v5.lock"))?;
                    fs::remove_dir(next)?;
                }
                fs::remove_dir(dir)?;
            }
        }
        // Once any marker is released a caller using a different local index
        // can legitimately advance the new head. Never reinstall on retry.
        let mut installed = self.clone();
        installed.installed = true;
        write_atomic(&meta.join(JOURNAL), &serde_json::to_vec(&installed)?, true)?;
        self.release_markers(meta)
    }

    fn release_markers(&self, meta: &Path) -> Result<()> {
        for root in self
            .participants()
            .map(PathBuf::as_path)
            .chain(std::iter::once(meta))
        {
            let path = root.join(MARKER);
            if path.try_exists()? {
                if fs::read(&path)? != self.token.as_bytes() {
                    return Err(PoolError::StaleOrForked);
                }
                fs::remove_file(&path)?;
            }
            sync_parent(&path)?;
        }
        remove_if_present(&meta.join(JOURNAL))?;
        sync_parent(&meta.join(JOURNAL))?;
        Ok(())
    }
}

struct Scratch {
    dirs: Vec<PathBuf>,
    committed: bool,
}

impl Scratch {
    fn create(&mut self, root: &Path, token: &str) -> Result<PathBuf> {
        let dir = work(root, token);
        fs::create_dir(&dir)?;
        self.dirs.push(dir.clone());
        fs::create_dir(dir.join("previous"))?;
        let next = dir.join("next");
        fs::create_dir(&next)?;
        Ok(next)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !self.committed {
            // Only UUID directories created by this invocation, before any
            // source file can have been moved there.
            for path in &self.dirs {
                let _ = fs::remove_dir_all(path);
            }
        }
    }
}

pub(crate) fn rewrite(
    meta: &Path,
    roots: &[PathBuf],
    change: Change<'_>,
    shared: bool,
    cancel: &AtomicBool,
    progress: impl FnMut(TransferProgress),
) -> Result<TransferReport> {
    check(cancel)?;
    let plan = layout(meta, roots, change, shared)?;
    let meta = canonicalize(meta)?;
    let source = V5Pool::open(roots, open_options(&meta), false)?;
    let mut degraded_lock = None;
    if source.is_read_only() {
        let missing = source.missing_members().first().copied();
        if source.missing_members().len() != 1
            || (plan.replacement != missing && plan.removed != missing)
        {
            return Err(PoolError::StaleOrForked);
        }
        degraded_lock = Some(index::lock(&meta)?);
    } else {
        source.drain_all()?;
    }
    require_clean_source(&source, &meta)?;
    for root in source.member_roots().values() {
        check(cancel)?;
        data_inventory(&root.join("data"))?;
    }
    if let Some(fresh) = &plan.candidate {
        fs::create_dir_all(fresh)?;
        if canonicalize(fresh)? != *fresh || fs::read_dir(fresh)?.next().is_some() {
            return Err(PoolError::AlreadyExists);
        }
    }
    let token = Uuid::new_v4().simple().to_string();
    let mut scratch = Scratch {
        dirs: Vec::new(),
        committed: false,
    };
    let local = scratch.create(&meta, &token)?;
    let mut next = Vec::new();
    for root in &plan.members {
        let path = scratch.create(root, &token)?;
        prepare_root(&path, false)?;
        next.push(path);
    }
    let mut m = source.manifest.clone();
    m.member_id = 0;
    m.meta_dir = local.clone();
    initialize(&mut m, &next)?;
    let target = V5Pool::open(&next, open_options(&local), false)?;
    let mut result = copy_live(&source, &target, cancel, progress)?;
    result.removed_member_id = plan.replacement.or(plan.removed);
    let head = target.report(false)?.head_hash;
    target.shutdown(true)?;
    drop(target);
    // The temporary index and stage contain only the verified new chain.
    // Restore the persistent metadata path in every member manifest.
    m.meta_dir = meta.clone();
    for (id, root) in next.iter().enumerate() {
        m.member_id = id as u32;
        write_atomic(
            &root.join(MANIFEST_NAME),
            &serde_json::to_vec_pretty(&m)?,
            true,
        )?;
    }
    let old = scan_v5(&source.manifest, &source.storage.roots, source.storage.mask)?.head();
    let tx = Transition {
        old_end: old.end,
        old_head: old.hash,
        token,
        pool: m.pool_id,
        old_genesis: source
            .manifest
            .genesis_sha256
            .clone()
            .ok_or(PoolError::StaleOrForked)?,
        new_genesis: m.genesis_sha256.ok_or(PoolError::StaleOrForked)?,
        head,
        members: plan.members,
        old_member_ids: plan.old_member_ids,
        retired: plan.retired,
        fresh: plan.candidate,
        installed: false,
    };
    check(cancel)?;
    let journal = meta.join(JOURNAL);
    let bytes = serde_json::to_vec(&tx)?;
    // A parent-directory sync can fail after the rename succeeded. Retain the
    // shadow whenever publication is possible, even on an error response.
    if let Err(error) = write_atomic(&journal, &bytes, false) {
        scratch.committed = journal.try_exists().unwrap_or(true);
        return Err(error.into());
    }
    scratch.committed = true;
    tx.mark(&meta)?;
    source.shutdown(false)?;
    drop(source);
    drop(degraded_lock);
    tx.finish(&meta)?;
    Ok(result)
}

impl PoolEngine {
    pub fn v5_maintenance_participants(meta: &Path, pool_id: &str) -> Result<Vec<PathBuf>> {
        let path = meta.join(JOURNAL);
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(PoolError::InvalidPath);
        }
        let tx: Transition = serde_json::from_slice(&fs::read(path)?)?;
        if tx.pool != pool_id {
            return Err(PoolError::MemberMismatch(
                "v5 transition pool ID changed".into(),
            ));
        }
        Ok(tx.participants().cloned().collect())
    }

    /// Resume only with the exact original participant paths, including the
    /// new volume and any still-connected member being retired.
    pub fn resume_v5_maintenance(meta: &Path, roots: &[PathBuf]) -> Result<()> {
        let meta = canonicalize(meta)?;
        let path = meta.join(JOURNAL);
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(PoolError::InvalidPath);
        }
        let tx: Transition = serde_json::from_slice(&fs::read(&path)?)?;
        let requested: BTreeSet<_> = crate::pool::resolve_roots(roots, false)?
            .into_iter()
            .collect();
        let required: BTreeSet<_> = tx.participants().cloned().collect();
        if requested != required
            || required.len() != tx.participants().count()
            || !(1..=256).contains(&tx.members.len())
            || tx.token.len() != 32
            || !tx.token.bytes().all(|b| b.is_ascii_hexdigit())
            || tx.fresh.as_ref().is_some_and(|p| !tx.members.contains(p))
        {
            return Err(PoolError::MemberMismatch(
                "resume requires the exact v5 transition members".into(),
            ));
        }
        check_meta_dir_overlap(&meta, roots)?;
        for root in required.iter().chain(std::iter::once(&meta)) {
            let dir = work(root, &tx.token);
            if dir.try_exists()? {
                regular_dir(&dir)?;
                for name in ["next", "previous"] {
                    let child = dir.join(name);
                    if child.try_exists()? {
                        regular_dir(&child)?;
                    }
                }
            }
        }
        tx.finish(&meta)
    }
}

impl PoolEngine {
    pub fn preflight_v5_add(
        meta: &Path,
        members: &[PathBuf],
        new_disk: &Path,
    ) -> Result<MaintenancePreflightReport> {
        preflight(meta, members, Change::Add(new_disk))
    }

    pub fn add_v5_member_cancellable(
        meta: &Path,
        members: &[PathBuf],
        new_disk: &Path,
        allow_shared_device_for_test: bool,
        cancel: &AtomicBool,
        progress: impl FnMut(TransferProgress),
    ) -> Result<u32> {
        rewrite(
            meta,
            members,
            Change::Add(new_disk),
            allow_shared_device_for_test,
            cancel,
            progress,
        )?;
        Ok(members.len() as u32)
    }
}
