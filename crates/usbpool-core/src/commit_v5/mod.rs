//! Format v5 completion records and append-only RAID5 storage.

pub mod codec;
#[cfg(test)]
mod crash_tests;
mod engine;
mod epoch;
mod import_file;
mod import;
mod index;
pub(crate) mod maintenance;
mod member_io;
pub(crate) mod placement;
mod publication;
mod reclaim;
mod replay;
mod stage;
mod storage;
mod writer;

pub(crate) use engine::initialize;
pub use engine::V5Pool;
pub use import::ImportHandle;
pub use maintenance::{MAINTENANCE_JOURNAL, MAINTENANCE_MARKER};
pub use member_io::MemberRateLimits;
pub use publication::PublicationMetrics;
pub use replay::ReplicaStatus;
pub use storage::{RecoveryStatus, VerificationReport, VerificationState};

pub fn reserved_import_name(name: &str) -> bool {
    crate::meta::name_key(name) == crate::meta::name_key(replay::INCOMING)
}

pub(crate) fn has_local_index(dir: &std::path::Path) -> crate::Result<bool> {
    Ok(dir.join(index::DB_NAME).try_exists()? || dir.join(stage::DB_NAME).try_exists()?)
}

pub(crate) fn local_pool_id(dir: &std::path::Path) -> crate::Result<Option<String>> {
    let db = dir.join(index::DB_NAME);
    if !db.try_exists()? {
        return Ok(None);
    }
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let bytes: Vec<u8> =
        conn.query_row("SELECT pool_id FROM v5_head WHERE singleton=1", [], |row| {
            row.get(0)
        })?;
    let pool = uuid::Uuid::from_slice(&bytes).map_err(|_| crate::PoolError::StaleOrForked)?;
    Ok(Some(pool.to_string()))
}

pub(crate) fn reject_legacy_backup(
    dir: &std::path::Path,
    members: &[(u32, std::path::PathBuf)],
) -> crate::Result<()> {
    if has_local_index(dir)? {
        return Err(crate::PoolError::UnsupportedV5Operation(
            "USB metadata backup",
        ));
    }
    for (_, root) in members {
        match std::fs::File::open(root.join(crate::pool::MANIFEST_NAME)) {
            Ok(file)
                if crate::pool::read_manifest(&file).is_ok_and(|member| {
                    member.format_version == crate::config::FORMAT_VERSION_V5
                }) =>
            {
                return Err(crate::PoolError::UnsupportedV5Operation(
                    "USB metadata backup",
                ))
            }
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn meta_bytes(dir: &std::path::Path) -> crate::Result<u64> {
    [index::DB_NAME, stage::DB_NAME]
        .into_iter()
        .try_fold(0u64, |total, name| {
            Ok(total.saturating_add(crate::meta::usage_file_len(&dir.join(name))?))
        })
}

pub(crate) fn rebuild(
    roots: &[std::path::PathBuf],
    target: &std::path::Path,
    dry_run: bool,
) -> crate::Result<crate::RebuildReport> {
    use std::collections::BTreeMap;

    let (verification, view, db_bytes) = engine::rebuild(roots, target, dry_run)?;
    let mut by_file = BTreeMap::<_, Vec<_>>::new();
    for range in &verification.lost_ranges {
        by_file
            .entry(range.file_id)
            .or_default()
            .push(range.clone());
    }
    let mut report = crate::RebuildReport {
        dry_run,
        estimated_meta_bytes: db_bytes,
        lost_ranges: verification.lost_ranges.clone(),
        lost_bytes: verification.lost_bytes,
        missing_members: verification.missing_members.clone(),
        recovered_stripes: verification.recovered_stripes,
        unprotected_stripes: verification
            .unprotected_groups
            .iter()
            .filter_map(|id| view.groups.get(id))
            .map(|group| {
                group
                    .blocks
                    .iter()
                    .filter(|block| view.block_live_bytes[&block.block_id] != 0)
                    .count() as u64
            })
            .sum(),
        ..Default::default()
    };
    if verification.uncertain_tail {
        report
            .warnings
            .push("v5 completion history may be incomplete".into());
    }
    for node in view
        .nodes
        .values()
        .filter(|node| node.kind == crate::NodeKind::File && !view.hidden(node.id))
    {
        let lost_ranges = by_file.remove(&node.id).unwrap_or_default();
        let lost = lost_ranges.iter().map(|range| range.len).sum();
        let status = if lost_ranges.is_empty() {
            report.recovered_files += 1;
            crate::FileRecoveryStatus::Recovered
        } else {
            report.partial_files += 1;
            report.unrecoverable_files += u64::from(lost == node.size);
            crate::FileRecoveryStatus::PartialLoss
        };
        report.file_reports.push(crate::FileRecoveryReport {
            file_id: node.id,
            path: view.path(node.id)?,
            size: node.size,
            status,
            evidence_gen: Some(verification.head_seq),
            lost_bytes: Some(lost),
            lost_ranges,
            notes: Vec::new(),
        });
    }
    report.v5 = Some(verification);
    Ok(report)
}

pub const LOG_NAME: &str = "commit.v5";

/// Completion log replica member IDs: `[0]` for single-member RAID 0 pools, `[0, 1]` otherwise.
pub(crate) fn log_members(member_count: usize) -> &'static [u32] {
    if member_count <= 1 {
        &[0]
    } else {
        &[0, 1]
    }
}

pub(crate) fn invalid(message: impl Into<String>) -> crate::PoolError {
    crate::PoolError::InvalidCommit(message.into())
}

pub(crate) fn hex(hash: &[u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}
