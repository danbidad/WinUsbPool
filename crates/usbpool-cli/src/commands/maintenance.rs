use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use usbpool_core::{PoolEngine, PoolOpenOptions, RaidMode, ScrubOptions, ShutdownOptions};

use super::{open_engine, test_device_identity_overrides};
use crate::format::{
    engine_error, engine_labels, labeled_member, member_error, print_rebuild_report,
    print_resync_report, root_label, root_member_labels,
};
use crate::{MaintenancePool, Result};

pub(crate) fn rebuild(
    disks: Vec<PathBuf>,
    meta: PathBuf,
    force: bool,
    dry_run: bool,
    allow_partial: bool,
    json: bool,
) -> Result<()> {
    let labels = root_member_labels(&disks);
    let report = usbpool_core::rebuild_meta_with_options(
        &disks,
        &meta,
        usbpool_core::RebuildOptions { force, dry_run },
    )
    .map_err(|error| member_error(&error, &labels))?;
    if json {
        report.write_json(io::stdout().lock())?;
        println!();
    } else {
        print_rebuild_report(&report, &labels);
    }
    if !allow_partial
        && (report.partial_files > 0 || report.lost_bytes > 0 || report.unrecoverable_files > 0)
    {
        return Err("rebuild did not fully recover the pool".into());
    }
    Ok(())
}

pub(crate) fn compact(
    pool: MaintenancePool,
    threshold_pct: u8,
    allow_shared_device_for_test: bool,
) -> Result<()> {
    let roots = pool.member_paths()?;
    let mut options = pool.open_options();
    options.device_identity_overrides =
        test_device_identity_overrides(&roots, allow_shared_device_for_test);
    let engine = open_engine(&roots, options, false, false)?;
    let reclaimed = finish_operation(&engine, engine.compact_slabs(threshold_pct))?;
    println!("Reclaimed slabs: {reclaimed}");
    Ok(())
}

pub(crate) fn resync(pool: MaintenancePool) -> Result<()> {
    let roots = pool.member_paths()?;
    let engine = open_engine(&roots, pool.open_options(), false, false)?;
    let report = finish_operation(&engine, engine.resync_members_report(&roots))?;
    print_resync_report(&report)?;
    println!("Resynchronized rows: {}", report.completed_rows);
    Ok(())
}

pub(crate) fn snapshot_meta(pool: MaintenancePool) -> Result<()> {
    let roots = pool.member_paths()?;
    let engine = open_engine(&roots, pool.open_options(), false, false)?;
    finish_operation(&engine, engine.backup_metadata_snapshot())?;
    println!("Saved metadata snapshot");
    Ok(())
}

pub(crate) fn replace_member(
    pool: MaintenancePool,
    member_id: u32,
    new_disk: PathBuf,
    allow_shared_device_for_test: bool,
) -> Result<()> {
    let roots = pool.member_paths()?;
    let mut options = pool.open_options();
    options.device_identity_overrides = test_device_identity_overrides(
        roots.iter().chain(std::iter::once(&new_disk)),
        allow_shared_device_for_test,
    );
    run_replace_member(&roots, options, member_id, &new_disk)?;
    Ok(())
}

pub(crate) fn scrub(pool: MaintenancePool, verify_only: bool) -> Result<()> {
    let cancel = std::sync::Arc::new(AtomicBool::new(false));
    #[cfg(windows)]
    {
        let cancel = cancel.clone();
        ctrlc::set_handler(move || cancel.store(true, std::sync::atomic::Ordering::Release))?;
    }
    let members = pool.member_paths()?;
    let engine = open_engine(&members, pool.open_options(), false, verify_only)?;
    let report = engine.scrub_cancellable(
        ScrubOptions {
            repair: !verify_only,
        },
        &cancel,
    );
    let report = finish_operation(&engine, report)?;
    if report.cancelled {
        println!("Cancelled: true");
    }
    println!(
        "Stripes checked: {}, corrupt: {}, repaired: {}",
        report.stripes_checked, report.stripes_corrupt, report.stripes_repaired
    );
    println!(
        "Parity checked: {}, corrupt: {}, repaired: {}",
        report.parity_checked, report.parity_corrupt, report.parity_repaired
    );
    println!("Degraded parity rows: {}", report.parity_degraded);
    if engine.metadata().raid_mode == RaidMode::Raid5 {
        println!(
            "Mirror checked: {}, corrupt: {}, repaired: {}, degraded: {}, unrecoverable: {}",
            report.mirror_checked,
            report.mirror_corrupt,
            report.mirror_repaired,
            report.mirror_degraded,
            report.mirror_unrecoverable
        );
    }
    if !report.errors.is_empty() {
        for label in engine_labels(&engine).values() {
            println!("{label}");
        }
    }
    for error in &report.errors {
        println!("{error}");
    }
    if report.cancelled
        || !report.errors.is_empty()
        || report.stripes_corrupt > report.stripes_repaired
        || report.parity_corrupt > report.parity_repaired
        || report.mirror_unrecoverable > 0
    {
        return Err("scrub found unrecovered corruption or errors".into());
    }
    Ok(())
}

pub(crate) fn run_replace_member(
    roots: &[PathBuf],
    open_options: PoolOpenOptions,
    member_id: u32,
    new_disk: &Path,
) -> Result<()> {
    let engine = open_engine(roots, open_options, true, false)?;
    let mut labels = engine_labels(&engine);
    labels.insert(member_id, labeled_member(member_id, &root_label(new_disk)));
    let rebuilt = engine
        .rebuild_replaced_member_report(member_id, new_disk)
        .map_err(|error| format!("{}: {}", labels[&member_id], member_error(&error, &labels)));
    let shutdown = engine.shutdown_with_options(ShutdownOptions {
        drain: rebuilt.as_ref().is_ok_and(|report| report.complete),
        backup_snapshot: false,
    });
    let report = rebuilt?;
    let outcome = print_resync_report(&report);
    shutdown.map_err(|error| engine_error(&engine, &error))?;
    outcome?;
    println!(
        "Replaced member ID {member_id}, rebuilt {} rows",
        report.completed_rows
    );
    Ok(())
}

fn finish_operation<T>(engine: &PoolEngine, operation: usbpool_core::Result<T>) -> Result<T> {
    let operation = operation.map_err(|error| engine_error(engine, &error));
    let shutdown = engine.shutdown_with_options(ShutdownOptions {
        drain: false,
        backup_snapshot: false,
    });
    let result = operation?;
    shutdown.map_err(|error| engine_error(engine, &error))?;
    Ok(result)
}
