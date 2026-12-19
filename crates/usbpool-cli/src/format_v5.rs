use std::path::{Path, PathBuf};

use usbpool_core::v5::VerificationReport;
use usbpool_core::{PoolEngine, PoolOpenOptions};

use crate::Result;

pub(crate) fn print_report(report: &VerificationReport) {
    println!("v5 head: {} {}", report.head_seq, report.head_hash);
    println!(
        "v5 recovery: {:?} ({:?})",
        report.status, report.verification_state
    );
    println!(
        "v5 replicas: {:?}; tail bytes: {:?}; uncertain: {}",
        report.replica_status, report.ignored_tail_bytes, report.uncertain_tail
    );
    println!(
        "v5 recovered stripes: {}; unprotected groups: {}; lost bytes: {}",
        report.recovered_stripes,
        report.unprotected_groups.len(),
        report.lost_bytes
    );
    println!(
        "v5 hidden imports: {} ({} bytes); directory sync verified: {}",
        report.hidden_imports, report.hidden_import_bytes, report.directory_sync_verified
    );
}

pub(crate) fn import_verified(
    disks: &[PathBuf],
    meta: &Path,
    source: &Path,
    target: &str,
    replace: bool,
) -> Result<()> {
    let pool = PoolEngine::open_with_options(
        disks,
        PoolOpenOptions {
            meta_dir_override: Some(meta.to_path_buf()),
            ..Default::default()
        },
    )?;
    let (entry, expected) = pool.import_verified_file(source, target, replace, |_, _| Ok(()))?;
    let report = pool.v5_report(false)?;
    println!(
        "Imported {} bytes into {target} (SHA-256 {}, head {})",
        entry.size,
        hex(expected),
        report.head_seq
    );
    pool.shutdown()?;
    Ok(())
}

fn hex(hash: [u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}
