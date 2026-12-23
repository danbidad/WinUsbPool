use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[cfg(windows)]
use usbpool_core::ShutdownReport;
use usbpool_core::{
    CacheMode, CompressionCodec, FileRecoveryStatus, LostRangeKind, PoolEngine, PoolError,
    PoolMetadata, RaidMode, RebuildReport, SuperblockV6,
};

use crate::Result;

pub(crate) fn print_rebuild_report(report: &RebuildReport, labels: &BTreeMap<u32, String>) {
    if report.dry_run {
        println!("Dry run: true (no rebuilt metadata written)");
    }
    println!("Estimated meta bytes: {}", report.estimated_meta_bytes);
    println!("Recovered files: {}", report.recovered_files);
    println!("Partial files: {}", report.partial_files);
    println!("Lost bytes: {}", report.lost_bytes);
    if !report.missing_members.is_empty() {
        print_missing_members(&report.missing_members, labels);
    }
    if report.unrecoverable_files > 0 {
        println!(
            "Unrecoverable SSD-only files dropped: {}",
            report.unrecoverable_files
        );
    }
    println!("Recovered stripes: {}", report.recovered_stripes);
    if report.unprotected_stripes > 0 {
        println!("Unprotected stripes: {}", report.unprotected_stripes);
    }
    for warning in &report.warnings {
        println!("{warning}");
    }
    for file in &report.file_reports {
        if file.status == FileRecoveryStatus::Recovered {
            continue;
        }
        let evidence = file
            .evidence_gen
            .map_or_else(|| "unknown".into(), |gen| gen.to_string());
        let lost = file
            .lost_bytes
            .map_or_else(|| "unknown".into(), |bytes| bytes.to_string());
        println!(
            "File {} {:?}: {:?}, evidence generation: {evidence}, lost bytes: {lost}",
            file.file_id, file.path, file.status
        );
        for range in &file.lost_ranges {
            let kind = match range.kind {
                LostRangeKind::Missing => "missing",
            };
            println!("  {}..{} {kind}", range.offset, range.offset + range.len);
        }
    }
}

pub(crate) fn labeled_member(id: u32, label: &str) -> String {
    format!("Member {} (ID {id}, label: {label})", u64::from(id) + 1)
}

pub(crate) fn unknown_member(id: u32) -> String {
    labeled_member(id, "unavailable")
}

fn label_or_unknown(labels: &BTreeMap<u32, String>, id: u32) -> String {
    labels
        .get(&id)
        .cloned()
        .unwrap_or_else(|| unknown_member(id))
}

pub(crate) fn root_label(root: &Path) -> String {
    #[cfg(windows)]
    {
        use usbpool_win::volumes::mount_point_volume_guid;
        use windows_sys::Win32::Storage::FileSystem::GetVolumeInformationW;

        let absolute = std::path::absolute(root).unwrap_or_else(|_| root.to_owned());
        if let Some(guid) = absolute
            .ancestors()
            .find_map(|path| mount_point_volume_guid(path).ok())
        {
            let guid: Vec<u16> = guid.encode_utf16().chain(std::iter::once(0)).collect();
            let mut label = [0u16; 256];
            // The GUID is null-terminated and Windows receives the writable buffer length.
            let ok = unsafe {
                GetVolumeInformationW(
                    guid.as_ptr(),
                    label.as_mut_ptr(),
                    label.len() as u32,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    0,
                )
            };
            if ok != 0 {
                let end = label
                    .iter()
                    .position(|&unit| unit == 0)
                    .unwrap_or(label.len());
                let label = String::from_utf16_lossy(&label[..end]);
                if !label.trim().is_empty() {
                    return label;
                }
            }
        }
    }
    root.display().to_string()
}

pub(crate) fn root_member_labels(roots: &[PathBuf]) -> BTreeMap<u32, String> {
    roots
        .iter()
        .filter_map(|root| {
            let block = SuperblockV6::read_member_root(root).ok()?;
            Some((
                block.member_id,
                labeled_member(block.member_id, &root_label(root)),
            ))
        })
        .collect()
}

pub(crate) fn init_member_labels(roots: &[PathBuf]) -> BTreeMap<u32, String> {
    roots
        .iter()
        .enumerate()
        .filter_map(|(index, root)| {
            let id = u32::try_from(index).ok()?;
            Some((id, labeled_member(id, &root_label(root))))
        })
        .collect()
}

pub(crate) fn engine_labels(engine: &PoolEngine) -> BTreeMap<u32, String> {
    engine
        .io_flight_snapshot()
        .member_labels
        .into_iter()
        .map(|(id, label)| (id, labeled_member(id, &label)))
        .collect()
}

pub(crate) fn member_error(error: &PoolError, labels: &BTreeMap<u32, String>) -> String {
    #[cfg(windows)]
    return usbpool_app::error::format_pool_error(error, labels, unknown_member);
    #[cfg(not(windows))]
    {
        let members: Vec<_> = error
            .member_ids()
            .into_iter()
            .map(|id| label_or_unknown(labels, id))
            .collect();
        if members.is_empty() {
            error.to_string()
        } else {
            format!("{}: {error}", members.join(", "))
        }
    }
}

pub(crate) fn engine_error(engine: &PoolEngine, error: &PoolError) -> String {
    let labels = engine_labels(engine);
    #[cfg(windows)]
    return usbpool_app::error::describe_engine_error(error, engine, &labels, unknown_member);
    #[cfg(not(windows))]
    member_error(error, &labels)
}

pub(crate) fn print_resync_report(report: &usbpool_core::ResyncReport) -> Result<()> {
    println!(
        "Recovery rows: {} completed, {} remaining dirty, {} failed",
        report.completed_rows, report.remaining_dirty_rows, report.failed_rows
    );
    for range in &report.lost_ranges {
        let path = if range.path.is_empty() {
            "unidentified path"
        } else {
            &range.path
        };
        println!(
            "Lost range: {path} (file ID {}), offset {}, length {} bytes",
            range.file_id, range.offset, range.len
        );
    }
    for fault in &report.faults {
        println!("Recovery fault: {fault}");
    }
    if report.complete {
        return Ok(());
    }
    if report.completed_rows > 0 {
        println!("Recovery partially completed");
    }
    if report.lost_ranges.is_empty() && report.failed_rows > 0 {
        println!("No file loss ranges could be identified");
    }
    Err("recovery incomplete".into())
}

pub(crate) fn print_missing_members(ids: &[u32], labels: &BTreeMap<u32, String>) {
    for &id in ids {
        println!("{}: missing", label_or_unknown(labels, id));
    }
}

#[cfg(windows)]
pub(crate) fn print_shutdown(report: &ShutdownReport) {
    println!(
        "Pending stage: {}, metadata snapshot backed up: {}, local metadata synced: {}",
        human_size(report.pending_stage_bytes),
        report.snapshot_backed_up,
        report.local_synced
    );
}

pub(crate) fn print_device_topology(report: &usbpool_core::DeviceFaultDomainReport) {
    println!(
        "Independent physical devices: {}",
        report.independent_physical_devices
    );
    if !report.shared_volume_groups.is_empty() {
        println!(
            "Shared volume member indices: {:?}",
            report.shared_volume_groups
        );
    }
    if !report.shared_physical_disk_groups.is_empty() {
        println!(
            "Shared physical disk member indices: {:?}",
            report.shared_physical_disk_groups
        );
    }
    if !report.unidentifiable_members.is_empty() {
        println!(
            "Unidentifiable member indices: {:?}",
            report.unidentifiable_members
        );
    }
    println!(
        "Independent device protection available: {}",
        report.protection_fault_domain_satisfied
    );
}

pub(crate) fn print_metadata(metadata: &PoolMetadata) {
    println!("Pool ID: {}", metadata.pool_id);
    println!("Format version: {}", metadata.format_version);
    println!("Name: {}", metadata.pool_name);
    println!("Cluster size: {} KiB", metadata.cluster_size / 1024);
    println!("Stripe size: {} KiB", metadata.stripe_size / 1024);
    println!("Stripes per slab: {}", metadata.slab_stripes);
    println!("Pool generation: {}", metadata.pool_gen);
    println!("Member generation: {}", metadata.member_gen);
    let mode = match metadata.raid_mode {
        RaidMode::Raid0 => "raid0",
        RaidMode::Raid5 => "raid5",
    };
    println!("Mode: {mode}");
    if metadata.raid_mode == RaidMode::Raid5 {
        println!("Protection: large files RAID5 parity / small files two-copy RAID1 mirror");
    }
    let cache_mode = match metadata.cache_mode {
        CacheMode::WriteBack => "write-back",
        CacheMode::WriteThrough => "write-through",
    };
    println!("Cache mode: {cache_mode}");
    println!(
        "RAM L1 cache limit: {}",
        human_size(metadata.ram_cache_bytes)
    );
    println!(
        "Local disk L2 cache limit: {}",
        human_size(metadata.max_cache_bytes)
    );
    println!("Compression: {}", compression_label(metadata.compression));
    println!("USB reserve: {}%", metadata.reserve_percent);
    if let Some(bytes) = metadata.member_quota_bytes {
        println!("Member quota: {}", human_size(bytes));
    }
}

pub(crate) fn compression_label(codec: CompressionCodec) -> &'static str {
    match codec {
        CompressionCodec::None => "none",
        CompressionCodec::Lz4 => "lz4",
        CompressionCodec::ZstdFast => "zstd-fast",
        CompressionCodec::Zstd => "zstd",
    }
}

pub(crate) fn compression_stats(stats: usbpool_core::stats::CompressionStats) -> String {
    let logical = stats.compressed_logical_bytes;
    let stored = stats.compressed_stored_bytes;
    let payload = stats.compressed_payload_bytes;
    let saved = logical.saturating_sub(stored);
    let ratio = if payload == 0 {
        "N/A".into()
    } else {
        format!("{:.2}x", logical as f64 / payload as f64)
    };
    let savings = if logical == 0 {
        "N/A".into()
    } else {
        format!("{:.1}%", 100.0 * saved as f64 / logical as f64)
    };
    format!(
        "Compressed data: {} logical / {} in slots / {} encoded\nData slot savings: {} ({savings})\nPayload compression ratio (including 20 B frame headers): {ratio}",
        human_size(logical), human_size(stored), human_size(payload), human_size(saved),
    )
}

#[cfg(test)]
#[test]
fn compression_stats_reports_undefined_ratios() {
    let output = compression_stats(Default::default());
    assert!(output.contains("Data slot savings: 0.00 B (N/A)"), "{output}");
    assert!(output.ends_with(": N/A"), "{output}");
}

pub(crate) const MIB: u64 = 1024 * 1024;

pub(crate) fn print_stats(
    pool: &PoolEngine,
    current: &usbpool_core::PoolStatsSnapshot,
    previous: Option<(&usbpool_core::PoolStatsSnapshot, std::time::Duration)>,
) {
    println!("{}", compression_stats(current.compression));
    for disk in &current.disks {
        let id = disk.member_id;
        let read = disk.bytes_read as f64 / MIB as f64;
        let written = disk.bytes_written as f64 / MIB as f64;
        if let Some((before, interval)) = previous {
            if let Some(before) = before.disks.iter().find(|disk| disk.member_id == id) {
                let denominator = interval.as_secs_f64().max(f64::EPSILON) * MIB as f64;
                let read_rate =
                    disk.bytes_read.saturating_sub(before.bytes_read) as f64 / denominator;
                let write_rate =
                    disk.bytes_written.saturating_sub(before.bytes_written) as f64 / denominator;
                println!("Member ID {id}: read {read:.2} MiB ({read_rate:.2} MiB/s), wrote {written:.2} MiB ({write_rate:.2} MiB/s)");
                continue;
            }
        }
        println!("Member ID {id}: read {read:.2} MiB, wrote {written:.2} MiB");
    }
    println!(
        "Staged: {}, slabs: {} large / {} small, compacted: {}, dirty write-intent rows: {}",
        human_size(current.staged_bytes),
        current.slabs_large,
        current.slabs_small,
        current.compacted_slabs,
        current.dirty_write_intent_rows
    );
    print_usb_storage(
        "USB stored",
        current.physical_usb_bytes,
        current.logical_usb_bytes,
    );
    if let Some(error) = &current.last_stats_error {
        eprintln!("Incomplete statistics: {error}");
    }
    if let Some(fault) = pool.last_fault() {
        let labels = engine_labels(pool);
        match fault.member_id {
            Some(id) => eprintln!("{}: {}", label_or_unknown(&labels, id), fault.reason),
            None => eprintln!("{}", fault.reason),
        }
    }
}

pub(crate) fn print_usb_storage(label: &str, physical: u64, logical: u64) {
    let ratio = match (physical, logical) {
        (_, 0) => "n/a".into(),
        (0, _) => "∞x".into(),
        _ => format!("{:.2}x", logical as f64 / physical as f64),
    };
    let saved = if logical == 0 {
        0.0
    } else {
        100.0 * (logical.saturating_sub(physical) as f64 / logical as f64)
    };
    println!(
        "{label}: {} physical / {} logical ({ratio}, saved {saved:.1}%)",
        human_size(physical),
        human_size(logical)
    );
}

pub(crate) fn human_size(bytes: u64) -> String {
    let mut size = bytes as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB", "PiB"] {
        if size < 1024.0 || unit == "PiB" {
            return format!("{size:.2} {unit}");
        }
        size /= 1024.0;
    }
    unreachable!()
}
