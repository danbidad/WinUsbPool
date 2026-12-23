use std::collections::BTreeMap;
use std::path::PathBuf;

use usbpool_core::{scan_pools, MemberState, PoolEngine};

use super::member_paths;
use crate::format::{
    human_size, labeled_member, member_error, print_device_topology, print_metadata,
    print_missing_members, print_usb_storage, root_label, root_member_labels, unknown_member,
};
use crate::Result;

pub(crate) fn info(disks: Vec<PathBuf>, meta: Option<PathBuf>) -> Result<()> {
    let disks = member_paths(meta.as_deref(), &disks, &[])?;
    let info = PoolEngine::inspect_with_meta(&disks, meta.as_deref())
        .map_err(|error| member_error(&error, &root_member_labels(&disks)))?;
    print_metadata(&info.metadata);
    println!("Members: {}", info.members.len());
    println!("SSD meta dir: {}", info.meta_dir.display());
    println!(
        "SSD usage: {} meta / {} staged ({} dirty write-intent rows)",
        human_size(info.ssd_meta_bytes),
        human_size(info.ssd_stage_bytes),
        info.dirty_write_intent_rows
    );
    print_usb_storage(
        "USB stored",
        info.physical_usb_bytes,
        info.logical_usb_bytes,
    );
    println!("{}", crate::format::compression_stats(info.compression));
    for member in &info.members {
        if member.root.as_os_str().is_empty() {
            println!("{}: missing", unknown_member(member.member_id));
            continue;
        }
        let state = match member.state {
            MemberState::Active => "active",
        };
        println!(
            "{} {} ({state}): {} total / {} free / {} reserved",
            labeled_member(member.member_id, &root_label(&member.root)),
            member.root.display(),
            human_size(member.total_bytes),
            human_size(member.free_bytes),
            human_size(member.reserved_bytes)
        );
    }
    print_device_topology(&info.device_topology);
    println!(
        "Effective usable capacity: {} total, {} free",
        human_size(info.effective_total_bytes),
        human_size(info.effective_free_bytes)
    );
    println!(
        "Estimated writable capacity (shared space): {} small files / {} large sequential files",
        human_size(info.small_writable_bytes),
        human_size(info.large_writable_bytes)
    );
    if info.physical_usable_total_bytes != info.effective_total_bytes
        || info.physical_usable_free_bytes != info.effective_free_bytes
    {
        println!(
            "Physical usable capacity: {} total, {} free",
            human_size(info.physical_usable_total_bytes),
            human_size(info.physical_usable_free_bytes)
        );
    }
    println!(
        "Reserved for USB longevity: {}",
        human_size(info.reserved_usb_bytes)
    );
    Ok(())
}

pub(crate) fn scan(extra_dirs: &[PathBuf]) -> Result<()> {
    let pools = scan_pools(extra_dirs)?;
    if pools.is_empty() {
        println!("No usbpool pools found.");
    }
    for pool in pools {
        let labels: BTreeMap<_, _> = pool
            .found_members
            .iter()
            .map(|member| {
                (
                    member.member_id,
                    labeled_member(member.member_id, &root_label(&member.root)),
                )
            })
            .collect();
        println!("Pool ID: {}", pool.pool_id);
        println!("Format version: {}", pool.format_version);
        println!(
            "Expected members: {}",
            pool.expected_member_ids
                .as_ref()
                .map_or(pool.found_members.len(), Vec::len)
        );
        println!("Name: {}", pool.pool_name);
        println!("Meta dir: {}", pool.meta_dir.display());
        for member in pool.found_members {
            println!(
                "{} ({} total / {} free)",
                labels[&member.member_id],
                human_size(member.total_bytes),
                human_size(member.free_bytes)
            );
        }
        if !pool.missing_member_ids.is_empty() {
            print_missing_members(&pool.missing_member_ids, &labels);
        }
    }
    Ok(())
}
