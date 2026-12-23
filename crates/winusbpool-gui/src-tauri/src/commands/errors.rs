use crate::{config::GuiConfig, config::RegisteredPool, i18n::t};
use std::{collections::BTreeMap, collections::BTreeSet, path::Path, path::PathBuf};
use usbpool_core::{PoolEngine, PoolError, PoolFaultInfo, ResyncReport};
use usbpool_win::volumes::VolumeInfo;

fn member_label(id: u32) -> String {
    let number = u64::from(id) + 1;
    t(&format!("멤버 {number}"), &format!("Member {number}")).into_owned()
}

pub(super) fn describe_member(
    id: Option<u32>,
    volume: Option<&VolumeInfo>,
    saved_label: &str,
    path: Option<&Path>,
    guid: Option<&str>,
) -> String {
    let mut parts = Vec::new();
    if let Some(volume) = volume {
        if !volume.product_name.trim().is_empty() {
            parts.push(volume.product_name.clone());
        }
    }
    let label = volume
        .map(|volume| volume.label.as_str())
        .filter(|label| !label.trim().is_empty())
        .unwrap_or(saved_label);
    if !label.trim().is_empty() && !parts.iter().any(|part| part == label) {
        parts.push(label.to_owned());
    }
    if let Some(disk) = volume.and_then(|volume| volume.disk_number) {
        parts.push(t(&format!("디스크 {disk}"), &format!("Disk {disk}")).into_owned());
    }
    if let Some(path) = path {
        parts.push(path.display().to_string());
    } else if let Some(path) = volume.and_then(|volume| volume.access_paths.first()) {
        parts.push(path.clone());
    }
    if parts.is_empty() {
        parts.extend(guid.map(str::to_owned));
    }
    match id {
        Some(id) if parts.is_empty() => member_label(id),
        Some(id) => format!("{} ({})", member_label(id), parts.join(" / ")),
        None => parts.join(" / "),
    }
}

pub(super) fn pool_member_labels(
    pool: &RegisteredPool,
    config: &GuiConfig,
    inventory: &[VolumeInfo],
    roots: &[(u32, PathBuf)],
) -> BTreeMap<u32, String> {
    let mut live = BTreeMap::new();
    for volume in inventory {
        if let Some(member) = volume
            .pool_membership
            .as_ref()
            .filter(|m| m.pool_id == pool.pool_id)
        {
            // Duplicate superblocks do not establish which connected device belongs to this ID.
            live.entry(member.member_id)
                .and_modify(|entry| *entry = None)
                .or_insert(Some(volume));
        }
    }
    let records: Vec<_> = config
        .volume_registry
        .iter()
        .filter_map(|(guid, record)| {
            let id = record.last_member_id?;
            (record.last_pool_id.as_deref() == Some(pool.pool_id.as_str()))
                .then_some((id, guid, record))
        })
        .collect();
    let ids: BTreeSet<_> = live
        .keys()
        .copied()
        .chain(roots.iter().map(|(id, _)| *id))
        .chain(records.iter().map(|(id, _, _)| *id))
        .collect();
    ids.into_iter()
        .map(|id| {
            let volume = live.get(&id).copied().flatten();
            let mut saved = records.iter().filter(|(member, guid, _)| {
                *member == id
                    && volume.is_none_or(|volume| volume.volume_guid.eq_ignore_ascii_case(guid))
            });
            let record = saved.next().filter(|_| saved.next().is_none());
            let volume = volume.or_else(|| {
                let (_, guid, _) = record?;
                inventory.iter().find(|volume| {
                    volume.volume_guid.eq_ignore_ascii_case(guid)
                        && volume.pool_membership.is_none()
                })
            });
            let root = roots
                .iter()
                .find(|(member, _)| *member == id)
                .map(|(_, path)| path.as_path());
            let path = root
                .or_else(|| record.and_then(|(_, _, record)| record.managed_mount_path.as_deref()));
            let label = describe_member(
                Some(id),
                volume,
                record.map_or("", |(_, _, record)| record.last_label.as_str()),
                path,
                volume
                    .map(|v| v.volume_guid.as_str())
                    .or_else(|| record.map(|(_, guid, _)| guid.as_str())),
            );
            (id, label)
        })
        .collect()
}

pub(super) fn format_pool_error(error: &PoolError, members: &BTreeMap<u32, String>) -> String {
    usbpool_app::error::format_pool_error(error, members, member_label)
}

pub(crate) fn pool_fault_message(
    fault: Option<&PoolFaultInfo>,
    fallback: Option<&PoolError>,
    fallback_text: &str,
    members: &BTreeMap<u32, String>,
) -> String {
    usbpool_app::error::format_pool_fault(fault, fallback, fallback_text, members, member_label)
}

pub(crate) fn generic_pool_fault() -> String {
    t("풀 I/O 오류가 발생했어요.", "Pool I/O error.").into_owned()
}

pub(super) fn describe_engine_error(
    error: &PoolError,
    engine: &PoolEngine,
    members: &BTreeMap<u32, String>,
) -> String {
    usbpool_app::error::describe_engine_error(error, engine, members, member_label)
}

pub(super) fn describe_engine_message(
    message: &str,
    engine: &PoolEngine,
    members: &BTreeMap<u32, String>,
) -> String {
    usbpool_app::error::describe_engine_message(message, engine, members, member_label)
}

pub(crate) fn with_pool_members(labels: &BTreeMap<u32, String>, reason: &str) -> String {
    if labels.is_empty() {
        return reason.to_owned();
    }
    let members = labels
        .values()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    format!("{members} · {reason}")
}

pub(super) fn format_resync_incomplete(
    report: &ResyncReport,
    labels: &BTreeMap<u32, String>,
) -> String {
    let mut message = format!(
        "Resync incomplete ({} rows completed, {} dirty rows remaining, {} rows failed)",
        report.completed_rows, report.remaining_dirty_rows, report.failed_rows,
    );
    if let Some(fault) = report.faults.first() {
        message.push_str(" · ");
        let member = fault.match_indices("member ").find_map(|(index, prefix)| {
            let id = fault[index + prefix.len()..].trim_start_matches("Some(");
            let end = id.find(|c: char| !c.is_ascii_digit()).unwrap_or(id.len());
            id[..end].parse::<u32>().ok()
        });
        if let Some(label) = member.and_then(|id| labels.get(&id)) {
            message.push_str(label);
            message.push_str(" · ");
            message.push_str(fault);
            return message;
        }
        message.push_str(fault);
    }
    with_pool_members(labels, &message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incomplete_resync_preserves_member_labels_and_fault() {
        let report = ResyncReport {
            completed_rows: 7,
            remaining_dirty_rows: 5,
            failed_rows: 2,
            faults: vec!["member 1 write failed: CRC error".into()],
            ..Default::default()
        };
        let labels = BTreeMap::from([(1, "Member 2 (Backup USB / Disk 4)".into())]);
        let message = format_resync_incomplete(&report, &labels);
        assert!(message.contains(&labels[&1]));
        assert!(message.contains(&report.faults[0]));
        assert!(message.contains("7 rows completed, 5 dirty rows remaining, 2 rows failed"));
    }
}
