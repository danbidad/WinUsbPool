use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    path::{Path, PathBuf},
};

use crate::usb_topology::UsbTopologyInfo;

use super::{
    enumerate::{access_key, canonical_guid, containing_volume_guid, list_volumes_for_topology},
    BusKind, DriveKind, VolumeInfo,
};

/// Identify pool members on volumes currently connected at USB 3.x speeds.
pub fn usb3_member_roots(member_roots: &[PathBuf]) -> BTreeSet<PathBuf> {
    let Ok(volumes) = list_volumes_for_topology() else {
        return BTreeSet::new();
    };
    usb3_member_roots_with_volumes(member_roots, &volumes)
}

/// Identify USB 3.x member roots using an existing Windows volume inventory.
pub fn usb3_member_roots_with_volumes(
    member_roots: &[PathBuf],
    volumes: &[VolumeInfo],
) -> BTreeSet<PathBuf> {
    if volumes.is_empty() {
        return BTreeSet::new();
    }
    member_roots
        .iter()
        .filter(|root| {
            let resolved = resolved_member_root(root);
            member_volume(&resolved, volumes, |path| containing_volume_guid(path).ok())
                .is_some_and(is_usb3_volume)
        })
        .cloned()
        .collect()
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MemberUsbTopology {
    pub usb3_member_roots: BTreeSet<PathBuf>,
    pub member_hub_groups: BTreeMap<u32, u32>,
    pub member_external_hubs: BTreeMap<u32, String>,
}

impl MemberUsbTopology {
    /// Match supplied member paths against an inventory, optionally resolving their volume GUIDs.
    pub fn from_volumes(
        members: &[(u32, PathBuf)],
        volumes: &[VolumeInfo],
        resolve_guid: impl FnMut(&Path) -> Option<String>,
    ) -> Self {
        Self::from_volumes_with_overrides(members, volumes, &BTreeMap::new(), resolve_guid)
    }

    /// Match members and apply manual external hub assignments to direct connections.
    pub fn from_volumes_with_overrides(
        members: &[(u32, PathBuf)],
        volumes: &[VolumeInfo],
        volume_hub_overrides: &BTreeMap<String, String>,
        mut resolve_guid: impl FnMut(&Path) -> Option<String>,
    ) -> Self {
        collect_member_usb_topology(members, volumes, volume_hub_overrides, |root| {
            member_volume(root, volumes, &mut resolve_guid)
        })
    }

    /// Build write limits for external hubs whose separate power is off or unset.
    pub fn unpowered_hub_write_limits(
        &self,
        hub_external_power: &BTreeMap<String, bool>,
        max_concurrent: usize,
    ) -> (BTreeMap<u32, u32>, BTreeMap<u32, usize>) {
        self.unpowered_hub_write_limits_with_overrides(
            hub_external_power,
            &BTreeMap::new(),
            max_concurrent,
        )
    }

    /// Build write limits using the saved override for each unpowered external hub.
    pub fn unpowered_hub_write_limits_with_overrides(
        &self,
        hub_external_power: &BTreeMap<String, bool>,
        hub_write_limits: &BTreeMap<String, usize>,
        default_max_concurrent: usize,
    ) -> (BTreeMap<u32, u32>, BTreeMap<u32, usize>) {
        let mut member_hubs = BTreeMap::new();
        let mut hub_limits = BTreeMap::new();

        let mut groups = BTreeMap::<&str, Vec<u32>>::new();
        for (&member_id, hub_id) in &self.member_external_hubs {
            if !hub_external_power.get(hub_id).copied().unwrap_or(false) {
                groups.entry(hub_id).or_default().push(member_id);
            }
        }
        let limited_groups = groups.into_iter().filter_map(|(hub_id, members)| {
            let limit = hub_write_limits
                .get(hub_id)
                .copied()
                .unwrap_or(default_max_concurrent);
            (limit > 0).then_some((members, limit))
        });
        for (group_id, (members, limit)) in (1u32..).zip(limited_groups) {
            member_hubs.extend(members.into_iter().map(|member_id| (member_id, group_id)));
            hub_limits.insert(group_id, limit);
        }
        (member_hubs, hub_limits)
    }
}

/// Map actual member IDs to known hub groups using the supplied inventory and GUID resolver.
pub fn member_hub_groups_from_volumes(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    resolve_guid: impl FnMut(&Path) -> Option<String>,
) -> BTreeMap<u32, u32> {
    MemberUsbTopology::from_volumes(members, volumes, resolve_guid).member_hub_groups
}

/// Inspect both USB link speeds and hub groups with a single Windows volume enumeration.
pub fn inspect_member_usb_topology(members: &[(u32, PathBuf)]) -> MemberUsbTopology {
    let Ok(volumes) = list_volumes_for_topology() else {
        return MemberUsbTopology::default();
    };
    inspect_member_usb_topology_with_volumes(members, &volumes)
}

/// Inspect member topology using an existing Windows volume inventory.
pub fn inspect_member_usb_topology_with_volumes(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
) -> MemberUsbTopology {
    inspect_member_usb_topology_with_overrides(members, volumes, &BTreeMap::new())
}

/// Inspect member topology and apply stored external hub assignments.
pub fn inspect_member_usb_topology_with_overrides(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    volume_hub_overrides: &BTreeMap<String, String>,
) -> MemberUsbTopology {
    collect_member_usb_topology(members, volumes, volume_hub_overrides, |root| {
        let resolved = resolved_member_root(root);
        member_volume(&resolved, volumes, |path| containing_volume_guid(path).ok())
    })
}

pub fn member_hub_groups_for_members(members: &[(u32, PathBuf)]) -> BTreeMap<u32, u32> {
    inspect_member_usb_topology(members).member_hub_groups
}

fn collect_member_usb_topology<'a>(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    volume_hub_overrides: &BTreeMap<String, String>,
    mut find_volume: impl FnMut(&Path) -> Option<&'a VolumeInfo>,
) -> MemberUsbTopology {
    let mut topology = MemberUsbTopology::default();
    if volumes.is_empty() {
        return topology;
    }
    let overrides: BTreeMap<_, _> = volume_hub_overrides
        .iter()
        .filter_map(|(guid, hub_id)| {
            nonempty_hub_id(Some(hub_id)).map(|hub_id| (guid.trim().to_ascii_lowercase(), hub_id))
        })
        .collect();
    let mut detected_hubs_by_disk = HashMap::new();
    let mut overrides_by_disk = HashMap::new();
    for volume in volumes {
        let Some(disk) = volume.disk_number else {
            continue;
        };
        if let Some(hub) = detected_external_hub_id(volume) {
            detected_hubs_by_disk.entry(disk).or_insert(hub);
        }
        if let Some(hub) = manual_external_hub_id(volume, &overrides) {
            overrides_by_disk.entry(disk).or_insert(hub);
        }
    }
    let external_hubs: HashMap<_, _> = volumes
        .iter()
        .filter_map(|volume| {
            let disk = volume.disk_number;
            let hub = detected_external_hub_id(volume)
                .or_else(|| disk.and_then(|disk| detected_hubs_by_disk.get(&disk).copied()))
                .or_else(|| manual_external_hub_id(volume, &overrides))
                .or_else(|| disk.and_then(|disk| overrides_by_disk.get(&disk).copied()));
            hub.map(|hub_id| (volume.volume_guid.as_str(), hub_id))
        })
        .collect();
    let groups = crate::usb_topology::analyze_usb_hub_groups_by(volumes, |volume| {
        external_hubs
            .get(volume.volume_guid.as_str())
            .copied()
            .or_else(|| {
                // Keep the detected USB root hub for placement when there is no override.
                if volume.bus_type == BusKind::Usb {
                    nonempty_hub_id(volume.usb_hub_id.as_deref())
                } else {
                    None
                }
            })
    });
    for (id, root) in members {
        let Some(volume) = find_volume(root) else {
            continue;
        };
        if is_usb3_volume(volume) {
            topology.usb3_member_roots.insert(root.clone());
        }
        if let Some(&group) = groups.get(&volume.volume_guid) {
            topology.member_hub_groups.insert(*id, group);
        }
        if let Some(hub_id) = external_hubs.get(volume.volume_guid.as_str()) {
            topology
                .member_external_hubs
                .insert(*id, hub_id.to_ascii_uppercase());
        }
    }
    topology
}

fn detected_external_hub_id(volume: &VolumeInfo) -> Option<&str> {
    if volume.bus_type == BusKind::Usb && volume.usb_hub_is_external {
        return nonempty_hub_id(volume.usb_hub_id.as_deref());
    }
    None
}

fn manual_external_hub_id<'a>(
    volume: &VolumeInfo,
    overrides: &BTreeMap<String, &'a str>,
) -> Option<&'a str> {
    if !volume.disk_only
        && (matches!(volume.bus_type, BusKind::Usb | BusKind::Sd | BusKind::Mmc)
            || volume.drive_type == DriveKind::Removable)
    {
        return overrides
            .get(&volume.volume_guid.trim().to_ascii_lowercase())
            .copied();
    }
    None
}

fn is_usb3_volume(volume: &VolumeInfo) -> bool {
    volume.bus_type == BusKind::Usb && volume.usb_speed.is_usb3()
}

fn nonempty_hub_id(hub_id: Option<&str>) -> Option<&str> {
    hub_id.map(str::trim).filter(|id| !id.is_empty())
}

pub(super) fn is_external_hub(topology: &UsbTopologyInfo) -> bool {
    nonempty_hub_id(topology.hub_id.as_deref()).is_some() && !topology.hub_is_root
}

fn resolved_member_root(root: &Path) -> PathBuf {
    // Follow junctions and symlinks to the volume that will serve the I/O.
    fs::canonicalize(root)
        .or_else(|_| std::path::absolute(root))
        .unwrap_or_else(|_| root.to_owned())
}

fn member_volume<'a>(
    root: &Path,
    volumes: &'a [VolumeInfo],
    mut resolve_guid: impl FnMut(&Path) -> Option<String>,
) -> Option<&'a VolumeInfo> {
    let guid = resolve_guid(root).or_else(|| {
        root.ancestors()
            .find_map(|path| canonical_guid(&path.to_string_lossy()))
    });
    if let Some(guid) = guid {
        return volumes
            .iter()
            .find(|volume| volume.volume_guid.eq_ignore_ascii_case(&guid));
    }

    let root_key = access_key(&root.to_string_lossy());
    // Prefer the deepest mount point when one volume is mounted inside another.
    volumes
        .iter()
        .flat_map(|volume| volume.access_paths.iter().map(move |path| (volume, path)))
        .filter_map(|(volume, path)| {
            let key = access_key(path);
            let matches_root = root_key == key
                || root_key
                    .strip_prefix(&key)
                    .is_some_and(|rest| rest.starts_with('\\'));
            matches_root.then_some((volume, key.len()))
        })
        .max_by_key(|(_, len)| *len)
        .map(|(volume, _)| volume)
}
