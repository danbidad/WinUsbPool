use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use usbpool_core::{
    config::InitialHubTopology,
    v6::{SUPERBLOCK_BYTES, SUPERBLOCK_FILE},
    PoolEngine, PoolOpenOptions, SuperblockV6, UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
};
use usbpool_win::volumes::{
    inspect_member_usb_topology_with_overrides, list_volumes, mount_point_volume_guid, BusKind,
    DriveKind, MemberUsbTopology, VolumeInfo,
};

use crate::{
    settings::{AppConfig, HubSettings, RegisteredPool, MIB},
    AppError, Result,
};

#[derive(Clone, Copy, Debug, Default)]
pub struct OpenPoolTimings {
    pub open_ms: u128,
}

pub fn cache_mb_to_bytes(mb: u64) -> Result<u64> {
    mb.checked_mul(MIB)
        .ok_or_else(|| AppError::Message("The cache size is too large.".into()))
}

pub fn open_options_for_registered_pool(pool: &RegisteredPool) -> Result<PoolOpenOptions> {
    Ok(PoolOpenOptions {
        meta_dir_override: Some(pool.meta_dir.clone()),
        compression_override: pool.pending_compression,
        cache_mode_override: Some(pool.cache_mode),
        reserve_percent_override: pool.reserve_percent,
        ram_cache_bytes_override: (pool.ram_cache_mb > 0)
            .then(|| cache_mb_to_bytes(pool.ram_cache_mb))
            .transpose()?,
        max_cache_bytes_override: Some(cache_mb_to_bytes(pool.cache_mb)?),
        ..PoolOpenOptions::default()
    })
}

pub fn apply_hub_topology_with_inspector(
    engine: &PoolEngine,
    hub_settings: &HubSettings,
    inspect: impl FnOnce(&[(u32, PathBuf)]) -> MemberUsbTopology,
) -> usbpool_core::Result<()> {
    let members = engine.member_roots_with_ids();
    engine.set_hub_policy(hub_policy(
        &members,
        &[],
        hub_settings,
        inspect(&members),
        log_failsafe,
    ))
}

const FAILSAFE_HUB: &str = "HUB-UNKNOWN-FAILSAFE";

fn hub_policy(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    settings: &HubSettings,
    topology: MemberUsbTopology,
    mut on_failsafe: impl FnMut(u32, &Path, &VolumeInfo),
) -> InitialHubTopology {
    let (member_hubs, hub_limits) = topology.unpowered_hub_write_limits_with_overrides(
        &settings.hub_external_power,
        &settings.hub_write_limits,
        UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
    );
    let cooldowns = topology.unpowered_hub_switch_cooldowns_ms(
        &settings.hub_external_power,
        &settings.hub_write_limits,
        UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
        &settings.hub_switch_cooldown_ms,
    );
    let group_names: BTreeMap<_, _> = member_hubs
        .iter()
        .filter_map(|(id, &group)| {
            let hub = topology
                .member_external_hubs
                .get(id)?
                .trim()
                .to_ascii_uppercase();
            let key = topology.companion_hub_aliases.get(&hub).unwrap_or(&hub);
            Some((group, key.to_ascii_uppercase()))
        })
        .collect();
    let mut policy = InitialHubTopology {
        member_hub_groups: member_hubs
            .into_iter()
            .map(|(member, hub)| (member, group_names[&hub].clone()))
            .collect(),
        hub_limits: hub_limits
            .into_iter()
            .map(|(hub, limit)| (group_names[&hub].clone(), limit))
            .collect(),
        hub_switch_cooldown_ms: cooldowns
            .into_iter()
            .map(|(hub, cooldown)| (group_names[&hub].clone(), cooldown))
            .collect(),
        protection_enabled: settings.hub_power_protection_enabled,
        flush_on_switch: settings.hub_flush_on_switch,
    };
    for (id, root) in members {
        if topology.member_external_hubs.contains_key(id)
            && topology.member_hub_groups.contains_key(id)
        {
            continue;
        }
        let Some(volume) = member_volume(root, volumes) else {
            continue;
        };
        if volume.bus_type != BusKind::Usb && volume.drive_type != DriveKind::Removable {
            continue;
        }
        policy.member_hub_groups.insert(*id, FAILSAFE_HUB.into());
        policy.hub_limits.insert(FAILSAFE_HUB.into(), 1);
        policy
            .hub_switch_cooldown_ms
            .insert(FAILSAFE_HUB.into(), 60);
        on_failsafe(*id, root, volume);
    }
    policy
}

fn log_failsafe(id: u32, root: &Path, volume: &VolumeInfo) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let entry = format!(
        "[unix {}.{:03}] WARN usbpool: member {id} at {root:?} on volume {} ({:?}) has no confirmed external hub group; using {FAILSAFE_HUB}\n",
        now.as_secs(), now.subsec_millis(), volume.volume_guid, volume.label,
    );
    let logged = AppConfig::path().is_ok_and(|path| {
        let log = path.with_file_name("gui.log");
        log.parent().is_some_and(|directory| {
            fs::create_dir_all(directory)
                .and_then(|()| OpenOptions::new().create(true).append(true).open(&log))
                .and_then(|mut file| file.write_all(entry.as_bytes()))
                .is_ok()
        })
    });
    if !logged {
        let _ = io::stderr().lock().write_all(entry.as_bytes());
    }
}

fn member_volume<'a>(root: &Path, volumes: &'a [VolumeInfo]) -> Option<&'a VolumeInfo> {
    if volumes.is_empty() {
        return None;
    }
    let root = root.canonicalize().unwrap_or_else(|_| root.to_owned());
    let normalized_guid = |guid: &str| guid.trim_end_matches(['\\', '/']).to_ascii_uppercase();
    if let Some(guid) = root.ancestors().find_map(|path| {
        let path_text = path.to_string_lossy();
        let key = normalized_guid(&path_text);
        if key.starts_with(r"\\?\VOLUME{") && key.ends_with('}') {
            return Some(key);
        }
        mount_point_volume_guid(path)
            .ok()
            .map(|guid| normalized_guid(&guid))
    }) {
        return volumes
            .iter()
            .find(|volume| normalized_guid(&volume.volume_guid) == guid);
    }

    fn access_key(path: &str) -> String {
        let path = path.replace('/', "\\");
        path.strip_prefix(r"\\?\")
            .unwrap_or(&path)
            .trim_end_matches('\\')
            .to_ascii_uppercase()
    }
    let root = access_key(&root.to_string_lossy());
    volumes
        .iter()
        .flat_map(|volume| {
            volume
                .access_paths
                .iter()
                .map(move |path| (volume, access_key(path)))
        })
        .filter(|(_, path)| {
            root == *path
                || root
                    .strip_prefix(path)
                    .is_some_and(|rest| rest.starts_with('\\'))
        })
        .max_by_key(|(_, path)| path.len())
        .map(|(volume, _)| volume)
}

fn inspect_hub_policy(
    members: &[(u32, PathBuf)],
    volumes: &[VolumeInfo],
    settings: &HubSettings,
) -> InitialHubTopology {
    let topology = inspect_member_usb_topology_with_overrides(
        members,
        volumes,
        &settings.volume_hub_overrides,
    );
    hub_policy(members, volumes, settings, topology, log_failsafe)
}

pub fn apply_hub_topology(
    engine: &PoolEngine,
    hub_settings: &HubSettings,
    volumes: &[VolumeInfo],
) -> usbpool_core::Result<()> {
    apply_hub_topology_for_roots(engine, &[], hub_settings, volumes)
}

/// Apply the current policy before resync, preferring supplied roots for returning or moved IDs.
pub fn apply_hub_topology_for_roots(
    engine: &PoolEngine,
    roots: &[(u32, PathBuf)],
    hub_settings: &HubSettings,
    volumes: &[VolumeInfo],
) -> usbpool_core::Result<()> {
    let mut members: BTreeMap<_, _> = engine.member_roots_with_ids().into_iter().collect();
    members.extend(roots.iter().cloned());
    let members: Vec<_> = members.into_iter().collect();
    engine.set_hub_policy(inspect_hub_policy(&members, volumes, hub_settings))
}

fn probe_member_root(root: &Path) -> usbpool_core::Result<(u32, PathBuf)> {
    let nested = root.join(".usbpool");
    let (mut file, location) = match File::open(nested.join(SUPERBLOCK_FILE)) {
        Ok(file) => (file, nested),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            (File::open(root.join(SUPERBLOCK_FILE))?, root.to_owned())
        }
        Err(error) => return Err(error.into()),
    };
    let mut bytes = [0; SUPERBLOCK_BYTES];
    file.read_exact(&mut bytes)?;
    let block = SuperblockV6::decode(&bytes)?;
    Ok((block.member_id, location))
}

pub fn open_pool_with_volumes(
    disks: &[PathBuf],
    options: PoolOpenOptions,
    degraded: bool,
    read_only: bool,
    hub_settings: &HubSettings,
    volumes: &[VolumeInfo],
) -> usbpool_core::Result<(PoolEngine, OpenPoolTimings)> {
    open_pool_with_member_probe(
        disks,
        options,
        degraded,
        read_only,
        hub_settings,
        volumes,
        probe_member_root,
    )
}

fn open_pool_with_member_probe(
    disks: &[PathBuf],
    mut options: PoolOpenOptions,
    degraded: bool,
    read_only: bool,
    hub_settings: &HubSettings,
    volumes: &[VolumeInfo],
    mut probe: impl FnMut(&Path) -> usbpool_core::Result<(u32, PathBuf)>,
) -> usbpool_core::Result<(PoolEngine, OpenPoolTimings)> {
    let started = Instant::now();
    // Before the hub policy exists, probe one member at a time with a read-only 4 KiB
    // superblock read. Reuse its location for topology lookup and leave validation to the engine.
    let members: Vec<_> = disks.iter().filter_map(|root| probe(root).ok()).collect();
    let probed_ids: BTreeSet<u32> = members.iter().map(|(id, _)| *id).collect();
    options.initial_hub_topology = Some(inspect_hub_policy(&members, volumes, hub_settings));
    let access = options.with_read_only(read_only);
    let engine = if degraded {
        PoolEngine::open_degraded(disks, access)?
    } else {
        PoolEngine::open_with_options(disks, access)?
    };
    if engine
        .member_roots_with_ids()
        .iter()
        .any(|(id, _)| !probed_ids.contains(id))
    {
        apply_hub_topology(&engine, hub_settings, volumes)?;
    }
    let open_ms = started.elapsed().as_millis();
    Ok((engine, OpenPoolTimings { open_ms }))
}

pub fn open_pool(
    disks: &[PathBuf],
    options: PoolOpenOptions,
    degraded: bool,
    read_only: bool,
) -> usbpool_core::Result<PoolEngine> {
    let volumes = list_volumes(true).unwrap_or_default();
    let settings = HubSettings::load_default();
    open_pool_with_volumes(disks, options, degraded, read_only, &settings, &volumes)
        .map(|(engine, _)| engine)
}

#[cfg(test)]
mod tests {
    use super::*;
    use usbpool_core::{
        device_id::StorageTransport, CacheMode, MemberDeviceIdentity, PoolInitOptions, RaidMode,
    };

    fn volume(id: u32, bus: BusKind, drive: DriveKind) -> VolumeInfo {
        serde_json::from_value(serde_json::json!({
            "volume_guid": format!("\\\\?\\Volume{{00000000-0000-0000-0000-{id:012x}}}\\"),
            "mount_folders": [],
            "access_paths": [],
            "label": format!("member-{id}"),
            "filesystem": "NTFS",
            "drive_type": drive,
            "bus_type": bus,
            "product_name": "",
            "total_bytes": 0,
            "free_bytes": 0,
            "has_media": true,
            "is_system_protected": false
        }))
        .unwrap()
    }

    #[test]
    fn puts_usb_and_removable_members_without_an_external_group_in_one_failsafe() {
        let mut volumes = [
            volume(10, BusKind::Usb, DriveKind::Fixed),
            volume(11, BusKind::Unknown, DriveKind::Removable),
            volume(12, BusKind::Unknown, DriveKind::Fixed),
            volume(13, BusKind::Usb, DriveKind::Fixed),
        ];
        volumes[0].usb_hub_id = Some("root hub".into());
        let members: Vec<_> = volumes
            .iter()
            .enumerate()
            .map(|(id, volume)| {
                (
                    id as u32,
                    PathBuf::from(volume.volume_guid.to_ascii_lowercase()).join(".usbpool"),
                )
            })
            .collect();
        let settings = HubSettings {
            hub_switch_cooldown_ms: BTreeMap::from([("external hub".into(), 91)]),
            hub_flush_on_switch: true,
            ..HubSettings::default()
        };
        let topology = MemberUsbTopology {
            member_hub_groups: BTreeMap::from([(0, 1), (3, 2)]),
            member_external_hubs: BTreeMap::from([(3, "external hub".into())]),
            ..MemberUsbTopology::default()
        };
        let mut reported = Vec::new();
        let policy = hub_policy(&members, &volumes, &settings, topology, |id, _, volume| {
            reported.push((id, volume.label.clone()));
        });
        assert_eq!(reported, [(0, "member-10".into()), (1, "member-11".into())]);
        assert_eq!(
            policy.member_hub_groups,
            BTreeMap::from([
                (0, FAILSAFE_HUB.into()),
                (1, FAILSAFE_HUB.into()),
                (3, "EXTERNAL HUB".into()),
            ])
        );
        assert_eq!(policy.hub_limits[FAILSAFE_HUB], 1);
        assert_eq!(policy.hub_switch_cooldown_ms[FAILSAFE_HUB], 60);
        assert_eq!(policy.hub_switch_cooldown_ms["EXTERNAL HUB"], 91);
        assert!(policy.protection_enabled);
        assert!(policy.flush_on_switch);
    }

    #[test]
    fn applies_injected_topology_and_hub_write_limits_to_opened_members() {
        const STRIPE: usize = 262_144;
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member-0"), temp.path().join("member-1")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                stripe_size: STRIPE,
                cache_mode: CacheMode::WriteThrough,
                reserve_percent: 0,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let engine = PoolEngine::open(&[roots[1].clone(), roots[0].clone()]).unwrap();
        let settings = HubSettings {
            hub_write_limits: BTreeMap::from([("HUB A".into(), 3)]),
            ..HubSettings::default()
        };
        apply_hub_topology_with_inspector(&engine, &settings, |members| {
            assert_eq!(
                members,
                [
                    (0, roots[0].canonicalize().unwrap()),
                    (1, roots[1].canonicalize().unwrap())
                ]
            );
            let topology = MemberUsbTopology {
                member_hub_groups: BTreeMap::from([(0, 1), (1, 1)]),
                member_external_hubs: BTreeMap::from([(0, "HUB A".into()), (1, "HUB A".into())]),
                ..MemberUsbTopology::default()
            };
            assert_eq!(
                topology.unpowered_hub_write_limits_with_overrides(
                    &settings.hub_external_power,
                    &settings.hub_write_limits,
                    UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
                ),
                (BTreeMap::from([(0, 1), (1, 1)]), BTreeMap::from([(1, 3)]))
            );
            topology
        })
        .unwrap();
        let file = engine.create_file("placement.bin", 0).unwrap();
        let data = vec![0x57; 2 * STRIPE];
        engine.write_at(file.id, 0, &data).unwrap();
        let mut readback = vec![0; data.len()];
        assert_eq!(
            engine.read_at(file.id, 0, &mut readback).unwrap(),
            data.len()
        );
        assert_eq!(readback, data);
        engine.shutdown().unwrap();
    }

    #[test]
    fn applies_known_and_failsafe_groups_before_a_missing_member_returns() {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..3)
            .map(|id| temp.path().join(format!("member-{id}")))
            .collect();
        let identities = roots
            .iter()
            .enumerate()
            .map(|(id, root)| {
                (
                    root.clone(),
                    MemberDeviceIdentity {
                        volume_id: Some(format!("member-{id}")),
                        physical_disk_id: Some(id as u32),
                        transport: StorageTransport::NonUsb,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: RaidMode::Raid5,
                meta_dir: Some(temp.path().join("meta")),
                cache_mode: CacheMode::WriteThrough,
                device_identity_overrides: identities.clone(),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let options = PoolOpenOptions {
            device_identity_overrides: identities,
            ..PoolOpenOptions::default()
        };
        let engine = PoolEngine::open_with_options(&roots, options.clone()).unwrap();
        let file = engine.create_file("returning.bin", 0).unwrap();
        engine
            .write_at(file.id, 0, &vec![0x31; 512 * 1024])
            .unwrap();
        engine.shutdown().unwrap();
        drop(engine);

        let engine = PoolEngine::open_degraded(&roots[..2], options).unwrap();
        assert_eq!(engine.missing_members(), [2]);
        engine
            .write_at(file.id, 0, &vec![0x42; 512 * 1024])
            .unwrap();
        engine.flush_all().unwrap();

        let mut known = volume(20, BusKind::Usb, DriveKind::Fixed);
        known.usb_hub_id = Some("A-TEST-HUB".into());
        known.usb_hub_is_external = true;
        let unknown = volume(21, BusKind::Unknown, DriveKind::Removable);
        let updates = [
            (0, PathBuf::from(&known.volume_guid).join("moved")),
            (2, PathBuf::from(&unknown.volume_guid).join("returning")),
        ];
        apply_hub_topology_for_roots(
            &engine,
            &updates,
            &HubSettings::default(),
            &[known, unknown],
        )
        .unwrap();
        engine.resync_members_report(&roots[2..]).unwrap();
        assert!(engine.missing_members().is_empty());

        engine
            .write_at(file.id, 0, &vec![0x53; 512 * 1024])
            .unwrap();
        engine.flush_all().unwrap();
        let events = engine.io_flight_snapshot().events;
        assert!(events
            .iter()
            .any(|event| event.member_id == 0 && event.hub_id == Some(1)));
        assert!(events
            .iter()
            .any(|event| event.member_id == 2 && event.hub_id == Some(2)));
        engine.shutdown().unwrap();
    }

    #[test]
    fn reapplies_hub_topology_when_engine_reads_a_member_missed_by_the_probe() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member-0")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                cache_mode: CacheMode::WriteThrough,
                reserve_percent: 0,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let mut usb = volume(22, BusKind::Usb, DriveKind::Fixed);
        usb.volume_guid = roots[0]
            .ancestors()
            .find_map(|path| mount_point_volume_guid(path).ok())
            .unwrap();
        usb.usb_hub_id = Some("RECOVERED-MEMBER-TEST-HUB".into());
        usb.usb_hub_is_external = true;

        let (engine, _) = open_pool_with_member_probe(
            &roots,
            PoolOpenOptions::default(),
            false,
            false,
            &HubSettings::default(),
            &[usb],
            |root| {
                assert_eq!(root, roots[0]);
                Err(io::Error::from(io::ErrorKind::NotFound).into())
            },
        )
        .unwrap();

        let file = engine.create_file("recovered.bin", 0).unwrap();
        engine.write_at(file.id, 0, &[0x53; 4096]).unwrap();
        engine.flush_all().unwrap();
        assert!(engine
            .io_flight_snapshot()
            .events
            .iter()
            .any(|event| event.member_id == 0 && event.hub_id.is_some()));
        engine.shutdown().unwrap();
    }

    #[test]
    fn compression_mount_preserves_db_policy_and_persists_writable_override() {
        use usbpool_core::CompressionCodec as Codec;
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        let meta_dir = temp.path().join("meta");
        PoolEngine::init(&roots, PoolInitOptions {
            meta_dir: Some(meta_dir.clone()),
            compression: Codec::Lz4,
            ..Default::default()
        }).unwrap();
        let mut pool: RegisteredPool = serde_json::from_value(serde_json::json!({
            "pool_id": "test", "name": "test", "meta_dir": meta_dir,
            "mount_point": "Z:", "auto_mount": false, "cache_mode": "write-through",
            "compression": "none"
        })).unwrap();
        let sb_path = roots[0].join(SUPERBLOCK_FILE);
        let mut block = SuperblockV6::read_member_root(&roots[0]).unwrap();
        let mut settings: serde_json::Value = serde_json::from_str(&block.config_json).unwrap();
        settings["compression"] = "none".into();
        block.config_json = settings.to_string();
        fs::write(&sb_path, block.encode().unwrap()).unwrap();

        let mount = |pool: &RegisteredPool, read_only| {
            PoolEngine::open_with_options(&roots,
                open_options_for_registered_pool(pool).unwrap().with_read_only(read_only)).unwrap()
        };
        assert_eq!(open_options_for_registered_pool(&pool).unwrap().compression_override, None);
        let engine = mount(&pool, false);
        assert_eq!(engine.metadata().compression, Codec::Lz4);
        engine.shutdown().unwrap();
        drop(engine);

        pool.pending_compression = Some(Codec::ZstdFast);
        let before = fs::read(&sb_path).unwrap();
        let engine = mount(&pool, true);
        assert_eq!(engine.metadata().compression, Codec::Lz4);
        engine.shutdown_with_mode(false).unwrap();
        drop(engine);
        assert_eq!(fs::read(&sb_path).unwrap(), before);

        let engine = mount(&pool, false);
        assert_eq!(engine.metadata().compression, Codec::ZstdFast);
        engine.shutdown().unwrap();
        drop(engine);
        let block = SuperblockV6::read_member_root(&roots[0]).unwrap();
        let settings: serde_json::Value = serde_json::from_str(&block.config_json).unwrap();
        assert_eq!(settings["compression"], "zstd_fast");
        pool.pending_compression = None;
        let engine = mount(&pool, true);
        assert_eq!(engine.metadata().compression, Codec::ZstdFast);
        engine.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn rejects_cache_size_overflow() {
        assert_eq!(cache_mb_to_bytes(512).unwrap(), 512 * MIB);
        assert!(cache_mb_to_bytes(u64::MAX).is_err());
    }
}
