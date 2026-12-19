use std::{path::PathBuf, time::Instant};

use usbpool_core::{PoolEngine, PoolOpenOptions, UNPOWERED_HUB_MAX_CONCURRENT_WRITES};
use usbpool_win::volumes::{
    inspect_member_usb_topology_with_overrides, list_volumes, usb3_member_roots_with_volumes,
    MemberUsbTopology, VolumeInfo,
};

use crate::{
    settings::{HubSettings, RegisteredPool, MIB},
    AppError, Result,
};

#[derive(Clone, Copy, Debug, Default)]
pub struct OpenPoolTimings {
    pub usb3_ms: u128,
    pub open_ms: u128,
}

pub fn cache_mb_to_bytes(mb: u64) -> Result<u64> {
    mb.checked_mul(MIB)
        .ok_or_else(|| AppError::Message("The cache size is too large.".into()))
}

pub fn open_options_for_registered_pool(
    pool: &RegisteredPool,
    usb3_member_roots: Vec<PathBuf>,
) -> Result<PoolOpenOptions> {
    Ok(PoolOpenOptions {
        meta_dir_override: Some(pool.meta_dir.clone()),
        compression_override: Some(pool.compression),
        cache_mode_override: Some(pool.cache_mode),
        batch_file_deletes: pool.batch_file_deletes,
        ram_cache_bytes_override: (pool.ram_cache_mb > 0)
            .then(|| cache_mb_to_bytes(pool.ram_cache_mb))
            .transpose()?,
        max_cache_bytes_override: Some(cache_mb_to_bytes(pool.cache_mb)?),
        auto_tier_enabled_override: Some(pool.auto_tier_enabled),
        usb_speed_limit_percent_override: Some(pool.usb_speed_limit_percent),
        destage_limit_mbps_override: Some(0),
        usb3_member_roots: usb3_member_roots.into_iter().collect(),
        ..PoolOpenOptions::default()
    })
}

pub fn apply_hub_topology_with_inspector(
    engine: &PoolEngine,
    hub_settings: &HubSettings,
    inspect: impl FnOnce(&[(u32, PathBuf)]) -> MemberUsbTopology,
) {
    let topology = inspect(&engine.member_roots_with_ids());
    let (member_hubs, hub_limits) = topology.unpowered_hub_write_limits_with_overrides(
        &hub_settings.hub_external_power,
        &hub_settings.hub_write_limits,
        UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
    );
    engine.set_member_hub_groups(topology.member_hub_groups);
    engine.set_hub_write_limits(member_hubs, hub_limits);
}

pub fn apply_hub_topology(engine: &PoolEngine, hub_settings: &HubSettings, volumes: &[VolumeInfo]) {
    apply_hub_topology_with_inspector(engine, hub_settings, |members| {
        inspect_member_usb_topology_with_overrides(
            members,
            volumes,
            &hub_settings.volume_hub_overrides,
        )
    });
}

pub fn open_pool_with_volumes(
    disks: &[PathBuf],
    mut options: PoolOpenOptions,
    degraded: bool,
    read_only: bool,
    hub_settings: &HubSettings,
    volumes: &[VolumeInfo],
) -> usbpool_core::Result<(PoolEngine, OpenPoolTimings)> {
    let started = Instant::now();
    options.usb3_member_roots = usb3_member_roots_with_volumes(disks, volumes);
    let usb3_ms = started.elapsed().as_millis();

    let started = Instant::now();
    let access = options.with_read_only(read_only);
    let engine = if degraded {
        PoolEngine::open_degraded(disks, access)?
    } else {
        PoolEngine::open_with_options(disks, access)?
    };
    apply_hub_topology(&engine, hub_settings, volumes);
    let open_ms = started.elapsed().as_millis();
    Ok((engine, OpenPoolTimings { usb3_ms, open_ms }))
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
    use std::collections::BTreeMap;
    use usbpool_core::{CacheMode, PoolInitOptions};

    #[test]
    fn applies_injected_topology_and_hub_write_limits_to_opened_members() {
        const STRIPE: usize = 64 * 1024;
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
        });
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
    fn rejects_cache_size_overflow() {
        assert_eq!(cache_mb_to_bytes(512).unwrap(), 512 * MIB);
        assert!(cache_mb_to_bytes(u64::MAX).is_err());
    }
}
