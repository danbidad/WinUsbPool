use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};
use std::{env, fs, io};

use usbpool_core::{
    config::APP_DATA_DIR, PoolEngine, PoolError, PoolOpenOptions, ShutdownOptions,
    UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
};
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::volumes::{
    inspect_member_usb_topology_with_overrides, list_volumes, usb3_member_roots_with_volumes,
    MemberUsbTopology,
};

use crate::{human_size, print_stats, Result};

enum Event {
    Interrupt,
    Drained(usbpool_core::Result<()>),
}

#[derive(Default)]
struct HubConfig {
    hub_external_power: BTreeMap<String, bool>,
    volume_hub_overrides: BTreeMap<String, String>,
}

fn load_hub_config(path: &Path) -> HubConfig {
    let Some(mut config) = fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
    else {
        return HubConfig::default();
    };
    let power: BTreeMap<String, bool> = config
        .get_mut("hub_external_power")
        .and_then(|field| serde_json::from_value(field.take()).ok())
        .unwrap_or_default();
    HubConfig {
        hub_external_power: power
            .into_iter()
            .map(|(hub_id, powered)| (hub_id.trim().to_ascii_uppercase(), powered))
            .collect(),
        volume_hub_overrides: config
            .get_mut("volume_hub_overrides")
            .and_then(|field| serde_json::from_value(field.take()).ok())
            .unwrap_or_default(),
    }
}

fn apply_windows_member_usb_topology(
    engine: &PoolEngine,
    hub_external_power: &BTreeMap<String, bool>,
    inspect: impl FnOnce(&[(u32, PathBuf)]) -> MemberUsbTopology,
) {
    let topology = inspect(&engine.member_roots_with_ids());
    let (member_hubs, hub_limits) = topology
        .unpowered_hub_write_limits(hub_external_power, UNPOWERED_HUB_MAX_CONCURRENT_WRITES);
    engine.set_member_hub_groups(topology.member_hub_groups);
    engine.set_hub_write_limits(member_hubs, hub_limits);
}

pub(crate) fn open_pool(
    disks: &[PathBuf],
    mut options: PoolOpenOptions,
    degraded: bool,
    read_only: bool,
) -> usbpool_core::Result<PoolEngine> {
    let volumes = list_volumes(true).unwrap_or_default();
    options.usb3_member_roots = usb3_member_roots_with_volumes(disks, &volumes);
    let options = options.with_read_only(read_only);
    let engine = if degraded {
        PoolEngine::open_degraded(disks, options)?
    } else {
        PoolEngine::open_with_options(disks, options)?
    };
    let config = env::var_os("LOCALAPPDATA")
        .filter(|path| !path.is_empty())
        .map(|path| {
            load_hub_config(
                &PathBuf::from(path)
                    .join(APP_DATA_DIR)
                    .join("gui-config.json"),
            )
        })
        .unwrap_or_default();
    apply_windows_member_usb_topology(&engine, &config.hub_external_power, |members| {
        inspect_member_usb_topology_with_overrides(members, &volumes, &config.volume_hub_overrides)
    });
    Ok(engine)
}

pub(crate) fn drive_letter(value: &str) -> std::result::Result<String, String> {
    match value.as_bytes() {
        [letter, b':'] if matches!(letter.to_ascii_uppercase(), b'C'..=b'Z') => {
            Ok(value.to_ascii_uppercase())
        }
        _ => Err("expected a Windows drive letter from C: to Z: (such as Z:)".into()),
    }
}

pub(crate) fn run(
    disks: &[PathBuf],
    mount_options: MountOptions,
    open_options: PoolOpenOptions,
    read_only: bool,
    interval_secs: u64,
    fast_unmount: bool,
    drain_hot_on_unmount: bool,
    require_usb_backup: bool,
) -> Result<()> {
    if require_usb_backup && PoolEngine::member_format(disks)? == usbpool_core::PoolFormat::V5 {
        return Err(usbpool_core::PoolError::UnsupportedV5Operation("USB metadata backup").into());
    }
    let (events, wait) = mpsc::channel();
    let stop = events.clone();
    ctrlc::set_handler(move || {
        let _ = stop.send(Event::Interrupt);
    })?;

    let drive = mount_options.mount_point.clone();
    let pool = Arc::new(open_pool(disks, open_options, false, read_only)?);
    let mounted = MountedPool::mount(Arc::clone(&pool), mount_options)
        .map_err(|error| io::Error::other(format!("mount {drive}: {error:?}")))?;
    let started = Instant::now();
    let initial = pool.stats();
    println!(
        "Mounted {} at {drive}\\. Press Ctrl+C to unmount.",
        pool.manifest().pool_name
    );

    if interval_secs == 0 {
        let _ = wait.recv();
    } else {
        let interval = Duration::from_secs(interval_secs);
        let mut previous = initial.clone();
        let mut last = started;
        while let Err(mpsc::RecvTimeoutError::Timeout) = wait.recv_timeout(interval) {
            let now = Instant::now();
            let current = pool.stats();
            print_stats(&pool, &current, Some((&previous, now.duration_since(last))));
            previous = current;
            last = now;
        }
    }

    let pool = mounted.detach_host();
    if fast_unmount || pool.is_read_only() {
        shutdown_and_warn(&pool, false, require_usb_backup)?;
    } else {
        drain_and_shutdown(
            &pool,
            events,
            &wait,
            drain_hot_on_unmount,
            require_usb_backup,
        )?;
    }
    println!("Total I/O");
    print_stats(&pool, &pool.stats(), Some((&initial, started.elapsed())));
    println!("Unmounted {drive}");
    Ok(())
}

fn drain_and_shutdown(
    pool: &PoolEngine,
    events: mpsc::Sender<Event>,
    wait: &mpsc::Receiver<Event>,
    drain_hot: bool,
    require_usb_backup: bool,
) -> Result<()> {
    let stats = pool.stats();
    let files = if drain_hot {
        "Normal and Hot"
    } else {
        "Normal"
    };
    println!(
        "Draining {files} files to USB ({} pending drain). Press Ctrl+C again for fast unmount.",
        human_size(stats.pending_drain_bytes)
    );
    thread::scope(|scope| {
        let drain = scope.spawn(move || {
            let result = if drain_hot {
                pool.drain_all()
            } else {
                pool.drain_cache()
            };
            let _ = events.send(Event::Drained(result));
        });
        loop {
            match wait.recv_timeout(Duration::from_secs(1)) {
                Ok(Event::Drained(result)) => {
                    let shutdown = shutdown_and_warn(pool, result.is_ok(), require_usb_backup);
                    result?;
                    return Ok(shutdown?);
                }
                Ok(Event::Interrupt) => {
                    println!("Fast unmount requested. Persisting pending writes before shutdown.");
                    // Fast shutdown wakes the drain before waiting for its mutation lock.
                    let shutdown = shutdown_and_warn(pool, false, require_usb_backup);
                    drain
                        .join()
                        .map_err(|_| io::Error::other("cache drain panicked"))?;
                    if let Some(Event::Drained(Err(error))) = wait
                        .try_iter()
                        .find(|event| matches!(event, Event::Drained(_)))
                    {
                        if !matches!(&error, PoolError::InvalidPoolState(message) if message == "pool has been shut down")
                        {
                            return Err(error.into());
                        }
                    }
                    return Ok(shutdown?);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let current = pool.stats();
                    println!(
                        "Pending USB drain: {} ({} pending dirty stripes, {} pending tails), destaged since unmount: {}, Hot tier: {} files ({})",
                        human_size(current.pending_drain_bytes),
                        current.pending_dirty_stripes,
                        human_size(current.pending_tail_bytes),
                        human_size(current.destaged_bytes.saturating_sub(stats.destaged_bytes)),
                        current.hot_files_count,
                        human_size(current.hot_tier_bytes)
                    );
                }
                Err(error) => return Err(error.into()),
            }
        }
    })
}

fn shutdown_and_warn(pool: &PoolEngine, drain: bool, require_usb_backup: bool) -> Result<()> {
    let report = pool.shutdown_with_options(ShutdownOptions {
        drain,
        require_usb_backup,
    })?;
    if let Some(warning) = report.backup_warning() {
        eprintln!("usbpool: {warning}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use usbpool_core::{
        io::shard_path, CacheMode, CompressionCodec, MemberTarget, PoolInitOptions,
    };

    #[test]
    fn gui_hub_power_config_uses_normalized_keys_and_defaults_to_off() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        assert!(load_hub_config(&path).hub_external_power.is_empty());
        for contents in [
            r#"{"theme":"dark"}"#,
            r#"{"hub_external_power":{"hub":"on"}}"#,
            "{",
        ] {
            fs::write(&path, contents).unwrap();
            let config = load_hub_config(&path);
            assert!(config.hub_external_power.is_empty());
            assert!(config.volume_hub_overrides.is_empty());
        }
        fs::write(
            &path,
            r#"{"hub_external_power":{" hub A ":true,"hub B":false},"volume_hub_overrides":{"volume-a":"HUB B"}}"#,
        )
        .unwrap();
        let config = load_hub_config(&path);
        assert_eq!(
            config.hub_external_power,
            BTreeMap::from([("HUB A".to_owned(), true), ("HUB B".to_owned(), false)])
        );
        assert_eq!(config.volume_hub_overrides, BTreeMap::from([("volume-a".into(), "HUB B".into())]));
    }

    #[test]
    fn plan2_stage4_hub_wiring_applies_groups_to_opened_members() {
        const STRIPE: usize = 64 * 1024;
        let temp = tempfile::tempdir().unwrap();
        let meta = temp.path().join("meta");
        let mut roots: Vec<_> = (0..4)
            .map(|id| temp.path().join(format!("member-{id}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        PoolEngine::remove_member(&meta, &roots, MemberTarget::Id(1), |_| {}).unwrap();
        let removed = roots.remove(1);
        roots.rotate_right(1);
        let resolved: Vec<_> = roots
            .iter()
            .map(|root| root.canonicalize().unwrap())
            .collect();
        let engine = PoolEngine::open(&roots).unwrap();
        apply_windows_member_usb_topology(&engine, &BTreeMap::new(), |members| {
            assert_eq!(
                members,
                [
                    (0, resolved[1].clone()),
                    (2, resolved[2].clone()),
                    (3, resolved[0].clone())
                ]
            );
            MemberUsbTopology {
                member_hub_groups: BTreeMap::from([(0, 1), (2, 1), (3, 2)]),
                ..MemberUsbTopology::default()
            }
        });
        let id = engine.create_file("placement.bin", 0).unwrap().id;
        engine.write_at(id, 0, &vec![0x57; 2 * STRIPE]).unwrap();
        assert!(shard_path(&roots[0], id).is_file());
        assert_ne!(
            shard_path(&roots[1], id).is_file(),
            shard_path(&roots[2], id).is_file()
        );
        engine.shutdown().unwrap();

        // The skipped directory even has a copy of a surviving member's manifest.
        std::fs::create_dir_all(&removed).unwrap();
        std::fs::copy(roots[0].join("pool.json"), removed.join("pool.json")).unwrap();
        let candidates = [roots[0].clone(), removed, roots[1].clone()];
        let engine = PoolEngine::open_degraded(
            &candidates,
            PoolOpenOptions {
                meta_dir_override: Some(meta),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        assert_eq!(engine.missing_members(), [2]);
        apply_windows_member_usb_topology(&engine, &BTreeMap::new(), |members| {
            assert_eq!(
                members,
                [(0, resolved[1].clone()), (3, resolved[0].clone())]
            );
            MemberUsbTopology {
                member_hub_groups: BTreeMap::from([(0, 1), (3, 2)]),
                ..MemberUsbTopology::default()
            }
        });
        engine.shutdown_with_mode(false).unwrap();
    }
}
