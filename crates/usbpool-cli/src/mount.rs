use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use usbpool_app::drain::{self, DrainEvent, DrainOptions};
use usbpool_core::{PoolEngine, PoolOpenOptions};
use usbpool_fs::{MountOptions, MountedPool};

use crate::commands::open_engine;
use crate::format::{engine_error, human_size, print_shutdown, print_stats};
use crate::Result;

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
    backup_on_unmount: bool,
) -> Result<()> {
    let (stop, wait) = mpsc::channel();
    let fast_shutdown = Arc::new(AtomicBool::new(false));
    let request_fast_shutdown = Arc::clone(&fast_shutdown);
    let mut interrupted = false;
    ctrlc::set_handler(move || {
        if interrupted {
            request_fast_shutdown.store(true, Ordering::Relaxed);
        } else {
            interrupted = true;
            let _ = stop.send(());
        }
    })?;

    let drive = mount_options.mount_point.clone();
    let pool = Arc::new(open_engine(disks, open_options, false, read_only)?);
    let mounted = MountedPool::mount(Arc::clone(&pool), mount_options)
        .map_err(|error| io::Error::other(format!("mount {drive}: {error:?}")))?;
    let started = Instant::now();
    let initial = pool.stats_nonblocking();
    println!(
        "Mounted {} at {drive}\\. Press Ctrl+C to unmount.",
        pool.metadata().pool_name
    );

    if interval_secs == 0 {
        let _ = wait.recv();
    } else {
        let interval = Duration::from_secs(interval_secs);
        let mut previous = initial.clone();
        let mut last = started;
        while let Err(mpsc::RecvTimeoutError::Timeout) = wait.recv_timeout(interval) {
            let now = Instant::now();
            let current = pool.stats_nonblocking();
            print_stats(&pool, &current, Some((&previous, now.duration_since(last))));
            previous = current;
            last = now;
        }
    }

    let pool = mounted.detach_host();
    let report = drain_and_shutdown(&pool, &fast_shutdown, !fast_unmount, backup_on_unmount)?;
    print_shutdown(&report);
    println!("Total I/O");
    print_stats(
        &pool,
        &pool.stats_nonblocking(),
        Some((&initial, started.elapsed())),
    );
    println!("Unmounted {drive}");
    Ok(())
}

fn drain_and_shutdown(
    pool: &PoolEngine,
    fast_shutdown: &AtomicBool,
    drain: bool,
    backup_on_unmount: bool,
) -> Result<usbpool_core::ShutdownReport> {
    if drain && !pool.is_read_only_nonblocking() {
        println!(
            "Draining staged writes to USB ({} pending). Press Ctrl+C again for fast unmount.",
            human_size(pool.stats_nonblocking().staged_bytes)
        );
    }
    let mut last_progress = Instant::now();
    drain::drain_and_shutdown(
        pool,
        DrainOptions {
            drain,
            backup_snapshot: backup_on_unmount,
            poll_interval: Duration::from_millis(50),
        },
        || fast_shutdown.load(Ordering::Relaxed),
        |event| match event {
            DrainEvent::FastFallback(_) if drain && fast_shutdown.load(Ordering::Relaxed) => {
                println!("Fast unmount requested. Persisting pending writes before shutdown.");
            }
            DrainEvent::Draining(current) if last_progress.elapsed() >= Duration::from_secs(1) => {
                last_progress = Instant::now();
                println!("Pending USB drain: {}", human_size(current.staged_bytes));
            }
            _ => {}
        },
    )
    .map_err(|error| engine_error(pool, &error).into())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use usbpool_app::{open::apply_hub_topology_with_inspector, settings::HubSettings};
    use usbpool_core::{CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions};
    use usbpool_win::volumes::MemberUsbTopology;

    #[test]
    fn plan2_stage4_hub_wiring_applies_groups_to_opened_members() {
        const STRIPE: usize = usbpool_core::DEFAULT_STRIPE_SIZE;
        let temp = tempfile::tempdir().unwrap();
        let meta = temp.path().join("meta");
        let mut roots: Vec<_> = (0..3)
            .map(|id| temp.path().join(format!("member-{id}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                raid_mode: usbpool_core::RaidMode::Raid5,
                allow_shared_device_for_test: true,
                stripe_size: STRIPE,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        roots.rotate_right(1);
        let resolved: Vec<_> = roots
            .iter()
            .map(|root| root.canonicalize().unwrap())
            .collect();
        let engine = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                device_identity_overrides: roots
                    .iter()
                    .enumerate()
                    .map(|(id, root)| {
                        (
                            root.clone(),
                            usbpool_core::MemberDeviceIdentity {
                                volume_id: Some(format!("test-volume-{id}")),
                                physical_disk_id: Some(id as u32),
                                transport: usbpool_core::device_id::StorageTransport::NonUsb,
                            },
                        )
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .unwrap();
        apply_hub_topology_with_inspector(&engine, &HubSettings::default(), |members| {
            assert_eq!(
                members,
                [
                    (0, resolved[1].clone()),
                    (1, resolved[2].clone()),
                    (2, resolved[0].clone())
                ]
            );
            MemberUsbTopology {
                member_hub_groups: BTreeMap::from([(0, 1), (1, 1), (2, 2)]),
                ..MemberUsbTopology::default()
            }
        })
        .unwrap();
        let id = engine.create_file("placement.bin", 0).unwrap().id;
        engine.write_at(id, 0, &vec![0x57; 2 * STRIPE]).unwrap();
        engine.drain_cache().unwrap();
        let has_data = |root: &Path| {
            std::fs::read_dir(root.join("data")).is_ok_and(|entries| {
                entries.filter_map(std::result::Result::ok).any(|entry| {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    name.starts_with("s-") && name.ends_with(".bin")
                })
            })
        };
        assert!(roots.iter().any(|root| has_data(root)));
        let mut readback = vec![0; 2 * STRIPE];
        assert_eq!(
            engine.read_at(id, 0, &mut readback).unwrap(),
            readback.len()
        );
        assert_eq!(readback, vec![0x57; 2 * STRIPE]);
        engine.shutdown().unwrap();

        let candidates = [roots[0].clone(), roots[1].clone()];
        let engine = PoolEngine::open_degraded(
            &candidates,
            PoolOpenOptions {
                meta_dir_override: Some(meta),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        assert_eq!(engine.missing_members(), [1]);
        assert!(!engine.is_read_only());
        apply_hub_topology_with_inspector(&engine, &HubSettings::default(), |members| {
            assert_eq!(
                members,
                [(0, resolved[1].clone()), (2, resolved[0].clone())]
            );
            MemberUsbTopology {
                member_hub_groups: BTreeMap::from([(0, 1), (2, 2)]),
                ..MemberUsbTopology::default()
            }
        })
        .unwrap();
        engine.shutdown_with_mode(false).unwrap();
    }
}
