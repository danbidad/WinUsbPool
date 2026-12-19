use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use usbpool_app::drain::{self, DrainEvent, DrainOptions};
use usbpool_core::{PoolEngine, PoolOpenOptions};
use usbpool_fs::{MountOptions, MountedPool};

use crate::{human_size, print_stats, Result};

pub(crate) use usbpool_app::open::open_pool;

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
        pool.shutdown_with_mode(false)?;
    } else {
        drain_and_shutdown(&pool, &fast_shutdown, drain_hot_on_unmount)?;
    }
    println!("Total I/O");
    print_stats(&pool, &pool.stats(), Some((&initial, started.elapsed())));
    println!("Unmounted {drive}");
    Ok(())
}

fn drain_and_shutdown(
    pool: &PoolEngine,
    fast_shutdown: &AtomicBool,
    drain_hot: bool,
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
    let mut last_progress = Instant::now();
    drain::drain_and_shutdown(
        pool,
        DrainOptions {
            drain: true,
            drain_hot,
            poll_interval: Duration::from_millis(50),
        },
        || fast_shutdown.load(Ordering::Relaxed),
        |event| match event {
            DrainEvent::FastFallback(_) => {
                println!("Fast unmount requested. Persisting pending writes before shutdown.");
            }
            DrainEvent::Draining(current) if last_progress.elapsed() >= Duration::from_secs(1) => {
                last_progress = Instant::now();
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
            _ => {}
        },
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use usbpool_app::{open::apply_hub_topology_with_inspector, settings::HubSettings};
    use usbpool_core::{
        CacheMode, CompressionCodec, MemberTarget, PoolEngine, PoolInitOptions, PoolOpenOptions,
    };
    use usbpool_win::volumes::MemberUsbTopology;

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
        roots.remove(1);
        roots.rotate_right(1);
        let resolved: Vec<_> = roots
            .iter()
            .map(|root| root.canonicalize().unwrap())
            .collect();
        let engine = PoolEngine::open(&roots).unwrap();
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
        });
        let id = engine.create_file("placement.bin", 0).unwrap().id;
        engine.write_at(id, 0, &vec![0x57; 2 * STRIPE]).unwrap();
        let has_data = |root: &Path| {
            std::fs::read_dir(root.join("data/packs")).is_ok_and(|mut packs| {
                packs.any(|entry| entry.unwrap().metadata().unwrap().len() > 0)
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
        apply_hub_topology_with_inspector(&engine, &HubSettings::default(), |members| {
            assert_eq!(
                members,
                [(0, resolved[1].clone()), (2, resolved[0].clone())]
            );
            MemberUsbTopology {
                member_hub_groups: BTreeMap::from([(0, 1), (2, 2)]),
                ..MemberUsbTopology::default()
            }
        });
        engine.shutdown_with_mode(false).unwrap();
    }
}
