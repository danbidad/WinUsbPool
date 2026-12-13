use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_core::{PoolEngine, PoolError, PoolManifest, PoolOpenOptions, ShutdownOptions};
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::volumes::{
    inspect_member_usb_topology_with_volumes, list_volumes, usb3_member_roots_with_volumes,
};

use crate::{human_size, print_stats, Result};

enum Event {
    Interrupt,
    Drained(usbpool_core::Result<()>),
}

pub(crate) fn apply_windows_member_hub_groups(
    engine: &PoolEngine,
    roots: &[PathBuf],
    inspect: impl FnOnce(&[(u32, PathBuf)]) -> BTreeMap<u32, u32>,
) {
    let online_ids: BTreeSet<_> = engine.member_ids().collect();
    // Member manifests are held open by the engine. Degraded open can skip input paths.
    let members: Vec<_> = roots
        .iter()
        .filter_map(|root| {
            if !root.join("data").symlink_metadata().ok()?.is_dir() {
                return None;
            }
            let file = File::open(root.join("pool.json")).ok()?;
            let manifest: PoolManifest = serde_json::from_reader(io::BufReader::new(file)).ok()?;
            (manifest.pool_id == engine.manifest().pool_id
                && manifest.format_version == engine.manifest().format_version
                && online_ids.contains(&manifest.member_id))
            .then(|| (manifest.member_id, root.clone()))
        })
        .collect();
    engine.set_member_hub_groups(inspect(&members));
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
    apply_windows_member_hub_groups(&engine, disks, |members| {
        inspect_member_usb_topology_with_volumes(members, &volumes).member_hub_groups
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
        let engine = PoolEngine::open(&roots).unwrap();
        apply_windows_member_hub_groups(&engine, &roots, |members| {
            assert_eq!(
                members,
                [
                    (3, roots[0].clone()),
                    (0, roots[1].clone()),
                    (2, roots[2].clone())
                ]
            );
            BTreeMap::from([(0, 1), (2, 1), (3, 2)])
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
        apply_windows_member_hub_groups(&engine, &candidates, |members| {
            assert_eq!(members, [(3, roots[0].clone()), (0, roots[1].clone())]);
            BTreeMap::from([(0, 1), (3, 2)])
        });
        engine.shutdown_with_mode(false).unwrap();
    }
}
