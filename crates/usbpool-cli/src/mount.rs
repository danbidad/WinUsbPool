use std::io;
use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_core::{PoolEngine, PoolError, PoolOpenOptions};
use usbpool_fs::{MountOptions, MountedPool};

use crate::{human_size, print_stats, Result};

enum Event {
    Interrupt,
    Drained(usbpool_core::Result<()>),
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
    interval_secs: u64,
    fast_unmount: bool,
    drain_hot_on_unmount: bool,
) -> Result<()> {
    let (events, wait) = mpsc::channel();
    let stop = events.clone();
    ctrlc::set_handler(move || {
        let _ = stop.send(Event::Interrupt);
    })?;

    let drive = mount_options.mount_point.clone();
    let pool = Arc::new(PoolEngine::open_with_options(disks, open_options)?);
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

    if fast_unmount {
        mounted
            .unmount_with_mode(false)
            .map_err(|error| io::Error::other(format!("unmount {drive}: {error:?}")))?;
    } else {
        let pool = mounted.detach_host();
        drain_and_shutdown(&pool, events, &wait, drain_hot_on_unmount)?;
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
                    let shutdown = pool.shutdown_with_mode(result.is_ok());
                    result?;
                    return Ok(shutdown?);
                }
                Ok(Event::Interrupt) => {
                    println!("Fast unmount requested. Persisting pending writes before shutdown.");
                    // Fast shutdown wakes the drain before waiting for its mutation lock.
                    let shutdown = pool.shutdown_with_mode(false);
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
