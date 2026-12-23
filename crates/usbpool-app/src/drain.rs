use std::{
    sync::{
        mpsc::{self, RecvTimeoutError},
        Arc,
    },
    thread,
    time::Duration,
};

use usbpool_core::{
    PoolEngine, PoolError, PoolStatsSnapshot as PoolStats, Result, ShutdownOptions, ShutdownReport,
};

#[derive(Clone, Copy, Debug)]
pub struct DrainOptions {
    pub drain: bool,
    pub backup_snapshot: bool,
    pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub enum DrainEvent {
    Draining(PoolStats),
    FastFallback(PoolStats),
    Finishing(PoolStats),
}

pub fn drain_and_shutdown(
    pool: &PoolEngine,
    options: DrainOptions,
    should_fast_shutdown: impl FnMut() -> bool,
    on_event: impl FnMut(DrainEvent),
) -> Result<ShutdownReport> {
    drain_with(pool, options, should_fast_shutdown, on_event, || {
        pool.drain_cache()
    })
}

/// Drain an owned engine, allowing a stalled drain worker to outlive cancellation.
/// The timeout bounds the wait for the drain worker after fast shutdown returns.
pub fn drain_and_shutdown_arc(
    pool: Arc<PoolEngine>,
    backup_snapshot: bool,
    cancel_timeout: Duration,
    on_progress: impl FnMut(DrainEvent),
    should_cancel: impl FnMut() -> bool,
) -> Result<ShutdownReport> {
    drain_with_arc(
        pool,
        backup_snapshot,
        cancel_timeout,
        on_progress,
        should_cancel,
        PoolEngine::drain_cache,
    )
}

fn fast_shutdown(pool: &PoolEngine) -> Result<ShutdownReport> {
    pool.shutdown_with_options(ShutdownOptions {
        drain: false,
        backup_snapshot: false,
    })
}

fn drain_with_arc(
    pool: Arc<PoolEngine>,
    backup_snapshot: bool,
    cancel_timeout: Duration,
    mut on_progress: impl FnMut(DrainEvent),
    mut should_cancel: impl FnMut() -> bool,
    drain: impl FnOnce(&PoolEngine) -> Result<()> + Send + 'static,
) -> Result<ShutdownReport> {
    if pool.is_read_only_nonblocking() || should_cancel() {
        on_progress(DrainEvent::FastFallback(pool.stats_nonblocking()));
        return fast_shutdown(&pool);
    }

    let (done, receiver) = mpsc::channel();
    let worker_pool = Arc::clone(&pool);
    let worker = thread::spawn(move || {
        let result = drain(&worker_pool);
        let _ = done.send(result);
    });

    const POLL_INTERVAL: Duration = Duration::from_millis(100);
    let drained = loop {
        let received = receiver.recv_timeout(POLL_INTERVAL);
        if should_cancel() {
            on_progress(DrainEvent::FastFallback(pool.stats_nonblocking()));
            let close = fast_shutdown(&pool);
            let detached = matches!(received, Err(RecvTimeoutError::Timeout))
                && matches!(
                    receiver.recv_timeout(cancel_timeout),
                    Err(RecvTimeoutError::Timeout)
                );
            // The worker owns its engine reference and can finish independently after timeout.
            drop(worker);
            let mut report = close?;
            if detached {
                report.detached_workers += 1;
            }
            return Ok(report);
        }
        match received {
            Ok(result) => break result,
            Err(RecvTimeoutError::Disconnected) => {
                break Err(PoolError::InvalidPoolState("drain worker panicked".into()));
            }
            Err(RecvTimeoutError::Timeout) => {
                on_progress(DrainEvent::Draining(pool.stats_nonblocking()));
            }
        }
    };
    on_progress(DrainEvent::Finishing(pool.stats_nonblocking()));
    let close = pool.shutdown_with_options(ShutdownOptions {
        drain: drained.is_ok(),
        backup_snapshot,
    });
    drained?;
    close
}

fn drain_with(
    pool: &PoolEngine,
    options: DrainOptions,
    mut should_fast_shutdown: impl FnMut() -> bool,
    mut on_event: impl FnMut(DrainEvent),
    drain: impl FnOnce() -> Result<()> + Send,
) -> Result<ShutdownReport> {
    if !options.drain || pool.is_read_only_nonblocking() || should_fast_shutdown() {
        on_event(DrainEvent::FastFallback(pool.stats_nonblocking()));
        return fast_shutdown(pool);
    }

    thread::scope(|scope| {
        let (done, receiver) = mpsc::channel();
        let worker = scope.spawn(move || {
            let result = drain();
            let _ = done.send(());
            result
        });

        loop {
            let waiting = matches!(
                receiver.recv_timeout(options.poll_interval),
                Err(RecvTimeoutError::Timeout)
            );
            let fast = should_fast_shutdown();
            if waiting && !fast {
                on_event(DrainEvent::Draining(pool.stats_nonblocking()));
                continue;
            }

            let close = fast.then(|| {
                on_event(DrainEvent::FastFallback(pool.stats_nonblocking()));
                // Shut down before joining the active drain worker.
                fast_shutdown(pool)
            });
            let drained = worker.join().unwrap_or_else(|_| {
                Err(PoolError::InvalidPoolState("drain worker panicked".into()))
            });
            if let Some(close) = close {
                if waiting && !matches!(&drained, Err(PoolError::NotWritable)) {
                    drained?;
                }
                return close;
            }

            on_event(DrainEvent::Finishing(pool.stats_nonblocking()));
            let close = pool.shutdown_with_options(ShutdownOptions {
                drain: drained.is_ok(),
                backup_snapshot: options.backup_snapshot,
            });
            drained?;
            return close;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{path::PathBuf, time::Instant};
    use usbpool_core::{CacheMode, FsBackend, PoolInitOptions, PoolOpenOptions};

    fn pool_fixture() -> (tempfile::TempDir, [PathBuf; 2]) {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member-0"), temp.path().join("member-1")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                stripe_size: 262_144,
                cache_mode: CacheMode::WriteBack,
                reserve_percent: 0,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        (temp, roots)
    }

    const OPTIONS: DrainOptions = DrainOptions {
        drain: true,
        backup_snapshot: true,
        poll_interval: Duration::from_millis(5),
    };

    #[test]
    fn drains_and_finishes() {
        for backup_snapshot in [false, true] {
            let (_temp, roots) = pool_fixture();
            let pool = PoolEngine::open(&roots).unwrap();
            let file = pool.create_file("data.bin", 0).unwrap();
            pool.write_at(file.id, 0, &[0x55; 8192]).unwrap();
            let mut events = Vec::new();
            let report = drain_and_shutdown(
                &pool,
                DrainOptions {
                    backup_snapshot,
                    ..OPTIONS
                },
                || false,
                |event| events.push(event),
            )
            .unwrap();
            assert_eq!(report.pending_stage_bytes, 0);
            assert_eq!(report.snapshot_backed_up, backup_snapshot);
            assert!(report.local_synced);
            assert!(pool.is_read_only());
            assert!(matches!(events.last(), Some(DrainEvent::Finishing(_))));
            assert!(events
                .iter()
                .all(|event| !matches!(event, DrainEvent::FastFallback(_))));
        }
    }

    #[test]
    fn skips_drain_when_disabled() {
        let (_temp, roots) = pool_fixture();
        let pool = PoolEngine::open(&roots).unwrap();
        let mut events = Vec::new();
        drain_and_shutdown(
            &pool,
            DrainOptions {
                drain: false,
                ..OPTIONS
            },
            || panic!("fast predicate called for disabled drain"),
            |event| events.push(event),
        )
        .unwrap();
        assert!(matches!(events.as_slice(), [DrainEvent::FastFallback(_)]));
        assert!(pool.is_read_only());
    }

    #[test]
    fn skips_read_only_pool() {
        let (_temp, roots) = pool_fixture();
        let pool =
            PoolEngine::open_with_options(&roots, PoolOpenOptions::default().with_read_only(true))
                .unwrap();
        let mut events = Vec::new();
        drain_and_shutdown(
            &pool,
            OPTIONS,
            || panic!("fast predicate called for read-only pool"),
            |event| events.push(event),
        )
        .unwrap();
        assert!(matches!(events.as_slice(), [DrainEvent::FastFallback(_)]));
    }

    #[test]
    fn cancel_detaches_a_drain_worker_that_outlives_the_timeout() {
        let (_temp, roots) = pool_fixture();
        let pool = Arc::new(PoolEngine::open(&roots).unwrap());
        let (release, blocked) = mpsc::channel();
        let (exited, exit) = mpsc::channel();
        let mut checks = 0;
        let mut fallback = None;
        let cancel_timeout = Duration::from_millis(25);
        let result = drain_with_arc(
            Arc::clone(&pool),
            true,
            cancel_timeout,
            |event| {
                if matches!(event, DrainEvent::FastFallback(_)) {
                    fallback = Some(Instant::now());
                }
            },
            || {
                checks += 1;
                checks > 1
            },
            move |pool| {
                let result = blocked.recv_timeout(Duration::from_secs(5));
                let _ = exited.send((result, pool.is_read_only()));
                Ok(())
            },
        );
        let elapsed = fallback.unwrap().elapsed();
        release.send(()).unwrap();
        assert_eq!(
            exit.recv_timeout(Duration::from_secs(1)).unwrap(),
            (Ok(()), true)
        );
        let report = result.unwrap();
        assert!(elapsed >= cancel_timeout && elapsed < Duration::from_secs(1));
        assert!(report.detached_workers >= 1);
        assert!(report.local_synced);
        assert!(!report.snapshot_backed_up);
    }

    #[test]
    fn fast_fallback_reports_stats_without_draining_a_sealed_writeback_tail() {
        let (_temp, roots) = pool_fixture();
        let pool = PoolEngine::open(&roots).unwrap();
        let file = pool.create_file("tail.bin", 0).unwrap();
        pool.write_at(file.id, 0, &[0x42; 8192]).unwrap();
        FsBackend::flush_file(&pool, file.id).unwrap();
        pool.refresh_stats_summary_nonblocking();
        assert!(pool.stats_nonblocking().staged_bytes > 0);
        let initial_writes = pool.io_counters().usb_written_bytes;
        let mut saw_fallback = false;
        drain_and_shutdown(
            &pool,
            OPTIONS,
            || true,
            |event| {
                assert!(matches!(event, DrainEvent::FastFallback(_)));
                assert_eq!(pool.io_counters().usb_written_bytes, initial_writes);
                saw_fallback = true;
            },
        )
        .unwrap();
        assert!(saw_fallback);
    }

    #[test]
    fn closes_pool_before_joining_an_active_drain() {
        let (_temp, roots) = pool_fixture();
        let pool = PoolEngine::open(&roots).unwrap();
        let mut checks = 0;
        let mut events = Vec::new();
        let report = drain_with(
            &pool,
            OPTIONS,
            || {
                checks += 1;
                checks > 2
            },
            |event| events.push(event),
            || {
                let deadline = Instant::now() + Duration::from_secs(3);
                while !pool.is_read_only() {
                    assert!(Instant::now() < deadline, "pool must close before joining");
                    thread::sleep(Duration::from_millis(1));
                }
                pool.drain_cache()
            },
        )
        .unwrap();
        assert!(report.local_synced);
        assert!(matches!(
            events.as_slice(),
            [DrainEvent::Draining(_), DrainEvent::FastFallback(_)]
        ));
    }
}
