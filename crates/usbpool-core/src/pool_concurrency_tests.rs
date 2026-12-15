use super::*;
use std::io::{Seek, SeekFrom, Write};
use std::sync::mpsc;

const STRIPE: usize = 4096;
const TIMEOUT: Duration = Duration::from_secs(10);

fn open(mode: RaidMode) -> (tempfile::TempDir, PoolEngine) {
    let dir = tempfile::tempdir().unwrap();
    let members = if mode == RaidMode::Raid5 { 3 } else { 2 };
    let roots: Vec<_> = (0..members)
        .map(|id| dir.path().join(format!("member{id}")))
        .collect();
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: mode,
            allow_shared_device_for_test: true,
            stripe_size: STRIPE,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            max_cache_bytes: 16 * STRIPE as u64,
            meta_dir: Some(dir.path().join("ssd")),
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&roots).unwrap();
    (dir, pool)
}

fn pause() -> (
    impl Fn() + Send + Sync,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
) {
    let (entered, wait) = mpsc::channel();
    let (resume, released) = mpsc::channel();
    let released = Mutex::new(Some(released));
    let pause = move || {
        if let Some(released) = released.lock().unwrap().take() {
            entered.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        }
    };
    (pause, wait, resume)
}

fn read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut data = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut data).unwrap(), expected.len());
    assert_eq!(data, expected);
}

#[test]
fn p01_delete_and_shrink_cancel_compaction_before_touching_the_shard() {
    // P-01. Same-file cleanup must signal the copy and wait until it releases
    // the shard. It can then safely delete or truncate without faulting the pool.
    for delete in [false, true] {
        let (_dir, pool) = open(RaidMode::Raid0);
        let file = pool.create_file("target", 0).unwrap();
        let data = vec![0x42; STRIPE * 2];
        pool.write_at(file.id, 0, &data).unwrap();
        let disk = pool
            .shared
            .lock_open()
            .unwrap()
            .extent(file.id, 1)
            .unwrap()
            .disk_idx;
        let (pause, entered, resume) = pause();
        *pool.shared.maintenance_test_hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event == MaintenanceTestEvent::ShardCopy {
                pause();
            }
        }));
        thread::scope(|scope| {
            let copy = scope.spawn(|| {
                let state = pool.shared.lock_open().unwrap();
                drop(
                    pool.shared
                        .compact_shard(state, file.id, disk, Vec::new())
                        .unwrap(),
                );
            });
            entered.recv_timeout(TIMEOUT).unwrap();
            let token = Arc::clone(
                &pool
                    .shared
                    .lock_open()
                    .unwrap()
                    .compacting
                    .as_ref()
                    .unwrap()
                    .1,
            );
            let cleanup = scope.spawn(|| {
                if delete {
                    pool.delete_path("target").unwrap();
                    // Physical cleanup is asynchronous. Check its completion
                    // barrier while compaction still owns the shard.
                    pool.drain_cache().unwrap();
                } else {
                    pool.set_file_size(file.id, STRIPE as u64).unwrap();
                }
            });
            let start = Instant::now();
            while !token.load(Ordering::Acquire) && start.elapsed() < TIMEOUT / 2 {
                thread::yield_now();
            }
            let waited = token.load(Ordering::Acquire) && !cleanup.is_finished();
            let still_exists = shard_path(pool.shared.root(disk), file.id).is_file();
            resume.send(()).unwrap();
            copy.join().unwrap();
            cleanup.join().unwrap();
            assert!(
                waited && still_exists,
                "cleanup must wait for compaction (delete={delete})"
            );
        });
        assert!(pool.shared.lock_open().unwrap().compacting.is_none());
        assert!(!pool.shared.faulted.load(Ordering::Acquire));
        if delete {
            assert!(matches!(pool.stat_path("target"), Err(PoolError::NotFound)));
        } else {
            assert_eq!(pool.stat_path("target").unwrap().size, STRIPE as u64);
            read(&pool, file.id, &data[..STRIPE]);
        }
        let path = shard_path(pool.shared.root(disk), file.id);
        if delete {
            assert!(!path.exists(), "drain must finish the deferred removal");
        }
        assert!(!path.with_extension("shd.compact").exists());
        pool.shutdown().unwrap();
    }
}

#[test]
fn p02_raid5_member_read_and_partial_write_release_state_and_recover_by_parity() {
    // P-02. Pause a real member read during a cache miss and during the read
    // preceding a partial write. Metadata and an unrelated cached stripe remain
    // accessible, and the partial write preserves data recovered by XOR.
    let (_dir, pool) = open(RaidMode::Raid5);
    let target = pool.create_file("target", 0).unwrap().id;
    let cached = pool.create_file("cached", 0).unwrap().id;
    let mut data = vec![0x22; STRIPE * 2];
    let other = vec![0xa5; STRIPE];
    pool.write_at(target, 0, &data).unwrap();
    pool.write_at(cached, 0, &other).unwrap();
    read(&pool, cached, &other);

    for partial_write in [false, true] {
        let extent = {
            let mut state = pool.shared.lock_open().unwrap();
            state.raid5_cache.pop(&(target, 0));
            state.remove_ram_clean((target, 0));
            state.extent(target, 0).unwrap()
        };
        if partial_write {
            let path = shard_path(pool.shared.root(extent.disk_idx), target);
            let mut shard = fs::OpenOptions::new().write(true).open(path).unwrap();
            shard.seek(SeekFrom::Start(extent.disk_offset)).unwrap();
            shard.write_all(&[0xee]).unwrap();
            shard.sync_all().unwrap();
        }
        let (pause, entered, resume) = pause();
        *pool.shared.backend.read_test_hook.lock().unwrap() = Some(Arc::new(move |disk, file| {
            if file == target && disk == extent.disk_idx {
                pause();
            }
        }));
        thread::scope(|scope| {
            let operation = scope.spawn(|| {
                if partial_write {
                    pool.write_at(target, 17, b"patch").unwrap();
                } else {
                    read(&pool, target, &data[..STRIPE]);
                }
            });
            entered.recv_timeout(TIMEOUT).unwrap();
            let (done, checked) = mpsc::channel();
            let shared_pool = &pool;
            let expected = &other;
            let unrelated = scope.spawn(move || {
                assert_eq!(shared_pool.stat_path("cached").unwrap().size, STRIPE as u64);
                read(shared_pool, cached, expected);
                done.send(()).unwrap();
            });
            let responsive = checked.recv_timeout(TIMEOUT / 2);
            resume.send(()).unwrap();
            unrelated.join().unwrap();
            operation.join().unwrap();
            responsive.unwrap();
        });
        *pool.shared.backend.read_test_hook.lock().unwrap() = None;
    }
    data[17..22].copy_from_slice(b"patch");
    read(&pool, target, &data);
    pool.shutdown().unwrap();
}

#[test]
fn p03_parity_copy_releases_state_and_holds_appends_until_install() {
    // P-03. Reclamation must map capacity probe disconnects and let metadata
    // reads run while it copies live parity. A new append must wait for install.
    let (_dir, pool) = open(RaidMode::Raid5);
    let target = pool.create_file("target", 0).unwrap().id;
    let later = pool.create_file("later", 0).unwrap().id;
    let data = vec![0x31; STRIPE * 2];
    pool.write_at(target, 0, &data).unwrap();
    let group = parity::all_groups(&pool.shared.lock_open().unwrap().meta().conn)
        .unwrap()
        .pop()
        .unwrap();
    let path = pool
        .shared
        .root(group.disk as usize)
        .join("data/parity.par");
    let durable_len = fs::metadata(&path).unwrap().len();
    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b"stale parity bytes").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let mut state = pool.shared.lock_open().unwrap();
    while state.parity_compacting {
        state = pool.shared.changed.wait(state).unwrap();
    }
    let result = pool
        .shared
        .reclaim_parity_space_with(state, true, |_| {
            Err(std::io::ErrorKind::NotConnected.into())
        })
        .map(|_| ());
    assert!(
        matches!(result, Err(PoolError::MemberDisconnected { member_index, .. })
        if member_index == group.disk as usize)
    );
    let (pause, entered, resume) = pause();
    *pool.shared.maintenance_test_hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event == MaintenanceTestEvent::ParityCopy {
            pause();
        }
    }));
    thread::scope(|scope| {
        let copy = scope.spawn(|| {
            let state = pool.shared.lock_open().unwrap();
            drop(pool.shared.reclaim_parity_space(state, true).unwrap());
        });
        entered.recv_timeout(TIMEOUT).unwrap();
        let append = scope.spawn(|| pool.write_at(later, 0, &data[..STRIPE]).unwrap());
        let (done, checked) = mpsc::channel();
        let shared_pool = &pool;
        let expected_len = data.len() as u64;
        let unrelated = scope.spawn(move || {
            assert_eq!(shared_pool.stat_path("target").unwrap().size, expected_len);
            done.send(()).unwrap();
        });
        let responsive = checked.recv_timeout(TIMEOUT / 2);
        let still_copying = fs::metadata(&path).unwrap().len() > durable_len;
        let append_waits = !append.is_finished();
        resume.send(()).unwrap();
        unrelated.join().unwrap();
        copy.join().unwrap();
        assert_eq!(append.join().unwrap(), STRIPE);
        responsive.unwrap();
        assert!(still_copying && append_waits);
    });
    assert!(!path.with_extension("par.compact").exists());
    read(&pool, target, &data);
    read(&pool, later, &data[..STRIPE]);
    let report = pool.scrub_with_repair(false).unwrap();
    assert_eq!(report.parity_corrupt, 0);
    assert!(report.parity_checked >= 2);
    pool.shutdown().unwrap();
}

#[test]
fn p04_large_write_through_usb_write_releases_state_for_unrelated_io() {
    // A WriteThrough USB submit may block on the backend, so it must not keep
    // the pool state locked: an unrelated caller must be able to create, write,
    // and read a small file before the large write is released. This protects
    // the responsiveness contract for concurrent filesystem requests.
    let (_dir, pool) = open(RaidMode::Raid0);
    let target = pool.create_file("large-write", 0).unwrap().id;
    let data: Vec<_> = (0..64 * STRIPE).map(|index| (index % 239) as u8).collect();
    let small_data = vec![0xa7; 73];
    let (pause, entered, resume) = pause();
    *pool.shared.backend.write_test_hook.lock().unwrap() = Some(Arc::new(move |_disk, file| {
        if file == target {
            pause();
        }
    }));

    thread::scope(|scope| {
        let large_pool = &pool;
        let large_data = &data;
        let large = scope.spawn(move || {
            assert_eq!(
                large_pool.write_at(target, 0, large_data).unwrap(),
                large_data.len()
            );
        });
        entered.recv_timeout(TIMEOUT).unwrap();

        let (done, checked) = mpsc::channel();
        let small_pool = &pool;
        let small_data = &small_data;
        let unrelated = scope.spawn(move || {
            let file = small_pool.create_file("unrelated-small", 0).unwrap();
            assert_eq!(
                small_pool.write_at(file.id, 0, small_data).unwrap(),
                small_data.len()
            );
            let mut actual = vec![0; small_data.len()];
            assert_eq!(
                small_pool.read_at(file.id, 0, &mut actual).unwrap(),
                small_data.len()
            );
            assert_eq!(actual.as_slice(), small_data.as_slice());
            done.send(()).unwrap();
        });
        let responsive = checked.recv_timeout(TIMEOUT / 2);
        resume.send(()).unwrap();
        unrelated.join().unwrap();
        large.join().unwrap();
        responsive.unwrap();
    });

    *pool.shared.backend.write_test_hook.lock().unwrap() = None;
    read(&pool, target, &data);
    pool.shutdown().unwrap();
}

#[test]
fn plan3_read_ahead_does_not_survive_overwrite() {
    let (_dir, pool) = open(RaidMode::Raid0);
    let id = pool.create_file("ahead", 0).unwrap().id;
    pool.write_at(id, 0, &[0; 3 * STRIPE]).unwrap();

    let (pause, entered, resume) = pause();
    *pool.shared.maintenance_test_hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event == MaintenanceTestEvent::BeforeWriteCompression(id) {
            pause();
        }
    }));
    thread::scope(|scope| {
        let writer = scope.spawn(|| pool.write_at(id, (2 * STRIPE) as u64, &[77; STRIPE]));
        entered.recv_timeout(TIMEOUT).unwrap();
        let mut bytes = [1; STRIPE];
        assert_eq!(pool.read_at(id, 0, &mut bytes).unwrap(), STRIPE);
        assert_eq!(pool.read_at(id, STRIPE as u64, &mut bytes).unwrap(), STRIPE);
        let ahead_while_writing = pool.shared.lock_open().unwrap().reads.peek(&id)
            .is_some_and(|read| read.ahead.is_some());
        resume.send(()).unwrap();
        writer.join().unwrap().unwrap();
        assert!(!ahead_while_writing);
        assert_eq!(pool.read_at(id, (2 * STRIPE) as u64, &mut bytes).unwrap(), STRIPE);
        assert_eq!(bytes, [77; STRIPE]);
    });
    pool.shutdown().unwrap();
}

#[test]
fn plan3_compaction_updates_live_generation_and_preserves_historical_operands() {
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let (_dir, pool) = open(mode);
        let id = pool.create_file("compact", 0).unwrap().id;
        pool.write_at(id, 0, &[11; 2 * STRIPE]).unwrap();
        for value in [22u8, 33, 44, 55] {
            pool.write_at(id, 0, &[value; STRIPE]).unwrap();
        }
        pool.flush_file(id).unwrap();
        let mut state = pool.shared.lock_open().unwrap();
        state.remove_ram_clean_range(id, 0);
        for &disk in pool.shared.backend.member_ids() {
            let before: Vec<_> = state.meta().extents(id)
                .filter(|(_, extent)| extent.disk_idx == disk).collect();
            let protected = pool.shared.protected_extents(state.meta(), id, disk).unwrap();
            if before.is_empty() && protected.is_empty() {
                continue;
            }
            let dirty_keys: BTreeSet<_> = before.iter()
                .filter_map(|(key, _)| state.dirty.contains_key(key).then_some(*key))
                .collect();
            let historical: Vec<_> = protected.iter().filter_map(|(key, extent)| {
                (!before.contains(&(*key, *extent))).then_some((*key, extent.write_gen))
            }).collect();
            state = pool.shared.compact_shard_force(state, id, disk, protected).unwrap();
            for (key, old) in before {
                let new = state.meta().extent(key).unwrap();
                if dirty_keys.contains(&key) {
                    assert_eq!(new.write_gen, old.write_gen);
                } else {
                    assert!(
                        new.write_gen > old.write_gen,
                        "mode={mode:?} disk={disk} key={key:?} old={old:?} new={new:?} dirty={dirty_keys:?}"
                    );
                }
            }
            let after = pool.shared.protected_extents(state.meta(), id, disk).unwrap();
            for (key, generation) in historical {
                assert!(after.iter().any(|(candidate, e)| *candidate == key && e.write_gen == generation));
            }
        }
        drop(state);
        read(&pool, id, &[[55; STRIPE], [11; STRIPE]].concat());
        assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
        pool.shutdown().unwrap();
    }
}

#[test]
fn write_through_concurrent_disjoint_stripes_hit_different_members_in_parallel() {
    let (_dir, pool) = open(RaidMode::Raid0);
    let id = pool.create_file("parallel-wt", 0).unwrap().id;
    let first = vec![0x31; STRIPE];
    let second = vec![0x62; STRIPE];
    let active_disks = Arc::new((Mutex::new(BTreeSet::new()), Condvar::new()));
    let hook_state = Arc::clone(&active_disks);
    *pool.shared.backend.write_test_hook.lock().unwrap() = Some(Arc::new(move |disk, file| {
        if file != id {
            return;
        }
        let (lock, ready) = &*hook_state;
        let mut disks = lock.lock().unwrap();
        disks.insert(disk);
        ready.notify_all();
        let deadline = Instant::now() + Duration::from_secs(5);
        while disks.len() < 2 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for both members to write in parallel; observed={disks:?}"
            );
            let (guard, _) = ready.wait_timeout(disks, remaining).unwrap();
            disks = guard;
        }
    }));

    thread::scope(|scope| {
        let a = scope.spawn(|| pool.write_at(id, 0, &first).unwrap());
        let b = scope.spawn(|| pool.write_at(id, STRIPE as u64, &second).unwrap());
        assert_eq!(a.join().unwrap(), STRIPE);
        assert_eq!(b.join().unwrap(), STRIPE);
    });

    *pool.shared.backend.write_test_hook.lock().unwrap() = None;
    assert_eq!(active_disks.0.lock().unwrap().len(), 2);
    read(&pool, id, &[first, second].concat());
    pool.flush_file(id).unwrap();
    assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
    pool.shutdown().unwrap();
}

#[test]
fn write_through_concurrent_out_of_order_growth_and_overlapping_read_wait() {
    let (_dir, pool) = open(RaidMode::Raid0);
    let id = pool.create_file("ooo-wt", 0).unwrap().id;
    let first = vec![0x41; STRIPE];
    let second = vec![0x52; STRIPE];
    let (pause, entered, resume) = pause();
    let paused_disk = Arc::new(Mutex::new(None));
    let hook_disk = Arc::clone(&paused_disk);
    *pool.shared.backend.write_test_hook.lock().unwrap() = Some(Arc::new(move |disk, file| {
        if file != id {
            return;
        }
        let mut slot = hook_disk.lock().unwrap();
        if slot.is_none() {
            *slot = Some(disk);
            drop(slot);
            pause();
        }
    }));

    thread::scope(|scope| {
        let w0 = scope.spawn(|| pool.write_at(id, 0, &first).unwrap());
        entered.recv_timeout(TIMEOUT).unwrap();
        // Stripe 0 is paused inside its member worker; stripe 1 must still complete
        // on the other member and advance EOF without violating explicit zero coverage.
        assert_eq!(pool.write_at(id, STRIPE as u64, &second).unwrap(), STRIPE);
        assert_eq!(pool.stat_id(id).unwrap().size, (2 * STRIPE) as u64);

        let (read_done, read_checked) = mpsc::channel();
        let pool_ref = &pool;
        let reader = scope.spawn(move || {
            let mut actual = vec![0; 2 * STRIPE];
            let count = pool_ref.read_at(id, 0, &mut actual).unwrap();
            let _ = read_done.send(());
            (count, actual)
        });
        assert!(
            read_checked.recv_timeout(Duration::from_millis(150)).is_err(),
            "read overlapping an in-flight concurrent stripe must wait instead of returning stale zeros"
        );
        resume.send(()).unwrap();
        assert_eq!(w0.join().unwrap(), STRIPE);
        let (count, actual) = reader.join().unwrap();
        assert_eq!(count, 2 * STRIPE);
        assert_eq!(actual, [first.as_slice(), second.as_slice()].concat());
    });

    *pool.shared.backend.write_test_hook.lock().unwrap() = None;
    pool.flush_file(id).unwrap();
    assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
    pool.shutdown().unwrap();
}

#[test]
fn write_through_concurrent_raid5_and_same_stripe_conflict_stay_consistent() {
    let (_dir, pool) = open(RaidMode::Raid5);
    let id = pool.create_file("parallel-raid5", 0).unwrap().id;
    let total_stripes = 12usize;
    let payloads: Vec<Vec<u8>> = (0..total_stripes)
        .map(|idx| vec![(idx as u8).wrapping_mul(17).wrapping_add(3); STRIPE])
        .collect();

    thread::scope(|scope| {
        let mut handles = Vec::new();
        for group in 0..4 {
            let pool = &pool;
            let payloads = &payloads;
            handles.push(scope.spawn(move || {
                for offset_in_group in 0..3 {
                    let stripe_idx = group * 3 + offset_in_group;
                    assert_eq!(
                        pool.write_at(id, (stripe_idx * STRIPE) as u64, &payloads[stripe_idx])
                            .unwrap(),
                        STRIPE
                    );
                }
            }));
        }
        // Also contend on stripe 0 with an older payload, then write final payload after join.
        let pool_ref = &pool;
        handles.push(scope.spawn(move || {
            assert_eq!(pool_ref.write_at(id, 0, &[0xee; STRIPE]).unwrap(), STRIPE);
        }));
        for handle in handles {
            handle.join().unwrap();
        }
    });

    assert_eq!(pool.write_at(id, 0, &payloads[0]).unwrap(), STRIPE);
    pool.flush_file(id).unwrap();
    let expected: Vec<u8> = payloads.into_iter().flatten().collect();
    read(&pool, id, &expected);
    let report = pool.scrub_with_repair(false).unwrap();
    assert_eq!(report.stripes_corrupt, 0);
    assert_eq!(report.parity_corrupt, 0);
    assert!(report.errors.is_empty());
    pool.shutdown().unwrap();
}

const HANG_TIMEOUT: Duration = Duration::from_millis(200);
const HANG_TEST_BOUND: Duration = Duration::from_secs(3);

fn timeout_pool() -> (tempfile::TempDir, PoolEngine) {
    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("usb")];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(dir.path().join("ssd")),
            stripe_size: STRIPE,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            member_io_timeout_override: Some(HANG_TIMEOUT),
            ..Default::default()
        },
    )
    .unwrap();
    (dir, pool)
}

// Keeping the sender alive leaves the call blocked indefinitely. Dropping it
// also releases the test thread when an assertion fails.
fn block_member() -> (
    Arc<dyn Fn(usize) + Send + Sync>,
    mpsc::Receiver<usize>,
    mpsc::Sender<()>,
) {
    let (entered, started) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    let blocked = Mutex::new(blocked);
    let hook = Arc::new(move |disk| {
        let _ = entered.send(disk);
        let _ = blocked.lock().unwrap().recv();
    });
    (hook, started, release)
}

fn assert_member_timeout<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(
            &result,
            Err(PoolError::MemberDisconnected { member_index: 0, source })
                if source.kind() == std::io::ErrorKind::TimedOut
        ),
        "{result:?}"
    );
}

#[test]
fn hung_member_worker_faults_pool_and_rejects_new_work() {
    let (_dir, pool) = timeout_pool();
    let pool = Arc::new(pool);
    let file = pool.create_file("blocked.bin", 0).unwrap().id;
    let (block, started, release) = block_member();
    *pool.shared.backend.write_test_hook.lock().unwrap() =
        Some(Arc::new(move |disk, _| block(disk as usize)));

    let (finished, result) = mpsc::channel();
    let writer_pool = Arc::clone(&pool);
    let writer = thread::spawn(move || {
        finished.send(writer_pool.write_at(file, 0, &vec![3; STRIPE])).unwrap();
    });
    assert_eq!(started.recv_timeout(HANG_TEST_BOUND).unwrap(), 0);
    assert_member_timeout(result.recv_timeout(HANG_TEST_BOUND).unwrap());
    assert!(pool.is_faulted());
    let fault = pool.last_fault().unwrap();
    assert_eq!(fault.member_id, Some(0));
    assert_eq!(fault.reason, "member I/O timed out");
    pool.shared.backend.mark_faulted();
    assert_eq!(pool.last_fault(), Some(fault));
    assert!(matches!(pool.volume_space(), Err(PoolError::PoolFaulted(_))));
    assert_member_timeout(pool.shared.backend.flush_all());
    pool.shutdown_with_mode(false).unwrap();
    drop(release);
    writer.join().unwrap();
}

#[test]
fn hung_stats_probe_releases_state_and_keeps_last_complete_usage() {
    let (_dir, pool) = timeout_pool();
    let pool = Arc::new(pool);
    let file = pool.create_file("data.bin", 0).unwrap().id;
    pool.write_at(file, 0, &vec![5; STRIPE]).unwrap();
    let complete = pool.stats();
    assert!(!complete.stats_incomplete);
    assert!(complete.allocated_usb_bytes > 0);
    pool.shared.state.lock().unwrap().invalidate_physical_stats();

    let (block, started, release) = block_member();
    *pool.shared.member_probe_hook.lock().unwrap() = Some(block);
    let (finished, result) = mpsc::channel();
    let stats_pool = Arc::clone(&pool);
    let poller = thread::spawn(move || finished.send(stats_pool.stats()).unwrap());
    assert_eq!(started.recv_timeout(HANG_TEST_BOUND).unwrap(), 0);
    assert!(pool.shared.state.try_lock().is_ok());

    let incomplete = result.recv_timeout(HANG_TEST_BOUND).unwrap();
    assert!(incomplete.stats_incomplete);
    assert!(incomplete.last_stats_error.unwrap().contains("member 0"));
    assert_eq!(incomplete.allocated_usb_bytes, complete.allocated_usb_bytes);
    assert_eq!(incomplete.last_complete_stats_unix_ms, complete.last_complete_stats_unix_ms);
    assert!(pool.is_faulted());
    assert!(pool.stats().stats_incomplete);
    assert!(matches!(pool.volume_space(), Err(PoolError::PoolFaulted(_))));
    pool.shutdown_with_mode(false).unwrap();
    drop(release);
    poller.join().unwrap();
}

#[test]
fn hung_capacity_probe_releases_reservation_and_placement_locks() {
    let (_dir, pool) = timeout_pool();
    let pool = Arc::new(pool);
    let (block, started, release) = block_member();
    *pool.shared.member_probe_hook.lock().unwrap() = Some(block);
    let (finished, result) = mpsc::channel();
    let volume_pool = Arc::clone(&pool);
    let volume = thread::spawn(move || finished.send(volume_pool.volume_space()).unwrap());
    assert_eq!(started.recv_timeout(HANG_TEST_BOUND).unwrap(), 0);
    assert!(pool.shared.space_reservations.try_lock().is_ok());
    assert!(pool.shared.placement.try_lock().is_ok());
    assert_member_timeout(result.recv_timeout(HANG_TEST_BOUND).unwrap());
    assert!(pool.is_faulted());
    assert!(matches!(pool.volume_space(), Err(PoolError::PoolFaulted(_))));
    pool.shutdown_with_mode(false).unwrap();
    drop(release);
    volume.join().unwrap();
}

#[test]
fn volume_space_snapshot_is_non_blocking_single_flight_and_non_faulting() {
    let (_dir, pool) = timeout_pool();
    let pool = Arc::new(pool);
    let initial = pool.volume_space_snapshot(Duration::from_secs(5)).unwrap();

    let (block, started, release) = block_member();
    let probe_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = Arc::clone(&probe_calls);
    *pool.shared.member_probe_hook.lock().unwrap() = Some(Arc::new(move |id| {
        counter.fetch_add(1, Ordering::AcqRel);
        block(id);
    }));

    // Trigger background refresh: callers return immediately with the cached snapshot
    // and repeated calls while refresh_in_flight is set must not spawn duplicate probes.
    let t0 = Instant::now();
    let first = pool.volume_space_snapshot(Duration::ZERO).unwrap();
    let second = pool.volume_space_snapshot(Duration::ZERO).unwrap();
    assert!(t0.elapsed() < Duration::from_millis(50));
    assert_eq!(first, initial);
    assert_eq!(second, initial);

    assert_eq!(started.recv_timeout(HANG_TEST_BOUND).unwrap(), 0);
    // Wait past probe timeout so the background refresh times out without faulting the pool.
    let deadline = Instant::now() + HANG_TEST_BOUND;
    while pool.shared.space_snapshot.lock().unwrap().refresh_in_flight {
        assert!(Instant::now() < deadline, "background space refresh did not finish");
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(probe_calls.load(Ordering::Acquire), 1);
    assert!(!pool.is_faulted());

    drop(release);
    *pool.shared.member_probe_hook.lock().unwrap() = None;
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn stats_snapshot_is_non_blocking_and_non_faulting() {
    let (_dir, pool) = timeout_pool();
    let pool = Arc::new(pool);
    let file = pool.create_file("stats.bin", 0).unwrap().id;
    pool.write_at(file, 0, &vec![7; STRIPE]).unwrap();
    pool.shared.state.lock().unwrap().invalidate_physical_stats();

    let (block, started, release) = block_member();
    *pool.shared.member_probe_hook.lock().unwrap() = Some(block);

    let t0 = Instant::now();
    let _snap = pool.stats_snapshot(Duration::ZERO);
    assert!(t0.elapsed() < Duration::from_millis(50));
    assert_eq!(started.recv_timeout(HANG_TEST_BOUND).unwrap(), 0);

    let deadline = Instant::now() + HANG_TEST_BOUND;
    while pool.shared.stats_snapshot_refresh.lock().unwrap().refresh_in_flight {
        assert!(Instant::now() < deadline, "background stats refresh did not finish");
        thread::sleep(Duration::from_millis(10));
    }
    assert!(!pool.is_faulted());

    drop(release);
    *pool.shared.member_probe_hook.lock().unwrap() = None;
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn fast_shutdown_and_drop_return_while_member_worker_is_hung() {
    for explicit in [true, false] {
        let (_dir, pool) = timeout_pool();
        let (block, started, release) = block_member();
        *pool.shared.backend.read_test_hook.lock().unwrap() =
            Some(Arc::new(move |disk, _| block(disk)));
        let read = [DiskReadOp { disk_idx: 0, shard_offset: 0, buf_offset: 0, len: 1 }];
        drop(pool.shared.backend.dispatch_reads(19, &read, 1).unwrap());
        assert_eq!(started.recv_timeout(HANG_TEST_BOUND).unwrap(), 0);
        let (closed, done) = mpsc::channel();
        let shutdown = thread::spawn(move || {
            if explicit {
                assert_member_timeout(pool.shutdown_with_mode(false));
            }
            drop(pool);
            closed.send(()).unwrap();
        });
        done.recv_timeout(HANG_TEST_BOUND).unwrap();
        drop(release);
        shutdown.join().unwrap();
    }
}

#[test]
fn hung_member_wakes_foreground_file_and_cache_waiters() {
    let (_dir, pool) = timeout_pool();
    let pool = Arc::new(pool);
    let file = pool.create_file("waiting.bin", 0).unwrap().id;
    let (block, started, release) = block_member();
    *pool.shared.backend.write_test_hook.lock().unwrap() =
        Some(Arc::new(move |disk, _| block(disk as usize)));
    let writer_pool = Arc::clone(&pool);
    let writer = thread::spawn(move || writer_pool.write_at(file, 0, &vec![9; STRIPE]));
    assert_eq!(started.recv_timeout(HANG_TEST_BOUND).unwrap(), 0);

    let (finished, result) = mpsc::channel();
    let file_pool = Arc::clone(&pool);
    let file_done = finished.clone();
    let file_waiter = thread::spawn(move || {
        let state = file_pool.shared.state.lock().unwrap();
        let state = file_pool.shared.wait_for_file_io(state, file);
        file_done.send(file_pool.shared.ensure_waiting_pool_open(&state)).unwrap();
    });
    let cache_pool = Arc::clone(&pool);
    let cache_waiter = thread::spawn(move || {
        let mut state = cache_pool.shared.state.lock().unwrap();
        let result = loop {
            match cache_pool.shared.wait_for_ram_progress(state, false) {
                Ok(next) => state = next,
                Err(error) => break Err(error),
            }
        };
        finished.send(result).unwrap();
    });
    assert!(matches!(result.recv_timeout(HANG_TEST_BOUND).unwrap(), Err(PoolError::PoolFaulted(_))));
    assert!(matches!(result.recv_timeout(HANG_TEST_BOUND).unwrap(), Err(PoolError::PoolFaulted(_))));
    assert_member_timeout(writer.join().unwrap());
    drop(release);
    file_waiter.join().unwrap();
    cache_waiter.join().unwrap();
}

#[test]
fn hung_metadata_backup_identifies_the_member() {
    let (_dir, pool) = timeout_pool();
    let (entered, started) = mpsc::channel();
    let (release, blocked) = mpsc::channel::<()>();
    let shared = Arc::clone(&pool.shared);
    let (finished, result) = mpsc::channel();
    let backup = thread::spawn(move || {
        let result = shared.with_backup_timeout(move |_| {
            let _io = crate::meta_backup::BackupMemberIo::start(0)?;
            entered.send(()).unwrap();
            let _ = blocked.recv();
            Ok(())
        });
        finished.send(result).unwrap();
    });
    started.recv_timeout(HANG_TEST_BOUND).unwrap();
    assert_member_timeout(result.recv_timeout(HANG_TEST_BOUND).unwrap());
    assert!(pool.is_faulted());
    pool.shutdown_with_mode(false).unwrap();
    drop(release);
    backup.join().unwrap();
}
use super::LegacyPoolEngine as PoolEngine;
