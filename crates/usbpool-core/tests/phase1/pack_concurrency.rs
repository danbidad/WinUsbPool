use super::*;
use std::sync::mpsc;

const TIMEOUT: Duration = Duration::from_secs(5);

fn open_pool(temp: &Path) -> (PoolEngine, [PathBuf; 1]) {
    let roots = [temp.join("usb")];
    (open_pool_for_roots(temp, &roots, 1), roots)
}

fn open_pool_for_roots(temp: &Path, roots: &[PathBuf], pack_replication: u8) -> PoolEngine {
    PoolEngine::init(
        roots,
        PoolInitOptions {
            stripe_size: 256 * 1024,
            compression: CompressionCodec::None,
            cache_mode: CacheMode::WriteThrough,
            reserve_percent: 0,
            pack_replication,
            allow_shared_device_for_test: true,
            meta_dir: Some(temp.join("ssd")),
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(roots).unwrap();
    // Drive maintenance explicitly so these tests can gate a precise I/O call.
    pool.shared.state.lock().unwrap().stop = true;
    pool.shared.changed.notify_all();
    pool.lifecycle
        .lock()
        .unwrap()
        .worker
        .take()
        .unwrap()
        .join()
        .unwrap();
    pool.shared.state.lock().unwrap().stop = false;
    pool
}

fn open_replicated_pool(temp: &Path) -> (PoolEngine, [PathBuf; 2]) {
    let roots = [temp.join("usb0"), temp.join("usb1")];
    (open_pool_for_roots(temp, &roots, 2), roots)
}

fn write_file(pool: &PoolEngine, path: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(path, 0).unwrap().id;
    pool.write_at(id, 0, data).unwrap();
    id
}

fn pack_now(pool: &PoolEngine, ids: &[u64]) -> bool {
    for &id in ids {
        pool.flush_file(id).unwrap();
    }
    let mut state = pool.shared.state.lock().unwrap();
    let aged: Vec<_> = ids
        .iter()
        .map(|&id| {
            let mut entry = state.meta().stat_id(id).unwrap();
            entry.modified_ns = 1;
            entry.last_write_ns = 1;
            entry
        })
        .collect();
    state
        .meta_mut()
        .publish_batch(&aged, &[], &[], &[])
        .unwrap();
    for entry in aged {
        state.meta_mut().update_live(entry);
    }
    pool.shared.pack_small_files(state, true, None).unwrap()
}

fn file_data(pool: &PoolEngine, id: u64, size: usize) -> Vec<u8> {
    let mut data = vec![0; size];
    assert_eq!(pool.read_at(id, 0, &mut data).unwrap(), size);
    data
}

fn while_pack_write_is_paused(
    pool: &PoolEngine,
    maintain: impl FnOnce() -> bool + Send,
    pinned: u64,
    unrelated: u64,
    new_data: &[u8],
) {
    let (entered, enter) = mpsc::channel();
    let (waiting, wait) = mpsc::channel();
    let (resumed, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    *pool.shared.pack_test_hook.lock().unwrap() = Some(Arc::new(move |event| match event {
        PackTestEvent::Write => {
            entered.send(()).unwrap();
            resume.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
        }
        PackTestEvent::PinWait => waiting.send(()).unwrap(),
        _ => {}
    }));

    thread::scope(|scope| {
        let maintenance = scope.spawn(maintain);
        enter.recv_timeout(TIMEOUT).unwrap();
        let (done, finished) = mpsc::channel();
        let competing = scope.spawn(move || {
            let result = pool.write_at(pinned, 0, new_data);
            done.send(()).unwrap();
            result
        });
        wait.recv_timeout(TIMEOUT).unwrap();

        let (progress, progressed) = mpsc::channel();
        let independent = scope.spawn(move || {
            let entry = pool.stat_id(unrelated).unwrap();
            let data = vec![7; pool.manifest().stripe_size];
            assert_eq!(pool.write_at(entry.id, 0, &data).unwrap(), data.len());
            assert_eq!(file_data(pool, entry.id, data.len()), data);
            progress.send(()).unwrap();
        });
        let unrelated_progress = progressed.recv_timeout(TIMEOUT);
        let pinned_finished = finished.try_recv().is_ok();
        resumed.send(()).unwrap();
        assert!(maintenance.join().unwrap());
        assert_eq!(competing.join().unwrap().unwrap(), new_data.len());
        independent.join().unwrap();
        assert!(unrelated_progress.is_ok());
        assert!(!pinned_finished);
    });

    *pool.shared.pack_test_hook.lock().unwrap() = None;
}

#[test]
fn packing_and_gc_pin_only_their_files_and_rebuild_reads_the_latest_payload() {
    let temp = tempfile::tempdir().unwrap();
    let (pool, roots) = open_pool(temp.path());
    let removed = write_file(&pool, "removed.bin", &vec![5; 96 * 1024]);
    let changed = write_file(&pool, "changed.bin", b"first");
    let survivor = write_file(&pool, "survivor.bin", b"before");
    let unrelated = pool.create_file("unrelated.bin", 0).unwrap().id;
    while_pack_write_is_paused(
        &pool,
        || pack_now(&pool, &[removed, changed, survivor]),
        changed,
        unrelated,
        b"second",
    );
    assert_eq!(file_data(&pool, changed, 6), b"second");
    assert_eq!(file_data(&pool, survivor, 6), b"before");

    pool.delete_path("removed.bin").unwrap();
    while_pack_write_is_paused(
        &pool,
        || {
            pool.shared
                .gc_small_packs(pool.shared.state.lock().unwrap())
                .unwrap()
        },
        survivor,
        unrelated,
        b"after!",
    );
    assert_eq!(file_data(&pool, survivor, 6), b"after!");
    assert!(pack_now(&pool, &[survivor, changed]));
    let state = pool.shared.state.lock().unwrap();
    drop(pool.shared.cleanup_empty_packs(state).unwrap());
    pool.shutdown_with_mode(false).unwrap();

    let recovered = temp.path().join("recovered");
    crate::rebuild_meta_from_members(&roots, &recovered, false).unwrap();
    let reopened = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            meta_dir_override: Some(recovered),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(file_data(&reopened, changed, 6), b"second");
    assert_eq!(file_data(&reopened, survivor, 6), b"after!");
    assert!(matches!(
        reopened.stat_path("removed.bin"),
        Err(PoolError::NotFound)
    ));
    reopened.shutdown_with_mode(false).unwrap();
}

#[test]
fn concurrent_pack_cache_misses_share_one_load_and_leave_state_unlocked() {
    let temp = tempfile::tempdir().unwrap();
    let (pool, roots) = open_pool(temp.path());
    let first = write_file(&pool, "first.bin", b"first");
    let second = write_file(&pool, "second.bin", b"second");
    assert!(pack_now(&pool, &[first, second]));
    let pack_id = pool
        .shared
        .state
        .lock()
        .unwrap()
        .meta()
        .get_small_pack_entry(first)
        .unwrap()
        .unwrap()
        .pack_id;
    // Packing prewarms the raw-pack cache; evict it explicitly so the read hook observes a
    // genuine disk miss and the following reader must join that in-flight load.
    {
        let mut state = pool.shared.state.lock().unwrap();
        assert!(state.pack_cache.get(pack_id).is_some());
        state.pack_cache.remove(pack_id);
    }
    let path = pack::pack_path(&roots[0], pack_id);
    let (events, event) = mpsc::channel();
    let (resumed, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    *pool.shared.pack_test_hook.lock().unwrap() = Some(Arc::new(move |event| {
        events.send(event).unwrap();
        if event == PackTestEvent::Read {
            resume.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
        }
    }));
    thread::scope(|scope| {
        let leader = scope.spawn(|| file_data(&pool, first, 5));
        let first_event = event.recv_timeout(TIMEOUT);
        let follower = scope.spawn(|| file_data(&pool, second, 6));
        let next_event = event.recv_timeout(TIMEOUT);
        let state_unlocked = pool.shared.state.try_lock().is_ok();
        if matches!(next_event, Ok(PackTestEvent::JoinRead)) && state_unlocked {
            pool.delete_path("first.bin").unwrap();
            pool.delete_path("second.bin").unwrap();
            let state = pool.shared.state.lock().unwrap();
            drop(pool.shared.cleanup_empty_packs(state).unwrap());
            assert!(path.is_file());
        }
        resumed.send(()).unwrap();
        assert_eq!(leader.join().unwrap(), b"first");
        assert_eq!(follower.join().unwrap(), b"second");
        assert!(matches!(first_event, Ok(PackTestEvent::Read)));
        assert!(matches!(next_event, Ok(PackTestEvent::JoinRead)));
        assert!(state_unlocked);
        assert!(event.try_recv().is_err());
    });
    *pool.shared.pack_test_hook.lock().unwrap() = None;
    let state = pool.shared.state.lock().unwrap();
    drop(pool.shared.cleanup_empty_packs(state).unwrap());
    assert!(!path.exists());
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn s03_replica_storage_full_reports_the_replica_member_and_removes_primary_copy() {
    // S-03 contract: when the replica is the only pack write that hits StorageFull,
    // Shared::write_pack must name that member and remove the already-written primary.
    // Callers use the member identity to refresh placement after a genuine capacity failure.
    let temp = tempfile::tempdir().unwrap();
    let (pool, roots) = open_replicated_pool(temp.path());
    let pack_id = 9001;
    let files = [crate::pack::PackFile {
        file_id: 7,
        write_gen: 1,
        modified_ns: 1,
        file_offset: 0,
        path: "replica.bin".into(),
        data: b"replicated payload".to_vec(),
    }];
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&attempts);
    pool.shared.backend.set_pack_write_test_hook(Some(Arc::new(
        move |disk, _pack_id| {
            let mut attempts = observed.lock().unwrap();
            attempts.push(disk);
            (attempts.len() == 2).then_some(std::io::ErrorKind::StorageFull)
        },
    )));

    let error = pool.shared.write_pack(pack_id, &files).unwrap_err();
    pool.shared.backend.set_pack_write_test_hook(None);
    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2, "primary succeeds before replica fails");
    assert_ne!(attempts[0], attempts[1], "replica must use another member");
    assert!(matches!(
        error,
        PoolError::OutOfSpace(message)
            if message == format!("member {} is full", attempts[1])
    ));
    assert!(!crate::pack::pack_path(&roots[attempts[0]], pack_id).exists());
    assert!(!crate::pack::pack_path(&roots[attempts[1]], pack_id).exists());
    drop(attempts);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn s05_dropping_an_unstarted_pack_leader_wakes_followers_with_aborted_load() {
    // S-05 contract: dropping a registered leader before disk I/O must publish the
    // aborted-load error and wake followers, so they cannot wait forever on a dead leader.
    let temp = tempfile::tempdir().unwrap();
    let (pool, _) = open_pool(temp.path());
    let file = write_file(&pool, "leader.bin", b"payload");
    assert!(pack_now(&pool, &[file]));
    let pack_id = pool
        .shared
        .state
        .lock()
        .unwrap()
        .meta()
        .get_small_pack_entry(file)
        .unwrap()
        .unwrap()
        .pack_id;

    let (events, event) = mpsc::channel();
    *pool.shared.pack_test_hook.lock().unwrap() = Some(Arc::new(move |event_kind| {
        events.send(event_kind).unwrap();
    }));
    let (leader, follower) = {
        let mut state = pool.shared.state.lock().unwrap();
        state.pack_cache.remove(pack_id);
        let leader = pool.shared.prepare_pack_load(&mut state, pack_id).unwrap();
        let follower = pool.shared.prepare_pack_load(&mut state, pack_id).unwrap();
        (leader, follower)
    };
    assert!(matches!(&leader, PackBuffer::Leader(..)));
    assert!(matches!(&follower, PackBuffer::Loading(..)));
    let loading = match &follower {
        PackBuffer::Loading(load) => Arc::clone(load),
        _ => unreachable!("asserted above"),
    };

    let shared = Arc::clone(&pool.shared);
    let (result_tx, result_rx) = mpsc::channel();
    let waiting = thread::spawn(move || {
        result_tx.send(shared.load_pack_buffer(follower)).unwrap();
    });
    let follower_joined = matches!(
        event.recv_timeout(TIMEOUT),
        Ok(PackTestEvent::JoinRead)
    );
    {
        let _state = pool.shared.state.lock().unwrap();
        drop(leader);
    }

    let first_result = result_rx.recv_timeout(TIMEOUT);
    let released_by_leader = matches!(
        &first_result,
        Ok(Err(PoolError::InvalidPoolState(message))) if message == "pack load aborted"
    );
    if !released_by_leader {
        // Let the waiter and PoolEngine::drop unwind even when the regression returns.
        *loading.result.lock().unwrap() = Some(Err(PoolError::InvalidPoolState(
            "test cleanup wake".into(),
        )));
        loading.ready.notify_all();
        pool.shared
            .pack_loads
            .active
            .lock()
            .unwrap()
            .remove(&pack_id);
        pool.shared.pack_loads.changed.notify_all();
    }
    waiting.join().unwrap();
    assert!(follower_joined, "the second reader must join the registered load");
    assert!(released_by_leader, "dropping the leader must wake its follower");
    assert!(pool.shared.pack_loads.active.lock().unwrap().is_empty());
    assert!(event.try_recv().is_err(), "the abandoned leader must not read the pack");
    *pool.shared.pack_test_hook.lock().unwrap() = None;
    pool.shutdown_with_mode(false).unwrap();
}
