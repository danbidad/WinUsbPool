use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use super::codec::{self, Operation};
use super::epoch;
use super::pool::{AUTO_SPILL_COMMIT_BYTES, META_BATCH_MAX_OPS, V5Pool};
use super::stage;

use crate::{CacheMode, NodeKind, PoolError, PoolOpenOptions};
use crate::{CompressionCodec, PoolEngine, PoolInitOptions, RaidMode};

const STRIPE: usize = 256 * 1024;

fn fixture(roots: &[PathBuf], meta: &Path, ram: u64, stage: u64) -> Arc<V5Pool> {
    PoolEngine::init(
        roots,
        PoolInitOptions {
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteBack,
            stripe_size: STRIPE,
            compression: CompressionCodec::Zstd,
            payload_mask: false,
            reserve_percent: 0,
            meta_dir: Some(meta.to_path_buf()),
            ram_cache_bytes: ram,
            max_cache_bytes: stage,
            destage_grace_secs: 3600,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = V5Pool::open(roots, PoolOpenOptions::default(), false).unwrap();
    pool.stop_worker();
    pool
}

fn create(pool: &V5Pool, name: &str) -> u64 {
    pool.create(name, NodeKind::File, 0, false).unwrap().id
}

#[test]
fn explicit_past_mtime_survives_separate_data_publication_and_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "mtime.bin");
    pool.sync_usb(id).unwrap();
    pool.write_at(id, 0, b"staged").unwrap();
    pool.flush_file(id).unwrap();
    pool.write_at(id, STRIPE as u64, b"ram").unwrap();

    let past = 200;
    pool.set_file_times_and_attrs(id, None, None, Some(past), None).unwrap();
    assert_eq!(pool.stat_id(id).unwrap().modified_ns, past);
    // Publish metadata first so the next data batch has no updated node
    // in its overlay snapshot to protect the explicit timestamp.
    {
        let mut publisher = pool.lock_publisher();
        assert!(pool.flush_overlay_with_publisher(&mut publisher, false).unwrap());
    }
    assert_eq!(pool.pending_stripes().unwrap(), 2);
    pool.sync_usb(id).unwrap();
    assert_eq!(pool.stat_id(id).unwrap().modified_ns, past);
    pool.shutdown(false).unwrap();

    let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    reopened.stop_worker();
    assert_eq!(reopened.stat_id(id).unwrap().modified_ns, past);
    reopened
        .set_file_times_and_attrs(id, None, None, Some(past), None)
        .unwrap();
    let written = reopened.write_at(id, STRIPE as u64, b"new").unwrap();
    assert!(written.modified_ns > past);
    reopened.sync_usb(id).unwrap();
    assert_eq!(reopened.stat_id(id).unwrap().modified_ns, written.modified_ns);
    reopened.shutdown(false).unwrap();
}

#[test]
fn shared_directory_listing_tracks_writeback_and_committed_changes() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "listed");
    let first = pool.list_dir_shared_by_id(1).unwrap();
    assert!(Arc::ptr_eq(&first, &pool.list_dir_shared_by_id(1).unwrap()));
    pool.write_at(id, 0, b"new size").unwrap();
    assert_eq!(pool.list_dir_shared_by_id(1).unwrap()[0].size, 8);
    assert_eq!(pool.stats().destage_committed_bytes, 0);
    pool.sync_usb(id).unwrap();
    assert_eq!(pool.list_dir_shared_by_id(1).unwrap()[0].size, 8);
    assert_eq!(pool.stats().destage_committed_bytes, 8);
    pool.delete_path("listed").unwrap();
    assert_eq!(pool.stats().destage_committed_bytes, 8);
    assert!(pool.list_dir_shared_by_id(1).unwrap().is_empty());
    assert_eq!(first[0].size, 0);
    pool.shutdown(true).unwrap();
}

#[test]
fn successive_slices_share_one_packed_block_at_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 128 << 20, 64 << 20);
    let first = create(&pool, "first");
    let second = create(&pool, "second");
    pool.flush_local().unwrap();
    pool.write_at(first, 0, &[3; 68]).unwrap();
    assert!(pool.stream_slice(None, true, false).unwrap());
    pool.write_at(second, 0, &[4; 68]).unwrap();
    assert!(pool.stream_slice(None, true, false).unwrap());
    pool.drain_all().unwrap();
    {
        let view = pool.committed.read().unwrap();
        assert_eq!(view.block_slots.len(), 1);
        assert_eq!(view.maps[&first][&0].block_id, view.maps[&second][&0].block_id);
        assert_eq!(view.maps[&second][&0].offset_in_block, 68);
    }
    pool.shutdown(true).unwrap();
}

#[test]
fn idle_epoch_closes_at_four_mib_and_counts_towards_warmup() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 128 << 20, 64 << 20);
    pool.set_member_metrics_override_for_test(0, 0, 0, false, 0);
    let id = create(&pool, "stream.bin");
    let batch = vec![5; 4 << 20];
    let pipeline = pool.pipeline.as_ref().unwrap();
    for i in 0..4 {
        pool.write_at(id, i * batch.len() as u64, &batch).unwrap();
        assert!(pool.stream_slice(None, true, false).unwrap());
        assert!(pipeline.state.lock().unwrap().open_epoch.is_none());
        pool.sync_usb(id).unwrap();
    }
    {
        let state = pipeline.state.lock().unwrap();
        assert_eq!(state.warmup_committed_bytes, epoch::STREAM_SLICE_BYTES as u64);
        assert!(!pool.epoch_warmup(&state, false));
    }
    pool.shutdown(true).unwrap();
}

#[test]
fn nonurgent_empty_slice_keeps_epoch_open_for_following_writes() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 128 << 20, 64 << 20);
    let id = create(&pool, "stream.bin");
    pool.flush_local().unwrap();
    let before = pool.publication_metrics().commits;
    let batch = vec![5; 1 << 20];
    let pipeline = pool.pipeline.as_ref().unwrap();

    // Explorer may pause between writes. An empty poll inside the age
    // window must leave the same epoch available for the next batch.
    pool.write_at(id, 0, &batch).unwrap();
    assert!(pool.stream_slice(None, true, false).unwrap());
    let first = pipeline
        .state
        .lock()
        .unwrap()
        .open_epoch
        .as_ref()
        .unwrap()
        .id;
    assert!(!pool.stream_slice(None, true, false).unwrap());
    {
        let state = pipeline.state.lock().unwrap();
        let open = state.open_epoch.as_ref().unwrap();
        assert_eq!(open.id, first);
        assert_eq!(open.data_bytes, batch.len() as u64);
        assert!(open.started_at.elapsed() < epoch::EPOCH_MAX_AGE);
    }
    pool.write_at(id, batch.len() as u64, &batch).unwrap();
    assert!(pool.stream_slice(None, true, false).unwrap());
    {
        let state = pipeline.state.lock().unwrap();
        let open = state.open_epoch.as_ref().unwrap();
        assert_eq!(open.id, first);
        assert_eq!(open.data_bytes, 2 * batch.len() as u64);
        let node = Operation::Node(open.nodes[&id].clone());
        let estimate = codec::commit_len(&[node]).unwrap() + 272 * open.ram.len();
        assert_eq!(open.nodes.len(), 1);
        assert_eq!(open.log_estimate, estimate);
        assert_eq!(state.inflight_log_bytes, estimate as u64);
    }
    pool.sync_usb(id).unwrap();
    assert_eq!(pool.publication_metrics().commits, before + 1);
    assert_eq!(pool.pending_stripes().unwrap(), 0);
    pool.shutdown(false).unwrap();
}

#[test]
fn metadata_batch_at_limit_wakes_data_without_rearming_itself() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let dirty = create(&pool, "dirty.bin");
    pool.write_at(dirty, 0, &[7; 4096]).unwrap();
    for i in 0..META_BATCH_MAX_OPS {
        create(&pool, &format!("pending-{i}.bin"));
    }
    assert!(pool.lock_mutable().overlay.op_count() > META_BATCH_MAX_OPS);
    {
        let mut wake = pool.wakeup.0.lock().unwrap();
        assert!(wake.meta_deadline.take().unwrap() <= Instant::now());
        wake.meta_max_deadline = None;
        wake.deadline = None;
    }

    pool.flush_background_metadata().unwrap();
    {
        let wake = pool.wakeup.0.lock().unwrap();
        assert!(wake.meta_deadline.is_none());
        assert!(wake.deadline.unwrap() <= Instant::now());
    }
    pool.shutdown(true).unwrap();
}

#[test]
fn extending_file_does_not_wait_for_the_planner() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "allocate.bin");
    let (done, result) = mpsc::channel();
    thread::scope(|scope| {
        // Hold the guard used for stream encoding. Growth only publishes
        // a size override, so the request must finish with the guard held.
        let planning = pool.planning.lock().unwrap();
        let pool = &pool;
        scope.spawn(move || done.send(pool.set_file_size(id, 1 << 20)).unwrap());
        let result = result.recv_timeout(Duration::from_secs(1));
        drop(planning);
        assert_eq!(result.unwrap().unwrap().size, 1 << 20);
    });
    pool.flush_local().unwrap();
    assert_eq!(pool.stat_id(id).unwrap().size, 1 << 20);
    pool.shutdown(false).unwrap();
}

#[test]
fn small_overwrites_keep_the_ram_allocation_and_charge_only_new_stripes() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let cap = 4 * STRIPE as u64;
    let pool = fixture(&roots, &temp.path().join("meta"), cap, cap);
    pool.stop_spill_worker();
    let id = create(&pool, "updates.bin");
    pool.write_at(id, 0, &vec![1; cap as usize]).unwrap();
    pool.spill_ram_to_stage(None, false).unwrap();
    pool.write_at(id, cap, &vec![1; cap as usize]).unwrap();
    let before = pool.publication_metrics().commits;
    let allocation = pool.lock_mutable().ram[&id][&4].data.as_ptr();
    for turn in 0..24 {
        pool.write_at(id, cap + (turn % 4) * 4096, &[7; 4096])
            .unwrap();
    }
    assert_eq!(pool.lock_mutable().ram[&id][&4].data.as_ptr(), allocation);
    assert_eq!(pool.publication_metrics().commits, before);
    assert_eq!(pool.stats().pending_dirty_stripes, 8);
    // Patch an SSD-staged stripe at the combined cache limit as well.
    pool.write_at(id, 16, &[8; 4096]).unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 8);
    assert_eq!(pool.publication_metrics().commits, before);
    pool.shutdown(true).unwrap();
}

#[test]
fn concurrent_partial_writes_merge_after_both_read_the_same_source() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "partial.bin");
    pool.write_at(id, 0, &vec![1; STRIPE]).unwrap();
    pool.sync_usb(id).unwrap();

    *pool.rmw_test_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    thread::scope(|scope| {
        scope.spawn(|| pool.write_at(id, 4096, &[2; 4096]).unwrap());
        scope.spawn(|| pool.write_at(id, 8192, &[3; 4096]).unwrap());
    });
    *pool.rmw_test_barrier.lock().unwrap() = None;
    let mut expected = vec![1; STRIPE];
    expected[4096..8192].fill(2);
    expected[8192..12288].fill(3);
    pool.sync_usb(id).unwrap();
    assert_eq!(
        pool.read_committed_stripe(id, 0, false).unwrap().as_slice(),
        expected
    );
    pool.shutdown(true).unwrap();
}

#[test]
fn pressure_spills_one_chunk_and_explicit_flush_spills_the_rest() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 36 << 20, 64 << 20);
    pool.stop_spill_worker();
    let id = create(&pool, "spill.bin");
    let batch = vec![2; 4 << 20];
    for i in 0..10 {
        pool.write_at(id, (i * batch.len()) as u64, &batch).unwrap();
    }
    assert_eq!(pool.stats().pending_stage_bytes, 32 << 20);
    assert_eq!(pool.stats().ram_dirty_bytes, 8 << 20);
    pool.flush_local().unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 40 << 20);
    assert_eq!(pool.stats().ram_dirty_bytes, 0);
    pool.shutdown(false).unwrap();
}

#[test]
fn background_spill_runs_at_the_watermark_before_ram_fills() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 10 << 20, 16 << 20);
    let id = create(&pool, "background-spill.bin");
    let data = vec![2; 7 << 20];
    pool.write_at(id, 0, &data[..6 << 20]).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, 0);
    pool.write_at(id, 6 << 20, &data[6 << 20..]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while pool.stats().pending_stage_bytes == 0 {
        assert!(Instant::now() < deadline, "spill worker did not make progress");
        thread::sleep(Duration::from_millis(5));
    }
    let mut actual = vec![0; data.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), data.len());
    assert_eq!(actual, data);
    pool.shutdown(false).unwrap();
    assert!(pool.spill_worker.lock().unwrap().is_none());
}

#[test]
fn spill_error_keeps_committed_chunks_but_full_flush_rolls_back() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "spill-error.bin");
    let data = vec![7; 2 * AUTO_SPILL_COMMIT_BYTES];
    pool.write_at(id, 0, &data).unwrap();

    let db = rusqlite::Connection::open(pool.meta_dir.join(stage::DB_NAME)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_second_chunk BEFORE INSERT ON dirty
         WHEN NEW.idx = 16 BEGIN SELECT RAISE(ABORT, 'spill test failure'); END;",
    )
    .unwrap();

    assert!(pool.flush_file(id).is_err());
    assert_eq!(pool.stats().pending_stage_bytes, 0);
    assert_eq!(pool.stats().ram_dirty_bytes, data.len() as u64);

    assert!(pool.spill_ram_to_stage(None, false).is_err());
    assert_eq!(
        pool.stats().pending_stage_bytes,
        AUTO_SPILL_COMMIT_BYTES as u64
    );
    assert_eq!(pool.stats().ram_dirty_bytes, AUTO_SPILL_COMMIT_BYTES as u64);
    let persisted: usize = db
        .query_row("SELECT count(*) FROM dirty", [], |row| row.get(0))
        .unwrap();
    assert_eq!(persisted, 16);

    db.execute_batch("DROP TRIGGER fail_second_chunk").unwrap();
    drop(db);
    pool.flush_file(id).unwrap();
    assert_eq!(pool.stats().pending_stage_bytes, data.len() as u64);
    assert_eq!(pool.stats().ram_dirty_bytes, 0);
    pool.shutdown(false).unwrap();
}

#[test]
fn automatic_spill_skips_ram_that_is_publishing_but_keeps_other_files_moving() {
    use super::publication::{Point, Target};

    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let publishing = create(&pool, "publishing.bin");
    let waiting = create(&pool, "waiting.bin");
    pool.flush_local().unwrap();
    pool.write_at(publishing, 0, &vec![3; STRIPE]).unwrap();

    let (entered, reached) = std::sync::mpsc::channel();
    let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let wait = Arc::clone(&release);
    *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event.target == Target::Data && event.point == Point::Sync {
            entered.send(()).unwrap();
            let (lock, ready) = &*wait;
            let (guard, timeout) = ready
                .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(5), |done| !*done)
                .unwrap();
            assert!(*guard && !timeout.timed_out());
        }
        None
    }));
    thread::scope(|scope| {
        let commit = scope.spawn(|| {
            let mut guard = pool.lock_publisher();
            pool.destage_one_batch(&mut guard, Some(publishing), false, false)
        });
        reached.recv_timeout(Duration::from_secs(3)).unwrap();
        pool.write_at(publishing, 4096, &[4; 4096]).unwrap();
        pool.write_at(waiting, 0, &[6; 4096]).unwrap();
        pool.spill_ram_to_stage(None, false).unwrap();
        let (lock, ready) = &*release;
        *lock.lock().unwrap() = true;
        ready.notify_all();
        assert!(commit.join().unwrap().unwrap());
    });
    *pool.storage.publication.hook.lock().unwrap() = None;
    {
        let state = pool.lock_mutable();
        assert!(state.ram.contains_key(&publishing));
        assert!(!state.staged.contains_key(&publishing));
        assert!(state.staged.contains_key(&waiting));
    }
    pool.sync_usb(publishing).unwrap();
    let stripe = pool.read_committed_stripe(publishing, 0, false).unwrap();
    assert_eq!(&stripe[..4096], &[3; 4096]);
    assert_eq!(&stripe[4096..8192], &[4; 4096]);
    pool.shutdown(true).unwrap();
}

#[test]
fn flush_file_saves_pinned_ram_and_unpublished_tree_during_member_sync() {
    use super::publication::{Point, Target};
    use std::sync::mpsc;

    // Hold a real epoch at its data sync. A flush of either the pinned
    // file or an unrelated new tree must finish while that gate is closed.
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let meta = temp.path().join("meta");
    let pool = fixture(&roots, &meta, 16 << 20, 16 << 20);
    let pinned = create(&pool, "pinned.bin");
    let (entered, started) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(Some(gate));
    *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event.target == Target::Data && event.point == Point::Sync {
            if let Some(gate) = gate.lock().unwrap().take() {
                entered.send(()).unwrap();
                let _ = gate.recv_timeout(Duration::from_secs(5));
            }
        }
        None
    }));
    pool.write_at(pinned, 0, &[9; 4096]).unwrap();
    assert!(pool.stream_slice(Some(pinned), false, true).unwrap());
    assert!(!pool.stream_slice(Some(pinned), false, true).unwrap());
    started.recv_timeout(Duration::from_secs(3)).unwrap();

    let parent = pool
        .create("local", NodeKind::Directory, 0, false)
        .unwrap()
        .id;
    let fresh = create(&pool, "local/file.bin");
    let bytes = [0x4c; 4096];
    pool.write_at(fresh, 0, &bytes).unwrap();
    for id in [pinned, fresh] {
        let start = Instant::now();
        pool.flush_file(id).unwrap();
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(200),
            "flush took {elapsed:?}"
        );
    }
    {
        let guard = pool.stage_db.lock().unwrap();
        let stage = guard.as_ref().unwrap();
        let nodes: BTreeSet<_> = stage
            .load_staged_nodes()
            .unwrap()
            .into_iter()
            .map(|node| node.entry.id)
            .collect();
        assert_eq!(nodes, BTreeSet::from([pinned, parent, fresh]));
        assert_eq!(
            &stage.stripe(fresh, 0).unwrap().unwrap()[..bytes.len()],
            &bytes
        );
        assert!(stage.stripe(pinned, 0).unwrap().is_some());
    }
    assert!(!pool.committed.read().unwrap().nodes.contains_key(&fresh));
    release.send(()).unwrap();
    assert_eq!(pool.shutdown(false).unwrap(), 1);
    assert!(!pool.committed.read().unwrap().nodes.contains_key(&fresh));
    let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    assert_eq!(reopened.stat_path("local/file.bin").unwrap().id, fresh);
    let mut observed = [0; 4096];
    assert_eq!(
        reopened.read_at(fresh, 0, &mut observed).unwrap(),
        bytes.len()
    );
    assert_eq!(observed, bytes);
    reopened.shutdown(false).unwrap();
}

#[test]
fn fast_reopen_restores_flushed_metadata_and_truncate_floor() {
    // Shrink at a stripe boundary and re-extend to the committed size.
    // No dirty stripe carries this truncation, so only the staged node
    // can prevent the old committed tail from reappearing.
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let meta = temp.path().join("meta");
    let pool = fixture(&roots, &meta, 16 << 20, 16 << 20);
    let id = create(&pool, "old.bin");
    pool.write_at(id, 0, &vec![0x57; STRIPE * 2]).unwrap();
    pool.sync_usb(id).unwrap();
    pool.set_file_size(id, STRIPE as u64).unwrap();
    pool.set_file_size(id, (STRIPE * 2) as u64).unwrap();
    pool.rename("old.bin", "new.bin", false).unwrap();
    pool.set_file_times_and_attrs(id, Some(0x21), Some(100), Some(200), Some(300))
        .unwrap();
    pool.flush_file(id).unwrap();
    assert_eq!(pool.shutdown(false).unwrap(), 0);

    let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    reopened.stop_worker();
    let entry = reopened.stat_path("new.bin").unwrap();
    assert_eq!(
        (entry.id, entry.size, entry.attributes),
        (id, (2 * STRIPE) as u64, 0x21)
    );
    assert_eq!(
        (entry.created_ns, entry.modified_ns, entry.accessed_ns),
        (100, 200, 300)
    );
    assert!(matches!(
        reopened.stat_path("old.bin"),
        Err(PoolError::NotFound)
    ));
    let mut bytes = vec![0; 2 * STRIPE];
    assert_eq!(reopened.read_at(id, 0, &mut bytes).unwrap(), bytes.len());
    assert!(bytes[..STRIPE].iter().all(|&byte| byte == 0x57));
    assert!(bytes[STRIPE..].iter().all(|&byte| byte == 0));
    reopened.sync_usb(id).unwrap();
    assert!(reopened
        .stage_db
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .load_staged_nodes()
        .unwrap()
        .is_empty());
    reopened.shutdown(false).unwrap();
}

#[test]
fn flush_file_checkpoints_existing_normal_spill_without_ram() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let meta = temp.path().join("meta");
    let pool = fixture(&roots, &meta, 16 << 20, 16 << 20);
    let id = create(&pool, "durable.bin");
    pool.flush_local().unwrap();
    pool.write_at(id, 0, &[7; 4096]).unwrap();
    pool.spill_ram_to_stage(None, false).unwrap();
    assert_eq!(pool.stats().ram_dirty_bytes, 0);
    let main_db = meta.join(super::stage::DB_NAME);
    let dirty_on_disk = |name: &str| {
        let copy = temp.path().join(name);
        std::fs::copy(&main_db, &copy).unwrap();
        let conn = rusqlite::Connection::open(copy).unwrap();
        conn.query_row("SELECT count(*) FROM dirty", [], |row| row.get::<_, u64>(0))
            .unwrap()
    };
    assert_eq!(dirty_on_disk("before.db"), 0);
    pool.flush_file(id).unwrap();
    assert_eq!(dirty_on_disk("after.db"), 1);
    pool.shutdown(false).unwrap();
}

#[test]
fn shrink_replaces_a_staged_boundary_before_reextending() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "truncate.bin");
    pool.write_at(id, 0, &vec![5; 2 * STRIPE]).unwrap();
    pool.spill_ram_to_stage(None, false).unwrap();
    let size = (STRIPE + 32) as u64;
    assert_eq!(pool.set_file_size(id, size).unwrap().size, size);
    pool.set_file_size(id, (2 * STRIPE) as u64).unwrap();
    pool.sync_usb(id).unwrap();
    let boundary = pool.read_committed_stripe(id, 1, false).unwrap();
    assert_eq!(&boundary[..32], &[5; 32]);
    assert!(boundary[32..].iter().all(|&byte| byte == 0));
    pool.shutdown(true).unwrap();
}

#[test]
fn verified_plaintext_cache_hits_and_overwrite_uses_a_new_frame() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "cache.bin");
    let old = vec![3; STRIPE];
    pool.write_at(id, 0, &old).unwrap();
    pool.sync_usb(id).unwrap();
    let cached = || {
        let view = pool.committed.read().unwrap();
        let block = view.block(view.maps[&id][&0].block_id).unwrap().1;
        pool.storage.read_plaintext_cached(block).unwrap()
    };
    let first = cached();
    let hit = cached();
    assert!(Arc::ptr_eq(&first, &hit));

    let new = vec![5; STRIPE];
    pool.write_at(id, 0, &new).unwrap();
    pool.sync_usb(id).unwrap();
    let overwritten = cached();
    assert_eq!(overwritten.as_slice(), new);
    assert_eq!(first.as_slice(), old);
    assert!(!Arc::ptr_eq(&first, &overwritten));
    pool.shutdown(true).unwrap();
}

#[test]
fn writeback_zero_range_does_not_wait_for_the_publisher() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let id = create(&pool, "zero.bin");
    pool.write_at(id, 0, &vec![9; 3 * STRIPE]).unwrap();
    pool.sync_usb(id).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let start = (STRIPE - 8) as u64;
    let end = (2 * STRIPE + 8) as u64;
    thread::scope(|scope| {
        let publisher = pool.lock_publisher();
        scope.spawn(|| tx.send(pool.zero_range(id, start, end)).unwrap());
        let result = rx.recv_timeout(Duration::from_secs(3));
        drop(publisher);
        result.unwrap().unwrap();
    });
    let mut data = vec![0; 3 * STRIPE];
    assert_eq!(pool.read_at(id, 0, &mut data).unwrap(), data.len());
    let mut expected = vec![9; 3 * STRIPE];
    expected[start as usize..end as usize].fill(0);
    assert_eq!(data, expected);
    pool.shutdown(true).unwrap();
}

#[test]
fn compression_skips_game_assets_and_persists_raw_streak_across_batches() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("a"), temp.path().join("b")];
    let pool = fixture(&roots, &temp.path().join("meta"), 16 << 20, 16 << 20);
    let pak = create(&pool, "game.PAK");
    let raw = create(&pool, "stream.bin");
    let control = create(&pool, "control.bin");

    let repeated = vec![3; STRIPE];
    for id in [pak, control] {
        pool.write_at(id, 0, &repeated).unwrap();
        pool.sync_usb(id).unwrap();
    }

    let imported_data = vec![6; STRIPE];
    let import = pool
        .begin_import(
            "imported.uasset",
            STRIPE as u64,
            codec::digest(&imported_data),
            false,
        )
        .unwrap();
    pool.append_import(import, &imported_data).unwrap();
    let imported = pool.finish_import(import).unwrap().id;

    let mut seed = 17u64;
    let noisy: Vec<_> = (0..STRIPE)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect();
    for idx in 0..4 {
        pool.write_at(raw, idx * STRIPE as u64, &noisy).unwrap();
        pool.sync_usb(raw).unwrap();
    }
    pool.write_at(raw, 4 * STRIPE as u64, &repeated).unwrap();
    pool.sync_usb(raw).unwrap();

    let view = pool.committed.read().unwrap();
    for (id, idx, expected) in [
        (pak, 0, crate::StoredCodec::Raw),
        (control, 0, crate::StoredCodec::Zstd),
        (raw, 4, crate::StoredCodec::Raw),
        (imported, 0, crate::StoredCodec::Raw),
    ] {
        let (_, extent) = view.extents_in(id, idx * STRIPE as u64, (idx + 1) * STRIPE as u64).next().unwrap();
        assert_eq!(view.block(extent.block_id).unwrap().1.codec, expected);
    }
    drop(view);
    pool.shutdown(true).unwrap();
}
