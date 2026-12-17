use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::codec::digest;
use super::publication::{Fault, Point, Target};
use super::{V5Pool, LOG_NAME};
use crate::{
    CacheMode, CompressionCodec, IoTracePhase, NodeKind, PoolEngine, PoolError, PoolFormat,
    PoolInitOptions, PoolOpenOptions, RaidMode,
};

type Snapshot = BTreeMap<PathBuf, Vec<u8>>;

#[derive(Clone, Copy, Debug)]
enum Failure {
    DataWrite,
    DataSync,
    DataSyncResponseLoss,
    ParityWrite,
    ParitySync,
    BothTorn,
    LeftOnly,
    RightOnly,
    BothLogsUnsynced,
    LogSyncResponse,
    IndexBefore,
    IndexAfter,
    StageCleanBefore,
}

impl Failure {
    fn fault(self, target: Target, point: Point, member: Option<u32>) -> Option<Fault> {
        match (self, target, point, member) {
            (Self::DataWrite, Target::Data, Point::Write, _) => Some(Fault::Prefix(14)),
            (Self::DataSync, Target::Data, Point::Sync, _) => Some(Fault::Before),
            (Self::DataSyncResponseLoss, Target::Data, Point::Sync, _) => Some(Fault::After),
            (Self::ParityWrite, Target::Parity, Point::Write, _) => Some(Fault::Prefix(20)),
            (Self::ParitySync, Target::Parity, Point::Sync, _) => Some(Fault::Before),
            (Self::BothTorn, Target::Log, Point::Write, _) => Some(Fault::Prefix(120)),
            (Self::LeftOnly, Target::Log, Point::Write, Some(1))
            | (Self::RightOnly, Target::Log, Point::Write, Some(0)) => Some(Fault::Prefix(65)),
            (Self::LogSyncResponse, Target::Log, Point::Sync, _) => Some(Fault::After),
            (Self::BothLogsUnsynced, Target::Log, Point::Sync, _) => Some(Fault::Before),
            (Self::IndexBefore, Target::Index, Point::Apply, _) => Some(Fault::Before),
            (Self::IndexAfter, Target::Index, Point::Apply, _) => Some(Fault::After),
            (Self::StageCleanBefore, Target::Stage, Point::Clean, _) => Some(Fault::Before),
            _ => None,
        }
    }
}

fn snapshots(root: &Path, out: &mut Snapshot) {
    for entry in fs::read_dir(root).unwrap().map(Result::unwrap) {
        let path = entry.path();
        if path.is_dir() {
            snapshots(&path, out);
        } else {
            out.insert(path.clone(), fs::read(path).unwrap());
        }
    }
}

fn read(pool: &V5Pool, id: u64, expected: &[u8]) {
    let mut bytes = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut bytes).unwrap(), bytes.len());
    assert_eq!(digest(&bytes), digest(expected));
    assert!(bytes == expected);
}

fn writeback_delete_fixture(root: &Path) -> (Vec<PathBuf>, PathBuf, Arc<V5Pool>, u64, Vec<u8>) {
    let roots = vec![root.join("member-0"), root.join("member-1")];
    let meta = root.join("meta");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            format: PoolFormat::V5,
            cache_mode: CacheMode::WriteBack,
            raid_mode: RaidMode::Raid5,
            stripe_size: 4096,
            meta_dir: Some(meta.clone()),
            max_cache_bytes: 1024 * 1024,
            destage_grace_secs: 3600,
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = V5Pool::open(
        &roots,
        PoolOpenOptions {
            batch_file_deletes: true,
            group_delete_sync: true,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let id = pool.create("victim", NodeKind::File, 0, false).unwrap().id;
    let data = vec![0x5a; 8192];
    pool.write_at(id, 0, &data).unwrap();
    pool.sync_usb(id).unwrap();
    (roots, meta, pool, id, data)
}

fn file_len_or_zero(path: &Path) -> u64 {
    match fs::symlink_metadata(path) {
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("could not inspect {}: {error}", path.display()),
    }
}

fn member_packs(root: &Path) -> impl Iterator<Item = PathBuf> {
    fs::read_dir(root.join("data/packs")).into_iter().flatten()
        .map(|entry| entry.unwrap().path())
}

fn physical_backing_sizes(roots: &[PathBuf], id: u64) -> (Vec<u64>, Vec<u64>) {
    use super::codec::{self, Body, Operation};
    let manifest = crate::pool::read_manifest(&fs::File::open(
        roots[0].join(crate::pool::MANIFEST_NAME)
    ).unwrap()).unwrap();
    let mask = manifest.payload_mask_key.as_deref()
        .map(crate::PayloadMask::from_hex).transpose().unwrap();
    let log = fs::read(roots[0].join(LOG_NAME)).unwrap();
    let mut cursor = 0;
    let mut blocks = std::collections::BTreeSet::new();
    let mut groups = Vec::new();
    while let Some(header) = log.get(cursor..cursor + codec::HEADER_LEN)
        .and_then(|bytes| codec::decode_header(bytes).ok())
    {
        let end = cursor + header.total_len;
        let Some(record) = log.get(cursor..end).and_then(|bytes| codec::decode(bytes, mask).ok()) else { break };
        cursor = end;
        if let Body::Commit(ops) = record.body {
            for op in ops {
                match op {
                    Operation::Group(group) => groups.push(group),
                    Operation::SetExtents { file_id, extents, .. } if file_id == id => {
                        blocks.extend(extents.into_iter().map(|extent| extent.block_id));
                    }
                    _ => {}
                }
            }
        }
    }
    let mut data_packs = std::collections::BTreeSet::new();
    let mut parity_packs = std::collections::BTreeSet::new();
    for group in groups.iter().filter(|group| group.blocks.iter().any(|b| blocks.contains(&b.block_id))) {
        for block in &group.blocks {
            data_packs.insert((usize::from(block.member_id), block.pack_id));
        }
        if (group.parity_member as usize) < roots.len() {
            parity_packs.insert((group.parity_member as usize, group.parity_pack_id()));
        }
    }
    let sizes = |packs: std::collections::BTreeSet<(usize, u64)>| {
        let mut sizes = vec![0; roots.len()];
        for (member, pack) in packs {
            sizes[member] += file_len_or_zero(&super::storage::pack_path(&roots[member], pack));
        }
        sizes
    };
    (sizes(data_packs), sizes(parity_packs))
}

fn assert_backing_reclaimed(roots: &[PathBuf], id: u64) {
    let (shards, parity) = physical_backing_sizes(roots, id);
    assert!(
        shards.iter().all(|&len| len == 0),
        "retired shard bytes remain: {shards:?}"
    );
    assert!(
        parity.iter().all(|&len| len == 0),
        "stale parity bytes remain: {parity:?}"
    );
}

#[test]
fn writeback_batched_delete_wal_replays_after_drop_without_batch_options() {
    // A local WriteBack delete acknowledgement must preserve shard and parity
    // bytes until the tombstone reaches USB. Reopening the same metadata with
    // batching disabled must replay the delete, then reclaim those bytes. This
    // keeps a crash before publication from losing the file's physical data.
    let temp = tempfile::tempdir().unwrap();
    let (roots, meta, pool, id, data) = writeback_delete_fixture(temp.path());
    read(&pool, id, &data);
    let (before_shards, before_parity) = physical_backing_sizes(&roots, id);
    assert!(before_shards.iter().any(|&len| len > 0));
    assert!(before_parity.iter().any(|&len| len > 0));
    let before: Vec<_> = roots
        .iter()
        .map(|root| fs::read(root.join(LOG_NAME)).unwrap())
        .collect();

    // If the short batch deadline fires before Drop, prevent the first USB
    // log append so this still models a crash before publication.
    *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(|event| {
        (event.target == Target::Log && event.point == Point::Write).then_some(Fault::Before)
    }));
    pool.delete_path("victim").unwrap();
    assert!(matches!(pool.stat_path("victim"), Err(PoolError::NotFound)));
    drop(pool);

    for (root, log) in roots.iter().zip(&before) {
        assert_eq!(fs::read(root.join(LOG_NAME)).unwrap(), *log);
    }
    assert_eq!(
        physical_backing_sizes(&roots, id),
        (before_shards.clone(), before_parity.clone()),
        "unpublished deletion must leave shard and parity bytes intact"
    );
    let stage = rusqlite::Connection::open(meta.join(super::stage::DB_NAME)).unwrap();
    let journal: String = stage
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(journal, "wal");
    let queued: u64 = stage
        .query_row(
            "SELECT COUNT(*) FROM v5_deletes WHERE file_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(queued, 1);
    drop(stage);

    let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    assert_backing_reclaimed(&roots, id);
    assert!(matches!(pool.stat_path("victim"), Err(PoolError::NotFound)));
    let after = pool
        .create("after-reopen", NodeKind::File, 0, false)
        .unwrap();
    pool.write_at(after.id, 0, &data).unwrap();
    pool.sync_usb(after.id).unwrap();
    read(&pool, after.id, &data);
}

#[test]
fn writeback_batched_delete_recovers_after_stage_clean_failure() {
    // A committed tombstone with Stage cleanup interrupted must keep backing
    // bytes until reopen confirms the commit and completes recovery. Recovery
    // must then reclaim the retired shard and stale parity while preserving
    // the deletion and accepting the next write.
    let temp = tempfile::tempdir().unwrap();
    let (roots, meta, pool, _id, data) = writeback_delete_fixture(temp.path());
    let (before_shards, before_parity) = physical_backing_sizes(&roots, _id);
    assert!(before_shards.iter().any(|&len| len > 0));
    assert!(before_parity.iter().any(|&len| len > 0));
    let old_head = pool.report(false).unwrap().head_seq;
    let clean_attempts = Arc::new(Mutex::new(0));
    *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new({
        let clean_attempts = Arc::clone(&clean_attempts);
        move |event| {
            if event.target == Target::Stage && event.point == Point::Clean {
                *clean_attempts.lock().unwrap() += 1;
                Some(Fault::Before)
            } else {
                None
            }
        }
    }));
    pool.delete_path("victim").unwrap();
    assert!(matches!(
        pool.flush_local(),
        Err(PoolError::OutcomeUnknown { .. })
    ));
    assert_eq!(*clean_attempts.lock().unwrap(), 1);
    assert!(pool.is_faulted());
    let published = pool.report(false).unwrap();
    assert_eq!(published.head_seq, old_head + 1);
    assert_eq!(
        physical_backing_sizes(&roots, _id),
        (before_shards, before_parity),
        "StageCleanBefore must leave backing intact until recovery completes"
    );
    let logs: Vec<_> = roots
        .iter()
        .map(|root| fs::read(root.join(LOG_NAME)).unwrap())
        .collect();
    assert_eq!(logs[0], logs[1]);
    drop(pool);

    let stage = rusqlite::Connection::open(meta.join(super::stage::DB_NAME)).unwrap();
    let queued: u64 = stage
        .query_row("SELECT COUNT(*) FROM v5_deletes", [], |row| row.get(0))
        .unwrap();
    assert_eq!(queued, 1);
    drop(stage);

    let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    assert_backing_reclaimed(&roots, _id);
    assert!(matches!(pool.stat_path("victim"), Err(PoolError::NotFound)));
    assert_eq!(pool.report(false).unwrap().head_seq, old_head + 1);
    let after = pool
        .create("after-reopen", NodeKind::File, 0, false)
        .unwrap();
    pool.write_at(after.id, 0, &data).unwrap();
    pool.sync_usb(after.id).unwrap();
    read(&pool, after.id, &data);
}

#[test]
fn durable_images_from_io_boundaries() {
    use Failure::*;
    let cases = [2, 3, 8].into_iter().flat_map(|members| {
        [CacheMode::WriteThrough, CacheMode::WriteBack]
            .into_iter()
            .flat_map(move |mode| {
                [
                    CompressionCodec::None,
                    CompressionCodec::Lz4,
                    CompressionCodec::Zstd,
                ]
                .into_iter()
                .flat_map(move |codec| {
                    [false, true]
                        .into_iter()
                        .map(move |mask| (members, mode, codec, mask))
                })
            })
    });
    for (member_count, mode, codec, mask) in cases {
        for failure in [
            DataWrite,
            DataSync,
            DataSyncResponseLoss,
            ParityWrite,
            ParitySync,
            BothTorn,
            LeftOnly,
            RightOnly,
            BothLogsUnsynced,
            LogSyncResponse,
            IndexBefore,
            IndexAfter,
            StageCleanBefore,
        ] {
            if mode == CacheMode::WriteThrough && matches!(failure, StageCleanBefore) {
                continue;
            }
            let temp = tempfile::tempdir().unwrap();
            let roots: Vec<_> = (0..member_count)
                .map(|id| temp.path().join(format!("member-{id}")))
                .collect();
            let meta = temp.path().join("meta");
            PoolEngine::init(
                &roots,
                PoolInitOptions {
                    format: PoolFormat::V5,
                    cache_mode: mode,
                    raid_mode: RaidMode::Raid5,
                    stripe_size: 4096,
                    meta_dir: Some(meta.clone()),
                    compression: codec,
                    payload_mask: mask,
                    reserve_percent: 0,
                    destage_grace_secs: 3600,
                    allow_shared_device_for_test: true,
                    ..Default::default()
                },
            )
            .unwrap();
            eprintln!("fault fixture members={member_count} cache={mode:?} codec={codec:?} fault={failure:?}");
            let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
            let roots: Vec<_> = pool.member_roots().values().cloned().collect();
            let id = pool.create("file", NodeKind::File, 0, false).unwrap().id;
            let a = [vec![0x11; 4096], vec![0x22; 4096]].concat();
            let b = [vec![0x44; 4096], vec![0x88; 4096]].concat();
            pool.write_at(id, 0, &a).unwrap();
            pool.sync_usb(id).unwrap();
            let old = pool.report(false).unwrap().head_seq;
            let mut initial = Snapshot::new();
            for root in &roots {
                snapshots(root, &mut initial);
            }
            let persisted = Arc::new(Mutex::new(initial.clone()));
            let events = Arc::new(Mutex::new(Vec::new()));
            *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new({
                let persisted = Arc::clone(&persisted);
                let events = Arc::clone(&events);
                move |event| {
                    let fault = failure.fault(event.target, event.point, event.member);
                    events
                        .lock()
                        .unwrap()
                        .push((event.target, event.point, event.member));
                    if event.point == Point::Sync
                        && !matches!(fault, Some(Fault::Before | Fault::Prefix(_)))
                    {
                        let path = event.path.expect("filesystem sync path");
                        let data = fs::read(path).unwrap();
                        assert_eq!(data.len() as u64, event.offset + event.len as u64);
                        persisted.lock().unwrap().insert(path.to_path_buf(), data);
                    }
                    fault
                }
            }));
            let error = pool
                .write_at(id, 0, &b)
                .and_then(|_| pool.sync_usb(id))
                .unwrap_err();
            let pre = matches!(
                failure,
                DataWrite | DataSync | DataSyncResponseLoss | ParityWrite | ParitySync
            );
            match &error {
                PoolError::NotCommitted(_) if pre => {}
                PoolError::OutcomeUnknown { .. } if !pre => {}
                _ => panic!("{failure:?} returned {error}"),
            }
            let observed = events.lock().unwrap();
            assert_eq!(
                observed
                    .iter()
                    .filter(|event| event.0 == Target::Log && event.1 == Point::Write)
                    .count(),
                if pre { 0 } else { 2 }
            );
            if !pre {
                let first_log = observed
                    .iter()
                    .position(|event| event.0 == Target::Log)
                    .unwrap();
                assert!(observed[..first_log]
                    .iter()
                    .any(|event| *event == (Target::Data, Point::Sync, event.2)));
                assert!(observed[..first_log]
                    .iter()
                    .any(|event| *event == (Target::Parity, Point::Sync, event.2)));
                assert!(observed[first_log..]
                    .iter()
                    .all(|event| !matches!(event.0, Target::Data | Target::Parity)));
            }
            drop(observed);
            let fault = pool.last_fault().expect("publication fault");
            let flight = pool.io_flight_snapshot();
            assert!(flight.fault_reason.is_some());
            if let Some(member) = fault.member_id {
                assert!(flight.events.iter().any(|event| {
                    event.member_id == member as usize && event.phase == IoTracePhase::Error
                }));
                assert!(fault
                    .reason
                    .contains("injected v5 publication interruption"));
            } else {
                assert!(matches!(
                    failure,
                    IndexBefore | IndexAfter | StageCleanBefore
                ));
            }
            assert_eq!(fault.reason.contains("outcome is unknown"), !pre);
            drop(pool);
            let latest = !pre && !matches!(failure, BothTorn);
            let durable = persisted.lock().unwrap().clone();
            let mut visible = Snapshot::new();
            for root in &roots {
                snapshots(root, &mut visible);
            }
            for (label, retained, expected) in [
                (
                    "durable",
                    &durable,
                    latest && !matches!(failure, BothLogsUnsynced),
                ),
                ("visible", &visible, latest),
            ] {
                let copy: Vec<_> = (0..member_count)
                    .map(|id| temp.path().join(label).join(format!("member-{id}")))
                    .collect();
                for (root, copy) in roots.iter().zip(&copy) {
                    for (path, data) in retained.iter().filter(|(path, _)| path.starts_with(root)) {
                        let destination = copy.join(path.strip_prefix(root).unwrap());
                        fs::create_dir_all(destination.parent().unwrap()).unwrap();
                        fs::write(destination, data).unwrap();
                    }
                    fs::create_dir_all(copy.join("data")).unwrap();
                }
                let usb = V5Pool::open(
                    &copy,
                    PoolOpenOptions {
                        meta_dir_override: Some(temp.path().join(format!("fresh-{label}"))),
                        ..Default::default()
                    },
                    true,
                )
                .unwrap();
                eprintln!("restoring {label}, expected new head: {expected}");
                read(&usb, id, if expected { &b } else { &a });
                let report = usb.report(true).unwrap();
                assert_eq!(report.head_seq, old + u64::from(expected));
                assert_eq!(report.lost_bytes, 0);
            }
            let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
            if let PoolError::OutcomeUnknown { tx_id, .. } = error {
                assert_eq!(
                    pool.transaction_seq(tx_id).unwrap(),
                    latest.then_some(old + 1)
                );
            }
            if mode == CacheMode::WriteBack {
                read(&pool, id, &b);
                assert_eq!(pool.pending_stripes().unwrap(), if latest { 0 } else { 2 });
                pool.sync_usb(id).unwrap();
            }
            assert_eq!(
                pool.report(false).unwrap().head_seq,
                old + u64::from(latest || mode == CacheMode::WriteBack)
            );
            assert_eq!(
                fs::read(roots[0].join(LOG_NAME)).unwrap(),
                fs::read(roots[1].join(LOG_NAME)).unwrap()
            );
        }
    }
}

#[test]
fn late_sync_keeps_the_members_locked_after_deadline() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let temp = tempfile::tempdir().unwrap();
    let roots = vec![temp.path().join("zero"), temp.path().join("one")];
    let meta = temp.path().join("meta");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            format: PoolFormat::V5,
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteThrough,
            stripe_size: 4096,
            reserve_percent: 0,
            meta_dir: Some(meta),
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = V5Pool::open(
        &roots,
        PoolOpenOptions {
            member_io_timeout_override: Some(Duration::from_millis(150)),
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let id = pool.create("file", NodeKind::File, 0, false).unwrap().id;
    let (entered, at_sync) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event.target == Target::Data && event.point == Point::Sync {
            entered.send(event.member.unwrap()).unwrap();
            gate.lock().unwrap().recv().unwrap();
        }
        None
    }));
    let result = pool.write_at(id, 0, &[5; 4096]);
    let member = at_sync.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(matches!(result, Err(PoolError::NotCommitted(source))
        if matches!(*source, PoolError::Io(ref io) if io.kind() == std::io::ErrorKind::TimedOut)));
    assert!(pool.is_faulted());
    let fault = pool.last_fault().unwrap();
    assert_eq!(fault.member_id, Some(member));
    assert!(fault.reason.contains("sync"));
    let flight = pool.io_flight_snapshot();
    assert!(flight.fault_reason.is_some());
    assert!(flight
        .in_flight
        .iter()
        .any(|io| io.member_id == member as usize && io.sync));
    assert!(flight.events.iter().any(|event| {
        event.member_id == member as usize && event.phase == IoTracePhase::Timeout
    }));
    pool.shutdown(false).unwrap();
    assert!(V5Pool::open(&roots, PoolOpenOptions::default(), false).is_err());
    release.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match V5Pool::open(&roots, PoolOpenOptions::default(), false) {
            Ok(reopened) => {
                assert_eq!(reopened.stat_id(id).unwrap().size, 0);
                assert_eq!(reopened.report(true).unwrap().head_seq, 1);
                break;
            }
            Err(error) if Instant::now() >= deadline => panic!("late I/O retained locks: {error}"),
            Err(_) => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

#[test]
fn v5_missing_member_fault_reaches_pool_engine_and_diagnostic_log() {
    let temp = tempfile::tempdir().unwrap();
    let roots = vec![temp.path().join("zero"), temp.path().join("one")];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            format: PoolFormat::V5,
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteThrough,
            stripe_size: 4096,
            reserve_percent: 0,
            meta_dir: Some(temp.path().join("meta")),
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let engine = PoolEngine::open(&roots).unwrap();
    let member_roots = engine.member_roots_with_ids();
    let member = member_roots.iter().find(|(id, _)| *id == 1).unwrap();
    engine.set_io_flight_member_labels(BTreeMap::from([(1, "WUP8".into())]));
    engine.create_file("before", 0).unwrap();
    fs::rename(member.1.join("data"), member.1.join("unplugged-data")).unwrap();

    assert!(matches!(
        engine.create_file("after", 0),
        Err(PoolError::NotCommitted(_))
    ));
    assert!(engine.is_faulted());
    let fault = engine.last_fault().unwrap();
    assert_eq!(fault.member_id, Some(1));
    assert!(fault.reason.contains("backing is unavailable (data)"));
    assert!(engine.create_file("retry", 0).is_err());
    assert_eq!(engine.last_fault(), Some(fault));

    let flight = engine.io_flight_snapshot();
    assert!(flight.events.iter().any(|event| {
        event.member_id == 1 && event.phase == IoTracePhase::Error && event.op == "v5_member_check"
    }));
    assert!(flight.events.iter().any(|event| {
        event.member_id == 1 && event.phase == IoTracePhase::Done && event.op == "v5_log"
    }));
    let log = flight.format_text();
    assert!(log.contains("member=1 label=\"WUP8\""));
    assert!(log.contains("member 1 disconnected"));
}

#[test]
fn v5_reclaim_fault_identifies_the_member_after_commit() {
    let temp = tempfile::tempdir().unwrap();
    let (_, _, pool, _, _) = writeback_delete_fixture(temp.path());
    let (member, shard) = pool
        .member_roots()
        .iter()
        .flat_map(|(&member, root)| member_packs(root).map(move |pack| (member, pack)))
        .find(|(_, shard)| shard.is_file())
        .unwrap();
    fs::remove_file(&shard).unwrap();
    fs::create_dir(&shard).unwrap();

    pool.delete_path("victim").unwrap();
    assert!(pool.drain_all().is_err());
    assert!(matches!(pool.stat_path("victim"), Err(PoolError::NotFound)));
    let fault = pool.last_fault().unwrap();
    assert_eq!(fault.member_id, Some(member));
    assert!(fault.reason.contains("invalid v5 shard file"));
    assert!(pool.io_flight_snapshot().events.iter().any(|event| {
        event.member_id == member as usize
            && event.op == "v5_reclaim"
            && event.phase == IoTracePhase::Error
    }));
}

#[test]
fn v5_unlink_does_not_block_the_next_delete_or_its_publication() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    let temp = tempfile::tempdir().unwrap();
    let (roots, _, pool, victim, data) = writeback_delete_fixture(temp.path());
    let next = pool.create("next", NodeKind::File, 0, false).unwrap();
    pool.write_at(next.id, 0, &data).unwrap();
    pool.sync_usb(next.id).unwrap();
    let initial_head = pool.report(false).unwrap().head_seq;
    let (at_unlink, unlink_started) = mpsc::channel();
    let (release, resume) = mpsc::channel::<()>();
    let resume = Mutex::new(resume);
    let paused = AtomicBool::new(false);
    *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event.target == Target::Reclaim && !paused.swap(true, Ordering::Relaxed) {
            at_unlink.send(()).unwrap();
            let _ = resume.lock().unwrap().recv_timeout(Duration::from_secs(20));
        }
        None
    }));

    pool.delete_path("victim").unwrap();
    unlink_started
        .recv_timeout(Duration::from_secs(10))
        .unwrap();
    let client = Arc::clone(&pool);
    let (committed, observed) = mpsc::channel();
    let delete = std::thread::spawn(move || {
        let result = client.delete_path("next").and_then(|()| {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                let head = client.report(false)?.head_seq;
                if head >= initial_head + 2 || std::time::Instant::now() >= deadline {
                    return Ok(head);
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let _ = committed.send(result);
    });
    let published = observed.recv_timeout(Duration::from_secs(10));
    let backing_exists = physical_backing_sizes(&roots, victim)
        .0
        .iter()
        .any(|&len| len > 0);
    let client = Arc::clone(&pool);
    let (flush_done, flushed) = mpsc::channel();
    let flush = std::thread::spawn(move || {
        let _ = flush_done.send(client.flush_local());
    });
    let before_release = flushed.recv_timeout(Duration::from_millis(100));
    drop(release);
    delete.join().unwrap();
    flush.join().unwrap();
    assert_eq!(published.unwrap().unwrap(), initial_head + 2);
    assert!(backing_exists);
    assert!(matches!(
        before_release,
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    flushed
        .recv_timeout(Duration::from_secs(1))
        .unwrap()
        .unwrap();

    assert_backing_reclaimed(&roots, victim);
    assert_backing_reclaimed(&roots, next.id);
    pool.shutdown(true).unwrap();
}

#[test]
fn ordinary_write_keeps_only_the_first_successful_batch_after_interruption() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let temp = tempfile::tempdir().unwrap();
    let roots = vec![
        temp.path().join("first"),
        temp.path().join("second"),
        temp.path().join("third"),
    ];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            format: PoolFormat::V5,
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteThrough,
            stripe_size: 4096,
            reserve_percent: 0,
            meta_dir: Some(temp.path().join("working")),
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    let id = pool
        .create("ordinary", NodeKind::File, 0, false)
        .unwrap()
        .id;
    let completed = AtomicUsize::new(0);
    *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event.point == Point::Apply {
            completed.fetch_add(1, Ordering::Relaxed);
        }
        if event.target == Target::Data
            && event.point == Point::Write
            && completed.load(Ordering::Relaxed) != 0
        {
            Some(Fault::Before)
        } else {
            None
        }
    }));
    let batch = super::writer::BATCH_BYTES;
    let input = [vec![0x33; batch], vec![0x99; 4096]].concat();
    assert!(matches!(
        pool.write_at(id, 0, &input),
        Err(PoolError::NotCommitted(_))
    ));
    drop(pool);
    let usb = V5Pool::open(
        &roots,
        PoolOpenOptions {
            meta_dir_override: Some(temp.path().join("usb-only")),
            ..Default::default()
        },
        true,
    )
    .unwrap();
    assert_eq!(usb.report(true).unwrap().head_seq, 2);
    assert_eq!(usb.stat_id(id).unwrap().size, batch as u64);
    read(&usb, id, &input[..batch]);
}

fn epoch_fixture(
    temp: &Path,
    members: usize,
    stripe_size: usize,
) -> (Vec<PathBuf>, PathBuf, Arc<V5Pool>) {
    let roots = (0..members)
        .map(|id| temp.join(format!("epoch-{id}")))
        .collect::<Vec<_>>();
    let meta = temp.join("meta");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            format: PoolFormat::V5,
            cache_mode: CacheMode::WriteBack,
            raid_mode: RaidMode::Raid5,
            compression: CompressionCodec::None,
            stripe_size,
            reserve_percent: 0,
            meta_dir: Some(meta.clone()),
            destage_grace_secs: 3600,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    let roots = pool.member_roots().values().cloned().collect();
    (roots, meta, pool)
}

fn stream_epoch(pool: &V5Pool, file: u64) {
    assert!(pool.stream_slice(Some(file), false, true).unwrap());
    while pool.stream_slice(Some(file), false, true).unwrap() {}
}

struct SyncGate {
    entered: std::sync::mpsc::Receiver<()>,
    release: Option<std::sync::mpsc::Sender<()>>,
    fast_sync: std::sync::mpsc::Receiver<()>,
}

impl SyncGate {
    fn install(pool: &V5Pool, member: Option<u32>, fail_second_log: bool) -> Self {
        Self::watch(pool, member, fail_second_log, None)
    }

    fn watch(
        pool: &V5Pool,
        member: Option<u32>,
        fail_second_log: bool,
        watched: Option<u64>,
    ) -> Self {
        use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
        let (on_enter, entered) = std::sync::mpsc::channel();
        let (release, permit) = std::sync::mpsc::channel();
        let (on_fast_sync, fast_sync) = std::sync::mpsc::channel();
        let permit = Mutex::new(permit);
        let hit = AtomicBool::new(false);
        *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(move |event| {
            if event.point == Point::Sync
                && matches!(event.target, Target::Data | Target::Parity)
                && member.is_none_or(|id| event.member == Some(id))
                && !hit.swap(true, Relaxed)
            {
                on_enter.send(()).unwrap();
                let _ = permit
                    .lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(15));
            }
            if event.target == Target::Data
                && event.point == Point::Sync
                && event.member != member
                && watched.is_some_and(|last| event.path.and_then(super::storage::pack_id)
                    .is_some_and(|group| group > last))
            {
                let _ = on_fast_sync.send(());
            }
            (fail_second_log
                && event.target == Target::Log
                && event.point == Point::Write
                && event.member == Some(1))
            .then_some(Fault::Before)
        }));
        Self {
            entered,
            release: Some(release),
            fast_sync,
        }
    }

    fn wait(&self) {
        self.entered
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
    }

    fn release(mut self) {
        self.release.take().unwrap().send(()).unwrap();
    }
}

fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !predicate() {
        assert!(
            std::time::Instant::now() < deadline,
            "epoch did not progress"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

#[test]
fn epoch_fast_members_sync_later_data_while_non_log_member_is_paused() {
    // A later epoch must reach fast member disks while the FIFO committer waits
    // on a different member. The replica logs cannot advance across that wait.
    let temp = tempfile::tempdir().unwrap();
    let (roots, _, pool) = epoch_fixture(temp.path(), 8, 4096);
    let a = pool.create("e1", NodeKind::File, 0, false).unwrap().id;
    let b = pool.create("e2", NodeKind::File, 0, false).unwrap().id;
    pool.flush_local().unwrap();
    let before = pool.report(false).unwrap().head_seq;
    let metrics = pool.publication_metrics();
    let log = roots[0].join(LOG_NAME);
    let offset = file_len_or_zero(&log) as usize;
    let e1 = vec![0x62; 4096 * 70];
    let e2 = vec![0x94; 4096 * 74];
    let gate = SyncGate::watch(&pool, Some(5), false, Some(10));
    pool.write_at(a, 0, &e1).unwrap();
    stream_epoch(&pool, a);
    gate.wait();
    pool.write_at(b, 0, &e2).unwrap();
    stream_epoch(&pool, b);
    gate.fast_sync
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();
    wait_until(|| pool.publication_metrics().data_syncs > metrics.data_syncs);
    assert_eq!(pool.publication_metrics().commits, metrics.commits);
    gate.release();
    pool.sync_usb_all().unwrap();
    assert_eq!(pool.report(true).unwrap().head_seq, before + 2);
    let bytes = fs::read(log).unwrap();
    let mut cursor = offset;
    for file_id in [a, b] {
        use super::codec::{self, Body, Operation};
        let header = codec::decode_header(&bytes[cursor..cursor + codec::HEADER_LEN]).unwrap();
        let end = cursor + header.total_len;
        let record = codec::decode(&bytes[cursor..end], pool.storage.mask).unwrap();
        assert!(matches!(record.body, Body::Commit(ops)
            if ops.iter().any(|op| matches!(op, Operation::SetExtents { file_id: id, extents, .. } if *id == file_id && !extents.is_empty()))));
        cursor = end;
    }
    assert_eq!(cursor, bytes.len());
    read(&pool, a, &e1);
    read(&pool, b, &e2);
    pool.shutdown(false).unwrap();
}

#[test]
fn epoch_second_extension_preserves_first_stripe_after_replay() {
    // E2 starts with stripe 0 covered in the planned view while USB still has
    // an empty file. An erroneous ZERO at stripe 0 is visible on USB-only open.
    let temp = tempfile::tempdir().unwrap();
    let (roots, _, pool) = epoch_fixture(temp.path(), 3, 4096);
    let id = pool
        .create("extended", NodeKind::File, 0, false)
        .unwrap()
        .id;
    pool.flush_local().unwrap();
    let gate = SyncGate::install(&pool, None, false);
    pool.write_at(id, 0, &[0x13; 4096]).unwrap();
    stream_epoch(&pool, id);
    gate.wait();
    pool.write_at(id, 4096, &[0x71; 4096]).unwrap();
    stream_epoch(&pool, id);
    gate.release();
    pool.sync_usb_all().unwrap();
    pool.shutdown(false).unwrap();
    drop(pool);
    for meta_dir_override in [None, Some(temp.path().join("usb-only"))] {
        let reopened = V5Pool::open(
            &roots,
            PoolOpenOptions {
                meta_dir_override,
                ..Default::default()
            },
            true,
        )
        .unwrap();
        read(
            &reopened,
            id,
            &[vec![0x13; 4096], vec![0x71; 4096]].concat(),
        );
        assert_eq!(reopened.report(true).unwrap().lost_bytes, 0);
    }
}

#[test]
fn epoch_destructive_requests_wait_before_mutating_local_state() {
    use std::sync::mpsc;
    use std::time::Duration;

    // The victim remains visible and intact while E1 owns it. On reopen each
    // destructive operation must have applied after its staged version settled.
    for action in 0..3 {
        let temp = tempfile::tempdir().unwrap();
        let (roots, _, pool) = epoch_fixture(temp.path(), 3, 4096);
        let victim = pool.create("victim", NodeKind::File, 0, false).unwrap().id;
        let replacement = pool
            .create("replacement", NodeKind::File, 0, false)
            .unwrap()
            .id;
        pool.flush_local().unwrap();
        let gate = SyncGate::install(&pool, None, false);
        pool.write_at(victim, 0, &[0xce; 8192]).unwrap();
        pool.flush_file(victim).unwrap();
        stream_epoch(&pool, victim);
        gate.wait();
        let (done, result) = mpsc::channel();
        let client = Arc::clone(&pool);
        let task = std::thread::spawn(move || {
            let outcome = match action {
                0 => client
                    .set_file_size(victim, 4107)
                    .and_then(|_| client.set_file_size(victim, 8192))
                    .map(|_| ()),
                1 => client.delete_path("victim"),
                _ => client.rename("replacement", "victim", true),
            };
            done.send(outcome).unwrap();
        });
        assert!(matches!(
            result.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert_eq!(pool.stat_path("victim").unwrap().size, 8192);
        gate.release();
        result
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();
        task.join().unwrap();
        pool.shutdown(true).unwrap();
        drop(pool);
        let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
        match action {
            0 => {
                let mut expected = vec![0xce; 4107];
                expected.resize(8192, 0);
                read(&reopened, victim, &expected);
            }
            1 => assert!(matches!(
                reopened.stat_path("victim"),
                Err(PoolError::NotFound)
            )),
            _ => {
                assert_eq!(reopened.stat_path("victim").unwrap().id, replacement);
                assert!(matches!(reopened.stat_id(victim), Err(PoolError::NotFound)));
            }
        }
        reopened.shutdown(false).unwrap();
    }
}

#[test]
fn epoch_one_log_replica_recovers_over_later_orphan_backings() {
    // E2 reaches the backings before E1 gets its single surviving completion.
    // Writable reopen must repair the log and physically remove E2 parity.
    let temp = tempfile::tempdir().unwrap();
    let (roots, _, pool) = epoch_fixture(temp.path(), 8, 4096);
    let first = pool.create("first", NodeKind::File, 0, false).unwrap().id;
    let second = pool.create("second", NodeKind::File, 0, false).unwrap().id;
    pool.flush_local().unwrap();
    let old_head = pool.report(false).unwrap().head_seq;
    let gate = SyncGate::install(&pool, Some(5), true);
    let expected = vec![0x42; 4096 * 70];
    pool.write_at(first, 0, &expected).unwrap();
    stream_epoch(&pool, first);
    gate.wait();
    let first_pack = roots.iter().flat_map(|root| member_packs(root))
        .filter_map(|path| super::storage::pack_id(&path))
        .max().unwrap();
    pool.write_at(second, 0, &vec![0xe1; 4096 * 74]).unwrap();
    stream_epoch(&pool, second);
    wait_until(|| {
        roots.iter().flat_map(|root| member_packs(root))
            .any(|path| super::storage::pack_id(&path).unwrap() > first_pack && file_len_or_zero(&path) > 0)
    });
    gate.release();
    wait_until(|| pool.is_faulted());
    // The committer can still hold an Arc when the fault becomes visible.
    // Drop the pool on this thread so its file handles are closed before reopening.
    let mut closing = Some(pool);
    wait_until(|| match Arc::try_unwrap(closing.take().unwrap()) {
        Ok(pool) => {
            drop(pool);
            true
        }
        Err(pool) => {
            closing = Some(pool);
            false
        }
    });
    let tail = |root: &PathBuf| member_packs(root).map(|path| file_len_or_zero(&path)).sum::<u64>();
    let with_orphans: u64 = roots.iter().map(tail).sum();
    assert!(
        file_len_or_zero(&roots[0].join(LOG_NAME)) > file_len_or_zero(&roots[1].join(LOG_NAME))
    );
    let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
    assert_eq!(reopened.report(true).unwrap().head_seq, old_head + 1);
    assert_eq!(reopened.report(true).unwrap().lost_bytes, 0);
    read(&reopened, first, &expected);
    assert_eq!(reopened.stat_id(second).unwrap().size, 0);
    assert!(roots.iter().map(tail).sum::<u64>() < with_orphans);
    reopened.write_at(second, 0, &[0xfb; 8192]).unwrap();
    reopened.sync_usb(second).unwrap();
    read(&reopened, second, &[0xfb; 8192]);
    reopened.shutdown(false).unwrap();
}

#[test]
fn epoch_checkpoint_reduces_completion_and_shard_sync_frequency() {
    // Compare the same eight-member write and payload with and without
    // explicit 16 MiB barriers. This avoids relying on physical USB timing.
    let temp = tempfile::tempdir().unwrap();
    let mut samples = Vec::new();
    for small in [true, false] {
        let root = temp.path().join(if small { "small" } else { "checkpoint" });
        let (_, _, pool) = epoch_fixture(&root, 8, 64 * 1024);
        let id = pool
            .create("throughput", NodeKind::File, 0, false)
            .unwrap()
            .id;
        pool.flush_local().unwrap();
        let before = pool.publication_metrics();
        let data = vec![0x55; 16 * 1024 * 1024];
        for i in 0..4 {
            pool.write_at(id, (i * data.len()) as u64, &data).unwrap();
            if small {
                stream_epoch(&pool, id);
                wait_until(|| pool.publication_metrics().commits > before.commits + i as u64);
            }
        }
        if !small {
            stream_epoch(&pool, id);
        }
        pool.sync_usb_all().unwrap();
        let after = pool.publication_metrics();
        samples.push((
            after.commits - before.commits,
            after.data_syncs - before.data_syncs,
        ));
        pool.shutdown(false).unwrap();
    }
    assert!(samples[1].0 * 2 <= samples[0].0, "{samples:?}");
    // Each epoch syncs the pack files it writes before publishing the log.
    assert!(samples.iter().all(|sample| sample.1 > 0), "{samples:?}");
}

#[test]
fn interrupted_pack_publication_preserves_committed_frames() {
    for has_committed_frame in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let roots = vec![temp.path().join("member-0")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                format: PoolFormat::V5,
                cache_mode: CacheMode::WriteThrough,
                raid_mode: RaidMode::Raid0,
                stripe_size: 4096,
                compression: CompressionCodec::None,
                meta_dir: Some(temp.path().join("meta")),
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
        let id = pool.create("small", NodeKind::File, 0, false).unwrap().id;
        let committed = vec![0x23; 4096];
        if has_committed_frame {
            pool.write_at(id, 0, &committed).unwrap();
        }
        let head = pool.report(false).unwrap().head_seq;
        *pool.storage.publication.hook.lock().unwrap() = Some(Arc::new(|event| {
            (event.target == Target::Log && event.point == Point::Write).then_some(Fault::Before)
        }));
        let newer = vec![0x42; 4096];
        assert!(matches!(
            pool.write_at(id, 0, &newer),
            Err(PoolError::OutcomeUnknown { .. })
        ));
        let packs: Vec<_> = member_packs(&roots[0]).collect();
        assert_eq!(packs.len(), 1 + usize::from(has_committed_frame));
        assert!(packs.iter().all(|pack| file_len_or_zero(pack) == 4096 + crate::shard_frame::STRIPE_HEADER_LEN as u64));
        drop(pool);

        let reopened = V5Pool::open(&roots, PoolOpenOptions::default(), false).unwrap();
        assert_eq!(reopened.report(true).unwrap().head_seq, head);
        assert_eq!(member_packs(&roots[0]).count(), usize::from(has_committed_frame));
        if has_committed_frame {
            read(&reopened, id, &committed);
        } else {
            assert_eq!(reopened.stat_id(id).unwrap().size, 0);
        }
        reopened.write_at(id, 0, &newer).unwrap();
        read(&reopened, id, &newer);
        reopened.delete_path("small").unwrap();
        assert!(matches!(
            reopened.stat_path("small"),
            Err(PoolError::NotFound)
        ));
        reopened.drain_all().unwrap();
        assert_eq!(member_packs(&roots[0]).count(), 0);
    }
}
