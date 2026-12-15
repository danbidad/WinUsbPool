use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::codec::digest;
use super::publication::{Fault, Point, Target};
use super::{V5Pool, LOG_NAME};
use crate::{
    CacheMode, CompressionCodec, NodeKind, PoolEngine, PoolError, PoolFormat, PoolInitOptions,
    PoolOpenOptions, RaidMode,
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
            entered.send(()).unwrap();
            gate.lock().unwrap().recv().unwrap();
        }
        None
    }));
    let result = pool.write_at(id, 0, &[5; 4096]);
    at_sync.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(matches!(result, Err(PoolError::NotCommitted(source))
        if matches!(*source, PoolError::Io(ref io) if io.kind() == std::io::ErrorKind::TimedOut)));
    assert!(pool.is_faulted());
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
