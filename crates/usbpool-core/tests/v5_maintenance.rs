mod format_v5_support;

use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicBool, Ordering};

use format_v5_support::{Fixture, S, bytes, open, read};
use usbpool_core::commit_v5::{MAINTENANCE_JOURNAL, RecoveryStatus};
use usbpool_core::{CacheMode, CompressionCodec, MemberTarget, PoolEngine, PoolError};

#[test]
fn v5_rebalance_add_and_replace_keep_verified_files() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::Lz4, true);
    let expected = bytes(91, 3 * S + 87);
    let engine = fixture.open();
    engine.create_dir("documents", 0).unwrap();
    let entry = engine.create_file("documents/file", 0).unwrap();
    engine.write_at(entry.id, 0, &expected).unwrap();
    engine.shutdown().unwrap();
    assert!(
        PoolEngine::preflight_rebalance(&fixture.meta, &fixture.roots)
            .unwrap()
            .movable
    );
    PoolEngine::rebalance(&fixture.meta, &fixture.roots, |_| {}).unwrap();

    let fourth = fixture.temp.path().join("fourth");
    let cancel = AtomicBool::new(false);
    assert_eq!(
        PoolEngine::add_v5_member_cancellable(
            &fixture.meta,
            &fixture.roots,
            &fourth,
            true,
            &cancel,
            |_| {},
        )
        .unwrap(),
        3
    );
    let mut roots = fixture.roots.clone();
    roots.push(fourth);
    let replacement = fixture.temp.path().join("replacement");
    PoolEngine::replace_member_with_options(
        &fixture.meta,
        &roots,
        MemberTarget::Id(1),
        &replacement,
        false,
        true,
        &cancel,
        |_| {},
    )
    .unwrap();
    assert!(!roots[1].join("pool.json").exists());
    roots[1] = replacement;

    let replacement = fixture.temp.path().join("replacement-for-missing");
    PoolEngine::replace_member_with_options(
        &fixture.meta,
        &roots[1..],
        MemberTarget::Id(0),
        &replacement,
        false,
        true,
        &cancel,
        |_| {},
    )
    .unwrap();
    roots[0] = replacement;

    for missing in 0..roots.len() {
        let survivors = roots
            .iter()
            .enumerate()
            .filter(|(id, _)| *id != missing)
            .map(|(_, root)| root.clone())
            .collect::<Vec<_>>();
        let engine = open(&survivors, &fixture.meta, true);
        let entry = engine.stat_path("documents/file").unwrap();
        read(&engine, entry.id, &expected);
        assert_eq!(engine.v5_report(true).unwrap().lost_bytes, 0);
        engine.shutdown().unwrap();
    }
}

#[test]
fn v5_replaces_and_removes_log_members_from_a_mixed_width_pool() {
    use usbpool_core::commit_v5::codec::{self, Body, Operation};

    let fixture = Fixture::new(4, CacheMode::WriteThrough, CompressionCodec::None, false);
    let mut roots = fixture.roots.clone();
    let engine = fixture.open();
    let entry = engine.create_file("mixed", 0).unwrap();
    let expected = bytes(63, 6 * S);
    engine.write_at(entry.id, 0, &expected[..3 * S]).unwrap();
    // Independently committed single-stripe writes guarantee narrow groups
    // in the same log as the full-width first batch.
    for offset in (3 * S..6 * S).step_by(S) {
        engine
            .write_at(entry.id, offset as u64, &expected[offset..offset + S])
            .unwrap();
    }
    engine.shutdown().unwrap();
    let logs = format_v5_support::logs(&roots);
    let mut remaining = logs[0].as_slice();
    let mut widths = Vec::new();
    while !remaining.is_empty() {
        let header = codec::decode_header(&remaining[..codec::HEADER_LEN]).unwrap();
        let (frame, next) = remaining.split_at(header.total_len);
        if let Body::Commit(ops) = codec::decode(frame, None).unwrap().body {
            widths.extend(ops.into_iter().filter_map(|op| match op {
                Operation::Group(group) => Some(group.blocks.len()),
                _ => None,
            }));
        }
        remaining = next;
    }
    assert_eq!(widths, [3, 1, 1, 1]);
    assert!(
        PoolEngine::preflight_remove_member(&fixture.meta, &roots, MemberTarget::Id(1))
            .unwrap()
            .movable
    );

    // Replace missing replica 0 with reconstruction from replica 1 and XOR,
    // then remove replica 1 and verify that old member 2 takes the log role.
    let replacement = fixture.temp.path().join("replacement");
    PoolEngine::replace_member_with_options(
        &fixture.meta,
        &roots[1..],
        MemberTarget::Id(0),
        &replacement,
        false,
        true,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    roots[0] = replacement;
    let replaced = open(&roots, &fixture.meta, false);
    read(&replaced, entry.id, &expected);
    assert_eq!(
        replaced.v5_report(true).unwrap().status,
        RecoveryStatus::Complete
    );
    replaced.shutdown().unwrap();
    PoolEngine::remove_member(&fixture.meta, &roots, MemberTarget::Id(1), |_| {}).unwrap();
    roots.remove(1);
    let logs = format_v5_support::logs(&roots);
    assert_eq!(logs[0], logs[1]);
    let removed = open(&roots, &fixture.meta, false);
    read(&removed, entry.id, &expected);
    assert_eq!(
        removed.v5_report(true).unwrap().status,
        RecoveryStatus::Complete
    );
    removed.shutdown().unwrap();
}

#[test]
fn v5_scrub_repairs_a_corrupt_data_frame() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough, CompressionCodec::None, false);
    let expected = bytes(73, S);
    let engine = fixture.open();
    let entry = engine.create_file("file", 0).unwrap();
    engine.write_at(entry.id, 0, &expected).unwrap();
    engine.shutdown().unwrap();
    let shard = format_v5_support::file_packs(&fixture, entry.id)
        .into_iter().find(|path| fs::read(path).unwrap().starts_with(b"U3")).unwrap();
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(shard)
        .unwrap();
    file.seek(SeekFrom::End(-1)).unwrap();
    let mut byte = [0];
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::End(-1)).unwrap();
    file.write_all(&[byte[0] ^ 0xff]).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let engine = fixture.open();
    let report = engine.scrub_with_repair(true).unwrap();
    assert_eq!(report.stripes_repaired, 1);
    assert_eq!(report.v5.unwrap().status, RecoveryStatus::Complete);
    engine.shutdown().unwrap();
    let reopened = fixture.open();
    assert_eq!(
        reopened.v5_report(true).unwrap().status,
        RecoveryStatus::Complete
    );
    read(&reopened, entry.id, &expected);
}

#[test]
fn v5_rebalance_cancels_before_publication_and_resumes_after_interruption() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough, CompressionCodec::None, false);
    let expected = bytes(17, 2 * S);
    let engine = fixture.open();
    let pool_id = engine.manifest().pool_id.clone();
    let entry = engine.create_file("file", 0).unwrap();
    engine.write_at(entry.id, 0, &expected).unwrap();
    engine.shutdown().unwrap();

    let cancel = AtomicBool::new(false);
    let journal = fixture.meta.join(MAINTENANCE_JOURNAL);
    assert!(matches!(
        PoolEngine::rebalance_cancellable(&fixture.meta, &fixture.roots, &cancel, |_| cancel
            .store(true, Ordering::Release),),
        Err(PoolError::Cancelled)
    ));
    assert!(!journal.exists());
    let engine = fixture.open();
    read(&engine, entry.id, &expected);
    engine.shutdown().unwrap();

    // Simulate a failure after the durable journal was published, while marking participants.
    let marker = fixture.roots[0].join(".v5-transition");
    assert!(
        PoolEngine::rebalance(&fixture.meta, &fixture.roots, |_| {
            fs::write(&marker, b"conflicting marker").unwrap();
        })
        .is_err()
    );
    assert!(journal.is_file());
    assert!(PoolEngine::v5_maintenance_participants(&fixture.meta, "other-pool").is_err());
    let participants = PoolEngine::v5_maintenance_participants(&fixture.meta, &pool_id).unwrap();
    assert!(PoolEngine::resume_v5_maintenance(&fixture.meta, &participants[..2]).is_err());
    fs::remove_file(marker).unwrap();
    PoolEngine::resume_v5_maintenance(&fixture.meta, &participants).unwrap();
    assert!(!journal.exists());
    let reopened = fixture.open();
    read(&reopened, reopened.stat_path("file").unwrap().id, &expected);
    assert_eq!(
        reopened.v5_report(true).unwrap().status,
        RecoveryStatus::Complete
    );
}
