// Contract: this module is the v5 crash/torn-tail/fork suite migrated from format_v5_crash.rs.
use std::fs;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::support::{bytes, copy, hash, image, logs, open, options, read, Fixture, S};
use usbpool_core::v5::codec::{self, Body, Operation};
use usbpool_core::v5::{RecoveryStatus, ReplicaStatus, LOG_NAME};
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolError, RebuildOptions,
};

fn append(path: &Path, bytes: &[u8]) {
    let mut out = fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(path)
        .unwrap();
    out.write_all(bytes).unwrap();
    out.sync_all().unwrap();
}

fn set_byte(path: &Path, offset: u64) {
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[0xff]).unwrap();
    file.sync_all().unwrap();
}

fn verify(
    roots: &[PathBuf],
    target: &Path,
    expected: &[u8],
    id: u64,
    seq: u64,
    head: &str,
) -> usbpool_core::v5::VerificationReport {
    let verification = rebuild_meta_from_members(roots, target, false)
        .unwrap()
        .v5
        .unwrap();
    assert_eq!(verification.head_seq, seq);
    assert_eq!(&verification.head_hash, head);
    assert_eq!(verification.lost_bytes, 0);
    let pool = open(roots, target, true);
    assert_eq!(pool.stat_path("committed.bin").unwrap().id, id);
    assert_eq!(pool.stat_id(id).unwrap().size, expected.len() as u64);
    read(&pool, id, expected);
    assert_eq!(rebuild_after_close(pool, roots, target), verification);
    println!(
        "head={seq} hash={head} bytes={} sha256={}",
        expected.len(),
        hash(expected)
    );
    verification
}

fn rebuild_after_close(
    pool: PoolEngine,
    roots: &[PathBuf],
    path: &Path,
) -> usbpool_core::v5::VerificationReport {
    drop(pool);
    rebuild_meta_from_members(roots, path, false)
        .unwrap()
        .v5
        .unwrap()
}

#[test]
fn unpublished_frames_and_torn_log_keep_a_then_one_missing_member_keeps_b() {
    for (members, cache, compression, mask) in [
        (2, CacheMode::WriteThrough, CompressionCodec::None, false),
        (3, CacheMode::WriteBack, CompressionCodec::Lz4, true),
        (8, CacheMode::WriteThrough, CompressionCodec::Zstd, false),
    ] {
        let fixture = Fixture::new(members, cache, compression, mask);
        let pool = fixture.open();
        let id = pool.create_file("committed.bin", 0x20).unwrap().id;
        let a = bytes(0xdecaf, 8 * S);
        pool.write_at(id, 0, &a).unwrap();
        pool.sync_usb(id).unwrap();
        let a_head = pool.v5_report(false).unwrap();
        let mask = pool
            .manifest()
            .payload_mask_key
            .as_deref()
            .map(usbpool_core::PayloadMask::from_hex)
            .transpose()
            .unwrap();
        pool.shutdown().unwrap();
        let a_roots = image(&fixture, "a");
        let a_logs = logs(&a_roots);
        let mut b = a.clone();
        b[2 * S..3 * S].iter_mut().for_each(|byte| *byte ^= 0x55);
        b[3 * S..4 * S].iter_mut().for_each(|byte| *byte ^= 0xaa);
        let mut hybrid = a.clone();
        hybrid[2 * S..3 * S].copy_from_slice(&b[2 * S..3 * S]);
        assert_ne!(hash(&hybrid), hash(&a));
        assert_ne!(hash(&hybrid), hash(&b));
        let pool = fixture.open();
        pool.write_at(id, (2 * S) as u64, &b[2 * S..4 * S]).unwrap();
        pool.sync_usb(id).unwrap();
        let b_head = pool.v5_report(false).unwrap();
        assert_eq!(b_head.head_seq, a_head.head_seq + 1);
        pool.shutdown().unwrap();
        let b_logs = logs(&fixture.roots);
        let record = &b_logs[0][a_logs[0].len()..];
        let parsed = codec::decode(record, mask).unwrap();
        let Body::Commit(ops) = parsed.body else {
            panic!("expected COMMIT");
        };
        let first = ops
            .iter()
            .find_map(|op| match op {
                Operation::Group(group) => group.blocks.first(),
                _ => None,
            })
            .unwrap();
        let member = first.member_id as usize;
        let new_frame = first.payload_offset as usize - 44;
        let shard = crate::support::pack_path(&fixture.roots[member], first.pack_id);
        let bytes = fs::read(shard).unwrap();
        let destination = crate::support::pack_path(&a_roots[member], first.pack_id);
        fs::create_dir_all(destination.parent().unwrap()).unwrap();
        assert_eq!(
            destination.metadata().map_or(0, |meta| meta.len()),
            new_frame as u64
        );
        append(
            &destination,
            &bytes[new_frame..first.payload_offset as usize + first.stored_len as usize],
        );
        for omit in 0..=members {
            let roots: Vec<_> = a_roots
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != omit)
                .map(|(_, p)| p.clone())
                .collect();
            verify(
                &roots,
                &fixture.temp.path().join(format!("unpublished-{omit}")),
                &a,
                id,
                a_head.head_seq,
                &a_head.head_hash,
            );
        }
        for (new, old) in fixture.roots.iter().zip(&a_roots) {
            copy(&new.join("data"), &old.join("data"));
        }
        verify(
            &a_roots,
            &fixture.temp.path().join("stable-data-no-log"),
            &a,
            id,
            a_head.head_seq,
            &a_head.head_hash,
        );
        for root in a_roots.iter().take(2) {
            append(&root.join(LOG_NAME), &record[..record.len() - 5]);
        }
        let report = verify(
            &a_roots,
            &fixture.temp.path().join("torn"),
            &a,
            id,
            a_head.head_seq,
            &a_head.head_hash,
        );
        assert_eq!(
            report.replica_status,
            [ReplicaStatus::TornTail, ReplicaStatus::TornTail]
        );
        assert!(report.uncertain_tail);
        let repaired = open(&a_roots, &fixture.temp.path().join("repaired"), false);
        assert!(!repaired.is_read_only());
        assert_eq!(logs(&a_roots), a_logs);
        repaired.shutdown().unwrap();
        // Writable recovery removes unlogged group packs. Restore the durable
        // frames before publishing their completion on just one replica.
        for (new, old) in fixture.roots.iter().zip(&a_roots) {
            copy(&new.join("data"), &old.join("data"));
        }
        append(&a_roots[0].join(LOG_NAME), record);
        verify(
            &a_roots,
            &fixture.temp.path().join("one-log"),
            &b,
            id,
            b_head.head_seq,
            &b_head.head_hash,
        );
        let one_lost = verify(
            &a_roots[1..],
            &fixture.temp.path().join("one-log-lost"),
            &a,
            id,
            a_head.head_seq,
            &a_head.head_hash,
        );
        assert!(one_lost.uncertain_tail);
        for missing in 0..members {
            let roots: Vec<_> = fixture
                .roots
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != missing)
                .map(|(_, p)| p.clone())
                .collect();
            assert_eq!(
                verify(
                    &roots,
                    &fixture.temp.path().join(format!("committed-{missing}")),
                    &b,
                    id,
                    b_head.head_seq,
                    &b_head.head_hash
                )
                .status,
                RecoveryStatus::Degraded
            );
        }
        assert!(matches!(
            PoolEngine::open_with_options(&a_roots[1..], options(&fixture.meta)),
            Err(PoolError::StaleOrForked)
        ));
    }
}

#[test]
fn preserves_old_xor_inputs_and_reports_latest_loss_without_fallback() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough, CompressionCodec::None, false);
    let pool = fixture.open();
    let id = pool.create_file("committed.bin", 0).unwrap().id;
    let a = bytes(7, S * 2);
    pool.write_at(id, 0, &a).unwrap();
    let a_logs = logs(&fixture.roots);
    let mut b = a.clone();
    b[..S].fill(0x37);
    pool.write_at(id, 0, &b[..S]).unwrap();
    let head = pool.v5_report(false).unwrap();
    pool.shutdown().unwrap();
    let mut offset = 0;
    let mut groups = Vec::new();
    while offset < a_logs[0].len() {
        let header = codec::decode_header(&a_logs[0][offset..offset + codec::HEADER_LEN]).unwrap();
        let bytes = &a_logs[0][offset..offset + header.total_len];
        if let Body::Commit(ops) = codec::decode(bytes, None).unwrap().body {
            groups.extend(ops.into_iter().filter_map(|op| match op {
                Operation::Group(g) => Some(g),
                _ => None,
            }));
        }
        offset += header.total_len;
    }
    let group = &groups[0];
    let shard1 =
        crate::support::pack_path(&fixture.roots[group.blocks[1].member_id as usize], group.blocks[1].pack_id);
    set_byte(&shard1, group.blocks[1].payload_offset - 44);
    assert_eq!(
        verify(
            &fixture.roots,
            &fixture.temp.path().join("recover-old"),
            &b,
            id,
            head.head_seq,
            &head.head_hash
        )
        .recovered_stripes,
        1
    );
    let shard0 =
        crate::support::pack_path(&fixture.roots[group.blocks[0].member_id as usize], group.blocks[0].pack_id);
    set_byte(&shard0, group.blocks[0].payload_offset - 44);
    let report = usbpool_core::rebuild_meta_with_options(
        &fixture.roots,
        &fixture.temp.path().join("loss"),
        RebuildOptions {
            dry_run: true,
            force: false,
        },
    )
    .unwrap()
    .v5
    .unwrap();
    assert_eq!(report.status, RecoveryStatus::Incomplete);
    assert_eq!(report.head_seq, head.head_seq);
    assert_eq!(report.lost_bytes, S as u64);
    assert_eq!(report.lost_ranges[0].offset, S as u64);
    assert!(!fixture.temp.path().join("loss").exists());
    let pool = open(
        &fixture.roots,
        &fixture.temp.path().join("verify-loss"),
        true,
    );
    let mut actual = vec![0; S];
    pool.read_at(id, 0, &mut actual).unwrap();
    assert_eq!(actual, b[..S]);
    assert!(pool.read_at(id, S as u64, &mut actual).is_err());
}

#[test]
fn crash_child_entry() {
    let Some(control) = std::env::var_os("WUP_V5_CRASH_CHILD") else {
        return;
    };
    let control = PathBuf::from(control);
    let roots = [
        control.join("member-0"),
        control.join("member-1"),
        control.join("member-2"),
    ];
    let pool = open(&roots, &control.join("local"), false);
    let id = pool.stat_path("committed.bin").unwrap().id;
    let data = bytes(111, 8 * S);
    pool.write_at(id, 0, &data).unwrap();
    pool.sync_usb(id).unwrap();
    let replacement = bytes(222, 8 * S);
    let handle = pool
        .begin_import(
            "committed.bin",
            replacement.len() as u64,
            codec::digest(&replacement),
            true,
        )
        .unwrap();
    pool.append_import(handle, &replacement).unwrap();
    fs::write(
        control.join("child-ready"),
        pool.v5_report(false).unwrap().head_seq.to_string(),
    )
    .unwrap();
    loop {
        std::thread::park();
    }
}

#[test]
fn process_termination_before_import_publish_keeps_previous_complete_file() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::Lz4, true);
    let pool = fixture.open();
    let id = pool.create_file("committed.bin", 0).unwrap().id;
    pool.shutdown().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        // Contract: the child entry lives at crash::crash_child_entry in the
        // integrated v5 binary (module path changed by S1-5).
        .args(["--exact", "crash::crash_child_entry", "--nocapture"])
        .env("WUP_V5_CRASH_CHILD", fixture.temp.path())
        .spawn()
        .unwrap();
    let ready = fixture.temp.path().join("child-ready");
    let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "child ended before checkpoint"
        );
        if std::time::Instant::now() >= end {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child did not reach checkpoint");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let fresh = fixture.temp.path().join("after-kill");
    let result = rebuild_meta_from_members(&fixture.roots, &fresh, false)
        .unwrap()
        .v5
        .unwrap();
    assert_eq!(result.hidden_imports, 1);
    let pool = open(&fixture.roots, &fresh, true);
    assert_eq!(pool.stat_path("committed.bin").unwrap().id, id);
    let expected = bytes(111, 8 * S);
    read(&pool, id, &expected);
    println!(
        "killed before publish: head={} head_hash={} sha256={}",
        result.head_seq,
        result.head_hash,
        hash(&expected)
    );
}
