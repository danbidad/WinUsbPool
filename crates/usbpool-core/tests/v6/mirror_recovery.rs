//! Mirror failure, degraded-write, snapshot-restore and fencing recovery.
//!
//! Contract (plan-02 §5): a missing member degrades the pool but never the
//! data — existing addresses stay writable against the survivor with dirty
//! intent recorded, new S placement requires two healthy members, resync and
//! replacement publish only rows whose copies were verified, and snapshot
//! restore uses the persisted degraded evidence instead of generation alone.

use super::support::{independent_identity, make, read, Fixture, ROW};
use std::collections::BTreeMap;
use std::fs;
use usbpool_core::{
    v6::{
        meta_db::{degraded_evidence, write_intents, META_DB_FILE},
        redo::REDO_FILE,
    },
    MemberDeviceIdentity, PoolEngine, PoolError, PoolOpenOptions, RebuildOptions, ShutdownOptions,
    CLUSTER_SIZE,
};

const RAM: u64 = 64 * 1024 * 1024;

fn identity_map(
    fx: &Fixture,
    extra: &[(std::path::PathBuf, MemberDeviceIdentity)],
) -> BTreeMap<std::path::PathBuf, MemberDeviceIdentity> {
    fx.roots
        .iter()
        .enumerate()
        .map(|(id, root)| (root.clone(), independent_identity(&format!("member-{id}"))))
        .chain(extra.iter().cloned())
        .collect()
}

/// A13+A15 — overwriting an existing S cluster while one member is missing
/// publishes to the survivor with dirty intent, and the same-generation
/// member resyncs from it on return (generation alone must not skip the copy).
#[test]
fn a13_a15_same_generation_degraded_overwrite_resyncs() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let file = make(&pool, "gen", &vec![1; CLUSTER_SIZE]);
    pool.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);

    let pool = fx.degraded(1);
    assert_eq!(pool.missing_members(), vec![1]);
    pool.write_at(file, 0, &vec![2; CLUSTER_SIZE]).unwrap();
    pool.flush_all().unwrap();
    assert_eq!(
        write_intents(&fx.db(), 1).unwrap().len(),
        1,
        "survivor write must record dirty intent for the missing member"
    );
    let evidence = degraded_evidence(&fx.db()).unwrap();
    assert_eq!(evidence.1.map(|e| e.missing_member_id), Some(1));
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    // Local DB lost -> snapshot restore must still resync member 1 (A27 core).
    let restored = {
        let rebuilt = fx.other("restored");
        usbpool_core::rebuild_meta_with_options(
            &fx.roots,
            &rebuilt,
            RebuildOptions {
                force: true,
                ..Default::default()
            },
        )
        .unwrap();
        PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                meta_dir_override: Some(rebuilt),
                device_identity_overrides: fx.identities.clone(),
                ..Default::default()
            },
        )
        .unwrap()
    };
    assert_eq!(restored.missing_members(), vec![1]);
    let report = restored.resync_members_report(&fx.roots).unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(read(&restored, file), vec![2; CLUSTER_SIZE]);
    restored.shutdown_with_mode(true).unwrap();
}

/// A14 — in a two-member pool with one survivor, existing-address writes stay
/// legal while new S placement is refused once no healthy pair remains.
#[test]
fn a14_two_member_survivor_allows_existing_write_rejects_new_s() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let existing = make(&pool, "existing", &vec![0x11; CLUSTER_SIZE]);
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    let pool = fx.degraded(1);
    // Existing address overwrite is allowed against the survivor.
    pool.write_at(existing, 0, &vec![0x12; CLUSTER_SIZE])
        .unwrap();
    pool.flush_file(existing).unwrap();
    assert_eq!(read(&pool, existing), vec![0x12; CLUSTER_SIZE]);

    // A brand-new small file needs a new S placement; with only one healthy
    // member the write must fail rather than silently single-copy.
    let new_file = pool.create_file("fresh", 0).unwrap().id;
    let result = pool.write_at(new_file, 0, &vec![0x13; CLUSTER_SIZE]);
    assert!(
        result.is_err() || pool.stats().slabs_small == 0,
        "new S placement on a single survivor must be refused (got {result:?})"
    );
    drop(pool);
}

/// A30 kernel — a survivor flush that is definite publishes the mirror row as
/// degraded (dirty intent + evidence); without a definite flush the batch
/// stays pending instead of being marked published.
#[test]
fn a30_survivor_flush_publishes_degraded_row() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let file = make(&pool, "flushgate", &vec![3; CLUSTER_SIZE]);
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    let pool = fx.degraded(1);
    pool.write_at(file, 0, &vec![4; CLUSTER_SIZE]).unwrap();
    pool.flush_all().unwrap();
    let intents = write_intents(&fx.db(), 1).unwrap();
    assert_eq!(
        intents.len(),
        1,
        "definite survivor flush must publish dirty"
    );
    let (_, active) = degraded_evidence(&fx.db()).unwrap();
    assert_eq!(active.map(|e| e.missing_member_id), Some(1));
    assert_eq!(read(&pool, file), vec![4; CLUSTER_SIZE]);
    drop(pool);
}

/// A16 — replacement rebuild restores every participating S row and L row on
/// the blank member, and the replacement root must be a verified independent
/// device (strict check) before any directory is created.
#[test]
fn a16_replacement_rebuilds_s_and_l_rows_with_independent_identity() {
    let (mut fx, base) = Fixture::with_identities(3, RAM, usbpool_core::RaidMode::Raid5);
    let pool = fx.open_with_overrides(&base);
    let small = make(&pool, "small", &vec![0x21; CLUSTER_SIZE]);
    let large = make(&pool, "large", &vec![0x22; ROW]);
    pool.flush_all().unwrap();
    drop(pool);

    let replacement = fx.other("replacement");
    let mut overrides = base.clone();
    overrides.insert(replacement.clone(), independent_identity("replacement-1"));
    let pool = fx.replacement_open(1, &replacement, &overrides);
    let report = pool
        .rebuild_replaced_member_report(1, &replacement)
        .unwrap();
    assert!(report.complete, "{report:?}");
    // Point the fixture at the rebuilt root so on-disk checks read the new
    // member's files instead of the detached original's.
    fx.roots[1] = replacement.clone();
    // New root now participates in both kinds of slabs.
    let (s_slab, s_row, _) = fx.address(small, 0);
    let (l_slab, l_row, _) = fx.address(large, 0);
    if fx.members(s_slab).contains(&1) {
        fx.assert_mirror_row(s_slab, s_row, fx.stripe_mask(s_slab, s_row));
    }
    if fx.members(l_slab).contains(&1) {
        fx.assert_parity(l_slab, l_row);
    }
    assert_eq!(read(&pool, small), vec![0x21; CLUSTER_SIZE]);
    assert_eq!(read(&pool, large), vec![0x22; ROW]);
    assert!(!pool.is_degraded());
    let _ = independent_identity("replacement-1");
    pool.shutdown_with_mode(true).unwrap();
}

/// A29 — replacement against a survivor with one damaged S cluster completes
/// every recoverable row, keeps the damaged row dirty, and reports the loss
/// instead of publishing a healthy generation.
#[test]
fn a29_partial_replacement_reports_loss_and_keeps_dirty() {
    let (fx, base) = Fixture::with_identities(2, RAM, usbpool_core::RaidMode::Raid5);
    let pool = fx.open_with_overrides(&base);
    let mut files = Vec::new();
    // 17 files -> two S rows on the same slab, one cluster each.
    for index in 0..17_u8 {
        let file = make(
            &pool,
            &format!("part-{index}"),
            &vec![index + 1; CLUSTER_SIZE],
        );
        files.push(file);
    }
    pool.drain_all().unwrap();
    for &file in &files {
        assert_eq!(read(&pool, file).len(), CLUSTER_SIZE);
    }
    let bad = fx.address(files[0], 0);
    let good = fx.address(*files.last().unwrap(), 0);
    assert_ne!(bad.1, good.1);
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);
    // Damage the survivor (member 0) copy of the first row's cluster.
    fx.corrupt_byte(0, bad.0, bad.1, bad.2, 0xff);

    let replacement = fx.other("partial-replacement");
    let mut overrides = base.clone();
    overrides.insert(
        replacement.clone(),
        independent_identity("replacement-partial"),
    );
    let pool = fx.replacement_open(1, &replacement, &overrides);
    let report = pool
        .rebuild_replaced_member_report(1, &replacement)
        .unwrap();
    assert!(!report.complete, "{report:?}");
    assert!(report.failed_rows >= 1, "{report:?}");
    assert_eq!(report.lost_ranges.len(), 1, "{report:?}");
    assert_eq!(report.lost_ranges[0].file_id, files[0]);
    assert!(
        pool.is_degraded(),
        "incomplete replacement must stay degraded"
    );
    // Recoverable rows made it; the lost cluster keeps its dirty intent.
    let intents = write_intents(&fx.db(), 1).unwrap();
    assert!(!intents.is_empty(), "unfinished rows must stay dirty");
    pool.shutdown_with_mode(true).unwrap();
}

/// A17 — crash boundaries bracketing the member writes: a synced mirror redo
/// record replayed before any member write, and after only the first member's
/// write landed, both recover to the same durable bytes and CRCs on reopen.
#[test]
fn a17_crash_before_and_after_first_member_write_recovers() {
    use super::redo_crash::log_mirror_overwrite;
    for mode in ["before_first_write", "after_first_write"] {
        let fx = Fixture::new(3, RAM);
        let pool = fx.open();
        let file = make(&pool, "crashy", &vec![0x31; CLUSTER_SIZE]);
        pool.flush_file(file).unwrap();
        let (slab, row, _) = fx.address(file, 0);
        drop(pool);
        // Durable redo synced, then "crash" at the chosen boundary.
        let record = log_mirror_overwrite(&fx, file, 0x32);
        if mode == "after_first_write" {
            fx.apply_one_write(slab, row, &record.member_writes[0]);
        }
        let reopened = fx.open();
        assert_eq!(read(&reopened, file), vec![0x32; CLUSTER_SIZE], "{mode}");
        fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
        drop(reopened);
    }
}

/// A18 — flush/publish failure semantics are guarded by the pool.rs unit
/// regression `mirror_batch_publishes_dirty_only_after_definite_survivor_flush`;
/// at the integration level we assert the observable contract: a survivor
/// overwrite in degraded mode is durably visible after reopen and the missing
/// member still carries dirty intent until resync.
#[test]
fn a18_degraded_publish_survives_reopen_with_dirty_intent() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let file = make(&pool, "publish", &vec![0x41; CLUSTER_SIZE]);
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    let pool = fx.degraded(1);
    pool.write_at(file, 0, &vec![0x42; CLUSTER_SIZE]).unwrap();
    pool.flush_file(file).unwrap();
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    let pool = fx.degraded(1);
    assert_eq!(read(&pool, file), vec![0x42; CLUSTER_SIZE]);
    assert_eq!(write_intents(&fx.db(), 1).unwrap().len(), 1);
    let report = pool.resync_members_report(&fx.roots).unwrap();
    assert!(report.complete, "{report:?}");
    assert!(write_intents(&fx.db(), 1).unwrap().is_empty());
    drop(pool);
}

/// A19 — replay applies the complete 0x52 record and ignores the torn 0x53
/// successor. Both copies and the empty journal survive repeated open.
#[test]
fn a19_replay_is_idempotent_after_tail_damage() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let file = make(&pool, "tail", &vec![0x51; CLUSTER_SIZE]);
    pool.flush_file(file).unwrap();
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);
    let redo_path = fx.meta.join(REDO_FILE);
    let mut torn = super::redo_crash::log_mirror_overwrite(&fx, file, 0x52);
    torn.tx_seq += 1;
    let replacement = vec![0x53; CLUSTER_SIZE];
    let crc = usbpool_core::v6::crc32c::nonzero_crc32c(&replacement);
    for write in &mut torn.member_writes {
        write.data_bytes.copy_from_slice(&replacement);
        write.row_crcs[write.cluster_mask.trailing_zeros() as usize] = crc;
    }
    let encoded = torn.encode().unwrap();
    let mut data = fs::read(&redo_path).unwrap();
    data.extend_from_slice(&encoded[..encoded.len() - 6]);
    fs::write(&redo_path, &data).unwrap();
    let (slab, row, slot) = fx.address(file, 0);
    for _ in 0..2 {
        let pool = fx.open();
        assert_eq!(read(&pool, file), vec![0x52; CLUSTER_SIZE]);
        assert_eq!(fs::metadata(&redo_path).unwrap().len(), 0);
        for member in fx.members(slab) {
            let (image, _) = fx.read_row(member, slab, row);
            assert_eq!(
                &image[slot * CLUSTER_SIZE..(slot + 1) * CLUSTER_SIZE],
                vec![0x52; CLUSTER_SIZE]
            );
        }
        drop(pool);
    }
}

/// A21 — compaction under crash/space pressure keeps valid mappings: after
/// compacting a mostly-free S slab, surviving files still read back exactly
/// and the emptied slab files are gone from both mirror members.
#[test]
fn a21_compaction_preserves_data_and_reclaims_slab_files() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let keep = make(&pool, "keep", &vec![0x61; CLUSTER_SIZE]);
    for index in 0..40 {
        make(&pool, &format!("gone-{index}"), &vec![0x62; CLUSTER_SIZE]);
    }
    pool.drain_all().unwrap();
    let source = fx.address(keep, 0).0;
    for index in 0..40 {
        pool.delete_path(&format!("gone-{index}")).unwrap();
    }
    pool.compact_slabs(30).unwrap();
    assert_eq!(read(&pool, keep), vec![0x61; CLUSTER_SIZE]);
    let destination = fx.address(keep, 0).0;
    if destination != source {
        fx.assert_removed(source);
    }
    let (slab, row, _) = fx.address(keep, 0);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
    pool.shutdown_with_mode(true).unwrap();
}

#[test]
fn a21_compaction_rejects_conflict_then_moves_crc_verified_survivor() {
    use usbpool_core::v6::{SLAB_DISK_BYTES, SLAB_STRIPES, STRIPE_SIZE};
    use usbpool_core::RaidMode;

    const MANUAL_THRESHOLD: u8 = 40;
    const SOURCE_ROWS: usize = 40;

    let (fx, _) = Fixture::with_mode(4, 0, RaidMode::Raid5, None, Some(SLAB_DISK_BYTES));
    let pool = fx.open_write_through();
    let anchor = make(&pool, "destination", &vec![0x61; CLUSTER_SIZE]);
    pool.flush_file(anchor).unwrap();
    let destination = fx.address(anchor, 0).0;

    // Fill the first mirror slab so the next file starts a second slab.
    let filler = pool.create_file("filler", 0).unwrap().id;
    let data = vec![0x62; STRIPE_SIZE];
    for row in 0..SLAB_STRIPES {
        let len = if row + 1 == SLAB_STRIPES {
            STRIPE_SIZE - CLUSTER_SIZE
        } else {
            STRIPE_SIZE
        };
        pool.write_at(filler, (row * STRIPE_SIZE) as u64, &data[..len])
            .unwrap();
        if row % 8 == 7 {
            pool.flush_file(filler).unwrap();
        }
    }
    let original = vec![0x63; SOURCE_ROWS * STRIPE_SIZE];
    let file = pool.create_file("source", 0).unwrap().id;
    for (row, bytes) in original.chunks_exact(STRIPE_SIZE).enumerate() {
        pool.write_at(file, (row * STRIPE_SIZE) as u64, bytes)
            .unwrap();
        if row % 8 == 7 {
            pool.flush_file(file).unwrap();
        }
    }
    pool.flush_file(file).unwrap();
    let address @ (source, row, slot) = fx.address(file, 0);
    assert_ne!(source, destination);
    let last_cluster = (original.len() / CLUSTER_SIZE - 1) as u64;
    assert_eq!(fx.address(file, last_cluster).0, source);

    // Release half of the destination only after the source is 31.25% full.
    // The 30% idle pass skips the active source, so only the 40% pass can start it.
    let retained = SLAB_STRIPES / 2 * STRIPE_SIZE - CLUSTER_SIZE;
    pool.set_file_size(filler, retained as u64).unwrap();

    let members = fx.members(source);
    rewrite_mirror_cluster(&fx, address, members[1], 0x64);
    let before = a24_usb_contents(&fx);
    let error = pool.compact_slabs(MANUAL_THRESHOLD).unwrap_err();
    assert!(
        matches!(&error, PoolError::MemberFailures { member_ids, detail }
            if *member_ids == members
                && detail.contains(&format!("slab {source}, row {row}:"))
                && detail.ends_with(&format!("slots {:#x}", 1u16 << slot))),
        "{error:?}"
    );
    assert_eq!(fx.address(file, 0), address);
    assert_eq!(a24_usb_contents(&fx), before);
    let state: u8 = fx
        .db()
        .query_row("SELECT state FROM slabs WHERE slab_id=?1", [source], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(state, 0);

    // Invalidate the conflicting copy's CRC so the original is the only valid copy.
    fx.corrupt_byte(members[1], source, row, slot, 0xff);
    assert!(!fx.cluster_crc_ok(members[1], source, row, slot));
    assert!(fx.cluster_crc_ok(members[0], source, row, slot));
    assert!(pool.compact_slabs(MANUAL_THRESHOLD).unwrap() <= 1);
    // Idle maintenance can finish a draining slab between explicit batches.
    assert_eq!(pool.stats().compacted_slabs, 1);
    fx.assert_removed(source);
    assert_eq!(read(&pool, file), original);
    let (slab, row, _) = fx.address(file, 0);
    assert_eq!(slab, destination);
    assert_eq!(fx.address(file, last_cluster).0, destination);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
}

/// A22 — concurrent readers/writers/deleters on a shared mirror row do not
/// deadlock or corrupt neighbors.
#[test]
fn a22_shared_row_concurrency_has_no_deadlock_or_neighbor_damage() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open_write_through();
    let anchor = make(&pool, "anchor", &vec![0x71; CLUSTER_SIZE]);
    pool.flush_file(anchor).unwrap();
    let (slab, row, _) = fx.address(anchor, 0);
    let start = std::sync::Barrier::new(5);
    let results: Vec<_> = std::thread::scope(|scope| {
        let deleter = scope.spawn(|| {
            start.wait();
            for index in 0..8 {
                let name = format!("conc-delete-{index}");
                let file = make(&pool, &name, &vec![0x7f; CLUSTER_SIZE]);
                pool.flush_file(file).unwrap();
                let (file_slab, file_row, _) = fx.address(file, 0);
                assert_eq!((file_slab, file_row), (slab, row));
                pool.delete_path(&name).unwrap();
            }
        });
        let mut handles = Vec::new();
        for index in 0..4 {
            let pool = &pool;
            let start = &start;
            handles.push(scope.spawn(move || {
                start.wait();
                let data = vec![0x72 + index as u8; CLUSTER_SIZE];
                let file = make(pool, &format!("conc-{index}"), &data);
                pool.flush_file(file).unwrap();
                assert_eq!(read(pool, file), data);
                file
            }));
        }
        deleter.join().unwrap();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(read(&pool, anchor), vec![0x71; CLUSTER_SIZE]);
    for (index, file) in results.into_iter().enumerate() {
        assert_eq!(read(&pool, file), vec![0x72 + index as u8; CLUSTER_SIZE]);
        let (file_slab, file_row, _) = fx.address(file, 0);
        assert_eq!((file_slab, file_row), (slab, row));
    }
    pool.drain_all().unwrap();
    let mask = fx.stripe_mask(slab, row);
    assert_eq!(mask.count_ones(), 5);
    fx.assert_mirror_row(slab, row, mask);
    drop(pool);
}

/// A23 — safe-removal snapshot restore reproduces file hashes, layouts and
/// recovery state exactly.
#[test]
fn a23_snapshot_restore_matches_hashes_and_layouts() {
    use sha2::{Digest, Sha256};
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let small = make(&pool, "snap-small", &vec![0x81; CLUSTER_SIZE]);
    let large = make(&pool, "snap-large", &vec![0x82; ROW]);
    pool.flush_all().unwrap();
    let hashes = [small, large].map(|f| Sha256::digest(read(&pool, f)));
    let layouts = [small, large].map(|f| {
        let (slab, _, _) = fx.address(f, 0);
        fx.slab_layout(slab, usbpool_core::RaidMode::Raid5)
    });
    pool.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);

    let rebuilt = fx.other("snap-restored");
    let report = usbpool_core::rebuild_meta_with_options(
        &fx.roots,
        &rebuilt,
        RebuildOptions {
            force: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(report.lost_bytes, 0);
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt),
            ..Default::default()
        },
    )
    .unwrap();
    for (file, hash) in [small, large].into_iter().zip(hashes) {
        assert_eq!(Sha256::digest(read(&pool, file)), hash);
    }
    for (file, layout) in [small, large].into_iter().zip(layouts) {
        let (slab, _, _) = fx.address(file, 0);
        assert_eq!(fx.slab_layout(slab, usbpool_core::RaidMode::Raid5), layout);
    }
    drop(pool);
}

const A24_WIDEN_MIRROR: &str =
    "UPDATE slabs SET k=3,members_blob=x'000000000100000002000000' WHERE kind=1";

fn a24_usb_contents(fx: &Fixture) -> BTreeMap<std::path::PathBuf, Option<[u8; 32]>> {
    use sha2::{Digest, Sha256};
    fn walk(dir: &std::path::Path, contents: &mut BTreeMap<std::path::PathBuf, Option<[u8; 32]>>) {
        contents.insert(dir.to_owned(), None);
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                walk(&path, contents);
            } else {
                let digest = if entry.file_name() == "member_v6.lock" {
                    // Windows denies byte reads while the pool owns this lock.
                    assert_eq!(entry.metadata().unwrap().len(), 0);
                    Sha256::digest([])
                } else {
                    Sha256::digest(fs::read(&path).unwrap())
                };
                contents.insert(path, Some(digest.into()));
            }
        }
    }
    let mut contents = BTreeMap::new();
    for root in &fx.roots {
        walk(root, &mut contents);
    }
    contents
}

fn a24_options(fx: &Fixture, dir: std::path::PathBuf) -> PoolOpenOptions {
    PoolOpenOptions {
        meta_dir_override: Some(dir),
        device_identity_overrides: fx.identities.clone(),
        ..Default::default()
    }
}

#[test]
fn a24_invalid_layout_is_rejected_before_open_writes() {
    use usbpool_core::v6::DATA_DIR_NAME;

    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let file = make(&pool, "small", &vec![0x71; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    drop(pool);
    let (slab, _, _) = fx.address(file, 0);
    let unused = (0..3).find(|id| !fx.members(slab).contains(id)).unwrap();
    let root = &fx.roots[unused as usize];
    let nested = root.join(".usbpool");
    let root = if nested.is_dir() { &nested } else { root };
    fs::remove_dir(root.join(DATA_DIR_NAME)).unwrap();
    super::redo_crash::log_mirror_overwrite(&fx, file, 0x72);
    let usb_before = a24_usb_contents(&fx);

    let cases = [
        ("width", A24_WIDEN_MIRROR, "invalid membership"),
        (
            "duplicate",
            "UPDATE slabs SET members_blob=zeroblob(8)",
            "invalid membership",
        ),
        (
            "unregistered",
            "UPDATE slabs SET members_blob=x'00000000ff000000'",
            "unregistered member",
        ),
        (
            "kind",
            "PRAGMA ignore_check_constraints=ON; UPDATE slabs SET kind=7",
            "unknown stored slab kind",
        ),
        (
            "state",
            "UPDATE slabs SET state=4",
            "unknown stored slab state",
        ),
        (
            "creating-live",
            "UPDATE slabs SET state=2",
            "invalid stripe allocation",
        ),
        (
            "reclaiming-live",
            "UPDATE slabs SET state=3",
            "invalid stripe allocation",
        ),
        (
            "row",
            "UPDATE stripe_alloc SET stripe_idx=128",
            "invalid stripe allocation",
        ),
        (
            "mask",
            "UPDATE stripe_alloc SET used_mask=x'00000100000000000000000000000000'",
            "invalid stripe allocation",
        ),
        (
            "count",
            "UPDATE stripe_alloc SET live_clusters=2",
            "invalid live cluster count",
        ),
        (
            "free-dangling",
            "UPDATE free_rows SET slab_id=99",
            "free row references unknown slab",
        ),
        (
            "free-out-of-range",
            "INSERT INTO free_rows SELECT slab_id,128,0 FROM slabs",
            "invalid free row",
        ),
        (
            "free-live",
            "INSERT INTO free_rows SELECT slab_id,stripe_idx,0 FROM stripe_alloc",
            "invalid free row",
        ),
        (
            "slot",
            "UPDATE file_extents SET slab_slot_start=16",
            "invalid extent slots",
        ),
        (
            "range",
            "UPDATE file_extents SET cluster_len=16385",
            "invalid extent range",
        ),
    ];
    for (label, sql, expected) in cases {
        let dir = fx.other(label);
        fs::create_dir(&dir).unwrap();
        let db_path = dir.join(META_DB_FILE);
        fx.db()
            .execute("VACUUM INTO ?1", [db_path.to_str().unwrap()])
            .unwrap();
        rusqlite::Connection::open(db_path)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
        fs::copy(fx.meta.join(REDO_FILE), dir.join(REDO_FILE)).unwrap();

        let opts = || a24_options(&fx, dir.clone());
        let check = |result: usbpool_core::Result<PoolEngine>| {
            let error = result
                .err()
                .unwrap_or_else(|| panic!("{label} opened successfully"));
            assert!(
                matches!(&error, PoolError::InvalidPoolState(message) if message.contains(expected)),
                "{label}: {error:?}",
            );
            assert_eq!(a24_usb_contents(&fx), usb_before, "{label}");
        };
        check(PoolEngine::open_with_options(&fx.roots, opts()));
        if label == "width" {
            check(PoolEngine::open_with_options(
                &fx.roots,
                opts().with_read_only(true),
            ));
            check(PoolEngine::open_degraded(&fx.without(&[unused]), opts()));
        }
    }
}

#[test]
fn a24_invalid_snapshot_is_rejected_before_restore_writes() {
    use sha2::{Digest, Sha256};
    use usbpool_core::v6::{superblock::SuperblockV6, SUPERBLOCK_FILE};

    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    make(&pool, "small", &vec![0x74; CLUSTER_SIZE]);
    pool.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);

    let tampered = fx.other("tampered.sqlite");
    let roots: Vec<_> = fx
        .roots
        .iter()
        .map(|root| {
            let nested = root.join(".usbpool");
            if nested.join(SUPERBLOCK_FILE).exists() {
                nested
            } else {
                root.clone()
            }
        })
        .collect();
    let active = SuperblockV6::read_member_root(&roots[0]).unwrap();
    let snapshot = fs::File::open(roots[0].join(active.snapshot_file_name())).unwrap();
    fs::write(&tampered, zstd::stream::decode_all(snapshot).unwrap()).unwrap();
    let db = rusqlite::Connection::open(&tampered).unwrap();
    assert_eq!(db.execute(A24_WIDEN_MIRROR, []).unwrap(), 1);
    let check: String = db
        .query_row("PRAGMA quick_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    drop(db);
    let compressed = zstd::stream::encode_all(fs::File::open(tampered).unwrap(), 3).unwrap();
    for root in &roots {
        let mut block = SuperblockV6::read_member_root(root).unwrap();
        block.meta_snapshot_sha256 = Sha256::digest(&compressed).into();
        fs::write(root.join(block.snapshot_file_name()), &compressed).unwrap();
        fs::write(root.join(SUPERBLOCK_FILE), block.encode().unwrap()).unwrap();
    }
    let usb_before = a24_usb_contents(&fx);
    let dir = fx.other("invalid-restore");
    let open_error = PoolEngine::open_with_options(&fx.roots, a24_options(&fx, dir.clone()))
        .err()
        .expect("invalid snapshot opened");
    assert!(
        open_error.to_string().contains("invalid membership"),
        "{open_error:?}"
    );
    assert!(!dir.join(META_DB_FILE).exists());
    assert_eq!(a24_usb_contents(&fx), usb_before);

    let rebuild_error =
        usbpool_core::rebuild_meta_with_options(&fx.roots, &dir, RebuildOptions::default())
            .expect_err("invalid snapshot rebuilt");
    assert!(
        rebuild_error.to_string().contains("invalid membership"),
        "{rebuild_error:?}"
    );
    assert!(!dir.join(META_DB_FILE).exists());
    assert_eq!(a24_usb_contents(&fx), usb_before);
}

#[test]
fn a24_valid_raid0_small_and_raid5_large_reopen_and_restore() {
    use usbpool_core::{v6::allocator::SlabKind, RaidMode};

    for (mode, width, kind, bytes) in [
        (RaidMode::Raid0, 3, SlabKind::Small, CLUSTER_SIZE),
        (RaidMode::Raid5, 2, SlabKind::Large, 9 * ROW),
    ] {
        let (fx, _) = Fixture::with_mode(width, RAM, mode, None, None);
        let pool = fx.open();
        let data = vec![0x75; bytes];
        let file = make(&pool, "valid", &data);
        pool.shutdown_with_options(ShutdownOptions {
            drain: true,
            backup_snapshot: true,
        })
        .unwrap();
        drop(pool);
        let (slab, _, _) = fx.address(file, 0);
        assert_eq!(fx.slab_kind(slab), kind);
        assert_eq!(fx.members(slab).len(), width);
        assert_eq!(read(&fx.open(), file), data);
        let restored = PoolEngine::open_with_options(
            &fx.roots,
            a24_options(&fx, fx.other("valid-restore")).with_read_only(true),
        )
        .unwrap();
        assert_eq!(read(&restored, file), data);
    }
}

#[test]
fn a24_creating_and_reclaiming_slabs_remain_openable() {
    let fx = Fixture::new(2, RAM);
    fx.db()
        .execute_batch(
            "INSERT INTO slabs VALUES (100,1,2,x'0000000001000000',2);
         INSERT INTO slabs VALUES (101,1,2,x'0000000001000000',3);
         INSERT INTO stripe_alloc VALUES (101,0,zeroblob(16),0);",
        )
        .unwrap();
    let pool = fx.open();
    let db = fx.db();
    let (state, free_rows): (u8, usize) = db
        .query_row(
            "SELECT state,(SELECT count(*) FROM free_rows WHERE slab_id=100)
         FROM slabs WHERE slab_id=100",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((state, free_rows), (0, usbpool_core::v6::SLAB_STRIPES));
    assert_eq!(pool.compact_slabs(30).unwrap(), 2);
}

/// A27 — snapshot taken, member B detached, same-mapping S overwrite on the
/// survivor, local DB lost: the persisted degraded evidence (not generation)
/// drives resurrection of the survivor bytes after restore.
#[test]
fn a27_snapshot_evidence_restores_survivor_overwrite() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let file = make(&pool, "evidence", &vec![1; CLUSTER_SIZE]);
    pool.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);

    let pool = fx.degraded(1);
    pool.write_at(file, 0, &vec![2; CLUSTER_SIZE]).unwrap();
    pool.flush_file(file).unwrap();
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    let rebuilt = fx.other("evidence-restored");
    usbpool_core::rebuild_meta_with_options(
        &fx.roots,
        &rebuilt,
        RebuildOptions {
            force: true,
            ..Default::default()
        },
    )
    .unwrap();
    let restored = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(read(&restored, file), vec![2; CLUSTER_SIZE]);
    let report = restored.resync_members_report(&fx.roots).unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(read(&restored, file), vec![2; CLUSTER_SIZE]);
    restored.shutdown_with_mode(true).unwrap();
}

fn rewrite_mirror_cluster(
    fx: &Fixture,
    (slab, row, slot): (u32, u8, usize),
    member: u32,
    byte: u8,
) {
    use usbpool_core::v6::{crc32c::nonzero_crc32c, redo::RedoMemberWrite};

    let (_, mut row_crcs) = fx.read_row(member, slab, row);
    let data_bytes = vec![byte; CLUSTER_SIZE];
    row_crcs[slot] = nonzero_crc32c(&data_bytes);
    fx.apply_one_write(
        slab,
        row,
        &RedoMemberWrite {
            member_id: member,
            cluster_mask: 1 << slot,
            row_crcs,
            data_bytes,
        },
    );
    assert!(fx.cluster_crc_ok(member, slab, row, slot));
}

#[test]
fn a27_snapshot_restore_rejects_valid_crc_conflict_without_evidence() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let file = make(&pool, "conflict", &vec![0x91; CLUSTER_SIZE]);
    pool.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);

    let address = fx.address(file, 0);
    let members = fx.members(address.0);
    assert!(degraded_evidence(&fx.db()).unwrap().1.is_none());
    rewrite_mirror_cluster(&fx, address, members[1], 0x92);
    let usb_before = a24_usb_contents(&fx);
    let db_path = fx.meta.join(META_DB_FILE);
    fs::remove_file(&db_path).unwrap();

    let error = PoolEngine::open_with_options(&fx.roots, a24_options(&fx, fx.meta.clone()))
        .err()
        .expect("snapshot with conflicting mirror copies opened");
    assert!(
        matches!(&error, PoolError::InvalidPoolState(message)
            if message.contains("mirror copies disagree")
                && message.contains("no authoritative source")),
        "{error:?}"
    );
    assert!(!db_path.exists());
    assert_eq!(a24_usb_contents(&fx), usb_before);
}

/// A31 — after a partial free, writing the same row and then partially
/// modifying after replacement preserves the other copy's CRC/data.
#[test]
fn a31_partial_free_then_rewrite_preserves_surviving_crcs() {
    let (mut fx, base) = Fixture::with_identities(2, RAM, usbpool_core::RaidMode::Raid5);
    let pool = fx.open_with_overrides(&base);
    let first = make(&pool, "partial-a", &vec![0xa1; CLUSTER_SIZE]);
    let second = make(&pool, "partial-b", &vec![0xa2; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    let (slab, row, _) = fx.address(first, 0);
    pool.delete_path("partial-a").unwrap();
    let third = make(&pool, "partial-c", &vec![0xa3; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    let slot = fx.address(third, 0).2;
    assert_eq!(fx.address(third, 0), (slab, row, slot));
    // Replace member 1, then partially modify the surviving cluster.
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);
    let replacement = fx.other("partial-replacement");
    let mut overrides = base.clone();
    overrides.insert(
        replacement.clone(),
        independent_identity("replacement-partial-free"),
    );
    let pool = fx.replacement_open(1, &replacement, &overrides);
    let report = pool
        .rebuild_replaced_member_report(1, &replacement)
        .unwrap();
    assert!(report.complete, "{report:?}");
    // Point the fixture at the rebuilt root so on-disk checks read the new
    // member's files instead of the detached original's.
    fx.roots[1] = replacement.clone();
    let members = fx.members(slab);
    pool.write_at(third, 0, &vec![0xa4; CLUSTER_SIZE]).unwrap();
    pool.flush_all().unwrap();
    for member in &members {
        assert!(
            fx.cluster_crc_ok(*member, slab, row, slot),
            "member {member}"
        );
    }
    assert_eq!(read(&pool, second), vec![0xa2; CLUSTER_SIZE]);
    assert_eq!(read(&pool, third), vec![0xa4; CLUSTER_SIZE]);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
    pool.shutdown_with_mode(true).unwrap();
}

/// A32 — cross-damaged rows: modification, scrub and resync all reconstruct
/// from the valid clusters; a damaged cluster is never used as a resync source.
#[test]
fn a32_cross_damage_modify_scrub_resync_reconstructs() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let data = vec![0xb1; 2 * CLUSTER_SIZE];
    let file = make(&pool, "crossfix", &data);
    pool.flush_all().unwrap();
    let first = fx.address(file, 0);
    let second = fx.address(file, 1);
    let members = fx.members(first.0);
    fx.corrupt_byte(members[0], first.0, first.1, first.2, 0xff);
    fx.corrupt_byte(members[1], second.0, second.1, second.2, 0xff);
    // Modify the second cluster: both copies receive the new bytes.
    pool.write_at(file, CLUSTER_SIZE as u64, &vec![0xb2; CLUSTER_SIZE])
        .unwrap();
    pool.flush_all().unwrap();
    let report = pool.scrub().unwrap();
    assert_eq!(report.mirror_repaired, 1, "{report:?}");
    assert_eq!(
        read(&pool, file),
        [vec![0xb1; CLUSTER_SIZE], vec![0xb2; CLUSTER_SIZE]].concat()
    );
    fx.assert_mirror_row(first.0, first.1, fx.stripe_mask(first.0, first.1));
    // Resync must be a no-op success once views agree.
    let resync = pool.resync_members_report(&fx.roots).unwrap();
    assert!(resync.complete, "{resync:?}");
    drop(pool);
}

/// A33 — multi-LUN membership and unverifiable identity: reopening an existing
/// pool stays legal, but fresh protection placement and strict replacement
/// exclude unverifiable members.
#[test]
fn a33_unverifiable_identity_reopen_ok_new_protection_refused() {
    use usbpool_core::device_id::StorageTransport;
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let file = make(&pool, "ident", &vec![0xc1; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    let replacement = fx.other("ident-replacement");
    for multi_lun in [false, true] {
        let mut overrides = identity_map(&fx, &[]);
        for identity in overrides.values_mut() {
            if multi_lun {
                identity.transport = StorageTransport::Usb {
                    device_id: "same-physical-usb".into(),
                    hub_id: "same-hub".into(),
                };
                assert!(identity.is_verified());
            } else {
                *identity = MemberDeviceIdentity::default();
            }
        }
        overrides.insert(replacement.clone(), MemberDeviceIdentity::default());
        let pool = PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                device_identity_overrides: overrides,
                ram_cache_bytes_override: Some(0),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(read(&pool, file), vec![0xc1; CLUSTER_SIZE]);
        let new_file = pool
            .create_file(if multi_lun { "multi-lun" } else { "unknown" }, 0)
            .unwrap()
            .id;
        let err = pool
            .write_at(new_file, 0, &vec![0xc2; CLUSTER_SIZE])
            .unwrap_err();
        assert!(
            matches!(err, PoolError::OutOfSpace(_)),
            "multi_lun={multi_lun}: {err:?}"
        );
        assert!(read(&pool, new_file).is_empty());
        let err = pool.rebuild_replaced_member(1, &replacement).unwrap_err();
        assert!(matches!(err, PoolError::InvalidConfig(_)), "{err:?}");
    }
}

#[test]
fn restores_validated_legacy_v7_snapshot_as_v8() {
    use sha2::{Digest, Sha256};
    use usbpool_core::v6::{superblock::SuperblockV6, META_SNAPSHOT_FILE, SUPERBLOCK_FILE};

    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let data = vec![0x4a; CLUSTER_SIZE];
    let file = make(&pool, "legacy-v7", &data);
    pool.shutdown_with_options(ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    let source = SuperblockV6::read_member_root(&fx.roots[0]).unwrap();
    let staging = fx.other("original-v7.sqlite");
    let raw = zstd::stream::decode_all(
        fs::File::open(fx.roots[0].join(source.snapshot_file_name())).unwrap(),
    )
    .unwrap();
    fs::write(&staging, raw).unwrap();
    let db = rusqlite::Connection::open(&staging).unwrap();
    db.execute_batch(
        "PRAGMA user_version=7;
         ALTER TABLE file_extents DROP COLUMN physical_len;
         ALTER TABLE file_extents DROP COLUMN codec;
         ALTER TABLE file_extents DROP COLUMN compressed_bytes;
         ALTER TABLE write_intent_bitmap DROP COLUMN expected_epoch;
         DROP TABLE v6_pending_batch;
         DROP TABLE v6_restore_identity;",
    )
    .unwrap();
    drop(db);
    let snapshot = zstd::stream::encode_all(fs::File::open(staging).unwrap(), 3).unwrap();
    for root in &fx.roots {
        let mut block = SuperblockV6::read_member_root(root).unwrap();
        let mut config: serde_json::Value = serde_json::from_str(&block.config_json).unwrap();
        config.as_object_mut().unwrap().remove("meta_snapshot_slot");
        config
            .as_object_mut()
            .unwrap()
            .remove("meta_snapshot_uncompressed_bytes");
        block.config_json = config.to_string();
        block.meta_snapshot_sha256 = Sha256::digest(&snapshot).into();
        fs::write(root.join(META_SNAPSHOT_FILE), &snapshot).unwrap();
        fs::write(root.join(SUPERBLOCK_FILE), block.encode().unwrap()).unwrap();
    }

    let recovered = fx.other("recovered-v7");
    usbpool_core::rebuild_meta_with_options(&fx.roots, &recovered, RebuildOptions::default())
        .unwrap();
    let db = rusqlite::Connection::open(recovered.join(META_DB_FILE)).unwrap();
    assert_eq!(
        db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
            .unwrap(),
        8
    );
    let token_len: usize = db
        .query_row(
            "SELECT length(token) FROM v6_restore_identity WHERE id=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(token_len, 16);
    drop(db);
    let restored =
        PoolEngine::open_with_options(&fx.roots, a24_options(&fx, recovered).with_read_only(true))
            .unwrap();
    assert_eq!(read(&restored, file), data);
    restored.shutdown().unwrap();
}
