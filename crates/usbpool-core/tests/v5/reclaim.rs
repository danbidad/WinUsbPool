use std::fs;
use std::path::PathBuf;

use crate::support::{bytes, file_packs, image, open, pack_paths, read, Fixture, S};
use usbpool_core::v5::{RecoveryStatus, VerificationState};
use usbpool_core::{CacheMode, CompressionCodec, PoolEngine, PoolError};

struct SeededFiles {
    deleted_id: u64,
    overwritten_id: u64,
    preserved_id: u64,
    deleted_bytes: Vec<u8>,
    overwritten_bytes: Vec<u8>,
    preserved_bytes: Vec<u8>,
}

fn open_with_delete_options(fixture: &Fixture) -> PoolEngine {
    // S1-5 migration: group_delete_sync removed in S1-1; batched deletes are
    // always group-published by the v5 engine. batch_file_deletes=true keeps
    // the exact delete visibility contract this suite verifies.
    let mut options = crate::support::options(&fixture.meta);
    options.batch_file_deletes = true;
    PoolEngine::open_with_options(&fixture.roots, options).unwrap()
}

fn seed_files(pool: &PoolEngine) -> SeededFiles {
    let deleted = pool.create_file("deleted.bin", 0).unwrap();
    let overwritten = pool.create_file("overwritten.bin", 0).unwrap();
    let preserved = pool.create_file("preserved.bin", 0).unwrap();

    let deleted_bytes = bytes(0x101, S * 3 + 23);
    assert_eq!(
        pool.write_at(deleted.id, 0, &deleted_bytes).unwrap(),
        deleted_bytes.len()
    );
    pool.sync_usb(deleted.id).unwrap();

    let mut overwritten_bytes = bytes(0x202, S * 4 + 47);
    assert_eq!(
        pool.write_at(overwritten.id, 0, &overwritten_bytes)
            .unwrap(),
        overwritten_bytes.len()
    );
    let patch = bytes(0x303, 71);
    let patch_start = S + 29;
    assert_eq!(
        pool.write_at(overwritten.id, patch_start as u64, &patch)
            .unwrap(),
        patch.len()
    );
    overwritten_bytes[patch_start..patch_start + patch.len()].copy_from_slice(&patch);
    pool.sync_usb(overwritten.id).unwrap();

    let preserved_bytes = bytes(0x404, S + 11);
    assert_eq!(
        pool.write_at(preserved.id, 0, &preserved_bytes).unwrap(),
        preserved_bytes.len()
    );
    pool.sync_usb(preserved.id).unwrap();

    SeededFiles {
        deleted_id: deleted.id,
        overwritten_id: overwritten.id,
        preserved_id: preserved.id,
        deleted_bytes,
        overwritten_bytes,
        preserved_bytes,
    }
}

fn assert_retired_packs_absent(paths: &[PathBuf]) {
    for path in paths {
        assert!(!path.exists(), "retired pack remains: {}", path.display());
    }
}

fn assert_remaining_files(pool: &PoolEngine, files: &SeededFiles) {
    assert_remaining_file_data(pool, files);
    let report = pool.v5_report(true).unwrap();
    assert_eq!(report.status, RecoveryStatus::Complete);
    assert_eq!(report.verification_state, VerificationState::Verified);
    assert_eq!(report.lost_bytes, 0);
}

fn assert_remaining_file_data(pool: &PoolEngine, files: &SeededFiles) {
    read(pool, files.overwritten_id, &files.overwritten_bytes);
    read(pool, files.preserved_id, &files.preserved_bytes);
    assert!(matches!(
        pool.stat_id(files.deleted_id),
        Err(PoolError::NotFound)
    ));
}

fn assert_seeded_files(pool: &PoolEngine, files: &SeededFiles) {
    read(pool, files.deleted_id, &files.deleted_bytes);
    read(pool, files.overwritten_id, &files.overwritten_bytes);
    read(pool, files.preserved_id, &files.preserved_bytes);
    let report = pool.v5_report(true).unwrap();
    assert_eq!(report.status, RecoveryStatus::Complete);
    assert_eq!(report.verification_state, VerificationState::Verified);
    assert_eq!(report.lost_bytes, 0);
}

#[test]
fn v5_epoch_packs_survive_partial_group_deletion_and_are_reclaimed_after_last_group() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, true);
    let pool = open_with_delete_options(&fixture);
    let first = pool.create_file("first.bin", 0).unwrap();
    let second = pool.create_file("second.bin", 0).unwrap();
    let first_data = bytes(0x101, 2 * S);
    let second_data = bytes(0x202, 2 * S);
    let before = pool.v5_publication_metrics().unwrap();
    pool.write_at(first.id, 0, &first_data).unwrap();
    pool.write_at(second.id, 0, &second_data).unwrap();
    pool.drain_all().unwrap();

    let db = rusqlite::Connection::open(fixture.meta.join("commit-v5.db")).unwrap();
    let layout: (u64, u64) = db
        .query_row(
            "SELECT COUNT(DISTINCT group_id), COUNT(DISTINCT pack_id) FROM blocks",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(layout, (2, 1));
    drop(db);
    let after = pool.v5_publication_metrics().unwrap();
    assert_eq!(
        (after.data_syncs - before.data_syncs) + (after.parity_syncs - before.parity_syncs),
        3
    );
    let packs = file_packs(&fixture, first.id);
    assert_eq!(packs.len(), 3);
    assert_eq!(packs, file_packs(&fixture, second.id));
    for root in &fixture.roots {
        assert_eq!(pack_paths(root).len(), 1);
    }
    read(&pool, first.id, &first_data);
    read(&pool, second.id, &second_data);
    assert_eq!(pool.v5_report(true).unwrap().lost_bytes, 0);

    pool.delete_path("first.bin").unwrap();
    pool.drain_all().unwrap();
    assert!(packs.iter().all(|path| path.is_file()));
    pool.shutdown().unwrap();
    drop(pool);

    let mut recovered_stripes = 0;
    for missing in 0..fixture.roots.len() {
        let available = fixture
            .roots
            .iter()
            .enumerate()
            .filter(|(member, _)| *member != missing)
            .map(|(_, root)| root.clone())
            .collect::<Vec<_>>();
        let degraded = open(
            &available,
            &fixture.temp.path().join(format!("missing-{missing}")),
            true,
        );
        assert!(matches!(degraded.stat_id(first.id), Err(PoolError::NotFound)));
        let report = degraded.v5_report(true).unwrap();
        assert_eq!(report.lost_bytes, 0);
        recovered_stripes += report.recovered_stripes;
        read(&degraded, second.id, &second_data);
    }
    assert!(recovered_stripes > 0);

    let recovered = open(
        &fixture.roots,
        &fixture.temp.path().join("shared-pack-replay"),
        false,
    );
    assert!(packs.iter().all(|path| path.is_file()));
    read(&recovered, second.id, &second_data);
    recovered.delete_path("second.bin").unwrap();
    recovered.drain_all().unwrap();
    assert_retired_packs_absent(&packs);
    recovered.shutdown().unwrap();
}

// Contract from the v5 reclaim request (2026-12-15): after a file with
// committed data is deleted, its per-file shards must be removed while other
// files, including a partial-stripe overwrite, remain readable locally and
// from a fresh USB-only replay. This protects live extents from being reclaimed
// with the deleted file's storage.
#[test]
fn v5_delete_reclaims_dead_groups_and_preserves_usb_data() {
    for cache in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        let fixture = Fixture::new(3, cache, CompressionCodec::None, false);
        let pool = open_with_delete_options(&fixture);
        let files = seed_files(&pool);

        let unrelated = fixture.roots[0].join("unrelated-user-file.txt");
        fs::write(&unrelated, b"outside the pool namespace").unwrap();
        let paths = file_packs(&fixture, files.deleted_id);
        assert!(!paths.is_empty());
        let before_delete = if cache == CacheMode::WriteThrough {
            let roots = image(&fixture, "before-delete");
            let stale_shards = paths.iter().map(|target| {
                let (index, rel) = fixture.roots.iter().enumerate()
                    .find_map(|(index, active)| target.strip_prefix(active).ok().map(|rel| (index, rel)))
                    .unwrap();
                (roots[index].join(rel), target.clone())
            }).collect::<Vec<_>>();
            Some(stale_shards)
        } else {
            None
        };

        pool.delete_path("deleted.bin").unwrap();
        // WriteBack batches the delete because both options are enabled above;
        // flush_all publishes it before checking physical shard reclamation.
        pool.flush_all().unwrap();
        assert_retired_packs_absent(&paths);
        assert!(
            unrelated.exists(),
            "deleting a pool file removed an unrelated file"
        );
        assert_remaining_files(&pool, &files);
        pool.shutdown().unwrap();
        drop(pool);

        // A fresh metadata directory proves this read comes from the member
        // completion logs and shard data, without the original local index.
        let usb = open(
            &fixture.roots,
            &fixture.temp.path().join("usb-only-delete-replay"),
            true,
        );
        assert_remaining_files(&usb, &files);
        assert_retired_packs_absent(&paths);
        assert!(unrelated.exists());
        drop(usb);

        // RAID5 must still reconstruct a data stripe when one member is absent;
        // validate each missing-member position with independent USB-only state.
        for missing in 0..fixture.roots.len() {
            let available_roots = fixture
                .roots
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != missing)
                .map(|(_, root)| root.clone())
                .collect::<Vec<_>>();
            let degraded = open(
                &available_roots,
                &fixture
                    .temp
                    .path()
                    .join(format!("usb-one-missing-{missing}")),
                true,
            );
            let report = degraded.v5_report(true).unwrap();
            assert_eq!(report.status, RecoveryStatus::Degraded);
            assert_eq!(report.missing_members.len(), 1);
            assert_eq!(report.verification_state, VerificationState::Verified);
            assert_eq!(report.lost_bytes, 0);
            assert_remaining_file_data(&degraded, &files);
            drop(degraded);
        }

        if let Some(stale_shards) = before_delete {
            // Model interruption after the delete record reached USB but before
            // every old shard was removed: restore the pre-delete shard bytes,
            // then verify writable replay idempotently reclaims them on reopen.
            for (source, target) in &stale_shards {
                fs::create_dir_all(target.parent().unwrap()).unwrap();
                fs::copy(source, target).unwrap();
            }
            assert!(stale_shards.iter().any(|(_, target)| target.exists()));
            let recovered = open(
                &fixture.roots,
                &fixture.temp.path().join("reclaim-recovery-meta"),
                false,
            );
            for (_, target) in &stale_shards {
                assert!(
                    !target.exists(),
                    "reopen did not reclaim {}",
                    target.display()
                );
            }
            assert_remaining_files(&recovered, &files);
            recovered.shutdown().unwrap();
        }
    }
}

// Contract from the v5 format request (2026-12-15): formatting removes all
// pool files and trims each member's parity file to zero. The same pool must
// accept new data afterward and replay it on reopen; an unrelated member-root
// file outside the managed data directory remains untouched.
#[test]
fn v5_format_reclaims_groups_and_allows_rewrite_and_reopen() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false);
    let pool = open_with_delete_options(&fixture);
    let files = seed_files(&pool);
    let pool_id = pool.manifest().pool_id.clone();
    let unrelated = fixture.roots[0].join("unrelated-user-file.txt");
    fs::write(&unrelated, b"keep across logical format").unwrap();
    assert_seeded_files(&pool, &files);
    pool.shutdown().unwrap();
    drop(pool);

    PoolEngine::format_contents(
        &fixture.roots,
        &pool_id,
        crate::support::options(&fixture.meta),
    )
    .unwrap();

    assert!(
        unrelated.exists(),
        "logical format removed an unrelated file"
    );
    assert!(fixture.roots.iter().all(|root| pack_paths(root).is_empty()));

    let pool = fixture.open();
    assert!(pool.list_dir("").unwrap().is_empty());
    assert_remaining_files_empty(&pool);
    let rewritten = bytes(0x505, S * 3 + 61);
    let node = pool.create_file("after-format.bin", 0).unwrap();
    assert_eq!(
        pool.write_at(node.id, 0, &rewritten).unwrap(),
        rewritten.len()
    );
    pool.sync_usb(node.id).unwrap();
    pool.shutdown().unwrap();
    drop(pool);

    let reopened = fixture.open();
    read(&reopened, node.id, &rewritten);
    assert_eq!(
        reopened.v5_report(true).unwrap().status,
        RecoveryStatus::Complete
    );
    reopened.shutdown().unwrap();
    drop(reopened);

    let usb = open(
        &fixture.roots,
        &fixture.temp.path().join("usb-only-after-format"),
        true,
    );
    read(&usb, node.id, &rewritten);
    assert_eq!(
        usb.v5_report(true).unwrap().status,
        RecoveryStatus::Complete
    );
    assert!(unrelated.exists());
}

fn assert_remaining_files_empty(pool: &PoolEngine) {
    let report = pool.v5_report(true).unwrap();
    assert_eq!(report.status, RecoveryStatus::Complete);
    assert_eq!(report.verification_state, VerificationState::Verified);
    assert_eq!(report.lost_bytes, 0);
}

#[test]
fn v5_bulk_delete_reclaims_groups_on_flush_and_shutdown() {
    use std::time::{Duration, Instant};

    const FILES: usize = 300;
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false);
    let mut options = crate::support::options(&fixture.meta);
    options.batch_file_deletes = true;
    let pool = PoolEngine::open_with_options(&fixture.roots, options).unwrap();
    let survivor_data = bytes(0x606, 320 * 1024);
    let survivor = pool.create_file("keep.bin", 0).unwrap();
    pool.write_at(survivor.id, 0, &survivor_data).unwrap();
    pool.drain_all().unwrap();

    let bytes_by_member = || fixture.roots.iter().map(|root| {
        pack_paths(root).iter().map(|path| fs::metadata(path).unwrap().len()).sum::<u64>()
    }).collect::<Vec<_>>();
    let before = bytes_by_member();
    let data = bytes(0x707, 320 * 1024);
    let files = (0..FILES)
        .map(|i| {
            let path = format!("delete-{i:03}.bin");
            let file = pool.create_file(&path, 0).unwrap();
            assert_eq!(pool.write_at(file.id, 0, &data).unwrap(), data.len());
            (path, file.id)
        })
        .collect::<Vec<_>>();
    pool.drain_all().unwrap();
    let packs = files.iter().map(|(_, id)| {
        let packs = file_packs(&fixture, *id);
        assert!(!packs.is_empty());
        packs
    }).collect::<Vec<_>>();
    let first_half_packs = packs[..FILES / 2]
        .iter()
        .flatten()
        .collect::<std::collections::BTreeSet<_>>();
    for (begin, end) in [(FILES / 2, FILES), (0, FILES / 2)] {
        let started = Instant::now();
        for (path, _) in files[begin..end].iter().rev() {
            pool.delete_path(path).unwrap();
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "bulk delete stalled"
        );
        if end == FILES {
            pool.flush_all().unwrap();
            for path in packs[begin..end].iter().flatten() {
                assert_eq!(
                    path.is_file(),
                    first_half_packs.contains(path),
                    "{}",
                    path.display()
                );
            }
        } else {
            pool.shutdown().unwrap();
            for paths in &packs {
                assert_retired_packs_absent(paths);
            }
        }
    }
    assert_eq!(bytes_by_member(), before);
    drop(pool);

    let reopened = open(
        &fixture.roots,
        &fixture.temp.path().join("bulk-delete-usb-replay"),
        true,
    );
    let entries = reopened.list_dir("").unwrap();
    assert!(entries.iter().any(|entry| entry.id == survivor.id));
    assert!(entries
        .iter()
        .all(|entry| !entry.name.starts_with("delete-")));
    read(&reopened, survivor.id, &survivor_data);
    assert_eq!(
        reopened.v5_report(true).unwrap().status,
        RecoveryStatus::Complete
    );
}
