//! W6 C9/C16 power-loss counterexamples with compressed CUs and COW batches.
//!
//! These drive the real `mirror_crash_hooks::crash` points
//! (`move-before-publish`, `move-published`, `cow-before-publish`,
//! `cow-abort-before-truncate`, `cow-abort-after-truncate`) through the
//! child-process harness (`mirror_crash_child` in `tests/mod.rs`). The
//! parent asserts post-recovery invariants: data intact, no double-free
//! (`DbStats::cached == DbStats::oracle`), batch resolved, redo truncated.

use super::*;

fn crash_journal(fx: &Fixture) -> PathBuf {
    fx.dir.path().join("local").join(crate::v6::redo::REDO_FILE)
}

fn crash_run(fx: &Fixture, point: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "v6::pool::tests::mirror_crash_child",
            "--nocapture",
        ])
        .env("USBPOOL_TEST_MIRROR_CRASH_POINT", point)
        .env("USBPOOL_TEST_MIRROR_CRASH_ROOT", fx.dir.path())
        .env(
            "USBPOOL_TEST_MIRROR_CRASH_MEMBERS",
            fx.members.len().to_string(),
        )
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(86),
        "{point}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn pending_batch_count(pool: &V6Pool) -> u64 {
    pool.with(|s| {
        Ok(s.db
            .connection()
            .query_row("SELECT count(*) FROM v6_pending_batch", [], |row| row.get(0))?)
    })
    .unwrap()
}

fn redo_len(fx: &Fixture) -> u64 {
    fs::metadata(crash_journal(fx)).unwrap().len()
}

/// Seed a 2-member mirror pool whose `moving` file holds one compressed CU
/// (16 logical clusters in a single physical slot) on its own Small slab,
/// with a second Small slab free as the compaction destination. The
/// compressed CU is planted directly via `encode_cu` + `commit_row` (the
/// `seed_cu_with_slots` pattern from `write_drain.rs` cow_tests) because a
/// plain `write_at` on this fixture never schedules async compression.
fn compression_crash_seed() -> (Fixture, u64, u64, Address) {
    let fx = Fixture::with_member_count(2);
    let pool = fx.init();
    // Destination slab: force state=1 (draining) like mirror_crash_a21 so
    // the allocator places `moving` on a different slab.
    let first = make(&pool, "crash-data");
    pool.write_at(first, 0, &vec![0x51; CLUSTER_SIZE]).unwrap();
    pool.flush_all().unwrap();
    let destination = address(&pool, first, 0);
    pool.with(|s| {
        s.commit(|tx| {
            tx.execute(
                "UPDATE slabs SET state=1 WHERE slab_id=?1",
                [destination.slab],
            )?;
            Ok(())
        })
    })
    .unwrap();
    let moved = make(&pool, "moving");
    let data = vec![0x62; 16 * CLUSTER_SIZE];
    // Plant one compressed CU in a single physical slot.
    let (meta, stored) =
        crate::v6::compression::encode_cu(CompressionCodec::Lz4, &data)
            .unwrap()
            .unwrap();
    assert_eq!(meta.physical_len, 1);
    pool.with(|s| {
        let mut allocator = s.allocator()?;
        let slot = match allocator.allocate_clusters(crate::v6::allocator::SlabKind::Small, 1) {
            Ok(slot) => slot,
            Err(PoolError::OutOfSpace(_)) => {
                s.create_slab(&mut allocator, crate::v6::allocator::SlabKind::Small)?;
                allocator.allocate_clusters(crate::v6::allocator::SlabKind::Small, 1)?
            }
            Err(error) => return Err(error),
        };
        let addr = Address {
            slab: slot.slab_id,
            row: slot.stripe_idx,
            slot: slot.cluster_mask.trailing_zeros() as u8,
        };
        let slab = s.slab(addr.slab)?;
        let changes = stored
            .chunks_exact(CLUSTER_SIZE)
            .enumerate()
            .map(|(index, chunk)| (addr.slot + index as u8, chunk.to_vec()))
            .collect::<Vec<_>>();
        let (kind, writes) = s.prepare_row_with(
            &slab,
            addr.row,
            &changes,
            crate::v6::degraded::RowPreparation::Read,
            RedoKind::Rmw,
        )?;
        let mut publish = Publish::default();
        publish.mappings.push(ExtentMapping {
            file_id: moved,
            logical_cluster: 0,
            address: addr,
            cluster_len: meta.cluster_len,
            physical_len: meta.physical_len,
            codec: meta.codec,
            compressed_bytes: meta.compressed_bytes,
        });
        publish.extend = Some((moved, data.len() as u64, now_ns()));
        s.commit_row(addr.slab, addr.row, kind, writes, publish)
    })
    .unwrap();
    let source = address(&pool, moved, 0);
    let runs = pool
        .with(|s| meta_db::extents(s.db.connection(), moved))
        .unwrap();
    assert!(
        runs.iter().any(|run| run.is_compressed()),
        "seed must hold a compressed CU: {runs:?}"
    );
    pool.with(|s| {
        s.commit(|tx| {
            tx.execute(
                "UPDATE slabs SET state=0 WHERE slab_id=?1",
                [destination.slab],
            )?;
            Ok(())
        })
    })
    .unwrap();
    pool.shutdown(false).unwrap();
    (fx, first, moved, source)
}

fn oracle_matches(pool: &V6Pool) {
    pool.with(|s| {
        let conn = s.db.connection();
        assert_eq!(
            space::DbStats::cached(conn)?,
            space::DbStats::oracle(conn)?,
            "DbStats cached must equal oracle after recovery"
        );
        Ok(())
    })
    .unwrap();
}

/// Expected bytes of `moving` after the child's zero_range(20 KiB..200 KiB).
fn expected_after_zero() -> Vec<u8> {
    let mut expected = vec![0x62; 16 * CLUSTER_SIZE];
    expected[20 * 1024..200 * 1024].fill(0);
    expected
}

/// C9 (plan-W6 §2.2): compressed-CU compaction interrupted at
/// `move-before-publish` / `move-published`. After reopen + resume there
/// must be no double-free, `stripe_alloc` must stay consistent, and
/// `DbStats::cached == DbStats::oracle`.
#[test]
fn compression_c9_crash_during_compaction_move_recovers_consistently() {
    for point in ["move-before-publish", "move-published"] {
        let (fx, first, moved, source) = compression_crash_seed();
        // Child runs compact_slabs(30): move-before-publish crashes after
        // S3 USB writes but before publish; move-published crashes after
        // publish but before reclaim. Both must exit 86.
        crash_run(&fx, point);
        let pool = fx.open("local", None);
        // Resume compaction to completion.
        pool.compact_slabs(30).unwrap();
        fx.assert_removed(source.slab);
        assert_eq!(read(&pool, first), vec![0x51; CLUSTER_SIZE], "{point}");
        assert_eq!(read(&pool, moved), vec![0x62; 16 * CLUSTER_SIZE], "{point}");
        // No double-free: cached stats must match the SQL oracle exactly,
        // and a second compaction pass must be a no-op (source already gone).
        oracle_matches(&pool);
        assert_eq!(pool.compact_slabs(30).unwrap(), 0, "{point}");
        oracle_matches(&pool);
        pool.shutdown(false).unwrap();
    }
}

/// C16 (plan-W6 §2.2): crash at `cow-before-publish` (S3 done, S4 not yet
/// committed inside `commit_cow_clusters`). The batch has exactly one
/// destination row (all survivors share one Small row), so seqs.len() == 1
/// and redo holds the full batch: recovery republishes it exactly once.
/// Survivors must match the zero_range effect byte for byte.
#[test]
fn compression_c16_cow_before_publish_replays_batch_once() {
    let (fx, first, moved, _source) = compression_crash_seed();
    crash_run(&fx, "cow-before-publish");
    // S3 done, S4 not committed: batch row and redo must still be present.
    assert_ne!(redo_len(&fx), 0, "S3 redo must survive the crash");
    let pool = fx.open("local", None);
    assert_eq!(pending_batch_count(&pool), 0, "recovery must publish the batch");
    assert_eq!(read(&pool, moved), expected_after_zero());
    assert_eq!(read(&pool, first), vec![0x51; CLUSTER_SIZE]);
    oracle_matches(&pool);
    assert_eq!(redo_len(&fx), 0, "redo must truncate after publish");
    // Idempotent reopen: second open must see the same published state.
    pool.shutdown(false).unwrap();
    let pool = fx.open("local", None);
    assert_eq!(read(&pool, moved), expected_after_zero());
    oracle_matches(&pool);
    pool.shutdown(false).unwrap();
}

/// C16 (plan-W6 §2.2): tail-missing batch recovery crashes twice —
/// `cow-abort-before-truncate` (batch converted to Aborting, redo not yet
/// cut) and `cow-abort-after-truncate` (redo cut, batch row still present).
/// The final reopen must finish the abort: batch deleted, redo empty,
/// general replay must not re-apply the batch, surviving data exact.
#[test]
fn compression_c16_cow_abort_double_crash_finishes_abort() {
    let (fx, first, moved, _source) = compression_crash_seed();
    // Phase 1: child plants a tail-missing batch (2 seqs, 1 redo record)
    // and exits 86 via panic after planting (its recovery never runs).
    crash_run(&fx, "cow-replay-abort");
    assert_ne!(redo_len(&fx), 0, "planted batch record must be in redo");
    // Phase 2: child reopens; replay converts the batch to Aborting and
    // crashes before the redo cut.
    crash_run(&fx, "cow-abort-before-truncate");
    // Phase 3: child reopens; finish_aborting_batch cuts redo, then
    // crashes before deleting the batch row.
    crash_run(&fx, "cow-abort-after-truncate");
    // Final reopen in-process must complete the abort cleanly.
    let pool = fx.open("local", None);
    assert_eq!(pending_batch_count(&pool), 0, "abort must delete the batch row");
    assert_eq!(redo_len(&fx), 0, "redo must be truncated by the abort");
    // The aborted batch never published: source data stays intact.
    assert_eq!(read(&pool, moved), vec![0x62; 16 * CLUSTER_SIZE]);
    assert_eq!(read(&pool, first), vec![0x51; CLUSTER_SIZE]);
    oracle_matches(&pool);
    pool.shutdown(false).unwrap();
}
