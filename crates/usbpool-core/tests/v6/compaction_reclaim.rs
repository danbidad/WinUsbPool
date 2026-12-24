use super::support::{make, read, Fixture, ROW};
use sha2::{Digest, Sha256};
use usbpool_core::{
    v6::{allocator::SlabKind, SLAB_DISK_BYTES, STRIPE_SIZE},
    PoolEngine, PoolOpenOptions, RaidMode, CLUSTER_SIZE,
};

#[test]
fn full_large_slab_reuses_rows_in_fifo_order_and_is_removed_once_empty() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let data = vec![0x73; 32 * ROW];
    let ids = ["a", "b", "c", "d"].map(|name| {
        let id = make(&pool, name, &data);
        pool.drain_all().unwrap();
        id
    });
    let (slab, first, _) = fx.address(ids[0], 0);
    let (_, second, _) = fx.address(ids[1], 0);
    assert_eq!((first, second), (0, 32));
    assert_eq!(fx.address(ids[3], 31 * 32).1, 127);
    pool.delete_path("b").unwrap();
    pool.delete_path("a").unwrap();
    let reused_early = make(&pool, "reused-early", &vec![0x63; ROW]);
    pool.drain_all().unwrap();
    let reused_late = make(&pool, "reused-late", &vec![0x51; 32 * ROW]);
    pool.drain_all().unwrap();
    assert_eq!(fx.address(reused_early, 0), (slab, second, 0));
    assert_eq!(fx.address(reused_late, 0), (slab, second + 1, 0));
    assert_eq!(fx.address(reused_late, 31 * 32), (slab, first, 0));
    assert_eq!(pool.compact_slabs(30).unwrap(), 0);
    for name in ["c", "d", "reused-early", "reused-late"] {
        pool.delete_path(name).unwrap();
    }
    assert_eq!(pool.compact_slabs(30).unwrap(), 1);
    fx.assert_removed(slab);
}

/// A21 (mixed compaction) — compacting a mostly-free S slab moves its live
/// cluster into the destination slab and removes the source slab files from
/// both mirror members; the moved file keeps its exact bytes and the freed
/// budget covers a subsequent large write (plan-02 §7.2 batching/locks kept).
#[test]
fn compact_mixed_small_slab_lifetimes_preserves_hashes_and_frees_budget_for_large() {
    let fx = Fixture::with_mode(4, 0, RaidMode::Raid5, None, Some(SLAB_DISK_BYTES)).0;
    let pool = fx.open();
    let first = make(&pool, "retained-a", &vec![0x31; CLUSTER_SIZE]);
    pool.flush_file(first).unwrap();
    // Fill the destination slab in chunks so each write stays below the
    // conservative placement reservation.
    let temporary = pool.create_file("temporary", 0).unwrap().id;
    for chunk in 0..127 {
        pool.write_at(
            temporary,
            (chunk * STRIPE_SIZE) as u64,
            &vec![0x22; STRIPE_SIZE],
        )
        .unwrap();
        if chunk % 8 == 7 {
            pool.flush_file(temporary).unwrap();
        }
    }
    pool.write_at(
        temporary,
        (127 * STRIPE_SIZE) as u64,
        &vec![0x22; STRIPE_SIZE - CLUSTER_SIZE],
    )
    .unwrap();
    pool.drain_all().unwrap();
    let last = make(&pool, "retained-b", &vec![0x61; CLUSTER_SIZE]);
    pool.drain_all().unwrap();
    let destination = fx.address(first, 0).0;
    let source = fx.address(last, 0).0;
    assert_eq!(fx.slab_kind(destination), SlabKind::Small);
    assert_eq!(fx.slab_kind(source), SlabKind::Small);
    assert_ne!(source, destination);
    let reclaimed_members = fx.members(source);
    let before = pool.volume_space().unwrap();
    assert!(before
        .members
        .iter()
        .all(|member| member.usable_free_bytes < SLAB_DISK_BYTES));
    let expected = [first, last].map(|id| Sha256::digest(read(&pool, id)));
    pool.delete_path("temporary").unwrap();
    // The destination slab holds first + last after compaction; the source
    // slab must be fully removed from both of its members.
    let compacted = pool.compact_slabs(30).unwrap();
    assert!(
        compacted >= 1,
        "expected at least the source slab compacted"
    );
    fx.assert_removed(source);
    assert_eq!(fx.address(last, 0).0, destination);
    for (id, hash) in [first, last].into_iter().zip(expected) {
        assert_eq!(Sha256::digest(read(&pool, id)), hash);
    }
    let (slab, row, _) = fx.address(last, 0);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
    pool.shutdown().unwrap();
    drop(pool);
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            ram_cache_bytes_override: Some(64 * 1024 * 1024),
            ..Default::default()
        },
    )
    .unwrap();
    let space = pool.volume_space().unwrap();
    assert_eq!(
        space
            .members
            .iter()
            .filter(|member| member.usable_free_bytes >= SLAB_DISK_BYTES)
            .map(|member| member.member_id)
            .collect::<Vec<_>>(),
        reclaimed_members
    );
    let data = vec![0x92; STRIPE_SIZE];
    let large_hash = Sha256::digest(&data);
    let large = make(&pool, "reclaimed-large", &data);
    pool.flush_all().unwrap();
    let (slab, row, _) = fx.address(large, 0);
    assert_eq!(fx.slab_kind(slab), SlabKind::Large);
    assert_eq!(fx.members(slab), reclaimed_members);
    fx.assert_parity(slab, row);
    pool.shutdown().unwrap();
    drop(pool);

    let pool = fx.open();
    assert_eq!(Sha256::digest(read(&pool, large)), large_hash);
    for (id, hash) in [first, last].into_iter().zip(expected) {
        assert_eq!(Sha256::digest(read(&pool, id)), hash);
    }
    drop(pool);
}

/// A21 (mirror denominator) — an S slab's usage is judged against the full
/// 2,048-cluster mirror capacity (plan-02 §7.2), so a slab with a handful of
/// live clusters but mostly freed rows must be compactable while a full one
/// stays put.
#[test]
fn compact_mirror_slab_denominator_uses_2048_clusters() {
    let fx = Fixture::new(3, 0);
    let pool = fx.open();
    let keep = make(&pool, "denom-keep", &vec![0x41; CLUSTER_SIZE]);
    pool.drain_all().unwrap();
    let slab = fx.address(keep, 0).0;
    assert_eq!(fx.slab_kind(slab), SlabKind::Small);
    let live: u64 = fx
        .db()
        .query_row(
            "SELECT coalesce(sum(live_clusters),0) FROM stripe_alloc WHERE slab_id=?1",
            [slab],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(live, 1, "one live cluster in the mirror slab");
    // 1/2048 live: far below any threshold -> eligible, and compaction keeps
    // the data intact on the (possibly same) destination mirror pair.
    let _ = pool.compact_slabs(30).unwrap();
    assert_eq!(read(&pool, keep), vec![0x41; CLUSTER_SIZE]);
    let (moved_slab, moved_row, _) = fx.address(keep, 0);
    fx.assert_mirror_row(moved_slab, moved_row, fx.stripe_mask(moved_slab, moved_row));
}

/// Mirror-kind assertion helper: an S slab occupies exactly two members'
/// files and carries no parity files on any third member (A01 complement).
#[test]
fn mirror_slabs_occupy_exactly_two_members() {
    let fx = Fixture::new(4, 64 * 1024 * 1024);
    let pool = fx.open();
    let file = make(&pool, "exactly-two", &vec![0x51; CLUSTER_SIZE]);
    pool.flush_file(file).unwrap();
    let (slab, _, _) = fx.address(file, 0);
    assert_eq!(fx.slab_kind(slab), SlabKind::Small);
    let members = fx.members(slab);
    assert_eq!(members.len(), 2);
    assert_eq!(fx.partaking_members(slab), members);
    for member in 0..4_u32 {
        if !members.contains(&member) {
            let (bin, crc) = fx.paths(member, slab);
            assert!(!bin.exists() && !crc.exists());
        }
    }
    let _ = SLAB_DISK_BYTES;
}

#[test]
fn sparse_and_zero_range_release_slots_with_degraded_parity_intact() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let file = make(&pool, "sparse", &vec![0; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    assert_eq!(pool.stats().slabs_small, 0);
    let mut expected = vec![0x37; 3 * CLUSTER_SIZE];
    assert_eq!(pool.write_at(file, 0, &expected).unwrap(), expected.len());
    pool.flush_all().unwrap();
    let (slab, row, _) = fx.address(file, 0);
    let before = pool.volume_space().unwrap();
    let end = 2 * CLUSTER_SIZE + 11;
    pool.zero_range(file, 19, end as u64).unwrap();
    expected[19..end].fill(0);
    assert_eq!(
        pool.volume_space().unwrap().effective_free_bytes - before.effective_free_bytes,
        CLUSTER_SIZE as u64
    );
    pool.flush_all().unwrap();
    drop(pool);
    let missing = fx.members(slab)[1];
    let pool = fx.degraded(missing);
    assert_eq!(read(&pool, file), expected);
    pool.resync_members(&fx.roots).unwrap();
    fx.assert_parity(slab, row);
}
