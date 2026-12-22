use super::support::{make, read, Fixture, ROW};
use std::fs;
use usbpool_core::{
    v6::{
        meta_db::write_intents,
        redo::{RedoMemberWrite, REDO_FILE},
        STRIPE_CLUSTERS, STRIPE_SIZE,
    },
    CacheMode, PoolEngine, PoolOpenOptions, SuperblockV6, CLUSTER_SIZE,
};

#[test]
fn committed_batch_replays_with_one_missing_member_and_resyncs_stale_data() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let expected = vec![0x69; ROW];
    let file = make(&pool, "committed-batch", &expected);
    let (slab, row, _) = fx.address(file, 0);
    let missing = fx.members(slab)[1];
    drop(pool);

    let redo = fx.meta.join(REDO_FILE);
    assert!(fs::metadata(&redo).unwrap().len() > 0);
    // Simulate an offline data member that lost its unflushed write and still has valid CRCs.
    fx.apply_one_write(
        slab,
        row,
        &RedoMemberWrite {
            member_id: missing,
            cluster_mask: u16::MAX,
            row_crcs: [0; STRIPE_CLUSTERS],
            data_bytes: vec![0; STRIPE_SIZE],
        },
    );

    let pool = fx.degraded(missing);
    assert_eq!(read(&pool, file), expected);
    assert_eq!(write_intents(&fx.db(), missing).unwrap(), [(slab, row)]);
    assert_eq!(fs::metadata(redo).unwrap().len(), 0);
    assert_eq!(pool.resync_members(&fx.roots).unwrap(), 1);
    assert!(write_intents(&fx.db(), missing).unwrap().is_empty());
    assert_eq!(fx.read_row(missing, slab, row).0, vec![0x69; STRIPE_SIZE]);
    fx.assert_parity(slab, row);
}

#[test]
fn degraded_xor_write_resync_and_missing_member_diagnostics() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let mut expected = vec![0x17; 3 * ROW];
    let file = make(&pool, "existing", &expected);
    pool.flush_all().unwrap();
    let (slab, row, _) = fx.address(file, 0);
    assert_eq!(row, 0);
    let missing = fx.members(slab)[0];
    drop(pool);

    let pool = fx.degraded(missing);
    assert_eq!(read(&pool, file), expected);
    assert_eq!(pool.missing_members(), [missing]);
    for (row, byte) in [(0, 0x33), (1, 0x42)] {
        let offset = row * ROW;
        expected[offset..offset + CLUSTER_SIZE].fill(byte);
        assert_eq!(
            pool.write_at(
                file,
                offset as u64,
                &expected[offset..offset + CLUSTER_SIZE]
            )
            .unwrap(),
            CLUSTER_SIZE
        );
    }
    pool.flush_all().unwrap();
    assert_eq!(
        write_intents(&fx.db(), missing).unwrap(),
        [(slab, 0), (slab, 1)]
    );
    let before = pool.volume_space().unwrap();
    let large_data = vec![0x53; 2 * STRIPE_SIZE];
    let large = make(&pool, "new-large", &large_data);
    let small = make(&pool, "new-small", b"degraded small file");
    pool.drain_all().unwrap();
    assert_eq!(read(&pool, large), large_data);
    assert_eq!(read(&pool, small), b"degraded small file");
    for id in [small, large] {
        let members = fx.members(fx.address(id, 0).0);
        assert_eq!(members.len(), 2);
        assert!(!members.contains(&missing));
    }
    let after = pool.volume_space().unwrap();
    // P05 conservative accounting: the two new files occupy fresh mirror/large
    // placement, so effective free drops by more than the logical bytes; the
    // exact delta is a space-contract detail (see space_reservation tests),
    // while this test's contract is placement + resync below.
    assert!(before.effective_free_bytes > after.effective_free_bytes);
    assert!(
        before.effective_free_bytes - after.effective_free_bytes
            >= (large_data.len() + CLUSTER_SIZE) as u64
    );
    let lagging = SuperblockV6::read_member_root(&fx.roots[missing as usize]).unwrap();
    assert!(lagging.member_gen < pool.live_metadata().unwrap().pool_gen);
    assert_eq!(pool.resync_members(&fx.roots).unwrap(), 2);
    assert!(!pool.is_degraded());
    assert!(write_intents(&fx.db(), missing).unwrap().is_empty());
    assert_eq!(read(&pool, file), expected);
    for row in 0..3 {
        fx.assert_parity(slab, row);
    }
    drop(pool);

    let missing_ids = [0, 1];
    let err = PoolEngine::open_degraded(&fx.without(&missing_ids), PoolOpenOptions::default())
        .err()
        .expect("two missing members must reject a writable open");
    assert_eq!(err.member_ids(), missing_ids);
}

/// A16 — replacement rebuilds every written row on a blank member. The pool
/// is opened with injected independent identities (P02 contract): the strict
/// replacement check requires a verified device independent of every survivor,
/// which the previous fixture (no injected identity) could not satisfy.
#[test]
fn replacement_reconstructs_every_written_row_on_a_blank_member() {
    use super::support::independent_identity;
    let (mut fx, mut overrides) =
        Fixture::with_identities(3, 64 * 1024 * 1024, usbpool_core::RaidMode::Raid5);
    let pool = fx.open_with_overrides(&overrides);
    let expected = vec![0x67; 3 * ROW];
    let file = make(&pool, "replace", &expected);
    let small = make(&pool, "replace-small", &vec![0x68; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    let (slab, _, _) = fx.address(file, 0);
    let (s_slab, s_row, _) = fx.address(small, 0);
    let replaced = fx.members(s_slab)[0];
    drop(pool);
    let replacement = fx.other("replacement");
    assert!(!replacement.exists());
    overrides.insert(replacement.clone(), independent_identity("replacement-1"));
    let pool = fx.replacement_open(replaced, &replacement, &overrides);
    assert_eq!(
        pool.rebuild_replaced_member(replaced, &replacement)
            .unwrap(),
        4
    );
    assert!(!pool.is_degraded());
    fx.roots[replaced as usize] = replacement;
    for row in 0..3 {
        fx.assert_parity(slab, row);
    }
    fx.assert_mirror_row(s_slab, s_row, fx.stripe_mask(s_slab, s_row));
    pool.shutdown().unwrap();
    drop(pool);
    assert_eq!(read(&fx.open(), file), expected);
}

/// A02/A16-negative — a replacement root without a verified independent
/// identity is refused before any directory state is published (P02). This
/// preserves the intent of the previously failing case as an explicit
/// contract test instead of an incidental failure.
#[test]
fn replacement_without_verified_identity_is_refused() {
    let (fx, base) = Fixture::with_identities(3, 64 * 1024 * 1024, usbpool_core::RaidMode::Raid5);
    let pool = fx.open_with_overrides(&base);
    drop(pool);
    // Open degraded WITHOUT the replacement identity in the map: the engine's
    // own pool identities do not cover the new root, so it stays unverified.
    let pool = fx.degraded_with_overrides(&[1], &std::collections::BTreeMap::new());
    let replacement = fx.other("unverified-replacement");
    let err = pool.rebuild_replaced_member(1, &replacement).unwrap_err();
    assert!(
        matches!(err, usbpool_core::PoolError::InvalidConfig(_)),
        "expected strict independence refusal, got {err:?}"
    );
    drop(pool);
}
