use super::support::Fixture;
use usbpool_core::{
    MemberDeviceIdentity, PoolEngine, PoolError, PoolOpenOptions, RaidMode, CLUSTER_SIZE,
};

#[test]
fn reservations_round_to_a_cluster_and_replace_atomically_at_capacity() {
    let fx = Fixture::new(RaidMode::Raid5, 3);
    let pool = open_independent(&fx);
    let before = pool.volume_space().unwrap();
    assert_eq!(before.effective_free_bytes, before.effective_total_bytes);
    let mut guard = pool.try_reserve_space(None, 1).unwrap();
    assert_eq!(guard.physical_bytes(), 2 * CLUSTER_SIZE as u64);
    assert_eq!(
        pool.volume_space().unwrap().reserved_write_bytes,
        CLUSTER_SIZE as u64
    );
    pool.replace_space_reservation(&mut guard, before.conservative_writable_bytes)
        .unwrap();
    assert!(matches!(
        pool.try_reserve_space(None, 1),
        Err(PoolError::OutOfSpace(_))
    ));
    assert!(matches!(
        pool.replace_space_reservation(&mut guard, before.conservative_writable_bytes + 1),
        Err(PoolError::OutOfSpace(_))
    ));
    assert_eq!(
        guard.physical_bytes(),
        2 * before.conservative_writable_bytes
    );
    guard.release();
    assert_eq!(
        pool.volume_space().unwrap().effective_free_bytes,
        before.effective_free_bytes
    );
    pool.shutdown().unwrap();
    drop(pool);
    let ro =
        PoolEngine::open_with_options(&fx.roots, PoolOpenOptions::default().with_read_only(true))
            .unwrap();
    assert!(matches!(
        ro.try_reserve_space(None, 1),
        Err(PoolError::NotWritable)
    ));
}

fn open_independent(fx: &Fixture) -> PoolEngine {
    PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx
                .roots
                .iter()
                .enumerate()
                .map(|(index, root)| {
                    (
                        root.clone(),
                        MemberDeviceIdentity {
                            volume_id: Some(format!("reservation-volume-{index}")),
                            physical_disk_id: Some(index as u32),
                            transport: usbpool_core::device_id::StorageTransport::NonUsb,
                        },
                    )
                })
                .collect(),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn file_reservation_transfers_to_unmapped_data_once() {
    let fx = Fixture::new(RaidMode::Raid5, 3);
    let pool = open_independent(&fx);
    let file = pool.create_file("claimed", 0).unwrap().id;
    let other = pool.create_file("unclaimed", 0).unwrap().id;
    let before = pool.volume_space().unwrap();
    assert_eq!(
        before.small_writable_bytes,
        4 * usbpool_core::v6::SLAB_BYTES
    );
    assert_eq!(
        before.large_writable_bytes,
        6 * usbpool_core::v6::SLAB_BYTES
    );
    let guard = pool
        .try_reserve_space(Some(file), before.effective_free_bytes)
        .unwrap();
    let data = vec![7; CLUSTER_SIZE];
    assert!(matches!(
        pool.write_at(other, 0, &data),
        Err(PoolError::OutOfSpace(_))
    ));
    assert_eq!(pool.stat_id(other).unwrap().size, 0);
    assert_eq!(pool.write_at(file, 0, &data).unwrap(), data.len());

    let accepted = pool.volume_space().unwrap();
    assert_eq!(accepted.reserved_write_bytes, before.effective_free_bytes);
    assert_eq!(
        accepted.physical_reserved_write_bytes,
        2 * accepted.reserved_write_bytes
    );
    assert_eq!(accepted.effective_free_bytes, 0);

    guard.release();
    assert_eq!(
        pool.volume_space().unwrap().reserved_write_bytes,
        CLUSTER_SIZE as u64
    );
    pool.flush_file(file).unwrap();
    assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, 0);
    pool.shutdown().unwrap();
}

#[test]
fn large_slab_cannot_consume_the_last_promised_mirror_pair() {
    let fx = Fixture::new(RaidMode::Raid5, 3);
    let pool = open_independent(&fx);
    let promised = pool.create_file("promised", 0).unwrap().id;
    let sequential = pool.create_file("sequential", 0).unwrap().id;
    let before = pool.volume_space().unwrap();
    let stripe = 2 * usbpool_core::v6::STRIPE_SIZE;
    let data = vec![3; stripe];
    let guard = pool
        .try_reserve_space(Some(promised), before.effective_free_bytes - stripe as u64)
        .unwrap();
    assert_eq!(pool.write_at(sequential, 0, &data).unwrap(), stripe);
    pool.flush_all().unwrap();
    assert_eq!(
        pool.volume_space().unwrap().small_writable_bytes,
        before.small_writable_bytes - stripe as u64
    );
    assert_eq!(pool.write_at(promised, 0, &[5]).unwrap(), 1);
    guard.release();
    pool.shutdown().unwrap();
}
