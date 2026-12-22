use super::support::{make, read, Fixture, ROW};
use std::sync::Barrier;
use usbpool_core::{
    v6::{allocator::SlabKind, SLAB_DISK_BYTES, STRIPE_SIZE},
    CacheMode, PoolEngine, PoolError, PoolOpenOptions, RaidMode, CLUSTER_SIZE,
};

#[test]
fn a25_mixed_pool_reservation_race_charges_overlapping_ranges_once() {
    let fixture = Fixture::with_mode(
        4,
        64 * 1024 * 1024,
        RaidMode::Raid5,
        None,
        Some(2 * SLAB_DISK_BYTES),
    )
    .0;
    let pool = fixture.open();
    let large = make(&pool, "large", &vec![0x11; 3 * ROW / 2]);
    let small = make(&pool, "small", &vec![0x22; CLUSTER_SIZE]);
    pool.drain_all().unwrap();
    assert_eq!(
        fixture.slab_kind(fixture.address(large, 0).0),
        SlabKind::Large
    );
    assert_eq!(
        fixture.slab_kind(fixture.address(small, 0).0),
        SlabKind::Small
    );

    let initial = pool.volume_space().unwrap();
    let bytes = (initial.effective_free_bytes / 4 * 3) / CLUSTER_SIZE as u64 * CLUSTER_SIZE as u64;
    assert!(2 * bytes > initial.effective_free_bytes);
    let files = ["race-a", "race-b"].map(|name| pool.create_file(name, 0).unwrap().id);
    let start = Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let pool = &pool;
        let start = &start;
        let workers = files.map(|id| {
            scope.spawn(move || {
                start.wait();
                (id, pool.try_reserve_space(Some(id), bytes))
            })
        });
        workers.map(|worker| worker.join().unwrap())
    });
    let mut accepted = results.into_iter().filter_map(|(id, result)| match result {
        Ok(guard) => Some((id, guard)),
        Err(PoolError::OutOfSpace(_)) => None,
        Err(error) => panic!("unexpected reservation failure: {error}"),
    });
    let (winner, reservation) = accepted.next().expect("one reservation must fit");
    assert!(
        accepted.next().is_none(),
        "both reservations exceeded reported capacity"
    );

    let overlap = pool.try_reserve_space(Some(winner), bytes).unwrap();
    let reserved = pool.volume_space().unwrap();
    assert_eq!(reserved.reserved_write_bytes, bytes);
    assert_eq!(reserved.physical_reserved_write_bytes, 2 * bytes);
    assert_eq!(
        reserved.effective_free_bytes + bytes,
        initial.effective_free_bytes
    );
    assert_eq!(
        pool.write_at(winner, 0, &vec![0x33; CLUSTER_SIZE]).unwrap(),
        CLUSTER_SIZE
    );
    assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, bytes);
    pool.flush_all().unwrap();
    let written = pool.volume_space().unwrap();
    assert_eq!(written.reserved_write_bytes, bytes - CLUSTER_SIZE as u64);
    assert_eq!(written.effective_free_bytes, reserved.effective_free_bytes);
    drop(overlap);
    drop(reservation);
    assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, 0);
    assert_eq!(read(&pool, winner), vec![0x33; CLUSTER_SIZE]);
}

#[test]
fn a28_random_writethrough_drains_all_reported_free_space_with_ram_disabled() {
    let fixture = Fixture::with_mode(3, 0, RaidMode::Raid5, None, Some(SLAB_DISK_BYTES)).0;
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            device_identity_overrides: fixture.identities.clone(),
            cache_mode_override: Some(CacheMode::WriteThrough),
            ram_cache_bytes_override: Some(0),
            ..Default::default()
        },
    )
    .unwrap();
    let reported = pool.volume_space().unwrap().effective_free_bytes as usize;
    assert_eq!(reported, usbpool_core::v6::SLAB_BYTES as usize);
    let id = pool.create_file("random", 0).unwrap().id;
    let mut order: Vec<_> = (0..reported / CLUSTER_SIZE).collect();
    let mut seed = 0xf53a_901e_4e87_acb1_u64;
    for i in (1..order.len()).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        order.swap(i, seed as usize % (i + 1));
    }
    for batch in order.chunks(128) {
        for &cluster in batch {
            let data = vec![(cluster % 251 + 1) as u8; CLUSTER_SIZE];
            assert_eq!(
                pool.write_at(id, (cluster * CLUSTER_SIZE) as u64, &data)
                    .unwrap_or_else(|error| panic!("admission for cluster {cluster}: {error}")),
                CLUSTER_SIZE
            );
        }
        pool.flush_file(id)
            .unwrap_or_else(|error| panic!("batch failed after write acceptance: {error}"));
    }
    pool.drain_all().unwrap();
    assert_eq!(pool.volume_space().unwrap().effective_free_bytes, 0);
    assert_eq!(pool.stats().staged_bytes, 0);
    pool.shutdown().unwrap();
    drop(pool);

    let reopened = fixture.open();
    let data = read(&reopened, id);
    assert_eq!(data.len(), reported);
    for (cluster, bytes) in data.chunks_exact(CLUSTER_SIZE).enumerate() {
        assert!(bytes.iter().all(|&byte| byte == (cluster % 251 + 1) as u8));
    }
}

fn large_row_fixture() -> (Fixture, PoolEngine, u32, usize) {
    let fixture = Fixture::with_mode(
        3,
        64 * 1024 * 1024,
        RaidMode::Raid5,
        None,
        Some(2 * SLAB_DISK_BYTES),
    )
    .0;
    let pool = fixture.open();
    let file = make(&pool, "seed-large", &vec![0x11; ROW]);
    pool.flush_all().unwrap();
    let (slab, _, _) = fixture.address(file, 0);
    assert_eq!(fixture.slab_kind(slab), SlabKind::Large);

    let row_bytes = (fixture.members(slab).len() - 1) * STRIPE_SIZE;
    let free_rows: u64 = fixture
        .db()
        .query_row(
            "SELECT count(*) FROM free_rows WHERE slab_id=?1",
            [slab],
            |row| row.get(0),
        )
        .unwrap();
    assert!(free_rows > 0);
    assert!(pool.volume_space().unwrap().large_writable_bytes >= free_rows * row_bytes as u64);
    (fixture, pool, slab, row_bytes)
}

fn exhausted_small_space_fixture() -> (Fixture, PoolEngine, u32, usize) {
    let (fixture, pool, slab, row_bytes) = large_row_fixture();
    pool.shutdown().unwrap();
    drop(pool);

    // Disable the sequential stream while filling S so the free L rows survive.
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            device_identity_overrides: fixture.identities.clone(),
            ram_cache_bytes_override: Some(0),
            ..Default::default()
        },
    )
    .unwrap();
    let bytes = pool.volume_space().unwrap().small_writable_bytes as usize;
    let small = make(&pool, "fill-small", &vec![0x21; bytes]);
    pool.flush_all().unwrap();
    assert_eq!(
        fixture.slab_kind(fixture.address(small, 0).0),
        SlabKind::Small
    );
    assert_no_unreserved_small_space(&pool);
    assert_eq!(pool.volume_space().unwrap().small_writable_bytes, 0);
    (fixture, pool, slab, row_bytes)
}

fn assert_no_unreserved_small_space(pool: &PoolEngine) {
    let space = pool.volume_space().unwrap();
    assert_eq!(space.effective_free_bytes, 0);
    assert!(space.large_writable_bytes > 0);
    assert!(
        space
            .members
            .iter()
            .filter(|member| member.usable_free_bytes >= SLAB_DISK_BYTES)
            .count()
            < 2,
        "a new S pair must be impossible"
    );
}

fn assert_reuses_large_row(
    fixture: &Fixture,
    pool: &PoolEngine,
    slab: u32,
    row_bytes: usize,
) -> u64 {
    let id = pool.create_file("new-full-row", 0).unwrap().id;
    let payload = vec![0x52; row_bytes];
    assert_eq!(
        pool.write_at(id, 0, &payload)
            .expect("a complete sequential write must fit an existing free L row"),
        row_bytes
    );
    pool.flush_all().unwrap();
    let (first_slab, row, first_slot) = fixture.address(id, 0);
    assert_eq!((first_slab, first_slot), (slab, 0));
    let last_cluster = row_bytes / CLUSTER_SIZE - 1;
    assert_eq!(
        fixture.address(id, last_cluster as u64),
        (slab, row, last_cluster)
    );
    fixture.assert_parity(slab, row);
    assert_eq!(read(pool, id), payload);
    id
}

#[test]
fn complete_sequential_write_reuses_large_row_with_no_small_space() {
    let (fixture, pool, slab, row_bytes) = exhausted_small_space_fixture();
    pool.shutdown().unwrap();
    drop(pool);
    let pool = fixture.open();
    assert_no_unreserved_small_space(&pool);
    assert_eq!(pool.volume_space().unwrap().small_writable_bytes, 0);
    let id = assert_reuses_large_row(&fixture, &pool, slab, row_bytes);
    pool.shutdown().unwrap();
    drop(pool);
    assert_eq!(read(&fixture.open(), id), vec![0x52; row_bytes]);
}

fn assert_rejected_write(pool: &PoolEngine, name: &str, offset: u64, len: usize) {
    let file = pool.create_file(name, 0).unwrap().id;
    let before = pool.volume_space().unwrap();
    let result = pool.write_at(file, offset, &vec![0x53; len]);
    assert!(
        matches!(result, Err(PoolError::OutOfSpace(_))),
        "{result:?}"
    );
    assert_eq!(pool.stat_id(file).unwrap().size, 0);
    let after = pool.volume_space().unwrap();
    assert_eq!(after.large_writable_bytes, before.large_writable_bytes);
    assert_eq!(after.reserved_write_bytes, before.reserved_write_bytes);
}

#[test]
fn partial_and_unaligned_requests_need_small_space() {
    let (fixture, pool, _, row_bytes) = exhausted_small_space_fixture();
    pool.shutdown().unwrap();
    drop(pool);
    let pool = fixture.open();
    assert_no_unreserved_small_space(&pool);
    assert_rejected_write(&pool, "partial", 0, row_bytes - CLUSTER_SIZE);
    assert_rejected_write(&pool, "unaligned-with-tail", 1, row_bytes);
    assert_rejected_write(&pool, "complete-row-with-tail", 0, row_bytes + CLUSTER_SIZE);
}

#[test]
fn complete_row_with_ram_disabled_needs_small_space() {
    let (_fixture, pool, _, row_bytes) = exhausted_small_space_fixture();
    assert_no_unreserved_small_space(&pool);
    assert_rejected_write(&pool, "ram-disabled", 0, row_bytes);
}

#[test]
fn complete_sequential_write_reuses_large_row_without_consuming_small_reservation() {
    let (fixture, pool, slab, row_bytes) = large_row_fixture();
    let seed = make(&pool, "seed-small", &vec![0x21; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    assert_eq!(
        fixture.slab_kind(fixture.address(seed, 0).0),
        SlabKind::Small
    );

    let owner = pool.create_file("small-reservation-owner", 0).unwrap().id;
    let bytes = pool.volume_space().unwrap().small_writable_bytes;
    assert!(bytes >= row_bytes as u64);
    let _reservation = pool.try_reserve_space(Some(owner), bytes).unwrap();
    assert_no_unreserved_small_space(&pool);
    assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, bytes);
    assert_rejected_write(&pool, "reserved-small-partial", 0, CLUSTER_SIZE);

    assert_reuses_large_row(&fixture, &pool, slab, row_bytes);
    assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, bytes);
    let data = vec![0x54; CLUSTER_SIZE];
    assert_eq!(pool.write_at(owner, 0, &data).unwrap(), data.len());
    pool.flush_all().unwrap();
    assert_eq!(
        fixture.slab_kind(fixture.address(owner, 0).0),
        SlabKind::Small
    );
    assert_eq!(
        pool.volume_space().unwrap().reserved_write_bytes,
        bytes - data.len() as u64
    );
    assert_eq!(read(&pool, owner), data);
}

#[test]
fn complete_large_row_with_small_space_for_the_tail() {
    let (fixture, pool, slab, row_bytes) = large_row_fixture();
    let small = make(&pool, "seed-small", &vec![0x21; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    let bytes = pool.volume_space().unwrap().small_writable_bytes - CLUSTER_SIZE as u64;
    let reservation = pool.try_reserve_space(None, bytes).unwrap();
    let id = pool.create_file("full-row-and-tail", 0).unwrap().id;
    let payload = vec![0x55; row_bytes + CLUSTER_SIZE];
    assert_eq!(pool.write_at(id, 0, &payload).unwrap(), payload.len());
    pool.flush_all().unwrap();
    assert_eq!(fixture.address(id, 0).0, slab);
    assert_eq!(
        fixture.address(id, (row_bytes / CLUSTER_SIZE) as u64).0,
        fixture.address(small, 0).0
    );
    assert_eq!(pool.volume_space().unwrap().effective_free_bytes, 0);
    assert_eq!(pool.volume_space().unwrap().reserved_write_bytes, bytes);
    assert_eq!(read(&pool, id), payload);
    drop(reservation);
}

#[test]
fn buffered_prefix_completes_a_large_row_when_small_space_is_reserved() {
    let (fixture, pool, slab, row_bytes) = large_row_fixture();
    let small = make(&pool, "seed-small", &vec![0x21; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    let bytes = pool.volume_space().unwrap().small_writable_bytes - CLUSTER_SIZE as u64;
    let _reservation = pool.try_reserve_space(None, bytes).unwrap();
    let id = pool.create_file("buffered-large-row", 0).unwrap().id;
    let payload = vec![0x55; row_bytes];
    assert_eq!(
        pool.write_at(id, 0, &payload[..CLUSTER_SIZE]).unwrap(),
        CLUSTER_SIZE
    );
    assert_no_unreserved_small_space(&pool);
    assert_eq!(
        pool.write_at(id, CLUSTER_SIZE as u64, &payload[CLUSTER_SIZE..])
            .unwrap(),
        row_bytes - CLUSTER_SIZE
    );
    pool.flush_all().unwrap();
    let (actual_slab, row, _) = fixture.address(id, 0);
    assert_eq!(actual_slab, slab);
    fixture.assert_parity(slab, row);
    let space = pool.volume_space().unwrap();
    assert_eq!(space.reserved_write_bytes, bytes);
    assert_eq!(space.effective_free_bytes, CLUSTER_SIZE as u64);
    assert_eq!(read(&pool, id), payload);
}

#[test]
fn concurrent_writes_cannot_claim_the_same_last_large_row() {
    let (fixture, pool, slab, row_bytes) = exhausted_small_space_fixture();
    pool.shutdown().unwrap();
    drop(pool);
    let pool = fixture.open();
    let free_bytes = pool.volume_space().unwrap().large_writable_bytes as usize;
    assert_eq!(free_bytes, (usbpool_core::v6::SLAB_STRIPES - 1) * row_bytes);
    let mut payload = vec![0; free_bytes - row_bytes];
    for row in payload.chunks_exact_mut(row_bytes) {
        row[0] = 0x56;
    }
    let filler = make(&pool, "fill-large-except-last-row", &payload);
    pool.flush_all().unwrap();
    assert_eq!(
        pool.volume_space().unwrap().large_writable_bytes,
        row_bytes as u64
    );

    let files = ["last-row-a", "last-row-b"].map(|name| pool.create_file(name, 0).unwrap().id);
    let start = Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let pool = &pool;
        let start = &start;
        files
            .map(|id| {
                scope.spawn(move || {
                    let payload = vec![id as u8; row_bytes];
                    start.wait();
                    (id, pool.write_at(id, 0, &payload))
                })
            })
            .map(|worker| worker.join().unwrap())
    });
    let mut winners = 0;
    for (id, result) in results {
        match result {
            Ok(len) => {
                winners += 1;
                assert_eq!(len, row_bytes);
                pool.flush_all().unwrap();
                let (actual_slab, row, _) = fixture.address(id, 0);
                assert_eq!(actual_slab, slab);
                fixture.assert_parity(slab, row);
                assert_eq!(read(&pool, id), vec![id as u8; row_bytes]);
            }
            Err(PoolError::OutOfSpace(_)) => assert_eq!(pool.stat_id(id).unwrap().size, 0),
            Err(error) => panic!("unexpected write failure: {error}"),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(pool.volume_space().unwrap().large_writable_bytes, 0);
}
