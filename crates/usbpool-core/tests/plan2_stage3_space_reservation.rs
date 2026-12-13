#![cfg(debug_assertions)]

use std::path::PathBuf;
use std::sync::Barrier;
use std::thread;
use std::time::Duration;

use usbpool_core::{
    CacheMode, CompressionCodec, MemberDeviceIdentity, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, RaidMode,
};

const STRIPE: u64 = 4096;
const DATA_FRAME: u64 = STRIPE + 44;
const PARITY_FRAME: u64 = STRIPE + 32;
const HINT_OVERHEAD: u64 = 42;
const MAX_HINT: u64 = HINT_OVERHEAD + u16::MAX as u64;

struct Fixture {
    pool: PoolEngine,
    _temp: tempfile::TempDir,
}

impl Fixture {
    fn new(raid_mode: RaidMode, members: usize) -> Self {
        Self::with_volumes(raid_mode, (0..members as u32).collect())
    }

    fn with_volumes(raid_mode: RaidMode, volume_ids: Vec<u32>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<PathBuf> = (0..volume_ids.len())
            .map(|index| temp.path().join(format!("member{index}")))
            .collect();
        let identities = roots
            .iter()
            .cloned()
            .zip(volume_ids.into_iter().map(|volume| MemberDeviceIdentity {
                volume_id: Some(format!("test-volume-{volume}")),
                physical_disk_id: Some(volume),
            }))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE as usize,
                raid_mode,
                allow_shared_device_for_test: true,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                max_cache_bytes: 0,
                reserve_percent: 0,
                meta_dir: Some(temp.path().join("metadata")),
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                device_identity_overrides: identities,
                ..Default::default()
            },
        )
        .unwrap();
        Self { pool, _temp: temp }
    }

    fn set_free(&self, bytes: &[u64]) {
        let free: Vec<_> = bytes
            .iter()
            .enumerate()
            .map(|(id, &n)| (id as u32, n))
            .collect();
        self.pool.set_member_free_bytes_for_test(&free);
    }
}

#[test]
fn new_shard_hint_boundary_matches_raw_raid5_placement() {
    let f = Fixture::new(RaidMode::Raid5, 2);
    let pool = &f.pool;
    f.set_free(&[DATA_FRAME, DATA_FRAME]);
    let volume = pool.volume_space().unwrap();
    assert_eq!(volume.theoretical_free_bytes, STRIPE);
    assert_eq!(volume.effective_free_bytes, volume.theoretical_free_bytes);
    assert_eq!(volume.conservative_writable_bytes, 0);

    // Use a real path whose UTF-8 length reaches the format's conservative hint limit.
    let name_limit = u16::MAX as usize;
    let component = "가".repeat(255);
    let mut path = String::new();
    while path.len() + component.len() + 1 < name_limit - 255 {
        path.push_str(&component);
        pool.create_dir(&path, 0).unwrap();
        path.push('/');
    }
    while path.len() < name_limit - 255 {
        let n = (name_limit - 255 - path.len()).min(256) - 1;
        path.push_str(&"a".repeat(n));
        pool.create_dir(&path, 0).unwrap();
        path.push('/');
    }
    path.push_str(&"b".repeat(name_limit - path.len()));
    assert_eq!(path.len(), name_limit);
    let id = pool.create_file(&path, 0).unwrap().id;
    let data = vec![0xa5; STRIPE as usize];
    let first_frame = DATA_FRAME + MAX_HINT;
    for free in [first_frame - 1, first_frame, first_frame + 1] {
        f.set_free(&[free, PARITY_FRAME]);
        let fits = free >= first_frame;
        assert_eq!(
            pool.volume_space().unwrap().conservative_writable_bytes,
            if fits { STRIPE } else { 0 }
        );
        match pool.try_reserve_space(None, STRIPE) {
            Ok(claim) if fits => {
                assert_eq!(claim.physical_bytes(), first_frame + PARITY_FRAME);
                claim.release();
            }
            Err(PoolError::OutOfSpace(_)) if !fits => {}
            _ => panic!("unexpected reservation result at {free} bytes"),
        }
        let target = if free == first_frame + 1 {
            pool.create_file(&path.replace('b', "c"), 0).unwrap().id
        } else {
            id
        };
        let result = pool.write_at(target, 0, &data);
        if fits {
            assert_eq!(result.unwrap(), data.len());
        } else {
            assert!(matches!(result, Err(PoolError::OutOfSpace(_))));
        }
    }
    pool.shutdown().unwrap();
}

#[test]
fn existing_hint_is_only_free_on_members_that_have_the_shard() {
    let f = Fixture::new(RaidMode::Raid5, 2);
    let pool = &f.pool;
    let path = "existing.bin";
    let hint = HINT_OVERHEAD + path.len() as u64;
    let id = pool.create_file(path, 0).unwrap().id;
    let data = vec![0x5a; STRIPE as usize];
    f.set_free(&[DATA_FRAME + hint, PARITY_FRAME]);
    assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
    f.set_free(&[PARITY_FRAME, DATA_FRAME]);
    assert!(matches!(
        pool.try_reserve_space(Some(id), STRIPE),
        Err(PoolError::OutOfSpace(_))
    ));
    f.set_free(&[DATA_FRAME, PARITY_FRAME]);
    assert_eq!(
        pool.estimate_required_physical_bytes(Some(id), None, STRIPE)
            .unwrap(),
        DATA_FRAME + PARITY_FRAME
    );
    let claim = pool.try_reserve_space(Some(id), STRIPE).unwrap();
    assert_eq!(claim.physical_bytes(), DATA_FRAME + PARITY_FRAME);
    assert_eq!(pool.write_at(id, STRIPE, &data).unwrap(), data.len());
    assert_eq!(pool.reserved_space_bytes(), 0);
    claim.commit();
    pool.shutdown().unwrap();
}

#[test]
fn concurrent_allocations_cannot_claim_the_same_slot() {
    let f = Fixture::new(RaidMode::Raid0, 1);
    let pool = &f.pool;
    f.set_free(&[DATA_FRAME + MAX_HINT]);
    let start = Barrier::new(8);
    let claims = thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    pool.try_reserve_space(None, STRIPE)
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut winner = None;
    for claim in claims {
        match claim {
            Ok(claim) => assert!(winner.replace(claim).is_none()),
            Err(PoolError::OutOfSpace(_)) => {}
            Err(error) => panic!("{error}"),
        }
    }
    let winner = winner.expect("one caller claims the slot");
    assert_eq!(winner.logical_bytes(), STRIPE);
    assert_eq!(pool.reserved_space_bytes(), DATA_FRAME + MAX_HINT);
    assert_eq!(pool.volume_space().unwrap().conservative_writable_bytes, 0);
    drop(winner);

    let expired = pool
        .try_reserve_space_with_ttl(None, STRIPE, Duration::from_millis(150))
        .unwrap();
    assert_eq!(
        pool.volume_space().unwrap().reserved_write_bytes,
        DATA_FRAME + MAX_HINT
    );
    thread::sleep(Duration::from_millis(200));
    let next = pool.try_reserve_space(None, STRIPE).unwrap();
    assert_ne!(next.id(), expired.id());
    drop(expired);
    assert_eq!(pool.reserved_space_bytes(), next.physical_bytes());
    next.release();
    assert_eq!(pool.reserved_space_bytes(), 0);
    pool.shutdown().unwrap();
}

#[test]
fn a_partial_raid5_group_needs_a_whole_parity_frame_on_another_member() {
    let f = Fixture::new(RaidMode::Raid5, 3);
    let pool = &f.pool;
    let path = "partial.bin";
    let hint = HINT_OVERHEAD + path.len() as u64;
    let id = pool.create_file(path, 0).unwrap().id;
    let data = vec![0x9c; STRIPE as usize];
    let data_frame = DATA_FRAME + hint;
    f.set_free(&[data_frame, PARITY_FRAME - 1, 0]);
    assert!(matches!(
        pool.try_reserve_space(Some(id), STRIPE),
        Err(PoolError::OutOfSpace(_))
    ));
    assert!(matches!(
        pool.write_at(id, 0, &data),
        Err(PoolError::OutOfSpace(_))
    ));
    f.set_free(&[data_frame, PARITY_FRAME, 0]);
    assert_eq!(
        pool.estimate_required_physical_bytes(None, Some(path.len()), STRIPE)
            .unwrap(),
        data_frame + PARITY_FRAME
    );
    let claim = pool.try_reserve_space(Some(id), STRIPE).unwrap();
    assert_eq!(claim.physical_bytes(), data_frame + PARITY_FRAME);
    assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
    claim.commit();
    pool.shutdown().unwrap();
}

#[test]
fn shared_volume_space_is_counted_once_and_protected_from_other_writers() {
    let f = Fixture::with_volumes(RaidMode::Raid0, vec![0, 0]);
    let pool = &f.pool;
    let file = pool.create_file("one", 0).unwrap();
    let other = pool.create_file("two", 0).unwrap();
    let frame = DATA_FRAME + HINT_OVERHEAD + 3;
    f.set_free(&[frame, frame]);
    assert_eq!(pool.volume_space().unwrap().theoretical_free_bytes, frame);
    let claim = pool.try_reserve_space(Some(file.id), STRIPE).unwrap();
    assert!(matches!(
        pool.try_reserve_space(Some(other.id), STRIPE),
        Err(PoolError::OutOfSpace(_))
    ));
    let data = vec![1; STRIPE as usize];
    assert!(matches!(
        pool.write_at(other.id, 0, &data),
        Err(PoolError::OutOfSpace(_))
    ));
    assert_eq!(pool.write_at(file.id, 0, &data).unwrap(), data.len());
    claim.commit();
    pool.shutdown().unwrap();
}
