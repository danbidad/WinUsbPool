use super::*;

use crate::io::{shard_path, CompactRange, DiskBackend, FsDiskBackend};
use crate::layout::DiskReadOp;
use crate::shard_frame;
use crate::{CacheMode, PoolError, PoolInitOptions, StoredCodec};
use std::fs;
use std::sync::{atomic::AtomicBool, Arc};

const STRIPE: usize = 4096;

fn layered_raid5_capacity(capacities: &[u64], stripe_size: u64) -> u64 {
    let slot_bytes = stripe_size.saturating_add(shard_frame::STRIPE_HEADER_LEN as u64);
    let mut slots: Vec<_> = capacities
        .iter()
        .map(|bytes| bytes / slot_bytes)
        .filter(|&slots| slots != 0)
        .collect();
    slots.sort_unstable_by(|a, b| b.cmp(a));
    let mut data_stripes = 0u64;
    while slots.len() >= 2 {
        let min_slots = *slots.last().unwrap();
        data_stripes =
            data_stripes.saturating_add(min_slots.saturating_mul(slots.len() as u64 - 1));
        for remaining in &mut slots {
            *remaining -= min_slots;
        }
        slots.retain(|&remaining| remaining != 0);
    }
    data_stripes.saturating_mul(stripe_size)
}

#[test]
fn raid5_capacity_matches_layered_subtraction() {
    let stripe = STRIPE as u64;
    let slot = stripe + shard_frame::STRIPE_HEADER_LEN as u64;
    for (capacities, stripe_size) in [
        (vec![], stripe),
        (vec![u64::MAX], stripe),
        (vec![7 * slot; 4], stripe),
        (vec![0, slot - 1, slot, u64::MAX], stripe),
        (vec![u64::MAX; 128], stripe),
        (vec![u64::MAX - 1, u64::MAX, u64::MAX], u64::MAX),
        (
            vec![u64::MAX; 3],
            u64::MAX - shard_frame::STRIPE_HEADER_LEN as u64,
        ),
        (vec![u64::MAX; 16], 0),
    ] {
        assert_eq!(
            raid5_logical_capacity(&capacities, stripe_size),
            layered_raid5_capacity(&capacities, stripe_size),
            "capacities={capacities:?}, stripe_size={stripe_size}",
        );
    }

    let mut seed = 0xc51e_8f9a_3d60_f72bu64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for case in 0..1_000 {
        let stripe_size = match case % 4 {
            0 => next() % 65_537,
            1 => next(),
            2 => u64::MAX - next() % 128,
            _ => stripe,
        };
        let capacities: Vec<_> = (0..next() % 96)
            .map(|_| {
                if case % 3 == 0 {
                    next() % (128 * slot)
                } else {
                    next()
                }
            })
            .collect();
        assert_eq!(
            raid5_logical_capacity(&capacities, stripe_size),
            layered_raid5_capacity(&capacities, stripe_size),
            "case={case}, stripe_size={stripe_size}, capacities={capacities:?}",
        );
    }
}

#[test]
fn p04_new_shard_placement_reserves_its_file_hint_before_selecting_a_member() {
    // Regression P-04: a new shard must be placed only on a member that can fit
    // both the stripe frame and its one-time FileHint. Otherwise a write can fail
    // after placement even though another member has enough room (SOURCE_REVIEW_2026-12-02.md, P-04).
    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("member0"), dir.path().join("member1")];
    let meta = dir.path().join("ssd");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta),
            stripe_size: STRIPE,
            reserve_percent: 0,
            cache_mode: CacheMode::WriteThrough,
            compression: crate::CompressionCodec::None,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&roots).unwrap();
    let file = pool.create_file("new-shard.bin", 0).unwrap();
    let hint_len = {
        let state = pool.shared.state.lock().unwrap();
        shard_frame::encode_hint(file.id, &pool.shared.shard_hint(&state, &file).unwrap())
            .unwrap()
            .len() as u64
    };
    let stripe_frame_len = (STRIPE + shard_frame::STRIPE_HEADER_LEN) as u64;
    let just_short = stripe_frame_len + hint_len - 1;
    let exact_fit = stripe_frame_len + hint_len;
    {
        let mut placement = pool.shared.placement.lock().unwrap();
        placement.capacity = CapacityPlacement::new(STRIPE, &[(0, just_short), (1, exact_fit)]);
        placement.refreshed_at = Some(std::time::Instant::now());
    }

    let bytes = vec![0x5a; STRIPE];
    assert_eq!(pool.write_at(file.id, 0, &bytes).unwrap(), bytes.len());
    let mut actual = vec![0; STRIPE];
    assert_eq!(pool.read_at(file.id, 0, &mut actual).unwrap(), actual.len());
    assert_eq!(actual, bytes);
    let extent = pool
        .shared
        .lock_open()
        .unwrap()
        .meta()
        .extent((file.id, 0))
        .unwrap();
    assert_eq!(extent.disk_idx, 1, "the member with room for hint plus frame is selected");
    pool.shutdown().unwrap();
}

fn io_backend(temp: &Path) -> (FsDiskBackend, PathBuf) {
    let root = temp.join("member");
    fs::create_dir_all(root.join("data")).unwrap();
    let backend = FsDiskBackend::new(std::slice::from_ref(&root)).unwrap();
    (backend, root)
}

fn read_shard(backend: &FsDiskBackend, file_id: u64, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    backend
        .execute_reads(
            file_id,
            &[DiskReadOp {
                disk_idx: 0,
                shard_offset: 0,
                buf_offset: 0,
                len,
            }],
            &mut bytes,
        )
        .unwrap();
    bytes
}

#[test]
fn s04_verifiers_reject_a_frame_shorter_than_the_fixed_header() {
    // S-04 contract: both frame verification entry points must return InvalidData
    // for a 43-byte frame/header; callers can receive truncated storage bytes at EOF.
    let short = vec![0; shard_frame::STRIPE_HEADER_LEN - 1];
    let payload_error = shard_frame::verify_payload(&short, b"payload").unwrap_err();
    assert_eq!(payload_error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(payload_error.to_string(), "truncated stripe frame header");

    let extent_error = shard_frame::verify_extent_frame(
        &short,
        7,
        0,
        crate::meta::StripeExtent {
            write_gen: 0,
            disk_idx: 0,
            disk_offset: shard_frame::STRIPE_HEADER_LEN as u64 + 3,
            stored_len: 3,
            codec: StoredCodec::Raw,
        },
        false,
    )
    .unwrap_err();
    assert_eq!(extent_error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(extent_error.to_string(), "truncated stripe frame");
}

#[test]
fn s04_compaction_rejects_short_framed_ranges_for_crc_and_generation() {
    // S-04 contract: when CRC verification or generation rewriting needs a stripe
    // header, a range shorter than 44 bytes must fail before slicing that header.
    let temp = tempfile::tempdir().unwrap();
    let (backend, root) = io_backend(temp.path());
    let file_id = 700;
    let path = shard_path(&root, file_id);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, [0x44; 43]).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    for range in [
        CompactRange {
            offset: 0,
            len: 43,
            payload_crc: Some(0),
            write_gen: None,
        },
        CompactRange {
            offset: 0,
            len: 43,
            payload_crc: None,
            write_gen: Some(1),
        },
    ] {
        assert!(matches!(
            backend.prepare_compact(file_id, 0, vec![range], Arc::clone(&cancel)),
            Err(PoolError::InvalidPoolState(message))
                if message == "missing or truncated USB extent"
        ));
    }
    assert!(
        !path.with_extension("shd.compact").exists(),
        "invalid framed ranges must be rejected before creating the compact file"
    );
    backend.shutdown().unwrap();
}

#[test]
fn s06_pending_shard_reads_switch_to_the_installed_live_shard() {
    // S-06 contract: reads must use the prepared shard while compaction is pending,
    // then install must atomically make those bytes the live shard for later reads.
    let temp = tempfile::tempdir().unwrap();
    let (backend, root) = io_backend(temp.path());
    let file_id = 701;
    let path = shard_path(&root, file_id);
    let pending = b"pending shard";
    let live = b"old live data";
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, pending).unwrap();
    backend
        .prepare_compact(
            file_id,
            0,
            vec![CompactRange {
                offset: 0,
                len: pending.len() as u64,
                payload_crc: None,
                write_gen: None,
            }],
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
    fs::write(&path, live).unwrap();

    backend
        .use_pending_compaction(file_id, 0, pending.len() as u64)
        .unwrap();
    assert_eq!(read_shard(&backend, file_id, pending.len()), pending);
    backend
        .install_compact(file_id, 0, pending.len() as u64)
        .unwrap();
    assert!(!path.with_extension("shd.compact").exists());
    assert_eq!(fs::read(&path).unwrap(), pending);
    assert_eq!(read_shard(&backend, file_id, pending.len()), pending);
    backend.shutdown().unwrap();
}

#[test]
fn s06_pending_parity_reads_switch_to_installed_live_parity() {
    // S-06 contract: parity reads must follow the pending compaction file until
    // installation, after which the live parity file must serve the same bytes.
    let temp = tempfile::tempdir().unwrap();
    let (backend, root) = io_backend(temp.path());
    let data_root = root.join("data");
    let live = b"old parity";
    let pending = b"pending parity bytes";
    fs::write(data_root.join("parity.par"), live).unwrap();

    backend.write_parity_compact(0, pending.to_vec()).unwrap();
    backend.use_pending_parity_compaction(0).unwrap();
    assert_eq!(backend.read_parity(0, 0, pending.len()).unwrap(), pending);
    backend.install_parity_compact(0).unwrap();
    assert!(!data_root.join("parity.par.compact").exists());
    assert_eq!(fs::read(data_root.join("parity.par")).unwrap(), pending);
    assert_eq!(backend.read_parity(0, 0, pending.len()).unwrap(), pending);
    backend.shutdown().unwrap();
}
use super::LegacyPoolEngine as PoolEngine;
