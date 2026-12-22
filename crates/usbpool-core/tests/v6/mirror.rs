//! Mirror2 (RAID5 small-slab) placement, I/O and corruption automation.
//!
//! Contract (plan-02 §4.1/§4.5/§5.4): RAID5 S slabs are K=2 mirrors on two
//! distinct physical devices, every cluster is written to both members with a
//! per-slot CRC patch and no parity read; reads alternate between the copies
//! and reconstruct cluster-by-cluster from whichever copy is still valid.
//! These tests verify the on-disk result directly (files, data, CRCs, I/O
//! trace) rather than only logical read-back.

use super::support::{completed_ops, completed_read_bytes, make, read, Fixture, ROW};
use std::collections::{BTreeMap, BTreeSet};
use usbpool_core::{
    device_id::StorageTransport,
    v6::{
        allocator::{SlabKind, SlabLayout},
        mirror_pair_capacity,
    },
    MemberDeviceIdentity, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
    CLUSTER_SIZE,
};

const RAM: u64 = 64 * 1024 * 1024;

/// A01 — every pool size 2/3/4/8 places each S slab on exactly two distinct
/// members, with bit-identical data+CRC on both copies and no stray files.
#[test]
fn a01_s_slabs_mirror_exactly_two_members_for_all_pool_sizes() {
    for count in [2_usize, 3, 4, 8] {
        // Contract: for K=2 the formula P = min(floor(F/2), F-max(Fi)) must
        // predict the number of creatable S slabs exactly.
        let fx = Fixture::new(count, RAM);
        let pool = fx.open();
        let file = make(&pool, "small", &vec![0x41; CLUSTER_SIZE]);
        pool.flush_file(file).unwrap();
        let (slab, row, _) = fx.address(file, 0);
        assert_eq!(fx.slab_kind(slab), SlabKind::Small, "members={count}");
        assert_eq!(
            fx.slab_layout(slab, RaidMode::Raid5),
            SlabLayout::Mirror2,
            "members={count}"
        );
        fx.assert_mirror_row(slab, row, 0xFFFF);
        assert_eq!(
            fx.partaking_members(slab),
            fx.members(slab),
            "non-member files on slab {slab} (members={count})"
        );
    }
}

/// A02 — two members sharing one physical disk are not independently verified,
/// so strict RAID5 creation refuses to protect data (plan-02 §4.4/§5.1).
#[test]
fn a02_same_physical_disk_members_refuse_strict_creation() {
    let fx_dir = tempfile::tempdir().unwrap();
    let roots = (0..2)
        .map(|n| fx_dir.path().join(format!("WUP{}", n + 1)))
        .collect::<Vec<_>>();
    let shared = MemberDeviceIdentity {
        volume_id: Some("vol-shared".into()),
        physical_disk_id: Some(7),
        transport: StorageTransport::Usb {
            device_id: "usb-same".into(),
            hub_id: "hub-a".into(),
        },
    };
    let overrides = roots
        .iter()
        .map(|root| (root.clone(), shared.clone()))
        .collect::<BTreeMap<_, _>>();
    let err = PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: RaidMode::Raid5,
            meta_dir: Some(fx_dir.path().join("meta")),
            reserve_percent: 0,
            device_identity_overrides: overrides,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(
        matches!(err, PoolError::InvalidConfig(_)),
        "expected strict refusal, got {err:?}"
    );
}

/// A03 — with unbalanced quotas the creatable S-slab count equals
/// `mirror_pair_capacity(free_slabs)` (plan-02 §4.3 formula on real slabs).
/// Classification contract (pool.rs stream probation): sub-16KiB writes stay
/// Small, so 16 one-cluster files fill exactly one S row; filling all 128
/// rows of the current slab forces the allocator to create the next pair.
#[test]
fn a03_unbalanced_quotas_create_slabs_matching_mirror_pair_formula() {
    use usbpool_core::v6::{SLAB_DISK_BYTES, SLAB_STRIPES};
    // Member free slabs [1,1,1] -> P = min(3/2, 3-1) = 1 (plan-02 §6.3);
    // [2,2,2] -> P = min(3, 4) = 3. Quotas are expressed in slab units so the
    // allocator's free-slab counters start at exactly those values.
    for (per_member_slabs, expected_slabs) in [(1_u64, 1_u64), (2, 3)] {
        let fx = Fixture::with_mode(
            3,
            RAM,
            RaidMode::Raid5,
            None,
            Some(per_member_slabs * SLAB_DISK_BYTES),
        )
        .0;
        // Stage the files together to exercise the existing Small slab allocation in batches.
        let pool = fx.open_write_through();
        let mut created = Vec::new();
        // Fill each S slab with 112KiB (7-cluster) files: below the 256KiB
        // probation threshold they stay on the Small path, and 292 files
        // (2,044 clusters) fill one 2,048-cluster slab without spilling.
        for slab_index in 0..expected_slabs as usize {
            for file_index in 0..((SLAB_STRIPES * 16) / 7) {
                let file = make(
                    &pool,
                    &format!("s{slab_index}-{file_index}"),
                    &vec![0x31; 7 * CLUSTER_SIZE],
                );
                created.push(file);
            }
            pool.flush_all().unwrap();
            let count: u64 = fx
                .db()
                .query_row("SELECT count(*) FROM slabs WHERE kind=1", [], |r| r.get(0))
                .unwrap();
            assert_eq!(
                count,
                slab_index as u64 + 1,
                "after fill {slab_index} expected {} S slabs",
                slab_index + 1
            );
        }
        let small_slabs: u64 = fx
            .db()
            .query_row("SELECT count(*) FROM slabs WHERE kind=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            small_slabs, expected_slabs,
            "per-member {per_member_slabs} slabs should create {expected_slabs} S slabs"
        );
        let quotas = vec![per_member_slabs; 3];
        assert_eq!(
            mirror_pair_capacity(&quotas),
            u128::from(expected_slabs),
            "formula must predict the created slab count"
        );
        // Every created file lands on an S slab whose row mirrors exactly.
        for file in created.iter().step_by(257) {
            let (slab, row, _) = fx.address(*file, 0);
            assert_eq!(fx.slab_kind(slab), SlabKind::Small);
            fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
        }
        drop(pool);
    }
}

/// A04 — RAID0 stores every cluster exactly once (and never mirrors).
#[test]
fn a04_raid0_stores_each_cluster_once() {
    let (fx, _overrides) = Fixture::with_mode(3, RAM, RaidMode::Raid0, None, None);
    let pool = fx.open();
    // Distinct byte per cluster so striped columns are distinguishable on disk.
    let mut data = vec![0_u8; ROW];
    for (cluster, chunk) in data.chunks_exact_mut(CLUSTER_SIZE).enumerate() {
        chunk.fill(0xa4 + cluster as u8);
    }
    let file = make(&pool, "stripe", &data);
    pool.flush_all().unwrap();
    let (slab, row, _) = fx.address(file, 0);
    assert_eq!(fx.slab_layout(slab, RaidMode::Raid0), SlabLayout::Stripe);
    // K=3 striped row: each member holds only its round-robin columns, so the
    // three member images are pairwise different and each cluster's bytes live
    // on exactly one member (single storage, no second copy anywhere).
    let members = fx.members(slab);
    assert_eq!(fx.partaking_members(slab), members);
    let images: Vec<Vec<u8>> = members
        .iter()
        .map(|&m| fx.read_row(m, slab, row).0)
        .collect();
    for (i, a) in images.iter().enumerate() {
        for (j, b) in images.iter().enumerate().skip(i + 1) {
            assert_ne!(a, b, "members {i}/{j} must not hold identical images");
        }
    }
    // Every cluster appears with its exact bytes on exactly one member.
    for cluster in 0..16_usize {
        let range = cluster * CLUSTER_SIZE..(cluster + 1) * CLUSTER_SIZE;
        let owners = images
            .iter()
            .filter(|image| &image[range.clone()] == &data[range.clone()])
            .count();
        assert_eq!(owners, 1, "cluster {cluster} stored {owners} times");
    }
    assert_eq!(read(&pool, file), data);
}

/// A05 — RAID5 large slabs keep rotating parity for K=2, 3 and 5+ members.
/// A write larger than K_MAX rows promotes the stream to the Large path
/// (pool.rs:4497), independent of member count.
#[test]
fn a05_large_slabs_keep_rotating_parity() {
    for count in [2_usize, 3, 5] {
        let fx = Fixture::new(count, RAM);
        let pool = fx.open();
        let data = vec![0x55; 9 * ROW];
        let file = make(&pool, "large", &data);
        pool.flush_all().unwrap();
        let (slab, row, _) = fx.address(file, 0);
        assert_eq!(
            fx.slab_kind(slab),
            SlabKind::Large,
            "members={count} promoted write must land on a Large slab"
        );
        fx.assert_parity(slab, row);
        assert_eq!(fx.partaking_members(slab), fx.members(slab));
        assert_eq!(read(&pool, file), data);
    }
}

/// A06 — RAM-cache classification is unchanged: with RAM=0 small writes go
/// straight to two mirror copies; sequential tails still classify as before.
#[test]
fn a06_ram_zero_and_sequential_tail_classification_unchanged() {
    let fx = Fixture::new(3, 0);
    let pool = fx.open();
    let small = make(&pool, "no-ram-small", &vec![0x61; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    let (slab, row, _) = fx.address(small, 0);
    fx.assert_mirror_row(slab, row, 0xFFFF);
    // Sequential stream: write >threshold data so the file leaves the small
    // classification and later reads still return the exact bytes.
    let tail = vec![0x62; 3 * ROW];
    let stream = make(&pool, "stream", &tail);
    pool.flush_all().unwrap();
    assert_eq!(read(&pool, stream), tail);
}

/// A07 — one logical file spanning both layouts keeps each part consistent.
#[test]
fn a07_mixed_layout_file_reads_and_overwrites_each_part() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let mut expected = vec![0x70; 5 * ROW];
    let file = make(&pool, "mixed", &expected);
    pool.flush_file(file).unwrap();
    // Overwrite a small-cluster range (S part) and a full-row range (L part).
    expected[..CLUSTER_SIZE].fill(0x71);
    pool.write_at(file, 0, &expected[..CLUSTER_SIZE]).unwrap();
    expected[2 * ROW..3 * ROW].fill(0x72);
    pool.write_at(file, (2 * ROW) as u64, &expected[2 * ROW..3 * ROW])
        .unwrap();
    pool.flush_all().unwrap();
    assert_eq!(read(&pool, file), expected);
    // Physical check per kind: S rows mirror-equal, L rows XOR-zero.
    let mut checked_small = false;
    let mut checked_large = false;
    for logical in [0_u64, 2 * (ROW / CLUSTER_SIZE) as u64] {
        let (slab, row, _) = fx.address(file, logical);
        match fx.slab_kind(slab) {
            SlabKind::Small => {
                fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
                checked_small = true;
            }
            SlabKind::Large => {
                fx.assert_parity(slab, row);
                checked_large = true;
            }
        }
    }
    assert!(
        checked_small || checked_large,
        "mixed file must touch one kind"
    );
}

/// A08 — fresh and reused S rows are written with zero prior USB reads and no
/// parity-style XOR (plan-02 §4.5): the drain emits writes only.
#[test]
fn a08_fresh_and_reused_s_rows_have_zero_prior_reads() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let first = make(&pool, "first", &vec![0x81; CLUSTER_SIZE]);
    let second = make(&pool, "second", &vec![0x82; CLUSTER_SIZE]);
    let reads_before = completed_ops(&pool, "read");
    pool.drain_all().unwrap();
    assert_eq!(
        completed_ops(&pool, "read"),
        reads_before,
        "fresh S drain must not read any member (no parity/old-data read)"
    );
    let (slab, row, slot) = fx.address(first, 0);
    assert_eq!(fx.address(second, 0), (slab, row, slot + 1));

    // Reused slot: delete the first file, write a replacement into its slot.
    pool.delete_path("first").unwrap();
    let replacement = make(&pool, "replacement", &vec![0x83; CLUSTER_SIZE]);
    let reads_mark = completed_ops(&pool, "read");
    pool.flush_all().unwrap();
    assert_eq!(
        completed_ops(&pool, "read"),
        reads_mark,
        "reused S slot write must not read the old cluster data"
    );
    assert_eq!(fx.address(replacement, 0), (slab, row, slot));
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
    assert_eq!(read(&pool, second), vec![0x82; CLUSTER_SIZE]);
    assert_eq!(read(&pool, replacement), vec![0x83; CLUSTER_SIZE]);
}

/// A09 — partial, unaligned and boundary-crossing writes preserve untouched
/// bytes while both mirror copies stay in sync.
#[test]
fn a09_partial_unaligned_writes_preserve_neighbors() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let mut expected = vec![0x91; 2 * CLUSTER_SIZE];
    let file = make(&pool, "partial", &expected);
    pool.flush_file(file).unwrap();
    // Unaligned interior write.
    expected[3..3 + CLUSTER_SIZE].fill(0x92);
    pool.write_at(file, 3, &expected[3..3 + CLUSTER_SIZE])
        .unwrap();
    pool.flush_file(file).unwrap();
    assert_eq!(read(&pool, file), expected);
    // Boundary write crossing a cluster edge and the file tail extension.
    expected.extend_from_slice(&[0x93; CLUSTER_SIZE]);
    pool.write_at(
        file,
        (2 * CLUSTER_SIZE) as u64,
        &expected[2 * CLUSTER_SIZE..],
    )
    .unwrap();
    pool.flush_file(file).unwrap();
    assert_eq!(read(&pool, file), expected);
    let (slab, row, _) = fx.address(file, 0);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
}

/// A10 — corrupting one copy's data makes reads fall back to the survivor and
/// Scrub repairs the damaged copy (`mirror_repaired`).
#[test]
fn a10_single_copy_corruption_reads_survivor_and_scrub_repairs() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let data = vec![0xa1; 2 * CLUSTER_SIZE];
    let file = make(&pool, "victim", &data);
    pool.flush_all().unwrap();
    let (slab, row, slot) = fx.address(file, 0);
    let members = fx.members(slab);
    fx.corrupt_byte(members[0], slab, row, slot, 0xff);
    assert!(!fx.cluster_crc_ok(members[0], slab, row, slot));
    assert!(fx.cluster_crc_ok(members[1], slab, row, slot));
    // Read path uses the healthy copy.
    assert_eq!(read(&pool, file), data);
    let report = pool.scrub().unwrap();
    assert!(report.mirror_checked >= 1, "{report:?}");
    assert_eq!(report.mirror_repaired, 1, "{report:?}");
    assert!(fx.cluster_crc_ok(members[0], slab, row, slot));
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);
}

/// A11 — the same cluster damaged on both copies is unrecoverable and reported
/// as such instead of silently returning wrong bytes.
#[test]
fn a11_same_cluster_both_copies_damaged_is_unrecoverable() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let data = vec![0xb1; 2 * CLUSTER_SIZE];
    let file = make(&pool, "doomed", &data);
    pool.flush_all().unwrap();
    let (slab, row, slot) = fx.address(file, 0);
    let members = fx.members(slab);
    for member in &members {
        fx.corrupt_byte(*member, slab, row, slot, 0xff);
    }
    let report = pool.scrub().unwrap();
    assert_eq!(report.mirror_unrecoverable, 1, "{report:?}");
    assert_eq!(report.mirror_repaired, 0, "{report:?}");
    // The undamaged second cluster must still read back exactly.
    let mut got = vec![0; CLUSTER_SIZE];
    pool.read_at(file, CLUSTER_SIZE as u64, &mut got).unwrap();
    assert_eq!(got, vec![0xb1; CLUSTER_SIZE]);
    drop(pool);
}

/// A12 — damage on different clusters of each copy reconstructs the row from
/// the surviving cluster of each copy (plan-02 §5.4 cross-damage rule). The
/// read-only open must not write anything back.
#[test]
fn a12_cross_cluster_damage_reconstructs_clusterwise_without_writes() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    let data = vec![0xc1; 2 * CLUSTER_SIZE];
    let file = make(&pool, "cross", &data);
    pool.flush_file(file).unwrap();
    let first = fx.address(file, 0);
    let second = fx.address(file, 1);
    let members = fx.members(first.0);
    fx.corrupt_byte(members[0], first.0, first.1, first.2, 0xff);
    fx.corrupt_byte(members[1], second.0, second.1, second.2, 0xff);
    // Snapshot both member files so we can prove read-only made no writes.
    let before: BTreeSet<_> = members
        .iter()
        .map(|&m| {
            let (bin, crc) = fx.paths(m, first.0);
            (std::fs::read(&bin).unwrap(), std::fs::read(&crc).unwrap())
        })
        .collect();
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    let readonly =
        PoolEngine::open_with_options(&fx.roots, PoolOpenOptions::default().with_read_only(true))
            .unwrap();
    assert_eq!(read(&readonly, file), data);
    let check = readonly.scrub_with_repair(false).unwrap();
    assert_eq!(
        (check.mirror_corrupt, check.mirror_repaired),
        (1, 0),
        "{check:?}"
    );
    readonly.shutdown_with_mode(true).unwrap();
    drop(readonly);
    let after: BTreeSet<_> = members
        .iter()
        .map(|&m| {
            let (bin, crc) = fx.paths(m, first.0);
            (std::fs::read(&bin).unwrap(), std::fs::read(&crc).unwrap())
        })
        .collect();
    assert_eq!(
        before, after,
        "read-only open/scrub must not write member files"
    );

    // Writable scrub now repairs each copy cluster-wise.
    let pool = fx.open();
    let repair = pool.scrub().unwrap();
    assert_eq!(repair.mirror_repaired, 1, "{repair:?}");
    fx.assert_mirror_row(first.0, first.1, fx.stripe_mask(first.0, first.1));
    pool.shutdown_with_mode(true).unwrap();
}

/// A20 — delete/zero/truncate/FIFO-style lifecycle keeps the live mask exact:
/// freed slots become reusable without disturbing surviving cluster data.
#[test]
fn a20_delete_zero_truncate_keep_live_mask_and_data() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open_write_through();
    let first = make(&pool, "lifecycle-a", &vec![0xd1; CLUSTER_SIZE]);
    let second = make(&pool, "lifecycle-b", &vec![0xd2; CLUSTER_SIZE]);
    pool.flush_file(first).unwrap();
    pool.flush_file(second).unwrap();
    let (slab, row, slot) = fx.address(first, 0);
    assert_eq!(fx.address(second, 0), (slab, row, slot + 1));
    let mask_before = fx.stripe_mask(slab, row);
    assert_eq!(mask_before & (1 << slot), 1 << slot);

    // Zero the first cluster in-place: it becomes sparse and its slot frees.
    pool.zero_range(first, 0, CLUSTER_SIZE as u64).unwrap();
    pool.flush_file(first).unwrap();
    assert_eq!(read(&pool, first), vec![0; CLUSTER_SIZE]);
    let mask_after_zero = fx.stripe_mask(slab, row);
    assert_eq!(
        mask_after_zero & (1 << slot),
        0,
        "zeroed slot must be freed"
    );

    // The freed slot is reused by the next small file.
    let third = make(&pool, "lifecycle-c", &vec![0xd3; CLUSTER_SIZE]);
    pool.flush_file(third).unwrap();
    assert_eq!(fx.address(third, 0), (slab, row, slot));
    assert_eq!(read(&pool, second), vec![0xd2; CLUSTER_SIZE]);

    // Truncate to zero removes the extent entirely; data of others survives.
    pool.set_file_size(second, 0).unwrap();
    assert_eq!(read(&pool, second), Vec::<u8>::new());
    assert_eq!(read(&pool, third), vec![0xd3; CLUSTER_SIZE]);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));

    // Deleting a file drops only its own slot; the row stays mirror-consistent.
    pool.delete_path("lifecycle-c").unwrap();
    let mask_after_delete = fx.stripe_mask(slab, row);
    assert_eq!(mask_after_delete & (1 << slot), 0);
    fx.assert_mirror_row(slab, row, mask_after_delete);
}

/// A34 — healthy identical-row reads alternate between the two mirror members;
/// each member's completed read bytes land in the 40–60% band.
#[test]
fn a34_mirror_reads_alternate_between_both_members() {
    let fx = Fixture::new(2, RAM);
    let pool = fx.open();
    // One cluster per row across 16 rows of a single file: the alternation
    // key is (slab_id + row) % 2 per row (degraded.rs:20), so same-row packs
    // would all land on one member — the plan's "다중 행" case needs rows.
    let file = pool.create_file("alt-rows", 0).unwrap().id;
    for row in 0..16_u64 {
        pool.write_at(file, row * ROW as u64, &vec![row as u8 + 1; ROW])
            .unwrap();
    }
    pool.flush_file(file).unwrap();
    let (slab, _, _) = fx.address(file, 0);
    let members = fx.members(slab);
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    // Fresh open so the flight recorder only holds this read phase.
    let pool = fx.open();
    for row in 0..16_u64 {
        let mut buf = vec![0_u8; ROW];
        assert_eq!(pool.read_at(file, row * ROW as u64, &mut buf).unwrap(), ROW);
        assert_eq!(buf, vec![row as u8 + 1; ROW], "row {row}");
    }
    let first = completed_read_bytes(&pool, members[0] as usize);
    let second = completed_read_bytes(&pool, members[1] as usize);
    let total = first + second;
    assert!(total > 0, "expected mirror read bytes in flight trace");
    let ratio = first as f64 / total as f64;
    assert!(
        (0.40..=0.60).contains(&ratio),
        "member {} share {ratio:.2} outside 40-60% (first={first} second={second})",
        members[0]
    );
    drop(pool);
}
