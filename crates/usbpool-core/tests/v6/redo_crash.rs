use super::support::{make, read, Fixture};
use std::{fs, io::Write};
use usbpool_core::{
    v6::{
        allocator::SlabKind,
        crc32c::nonzero_crc32c,
        redo::{RedoJournal, RedoKind, RedoMemberWrite, RedoRecord, REDO_FILE},
        STRIPE_CLUSTERS,
    },
    PoolEngine, PoolError, PoolOpenOptions, SuperblockV6, CLUSTER_SIZE,
};

pub fn log_overwrite(fx: &Fixture, file: u64, replacement: u8) -> RedoRecord {
    let (slab, row, slot) = fx.address(file, 0);
    let members = fx.members(slab);
    let parity = members[usize::from(row) % members.len()];
    let data = members
        .iter()
        .copied()
        .filter(|id| *id != parity)
        .nth(slot / STRIPE_CLUSTERS)
        .unwrap();
    let column = slot % STRIPE_CLUSTERS;
    let start = column * CLUSTER_SIZE;
    let end = start + CLUSTER_SIZE;
    let (old, mut data_crcs) = fx.read_row(data, slab, row);
    let (old_parity, mut parity_crcs) = fx.read_row(parity, slab, row);
    let fresh = vec![replacement; CLUSTER_SIZE];
    let new_parity: Vec<u8> = old[start..end]
        .iter()
        .zip(&old_parity[start..end])
        .zip(&fresh)
        .map(|((d, p), n)| d ^ p ^ n)
        .collect();
    data_crcs[column] = nonzero_crc32c(&fresh);
    parity_crcs[column] = nonzero_crc32c(&new_parity);
    let block = SuperblockV6::read_member_root(&fx.roots[0]).unwrap();
    let (seq, generation) = fx
        .db()
        .query_row("SELECT last_tx_seq, pool_gen FROM pool_state", [], |r| {
            Ok((r.get::<_, u64>(0)?, r.get(1)?))
        })
        .unwrap();
    let record = RedoRecord {
        kind: RedoKind::Rmw,
        flags: 0,
        tx_seq: seq + 1,
        pool_id: block.pool_id,
        pool_gen: generation,
        slab_id: slab,
        stripe_idx: row,
        member_writes: vec![
            RedoMemberWrite {
                member_id: data,
                cluster_mask: 1 << column,
                row_crcs: data_crcs,
                data_bytes: fresh,
            },
            RedoMemberWrite {
                member_id: parity,
                cluster_mask: 1 << column,
                row_crcs: parity_crcs,
                data_bytes: new_parity,
            },
        ],
    };
    RedoJournal::open(&fx.meta)
        .unwrap()
        .append_and_sync(&record)
        .unwrap();
    record
}

/// Mirror counterpart of `log_overwrite` (A17/A19): an S-slab overwrite is two
/// identical member writes (same mask/data/crcs, distinct member ids) — no
/// parity column is involved (plan-02 §4.5/§4.6).
pub fn log_mirror_overwrite(fx: &Fixture, file: u64, replacement: u8) -> RedoRecord {
    let record = mirror_overwrite(fx, file, replacement);
    RedoJournal::open(&fx.meta)
        .unwrap()
        .append_and_sync(&record)
        .unwrap();
    record
}

pub(super) fn mirror_overwrite(fx: &Fixture, file: u64, replacement: u8) -> RedoRecord {
    let (slab, row, slot) = fx.address(file, 0);
    assert_eq!(
        fx.slab_kind(slab),
        SlabKind::Small,
        "log_mirror_overwrite requires an S slab"
    );
    let members = fx.members(slab);
    assert_eq!(members.len(), 2, "mirror slab must have K=2");
    let column = slot % STRIPE_CLUSTERS;
    let (_, mut crcs) = fx.read_row(members[0], slab, row);
    let fresh = vec![replacement; CLUSTER_SIZE];
    crcs[column] = nonzero_crc32c(&fresh);
    let block = SuperblockV6::read_member_root(&fx.roots[0]).unwrap();
    let (seq, generation) = fx
        .db()
        .query_row("SELECT last_tx_seq, pool_gen FROM pool_state", [], |r| {
            Ok((r.get::<_, u64>(0)?, r.get(1)?))
        })
        .unwrap();
    let make_write = |member_id| RedoMemberWrite {
        member_id,
        cluster_mask: 1 << column,
        row_crcs: crcs,
        data_bytes: fresh.clone(),
    };
    RedoRecord {
        kind: RedoKind::Rmw,
        flags: 0,
        tx_seq: seq + 1,
        pool_id: block.pool_id,
        pool_gen: generation,
        slab_id: slab,
        stripe_idx: row,
        member_writes: members.iter().copied().map(make_write).collect(),
    }
}

fn assert_replayed(fx: &Fixture, pool: &PoolEngine, file: u64, record: &RedoRecord) {
    assert_eq!(read(pool, file), vec![88; CLUSTER_SIZE]);
    assert_eq!(fs::metadata(fx.meta.join(REDO_FILE)).unwrap().len(), 0);
    fx.assert_parity(record.slab_id, record.stripe_idx);
}

fn assert_mirror_replayed(fx: &Fixture, pool: &PoolEngine, file: u64, record: &RedoRecord) {
    assert_eq!(read(pool, file), vec![88; CLUSTER_SIZE]);
    assert_eq!(fs::metadata(fx.meta.join(REDO_FILE)).unwrap().len(), 0);
    fx.assert_mirror_row(
        record.slab_id,
        record.stripe_idx,
        fx.stripe_mask(record.slab_id, record.stripe_idx),
    );
}

#[test]
fn redo_replays_unapplied_partial_degraded_and_truncated_tail() {
    for (partial, missing, truncated) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (false, false, true),
    ] {
        let fx = Fixture::new(3, 64 * 1024 * 1024);
        let pool = fx.open();
        let file = make(&pool, "redo", &vec![17; CLUSTER_SIZE]);
        let neighbor_bytes = vec![0x5e; CLUSTER_SIZE];
        let neighbor = make(&pool, "shared-row-neighbor", &neighbor_bytes);
        pool.flush_all().unwrap();
        let (slab, row, slot) = fx.address(file, 0);
        assert_eq!(fx.address(neighbor, 0), (slab, row, slot + 1));
        drop(pool);
        let mut record = log_overwrite(&fx, file, 88);
        if partial {
            fx.apply_one_write(record.slab_id, record.stripe_idx, &record.member_writes[0]);
        }
        if truncated {
            let mut torn = record.clone();
            torn.tx_seq += 1;
            let encoded = torn.encode().unwrap();
            let mut log = fs::OpenOptions::new()
                .append(true)
                .open(fx.meta.join(REDO_FILE))
                .unwrap();
            log.write_all(&encoded[..encoded.len() - 6]).unwrap();
            log.sync_all().unwrap();
        }
        let pool = if missing {
            let pool = fx.degraded(record.member_writes[1].member_id);
            assert_eq!(read(&pool, file), vec![88; CLUSTER_SIZE]);
            assert_eq!(read(&pool, neighbor), neighbor_bytes);
            assert_eq!(pool.resync_members(&fx.roots).unwrap(), 1);
            pool
        } else {
            fx.open()
        };
        assert_replayed(&fx, &pool, file, &record);
        assert_eq!(read(&pool, neighbor), neighbor_bytes);
        record.pool_gen = pool.live_metadata().unwrap().pool_gen;
        drop(pool);
        // Restore the already committed journal record to verify idempotence.
        RedoJournal::open(&fx.meta)
            .unwrap()
            .append_and_sync(&record)
            .unwrap();
        let pool = fx.open();
        assert_replayed(&fx, &pool, file, &record);
        assert_eq!(read(&pool, neighbor), neighbor_bytes);
    }
}

/// A17 (mirror) — unapplied, partially applied and degraded
/// mirror redo records replay idempotently; the replayed row is verified as a
/// mirror pair (both copies + CRCs), not as parity.
#[test]
fn redo_replays_mirror_unapplied_partial_and_degraded() {
    for (partial, missing) in [(false, false), (true, false), (true, true)] {
        let fx = Fixture::new(3, 64 * 1024 * 1024);
        let pool = fx.open();
        let file = make(&pool, "mirror-redo", &vec![17; CLUSTER_SIZE]);
        let neighbor_bytes = vec![0x5e; CLUSTER_SIZE];
        let neighbor = make(&pool, "mirror-neighbor", &neighbor_bytes);
        pool.flush_all().unwrap();
        let (slab, row, slot) = fx.address(file, 0);
        assert_eq!(fx.address(neighbor, 0), (slab, row, slot + 1));
        assert_eq!(fx.slab_kind(slab), SlabKind::Small);
        drop(pool);
        let mut record = log_mirror_overwrite(&fx, file, 88);
        if partial {
            fx.apply_one_write(record.slab_id, record.stripe_idx, &record.member_writes[0]);
        }
        let pool = if missing {
            let pool = fx.degraded(record.member_writes[1].member_id);
            assert_eq!(read(&pool, file), vec![88; CLUSTER_SIZE]);
            assert_eq!(read(&pool, neighbor), neighbor_bytes);
            assert_eq!(pool.resync_members(&fx.roots).unwrap(), 1);
            pool
        } else {
            fx.open()
        };
        assert_mirror_replayed(&fx, &pool, file, &record);
        assert_eq!(read(&pool, neighbor), neighbor_bytes);
        record.pool_gen = pool.live_metadata().unwrap().pool_gen;
        drop(pool);
        // Restore the already committed journal record to verify idempotence.
        RedoJournal::open(&fx.meta)
            .unwrap()
            .append_and_sync(&record)
            .unwrap();
        let pool = fx.open();
        assert_mirror_replayed(&fx, &pool, file, &record);
        assert_eq!(read(&pool, neighbor), neighbor_bytes);
    }
}

fn mirror_redo_fixture() -> (Fixture, u64) {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let file = make(&pool, "a19", &vec![0x51; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    drop(pool);
    assert_eq!(fs::metadata(fx.meta.join(REDO_FILE)).unwrap().len(), 0);
    (fx, file)
}

fn append_raw_redo(fx: &Fixture, bytes: &[u8]) {
    let mut log = fs::OpenOptions::new()
        .append(true)
        .open(fx.meta.join(REDO_FILE))
        .unwrap();
    log.write_all(bytes).unwrap();
    log.sync_all().unwrap();
}

fn assert_mirror_value(fx: &Fixture, file: u64, expected: u8) {
    let (slab, row, slot) = fx.address(file, 0);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
    let start = slot * CLUSTER_SIZE;
    for member in fx.members(slab) {
        let (data, crcs) = fx.read_row(member, slab, row);
        let cluster = &data[start..start + CLUSTER_SIZE];
        assert!(cluster.iter().all(|&byte| byte == expected));
        assert_eq!(crcs[slot], nonzero_crc32c(cluster));
    }
}

fn assert_redo_reopens(fx: &Fixture, file: u64, expected: u8) {
    for _ in 0..2 {
        let pool = fx.open();
        assert_eq!(read(&pool, file), vec![expected; CLUSTER_SIZE]);
        assert_mirror_value(fx, file, expected);
        assert_eq!(fs::metadata(fx.meta.join(REDO_FILE)).unwrap().len(), 0);
    }
}

#[test]
fn a19_torn_mirror_redo_without_complete_record_keeps_old_value() {
    let (fx, file) = mirror_redo_fixture();
    let encoded = mirror_overwrite(&fx, file, 0x52).encode().unwrap();
    append_raw_redo(&fx, &encoded[..encoded.len() - 6]);
    assert_redo_reopens(&fx, file, 0x51);
}

#[test]
fn a19_complete_mirror_redo_before_torn_next_record_replays_once() {
    let (fx, file) = mirror_redo_fixture();
    let complete = log_mirror_overwrite(&fx, file, 0x52);
    let mut torn = mirror_overwrite(&fx, file, 0x53);
    torn.tx_seq = complete.tx_seq + 1;
    let encoded = torn.encode().unwrap();
    append_raw_redo(&fx, &encoded[..encoded.len() - 6]);
    assert_redo_reopens(&fx, file, 0x52);
}

#[test]
fn a19_complete_mirror_redo_with_bad_crc_preserves_recovery_evidence() {
    let (fx, file) = mirror_redo_fixture();
    let record = mirror_overwrite(&fx, file, 0x52);
    let mut encoded = record.encode().unwrap();
    let stored_crc = encoded.len() - 8;
    encoded[stored_crc] ^= 1;
    append_raw_redo(&fx, &encoded);
    let last_tx = || {
        fx.db()
            .query_row("SELECT last_tx_seq FROM pool_state", [], |row| {
                row.get::<_, u64>(0)
            })
            .unwrap()
    };
    assert_eq!(last_tx(), record.tx_seq - 1);
    for _ in 0..2 {
        let result = PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                device_identity_overrides: fx.identities.clone(),
                ..Default::default()
            },
        );
        assert!(
            matches!(&result, Err(PoolError::InvalidPoolState(message))
                if message.contains("redo record checksum")),
            "expected redo checksum failure, got {:?}",
            result.err()
        );
        assert_eq!(fs::read(fx.meta.join(REDO_FILE)).unwrap(), encoded);
        assert_eq!(last_tx(), record.tx_seq - 1);
        assert_mirror_value(&fx, file, 0x51);
    }
}
