use super::support::{completed_ops, make, read, Fixture, ROW};
use rusqlite::Connection;
use std::fs;
use usbpool_core::{
    v6::{allocator::SlabKind, redo::REDO_FILE, stage::STAGE_FILE, STRIPE_SIZE},
    CacheMode, IoTracePhase, PoolEngine, PoolOpenOptions, CLUSTER_SIZE,
};

const RAM: u64 = 64 * 1024 * 1024;

fn completed(pool: &PoolEngine, op: &str) -> usize {
    pool.io_flight_snapshot()
        .events
        .iter()
        .filter(|event| event.phase == IoTracePhase::Done && event.op == op)
        .count()
}

fn staged_clusters(stage: &Connection, file: u64) -> usize {
    stage
        .query_row(
            "SELECT count(*) FROM staged_clusters WHERE file_id=?1",
            [file],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn batched_full_stripe_reads_from_ram_and_recovers_after_durable_flush() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let row = vec![0x35; ROW];
    let redo_len = || fs::metadata(fx.meta.join(REDO_FILE)).unwrap().len();
    let file = pool.create_file("batch", 0).unwrap().id;
    let data = row.repeat(15);
    assert_eq!(pool.write_at(file, 0, &data).unwrap(), data.len());
    assert_eq!(pool.stat_id(file).unwrap().size, data.len() as u64);
    assert_eq!(read(&pool, file), data);
    assert_eq!(redo_len(), 0);
    pool.flush_all().unwrap();
    for logical in (0..data.len() / CLUSTER_SIZE).step_by(ROW / CLUSTER_SIZE) {
        let (slab, stripe, _) = fx.address(file, logical as u64);
        fx.assert_parity(slab, stripe);
    }

    let mut expected = data;
    expected.extend(vec![0x62; ROW + CLUSTER_SIZE]);
    pool.write_at(file, (15 * ROW) as u64, &expected[15 * ROW..])
        .unwrap();
    pool.flush_file(file).unwrap();
    assert_eq!(redo_len(), 0);
    drop(pool);

    let pool = fx.open();
    assert_eq!(read(&pool, file), expected);
    pool.shutdown_with_mode(true).unwrap();
    assert_eq!(redo_len(), 0);
}

#[test]
fn writeback_sequential_writes_bypass_probation_staging() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open_with_cache_mode(Some(CacheMode::WriteBack));
    let file = pool.create_file("sequential", 0).unwrap().id;
    let stage = Connection::open(fx.meta.join(STAGE_FILE)).unwrap();
    let chunk = vec![0x3c; 64 * 1024];
    for offset in (0..3 * ROW).step_by(chunk.len()) {
        pool.write_at(file, offset as u64, &chunk).unwrap();
        // WB keeps the prefix and sequential fragments in RAM at this workload size.
        assert_eq!(staged_clusters(&stage, file), 0, "offset {offset}");
    }
    pool.flush_all().unwrap();
    for logical in (0..3 * ROW / CLUSTER_SIZE).step_by(ROW / CLUSTER_SIZE) {
        let (slab, _, _) = fx.address(file, logical as u64);
        assert_eq!(fx.slab_kind(slab), SlabKind::Large);
    }
    assert_eq!(read(&pool, file), vec![0x3c; 3 * ROW]);
}

/// A08 (fresh+reused) — S rows never need a parity read: fresh drain emits no
/// reads, and a reused slot is overwritten in place with only the changed
/// cluster's CRC patched (plan-02 §4.5). The previous assertion that a reused
/// row must read the parity member encoded the old RAID5-S assumption.
#[test]
fn fresh_small_row_drain_skips_usb_reads_while_reused_row_preserves_parity() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let original = make(&pool, "original", &vec![0x21; CLUSTER_SIZE]);
    let retained_bytes = vec![0x4b; CLUSTER_SIZE];
    let retained = make(&pool, "retained", &retained_bytes);
    let reads = completed(&pool, "read");
    pool.drain_all().unwrap();
    assert_eq!(completed(&pool, "read"), reads);
    let (slab, row, slot) = fx.address(original, 0);
    assert_eq!(fx.address(retained, 0), (slab, row, slot + 1));
    assert_eq!(fx.slab_kind(slab), SlabKind::Small);
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));

    pool.delete_path("original").unwrap();
    let replacement = make(&pool, "replacement", &vec![0x77; CLUSTER_SIZE]);
    let reads_mark = completed_ops(&pool, "read");
    pool.flush_all().unwrap();
    assert_eq!(fx.address(replacement, 0), (slab, row, slot));
    assert_eq!(
        completed_ops(&pool, "read"),
        reads_mark,
        "reused S slot must be rewritten without any prior member read"
    );
    fx.assert_mirror_row(slab, row, fx.stripe_mask(slab, row));
    assert_eq!(read(&pool, retained), retained_bytes);
    let replacement_bytes = vec![0x77; CLUSTER_SIZE];
    assert_eq!(read(&pool, replacement), replacement_bytes);
    pool.shutdown_with_mode(true).unwrap();
    drop(pool);

    for missing in fx.members(slab) {
        let degraded = PoolEngine::open_degraded(
            &fx.without(&[missing]),
            PoolOpenOptions::default().with_read_only(true),
        )
        .unwrap();
        assert_eq!(
            read(&degraded, retained),
            retained_bytes,
            "member {missing}"
        );
        assert_eq!(
            read(&degraded, replacement),
            replacement_bytes,
            "member {missing}"
        );
    }
}

#[test]
fn small_file_writers_progress_with_explicit_flush_and_drain() {
    use std::sync::Barrier;
    use usbpool_core::CacheMode;

    let fx = Fixture::new(3, 0);
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let seed = vec![0x19; CLUSTER_SIZE];
    let first = make(&pool, "flush-first", &seed);
    let make_small = |i: usize| {
        let bytes = vec![i as u8 + 1; CLUSTER_SIZE];
        make(&pool, &format!("small-{i}"), &bytes)
    };
    let mut files = (0..16).map(make_small).collect::<Vec<_>>();
    let start = Barrier::new(4);

    files.extend(std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            start.wait();
            (16..48).map(make_small).collect::<Vec<_>>()
        });
        scope.spawn(|| {
            start.wait();
            pool.flush_file(first).unwrap();
            assert_eq!(read(&pool, first), seed);
        });
        scope.spawn(|| {
            start.wait();
            pool.drain_all().unwrap();
        });
        start.wait();
        writer.join().unwrap()
    }));
    pool.flush_all().unwrap();
    assert_eq!(pool.stats().staged_bytes, 0);
    assert_eq!(read(&pool, first), seed);
    for (i, &file) in files.iter().enumerate() {
        assert_eq!(read(&pool, file), vec![i as u8 + 1; CLUSTER_SIZE]);
    }
    drop(pool);

    let reopened = fx.open();
    assert_eq!(read(&reopened, first), seed);
    for (i, file) in files.into_iter().enumerate() {
        assert_eq!(read(&reopened, file), vec![i as u8 + 1; CLUSTER_SIZE]);
        let (slab, row, _) = fx.address(file, 0);
        fx.assert_parity(slab, row);
    }
}

#[test]
fn write_overlap_check_matches_exact_boundaries() {
    let fx = Fixture::new(3, RAM);
    let pool = fx.open();
    let stage = Connection::open(fx.meta.join(STAGE_FILE)).unwrap();
    let start = ROW;
    let end = start + ROW;
    let input = vec![0x51; STRIPE_SIZE];
    for (name, offset, overlaps) in [
        ("adjacent-before", start - STRIPE_SIZE, false),
        ("overlap-on-right", start - STRIPE_SIZE + 1, true),
        ("exact-start", start, true),
        ("within-predecessor", start + CLUSTER_SIZE, true),
        ("overlap-on-left", end - 1, true),
        ("adjacent-after", end, false),
        ("beyond-predecessor", end + CLUSTER_SIZE, false),
    ] {
        let file = pool.create_file(name, 0).unwrap().id;
        pool.write_at(file, start as u64, &vec![0x32; ROW]).unwrap();
        pool.flush_file(file).unwrap();
        pool.write_at(file, offset as u64, &input).unwrap();
        assert_eq!(staged_clusters(&stage, file) > 0, overlaps, "{name}");
        let mut actual = vec![0; input.len()];
        assert_eq!(
            pool.read_at(file, offset as u64, &mut actual).unwrap(),
            input.len()
        );
        assert_eq!(actual, input, "{name}");
        pool.flush_file(file).unwrap();
    }
}
