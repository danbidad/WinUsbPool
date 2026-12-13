use std::fs;
use std::path::PathBuf;

use rusqlite::Connection;
use usbpool_core::io::shard_path;
use usbpool_core::{
    CacheMode, CompressionCodec, MemberTarget, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;
const HEADER: usize = 44;

fn setup(mode: RaidMode) -> (tempfile::TempDir, Vec<PathBuf>, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let count = if mode == RaidMode::Raid5 { 3 } else { 2 };
    let roots: Vec<_> = (0..count)
        .map(|disk| dir.path().join(format!("member{disk}")))
        .collect();
    let meta = dir.path().join("ssd");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: mode,
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            max_cache_bytes: 16 * STRIPE as u64,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    (dir, roots, meta)
}

fn read_stripe(pool: &PoolEngine, id: u64, index: usize, expected: u8) {
    let mut bytes = [1; STRIPE];
    assert_eq!(
        pool.read_at(id, (index * STRIPE) as u64, &mut bytes)
            .unwrap(),
        STRIPE
    );
    assert_eq!(bytes, [expected; STRIPE]);
}

#[test]
fn missing_mapping_is_reported_without_reclassifying_zero_or_undestaged_stripes() {
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let (_dir, roots, meta) = setup(mode);
        let open = || {
            PoolEngine::open_with_options(
                &roots,
                PoolOpenOptions {
                    cache_mode_override: Some(CacheMode::WriteBack),
                    destage_grace_ms: Some(60_000),
                    auto_tier_enabled_override: Some(false),
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let pool = open();
        let dense = pool.create_file("dense", 0).unwrap().id;
        let sparse = pool.create_file("sparse", 0).unwrap().id;
        pool.write_at(dense, 0, &[77; 3 * STRIPE]).unwrap();
        pool.write_at(sparse, (2 * STRIPE) as u64, &[88; STRIPE])
            .unwrap();
        pool.drain_all().unwrap();
        let pending = pool.create_file("pending", 0).unwrap().id;
        pool.write_at(pending, 0, &[99; STRIPE]).unwrap();
        pool.flush_file(pending).unwrap();
        pool.shutdown_with_mode(false).unwrap();

        let db = Connection::open(meta.join("meta.db")).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM dirty_stripes WHERE file_id=?1",
                [pending],
                |row| row.get::<_, usize>(0)
            )
            .unwrap(),
            1
        );
        assert_eq!(
            db.execute(
                "DELETE FROM stripe_map WHERE file_id=?1 AND stripe_idx=1",
                [dense]
            )
            .unwrap(),
            1
        );
        drop(db);
        let pool = open();
        read_stripe(&pool, dense, 0, 77);
        read_stripe(&pool, dense, 2, 77);
        read_stripe(&pool, sparse, 0, 0);
        read_stripe(&pool, sparse, 1, 0);
        read_stripe(&pool, sparse, 2, 88);
        read_stripe(&pool, pending, 0, 99);
        assert!(matches!(pool.read_at(dense, STRIPE as u64, &mut [0]),
            Err(PoolError::InvalidPoolState(message)) if message.contains("mapping gap at stripe 1")));
        let report = pool.scrub_with_repair(false).unwrap();
        assert_eq!(report.stripes_corrupt, 1);
        assert_eq!(report.errors.len(), 1);
        assert!(report.errors[0].contains(&format!("file {dense}")));
        assert!(report.errors[0].contains("stripes 1..2"));
        pool.shutdown().unwrap();
    }
}

#[test]
fn stale_valid_frame_is_rejected_by_read_scrub_and_partial_write() {
    let (_dir, roots, meta) = setup(RaidMode::Raid0);
    let open = || {
        PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                cache_mode_override: Some(CacheMode::WriteThrough),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let location = |id| {
        Connection::open(meta.join("meta.db"))
            .unwrap()
            .query_row(
                "SELECT disk_idx, disk_offset, write_gen FROM stripe_map WHERE file_id=?1",
                [id],
                |row| {
                    Ok((
                        row.get::<_, usize>(0)?,
                        row.get::<_, usize>(1)?,
                        row.get::<_, u64>(2)?,
                    ))
                },
            )
            .unwrap()
    };
    let pool = open();
    let id = pool.create_file("stale", 0).unwrap().id;
    pool.write_at(id, 0, &[11; STRIPE]).unwrap();
    let first = location(id);
    let old = fs::read(shard_path(&roots[first.0], id)).unwrap();
    pool.write_at(id, 0, &[22; STRIPE]).unwrap();
    let second = location(id);
    assert!(second.2 > first.2);
    pool.shutdown().unwrap();

    let current = shard_path(&roots[second.0], id);
    let mut bytes = fs::read(&current).unwrap();
    bytes[second.1 - HEADER..second.1 + STRIPE]
        .copy_from_slice(&old[first.1 - HEADER..first.1 + STRIPE]);
    fs::write(current, bytes).unwrap();

    let pool = open();
    let error = pool.read_at(id, 0, &mut [0; STRIPE]).unwrap_err();
    assert!(error.to_string().contains("write generation mismatch"));
    let report = pool.scrub_with_repair(false).unwrap();
    assert_eq!(report.stripes_checked, 1);
    assert_eq!(report.stripes_corrupt, 1);
    assert!(report.errors[0].contains("write generation mismatch"));
    let error = pool.write_at(id, 3, &[33]).unwrap_err();
    assert!(error.to_string().contains("write generation mismatch"));
    assert_eq!(location(id), second);
    pool.shutdown().unwrap();
}

#[test]
fn relocation_commits_the_generation_of_the_destination_frame() {
    let (_dir, roots, meta) = setup(RaidMode::Raid0);
    let pool = PoolEngine::open(&roots).unwrap();
    let id = pool.create_file("relocate", 0).unwrap().id;
    pool.write_at(id, 0, &[22; STRIPE]).unwrap();
    pool.shutdown().unwrap();
    let location = || {
        Connection::open(meta.join("meta.db"))
            .unwrap()
            .query_row(
                "SELECT disk_idx, disk_offset, write_gen FROM stripe_map WHERE file_id=?1",
                [id],
                |row| {
                    Ok((
                        row.get::<_, usize>(0)?,
                        row.get::<_, usize>(1)?,
                        row.get::<_, u64>(2)?,
                    ))
                },
            )
            .unwrap()
    };
    let source = location();
    let result =
        PoolEngine::remove_member(&meta, &roots, MemberTarget::Id(source.0 as u32), |_| {})
            .unwrap();
    assert_eq!(result.moved_stripes, 1);
    let destination = location();
    assert_ne!(source.0, destination.0);
    assert!(destination.2 > source.2);
    let bytes = fs::read(shard_path(&roots[destination.0], id)).unwrap();
    assert_eq!(
        u64::from_le_bytes(
            bytes[destination.1 - HEADER + 28..destination.1 - HEADER + 36]
                .try_into()
                .unwrap()
        ),
        destination.2
    );
    let pool = PoolEngine::open(&[roots[destination.0].clone()]).unwrap();
    read_stripe(&pool, id, 0, 22);
    assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
    pool.shutdown().unwrap();
}

#[test]
fn legacy_metadata_keeps_implicit_zero_coverage_and_accepts_framed_data() {
    let (_dir, roots, meta) = setup(RaidMode::Raid0);
    let pool = PoolEngine::open(&roots).unwrap();
    let id = pool.create_file("legacy", 0).unwrap().id;
    pool.write_at(id, 0, &[22; 2 * STRIPE]).unwrap();
    pool.shutdown().unwrap();
    let db = Connection::open(meta.join("meta.db")).unwrap();
    db.execute_batch(
        "ALTER TABLE meta_state DROP COLUMN explicit_zero_coverage;
         ALTER TABLE stripe_map DROP COLUMN write_gen;
         ALTER TABLE parity_group_stripes DROP COLUMN write_gen;",
    )
    .unwrap();
    db.execute(
        "DELETE FROM stripe_map WHERE file_id=?1 AND stripe_idx=1",
        [id],
    )
    .unwrap();
    drop(db);

    let pool = PoolEngine::open(&roots).unwrap();
    read_stripe(&pool, id, 0, 22);
    read_stripe(&pool, id, 1, 0);
    assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
    pool.shutdown().unwrap();
    let db = Connection::open(meta.join("meta.db")).unwrap();
    assert_eq!(
        db.query_row("SELECT explicit_zero_coverage FROM meta_state", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM zero_ranges", [], |row| row
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
}
