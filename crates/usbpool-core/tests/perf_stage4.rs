use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions,
    PoolOpenOptions, StoredCodec,
};

const STRIPE: u64 = 4096;
const GIB: u64 = 1024 * 1024 * 1024;

struct Fixture {
    dir: tempfile::TempDir,
    roots: [PathBuf; 1],
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        let meta = dir.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE as usize,
                cache_mode: CacheMode::WriteBack,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                payload_mask: false,
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, roots, meta }
    }

    fn open(&self, meta: &Path) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                meta_dir_override: Some(meta.to_path_buf()),
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn db(&self) -> Connection {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }
}

fn zeros(db: &Connection, id: u64) -> Vec<(u64, u64)> {
    let mut statement = db.prepare(
        "SELECT start_stripe, stripe_count FROM zero_ranges WHERE file_id = ?1 ORDER BY start_stripe",
    ).unwrap();
    let rows = statement
        .query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    rows.collect::<rusqlite::Result<_>>().unwrap()
}

fn check_stripe(pool: &PoolEngine, id: u64, idx: u64, byte: u8) {
    let mut buffer = [!0; STRIPE as usize];
    assert_eq!(
        pool.read_at(id, idx * STRIPE, &mut buffer).unwrap(),
        buffer.len()
    );
    assert_eq!(buffer, [byte; STRIPE as usize]);
}

#[test]
fn p3_preallocation_stays_one_row_from_one_to_one_hundred_gib() {
    let mut db_sizes = Vec::new();
    for gib in [1, 10, 100] {
        let fixture = Fixture::new();
        let pool = fixture.open(&fixture.meta);
        let id = pool.create_file("preallocate.bin", 0).unwrap().id;
        let start = Instant::now();
        let entry = pool.set_file_size(id, gib * GIB).unwrap();
        let elapsed = start.elapsed();
        let wal_bytes = fs::metadata(fixture.meta.join("meta.db-wal"))
            .unwrap()
            .len();
        assert_eq!(entry.size, gib * GIB);
        assert_eq!(pool.stats().zero_stripes_skipped, gib * GIB / STRIPE);
        check_stripe(&pool, id, gib * GIB / STRIPE - 1, 0);
        pool.shutdown().unwrap();

        let db = fixture.db();
        let range_rows = zeros(&db, id);
        let extent_rows: u64 = db
            .query_row("SELECT count(*) FROM stripe_map", [], |row| row.get(0))
            .unwrap();
        let db_bytes = fs::metadata(fixture.meta.join("meta.db")).unwrap().len();
        eprintln!("P3 {gib} GiB: {:.3} ms, zero_ranges {}, stripe_map {extent_rows}, DB {db_bytes} B, WAL {wal_bytes} B",
            elapsed.as_secs_f64() * 1000.0, range_rows.len());
        assert_eq!(range_rows, [(0, gib * GIB / STRIPE)]);
        assert_eq!(extent_rows, 0);
        assert!(elapsed < Duration::from_secs(5));
        db_sizes.push(db_bytes);
    }
    assert!(db_sizes.iter().all(|&size| size == db_sizes[0]));
}

#[test]
fn p3_stats_saturate_logical_bytes_for_many_large_allocations() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    let stripes_per_file = i64::MAX as u64 / STRIPE;
    for idx in 0..3 {
        let id = pool.create_file(&format!("large-{idx}.bin"), 0).unwrap().id;
        pool.set_file_size(id, stripes_per_file * STRIPE).unwrap();
    }
    let stats = pool.stats();
    assert_eq!(stats.zero_stripes_skipped, 3 * stripes_per_file);
    assert_eq!(stats.logical_usb_bytes, u64::MAX);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn p3_zero_ranges_split_merge_truncate_and_cascade() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    let id = pool.create_file("range.bin", 0).unwrap().id;
    pool.set_file_size(id, 8 * STRIPE).unwrap();
    pool.write_at(id, 3 * STRIPE, &[42; STRIPE as usize])
        .unwrap();
    pool.flush_file(id).unwrap();
    assert_eq!(zeros(&fixture.db(), id), [(0, 3), (4, 4)]);
    check_stripe(&pool, id, 2, 0);
    check_stripe(&pool, id, 3, 42);
    check_stripe(&pool, id, 4, 0);

    pool.write_at(id, 3 * STRIPE, &[0; STRIPE as usize])
        .unwrap();
    pool.drain_cache().unwrap();
    assert_eq!(zeros(&fixture.db(), id), [(0, 8)]);
    pool.set_file_size(id, 5 * STRIPE + 17).unwrap();
    assert_eq!(zeros(&fixture.db(), id), [(0, 5)]);
    pool.shutdown().unwrap();

    let pool = fixture.open(&fixture.meta);
    check_stripe(&pool, id, 4, 0);
    assert_eq!(pool.read_at(id, 5 * STRIPE, &mut [0; 32]).unwrap(), 17);
    pool.delete_path("range.bin").unwrap();
    assert!(zeros(&fixture.db(), id).is_empty());
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn p3_rebuild_handles_new_and_legacy_backups_without_covering_loss() {
    for legacy in [false, true] {
        let fixture = Fixture::new();
        let pool = fixture.open(&fixture.meta);
        let id = pool.create_file("backup.bin", 0).unwrap().id;
        pool.set_file_size(id, 4 * STRIPE).unwrap();
        let all_zero = pool.create_file("all-zero.bin", 0).unwrap().id;
        pool.set_file_size(all_zero, 2 * STRIPE).unwrap();
        pool.shutdown().unwrap();

        let db = fixture.db();
        if legacy {
            db.execute("DROP TABLE zero_ranges", []).unwrap();
            for (file, stripes) in [(id, &[0, 1, 3][..]), (all_zero, &[0, 1][..])] {
                for idx in stripes {
                    db.execute(
                        "INSERT INTO stripe_map (file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec) VALUES (?1, ?2, 0, 0, 0, ?3)",
                        rusqlite::params![file, idx, StoredCodec::Zero as u8],
                    )
                    .unwrap();
                }
            }
        }
        db.execute(
            "INSERT INTO lost_ranges VALUES (?1, ?2, ?3)",
            rusqlite::params![id, 2 * STRIPE, STRIPE],
        )
        .unwrap();
        drop(db);
        usbpool_core::meta_backup::backup_meta_online_to_members(
            &fixture.meta,
            &[(0, fixture.roots[0].clone())],
            None,
        )
        .unwrap()
        .unwrap();
        fs::remove_file(fixture.roots[0].join("data/file_meta.log")).unwrap();

        let rebuilt = fixture.dir.path().join("rebuilt");
        let report = rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
        assert!(report.used_backup_gen.is_some());
        assert_eq!(report.lost_bytes, STRIPE);
        let db = Connection::open(rebuilt.join("meta.db")).unwrap();
        assert_eq!(
            zeros(&db, id),
            if legacy { vec![] } else { vec![(0, 2), (3, 1)] }
        );
        drop(db);
        let pool = fixture.open(&rebuilt);
        assert_eq!(pool.stats().zero_stripes_skipped, 5);
        assert_eq!(pool.stat_id(all_zero).unwrap().size, 2 * STRIPE);
        check_stripe(&pool, all_zero, 1, 0);
        check_stripe(&pool, id, 0, 0);
        check_stripe(&pool, id, 3, 0);
        assert!(pool.read_at(id, 2 * STRIPE, &mut [0]).is_err());
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn p3_recovery_log_does_not_carry_forward_a_superseded_backup_zero() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    let id = pool.create_file("overwritten-zero.bin", 0).unwrap().id;
    pool.set_file_size(id, 4 * STRIPE).unwrap();
    pool.shutdown().unwrap();
    let backup_dir = fixture.roots[0].join("meta_backups");
    let baseline = fs::read_dir(&backup_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "zst"))
        .max()
        .unwrap();

    let pool = fixture.open(&fixture.meta);
    pool.write_at(id, STRIPE, &[74; STRIPE as usize]).unwrap();
    pool.drain_cache().unwrap();
    pool.shutdown_with_mode(false).unwrap();
    for entry in fs::read_dir(&backup_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() && path != baseline {
            fs::remove_file(path).unwrap();
        }
    }
    fs::remove_file(usbpool_core::io::shard_path(&fixture.roots[0], id)).unwrap();

    let rebuilt = fixture.dir.path().join("missing-overwrite");
    let report = rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
    assert!(report.used_backup_gen.is_some());
    assert_eq!(report.lost_bytes, STRIPE);
    let db = Connection::open(rebuilt.join("meta.db")).unwrap();
    assert_eq!(zeros(&db, id), [(0, 1), (2, 2)]);
    drop(db);
    let pool = fixture.open(&rebuilt);
    check_stripe(&pool, id, 0, 0);
    check_stripe(&pool, id, 2, 0);
    assert!(pool.read_at(id, STRIPE, &mut [0]).is_err());
    pool.shutdown_with_mode(false).unwrap();
}
