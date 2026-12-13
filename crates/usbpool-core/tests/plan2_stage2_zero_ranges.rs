use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{params, Connection};
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions,
    PoolOpenOptions, StoredCodec,
};

const STRIPE: u64 = 4096;

struct Fixture {
    dir: tempfile::TempDir,
    members: [PathBuf; 1],
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let members = [dir.path().join("member")];
        let meta = dir.path().join("meta");
        PoolEngine::init(
            &members,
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
        Self { dir, members, meta }
    }

    fn open(&self, meta: &Path) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.members,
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

    fn wal_bytes(&self) -> u64 {
        fs::metadata(self.meta.join("meta.db-wal")).unwrap().len()
    }
}

fn zeros(db: &Connection, id: u64) -> Vec<(u64, u64)> {
    let mut stmt = db
        .prepare("SELECT start_stripe, stripe_count FROM zero_ranges WHERE file_id = ?1 ORDER BY start_stripe")
        .unwrap();
    stmt.query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn write_stripe(pool: &PoolEngine, id: u64, idx: u64, byte: u8) {
    let data = [byte; STRIPE as usize];
    assert_eq!(pool.write_at(id, idx * STRIPE, &data).unwrap(), data.len());
    pool.drain_cache().unwrap();
}

fn checkpoint(db: &Connection) {
    let busy: u32 = db
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .unwrap();
    assert_eq!(busy, 0);
}

#[test]
fn alternating_ranges_only_write_changed_rows() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    let id = pool.create_file("alternating", 0).unwrap().id;
    let runs = 48;
    pool.set_file_size(id, runs * 4 * STRIPE).unwrap();
    for idx in 0..runs {
        write_stripe(&pool, id, 4 * idx + 3, 53);
    }
    let db = fixture.db();
    let original: Vec<_> = (0..runs).map(|idx| (4 * idx, 3)).collect();
    assert_eq!(zeros(&db, id), original);
    db.execute_batch(
        "CREATE TABLE zero_audit (op TEXT, start INTEGER, count INTEGER);
         CREATE TRIGGER audit_zero_add AFTER INSERT ON zero_ranges
         BEGIN INSERT INTO zero_audit VALUES ('I', NEW.start_stripe, NEW.stripe_count); END;
         CREATE TRIGGER audit_zero_delete AFTER DELETE ON zero_ranges
         BEGIN INSERT INTO zero_audit VALUES ('D', OLD.start_stripe, OLD.stripe_count); END;
         CREATE TRIGGER audit_zero_resize AFTER UPDATE ON zero_ranges
         BEGIN INSERT INTO zero_audit VALUES ('U', NEW.start_stripe, NEW.stripe_count); END;",
    )
    .unwrap();
    let audit = || {
        let mut stmt = db
            .prepare("SELECT op, start, count FROM zero_audit ORDER BY rowid")
            .unwrap();
        let changes = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, u64>(1)?,
                    row.get::<_, u64>(2)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        db.execute("DELETE FROM zero_audit", []).unwrap();
        changes
    };

    write_stripe(&pool, id, runs * 4, 53);
    write_stripe(&pool, id, 3, 74);
    assert_eq!(audit(), []);

    write_stripe(&pool, id, 1, 81);
    let mut split = original.clone();
    split[0].1 = 1;
    split.insert(1, (2, 1));
    assert_eq!(zeros(&db, id), split);
    assert_eq!(audit(), [("U".into(), 0, 1), ("I".into(), 2, 1)]);

    write_stripe(&pool, id, 1, 0);
    assert_eq!(zeros(&db, id), original);
    assert_eq!(audit(), [("U".into(), 0, 3), ("D".into(), 2, 1)]);

    write_stripe(&pool, id, 3, 0);
    let mut merged = original;
    merged[0].1 = 7;
    merged.remove(1);
    assert_eq!(zeros(&db, id), merged);
    assert_eq!(audit(), [("U".into(), 0, 7), ("D".into(), 4, 3)]);
    pool.shutdown().unwrap();
}

#[test]
fn shrinking_one_range_writes_less_wal_than_rewriting_all_ranges() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    let id = pool.create_file("many-ranges", 0).unwrap().id;
    let runs = 4096;
    pool.set_file_size(id, 4 * runs * STRIPE).unwrap();
    pool.shutdown().unwrap();

    // Seed metadata directly so the comparison measures SQLite and the live shrink path.
    let mut db = fixture.db();
    let original: Vec<_> = (0..runs).map(|idx| (4 * idx, 3)).collect();
    let rewrite = |db: &mut Connection, ranges: &[(u64, u64)]| {
        let before = db.total_changes();
        let tx = db.transaction().unwrap();
        tx.execute("DELETE FROM zero_ranges WHERE file_id = ?1", [id])
            .unwrap();
        {
            let mut insert = tx
                .prepare("INSERT INTO zero_ranges VALUES (?1, ?2, ?3)")
                .unwrap();
            for &(start, count) in ranges {
                insert.execute(params![id, start, count]).unwrap();
            }
        }
        tx.commit().unwrap();
        db.total_changes() - before
    };
    rewrite(&mut db, &original);

    let pool = fixture.open(&fixture.meta);
    checkpoint(&db);
    pool.set_file_size(id, (4 * runs - 2) * STRIPE).unwrap();
    let incremental_wal = fixture.wal_bytes();
    let mut shrunk = original.clone();
    shrunk.last_mut().unwrap().1 = 2;
    assert_eq!(zeros(&db, id), shrunk);
    pool.shutdown().unwrap();

    assert_eq!(rewrite(&mut db, &original), 2 * runs);
    checkpoint(&db);
    assert_eq!(rewrite(&mut db, &shrunk), 2 * runs);
    let rewrite_wal = fixture.wal_bytes();
    assert_eq!(zeros(&db, id), shrunk);
    eprintln!("{runs} ranges: incremental WAL {incremental_wal} bytes, full rewrite WAL {rewrite_wal} bytes");
    assert!(incremental_wal > 0 && incremental_wal < rewrite_wal);
}

fn check_contents(pool: &PoolEngine, id: u64, expected: &[u8]) {
    assert_eq!(pool.stat_id(id).unwrap().size, expected.len() as u64);
    let mut actual = vec![0xff; expected.len() + 1];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(&actual[..expected.len()], expected);
}

#[test]
fn legacy_zeros_remain_exact_after_overwrite_resize_reopen_and_rebuild() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    let id = pool.create_file("legacy", 0).unwrap().id;
    pool.set_file_size(id, 8 * STRIPE).unwrap();
    write_stripe(&pool, id, 3, 45);
    pool.shutdown().unwrap();

    let db = fixture.db();
    assert_eq!(zeros(&db, id), [(0, 3), (4, 4)]);
    db.execute(
        "UPDATE zero_ranges SET stripe_count = 1 WHERE file_id = ?1 AND start_stripe = 0",
        [id],
    )
    .unwrap();
    db.execute("INSERT INTO zero_ranges VALUES (?1, 2, 1)", [id])
        .unwrap();
    db.execute(
        "INSERT INTO stripe_map (file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec) VALUES (?1, 1, 0, 0, 0, ?2)",
        params![id, StoredCodec::Zero as u8],
    )
    .unwrap();

    let pool = fixture.open(&fixture.meta);
    let stripe = STRIPE as usize;
    let mut expected = vec![0; 8 * stripe];
    expected[3 * stripe..4 * stripe].fill(45);
    check_contents(&pool, id, &expected);
    assert_eq!(pool.stats().zero_stripes_skipped, 7);

    write_stripe(&pool, id, 1, 32);
    expected[stripe..2 * stripe].fill(32);
    assert_eq!(zeros(&db, id), [(0, 1), (2, 1), (4, 4)]);
    check_contents(&pool, id, &expected);
    pool.set_file_size(id, 3 * STRIPE + 17).unwrap();
    assert_eq!(zeros(&db, id), [(0, 1), (2, 1)]);
    pool.set_file_size(id, 9 * STRIPE).unwrap();
    pool.drain_cache().unwrap();
    expected.truncate(3 * stripe + 17);
    expected.resize(9 * stripe, 0);
    let expected_ranges = [(0, 1), (2, 1), (4, 5)];
    assert_eq!(zeros(&db, id), expected_ranges);
    check_contents(&pool, id, &expected);
    pool.shutdown().unwrap();
    drop(db);

    let pool = fixture.open(&fixture.meta);
    check_contents(&pool, id, &expected);
    assert_eq!(zeros(&fixture.db(), id), expected_ranges);
    pool.shutdown().unwrap();

    fs::remove_dir_all(fixture.members[0].join("meta_backups")).unwrap();
    let rebuilt = fixture.dir.path().join("rebuilt");
    let report = rebuild_meta_from_members(&fixture.members, &rebuilt, false).unwrap();
    assert_eq!(report.lost_bytes, 0);
    let pool = fixture.open(&rebuilt);
    check_contents(&pool, id, &expected);
    assert_eq!(
        zeros(&Connection::open(rebuilt.join("meta.db")).unwrap(), id),
        expected_ranges
    );
    pool.shutdown().unwrap();
}
