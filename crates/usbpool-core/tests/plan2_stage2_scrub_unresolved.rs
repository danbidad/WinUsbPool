use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, RaidMode, ScrubMode, ScrubOptions,
    ScrubReport,
};

const STRIPE: usize = 4096;

struct Fixture {
    roots: Vec<PathBuf>,
    meta: PathBuf,
    _temp: TempDir,
}

impl Fixture {
    fn new(mode: RaidMode) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let members = if mode == RaidMode::Raid5 { 3 } else { 1 };
        let roots: Vec<_> = (0..members)
            .map(|index| temp.path().join(format!("member-{index}")))
            .collect();
        let meta = temp.path().join("metadata");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                raid_mode: mode,
                allow_shared_device_for_test: true,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                payload_mask: false,
                meta_dir: Some(meta.clone()),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        Self {
            roots,
            meta,
            _temp: temp,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn db(&self) -> Connection {
        Connection::open(self.meta.join("meta.db")).unwrap()
    }

    fn seed(&self, stripe_count: usize) -> u64 {
        let pool = self.open();
        let id = pool.create_file("data.bin", 0).unwrap().id;
        let data = vec![0x29; stripe_count * STRIPE];
        assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
        pool.shutdown().unwrap();
        id
    }

    fn corrupt_first_stripe(&self, id: u64) {
        let (disk, offset, len): (usize, u64, u64) = self
            .db()
            .query_row(
                "SELECT disk_idx, disk_offset, stored_len FROM stripe_map
                 WHERE file_id = ?1 AND stripe_idx = 0",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(len, STRIPE as u64);
        let last_byte = offset + len - 1;
        let mut shard = OpenOptions::new()
            .read(true)
            .write(true)
            .open(shard_path(&self.roots[disk], id))
            .unwrap();
        shard.seek(SeekFrom::Start(last_byte)).unwrap();
        let mut byte = [0];
        shard.read_exact(&mut byte).unwrap();
        shard.seek(SeekFrom::Start(last_byte)).unwrap();
        shard.write_all(&[byte[0] ^ 1]).unwrap();
        shard.sync_all().unwrap();
    }
}

fn scrub(pool: &PoolEngine, mode: ScrubMode, repair: bool) -> ScrubReport {
    pool.scrub_cancellable(
        ScrubOptions {
            mode,
            repair,
            ..ScrubOptions::default()
        },
        &AtomicBool::new(false),
    )
    .unwrap()
}

fn assert_clean_skip(report: ScrubReport) {
    assert_eq!(report.stripes_checked, 0);
    assert!(report.skipped_unchanged_stripes >= 1);
    assert_eq!(report.stripes_corrupt, 0);
    assert_eq!(report.previous_unresolved_errors, 0);
    assert_eq!(report.new_errors, 0);
    assert!(report.errors.is_empty());
}

#[test]
fn raid0_corruption_is_rechecked_until_the_replacement_is_verified() {
    let fixture = Fixture::new(RaidMode::Raid0);
    let id = fixture.seed(1);
    fixture.corrupt_first_stripe(id);
    let pool = fixture.open();

    let full = scrub(&pool, ScrubMode::Full, false);
    assert!(full.stripes_checked >= 1);
    assert_eq!(full.stripes_corrupt, 1);
    assert_eq!(full.new_errors, 1);
    assert_eq!(full.previous_unresolved_errors, 0);

    let incremental = scrub(&pool, ScrubMode::Incremental, false);
    assert_eq!(incremental.skipped_unchanged_stripes, 0);
    assert!(incremental.stripes_checked >= 1);
    assert_eq!(incremental.stripes_corrupt, 1);
    assert_eq!(incremental.previous_unresolved_errors, 1);
    assert_eq!(incremental.new_errors, 0);

    let full = scrub(&pool, ScrubMode::Full, false);
    assert_eq!(full.stripes_corrupt, 1);
    assert_eq!(full.previous_unresolved_errors, 1);
    assert_eq!(full.new_errors, 0);

    let replacement = [0x47; STRIPE];
    assert_eq!(pool.write_at(id, 0, &replacement).unwrap(), STRIPE);
    let verified = scrub(&pool, ScrubMode::Incremental, false);
    assert!(verified.stripes_checked >= 1);
    assert_eq!(verified.stripes_corrupt, 0);
    assert!(verified.errors.is_empty());
    let mut actual = [0; STRIPE];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), STRIPE);
    assert_eq!(actual, replacement);
    assert_clean_skip(scrub(&pool, ScrubMode::Incremental, false));
    pool.shutdown().unwrap();
}

#[test]
fn raid5_incremental_repairs_and_verifies_previous_corruption() {
    let fixture = Fixture::new(RaidMode::Raid5);
    let id = fixture.seed(1);
    fixture.corrupt_first_stripe(id);
    let pool = fixture.open();

    let full = scrub(&pool, ScrubMode::Full, false);
    assert_eq!(full.stripes_corrupt, 1);
    assert_eq!(full.new_errors, 1);
    assert_eq!(full.errors.len(), 1);
    let repaired = scrub(&pool, ScrubMode::Incremental, true);
    assert_eq!(repaired.skipped_unchanged_stripes, 0);
    assert_eq!(repaired.stripes_checked, 1);
    assert_eq!(repaired.stripes_repaired, 1);
    assert_eq!(repaired.previous_unresolved_errors, 0);
    assert_eq!(repaired.new_errors, 0);
    assert!(repaired.errors.is_empty());
    assert_clean_skip(scrub(&pool, ScrubMode::Incremental, false));
    let mut actual = [0; STRIPE];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), STRIPE);
    assert_eq!(actual, [0x29; STRIPE]);
    pool.shutdown().unwrap();
}

#[test]
fn lost_ranges_force_every_incremental_scan_even_after_clean_verification() {
    let fixture = Fixture::new(RaidMode::Raid0);
    let id = fixture.seed(2);
    let pool = fixture.open();
    let clean = scrub(&pool, ScrubMode::Full, false);
    assert_eq!(clean.stripes_checked, 2);
    assert_eq!(clean.stripes_corrupt, 0);
    pool.shutdown().unwrap();

    let db = fixture.db();
    let clean_ns: i64 = db
        .query_row(
            "SELECT last_clean_ns FROM scrub_file_state WHERE file_id = ?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    // Model a recovered file with a hole in the second stripe.
    db.execute(
        "DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 1",
        [id],
    )
    .unwrap();
    db.execute(
        "INSERT INTO lost_ranges VALUES (?1, ?2, ?2)",
        rusqlite::params![id, STRIPE],
    )
    .unwrap();

    let pool = fixture.open();
    for _ in 0..2 {
        let report = scrub(&pool, ScrubMode::Incremental, false);
        assert_eq!(report.skipped_unchanged_stripes, 0);
        assert_eq!(report.stripes_checked, 1);
        assert_eq!(report.stripes_corrupt, 1);
        assert_eq!(report.previous_unresolved_errors, 1);
        assert_eq!(report.new_errors, 0);
        assert_eq!(report.errors.len(), 1);
        assert!(report.errors[0].contains("unrecovered lost data"));
    }
    let (verified_ns, checked_ns): (i64, i64) = db
        .query_row(
            "SELECT last_clean_ns, last_scrubbed_ns FROM scrub_file_state WHERE file_id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(verified_ns, clean_ns);
    assert!(checked_ns > verified_ns);
    pool.shutdown().unwrap();
}

#[test]
fn legacy_file_state_is_backfilled_once_and_tracks_unresolved_generation_zero() {
    let fixture = Fixture::new(RaidMode::Raid0);
    let id = fixture.seed(1);
    let pool = fixture.open();
    assert_eq!(scrub(&pool, ScrubMode::Full, false).stripes_checked, 1);
    pool.shutdown().unwrap();
    fixture
        .db()
        .execute_batch(
            "UPDATE nodes SET last_write_gen = 0;
         UPDATE scrub_file_state SET last_scrubbed_gen = 0;
         ALTER TABLE scrub_file_state DROP COLUMN last_clean_gen;
         ALTER TABLE scrub_file_state DROP COLUMN last_clean_ns;
         ALTER TABLE scrub_file_state DROP COLUMN unresolved_gen;
         ALTER TABLE scrub_file_state DROP COLUMN unresolved_errors;",
        )
        .unwrap();

    let pool = fixture.open();
    assert_clean_skip(scrub(&pool, ScrubMode::Incremental, false));
    pool.shutdown().unwrap();
    fixture.corrupt_first_stripe(id);

    let pool = fixture.open();
    let failed_repair = scrub(&pool, ScrubMode::Full, true);
    assert_eq!(failed_repair.stripes_corrupt, 1);
    assert_eq!(failed_repair.stripes_repaired, 0);
    assert_eq!(failed_repair.new_errors, 1);
    pool.shutdown().unwrap();

    let pool = fixture.open();
    let report = scrub(&pool, ScrubMode::Incremental, false);
    assert_eq!(report.skipped_unchanged_stripes, 0);
    assert_eq!(report.stripes_corrupt, 1);
    assert_eq!(report.previous_unresolved_errors, 1);
    assert_eq!(report.new_errors, 0);
    pool.shutdown().unwrap();
}
