use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::pack::pack_path;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode, ScrubMode,
    ScrubOptions, ScrubReport,
};

const STRIPE: usize = 4096;
const OBJECTS: usize = 100;

struct Fixture {
    _temp: tempfile::TempDir,
    roots: [PathBuf; 2],
    db: PathBuf,
    mode: RaidMode,
}

impl Fixture {
    fn new(mode: RaidMode) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member0"), temp.path().join("member1")];
        let metadata = temp.path().join("metadata");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(metadata.clone()),
                stripe_size: STRIPE,
                raid_mode: mode,
                cache_mode: CacheMode::WriteThrough,
                max_cache_bytes: 0,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                pack_replication: 2,
                allow_shared_device_for_test: true,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        Self {
            _temp: temp,
            roots,
            db: metadata.join("meta.db"),
            mode,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_retry_delays(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
            vec![Duration::from_millis(25); 240],
        )
        .unwrap()
    }

    fn db(&self) -> Connection {
        let db = Connection::open(&self.db).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }

    fn write(&self, pool: &PoolEngine, id: u64, value: u8) {
        let len = if self.mode == RaidMode::Raid5 {
            STRIPE
        } else {
            128
        };
        assert_eq!(pool.write_at(id, 0, &vec![value; len]).unwrap(), len);
        pool.flush_file(id).unwrap();
    }

    fn seed(&self, count: usize) -> Vec<u64> {
        let pool = self.open();
        let ids = (0..count)
            .map(|idx| {
                let id = pool.create_file(&format!("file-{idx}"), 0).unwrap().id;
                self.write(&pool, id, 0x23);
                id
            })
            .collect();
        pool.shutdown().unwrap();
        ids
    }

    fn physical_location(&self, ordinal: usize) -> (u64, usize, PathBuf, u64) {
        if self.mode == RaidMode::Raid5 {
            let (id, disk, offset): (u64, usize, u64) = self
                .db()
                .query_row(
                    "SELECT group_id, parity_disk, parity_offset FROM parity_groups
                     ORDER BY group_id LIMIT 1 OFFSET ?1",
                    [ordinal],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            (
                id,
                disk,
                self.roots[disk].join("data/parity.par"),
                offset + 64,
            )
        } else {
            let (id, disk): (u64, usize) = self
                .db()
                .query_row(
                    "SELECT pack_id, disk_idx FROM small_packs ORDER BY pack_id LIMIT 1 OFFSET ?1",
                    [ordinal],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            let path = pack_path(&self.roots[disk], id);
            let offset = fs::metadata(&path).unwrap().len() - 1;
            (id, disk, path, offset)
        }
    }

    fn expire_physical_records(&self, offset: usize, count: usize) {
        let (table, key) = if self.mode == RaidMode::Raid5 {
            ("parity_scrub_state", "group_id")
        } else {
            ("pack_scrub_state", "pack_id")
        };
        assert_eq!(
            self.db()
                .execute(
                    &format!(
                        "UPDATE {table} SET last_verified_at_ns = 1
                     WHERE {key} IN (SELECT {key} FROM {table} ORDER BY {key} LIMIT ?1 OFFSET ?2)"
                    ),
                    [count, offset],
                )
                .unwrap(),
            count,
        );
    }

    fn last_verified(&self, id: u64) -> (String, i64, bool) {
        let query = if self.mode == RaidMode::Raid5 {
            "SELECT last_verified_sig, last_verified_at_ns, unresolved
             FROM parity_scrub_state WHERE group_id = ?1"
        } else {
            "SELECT last_verified_sig, last_verified_at_ns, unresolved
             FROM pack_scrub_state WHERE pack_id = ?1"
        };
        self.db()
            .query_row(query, [id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap()
    }

    fn assert_counts(&self, report: &ScrubReport, checked: u64, skipped: u64) {
        if self.mode == RaidMode::Raid5 {
            assert_eq!(report.parity_checked, checked, "{report:?}");
            assert_eq!(
                report.skipped_unchanged_parity_groups, skipped,
                "{report:?}"
            );
            assert_eq!(report.packs_checked, 0, "{report:?}");
        } else {
            assert_eq!(report.packs_checked, checked, "{report:?}");
            assert_eq!(report.skipped_unchanged_packs, skipped, "{report:?}");
            assert_eq!(report.parity_checked, 0, "{report:?}");
        }
    }
}

fn options(mode: ScrubMode) -> ScrubOptions {
    ScrubOptions {
        repair: false,
        mode,
        batch_size: 3,
        ..ScrubOptions::default()
    }
}

fn bytes_read(pool: &PoolEngine) -> u64 {
    pool.stats().disks.iter().map(|disk| disk.bytes_read).sum()
}

fn measure(pool: &PoolEngine, options: ScrubOptions) -> (ScrubReport, u64) {
    let before = bytes_read(pool);
    let report = pool
        .scrub_cancellable(options, &AtomicBool::new(false))
        .unwrap();
    (report, bytes_read(pool) - before)
}

fn flip_byte(path: &Path, offset: u64) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0];
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[byte[0] ^ 1]).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn physical_reads_follow_zero_one_and_all_percent_changes() {
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(mode);
        let ids = fixture.seed(OBJECTS);
        let full = options(ScrubMode::Full);
        let incremental = options(ScrubMode::Incremental);
        let pool = fixture.open();
        let (report, full_bytes) = measure(&pool, full.clone());
        fixture.assert_counts(&report, OBJECTS as u64, 0);
        assert!(report.errors.is_empty(), "{report:?}");
        assert!(full_bytes > 0);
        pool.shutdown().unwrap();

        for (changed, value) in [(0, 0), (1, 0x34), (OBJECTS, 0x45)] {
            if changed > 0 {
                let writer = fixture.open();
                for &id in ids.iter().rev().take(changed) {
                    fixture.write(&writer, id, value);
                }
                // The fixture keeps healthy parity frames at the same offsets.
                // The explicit file flush already committed the new generation.
                writer.shutdown_with_mode(mode != RaidMode::Raid5).unwrap();
            }
            let pool = fixture.open();
            let (report, bytes) = measure(&pool, incremental.clone());
            fixture.assert_counts(&report, changed as u64, (OBJECTS - changed) as u64);
            assert!(report.errors.is_empty(), "{report:?}");
            if mode == RaidMode::Raid5 {
                assert_eq!(report.stripes_checked, changed as u64);
                assert_eq!(report.skipped_unchanged_stripes, (OBJECTS - changed) as u64);
            }
            match changed {
                0 => assert_eq!(bytes, 0),
                1 => assert!(bytes > 0 && bytes < full_bytes / 10),
                _ => assert!((full_bytes * 9 / 10..=full_bytes * 11 / 10).contains(&bytes)),
            }
            eprintln!(
                "{mode:?} {changed}% changed: {bytes}/{full_bytes} bytes, stripes {}/{}, packs {}/{}, parity {}/{} (checked/skipped)",
                report.stripes_checked,
                report.skipped_unchanged_stripes,
                report.packs_checked,
                report.skipped_unchanged_packs,
                report.parity_checked,
                report.skipped_unchanged_parity_groups,
            );
            pool.shutdown().unwrap();
        }
    }
}

#[test]
fn unresolved_pack_and_parity_are_repaired_then_skipped() {
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(mode);
        fixture.seed(5);
        let full = options(ScrubMode::Full);
        let incremental = options(ScrubMode::Incremental);
        let pool = fixture.open();
        fixture.assert_counts(&measure(&pool, full.clone()).0, 5, 0);
        let (id, _, path, offset) = fixture.physical_location(1);
        let verified = fixture.last_verified(id);
        assert!(!verified.0.is_empty());
        assert!(verified.1 > 0 && !verified.2);
        flip_byte(&path, offset);

        let discovered = measure(&pool, full).0;
        assert_eq!(
            discovered.packs_corrupt + discovered.parity_corrupt,
            1,
            "{discovered:?}"
        );
        assert_eq!(discovered.new_errors, 1, "{discovered:?}");
        assert_eq!(fixture.last_verified(id), (verified.0, verified.1, true));
        let still_damaged = measure(&pool, incremental.clone()).0;
        fixture.assert_counts(&still_damaged, 1, 4);
        assert_eq!(
            still_damaged.previous_unresolved_errors, 1,
            "{still_damaged:?}"
        );
        assert_eq!(still_damaged.new_errors, 0, "{still_damaged:?}");
        pool.shutdown_with_mode(false).unwrap();

        let pool = fixture.open();
        let repaired = measure(
            &pool,
            ScrubOptions {
                repair: true,
                ..incremental.clone()
            },
        )
        .0;
        fixture.assert_counts(&repaired, 1, 4);
        assert_eq!(
            repaired.packs_corrupt + repaired.parity_corrupt,
            1,
            "{repaired:?}"
        );
        assert_eq!(
            repaired.packs_repaired + repaired.parity_repaired,
            1,
            "{repaired:?}"
        );
        assert_eq!(
            repaired.new_errors + repaired.previous_unresolved_errors,
            0,
            "{repaired:?}"
        );
        assert!(repaired.errors.is_empty(), "{repaired:?}");
        let (clean, bytes) = measure(&pool, incremental);
        fixture.assert_counts(&clean, 0, 5);
        assert_eq!(bytes, 0);
        pool.shutdown().unwrap();
    }
}

#[test]
fn stale_items_are_checked_and_a_due_full_pass_checks_all_items() {
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(mode);
        fixture.seed(6);
        let pool = fixture.open();
        let (_, full_bytes) = measure(&pool, options(ScrubMode::Full));
        fixture.expire_physical_records(2, 1);
        let stale = ScrubOptions {
            stale_after: Some(Duration::from_secs(3600)),
            ..options(ScrubMode::Incremental)
        };
        let (report, bytes) = measure(&pool, stale.clone());
        fixture.assert_counts(&report, 1, 5);
        assert!(
            bytes > 0 && bytes < full_bytes,
            "{mode:?} stale bytes {bytes}, full {full_bytes}"
        );
        let (report, bytes) = measure(&pool, stale.clone());
        fixture.assert_counts(&report, 0, 6);
        assert_eq!(bytes, 0);

        fixture
            .db()
            .execute("UPDATE scrub_state SET last_full_scrub_ns = 1", [])
            .unwrap();
        let (report, bytes) = measure(
            &pool,
            ScrubOptions {
                full_scrub_interval: Some(Duration::from_secs(3600)),
                ..stale
            },
        );
        assert_eq!(report.mode, ScrubMode::Full);
        assert!(report.promoted_to_full);
        fixture.assert_counts(&report, 6, 0);
        assert_eq!(bytes, full_bytes);
        pool.shutdown().unwrap();
    }
}

#[test]
fn cancelling_mid_page_preserves_physical_skip_and_read_cursors() {
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(mode);
        fixture.seed(7);
        let pool = fixture.open();
        let (report, _) = measure(&pool, options(ScrubMode::Full));
        fixture.assert_counts(&report, 7, 0);
        pool.shutdown_with_mode(false).unwrap();
        fixture.expire_physical_records(1, 2);
        let (_, disk, first, _) = fixture.physical_location(1);
        let (_, _, second, _) = fixture.physical_location(2);
        let expected_bytes = if mode == RaidMode::Raid5 {
            fixture
                .roots
                .iter()
                .filter_map(|root| {
                    fs::metadata(root.join("data/parity.par"))
                        .ok()
                        .map(|meta| meta.len())
                })
                .sum::<u64>()
                * 2
                / 7
        } else {
            2 * (fs::metadata(first).unwrap().len() + fs::metadata(second).unwrap().len())
        };
        let pool = fixture.open();
        let data = fixture.roots[disk].join("data");
        let paused = data.with_file_name("data-paused");
        fs::rename(&data, &paused).unwrap();
        let cancel = AtomicBool::new(false);
        let incremental = ScrubOptions {
            stale_after: Some(Duration::from_secs(3600)),
            ..options(ScrubMode::Incremental)
        };
        let before = bytes_read(&pool);
        let (paused_report, reached_read) = thread::scope(|scope| {
            let run = scope.spawn(|| pool.scrub_cancellable(incremental.clone(), &cancel));
            let deadline = Instant::now() + Duration::from_secs(5);
            while pool.stats().disks[disk].pending_ops == 0 && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            let reached_read = pool.stats().disks[disk].pending_ops > 0;
            cancel.store(true, Ordering::Release);
            fs::rename(&paused, &data).unwrap();
            (run.join().unwrap().unwrap(), reached_read)
        });
        assert!(reached_read, "scrub never read its stale physical item");
        assert!(
            paused_report.cancelled && paused_report.checkpoint_saved,
            "{paused_report:?}"
        );
        fixture.assert_counts(
            &paused_report,
            if mode == RaidMode::Raid5 { 2 } else { 1 },
            1,
        );
        let before_resume = bytes_read(&pool) - before;
        pool.shutdown_with_mode(false).unwrap();

        if mode == RaidMode::Raid0 {
            let writer = fixture.open();
            let file = writer.create_file("created-after-cancel", 0).unwrap();
            fixture.write(&writer, file.id, 0x67);
            writer.shutdown().unwrap();
        }
        let pool = fixture.open();
        let (resumed, bytes) = measure(
            &pool,
            ScrubOptions {
                resume: true,
                ..incremental
            },
        );
        assert!(
            resumed.resumed && !resumed.cancelled && !resumed.checkpoint_saved,
            "{resumed:?}"
        );
        fixture.assert_counts(&resumed, 2, 5);
        assert!(resumed.errors.is_empty(), "{resumed:?}");
        if mode == RaidMode::Raid5 {
            assert_eq!(resumed.skipped_unchanged_stripes, 7);
        }
        assert_eq!(before_resume + bytes, expected_bytes);
        if mode == RaidMode::Raid0 {
            // The resumed cursor stops at the original high-water mark.
            let (fresh, bytes) = measure(&pool, options(ScrubMode::Incremental));
            fixture.assert_counts(&fresh, 1, 7);
            assert!(bytes > 0);
        }
        pool.shutdown().unwrap();
    }
}
