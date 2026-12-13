use std::fs;
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension};
use usbpool_core::pack::pack_path;
use usbpool_core::{PoolEngine, PoolInitOptions, PoolOpenOptions, ScrubReport};

const TIMEOUT: Duration = Duration::from_secs(5);
const PACKED_FILE: &str = "packed";

struct Fixture {
    pool: PoolEngine,
    roots: [PathBuf; 2],
    meta_db: PathBuf,
    pack: u64,
    primary: usize,
    replica: usize,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member0"), dir.path().join("member1")];
        let meta_dir = dir.path().join("metadata");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta_dir.clone()),
                stripe_size: 4096,
                reserve_percent: 0,
                pack_replication: 2,
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let file = pool.create_file(PACKED_FILE, 0).unwrap().id;
        pool.write_at(file, 0, &[0x51; 128]).unwrap();
        pool.shutdown().unwrap();

        let meta_db = meta_dir.join("meta.db");
        let (pack, primary, replica) = Connection::open(&meta_db)
            .unwrap()
            .query_row(
                "SELECT pack_id, disk_idx, replica_disk_idx
                 FROM small_packs JOIN small_pack_entries USING (pack_id)
                 WHERE file_id = ?1",
                [file],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        let pool = PoolEngine::open_with_retry_delays(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..Default::default()
            },
            vec![Duration::from_millis(50); 240],
        )
        .unwrap();
        pool.set_member_hub_groups([(0, 10), (1, 11)].into());
        Self {
            pool,
            roots,
            meta_db,
            pack,
            primary,
            replica,
            _dir: dir,
        }
    }

    fn primary_path(&self) -> PathBuf {
        pack_path(&self.roots[self.primary], self.pack)
    }

    fn scrub_with_primary_paused(&self, during_read: impl FnOnce() + Send) -> ScrubReport {
        let data = self.roots[self.primary].join("data");
        let paused = data.with_file_name("data-paused");
        // The member worker retries while its data directory is absent. The pack
        // bytes are in a separate directory and remain available once it reconnects.
        fs::rename(&data, &paused).unwrap();
        thread::scope(|scope| {
            let scrub = scope.spawn(|| self.pool.scrub_with_repair(true));
            let (finished, completion) = mpsc::channel();
            let foreground = scope.spawn(move || {
                wait_for("primary read to reach its worker", || {
                    self.pool.stats().disks[self.primary].pending_ops > 0
                });
                during_read();
                finished.send(()).unwrap();
            });
            let completion = completion.recv_timeout(TIMEOUT);
            // Release the reader even when a regression blocks the foreground.
            fs::rename(&paused, &data).unwrap();
            let report = scrub.join().unwrap();
            foreground.join().unwrap();
            completion.expect("the foreground operation waited for the primary read");
            report.unwrap()
        })
    }

    fn wait_for_replica_read(&self, before: u64) {
        wait_for("replica read while the primary is paused", || {
            let stats = self.pool.stats();
            stats.disks[self.primary].pending_ops > 0 && stats.disks[self.replica].read_ops > before
        });
    }
}

fn wait_for(message: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {message}");
        thread::sleep(Duration::from_millis(5));
    }
}

fn assert_clean(report: ScrubReport) {
    assert_eq!(report.packs_checked, 1);
    assert_eq!(report.packs_corrupt, 0);
    assert_eq!(report.packs_repaired, 0);
    assert!(report.errors.is_empty(), "{:?}", report.errors);
}

#[test]
fn healthy_repair_scrub_allows_unrelated_file_operations_during_a_pack_read() {
    let fixture = Fixture::new();
    let id = fixture.pool.create_file("unrelated", 0).unwrap().id;
    let report = fixture.scrub_with_primary_paused(|| {
        assert_eq!(fixture.pool.stat_id(id).unwrap().size, 0);
        assert_eq!(fixture.pool.write_at(id, 0, b"written").unwrap(), 7);
        assert_eq!(fixture.pool.stat_id(id).unwrap().size, 7);
        assert!(fixture.pool.create_file("created-during-scrub", 0).is_ok());
    });
    assert_clean(report);
    fixture.pool.shutdown().unwrap();
}

#[test]
fn deleting_the_last_file_during_scrub_does_not_resurrect_the_pack() {
    // Use three members so recovery_targets() (first two members 0 and 1) stay online
    // when member 2 is paused, allowing delete_path to flush its recovery log entry.
    let dir = tempfile::tempdir().unwrap();
    let roots = [
        dir.path().join("member0"),
        dir.path().join("member1"),
        dir.path().join("member2"),
    ];
    let meta_dir = dir.path().join("metadata");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta_dir.clone()),
            stripe_size: 4096,
            reserve_percent: 0,
            pack_replication: 2,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&roots).unwrap();
    pool.set_member_hub_groups([(0, 10), (1, 10), (2, 11)].into());
    let file = pool.create_file(PACKED_FILE, 0).unwrap().id;
    pool.write_at(file, 0, &[0x51; 128]).unwrap();
    pool.shutdown().unwrap();

    let meta_db = meta_dir.join("meta.db");
    let (pack, primary, replica) = Connection::open(&meta_db)
        .unwrap()
        .query_row(
            "SELECT pack_id, disk_idx, replica_disk_idx
             FROM small_packs JOIN small_pack_entries USING (pack_id)
             WHERE file_id = ?1",
            [file],
            |row| Ok((row.get::<_, u64>(0)?, row.get::<_, usize>(1)?, row.get::<_, usize>(2)?)),
        )
        .unwrap();
    let pool = PoolEngine::open_with_retry_delays(
        &roots,
        PoolOpenOptions {
            destage_grace_ms: Some(60_000),
            ..Default::default()
        },
        vec![Duration::from_millis(50); 240],
    )
    .unwrap();
    pool.set_member_hub_groups([(0, 10), (1, 10), (2, 11)].into());

    // Pause whichever copy is NOT on members 0/1 if possible; otherwise pause replica (= 2).
    assert!(replica == 2 || primary == 2, "expected hub avoidance to place a copy on member 2 (primary={primary}, replica={replica})");
    let paused_member = if replica == 2 { replica } else { primary };
    let online_copy = if paused_member == replica { primary } else { replica };
    let missing_path = pack_path(&roots[online_copy], pack);
    fs::remove_file(&missing_path).unwrap();

    let data = roots[paused_member].join("data");
    let paused = data.with_file_name("data-paused");
    fs::rename(&data, &paused).unwrap();
    let pool_ref = &pool;
    let meta_db_ref = &meta_db;
    let report = thread::scope(|scope| {
        let scrub = scope.spawn(|| pool_ref.scrub_with_repair(true));
        let (finished, completion) = mpsc::channel();
        let foreground = scope.spawn(move || {
            wait_for("paused member pack read to reach its worker", || {
                pool_ref.stats().disks[paused_member].pending_ops > 0
            });
            pool_ref.delete_path(PACKED_FILE).unwrap();
            let live_count: Option<u64> = Connection::open(meta_db_ref)
                .unwrap()
                .query_row(
                    "SELECT live_count FROM small_packs WHERE pack_id = ?1",
                    [pack],
                    |row| row.get(0),
                )
                .optional()
                .unwrap();
            assert_eq!(live_count.unwrap_or(0), 0);
            finished.send(()).unwrap();
        });
        let completion = completion.recv_timeout(TIMEOUT);
        fs::rename(&paused, &data).unwrap();
        let report = scrub.join().unwrap();
        foreground.join().unwrap();
        completion.expect("delete_path waited for the paused pack read");
        report.unwrap()
    });
    assert_clean(report);
    assert!(!missing_path.exists());
    pool.shutdown().unwrap();
    assert!(!pack_path(&roots[paused_member], pack).exists());
}

#[test]
fn different_hubs_read_both_copies_concurrently_and_repair_damage() {
    let fixture = Fixture::new();
    let primary_path = fixture.primary_path();
    let original = fs::read(&primary_path).unwrap();
    let mut corrupt = original.clone();
    *corrupt.last_mut().unwrap() ^= 1;
    fs::write(&primary_path, corrupt).unwrap();
    let replica_reads = fixture.pool.stats().disks[fixture.replica].read_ops;

    let report = fixture.scrub_with_primary_paused(|| fixture.wait_for_replica_read(replica_reads));
    assert_eq!(report.packs_checked, 1);
    assert_eq!(report.packs_corrupt, 1);
    assert_eq!(report.packs_repaired, 1);
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(fs::read(primary_path).unwrap(), original);
    fixture.pool.shutdown().unwrap();
}

#[test]
fn same_hub_waits_for_the_primary_before_reading_the_replica() {
    let fixture = Fixture::new();
    fixture
        .pool
        .set_member_hub_groups([(0, 10), (1, 10)].into());
    let replica_reads = fixture.pool.stats().disks[fixture.replica].read_ops;
    let report = fixture.scrub_with_primary_paused(|| {
        let deadline = Instant::now() + Duration::from_millis(100);
        while Instant::now() < deadline {
            let replica = &fixture.pool.stats().disks[fixture.replica];
            assert_eq!(replica.pending_ops, 0);
            assert_eq!(replica.read_ops, replica_reads);
            thread::sleep(Duration::from_millis(5));
        }
    });
    assert_clean(report);
    assert_eq!(
        fixture.pool.stats().disks[fixture.replica].read_ops,
        replica_reads + 1
    );
    fixture.pool.shutdown().unwrap();
}

#[test]
fn changed_pack_generation_invalidates_the_repair_candidate() {
    let fixture = Fixture::new();
    let primary_path = fixture.primary_path();
    let original = fs::read(&primary_path).unwrap();
    fs::remove_file(&primary_path).unwrap();
    let replica_reads = fixture.pool.stats().disks[fixture.replica].read_ops;

    let report = fixture.scrub_with_primary_paused(|| {
        fixture.wait_for_replica_read(replica_reads);
        // Change the generation while holding the pack ID and locations fixed.
        let db = Connection::open(&fixture.meta_db).unwrap();
        assert_eq!(
            db.execute(
                "UPDATE small_packs SET created_ns = created_ns + 1 WHERE pack_id = ?1",
                [fixture.pack],
            )
            .unwrap(),
            1
        );
    });
    assert_clean(report);
    assert!(!primary_path.exists());

    let next = fixture.pool.scrub_with_repair(true).unwrap();
    assert_eq!(next.packs_checked, 1);
    assert_eq!(next.packs_repaired, 1);
    assert_eq!(fs::read(primary_path).unwrap(), original);
    fixture.pool.shutdown().unwrap();
}
