use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use usbpool_core::{rebuild_meta_from_members, CacheMode, PoolEngine, PoolInitOptions};

const IDLE: Duration = Duration::from_secs(3600);
const TICK: Duration = Duration::from_millis(40);

struct Fixture {
    dir: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(member_count: usize, payload_mask: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..member_count)
            .map(|index| dir.path().join(format!("member{index}")))
            .collect();
        let meta = dir.path().join("source");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                cache_mode: CacheMode::WriteThrough,
                payload_mask,
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, roots, meta }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn db(&self) -> Connection {
        Connection::open_with_flags(self.meta.join("meta.db"), OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
    }

    fn generation(&self) -> u64 {
        self.db()
            .query_row(
                "SELECT generation FROM meta_state WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn local_delta_generations(&self) -> Vec<u64> {
        let db = self.db();
        let mut stmt = db
            .prepare("SELECT DISTINCT generation FROM meta_delta ORDER BY generation")
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn backups(&self, member: usize) -> PathBuf {
        self.roots[member].join("meta_backups")
    }

    fn snapshot(&self, member: usize, generation: u64) -> PathBuf {
        self.backups(member)
            .join(format!("meta_{generation:016x}.db.zst"))
    }

    fn delta(&self, member: usize, base: u64, end: u64) -> PathBuf {
        self.backups(member)
            .join(format!("delta_{base:016x}_{end:016x}.jsonl.zst"))
    }

    fn publish_initial_snapshot(&self, replicas: u32) -> u64 {
        let pool = self.open();
        pool.create_dir("initial", 0).unwrap();
        pool.shutdown().unwrap();
        let stats = pool.stats();
        assert_eq!(stats.metadata_backup_target_replicas, replicas);
        assert_eq!(stats.metadata_backup_replicas, replicas);
        let generation = self.generation();
        assert!(self
            .roots
            .iter()
            .enumerate()
            .all(|(i, _)| self.snapshot(i, generation).is_file()));
        assert!(self.local_delta_generations().is_empty());
        generation
    }
}

fn wait_until(mut condition: impl FnMut() -> bool, message: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "{message}");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn lagging_member_recovers_with_its_own_journal_until_snapshot_retry_succeeds() {
    let fixture = Fixture::new(2, false);
    let g1 = fixture.publish_initial_snapshot(2);
    let pool = fixture.open();
    assert_eq!(pool.stats().metadata_backup_replicas, 2);

    let parked = fixture.dir.path().join("parked-member1-backups");
    fs::rename(fixture.backups(1), &parked).unwrap();
    fs::write(fixture.backups(1), b"block snapshot publication").unwrap();
    let between = pool.create_dir("between-snapshots", 0).unwrap();
    let g2 = fixture.generation();
    assert!(g2 > g1);
    pool.set_metadata_backup_intervals(TICK, IDLE);
    wait_until(
        || pool.stats().metadata_backup_replicas == 1 && fixture.snapshot(0, g2).is_file(),
        "only member A should have the latest snapshot",
    );
    pool.set_metadata_backup_intervals(IDLE, IDLE);
    assert_eq!(pool.stats().metadata_backup_target_replicas, 2);
    assert!(
        fixture.delta(0, g1, g2).is_file(),
        "G1 still needs its delta on A"
    );
    assert_eq!(fixture.local_delta_generations(), vec![g2]);
    pool.shutdown_with_mode(false).unwrap();

    fs::remove_file(fixture.backups(1)).unwrap();
    fs::rename(&parked, fixture.backups(1)).unwrap();
    assert!(fixture.snapshot(1, g1).is_file());
    // Keep only the G2 snapshot write blocked while letting B accept G1 journals.
    let blocked_snapshot = fixture
        .backups(1)
        .join(format!("meta_{g2:016x}.db.zst.tmp"));
    fs::create_dir(&blocked_snapshot).unwrap();
    let pool = fixture.open();
    let latest = pool.create_dir("between-snapshots/latest", 0).unwrap();
    let g3 = fixture.generation();
    assert!(g3 > g2);
    pool.set_metadata_backup_intervals(IDLE, TICK);
    wait_until(
        || fixture.delta(0, g2, g3).is_file() && fixture.delta(1, g1, g3).is_file(),
        "the delta tick should publish a cumulative journal for each base",
    );
    pool.shutdown_with_mode(false).unwrap();
    assert_eq!(pool.stats().metadata_backup_replicas, 1);
    assert!(!fixture.snapshot(1, g2).exists());
    assert_eq!(fixture.local_delta_generations(), vec![g2, g3]);

    let target = fixture.dir.path().join("rebuilt-from-b");
    let report = rebuild_meta_from_members(&fixture.roots[1..], &target, false).unwrap();
    assert_eq!(report.used_backup_gen, Some(g1));
    assert_eq!(report.skipped_corrupt, 0);
    let restored = Connection::open(target.join("meta.db")).unwrap();
    let path_rows = restored
        .prepare("SELECT id, parent_id, name FROM nodes WHERE id IN (?1, ?2) ORDER BY id")
        .unwrap()
        .query_map([between.id, latest.id], |row| {
            Ok((
                row.get::<_, u64>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(path_rows.len(), 2);
    assert_eq!(path_rows[0].0, between.id);
    assert_eq!(path_rows[0].2, "between-snapshots");
    assert_eq!(path_rows[1], (latest.id, between.id, "latest".into()));

    fs::remove_dir(&blocked_snapshot).unwrap();
    let pool = fixture.open();
    assert_eq!(pool.stats().metadata_backup_replicas, 1);
    pool.set_metadata_backup_intervals(IDLE, TICK);
    wait_until(
        || pool.stats().metadata_backup_replicas == 2,
        "the delta tick should retry the missing snapshot with no new mutations",
    );
    assert_eq!(
        fs::read(fixture.snapshot(0, g2)).unwrap(),
        fs::read(fixture.snapshot(1, g2)).unwrap()
    );
    assert!(
        fixture.delta(1, g1, g3).is_file(),
        "rotation must preserve B's G1 journal"
    );
    assert_eq!(fixture.local_delta_generations(), vec![g3]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn single_member_backup_prunes_only_after_publishing_its_snapshot() {
    let fixture = Fixture::new(1, true);
    let g1 = fixture.publish_initial_snapshot(1);
    let pool = fixture.open();
    pool.create_dir("single-member-latest", 0).unwrap();
    let g2 = fixture.generation();
    pool.shutdown_with_mode(false).unwrap();
    assert!(fixture.delta(0, g1, g2).is_file());
    assert_eq!(fixture.local_delta_generations(), vec![g2]);
    assert_eq!(pool.stats().metadata_backup_replicas, 1);
    assert_eq!(pool.stats().metadata_backup_target_replicas, 1);

    let pool = fixture.open();
    pool.shutdown().unwrap();
    assert!(fixture.snapshot(0, g2).is_file());
    assert!(fixture.snapshot(0, g1).is_file());
    assert!(fixture.delta(0, g1, g2).is_file());
    assert!(fixture.local_delta_generations().is_empty());
    assert_eq!(pool.stats().metadata_backup_replicas, 1);
    assert_eq!(pool.stats().metadata_backup_target_replicas, 1);
}
