use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::io::shard_path;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, ShutdownOptions,
};

const MODE: &str = "WINUSBPOOL_DELETE_BATCH";
const CHILD: &str = "WINUSBPOOL_DELETE_BATCH_CONTRACT_CHILD";
const STRIPE: usize = 4096;
const OLD: &[u8] = &[0x4a; 4 * STRIPE];
const NEW: &[u8] = &[0xb2; 4 * STRIPE];
const NAME: &str = "reused.bin";
const DELETE: u8 = 3;
const SET_STATE_V2: u8 = 5;

struct Fixture {
    temp: tempfile::TempDir,
    roots: [PathBuf; 3],
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = std::array::from_fn(|id| temp.path().join(format!("member{id}")));
        let meta = temp.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                cache_mode: CacheMode::WriteBack,
                max_cache_bytes: 8 * 1024 * 1024,
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                compression: CompressionCodec::None,
                payload_mask: false,
                reserve_percent: 0,
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        Self { temp, roots, meta }
    }

    fn open(&self) -> PoolEngine {
        let pool = PoolEngine::open(&self.roots).unwrap();
        let interval = Duration::from_secs(3600);
        pool.set_metadata_backup_intervals(interval, interval);
        pool
    }

    fn seed(&self) -> u64 {
        let pool = self.open();
        let id = write_file(&pool, NAME, OLD);
        pool.shutdown().unwrap();
        assert!(!self.shards(id).is_empty(), "seed must have member backing");
        id
    }

    fn db(&self) -> Connection {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }

    fn log(&self, member: usize) -> PathBuf {
        self.roots[member].join("data/file_meta.log")
    }

    fn log_bytes(&self, member: usize) -> Vec<u8> {
        match fs::read(self.log(member)) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("member {member} log: {error}"),
        }
    }

    fn block_log(&self, member: usize) {
        block_log(&self.log(member));
    }

    fn restore_log(&self, member: usize) {
        let log = self.log(member);
        fs::remove_dir(&log).unwrap();
        fs::rename(log.with_extension("saved"), log).unwrap();
    }

    fn shards(&self, id: u64) -> Vec<(usize, Vec<u8>)> {
        self.roots
            .iter()
            .enumerate()
            .filter_map(|(disk, root)| match fs::read(shard_path(root, id)) {
                Ok(bytes) => Some((disk, bytes)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => panic!("member {disk} shard: {error}"),
            })
            .collect()
    }

    fn backups(&self) -> [Vec<(PathBuf, Vec<u8>)>; 3] {
        std::array::from_fn(|id| read_files(&self.roots[id].join("meta_backups")))
    }

    fn restore_backups(&self, backups: &[Vec<(PathBuf, Vec<u8>)>; 3]) {
        for (root, files) in self.roots.iter().zip(backups) {
            let dir = root.join("meta_backups");
            for (name, _) in read_files(&dir) {
                fs::remove_file(dir.join(name)).unwrap();
            }
            for (name, bytes) in files {
                fs::write(dir.join(name), bytes).unwrap();
            }
        }
    }
}

// Opening a directory for append fails persistently, without sleeps or real USB.
fn block_log(log: &Path) {
    fs::rename(log, log.with_extension("saved")).unwrap();
    fs::create_dir(log).unwrap();
}

fn read_files(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => panic!("{}: {error}", dir.display()),
    };
    let mut files: Vec<_> = entries
        .map(|entry| {
            let entry = entry.unwrap();
            (
                PathBuf::from(entry.file_name()),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect();
    files.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    files
}

fn in_delete_mode(test: &str, batch: bool, run: impl FnOnce()) {
    // Each scenario gets its own process environment, including the default mode.
    if std::env::var(CHILD).as_deref() == Ok(test) {
        run();
        return;
    }
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, test);
    if batch {
        command.env(MODE, "1");
    } else {
        command.env_remove(MODE);
    }
    let result = command.output().unwrap();
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

fn write_file(pool: &PoolEngine, path: &str, bytes: &[u8]) -> u64 {
    let id = pool.create_file(path, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, bytes).unwrap(), bytes.len());
    id
}

fn assert_file(pool: &PoolEngine, path: &str, id: u64, bytes: &[u8]) {
    let entry = pool.stat_path(path).unwrap();
    assert_eq!((entry.id, entry.size), (id, bytes.len() as u64));
    let mut actual = vec![0; bytes.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), bytes.len());
    assert_eq!(actual, bytes);
}

#[derive(Debug, PartialEq, Eq)]
struct Pending {
    generation: u64,
    targets: (u32, Option<u32>),
    frame: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
struct DeleteState {
    live: bool,
    cleanup: bool,
    next_generation: u64,
    pending: Vec<Pending>,
}

fn delete_state(fixture: &Fixture, id: u64) -> DeleteState {
    // Read the node, cleanup intent, allocator, and queue in one SQLite snapshot.
    let mut db = fixture.db();
    let tx = db.transaction().unwrap();
    let (live, cleanup, next_generation) = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM nodes WHERE id = ?1),
                    EXISTS(SELECT 1 FROM pending_cleanup WHERE file_id = ?1),
                    next_write_gen FROM pack_state WHERE id = 1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    let pending = tx
        .prepare("SELECT write_gen, target, second_target, frame FROM pending_delete_log ORDER BY write_gen")
        .unwrap()
        .query_map([], |row| {
            Ok(Pending {
                generation: row.get(0)?,
                targets: (row.get(1)?, row.get(2)?),
                frame: row.get(3)?,
            })
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    DeleteState {
        live,
        cleanup,
        next_generation,
        pending,
    }
}

fn frames(mut bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    // Small, unmasked logs use the existing USBFREC1 envelope.
    std::iter::from_fn(move || {
        if bytes.is_empty() {
            return None;
        }
        assert_eq!(&bytes[..8], b"USBFREC1");
        assert_eq!(bytes[11], 0);
        let payload = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
        let (frame, tail) = bytes.split_at(24 + payload + 4);
        bytes = tail;
        Some(frame)
    })
}

fn generation(frame: &[u8]) -> u64 {
    u64::from_le_bytes(frame[16..24].try_into().unwrap())
}

fn file_id(frame: &[u8]) -> u64 {
    u64::from_le_bytes(frame[24..32].try_into().unwrap())
}

fn tombstones(bytes: &[u8], id: u64) -> Vec<&[u8]> {
    frames(bytes)
        .filter(|frame| frame[10] == DELETE && file_id(frame) == id)
        .collect()
}

#[test]
fn default_delete_confirms_copies_before_returning() {
    in_delete_mode(
        "default_delete_confirms_copies_before_returning",
        false,
        || {
            let fixture = Fixture::new();
            let id = fixture.seed();
            let pool = fixture.open();
            let next = delete_state(&fixture, id).next_generation;
            pool.delete_path(NAME).unwrap();
            // Default success itself is the publication barrier.
            let left = fixture.log_bytes(0);
            let right = fixture.log_bytes(1);
            let deleted = tombstones(&left, id);
            assert_eq!(deleted.len(), 1);
            assert_eq!(generation(deleted[0]), next);
            assert_eq!(tombstones(&right, id), deleted);
            let state = delete_state(&fixture, id);
            assert!(!state.live);
            assert!(state.pending.is_empty());

            let other = write_file(&pool, "other.bin", NEW);
            pool.flush_file(other).unwrap();
            fixture.block_log(1);
            assert!(
                pool.delete_path("other.bin").is_err(),
                "default delete must report a failed replica"
            );
            let state = delete_state(&fixture, other);
            assert!(!state.live && state.cleanup);
            assert_eq!(state.pending.len(), 1);
            assert!(pool.shutdown().is_err());
        },
    );
}

#[test]
fn rejected_queue_insert_rolls_back_the_whole_delete() {
    in_delete_mode(
        "rejected_queue_insert_rolls_back_the_whole_delete",
        true,
        || {
            let fixture = Fixture::new();
            let id = fixture.seed();
            let pool = fixture.open();
            let before = delete_state(&fixture, id);
            let shards = fixture.shards(id);
            let logs = [fixture.log_bytes(0), fixture.log_bytes(1)];
            fixture
                .db()
                .execute_batch(
                    "CREATE TRIGGER reject_delete BEFORE INSERT ON pending_delete_log
             BEGIN SELECT RAISE(ABORT, 'test rejects delete log insert'); END;",
                )
                .unwrap();
            // ABORT cancels this SQL statement. The enclosing transaction must
            // also roll back the earlier metadata removal and generation allocation.
            let error = pool.delete_path(NAME).unwrap_err();
            assert!(
                error.to_string().contains("test rejects delete log insert"),
                "{error}"
            );
            assert_eq!(delete_state(&fixture, id), before);
            assert_eq!(fixture.shards(id), shards);
            assert_eq!([fixture.log_bytes(0), fixture.log_bytes(1)], logs);
            let _ = pool.shutdown();
        },
    );
}

#[test]
fn partial_batch_blocks_flush_shutdown_and_replay_cleanup() {
    in_delete_mode(
        "partial_batch_blocks_flush_shutdown_and_replay_cleanup",
        true,
        || {
            let fixture = Fixture::new();
            let id = fixture.seed();
            let pool = fixture.open();
            let before = delete_state(&fixture, id);
            let shards = fixture.shards(id);
            let backups = fixture.backups();
            let spare_log = fixture.log_bytes(2);
            fixture.block_log(1);

            pool.delete_path(NAME)
                .expect("opt-in acknowledges the local commit");
            assert!(
                pool.flush_all().is_err(),
                "flush must report incomplete replication"
            );
            assert!(
                pool.shutdown_with_options(ShutdownOptions {
                    drain: false,
                    require_usb_backup: false,
                })
                .is_err(),
                "shutdown must report incomplete replication"
            );
            drop(pool);

            let pending = delete_state(&fixture, id);
            assert!(!pending.live && pending.cleanup);
            assert_eq!(pending.next_generation, before.next_generation + 1);
            let [record] = pending.pending.as_slice() else {
                panic!(
                    "expected one pending tombstone, found {:?}",
                    pending.pending
                );
            };
            assert_eq!(record.targets, (0, Some(1)));
            assert_eq!(record.generation, before.next_generation);
            assert_eq!(file_id(&record.frame), id);
            assert_eq!(record.frame[10], DELETE);
            assert_eq!(generation(&record.frame), record.generation);
            assert_eq!(tombstones(&fixture.log_bytes(0), id), [&record.frame[..]]);
            assert_eq!(fixture.log_bytes(2), spare_log);
            assert_eq!(fixture.shards(id), shards);
            assert_eq!(fixture.backups(), backups);

            // Reorder the supplied roots. Replay must keep the original destinations,
            // leave the same durable intent after failure, and protect backing.
            let reversed = std::array::from_fn::<_, 3, _>(|i| fixture.roots[2 - i].clone());
            assert!(
                PoolEngine::open(&reversed).is_err(),
                "a spare cannot confirm member 1's copy"
            );
            assert_eq!(delete_state(&fixture, id), pending);
            assert_eq!(fixture.shards(id), shards);
            assert_eq!(fixture.log_bytes(2), spare_log);
            assert_eq!(fixture.backups(), backups);

            fixture.restore_log(1);
            let pool = PoolEngine::open(&reversed).unwrap();
            assert!(matches!(pool.stat_path(NAME), Err(PoolError::NotFound)));
            assert!(delete_state(&fixture, id).pending.is_empty());
            for member in [0, 1] {
                let bytes = fixture.log_bytes(member);
                let deleted = tombstones(&bytes, id);
                assert!(!deleted.is_empty(), "member {member} lost the tombstone");
                assert!(deleted.iter().all(|frame| *frame == record.frame));
            }
            assert_eq!(fixture.log_bytes(2), spare_log);
            pool.shutdown().unwrap();
            assert!(fixture.shards(id).is_empty());
            assert!(!delete_state(&fixture, id).cleanup);
        },
    );
}

#[test]
fn reused_path_recovers_from_either_delete_replica() {
    in_delete_mode(
        "reused_path_recovers_from_either_delete_replica",
        true,
        || {
            let fixture = Fixture::new();
            let old = fixture.seed();
            let baseline_logs = [fixture.log_bytes(0), fixture.log_bytes(1)];
            let baseline_backups = fixture.backups();
            let pool = fixture.open();
            pool.delete_path(NAME).unwrap();
            let new = write_file(&pool, NAME, NEW);
            assert_ne!(new, old);
            pool.flush_file(new).unwrap();
            assert!(delete_state(&fixture, old).pending.is_empty());
            // A second delete uses normal shutdown as its only explicit barrier.
            let extra = write_file(&pool, "extra.bin", OLD);
            pool.delete_path("extra.bin").unwrap();
            pool.shutdown().unwrap();
            assert!(delete_state(&fixture, extra).pending.is_empty());
            assert!(!fixture.shards(new).is_empty());

            let final_logs = [fixture.log_bytes(0), fixture.log_bytes(1)];
            for member in [0, 1] {
                let deleted = tombstones(&final_logs[member], old);
                assert_eq!(deleted.len(), 1, "member {member}");
                assert_eq!(tombstones(&final_logs[member], extra).len(), 1);
                let replacement = frames(&final_logs[member])
                    .find(|frame| frame[10] == SET_STATE_V2 && file_id(frame) == new)
                    .unwrap();
                assert!(generation(deleted[0]) < generation(replacement));
                // Keep all backing disks, but allow newer metadata from only one
                // log replica. The pre-delete snapshot cannot explain the new ID.
                fixture.restore_backups(&baseline_backups);
                fs::write(fixture.log(member), &final_logs[member]).unwrap();
                fs::write(fixture.log(1 - member), &baseline_logs[1 - member]).unwrap();
                let rebuilt = fixture.temp.path().join(format!("rebuilt{member}"));
                let report = rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
                assert!(report.used_backup_gen.is_some());
                assert_eq!(report.lost_bytes, 0);
                let recovered = PoolEngine::open_with_options(
                    &fixture.roots,
                    PoolOpenOptions {
                        meta_dir_override: Some(rebuilt),
                        ..Default::default()
                    }
                    .with_read_only(true),
                )
                .unwrap();
                assert_file(&recovered, NAME, new, NEW);
                assert_eq!(recovered.list_dir("").unwrap().len(), 1);
                recovered.shutdown().unwrap();
            }
        },
    );
}

#[test]
fn grouped_delete_sync_failure_blocks_replication_and_cleanup() {
    let fixture = Fixture::new();
    let id = fixture.seed();
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            batch_file_deletes: true,
            group_delete_sync: true,
            ..Default::default()
        },
    )
    .unwrap();
    let interval = Duration::from_secs(3600);
    pool.set_metadata_backup_intervals(interval, interval);
    let db = fixture.db();
    let generation: u64 = db
        .query_row("SELECT generation FROM meta_state WHERE id = 1", [], |row| row.get(0))
        .unwrap();
    let shards = fixture.shards(id);
    let logs = [fixture.log_bytes(0), fixture.log_bytes(1)];
    // Allow the delete transaction, then fail the WAL barrier before it commits.
    db.execute_batch(&format!(
        "CREATE TRIGGER reject_delete_sync BEFORE UPDATE OF generation ON meta_state
         WHEN OLD.generation > {generation}
         BEGIN SELECT RAISE(ABORT, 'test rejects delete sync'); END;"
    ))
    .unwrap();

    pool.delete_path(NAME).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pool.is_faulted() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(pool.is_faulted(), "delete worker must report the sync failure");
    assert!(pool.shutdown().is_err());
    drop(pool);
    let pending = delete_state(&fixture, id);
    assert!(!pending.live && pending.cleanup);
    assert_eq!(pending.pending.len(), 1);
    assert_eq!(fixture.shards(id), shards);
    assert_eq!([fixture.log_bytes(0), fixture.log_bytes(1)], logs);

    assert!(PoolEngine::open(&fixture.roots).is_err());
    assert_eq!([fixture.log_bytes(0), fixture.log_bytes(1)], logs);
    db.execute_batch("DROP TRIGGER reject_delete_sync").unwrap();
    drop(db);

    let reopened = fixture.open();
    assert!(matches!(reopened.stat_path(NAME), Err(PoolError::NotFound)));
    reopened.shutdown().unwrap();
    assert!(fixture.shards(id).is_empty());
    for member in [0, 1] {
        assert_eq!(
            tombstones(&fixture.log_bytes(member), id),
            [&pending.pending[0].frame[..]]
        );
    }
}

#[test]
fn interrupted_pack_delete_preserves_backing_until_replay_completes() {
    interrupted_pack_delete(
        "interrupted_pack_delete_preserves_backing_until_replay_completes",
        false,
    );
}

#[test]
fn interrupted_grouped_delete_replays_after_reopening_with_default_options() {
    interrupted_pack_delete(
        "interrupted_grouped_delete_replays_after_reopening_with_default_options",
        true,
    );
}

fn interrupted_pack_delete(test: &str, group_delete_sync: bool) {
    const CRASH_ROOT: &str = "WINUSBPOOL_DELETE_BATCH_CONTRACT_CRASH_ROOT";
    const EXIT_AFTER_COMMIT: i32 = 37;

    in_delete_mode(test, !group_delete_sync, || {
        if let Some(root) = std::env::var_os(CRASH_ROOT) {
            let root = PathBuf::from(root);
            let members: [PathBuf; 3] = std::array::from_fn(|id| root.join(format!("member{id}")));
            let pool = PoolEngine::open_with_options(
                &members,
                PoolOpenOptions {
                    batch_file_deletes: true,
                    group_delete_sync,
                    ..Default::default()
                },
            )
            .unwrap();
            for member in &members[..2] {
                block_log(&member.join("data/file_meta.log"));
            }
            pool.delete_path(NAME).unwrap();
            // Bypass Drop's shutdown. Both logs are blocked, so neither copy
            // can land even if the delete worker runs before this exit.
            std::process::exit(EXIT_AFTER_COMMIT);
        }

        let fixture = Fixture::new();
        let pool = fixture.open();
        let id = write_file(&pool, NAME, b"packed delete payload");
        pool.shutdown().unwrap();
        drop(pool);
        let (pack, member): (u64, usize) = fixture
            .db()
            .query_row(
                "SELECT p.pack_id, p.disk_idx FROM small_pack_entries e
             JOIN small_packs p USING (pack_id) WHERE e.file_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("normal shutdown must pack the small seeded file");
        let pack_path = usbpool_core::pack::pack_path(&fixture.roots[member], pack);
        let bytes = fs::read(&pack_path).unwrap();
        let before = delete_state(&fixture, id);

        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CRASH_ROOT, fixture.temp.path())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(EXIT_AFTER_COMMIT), "{child:?}");
        let pending = delete_state(&fixture, id);
        assert!(!pending.live);
        assert_eq!(pending.pending.len(), 1);
        assert_eq!(pending.next_generation, before.next_generation + 1);
        let dead_pack: bool = fixture
            .db()
            .query_row(
                "SELECT live_count = 0 FROM small_packs WHERE pack_id = ?1",
                [pack],
                |row| row.get(0),
            )
            .unwrap();
        assert!(dead_pack);
        assert_eq!(fs::read(&pack_path).unwrap(), bytes);

        fixture.restore_log(0);
        assert!(PoolEngine::open(&fixture.roots).is_err());
        assert_eq!(delete_state(&fixture, id), pending);
        assert_eq!(fs::read(&pack_path).unwrap(), bytes);
        // Mount can reject the blocked path during validation, before append.
        // Only a successful mount after repair guarantees both log copies.
        fixture.restore_log(1);
        let recovered = fixture.open();
        assert!(matches!(
            recovered.stat_path(NAME),
            Err(PoolError::NotFound)
        ));
        recovered.shutdown().unwrap();
        assert!(delete_state(&fixture, id).pending.is_empty());
        for member in [0, 1] {
            let log = fixture.log_bytes(member);
            let deleted = tombstones(&log, id);
            assert!(
                !deleted.is_empty(),
                "member {member} lost the replayed tombstone"
            );
            assert!(deleted
                .iter()
                .all(|frame| *frame == pending.pending[0].frame));
        }
        assert!(
            !pack_path.exists(),
            "confirmed deletion can reclaim the pack"
        );
    });
}
