use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, FileEntry, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions,
};

struct Fixture {
    _temp: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(mode: CacheMode) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = vec![temp.path().join("member")];
        let meta = temp.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                cache_mode: mode,
                payload_mask: false,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _temp: temp,
            roots,
            meta,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn db(&self) -> Connection {
        let db = Connection::open_with_flags(
            self.meta.join("meta.db"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }

    fn generation(&self) -> i64 {
        self.db()
            .query_row("SELECT generation FROM meta_state", [], |row| row.get(0))
            .unwrap()
    }
}

fn attrs_and_times(entry: &FileEntry) -> (u32, i64, i64, i64) {
    (
        entry.attributes,
        entry.created_ns,
        entry.modified_ns,
        entry.accessed_ns,
    )
}

fn persisted_attrs_and_times(db: &Connection, id: u64) -> (u32, i64, i64, i64) {
    db.query_row(
        "SELECT attributes, created_ns, modified_ns, accessed_ns FROM nodes WHERE id = ?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )
    .unwrap()
}

fn files_by_id(pool: &PoolEngine, path: &str) -> Vec<FileEntry> {
    let mut files = pool.list_dir(path).unwrap();
    files.sort_unstable_by_key(|file| file.id);
    files
}

fn wait_until(mut predicate: impl FnMut() -> bool, message: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !predicate() {
        assert!(Instant::now() < deadline, "{message}");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn write_back_batches_creates_with_final_attributes_and_updates_live_reads() {
    let f = Fixture::new(CacheMode::WriteBack);
    let pool = f.open();
    let before = f.generation();
    pool.create_dir("files", 0).unwrap();
    let mut expected = Vec::new();
    for idx in 0..300i64 {
        let path = format!("files/file-{idx:03}");
        let file = pool.create_file(&path, 0).unwrap();
        let updated = pool
            .set_file_times_and_attrs(file.id, Some(0x20), Some(idx), Some(idx + 1), Some(idx + 2))
            .unwrap();
        assert_eq!(attrs_and_times(&updated), (0x20, idx, idx + 1, idx + 2));
        assert_eq!(pool.stat_path(&path).unwrap(), updated);
        expected.push(updated);
    }
    assert_eq!(files_by_id(&pool, "files"), expected);
    pool.flush_all().unwrap();
    let generations = f.generation() - before;
    assert!(
        (1..=20).contains(&generations),
        "used {generations} generations"
    );

    let merged_creates: u64 = f
        .db()
        .query_row(
            "SELECT count(*) FROM meta_delta
             WHERE generation > ?1 AND json_extract(record, '$.op') = 'Create'
                 AND json_extract(record, '$.attributes') = 32",
            [before],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        merged_creates >= 280,
        "merged {merged_creates} attribute updates"
    );
    pool.shutdown_with_mode(false).unwrap();
    let reopened = f.open();
    assert_eq!(files_by_id(&reopened, "files"), expected);
    let next = reopened.create_file("next", 0).unwrap();
    assert!(next.id > expected.last().unwrap().id);
    reopened.shutdown_with_mode(false).unwrap();
}

#[test]
fn identical_attributes_and_times_do_not_advance_generation_in_either_mode() {
    for mode in [CacheMode::WriteBack, CacheMode::WriteThrough] {
        let f = Fixture::new(mode);
        let pool = f.open();
        let file = pool.create_file("same", 0x20).unwrap();
        pool.flush_all().unwrap();
        let generation = f.generation();
        let updated = pool
            .set_file_times_and_attrs(
                file.id,
                Some(file.attributes),
                Some(file.created_ns),
                Some(file.modified_ns),
                Some(file.accessed_ns),
            )
            .unwrap();
        assert_eq!(updated, file);
        assert_eq!(
            pool.set_file_times_and_attrs(file.id, None, None, None, None)
                .unwrap(),
            file
        );
        pool.flush_all().unwrap();
        assert_eq!(f.generation(), generation, "{mode:?}");
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn deferred_metadata_survives_mutations_flush_drain_and_both_shutdown_modes() {
    for drain in [false, true] {
        let f = Fixture::new(CacheMode::WriteBack);
        let pool = f.open();
        pool.create_dir("dir", 0).unwrap();
        let file = pool.create_file("dir/source", 0).unwrap();
        let renamed = pool
            .set_file_times_and_attrs(file.id, Some(0x20), Some(11), Some(12), Some(13))
            .unwrap();
        pool.rename("dir/source", "dir/dest", false).unwrap();
        assert_eq!(pool.stat_path("dir/dest").unwrap().id, file.id);
        assert_eq!(
            persisted_attrs_and_times(&f.db(), file.id),
            attrs_and_times(&renamed)
        );

        let deleted = pool.create_file("dir/deleted", 0).unwrap();
        pool.delete_path("dir/deleted").unwrap();
        assert!(matches!(pool.stat_id(deleted.id), Err(PoolError::NotFound)));

        let sized = pool.create_file("dir/sized", 0).unwrap();
        assert_eq!(pool.set_file_size(sized.id, 4096).unwrap().size, 4096);
        assert_eq!(pool.write_at(sized.id, 0, b"payload").unwrap(), 7);
        pool.flush_file(sized.id).unwrap();

        let flushed = pool.create_file("dir/flushed", 0x20).unwrap();
        pool.flush_file(flushed.id).unwrap();
        assert_eq!(
            persisted_attrs_and_times(&f.db(), flushed.id),
            attrs_and_times(&flushed)
        );

        let all = pool.create_file("dir/all", 0x20).unwrap();
        pool.flush_all().unwrap();
        assert_eq!(
            persisted_attrs_and_times(&f.db(), all.id),
            attrs_and_times(&all)
        );
        let drained = pool.create_file("dir/drained", 0x20).unwrap();
        pool.drain_cache().unwrap();
        assert_eq!(
            persisted_attrs_and_times(&f.db(), drained.id),
            attrs_and_times(&drained)
        );
        let drained_all = pool.create_file("dir/drained-all", 0x20).unwrap();
        pool.drain_all().unwrap();
        assert_eq!(
            persisted_attrs_and_times(&f.db(), drained_all.id),
            attrs_and_times(&drained_all)
        );

        let last = pool.create_file("dir/last", 0x20).unwrap();
        pool.shutdown_with_mode(drain).unwrap();
        let reopened = f.open();
        assert!(matches!(
            reopened.stat_path("dir/source"),
            Err(PoolError::NotFound)
        ));
        assert!(matches!(
            reopened.stat_id(deleted.id),
            Err(PoolError::NotFound)
        ));
        assert_eq!(
            attrs_and_times(&reopened.stat_path("dir/dest").unwrap()),
            attrs_and_times(&renamed)
        );
        assert_eq!(reopened.stat_path("dir/last").unwrap(), last);
        assert_eq!(reopened.stat_path("dir/sized").unwrap().size, 4096);
        let mut data = [0; 4096];
        assert_eq!(reopened.read_at(sized.id, 0, &mut data).unwrap(), 4096);
        assert_eq!(&data[..7], b"payload");
        assert!(data[7..].iter().all(|&byte| byte == 0));
        reopened.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn write_through_commits_creates_and_attribute_changes_immediately() {
    let f = Fixture::new(CacheMode::WriteThrough);
    let pool = f.open();
    let before = f.generation();
    let file = pool.create_file("immediate", 0).unwrap();
    assert_eq!(f.generation(), before + 1);
    assert_eq!(
        persisted_attrs_and_times(&f.db(), file.id),
        attrs_and_times(&file)
    );

    let updated = pool
        .set_file_times_and_attrs(file.id, Some(0x20), Some(21), Some(22), Some(23))
        .unwrap();
    assert_eq!(f.generation(), before + 2);
    assert_eq!(
        persisted_attrs_and_times(&f.db(), file.id),
        attrs_and_times(&updated)
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn idle_batch_merges_partial_updates_to_an_existing_file() {
    let f = Fixture::new(CacheMode::WriteBack);
    let pool = f.open();
    let file = pool.create_file("existing", 0).unwrap();
    pool.flush_all().unwrap();
    let before = f.generation();

    pool.set_file_times_and_attrs(file.id, Some(0x20), Some(31), Some(32), None)
        .unwrap();
    let updated = pool
        .set_file_times_and_attrs(file.id, None, None, Some(33), Some(34))
        .unwrap();
    assert_eq!(pool.stat_id(file.id).unwrap(), updated);
    wait_until(
        || f.generation() > before,
        "deferred updates did not commit while idle",
    );
    assert_eq!(f.generation(), before + 1);
    assert_eq!(
        persisted_attrs_and_times(&f.db(), file.id),
        (0x20, 31, 33, 34)
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn periodic_delta_replays_batched_creates_and_attribute_updates() {
    let f = Fixture::new(CacheMode::WriteBack);
    let pool = f.open();
    let existing = pool.create_file("existing", 0).unwrap();
    pool.shutdown_with_mode(true).unwrap();
    let base: u64 = f
        .db()
        .query_row("SELECT last_backup_gen FROM pack_state", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert!(base > 0);

    let pool = f.open();
    pool.create_dir("new-dir", 0).unwrap();
    let new = pool.create_file("new-dir/new-file", 0).unwrap();
    let new = pool
        .set_file_times_and_attrs(new.id, Some(0x20), Some(41), Some(42), Some(43))
        .unwrap();
    let existing = pool
        .set_file_times_and_attrs(existing.id, Some(0x20), Some(44), Some(45), Some(46))
        .unwrap();
    pool.set_metadata_backup_intervals(Duration::from_secs(3600), Duration::from_millis(10));
    wait_until(
        || {
            let end: Option<u64> = f
                .db()
                .query_row("SELECT max(generation) FROM meta_delta", [], |row| {
                    row.get(0)
                })
                .unwrap();
            end.is_some_and(|end| {
                f.roots[0]
                    .join("meta_backups")
                    .join(format!("delta_{base:016x}_{end:016x}.jsonl.zst"))
                    .is_file()
            })
        },
        "periodic delta did not publish the batched changes",
    );
    pool.shutdown_with_mode(false).unwrap();

    fs::remove_file(f.meta.join("meta.db")).unwrap();
    let report = rebuild_meta_from_members(&f.roots, &f.meta, false).unwrap();
    assert_eq!(report.used_backup_gen, Some(base));
    let restored = f.open();
    for (path, expected) in [("existing", existing), ("new-dir/new-file", new)] {
        let entry = restored.stat_path(path).unwrap();
        assert_eq!(entry.id, expected.id);
        assert_eq!(attrs_and_times(&entry), attrs_and_times(&expected));
    }
    restored.shutdown_with_mode(false).unwrap();
}
