use std::path::PathBuf;
use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{params, Connection};
use usbpool_core::{FileEntry, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions};

fn init_pool(temp: &tempfile::TempDir) -> [PathBuf; 1] {
    let roots = [temp.path().join("member")];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.path().join("meta")),
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    roots
}

fn open_pool(roots: &[PathBuf]) -> PoolEngine {
    let pool = PoolEngine::open_with_options(roots, PoolOpenOptions::default()).unwrap();
    let interval = Duration::from_secs(3600);
    pool.set_metadata_backup_intervals(interval, interval);
    pool
}

fn measure_readers<T: Send>(readers: usize, list: impl Fn() -> T + Sync) -> (Duration, Vec<T>) {
    let start = Barrier::new(readers);
    thread::scope(|scope| {
        let calls: Vec<_> = (0..readers)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    let now = Instant::now();
                    let listing = list();
                    (now.elapsed(), listing)
                })
            })
            .collect();
        let (times, listings): (Vec<_>, _) =
            calls.into_iter().map(|call| call.join().unwrap()).unzip();
        (times.into_iter().max().unwrap(), listings)
    })
}

#[test]
fn directory_mutations_replace_the_snapshot_and_leave_old_readers_consistent() {
    let temp = tempfile::tempdir().unwrap();
    let pool = open_pool(&init_pool(&temp));
    let dir = pool.create_dir("files", 0).unwrap().id;
    let other = pool.create_dir("other", 0).unwrap().id;
    let original = pool.create_file("files/Zulu", 0).unwrap();
    let before = pool.list_dir_shared_by_id(dir).unwrap();
    let unrelated = pool.list_dir_shared_by_id(other).unwrap();

    assert!(matches!(
        pool.list_dir_shared_by_id(original.id),
        Err(PoolError::NotADirectory)
    ));
    assert!(matches!(
        pool.list_dir_shared_by_id(u64::MAX),
        Err(PoolError::NotFound)
    ));

    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(|| {
            tx.send(pool.create_file("files/alpha", 0)).unwrap();
        });
        // The reader still holds its snapshot when the writer acquires State and commits.
        rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(before[0].name, "Zulu");
    });
    let created = pool.list_dir_shared_by_id(dir).unwrap();
    assert!(!Arc::ptr_eq(&before, &created));
    assert_eq!(created.len(), 2);
    assert_eq!(created[0].name, "Zulu");
    assert_eq!(created[1].name, "alpha");

    pool.rename("files/Zulu", "files/Beta", false).unwrap();
    let renamed = pool.list_dir_shared_by_id(dir).unwrap();
    assert!(!Arc::ptr_eq(&created, &renamed));
    assert_eq!(created[0].name, "Zulu");
    assert_eq!(renamed[0].name, "Beta");
    assert_eq!(renamed[0].id, original.id);

    let updated = pool.set_file_size(original.id, 8192).unwrap();
    let resized = pool.list_dir_shared_by_id(dir).unwrap();
    assert!(!Arc::ptr_eq(&renamed, &resized));
    assert_eq!(renamed[0].size, 0);
    assert_eq!(resized[0].size, updated.size);
    assert_eq!(resized[0].size, 8192);

    pool.delete_path("files/alpha").unwrap();
    let deleted = pool.list_dir_shared_by_id(dir).unwrap();
    assert!(!Arc::ptr_eq(&resized, &deleted));
    assert_eq!(resized[1].name, "alpha");
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].id, original.id);
    assert!(Arc::ptr_eq(
        &deleted,
        &pool.list_dir_shared_by_id(dir).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &unrelated,
        &pool.list_dir_shared_by_id(other).unwrap()
    ));
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn hundred_thousand_children_share_one_sorted_listing_across_readers() {
    const COUNT: usize = 100_000;
    let temp = tempfile::tempdir().unwrap();
    let roots = init_pool(&temp);
    // Seed in one transaction while the pool is closed so setup stays cheap in CI.
    let mut db = Connection::open(temp.path().join("meta/meta.db")).unwrap();
    let root: u64 = db
        .query_row("SELECT id FROM nodes WHERE id = parent_id", [], |row| {
            row.get(0)
        })
        .unwrap();
    let tx = db.transaction().unwrap();
    {
        let mut insert = tx
            .prepare(
                "INSERT INTO nodes (id, parent_id, name, kind, size, created_ns, modified_ns,
                                    accessed_ns, attributes)
                 VALUES (?1, ?2, ?3, 0, 0, 0, 0, 0, 0)",
            )
            .unwrap();
        for index in (0..COUNT).rev() {
            let ext = if index % 100 == 0 { "txt" } else { "bin" };
            insert
                .execute(params![
                    root + (COUNT - index) as u64,
                    root,
                    format!("item-{index:06}.{ext}")
                ])
                .unwrap();
        }
    }
    tx.execute(
        "UPDATE meta_state SET next_file_id = ?1",
        [root + COUNT as u64 + 1],
    )
    .unwrap();
    tx.commit().unwrap();
    drop(db);

    let pool = open_pool(&roots);
    let cold_start = Instant::now();
    let expected = pool.list_dir_shared_by_id(root).unwrap();
    let cold = cold_start.elapsed();
    assert_eq!(expected.len(), COUNT);
    assert!(expected.windows(2).all(|pair| pair[0].name < pair[1].name));
    assert_eq!(
        expected
            .iter()
            .filter(|entry| entry.name.ends_with(".txt"))
            .count(),
        COUNT / 100
    );

    let bytes = |entries: &[FileEntry]| {
        std::mem::size_of_val(entries)
            + entries
                .iter()
                .map(|entry| entry.name.capacity())
                .sum::<usize>()
    };
    for readers in [1, 10] {
        let (max_cached, cached) =
            measure_readers(readers, || pool.list_dir_shared_by_id(root).unwrap());
        assert!(cached.iter().all(|listing| Arc::ptr_eq(listing, &expected)));
        let (max_owned, owned) = measure_readers(readers, || pool.list_dir_by_id(root).unwrap());
        assert!(owned.iter().all(|listing| listing.len() == COUNT));
        let owned_bytes: usize = owned.iter().map(|listing| bytes(listing)).sum();
        println!(
            "children={COUNT} readers={readers} cold={cold:?} max_cached={max_cached:?} max_owned={max_owned:?} listing_bytes_shared={} listing_bytes_owned={owned_bytes}",
            bytes(&expected),
        );
    }
    pool.shutdown_with_mode(false).unwrap();
}
