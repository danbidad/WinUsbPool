// Contract: directory snapshot sharing migrated from
// tests/plan2_stage4_dir_search.rs to the single v5 API (S1-1). The first
// case exercises list_dir_shared_by_id snapshot replacement under concurrent
// mutation (unchanged); the 100k-children case seeds through the public API
// instead of the removed v4 meta.db schema.
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_core::{CacheMode, FileEntry, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions};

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

fn open_pool(options: PoolOpenOptions, roots: &[PathBuf]) -> PoolEngine {
    PoolEngine::open_with_options(roots, options).unwrap()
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
    let pool = open_pool(PoolOpenOptions::default(), &init_pool(&temp));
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
    // S1-5 migration: v5 sorts by (name_key, id) with name_key uppercasing,
    // so "alpha" sorts before "Zulu" (the v4 byte-order assumption inverted).
    assert_eq!(created[0].name, "alpha");
    assert_eq!(created[1].name, "Zulu");

    pool.rename("files/Zulu", "files/Beta", false).unwrap();
    let renamed = pool.list_dir_shared_by_id(dir).unwrap();
    assert!(!Arc::ptr_eq(&created, &renamed));
    assert_eq!(created[1].name, "Zulu");
    // Contract: after rename to "Beta", name_key order is alpha < Beta.
    assert_eq!(renamed[0].name, "alpha");
    assert_eq!(renamed[1].name, "Beta");
    assert_eq!(renamed[1].id, original.id);

    let updated = pool.set_file_size(original.id, 8192).unwrap();
    let resized = pool.list_dir_shared_by_id(dir).unwrap();
    assert!(!Arc::ptr_eq(&renamed, &resized));
    assert_eq!(renamed[1].size, 0);
    assert_eq!(resized[1].size, updated.size);
    assert_eq!(resized[1].size, 8192);

    pool.delete_path("files/alpha").unwrap();
    let deleted = pool.list_dir_shared_by_id(dir).unwrap();
    assert!(!Arc::ptr_eq(&resized, &deleted));
    assert_eq!(resized[0].name, "alpha");
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].id, original.id);
    assert!(Arc::ptr_eq(
        &deleted,
        &pool.list_dir_shared_by_id(dir).unwrap()
    ));
    // S1-5 migration: v5's dir cache is generation-scoped (seq, overlay
    // epoch, ram_ver), so any mutation invalidates every directory's cached
    // Arc. The unrelated directory must still list the same contents; only
    // the snapshot identity (Arc pointer) changes.
    assert_eq!(
        pool.list_dir_shared_by_id(other).unwrap().as_ref(),
        unrelated.as_ref()
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn hundred_thousand_children_share_one_sorted_listing_across_readers() {
    const COUNT: usize = 100_000;
    let temp = tempfile::tempdir().unwrap();
    let roots = init_pool(&temp);
    // Contract (S1-5 migration): the v4 meta.db bulk-seed is gone, so the
    // 100k children are created through the public API with WriteBack and a
    // large RAM cache. Setup is slower than the old single-transaction seed
    // but exercises the real v5 create path; the listing/sharing assertions
    // below are unchanged.
    let seed_pool = open_pool(
        PoolOpenOptions {
            meta_dir_override: Some(temp.path().join("meta")),
            cache_mode_override: Some(CacheMode::WriteBack),
            ram_cache_bytes_override: Some(512 * 1024 * 1024),
            max_cache_bytes_override: Some(0),
            destage_grace_ms: Some(3_600_000),
            batch_file_deletes: true,
            ..Default::default()
        },
        &roots,
    );
    let root = seed_pool.create_dir("children", 0).unwrap().id;
    for index in 0..COUNT {
        let ext = if index % 100 == 0 { "txt" } else { "bin" };
        seed_pool
            .create_file(&format!("children/item-{index:06}.{ext}"), 0)
            .unwrap();
    }
    seed_pool.shutdown_with_mode(false).unwrap();
    drop(seed_pool);

    let pool = open_pool(PoolOpenOptions::default(), &roots);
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
