mod format_v5_support;

use format_v5_support::Fixture;
use rusqlite::{Connection, OpenFlags};
use usbpool_core::{CacheMode, CompressionCodec, PoolEngine, PoolError};

const STRIPE: usize = format_v5_support::S;

fn fixture() -> Fixture {
    Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false)
}

fn open_with_delete_options(fixture: &Fixture, group_delete_sync: bool) -> PoolEngine {
    let mut options = format_v5_support::options(&fixture.meta);
    options.batch_file_deletes = true;
    options.group_delete_sync = group_delete_sync;
    PoolEngine::open_with_options(&fixture.roots, options).unwrap()
}

fn assert_not_found(pool: &PoolEngine, path: &str) {
    assert!(
        matches!(pool.stat_path(path), Err(PoolError::NotFound)),
        "{path} should be hidden immediately"
    );
}

fn assert_file_bytes(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(actual, expected);
}

#[test]
fn v5_delete_clears_reopened_stage_rows_for_a_committed_file() {
    let fixture = fixture();
    let pool = fixture.open();
    let node = pool.create_file("edited.bin", 0).unwrap();
    pool.sync_usb(node.id).unwrap();
    pool.write_at(node.id, 0, b"staged edit").unwrap();
    pool.set_file_times_and_attrs(node.id, Some(0x21), None, None, None)
        .unwrap();
    pool.shutdown_with_mode(false).unwrap();
    drop(pool);

    let pool = fixture.open();
    assert_file_bytes(&pool, node.id, b"staged edit");
    let stage = Connection::open_with_flags(
        fixture.meta.join("commit-v5-stage.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let stage_rows = || {
        stage
            .query_row(
                "SELECT (SELECT COUNT(*) FROM dirty WHERE file_id=?1)
                      + (SELECT COUNT(*) FROM v5_staged_nodes WHERE file_id=?1)
                      + (SELECT COUNT(*) FROM v5_staged_node_epochs WHERE file_id=?1)",
                [node.id],
                |row| row.get::<_, u64>(0),
            )
            .unwrap()
    };
    assert_eq!(stage_rows(), 3);
    pool.delete_path("edited.bin").unwrap();
    assert_eq!(stage_rows(), 0);
    drop(stage);
    pool.shutdown_with_mode(false).unwrap();
    drop(pool);

    let pool = fixture.open();
    assert_not_found(&pool, "edited.bin");
    pool.shutdown().unwrap();
}

// Contract from the v5 delete request (2026-12-15): in WriteBack mode with
// batch_file_deletes enabled, each acknowledged delete is hidden from the local
// namespace immediately, while several intents are published to USB in one
// completion commit. Check both WAL-sync modes, an explicit flush, shutdown,
// replay after reopening, and safe recreation of a deleted path.
#[test]
fn v5_writeback_batched_deletes_hide_then_publish_as_one_batch() {
    for group_delete_sync in [false, true] {
        let fixture = fixture();
        let pool = open_with_delete_options(&fixture, group_delete_sync);

        let quick_names = (0..3)
            .map(|index| format!("quick-{index}.bin"))
            .collect::<Vec<_>>();
        let mut deleted_ids = Vec::new();
        for name in &quick_names {
            deleted_ids.push(pool.create_file(name, 0).unwrap().id);
        }
        // Flush created files so this test measures batched deletion of USB-committed files.
        pool.flush_all().unwrap();

        let before_quick_deletes = pool.v5_publication_metrics().unwrap();
        for name in &quick_names {
            pool.delete_path(name).unwrap();
            assert_not_found(&pool, name);
        }
        assert_eq!(
            pool.v5_publication_metrics().unwrap().commits,
            before_quick_deletes.commits,
            "deletes should stay local until the group is flushed (group_delete_sync={group_delete_sync})"
        );

        pool.flush_all().unwrap();
        let after_flush = pool.v5_publication_metrics().unwrap();
        assert_eq!(after_flush.commits, before_quick_deletes.commits + 1);
        assert!(after_flush.log_appends > before_quick_deletes.log_appends);
        assert!(after_flush.log_syncs > before_quick_deletes.log_syncs);

        // A second group covers the independent shutdown flush path. No USB
        // commit may be counted until shutdown publishes these local intents.
        let shutdown_names = (0..2)
            .map(|index| format!("shutdown-{index}.bin"))
            .collect::<Vec<_>>();
        for name in &shutdown_names {
            deleted_ids.push(pool.create_file(name, 0).unwrap().id);
        }
        pool.flush_all().unwrap();
        let before_shutdown_deletes = pool.v5_publication_metrics().unwrap();
        for name in &shutdown_names {
            pool.delete_path(name).unwrap();
            assert_not_found(&pool, name);
        }
        assert_eq!(
            pool.v5_publication_metrics().unwrap().commits,
            before_shutdown_deletes.commits,
            "the second delete group should remain unpublished until shutdown"
        );
        pool.shutdown().unwrap();
        let after_shutdown = pool.v5_publication_metrics().unwrap();
        assert_eq!(after_shutdown.commits, before_shutdown_deletes.commits + 1);
        assert!(after_shutdown.log_appends > before_shutdown_deletes.log_appends);
        drop(pool);

        let reopened = open_with_delete_options(&fixture, group_delete_sync);
        for name in quick_names.iter().chain(shutdown_names.iter()) {
            assert_not_found(&reopened, name);
        }
        let recreated = reopened.create_file(&quick_names[0], 0).unwrap();
        assert!(recreated.id > *deleted_ids.iter().max().unwrap());
        assert_eq!(
            reopened.stat_path(&quick_names[0]).unwrap().id,
            recreated.id
        );
        reopened.shutdown().unwrap();
    }
}

// Contract from the v5 directory-move request (2026-12-15): moving a nested
// directory within the same pool must preserve descendant IDs and file bytes.
// Repeating the checks after WriteBack shutdown/reopen also protects the
// published namespace and staged file contents from rename/replay regressions.
#[test]
fn v5_same_pool_nested_directory_move_preserves_descendant_ids_and_bytes() {
    let fixture = fixture();
    let pool = open_with_delete_options(&fixture, false);

    let top = pool.create_dir("tree", 0).unwrap();
    let destination = pool.create_dir("destination", 0).unwrap();
    let branch = pool.create_dir("tree/branch", 0).unwrap();
    let deep = pool.create_dir("tree/branch/deep", 0).unwrap();
    let first = pool.create_file("tree/branch/deep/first.bin", 0).unwrap();
    let second = pool.create_file("tree/branch/second.bin", 0).unwrap();
    let first_bytes = (0usize..STRIPE + 37)
        .map(|index| (index.wrapping_mul(17) & 0xff) as u8)
        .collect::<Vec<_>>();
    let second_bytes = vec![0xa7; STRIPE * 2 + 13];
    assert_eq!(
        pool.write_at(first.id, 0, &first_bytes).unwrap(),
        first_bytes.len()
    );
    assert_eq!(
        pool.write_at(second.id, 0, &second_bytes).unwrap(),
        second_bytes.len()
    );

    // The target is under a different existing parent, so this changes both
    // the directory name and parent ID rather than testing a root rename only.
    pool.rename("tree", "destination/moved", false).unwrap();
    let moved = pool.stat_path("destination/moved").unwrap();
    assert_eq!(moved.id, top.id);
    assert_eq!(moved.parent_id, destination.id);
    assert_eq!(
        pool.stat_path("destination/moved/branch").unwrap().id,
        branch.id
    );
    assert_eq!(
        pool.stat_path("destination/moved/branch/deep").unwrap().id,
        deep.id
    );
    assert_eq!(
        pool.stat_path("destination/moved/branch/deep/first.bin")
            .unwrap()
            .id,
        first.id
    );
    assert_eq!(
        pool.stat_path("destination/moved/branch/second.bin")
            .unwrap()
            .id,
        second.id
    );
    assert_not_found(&pool, "tree");
    assert_eq!(pool.list_dir("destination").unwrap()[0].id, top.id);
    assert_file_bytes(&pool, first.id, &first_bytes);
    assert_file_bytes(&pool, second.id, &second_bytes);
    assert_eq!(
        pool.list_dir("destination/moved/branch/deep")
            .unwrap()
            .len(),
        1
    );

    pool.shutdown().unwrap();
    drop(pool);

    let reopened = open_with_delete_options(&fixture, false);
    let moved = reopened.stat_path("destination/moved").unwrap();
    assert_eq!(moved.id, top.id);
    assert_eq!(moved.parent_id, destination.id);
    assert_eq!(
        reopened.stat_path("destination/moved/branch").unwrap().id,
        branch.id
    );
    assert_eq!(
        reopened
            .stat_path("destination/moved/branch/deep")
            .unwrap()
            .id,
        deep.id
    );
    assert_eq!(
        reopened
            .stat_path("destination/moved/branch/deep/first.bin")
            .unwrap()
            .id,
        first.id
    );
    assert_eq!(
        reopened
            .stat_path("destination/moved/branch/second.bin")
            .unwrap()
            .id,
        second.id
    );
    assert_not_found(&reopened, "tree");
    assert_file_bytes(&reopened, first.id, &first_bytes);
    assert_file_bytes(&reopened, second.id, &second_bytes);
    assert_eq!(
        reopened
            .list_dir("destination/moved/branch/deep")
            .unwrap()
            .len(),
        1
    );
    reopened.shutdown().unwrap();
}
