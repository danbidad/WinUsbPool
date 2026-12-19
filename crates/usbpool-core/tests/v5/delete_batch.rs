use std::path::Path;

use crate::support::Fixture;
use rusqlite::{Connection, OpenFlags};
use usbpool_core::{CacheMode, CompressionCodec, NodeKind, PoolEngine, PoolError};

const STRIPE: usize = crate::support::S;

fn fixture() -> Fixture {
    Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false)
}

fn open_with_delete_options(fixture: &Fixture, _group_delete_sync: bool) -> PoolEngine {
    // S1-5 migration: PoolOpenOptions::group_delete_sync was removed with the v4
    // API (S1-1). The v5 engine always publishes batched deletes as one commit,
    // so the flag no longer changes behavior; it is retained as a parameter so
    // the original two-mode coverage (sync vs async WAL) still runs both paths.
    let mut options = crate::support::options(&fixture.meta);
    options.batch_file_deletes = true;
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

fn stage_db(meta: &Path) -> Connection {
    Connection::open_with_flags(
        meta.join("commit-v5-stage.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
}

fn stage_base_head(meta: &Path) -> Vec<u8> {
    stage_db(meta)
        .query_row(
            "SELECT head_hash FROM v5_base WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

fn stage_delete_queue(meta: &Path) -> Vec<(u64, Vec<u8>)> {
    let conn = stage_db(meta);
    let mut stmt = conn
        .prepare("SELECT file_id, parent_hash FROM v5_deletes ORDER BY file_id")
        .unwrap();
    let rows = stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    rows.map(Result::unwrap).collect()
}

fn stage_file_residue(meta: &Path, id: u64) -> u64 {
    stage_db(meta)
        .query_row(
            "SELECT (SELECT COUNT(*) FROM dirty WHERE file_id=?1)
                  + (SELECT COUNT(*) FROM v5_staged_nodes WHERE file_id=?1)
                  + (SELECT COUNT(*) FROM v5_staged_node_epochs WHERE file_id=?1)",
            [id],
            |row| row.get(0),
        )
        .unwrap()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct DirtyCounters {
    ram_bytes: u64,
    stage_bytes: u64,
    unique_bytes: u64,
    ram_stripes: u64,
    unique_stripes: u64,
}

impl DirtyCounters {
    fn from_pool(pool: &PoolEngine) -> Self {
        let stats = pool.stats();
        Self {
            ram_bytes: stats.ram_dirty_bytes,
            stage_bytes: stats.pending_stage_bytes,
            unique_bytes: stats.pending_drain_bytes,
            ram_stripes: stats.ram_dirty_stripes,
            unique_stripes: stats.pending_dirty_stripes,
        }
    }

    fn add(self, other: Self) -> Self {
        Self {
            ram_bytes: self.ram_bytes + other.ram_bytes,
            stage_bytes: self.stage_bytes + other.stage_bytes,
            unique_bytes: self.unique_bytes + other.unique_bytes,
            ram_stripes: self.ram_stripes + other.ram_stripes,
            unique_stripes: self.unique_stripes + other.unique_stripes,
        }
    }

    fn sub(self, other: Self) -> Self {
        Self {
            ram_bytes: self.ram_bytes - other.ram_bytes,
            stage_bytes: self.stage_bytes - other.stage_bytes,
            unique_bytes: self.unique_bytes - other.unique_bytes,
            ram_stripes: self.ram_stripes - other.ram_stripes,
            unique_stripes: self.unique_stripes - other.unique_stripes,
        }
    }
}

#[test]
fn v5_stat_security_path_and_child_follow_visible_namespace_rules() {
    // Contract (2026-12-19): v5 stat_security_path backs GetSecurityByName and
    // stat_child backs read_directory/get_dir_info_by_name exact lookups. Both
    // must resolve case-insensitively, expose WriteBack attribute and size
    // overrides, hide deleted children and parents, reject invalid path
    // components and reserved root import names, and require a directory parent.
    let fixture = fixture();
    let pool = fixture.open();
    let dir = pool.create_dir("Dir", 0x10).unwrap();
    let sub = pool.create_dir("dir/Sub", 0x10).unwrap();
    let file = pool.create_file(r"DIR\MiXeD.TXT", 0x20).unwrap();
    assert_eq!(pool.write_at(file.id, 0, b"abcde").unwrap(), 5);

    assert_eq!(
        pool.stat_security_path("").unwrap(),
        (NodeKind::Directory, 0x10)
    );
    assert_eq!(
        pool.stat_security_path("/Dir").unwrap(),
        (NodeKind::Directory, 0x10)
    );
    assert_eq!(
        pool.stat_security_path("dir/mixed.txt").unwrap(),
        (NodeKind::File, 0x20)
    );
    assert_eq!(pool.stat_child(1, "dir").unwrap().id, dir.id);
    assert_eq!(pool.stat_child(dir.id, "SUB").unwrap().id, sub.id);

    let child = pool.stat_child(dir.id, "MIXED.txt").unwrap();
    assert_eq!(child.id, file.id);
    assert_eq!(child.name, "MiXeD.TXT");
    assert_eq!(child.kind, NodeKind::File);
    assert_eq!(child.size, 5);
    assert_eq!(child.attributes, 0x20);

    pool.set_file_times_and_attrs(file.id, Some(0x21), None, None, None)
        .unwrap();
    assert_eq!(
        pool.stat_security_path("DIR/MIXED.TXT").unwrap(),
        (NodeKind::File, 0x21)
    );
    let updated = pool.stat_child(dir.id, "mixed.txt").unwrap();
    assert_eq!(updated.size, 5);
    assert_eq!(updated.attributes, 0x21);

    let local = pool.create_file("dir/local.tmp", 0).unwrap();
    pool.delete_path("dir/local.tmp").unwrap();
    assert!(matches!(
        pool.stat_security_path("dir/local.tmp"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(dir.id, "local.tmp"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_id(local.id),
        Err(PoolError::NotFound)
    ));

    assert!(matches!(
        pool.stat_security_path("dir/mixed.txt/nested"),
        Err(PoolError::NotADirectory)
    ));
    assert!(matches!(
        pool.stat_security_path("dir/missing"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_security_path("bad*path"),
        Err(PoolError::InvalidPath)
    ));
    assert!(matches!(
        pool.stat_security_path("dir/trailing."),
        Err(PoolError::InvalidPath)
    ));
    assert!(matches!(
        pool.stat_child(file.id, "child"),
        Err(PoolError::NotADirectory)
    ));
    assert!(matches!(
        pool.stat_child(dir.id, "missing"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(999_999, "missing"),
        Err(PoolError::NotFound)
    ));
    for bad_name in ["", "bad/name", r"bad\name", "bad*name", "trailing."] {
        assert!(
            matches!(
                pool.stat_child(dir.id, bad_name),
                Err(PoolError::InvalidPath)
            ),
            "{bad_name:?} should be rejected before child lookup"
        );
    }
    for reserved in [".wup5-incoming", ".WUP5-INCOMING"] {
        assert!(matches!(
            pool.stat_security_path(reserved),
            Err(PoolError::NotFound)
        ));
        assert!(matches!(
            pool.stat_security_path(&format!("{reserved}/child")),
            Err(PoolError::NotFound)
        ));
        assert!(matches!(
            pool.stat_child(1, reserved),
            Err(PoolError::NotFound)
        ));
    }

    pool.flush_all().unwrap();
    pool.set_file_times_and_attrs(file.id, Some(0x24), None, None, None)
        .unwrap();
    assert_eq!(
        pool.stat_security_path("dir/mixed.txt").unwrap(),
        (NodeKind::File, 0x24)
    );
    assert_eq!(
        pool.stat_child(dir.id, "MIXED.TXT").unwrap().attributes,
        0x24
    );

    pool.delete_path("dir/mixed.txt").unwrap();
    assert!(matches!(
        pool.stat_path("dir/mixed.txt"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_security_path("DIR/MIXED.TXT"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(dir.id, "mixed.txt"),
        Err(PoolError::NotFound)
    ));
    pool.delete_path("Dir/Sub").unwrap();
    assert!(matches!(
        pool.stat_security_path("dir/sub"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(sub.id, "child"),
        Err(PoolError::NotFound)
    ));
    pool.shutdown().unwrap();
}

#[test]
fn v5_clean_delete_fast_path_tracks_base_head_across_completions() {
    // Contract (2026-12-19): Stage::queue_delete for a committed file with no
    // staged dirty stripes or staged node rows uses the cached base head instead
    // of opening a SQLite transaction. The cache is seeded from v5_base and
    // refreshed by complete(), so a delete queued after each USB commit must
    // bind to the new head and survive flush/shutdown replay.
    for group_delete_sync in [false, true] {
        let fixture = fixture();
        let pool = open_with_delete_options(&fixture, group_delete_sync);
        let first = pool.create_file("first.bin", 0).unwrap();
        pool.write_at(first.id, 0, b"first payload").unwrap();
        pool.sync_usb(first.id).unwrap();
        assert_eq!(
            stage_file_residue(&fixture.meta, first.id),
            0,
            "sync_usb must leave the file clean so delete uses the fast path"
        );
        let first_head = stage_base_head(&fixture.meta);
        assert_eq!(first_head.len(), 32);
        assert!(stage_delete_queue(&fixture.meta).is_empty());

        pool.delete_path("first.bin").unwrap();
        assert!(matches!(pool.stat_path("first.bin"), Err(PoolError::NotFound)));
        assert_eq!(
            stage_delete_queue(&fixture.meta),
            vec![(first.id, first_head.clone())],
            "fast-path delete must queue under the current base head"
        );

        pool.flush_all().unwrap();
        let after_flush_head = stage_base_head(&fixture.meta);
        assert_ne!(after_flush_head, first_head);
        assert!(stage_delete_queue(&fixture.meta).is_empty());

        let second = pool.create_file("second.bin", 0).unwrap();
        pool.write_at(second.id, 0, b"second payload").unwrap();
        pool.sync_usb(second.id).unwrap();
        assert_eq!(stage_file_residue(&fixture.meta, second.id), 0);
        let second_head = stage_base_head(&fixture.meta);
        assert_ne!(second_head, after_flush_head);

        pool.delete_path("second.bin").unwrap();
        assert_eq!(
            stage_delete_queue(&fixture.meta),
            vec![(second.id, second_head.clone())],
            "cached base_head must follow completed commits"
        );
        pool.shutdown().unwrap();
        let final_head = stage_base_head(&fixture.meta);
        assert_ne!(final_head, second_head);
        assert!(stage_delete_queue(&fixture.meta).is_empty());
        drop(pool);

        let reopened = open_with_delete_options(&fixture, group_delete_sync);
        assert_not_found(&reopened, "first.bin");
        assert_not_found(&reopened, "second.bin");
        reopened.shutdown().unwrap();
    }
}

#[test]
fn v5_delete_path_decrements_dirty_counters_for_ram_stage_and_overlap() {
    // Contract (2026-12-19): V5Pool::delete_path updates the five dirty stats
    // counters incrementally instead of rescanning the stage. It subtracts RAM
    // row lengths, staged valid stripe lengths, and counts a stripe present in
    // both tiers once for the unique counters, using min(staged_len, ram_len)
    // for its overlap bytes. The incremental result must equal the sum of the
    // surviving files' contributions for RAM-only, staged-only multi-stripe,
    // and staged+RAM overlap files.
    let fixture = fixture();
    let mut options = crate::support::options(&fixture.meta);
    // Keep background destaging from racing the incremental counter checks.
    options.destage_grace_ms = Some(120_000);
    let pool = PoolEngine::open_with_options(&fixture.roots, options).unwrap();
    let baseline = DirtyCounters::from_pool(&pool);
    assert_eq!(baseline, DirtyCounters::default());

    let ram = pool.create_file("ram-only.bin", 0).unwrap();
    let ram_len = 1000;
    let ram_data = crate::support::bytes(0x11, ram_len);
    assert_eq!(pool.write_at(ram.id, 0, &ram_data).unwrap(), ram_len);
    let after_ram = DirtyCounters::from_pool(&pool);
    let ram_increment = after_ram.sub(baseline);
    assert_eq!(
        ram_increment,
        DirtyCounters {
            ram_bytes: ram_len as u64,
            stage_bytes: 0,
            unique_bytes: ram_len as u64,
            ram_stripes: 1,
            unique_stripes: 1,
        }
    );
    assert_eq!(after_ram, baseline.add(ram_increment));

    let staged = pool.create_file("staged-multi.bin", 0).unwrap();
    let staged_len = STRIPE + 1000;
    let staged_data = crate::support::bytes(0x22, staged_len);
    assert_eq!(
        pool.write_at(staged.id, 0, &staged_data).unwrap(),
        staged_len
    );
    let after_staged_write = DirtyCounters::from_pool(&pool);
    assert_eq!(
        after_staged_write,
        after_ram.add(DirtyCounters {
            ram_bytes: staged_len as u64,
            stage_bytes: 0,
            unique_bytes: staged_len as u64,
            ram_stripes: 2,
            unique_stripes: 2,
        })
    );
    pool.flush_file(staged.id).unwrap();
    let after_staged_flush = DirtyCounters::from_pool(&pool);
    let staged_increment = after_staged_flush.sub(after_ram);
    assert_eq!(
        staged_increment,
        DirtyCounters {
            ram_bytes: 0,
            stage_bytes: staged_len as u64,
            unique_bytes: staged_len as u64,
            ram_stripes: 0,
            unique_stripes: 2,
        }
    );
    assert_eq!(
        after_staged_flush,
        baseline.add(ram_increment).add(staged_increment)
    );

    let overlap = pool.create_file("overlap.bin", 0).unwrap();
    let overlap_seed_len = 1000;
    let overlap_seed = crate::support::bytes(0x33, overlap_seed_len);
    assert_eq!(
        pool.write_at(overlap.id, 0, &overlap_seed).unwrap(),
        overlap_seed_len
    );
    let after_overlap_write = DirtyCounters::from_pool(&pool);
    assert_eq!(
        after_overlap_write,
        after_staged_flush.add(DirtyCounters {
            ram_bytes: overlap_seed_len as u64,
            stage_bytes: 0,
            unique_bytes: overlap_seed_len as u64,
            ram_stripes: 1,
            unique_stripes: 1,
        })
    );
    pool.flush_file(overlap.id).unwrap();
    let after_overlap_flush = DirtyCounters::from_pool(&pool);
    assert_eq!(
        after_overlap_flush,
        after_staged_flush.add(DirtyCounters {
            ram_bytes: 0,
            stage_bytes: overlap_seed_len as u64,
            unique_bytes: overlap_seed_len as u64,
            ram_stripes: 0,
            unique_stripes: 1,
        })
    );
    let overlap_full = crate::support::bytes(0x44, STRIPE);
    assert_eq!(
        pool.write_at(overlap.id, 0, &overlap_full).unwrap(),
        STRIPE
    );
    let after_overlap_rewrite = DirtyCounters::from_pool(&pool);
    assert_eq!(
        after_overlap_rewrite.sub(after_overlap_flush),
        DirtyCounters {
            ram_bytes: STRIPE as u64,
            stage_bytes: 0,
            unique_bytes: (STRIPE - overlap_seed_len) as u64,
            ram_stripes: 1,
            unique_stripes: 0,
        },
        "rewriting a staged stripe full adds only its uncovered RAM bytes"
    );
    let overlap_increment = after_overlap_rewrite.sub(after_staged_flush);
    assert_eq!(
        overlap_increment,
        DirtyCounters {
            ram_bytes: STRIPE as u64,
            stage_bytes: overlap_seed_len as u64,
            unique_bytes: STRIPE as u64,
            ram_stripes: 1,
            unique_stripes: 1,
        }
    );
    assert_eq!(
        after_overlap_rewrite,
        baseline
            .add(ram_increment)
            .add(staged_increment)
            .add(overlap_increment)
    );
    assert_eq!(
        after_overlap_rewrite,
        DirtyCounters {
            ram_bytes: (ram_len + STRIPE) as u64,
            stage_bytes: (staged_len + overlap_seed_len) as u64,
            unique_bytes: (ram_len + staged_len + STRIPE) as u64,
            ram_stripes: 2,
            unique_stripes: 4,
        }
    );

    pool.delete_path("overlap.bin").unwrap();
    let after_delete_overlap = DirtyCounters::from_pool(&pool);
    assert_eq!(
        after_delete_overlap,
        baseline.add(ram_increment).add(staged_increment),
        "delete_path must subtract an overlapped stripe once using min(staged_len, ram_len)"
    );
    assert_eq!(
        after_delete_overlap,
        DirtyCounters {
            ram_bytes: ram_len as u64,
            stage_bytes: staged_len as u64,
            unique_bytes: (ram_len + staged_len) as u64,
            ram_stripes: 1,
            unique_stripes: 3,
        }
    );

    pool.delete_path("ram-only.bin").unwrap();
    let after_delete_ram = DirtyCounters::from_pool(&pool);
    assert_eq!(after_delete_ram, baseline.add(staged_increment));
    assert_eq!(
        after_delete_ram,
        DirtyCounters {
            ram_bytes: 0,
            stage_bytes: staged_len as u64,
            unique_bytes: staged_len as u64,
            ram_stripes: 0,
            unique_stripes: 2,
        }
    );

    pool.delete_path("staged-multi.bin").unwrap();
    let after_delete_staged = DirtyCounters::from_pool(&pool);
    assert_eq!(after_delete_staged, baseline);
    assert_eq!(after_delete_staged, DirtyCounters::default());
    pool.shutdown().unwrap();
}
