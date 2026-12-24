use super::support::Fixture;
use std::fs;
use usbpool_core::{
    v6::{local_slab_crc_path, meta_db::META_DB_FILE, DATA_DIR_NAME, SLAB_BYTES, SLAB_CRC_BYTES, SUPERBLOCK_FILE},
    CacheMode, PoolEngine, PoolOpenOptions, RaidMode, CLUSTER_SIZE, DEFAULT_STRIPE_SIZE,
    FORMAT_VERSION_V6,
};

#[test]
fn write_through_publishes_fixed_size_slabs_and_reopens() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            ..Default::default()
        },
    )
    .unwrap();
    let metadata = pool.metadata();
    assert_eq!(metadata.format_version, FORMAT_VERSION_V6);
    assert_eq!(
        (
            metadata.cluster_size,
            metadata.stripe_size,
            metadata.slab_stripes
        ),
        (CLUSTER_SIZE, DEFAULT_STRIPE_SIZE, 128)
    );
    assert!(fx.meta.join(META_DB_FILE).is_file());
    assert!(fx.roots[0].join(SUPERBLOCK_FILE).is_file());
    let expected = vec![0x17; CLUSTER_SIZE];
    let id = pool.create_file("data", 0).unwrap().id;
    let before = pool.io_counters();
    let (written, _) = pool.write_at_info(id, 0, &expected, false, false).unwrap();
    assert_eq!(written, expected.len());
    assert!(pool.stats().staged_bytes > 0);
    pool.flush_file(id).unwrap();
    let after = pool.io_counters();
    assert_eq!(
        after.file_written_bytes - before.file_written_bytes,
        expected.len() as u64
    );
    assert!(after.usb_written_bytes - before.usb_written_bytes >= expected.len() as u64);
    assert_eq!(pool.stats().staged_bytes, 0);
    // The USB slab owns only data. Its checksum file is stored under local metadata.
    let mut slab_files = fs::read_dir(fx.roots[0].join(DATA_DIR_NAME)).unwrap();
    let entry = slab_files.next().unwrap().unwrap();
    assert!(slab_files.next().is_none());
    let name = entry.file_name();
    let slab = name.to_str().unwrap().strip_prefix("s-").unwrap().strip_suffix(".bin").unwrap();
    let slab = u32::from_str_radix(slab, 16).unwrap();
    assert_eq!(entry.metadata().unwrap().len(), SLAB_BYTES);
    let crc = fs::read(local_slab_crc_path(&fx.meta, 0, slab)).unwrap();
    assert_eq!(crc.len() as u64, SLAB_CRC_BYTES);
    assert!(crc.iter().any(|&byte| byte != 0));
    pool.shutdown().unwrap();
    drop(pool);
    let reopened = fx.open();
    let mut actual = vec![0; expected.len()];
    assert_eq!(reopened.read_at(id, 0, &mut actual).unwrap(), actual.len());
    assert_eq!(actual, expected);
    assert_eq!(
        reopened.io_counters().file_read_bytes,
        expected.len() as u64
    );
}

fn wt_pool(fx: &Fixture, max_cache: Option<u64>) -> PoolEngine {
    PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            max_cache_bytes_override: max_cache,
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn write_through_idle_drains_multiple_files() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = wt_pool(&fx, None);
    let mut ids = Vec::new();
    for i in 0..8 {
        let id = pool.create_file(&format!("idle-{i}"), 0).unwrap().id;
        pool.write_at_info(id, 0, &vec![i as u8; 4096], false, false)
            .unwrap();
        ids.push(id);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while pool.stats().staged_bytes != 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(pool.stats().staged_bytes, 0);
    assert!(pool.io_counters().usb_written_bytes >= 8 * 4096);
    pool.shutdown().unwrap();
    drop(pool);
    let reopened = fx.open();
    for (i, id) in ids.into_iter().enumerate() {
        let mut data = vec![0; 4096];
        reopened.read_at(id, 0, &mut data).unwrap();
        assert_eq!(data, vec![i as u8; 4096]);
    }
}

#[test]
fn write_through_batch_pressure_drains_multiple_files() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = wt_pool(&fx, None);
    for i in 0..256 {
        let id = pool.create_file(&format!("batch-{i}"), 0).unwrap().id;
        pool.write_at_info(id, 0, &vec![0x71; 16384], false, false)
            .unwrap();
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while pool.stats().staged_bytes != 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(pool.stats().staged_bytes, 0);
    assert!(pool.io_counters().usb_written_bytes >= 4 * 1024 * 1024);
}

#[test]
fn write_through_zero_cache_drains_immediately() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = wt_pool(&fx, Some(0));
    let id = pool.create_file("zero", 0).unwrap().id;
    pool.write_at_info(id, 0, &[42; 4096], false, false)
        .unwrap();
    assert_eq!(pool.stats().staged_bytes, 0);
}

#[test]
fn write_through_reopens_staged_size_mtime_and_sequential_tail() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = wt_pool(&fx, None);
    let expected = vec![0x53; DEFAULT_STRIPE_SIZE + CLUSTER_SIZE];
    let id = pool.create_file("tail", 0).unwrap().id;
    let (_, written) = pool.write_at_info(id, 0, &expected, false, false).unwrap();
    assert_eq!(written.size, expected.len() as u64);
    // Drop the engine without calling flush or shutdown.
    drop(pool);

    let reopened = wt_pool(&fx, None);
    let recovered = reopened.stat_id(id).unwrap();
    assert_eq!(recovered.size, written.size);
    assert_eq!(recovered.modified_ns, written.modified_ns);
    let mut buffer = vec![0; expected.len()];
    assert_eq!(
        reopened.read_at(id, 0, &mut buffer).unwrap(),
        expected.len()
    );
    assert_eq!(buffer, expected);
}

#[test]
fn write_through_size_cleanup_only_marks_files_with_staged_size() {
    use usbpool_core::v6::stage::STAGE_FILE;

    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = wt_pool(&fx, None);
    let id = pool.create_file("copy", 0).unwrap().id;
    let db = rusqlite::Connection::open(fx.meta.join(META_DB_FILE)).unwrap();
    db.execute_batch(
        "CREATE TABLE test_size_cleanup (file_id INTEGER NOT NULL);
         CREATE TRIGGER test_count_size_cleanup AFTER INSERT ON v6_stage_size_cleanup
         BEGIN INSERT INTO test_size_cleanup VALUES (NEW.file_id); END;",
    )
    .unwrap();
    let cleanup_count = || {
        db.query_row(
            "SELECT count(*) FROM test_size_cleanup WHERE file_id=?1",
            [id],
            |row| row.get::<_, usize>(0),
        )
        .unwrap()
    };
    let stage = rusqlite::Connection::open(fx.meta.join(STAGE_FILE)).unwrap();
    let has_staged_size = || {
        stage
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM staged_sizes WHERE file_id=?1)",
                [id],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    };

    let len = 4096;
    let created = 1_612_325_100_000_000_000;
    let before_write = created + 1_000_000_000;
    let after_write = before_write + 1_000_000_000;
    let readonly_archive = 0x01 | 0x20;

    assert!(!has_staged_size());
    pool.set_file_size(id, len as u64).unwrap();
    let before = pool
        .set_file_times_and_attrs(id, Some(0x20), Some(created), Some(before_write), None)
        .unwrap();
    assert_eq!(before.modified_ns, before_write);
    assert_eq!(cleanup_count(), 0);
    assert!(!has_staged_size());

    let bytes = vec![0x39; len];
    assert_eq!(pool.write_at(id, 0, &bytes).unwrap(), len);
    assert!(has_staged_size());
    let after = pool
        .set_file_times_and_attrs(id, Some(readonly_archive), None, Some(after_write), None)
        .unwrap();
    // Contract: set_file_times_and_attrs defers stage_v6.db staged_sizes deletion until the next
    // stage write or drain so it avoids an extra FULL fsync per small file, while stat_id already
    // serves the committed metadata values and flush_file clears staged_sizes.
    assert_eq!(cleanup_count(), 1);
    assert!(has_staged_size());
    assert_eq!(pool.stat_id(id).unwrap(), after);
    pool.flush_file(id).unwrap();
    assert!(!has_staged_size());
    assert_eq!(pool.stat_id(id).unwrap(), after);
    assert_eq!(after.modified_ns, after_write);
    assert_eq!(after.created_ns, created);
    assert_eq!(after.attributes, readonly_archive);
    let mut actual = vec![0; len];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), len);
    assert_eq!(actual, bytes);
}

#[test]
fn write_through_cleanup_keeps_truncate_and_delete_across_reopen() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = wt_pool(&fx, None);
    let id = pool.create_file("truncate", 0).unwrap().id;
    let deleted = pool.create_file("delete", 0).unwrap().id;
    let data = vec![0x27; CLUSTER_SIZE * 2];
    let (_, written) = pool.write_at_info(id, 0, &data, false, false).unwrap();
    pool.write_at_info(deleted, 0, &data, false, false).unwrap();
    let db = rusqlite::Connection::open(fx.meta.join(META_DB_FILE)).unwrap();
    let seq = || {
        db.query_row("SELECT last_tx_seq FROM pool_state", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap()
    };
    let before = seq();
    assert_eq!(
        pool.set_file_times_and_attrs(
            id,
            Some(written.attributes),
            Some(written.created_ns),
            Some(written.modified_ns),
            Some(written.accessed_ns),
        )
        .unwrap(),
        written
    );
    assert_eq!(seq(), before);

    let created = 1_612_325_100_000_000_000;
    let attrs = 0x20;
    for file in [id, deleted] {
        pool.set_file_times_and_attrs(file, Some(attrs), Some(created), Some(created), None)
            .unwrap();
    }
    let replacement = vec![0x65; CLUSTER_SIZE];
    assert_eq!(
        pool.write_at(id, 0, &replacement).unwrap(),
        replacement.len()
    );
    let shrunk = pool.set_file_size(id, CLUSTER_SIZE as u64).unwrap();
    assert_eq!(shrunk.created_ns, created);
    assert_eq!(shrunk.attributes, attrs);
    pool.rename("truncate", "renamed", false).unwrap();
    pool.delete_path("delete").unwrap();
    drop(db);
    drop(pool);

    let reopened = wt_pool(&fx, None);
    let renamed = reopened.stat_path("renamed").unwrap();
    assert_eq!(renamed.id, id);
    assert_eq!(renamed.size, shrunk.size);
    assert_eq!(renamed.created_ns, shrunk.created_ns);
    assert_eq!(renamed.modified_ns, shrunk.modified_ns);
    assert_eq!(renamed.attributes, shrunk.attributes);
    assert!(matches!(
        reopened.stat_path("truncate"),
        Err(usbpool_core::PoolError::NotFound)
    ));
    assert!(matches!(
        reopened.stat_id(deleted),
        Err(usbpool_core::PoolError::NotFound)
    ));
    let mut buffer = vec![0; data.len()];
    assert_eq!(reopened.read_at(id, 0, &mut buffer).unwrap(), CLUSTER_SIZE);
    assert_eq!(&buffer[..CLUSTER_SIZE], replacement);
}

#[test]
fn write_through_concurrent_writes_and_drains_preserve_data() {
    let fx = Fixture::new(RaidMode::Raid5, 3);
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            ram_cache_bytes_override: Some(0),
            max_cache_bytes_override: Some(32 * 1024 * 1024),
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let ids: Vec<_> = (0..3)
        .map(|i| pool.create_file(&format!("parallel-{i}"), 0).unwrap().id)
        .collect();
    let start = std::sync::Barrier::new(ids.len() + 1);
    let batch = 4 * 1024 * 1024;
    std::thread::scope(|scope| {
        for (i, &id) in ids.iter().enumerate() {
            let pool = &pool;
            let start = &start;
            scope.spawn(move || {
                let data = vec![i as u8 + 1; batch];
                start.wait();
                pool.write_at_info(id, 0, &data, false, false).unwrap();
                pool.write_at_info(id, batch as u64, &data, false, false)
                    .unwrap();
            });
        }
        start.wait();
        pool.flush_all().unwrap();
    });
    pool.flush_all().unwrap();
    assert_eq!(pool.stats().staged_bytes, 0);
    for (i, &id) in ids.iter().enumerate() {
        let mut data = vec![0; batch * 2];
        assert_eq!(pool.read_at(id, 0, &mut data).unwrap(), data.len());
        assert!(data.iter().all(|&byte| byte == i as u8 + 1));
    }
}

fn cleanup_marker(db: &rusqlite::Connection, file: u64) -> bool {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM v6_stage_size_cleanup WHERE file_id=?1)",
        [file],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn write_through_reopens_at_each_size_cleanup_boundary() {
    use usbpool_core::v6::stage::STAGE_FILE;

    for boundary in ["meta-committed", "stage-cleared", "merge-aborted", "merged"] {
        let fx = Fixture::new(RaidMode::Raid0, 1);
        let pool = wt_pool(&fx, None);
        let file = pool.create_file("original", 0).unwrap().id;
        let other = pool.create_file("other", 0).unwrap().id;
        let piggy = pool.create_file("piggy", 0).unwrap().id;
        let original = vec![0xa1; CLUSTER_SIZE];
        assert_eq!(pool.write_at(file, 0, &original).unwrap(), original.len());
        let db = rusqlite::Connection::open(fx.meta.join(META_DB_FILE)).unwrap();
        let stage = rusqlite::Connection::open(fx.meta.join(STAGE_FILE)).unwrap();
        let staged = || {
            stage
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM staged_sizes WHERE file_id=?1)",
                    [file],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
        };
        assert!(staged(), "{boundary}");
        if boundary == "meta-committed" {
            stage
                .execute_batch(
                    "CREATE TRIGGER stop_size_clear BEFORE DELETE ON staged_sizes
                 BEGIN SELECT RAISE(ABORT, 'stop after meta commit'); END;",
                )
                .unwrap();
        }
        let timestamp = 1_612_325_100_000_000_000;
        let attrs = 0x20;
        // Contract: set_file_times_and_attrs durably commits the metadata update and
        // v6_stage_size_cleanup marker, deferring the stage_v6.db staged_sizes delete to the next
        // stage write (here writing `piggy`) so small-file copies avoid an extra stage FULL fsync.
        pool.set_file_times_and_attrs(
            file,
            Some(attrs),
            Some(timestamp),
            Some(timestamp),
            Some(timestamp),
        )
        .unwrap();
        assert!(cleanup_marker(&db, file), "{boundary}");
        assert!(staged(), "{boundary}");

        let piggy_write = pool.write_at(piggy, 0, &[0x55; 64]);
        if boundary == "meta-committed" {
            assert!(piggy_write
                .unwrap_err()
                .to_string()
                .contains("stop after meta commit"));
        } else {
            assert_eq!(piggy_write.unwrap(), 64);
        }
        assert!(cleanup_marker(&db, file), "{boundary}");
        assert_eq!(staged(), boundary == "meta-committed", "{boundary}");

        if boundary == "merge-aborted" {
            db.execute_batch(&format!(
                "CREATE TRIGGER stop_metadata_merge BEFORE UPDATE OF modified_ns ON nodes
                 WHEN OLD.file_id={other}
                 BEGIN SELECT RAISE(ABORT, 'stop metadata merge'); END;",
            ))
            .unwrap();
        }
        if matches!(boundary, "merge-aborted" | "merged") {
            let result = pool.set_file_times_and_attrs(other, None, None, Some(timestamp), None);
            if boundary == "merge-aborted" {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("stop metadata merge"));
                assert!(cleanup_marker(&db, file));
            } else {
                result.unwrap();
                assert!(!cleanup_marker(&db, file));
            }
        }
        drop(pool);
        assert_eq!(
            cleanup_marker(&db, file),
            boundary != "merged",
            "{boundary}"
        );
        assert_eq!(staged(), boundary == "meta-committed", "{boundary}");
        stage
            .execute_batch("DROP TRIGGER IF EXISTS stop_size_clear")
            .unwrap();
        db.execute_batch("DROP TRIGGER IF EXISTS stop_metadata_merge")
            .unwrap();

        let reopened = wt_pool(&fx, None);
        let entry = reopened.stat_path("original").unwrap();
        assert_eq!(entry.size, original.len() as u64, "{boundary}");
        assert_eq!(entry.created_ns, timestamp, "{boundary}");
        assert_eq!(entry.modified_ns, timestamp, "{boundary}");
        assert_eq!(entry.accessed_ns, timestamp, "{boundary}");
        assert_eq!(entry.attributes, attrs, "{boundary}");
        assert_eq!(
            reopened.stat_id(other).unwrap().modified_ns == timestamp,
            boundary == "merged"
        );
        let mut actual = vec![0; original.len() + 1];
        assert_eq!(
            reopened.read_at(file, 0, &mut actual).unwrap(),
            original.len()
        );
        assert_eq!(&actual[..original.len()], original);
        assert!(!cleanup_marker(&db, file), "{boundary}");
        assert!(!staged(), "{boundary}");
    }
}

#[test]
fn write_through_namespace_changes_with_pending_size_cleanup() {
    for operation in ["delete", "rename", "replace"] {
        let fx = Fixture::new(RaidMode::Raid0, 1);
        let pool = wt_pool(&fx, None);
        let source = pool.create_file("source", 0).unwrap().id;
        let victim = pool.create_file("victim", 0).unwrap().id;
        let source_bytes = vec![0x31; CLUSTER_SIZE];
        let victim_bytes = vec![0x68; CLUSTER_SIZE];
        pool.write_at(source, 0, &source_bytes).unwrap();
        pool.write_at(victim, 0, &victim_bytes).unwrap();
        let timestamp = 1_612_325_100_000_000_000;
        let marked = if operation == "rename" {
            source
        } else {
            victim
        };
        pool.set_file_times_and_attrs(marked, None, None, Some(timestamp), None)
            .unwrap();
        let db = rusqlite::Connection::open(fx.meta.join(META_DB_FILE)).unwrap();
        assert!(cleanup_marker(&db, marked), "{operation}");
        let surviving_path = match operation {
            "delete" => {
                pool.delete_path("victim").unwrap();
                "source"
            }
            "rename" => {
                pool.rename("source", "renamed", false).unwrap();
                "renamed"
            }
            "replace" => {
                pool.rename("source", "victim", true).unwrap();
                "victim"
            }
            _ => unreachable!(),
        };
        drop(pool);

        let reopened = wt_pool(&fx, None);
        let entry = reopened.stat_path(surviving_path).unwrap();
        assert_eq!(entry.id, source);
        assert_eq!(entry.size, source_bytes.len() as u64);
        let mut actual = vec![0; source_bytes.len()];
        assert_eq!(
            reopened.read_at(source, 0, &mut actual).unwrap(),
            actual.len()
        );
        assert_eq!(actual, source_bytes);
        if operation == "rename" {
            assert_eq!(entry.modified_ns, timestamp);
            assert_eq!(
                reopened.read_at(victim, 0, &mut actual).unwrap(),
                actual.len()
            );
            assert_eq!(actual, victim_bytes);
        } else {
            assert!(matches!(
                reopened.stat_id(victim),
                Err(usbpool_core::PoolError::NotFound)
            ));
        }
        let absent = if operation == "delete" {
            "victim"
        } else {
            "source"
        };
        assert!(matches!(
            reopened.stat_path(absent),
            Err(usbpool_core::PoolError::NotFound)
        ));
        assert!(!cleanup_marker(&db, marked));
    }
}
