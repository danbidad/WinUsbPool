#[allow(dead_code)]
#[path = "v6/support.rs"]
mod support;

use support::{read, Fixture, ROW};
use usbpool_core::{CacheMode, PoolEngine, PoolOpenOptions, CLUSTER_SIZE};

const RAM: u64 = 64 * 1024 * 1024;

#[test]
fn rewritten_file_keeps_resized_data_and_explicit_times_across_reopen() {
    use rusqlite::Connection;
    use usbpool_core::v6::meta_db::META_DB_FILE;

    let fx = Fixture::new(3, RAM);
    let pool = open_with_cache(&fx, CacheMode::WriteThrough);
    let file = pool.create_file("rewrite", 0).unwrap().id;
    let db = Connection::open(fx.meta.join(META_DB_FILE)).unwrap();
    let marked = || {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM v6_stage_size_cleanup WHERE file_id=?1)",
            [file],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    let created = 1_612_325_100_000_000_000;
    let modified = created + 1_000_000_000;
    let accessed = modified + 1_000_000_000;
    let attrs = 0x01 | 0x20;

    assert_eq!(pool.write_at(file, 0, &[0x37; 4096]).unwrap(), 4096);
    pool.set_file_times_and_attrs(file, None, Some(created), Some(created), None)
        .unwrap();
    assert!(marked());

    let bytes = vec![0x65; CLUSTER_SIZE + 11];
    let (len, rewritten) = pool.write_at_info(file, 0, &bytes, false, false).unwrap();
    assert_eq!(len, bytes.len());
    assert!(
        !marked(),
        "a prior marker could discard the new staged size"
    );
    assert_eq!(pool.stat_id(file).unwrap().size, bytes.len() as u64);
    drop(pool);

    let pool = fx.open();
    assert_eq!(read(&pool, file), bytes);
    assert_eq!(
        pool.stat_id(file).unwrap().modified_ns,
        rewritten.modified_ns
    );
    let expanded = CLUSTER_SIZE * 3;
    let shrunk = CLUSTER_SIZE + 43;
    assert_eq!(
        pool.set_file_size(file, expanded as u64).unwrap().size,
        expanded as u64
    );
    assert_eq!(
        pool.set_file_size(file, shrunk as u64).unwrap().size,
        shrunk as u64
    );
    let expected = pool
        .set_file_times_and_attrs(file, Some(attrs), None, Some(modified), Some(accessed))
        .unwrap();
    drop(pool);

    let reopened = fx.open();
    let entry = reopened.stat_id(file).unwrap();
    assert_eq!(entry, expected);
    assert_eq!(entry.created_ns, created);
    assert_eq!(entry.modified_ns, modified);
    assert_eq!(entry.accessed_ns, accessed);
    assert_eq!(entry.attributes, attrs);
    let mut expected_bytes = bytes;
    expected_bytes.resize(shrunk, 0);
    assert_eq!(read(&reopened, file), expected_bytes);
}

#[test]
fn shutdown_modes_preserve_explicit_metadata_and_sequential_tail() {
    let created = 1_612_325_100_000_000_000;
    let modified = created + 1_000_000_000;
    let attrs = 0x01 | 0x20;

    for drain in [false, true] {
        let fx = Fixture::new(3, RAM);
        let pool = fx.open();
        let file = pool.create_file("shutdown-tail", 0).unwrap().id;
        let mut expected = vec![0x41; ROW];
        expected.extend_from_slice(&[0x72; CLUSTER_SIZE + 17]);
        assert_eq!(pool.write_at(file, 0, &expected).unwrap(), expected.len());
        pool.set_file_times_and_attrs(file, Some(attrs), Some(created), Some(modified), None)
            .unwrap();
        pool.shutdown_with_mode(drain).unwrap();
        drop(pool);

        let reopened = fx.open();
        let entry = reopened.stat_path("shutdown-tail").unwrap();
        assert_eq!(entry.id, file, "drain={drain}");
        assert_eq!(entry.size, expected.len() as u64, "drain={drain}");
        assert_eq!(entry.created_ns, created, "drain={drain}");
        assert_eq!(entry.modified_ns, modified, "drain={drain}");
        assert_eq!(entry.attributes, attrs, "drain={drain}");
        assert_eq!(read(&reopened, file), expected, "drain={drain}");
    }
}

fn open_with_cache(fx: &Fixture, mode: CacheMode) -> PoolEngine {
    PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            cache_mode_override: Some(mode),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn explicit_mtime_survives_stream_promotion_full_row_and_tail_drain() {
    for mode in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        let fx = Fixture::new(3, RAM);
        let pool = open_with_cache(&fx, mode);
        let file = pool.create_file("stream-mtime", 0).unwrap().id;
        let prefix = 4 * CLUSTER_SIZE;
        let tail = 4 * CLUSTER_SIZE;
        let expected = vec![0x6d; ROW + tail];
        let explicit_ns = 1_612_325_106_000_000_000;

        assert_eq!(pool.write_at(file, 0, &expected[..prefix]).unwrap(), prefix);
        let stage = rusqlite::Connection::open(fx.meta.join("stage_v6.db")).unwrap();
        let staged: usize = stage
            .query_row(
                "SELECT count(*) FROM staged_clusters WHERE file_id=?1",
                [file],
                |row| row.get(0),
            )
            .unwrap();
        match mode {
            CacheMode::WriteThrough => assert_eq!(staged, prefix / CLUSTER_SIZE),
            CacheMode::WriteBack => assert_eq!(staged, 0),
        }
        pool.set_file_times_and_attrs(file, None, None, Some(explicit_ns), None)
            .unwrap();

        assert_eq!(
            pool.write_at(file, prefix as u64, &expected[prefix..])
                .unwrap(),
            expected.len() - prefix
        );
        assert_eq!(pool.stat_id(file).unwrap().modified_ns, explicit_ns);
        pool.flush_file(file).unwrap();
        assert_eq!(pool.stat_id(file).unwrap().modified_ns, explicit_ns);
        assert_eq!(read(&pool, file), expected);
        drop(stage);
        drop(pool);

        let reopened = fx.open();
        assert_eq!(reopened.stat_id(file).unwrap().modified_ns, explicit_ns);
        assert_eq!(read(&reopened, file), expected);
    }
}
