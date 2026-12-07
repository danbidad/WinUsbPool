use usbpool_core::{PoolEngine, PoolInitOptions, PoolOpenOptions};

#[test]
fn a_partial_ssd_tail_read_caches_the_entire_tail_as_clean() {
    // A cold read should make other byte ranges in the same SSD tail available in RAM.
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("member")];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.path().join("ssd")),
            ..Default::default()
        },
    )
    .unwrap();
    let open = || {
        PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let data = b"0123456789abcdef";
    let pool = open();
    let id = pool.create_file("tail.bin", 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    pool.flush_file(id).unwrap();
    pool.shutdown_with_mode(false).unwrap();

    let pool = open();
    let before = pool.stats();
    assert_eq!(before.ram_clean_bytes, 0);

    let mut buf = [0; 4];
    assert_eq!(pool.read_at(id, 2, &mut buf).unwrap(), buf.len());
    assert_eq!(&buf, b"2345");
    let cached = pool.stats();
    assert_eq!(cached.ram_clean_bytes, data.len() as u64);
    assert_eq!(cached.ram_clean_hits, before.ram_clean_hits);

    assert_eq!(pool.read_at(id, 12, &mut buf).unwrap(), buf.len());
    assert_eq!(&buf, b"cdef");
    assert_eq!(pool.stats().ram_clean_hits, cached.ram_clean_hits + 1);
    pool.shutdown_with_mode(false).unwrap();
}
