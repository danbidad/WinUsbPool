use tempfile::tempdir;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;

#[test]
fn setting_the_current_file_size_leaves_dirty_writeback_data_unflushed() {
    // F-06 contract: setting EOF to its existing logical size returns without
    // flushing dirty data; callers that need persistence use flush_file explicitly.
    let dir = tempdir().unwrap();
    let roots = [dir.path().join("member")];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            stripe_size: STRIPE,
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteBack,
            ram_cache_bytes: (STRIPE * 4) as u64,
            max_cache_bytes: 0,
            compression: CompressionCodec::None,
            reserve_percent: 0,
            meta_dir: Some(dir.path().join("ssd")),
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            destage_grace_ms: Some(60_000),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();

    let id = pool.create_file("same-size.bin", 0).unwrap().id;
    let expected = (0..STRIPE).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    assert_eq!(pool.write_at(id, 0, &expected).unwrap(), STRIPE);
    let dirty = pool.stats();
    assert_eq!(dirty.ram_dirty_bytes, STRIPE as u64);
    assert_eq!(dirty.pending_dirty_stripes, 1);

    let entry = pool.set_file_size(id, STRIPE as u64).unwrap();
    assert_eq!(entry.size, STRIPE as u64);

    let still_dirty = pool.stats();
    assert_eq!(still_dirty.ram_dirty_bytes, dirty.ram_dirty_bytes);
    assert_eq!(still_dirty.pending_dirty_stripes, dirty.pending_dirty_stripes);
    let mut actual = vec![0; STRIPE];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), STRIPE);
    assert_eq!(actual, expected);

    pool.flush_file(id).unwrap();
    let flushed = pool.stats();
    assert_eq!(flushed.ram_dirty_bytes, 0);
    // S1-5 migration: after flush_file the stripe leaves RAM (ram_dirty_bytes
    // drops to 0) but remains a pending USB publication until destage runs
    // (pending_dirty_stripes stays 1), matching the v5 WriteBack pipeline.
    assert_eq!(flushed.pending_dirty_stripes, 1);
    pool.shutdown().unwrap();
}
