// Contract: WriteThrough Zstd shrink/reopen migrated from tests/write_through_regressions.rs.
use std::fs;

use tempfile::tempdir;
use usbpool_core::{CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, RaidMode};

const STRIPE: usize = 4096;

#[test]
fn write_through_zstd_compresses_repetitive_shards_and_reopens() {
    // WriteThrough must still compress eligible full stripes before writing
    // them to USB. Repetitive payload should occupy substantially less physical
    // shard space than its logical size, and the durable representation must
    // reopen as the original bytes. This guards the configured compression
    // contract independently of write-back cache behavior.
    let temp = tempdir().unwrap();
    let roots: Vec<_> = (0..2)
        .map(|index| temp.path().join(format!("usb{index}")))
        .collect();
    let meta = temp.path().join("ssd");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            stripe_size: STRIPE,
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::Zstd,
            reserve_percent: 0,
            meta_dir: Some(meta),
            ..PoolInitOptions::default()
        },
    )
    .unwrap();

    let pool = PoolEngine::open(&roots).unwrap();
    let file = pool.create_file("repetitive.bin", 0).unwrap();
    let expected = vec![0x5a; 4 * STRIPE];
    assert_eq!(
        pool.write_at(file.id, 0, &expected).unwrap(),
        expected.len()
    );
    pool.shutdown().unwrap();

    // S1-5 migration: v4 shard files are gone; measure the v5 pack/parity
    // files the write actually produced on the members instead.
    fn v5_physical_bytes(roots: &[std::path::PathBuf]) -> u64 {
        fn descend(dir: &std::path::Path) -> u64 {
            let mut total = 0u64;
            for entry in fs::read_dir(dir).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    total += descend(&path);
                } else if path.extension().is_some_and(|ext| ext == "bin") {
                    total += entry.metadata().unwrap().len();
                }
            }
            total
        }
        roots.iter().map(|root| descend(&root.join("data"))).sum()
    }
    let physical_bytes = v5_physical_bytes(&roots);
    assert!(physical_bytes > 0);
    assert!(
        physical_bytes * 8 < expected.len() as u64,
        "expected substantial Zstd shrink: {physical_bytes} physical bytes for {} logical bytes",
        expected.len()
    );

    let reopened = PoolEngine::open(&roots).unwrap();
    let mut actual = vec![0; expected.len()];
    assert_eq!(
        reopened.read_at(file.id, 0, &mut actual).unwrap(),
        expected.len()
    );
    assert_eq!(actual, expected);
    reopened.shutdown().unwrap();
}
