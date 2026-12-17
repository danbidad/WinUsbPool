mod format_v5_support;

use std::thread;
use std::time::{Duration, Instant};

use format_v5_support::{bytes, options, Fixture};
use usbpool_core::{CacheMode, CompressionCodec, FileTier, PoolEngine};

#[test]
fn preallocated_sequential_writes_stay_cold_until_random_overwrites() {
    let fixture = Fixture::with_stripe(
        2,
        CacheMode::WriteBack,
        CompressionCodec::None,
        false,
        65_536,
    );
    let mut opts = options(&fixture.meta);
    opts.destage_grace_ms = Some(3_600_000);
    let pool = PoolEngine::open_with_options(&fixture.roots, opts).unwrap();
    let file = pool.create_file("copy.bin", 0).unwrap();
    let chunk = bytes(11, 65_536);
    pool.set_file_size(file.id, 8 * chunk.len() as u64).unwrap();
    for i in 0..8 {
        pool.write_at(file.id, i * chunk.len() as u64, &chunk)
            .unwrap();
        assert_eq!(pool.stat_id(file.id).unwrap().tier, FileTier::Normal);
    }
    for _ in 0..3 {
        pool.write_at(file.id, 0, &chunk).unwrap();
    }
    assert_eq!(pool.stat_id(file.id).unwrap().tier, FileTier::HotAuto);
    pool.shutdown().unwrap();
}

#[test]
fn idle_members_start_writing_while_small_file_copy_is_still_in_progress() {
    let fixture = Fixture::with_stripe(
        2,
        CacheMode::WriteBack,
        CompressionCodec::None,
        false,
        65_536,
    );
    let mut opts = options(&fixture.meta);
    opts.destage_grace_ms = Some(15_000);
    opts.ram_cache_bytes_override = Some(128 << 20);
    opts.max_cache_bytes_override = Some(0);
    let pool = PoolEngine::open_with_options(&fixture.roots, opts).unwrap();
    let before = pool.v5_publication_metrics().unwrap().data_syncs;
    let chunk = bytes(29, 65_536);
    for i in 0..64 {
        let file = pool.create_file(&format!("copy-{i}.bin"), 0).unwrap();
        pool.set_file_size(file.id, chunk.len() as u64).unwrap();
        pool.write_at(file.id, 0, &chunk).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while pool.v5_publication_metrics().unwrap().data_syncs == before {
        assert!(
            Instant::now() < deadline,
            "no member data sync after 4 MiB of writes"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let next = pool.create_file("copy-64.bin", 0).unwrap();
    pool.write_at(next.id, 0, &chunk).unwrap();
    pool.shutdown().unwrap();
}
