#[allow(dead_code)]
#[path = "../v6/support.rs"]
mod support;

use std::time::Instant;
use usbpool_core::{CacheMode, FsBackend, IoTracePhase, PoolEngine, PoolOpenOptions};

#[test]
#[ignore = "manual small-file benchmark"]
fn wb_vs_wt_2000_small_files() {
    const FILES: usize = 2000;
    for len in [4096, 32768] {
        let data = vec![0x5e; len];
        for mode in [CacheMode::WriteBack, CacheMode::WriteThrough] {
            let fixture = support::Fixture::new(3, 64 * 1024 * 1024);
            let pool = PoolEngine::open_with_options(
                &fixture.roots,
                PoolOpenOptions {
                    device_identity_overrides: fixture.identities.clone(),
                    cache_mode_override: Some(mode),
                    ..Default::default()
                },
            )
            .unwrap();
            let mut writes = Vec::with_capacity(FILES);
            let start = Instant::now();
            for index in 0..FILES {
                let file = FsBackend::create_file_opened(&pool, &format!("file-{index}"), 0)
                    .unwrap()
                    .id;
                let callback = Instant::now();
                assert_eq!(pool.write_at(file, 0, &data).unwrap(), len);
                writes.push(callback.elapsed().as_micros());
                pool.note_file_closed(file);
            }
            let foreground = start.elapsed();
            pool.drain_all().unwrap();
            let drained = start.elapsed();
            let syncs: usize = pool
                .io_flight_snapshot()
                .events
                .iter()
                .filter(|event| event.phase == IoTracePhase::Done && event.sync)
                .map(|event| event.op_count)
                .sum();
            let stats = pool.stats();
            assert_eq!(
                stats.logical_usb_bytes,
                (FILES * len.div_ceil(16_384) * 16_384) as u64
            );
            writes.sort_unstable();
            println!("{mode:?} size={len} files={FILES} copy_files_s={:.1} drained_files_s={:.1} write_p95_us={} member_sync_ops={syncs}",
                FILES as f64 / foreground.as_secs_f64(), FILES as f64 / drained.as_secs_f64(),
                writes[FILES * 95 / 100]);
        }
    }
}
