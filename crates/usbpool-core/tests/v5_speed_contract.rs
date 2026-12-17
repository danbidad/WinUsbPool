mod format_v5_support;

use format_v5_support::{bytes, open, options, read, Fixture, S};
use usbpool_core::commit_v5::RecoveryStatus;
use usbpool_core::{rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolError};

#[test]
fn v5_ram_only_writeback_creates_and_writes_hundreds_of_files_under_pressure() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false);
    let mut opts = options(&fixture.meta);
    let ram_limit = (12 * S) as u64;
    opts.ram_cache_bytes_override = Some(ram_limit);
    opts.max_cache_bytes_override = Some(0);
    opts.destage_grace_ms = Some(3_600_000);
    let pool = PoolEngine::open_with_options(&fixture.roots, opts.clone()).unwrap();
    assert_eq!(pool.stats().stage_cache_cap_bytes, 0);

    pool.create_dir("payload", 0).unwrap();
    let mut expected = Vec::new();
    for i in 0..256 {
        let path = format!("payload/file-{i:03}.bin");
        let node = pool.create_file(&path, 0).unwrap();
        let data = bytes(i + 1, S / 2 + i as usize);
        pool.set_file_size(node.id, data.len() as u64).unwrap();
        pool.write_at(node.id, 0, &data)
            .unwrap_or_else(|error| panic!("immediate write to {path}: {error}"));
        pool.set_file_times_and_attrs(node.id, Some(0x21), None, Some(100), None)
            .unwrap();
        let stats = pool.stats();
        assert!(stats.ram_dirty_bytes <= ram_limit);
        assert_eq!(stats.pending_stage_bytes, 0);
        expected.push((path, node.id, data));
    }

    // One write spans more stripes than the whole RAM cache can hold.
    let temp_path = "payload/temp.bin";
    let temp = pool.create_file(temp_path, 0).unwrap();
    let data = bytes(999, ram_limit as usize * 2 + 1);
    pool.write_at(temp.id, 0, &data).unwrap();
    assert!(pool.stats().ram_dirty_bytes <= ram_limit);
    assert_eq!(pool.stats().pending_stage_bytes, 0);
    read(&pool, temp.id, &data);
    pool.set_file_size(temp.id, 0).unwrap();
    pool.delete_path(temp_path).unwrap();
    assert!(matches!(pool.stat_path(temp_path), Err(PoolError::NotFound)));
    pool.shutdown().unwrap();
    drop(pool);

    let reopened = PoolEngine::open_with_options(&fixture.roots, opts).unwrap();
    assert_eq!(reopened.list_dir("payload").unwrap().len(), expected.len());
    for (path, id, data) in expected {
        let entry = reopened.stat_path(&path).unwrap();
        assert_eq!(entry.id, id);
        assert_eq!(entry.attributes, 0x21);
        read(&reopened, id, &data);
    }
    reopened.shutdown().unwrap();
}

#[test]
fn v5_writeback_with_both_caches_disabled_publishes_mutations_immediately() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false);
    let cached = fixture.open();
    let recovered = cached.create_file("previous.bin", 0).unwrap();
    cached.write_at(recovered.id, 0, b"staged").unwrap();
    cached.shutdown_with_mode(false).unwrap();
    drop(cached);

    let mut opts = options(&fixture.meta);
    opts.ram_cache_bytes_override = Some(0);
    opts.max_cache_bytes_override = Some(0);
    let pool = PoolEngine::open_with_options(&fixture.roots, opts.clone()).unwrap();
    read(&pool, recovered.id, b"staged");

    pool.create_dir("payload", 0).unwrap();
    let node = pool.create_file("payload/file.bin", 0).unwrap();
    pool.set_file_size(node.id, 4).unwrap();
    pool.write_at(node.id, 1, b"ab").unwrap();
    pool.set_file_times_and_attrs(node.id, Some(0x21), None, Some(100), None)
        .unwrap();
    let removed = pool.create_file("payload/removed.bin", 0).unwrap();
    pool.write_at(removed.id, 0, b"gone").unwrap();
    pool.delete_path("payload/removed.bin").unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 0);
    pool.shutdown_with_mode(false).unwrap();
    drop(pool);

    // A separate local directory ensures the writes are present on the members.
    opts.meta_dir_override = Some(fixture.temp.path().join("without-stage"));
    let reopened = PoolEngine::open_with_options(&fixture.roots, opts).unwrap();
    read(&reopened, recovered.id, b"staged");
    let entry = reopened.stat_path("payload/file.bin").unwrap();
    assert_eq!(entry.size, 4);
    assert_eq!(entry.attributes, 0x21);
    assert_eq!(entry.modified_ns, 100);
    read(&reopened, entry.id, b"\0ab\0");
    assert!(matches!(reopened.stat_path("payload/removed.bin"), Err(PoolError::NotFound)));
    reopened.shutdown().unwrap();
}

// Contract: In v5 WriteBack mode, creating, writing, setting timestamps/attrs,
// and renaming hundreds of small files must be grouped into a tiny number of
// USB commits instead of committing once per operation, while remaining 100%
// recoverable from USB alone after shutdown.
#[test]
fn v5_writeback_groups_multi_file_creates_writes_attrs_and_renames() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::Zstd, true);
    let pool = fixture.open();

    let count = 64usize;
    let mut expected = Vec::with_capacity(count);
    for i in 0..count {
        let tmp_name = format!("dl-{i:03}.tmp");
        let final_name = format!("file-{i:03}.bin");
        let node = pool.create_file(&tmp_name, 0x20).unwrap();
        let data = bytes(1000 + i as u64, S / 2 + i * 13);
        pool.write_at(node.id, 0, &data).unwrap();
        pool.set_file_times_and_attrs(node.id, Some(0x21), Some(100), Some(200 + i as i64), Some(300))
            .unwrap();
        pool.rename(&tmp_name, &final_name, false).unwrap();
        expected.push((final_name, node.id, data));
    }

    // Drain everything to USB and inspect commit count.
    pool.drain_all().unwrap();
    let metrics = pool.v5_publication_metrics().unwrap();
    // Without group commit, 64 files * (create + write + attrs + rename) = 256+ USB commits.
    // With multi-file group commit, this must take only a tiny handful of commits.
    assert!(
        metrics.commits <= 8,
        "expected <= 8 grouped USB commits for {count} small files, got {}",
        metrics.commits
    );

    for (name, id, data) in &expected {
        let entry = pool.stat_path(name).unwrap();
        assert_eq!(entry.id, *id);
        assert_eq!(entry.attributes, 0x21);
        read(&pool, *id, data);
    }

    pool.shutdown().unwrap();
    drop(pool);

    // Full USB-only rebuild must recover every file identically.
    let rebuilt_dir = fixture.temp.path().join("usb-only-group");
    let rebuilt = rebuild_meta_from_members(&fixture.roots, &rebuilt_dir, false).unwrap();
    assert_eq!(rebuilt.v5.as_ref().unwrap().status, RecoveryStatus::Complete);
    assert_eq!(rebuilt.v5.as_ref().unwrap().lost_bytes, 0);

    let usb = open(&fixture.roots, &rebuilt_dir, true);
    for (name, id, data) in &expected {
        let entry = usb.stat_path(name).unwrap();
        assert_eq!(entry.id, *id);
        assert_eq!(entry.attributes, 0x21);
        read(&usb, *id, data);
    }
}

// Contract: Creating, writing, and deleting temporary files before they ever
// reach USB cancels cleanly in RAM with zero USB commits.
#[test]
fn v5_writeback_cancels_uncommitted_temp_files_with_zero_usb_commits() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false);
    let pool = fixture.open();

    let before = pool.v5_publication_metrics().unwrap();
    for i in 0..32 {
        let name = format!("ephemeral-{i}.tmp");
        let node = pool.create_file(&name, 0).unwrap();
        pool.write_at(node.id, 0, &bytes(i as u64 + 1, S * 2)).unwrap();
        pool.delete_path(&name).unwrap();
        assert!(matches!(pool.stat_path(&name), Err(PoolError::NotFound)));
    }
    pool.drain_all().unwrap();
    let after = pool.v5_publication_metrics().unwrap();
    assert_eq!(
        after.commits, before.commits,
        "ephemeral files created and deleted in RAM should produce 0 USB commits"
    );
    assert!(pool.list_dir("").unwrap().is_empty());
    pool.shutdown().unwrap();
}

// Contract: Shrinking and re-extending a committed file in WriteBack must zero
// the previously truncated range both in live reads and after USB rebuild.
#[test]
fn v5_writeback_shrink_and_reextend_zeroes_truncated_range() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, false);
    let pool = fixture.open();

    let node = pool.create_file("resize.bin", 0).unwrap();
    let initial = bytes(77, S * 4);
    pool.write_at(node.id, 0, &initial).unwrap();
    pool.sync_usb(node.id).unwrap();

    // Shrink into the middle of stripe 1, then re-extend back to 4 stripes without flushing in between.
    pool.set_file_size(node.id, (S + 19) as u64).unwrap();
    pool.set_file_size(node.id, (S * 4) as u64).unwrap();

    let mut expected = initial[..S + 19].to_vec();
    expected.resize(S * 4, 0);
    read(&pool, node.id, &expected);

    pool.shutdown().unwrap();
    drop(pool);

    let rebuilt_dir = fixture.temp.path().join("usb-only-resize");
    let rebuilt = rebuild_meta_from_members(&fixture.roots, &rebuilt_dir, false).unwrap();
    assert_eq!(rebuilt.v5.as_ref().unwrap().lost_bytes, 0);
    let usb = open(&fixture.roots, &rebuilt_dir, true);
    read(&usb, node.id, &expected);
}

#[test]
#[ignore]
fn bench_v5_writeback_speed_8members() {
    use std::time::Instant;
    use usbpool_core::{PoolEngine, PoolFormat, PoolInitOptions, PoolOpenOptions, RaidMode};

    let temp = tempfile::tempdir().unwrap();
    let roots: Vec<_> = (0..8)
        .map(|i| temp.path().join(format!("m{i}")))
        .collect();
    let meta = temp.path().join("meta");
    let stripe = 256 * 1024;
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            format: PoolFormat::V5,
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteBack,
            stripe_size: stripe,
            compression: CompressionCodec::Zstd,
            payload_mask: true,
            reserve_percent: 0,
            meta_dir: Some(meta.clone()),
            ram_cache_bytes: 512 * 1024 * 1024,
            max_cache_bytes: 1024 * 1024 * 1024,
            destage_grace_secs: 15,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            meta_dir_override: Some(meta),
            ..Default::default()
        },
    )
    .unwrap();

    // 1. 128 MiB sequential write (incompressible pseudorandom payload)
    let seq_size = 128 * 1024 * 1024usize;
    let chunk = bytes(0xdead_beef, 1024 * 1024);
    let t0 = Instant::now();
    let seq = pool.create_file("seq.bin", 0).unwrap();
    let mut off = 0u64;
    while (off as usize) < seq_size {
        pool.write_at(seq.id, off, &chunk).unwrap();
        off += chunk.len() as u64;
    }
    let client_seq_ms = t0.elapsed().as_secs_f64() * 1000.0;
    pool.drain_all().unwrap();
    let total_seq_s = t0.elapsed().as_secs_f64();
    let m_after_seq = pool.v5_publication_metrics().unwrap();

    // 2. 128 MiB sequential read
    let t_read = Instant::now();
    let mut rbuf = vec![0u8; 1024 * 1024];
    let mut roff = 0u64;
    while (roff as usize) < seq_size {
        let n = pool.read_at(seq.id, roff, &mut rbuf).unwrap();
        assert_eq!(n, rbuf.len());
        roff += n as u64;
    }
    let read_s = t_read.elapsed().as_secs_f64();

    // 3. 500 small 4 KiB files (create + write + set_times + rename)
    let small_count = 500usize;
    let small_data = bytes(0x1234, 4096);
    let t_small = Instant::now();
    for i in 0..small_count {
        let tmp = format!("s-{i:04}.tmp");
        let dst = format!("s-{i:04}.dat");
        let node = pool.create_file(&tmp, 0x20).unwrap();
        pool.write_at(node.id, 0, &small_data).unwrap();
        pool.set_file_times_and_attrs(node.id, Some(0x21), None, Some(1000 + i as i64), None)
            .unwrap();
        pool.rename(&tmp, &dst, false).unwrap();
    }
    let small_client_ms = t_small.elapsed().as_secs_f64() * 1000.0;
    pool.drain_all().unwrap();
    let small_total_s = t_small.elapsed().as_secs_f64();
    let m_after_small = pool.v5_publication_metrics().unwrap();

    // 4. Delete all 500 small files + full flush/reclaim
    let t_del = Instant::now();
    for i in 0..small_count {
        pool.delete_path(&format!("s-{i:04}.dat")).unwrap();
    }
    let del_client_ms = t_del.elapsed().as_secs_f64() * 1000.0;
    pool.drain_all().unwrap();
    let del_total_s = t_del.elapsed().as_secs_f64();
    let m_after_del = pool.v5_publication_metrics().unwrap();

    // 5. 1,000 stats() calls
    let t_stats = Instant::now();
    for _ in 0..1000 {
        let _ = pool.stats();
    }
    let stats_us = t_stats.elapsed().as_micros() as f64 / 1000.0;

    println!(
        "BENCH_V5_8M seq_128MiB: client={:.1}ms ({:.1} MiB/s) drain_total={:.2}s ({:.1} MiB/s) commits={}",
        client_seq_ms,
        128.0 / (client_seq_ms / 1000.0),
        total_seq_s,
        128.0 / total_seq_s,
        m_after_seq.commits,
    );
    println!(
        "BENCH_V5_8M read_128MiB: {:.2}s ({:.1} MiB/s)",
        read_s,
        128.0 / read_s,
    );
    println!(
        "BENCH_V5_8M small_500x4KiB: client={:.1}ms ({:.0} files/s) drain_total={:.3}s ({:.0} files/s) commits={}",
        small_client_ms,
        small_count as f64 / (small_client_ms / 1000.0),
        small_total_s,
        small_count as f64 / small_total_s,
        m_after_small.commits - m_after_seq.commits,
    );
    println!(
        "BENCH_V5_8M delete_500: client={:.1}ms ({:.0} files/s) drain+reclaim={:.3}s ({:.0} files/s) after_client={:.1}ms commits={}",
        del_client_ms,
        small_count as f64 / (del_client_ms / 1000.0),
        del_total_s,
        small_count as f64 / del_total_s,
        del_total_s * 1000.0 - del_client_ms,
        m_after_del.commits - m_after_small.commits,
    );
    println!("BENCH_V5_8M stats_avg: {:.2} us/call", stats_us);

    pool.shutdown().unwrap();
}

