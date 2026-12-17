mod format_v5_support;

use format_v5_support::{bytes, open, read, Fixture, S};
use usbpool_core::commit_v5::{RecoveryStatus, VerificationState};
use usbpool_core::{rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolError};

#[test]
fn v5_counts_client_io_separately_from_usb_publication() {
    for cache in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        let fixture = Fixture::new(3, cache, CompressionCodec::None, false);
        let pool = fixture.open();
        let id = pool.create_file("telemetry", 0).unwrap().id;
        let usb_bytes = |stats: &usbpool_core::PoolStatsSnapshot| {
            stats.disks.iter().map(|disk| disk.bytes_written).sum::<u64>()
        };
        let before = pool.stats();

        let data = bytes(17, S);
        assert_eq!(pool.write_at(id, 0, &data).unwrap(), S);
        let (written, _) = pool.write_at_info(id, S as u64 - 2, b"four", false, true).unwrap();
        assert_eq!(written, 2);
        let mut tail = [0; 4];
        assert_eq!(pool.read_at(id, S as u64 - 2, &mut tail).unwrap(), 2);
        assert_eq!(pool.read_at(id, S as u64, &mut tail).unwrap(), 0);
        assert!(pool.read_at(u64::MAX, 0, &mut tail).is_err());
        let after_client = pool.stats();
        assert_eq!(after_client.client_bytes_written, (S + 2) as u64);
        assert_eq!(after_client.client_bytes_read, 2);
        if cache == CacheMode::WriteBack {
            assert_eq!(usb_bytes(&after_client), usb_bytes(&before));
        }

        pool.sync_usb(id).unwrap();
        let published = pool.stats();
        assert!(usb_bytes(&published) > usb_bytes(&before));
        assert_eq!(published.client_bytes_written, after_client.client_bytes_written);
        assert_eq!(published.client_bytes_read, after_client.client_bytes_read);
    }
}

#[test]
fn sparse_truncate_rename_replace_and_usb_rebuild() {
    for cache in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        let fixture = Fixture::new(3, cache, CompressionCodec::Lz4, true);
        let pool = fixture.open();
        assert_eq!(
            pool.v5_report(false).unwrap().verification_state,
            VerificationState::Unverified
        );
        let dir = pool.create_dir("dir", 0).unwrap();
        pool.create_dir("dir/empty", 0).unwrap();
        for len in [0, S - 1, S, S + 1] {
            let path = format!("dir/{len}");
            let node = pool.create_file(&path, 0x20).unwrap();
            let data = bytes(42, len);
            pool.write_at(node.id, 0, &data).unwrap();
            pool.sync_usb(node.id).unwrap();
            read(&pool, node.id, &data);
        }
        let file = pool.create_file("/dir/data", 0x20).unwrap();
        let data = bytes(12, 2 * S + 1);
        pool.write_at(file.id, 0, &data).unwrap();
        pool.set_file_size(file.id, S as u64 + 7).unwrap();
        pool.set_file_size(file.id, (S * 4) as u64).unwrap();
        pool.write_at(file.id, (S * 3 + 1) as u64, b"hello")
            .unwrap();
        pool.zero_range(file.id, (S - 2) as u64, (S + 2) as u64)
            .unwrap();
        let mut expected = data[..S + 7].to_vec();
        expected.resize(S * 4, 0);
        expected[S - 2..S + 2].fill(0);
        expected[S * 3 + 1..S * 3 + 6].copy_from_slice(b"hello");
        let victim = pool.create_file("dir/victim", 0).unwrap();
        pool.rename("/dir/data", "dir/victim", true).unwrap();
        assert!(matches!(pool.stat_id(victim.id), Err(PoolError::NotFound)));
        let entry = pool
            .set_file_times_and_attrs(file.id, Some(0x21), Some(-42), Some(43), Some(44))
            .unwrap();
        pool.rename("dir", "moved", false).unwrap();
        assert_eq!(pool.stat_path("MOVED").unwrap().id, dir.id);
        assert!(matches!(
            pool.rename("moved", "moved/empty/cycle", false),
            Err(PoolError::InvalidCommit(_))
        ));
        let recycled = pool.create_file("moved/data", 0).unwrap();
        assert!(recycled.id > victim.id);
        pool.delete_path("moved/data").unwrap();
        assert!(pool.create_file("moved/data", 0).unwrap().id > recycled.id);
        read(&pool, file.id, &expected);
        // Drain WriteBack buffered metadata/data before comparing pre-shutdown USB report with post-shutdown rebuild.
        pool.drain_all().unwrap();
        let prior = pool.v5_report(true).unwrap();
        assert_eq!(prior.status, RecoveryStatus::Complete);
        pool.shutdown().unwrap();
        drop(pool);
        let lost_db = fixture.temp.path().join("rebuilt");
        let rebuilt = rebuild_meta_from_members(&fixture.roots, &lost_db, false).unwrap();
        assert_eq!(rebuilt.v5.as_ref().unwrap(), &prior);
        let pool = open(&fixture.roots, &lost_db, true);
        assert_eq!(pool.stat_path("moved/victim").unwrap(), entry);
        assert!(pool.list_dir("moved/empty").unwrap().is_empty());
        read(&pool, file.id, &expected);
    }
}

#[test]
fn huge_zero_extent_uses_a_single_log_record() {
    let fixture = Fixture::new(2, CacheMode::WriteThrough, CompressionCodec::None, false);
    let pool = fixture.open();
    let id = pool.create_file("sparse", 0).unwrap().id;
    pool.set_file_size(id, i64::MAX as u64).unwrap();
    let mut tail = [0xff; 17];
    assert_eq!(
        pool.read_at(id, i64::MAX as u64 - 13, &mut tail).unwrap(),
        13
    );
    assert_eq!(&tail[..13], &[0; 13]);
    assert!(pool.stats().physical_usb_bytes < 2048);
}

#[test]
fn writeback_local_visibility_survives_fast_shutdown_and_usb_sync_advances() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::Zstd, true);
    let pool = fixture.open();
    let id = pool.create_file("local.bin", 0).unwrap().id;
    // Flush the created empty file metadata so `committed` reflects the published file baseline.
    pool.flush_all().unwrap();
    let committed = pool.v5_report(false).unwrap().head_seq;
    let pattern = vec![0xbb; S + 7];
    pool.write_at(id, (S * 3) as u64, &pattern).unwrap();
    assert_eq!(pool.v5_report(false).unwrap().head_seq, committed);
    let mut expected = vec![0; S * 3];
    expected.extend_from_slice(&pattern);
    read(&pool, id, &expected);
    let report = pool
        .shutdown_with_options(usbpool_core::ShutdownOptions {
            drain: false,
            require_usb_backup: false,
        })
        .unwrap();
    assert_eq!(report.v5_pending_stripes, Some(2));
    let usb = open(&fixture.roots, &fixture.temp.path().join("fresh"), true);
    assert_eq!(usb.stat_path("local.bin").unwrap().size, 0);
    drop(usb);
    let pool = fixture.open();
    read(&pool, id, &expected);
    pool.sync_usb(id).unwrap();
    assert_eq!(pool.v5_report(false).unwrap().head_seq, committed + 1);
    assert_eq!(pool.stats().pending_dirty_stripes, 0);
    pool.shutdown().unwrap();
    let pool =
        PoolEngine::open_with_options(&fixture.roots, format_v5_support::options(&fixture.meta))
            .unwrap();
    read(&pool, id, &expected);
}
