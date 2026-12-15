mod format_v5_support;

use format_v5_support::{bytes, hash, image, open, read, Fixture, S};
use usbpool_core::commit_v5::{codec, RecoveryStatus};
use usbpool_core::{CacheMode, CompressionCodec, PoolError};

#[test]
fn verified_import_preserves_old_target_until_publication_and_reopens_from_usb() {
    for cache in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        let fixture = Fixture::new(3, cache, CompressionCodec::None, true);
        let pool = fixture.open();
        let old = bytes(3, S * 3);
        let new = bytes(4, 4 * 1024 * 1024 + S + 3);
        let id = pool.create_file("target", 0x20).unwrap().id;
        pool.write_at(id, 0, &old).unwrap();
        pool.sync_usb(id).unwrap();
        let handle = pool
            .begin_import("Target", new.len() as u64, codec::digest(&new), true)
            .unwrap();
        assert!(matches!(
            pool.write_at(id, 0, b"blocked"),
            Err(PoolError::Busy)
        ));
        assert!(matches!(pool.delete_path("target"), Err(PoolError::Busy)));
        assert!(matches!(
            pool.rename("target", "other", false),
            Err(PoolError::Busy)
        ));
        assert!(pool.stat_path("/.WUP5-INCOMING").is_err());
        assert!(pool.create_dir(".WuP5-InCoMiNg", 0).is_err());
        assert_eq!(pool.list_dir("/").unwrap().len(), 1);
        pool.append_import(handle, &new[..S - 1]).unwrap();
        pool.append_import(handle, &new[S - 1..]).unwrap();
        let before = pool.v5_report(false).unwrap();
        let before_image = image(&fixture, "before-publish");
        read(&pool, id, &old);
        pool.note_file_opened(id);
        assert!(matches!(pool.finish_import(handle), Err(PoolError::Busy)));
        pool.note_file_closed(id);
        let published = pool.finish_import(handle).unwrap();
        assert_ne!(published.id, id);
        let after = pool.v5_report(true).unwrap();
        assert_eq!(after.head_seq, before.head_seq + 1);
        assert_eq!(after.status, RecoveryStatus::Complete);
        pool.shutdown().unwrap();
        let prior = open(&before_image, &fixture.temp.path().join("before-db"), true);
        let report = prior.v5_report(true).unwrap();
        assert_eq!(report.head_seq, before.head_seq);
        assert_eq!(report.hidden_imports, 1);
        assert_eq!(prior.stat_path("target").unwrap().id, id);
        read(&prior, id, &old);
        println!(
            "before publication: head={} head_hash={} target_sha256={}",
            report.head_seq,
            report.head_hash,
            hash(&old)
        );
        drop(prior);
        let cleanup = open(
            &before_image,
            &fixture.temp.path().join("cleanup-db"),
            false,
        );
        assert_eq!(cleanup.v5_report(true).unwrap().hidden_imports, 0);
        assert_eq!(cleanup.stat_path("target").unwrap().id, id);
        cleanup.shutdown().unwrap();
        let restored = open(&fixture.roots, &fixture.temp.path().join("after-db"), true);
        assert_eq!(restored.stat_path("Target").unwrap(), published);
        read(&restored, published.id, &new);
        println!(
            "after publication: head={} head_hash={} target_sha256={}",
            after.head_seq,
            after.head_hash,
            hash(&new)
        );
    }
}

#[test]
fn empty_import_wrong_hash_length_limits_and_cancel() {
    let fixture = Fixture::new(2, CacheMode::WriteThrough, CompressionCodec::Zstd, false);
    let pool = fixture.open();
    let empty = pool
        .begin_import("empty", 0, codec::digest(&[]), false)
        .unwrap();
    assert!(pool.stat_path("empty").is_err());
    assert!(pool.append_import(empty, b"x").is_err());
    assert_eq!(pool.finish_import(empty).unwrap().size, 0);
    let invalid = pool
        .begin_import("empty", 3, codec::digest(b"foo"), true)
        .unwrap();
    pool.append_import(invalid, b"b").unwrap();
    assert!(pool.finish_import(invalid).is_err());
    assert!(pool.append_import(invalid, b"long").is_err());
    pool.append_import(invalid, b"ar").unwrap();
    assert!(pool.finish_import(invalid).is_err());
    assert_eq!(pool.stat_path("empty").unwrap().size, 0);
    pool.abort_import(invalid).unwrap();
    assert!(pool
        .begin_import("empty", 0, codec::digest(&[]), false)
        .is_err());
    let canceled = pool
        .begin_import("missing", 0, codec::digest(&[]), false)
        .unwrap();
    pool.abort_import(canceled).unwrap();
    assert!(pool.stat_path("missing").is_err());
    assert_eq!(pool.v5_report(true).unwrap().hidden_imports, 0);
}
