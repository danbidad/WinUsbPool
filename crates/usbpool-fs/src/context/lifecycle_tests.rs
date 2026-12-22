use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use tempfile::{tempdir, TempDir};
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions,
};
use windows_sys::Wdk::Storage::FileSystem::FILE_DIRECTORY_FILE;
use windows_sys::Win32::Foundation::{STATUS_DISK_FULL, STATUS_OBJECT_NAME_NOT_FOUND};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_WRITE_DATA,
};
use winfsp::filesystem::{DirInfo, DirMarker, FileInfo, FileSystemContext, OpenFileInfo};
use winfsp::{FspError, U16CString};

use super::{FileContext, UsbPoolFs};

const STRIPE: usize = usbpool_core::v6::STRIPE_SIZE;

struct CacheFixture {
    _temp: TempDir,
    fs: UsbPoolFs,
}

impl CacheFixture {
    fn new(stage_cap: u64) -> Self {
        Self::with_cache_mode(
            stage_cap,
            PoolInitOptions::default().cache_mode,
            2 * STRIPE as u64,
        )
    }

    fn with_cache_mode(stage_cap: u64, cache_mode: CacheMode, ram_cache_bytes: u64) -> Self {
        crate::check_winfsp().unwrap();
        let temp = tempdir().unwrap();
        let member = temp.path().join("member");
        let meta = temp.path().join("ssd");
        PoolEngine::init(
            std::slice::from_ref(&member),
            PoolInitOptions {
                stripe_size: STRIPE,
                cache_mode,
                max_cache_bytes: stage_cap,
                ram_cache_bytes,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                meta_dir: Some(meta),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let pool = Arc::new(PoolEngine::open(&[member]).unwrap());
        Self {
            _temp: temp,
            fs: UsbPoolFs::new(pool, Some("LIFECYCLE TEST".into())).unwrap(),
        }
    }

    fn reopen_write_through(self) -> Self {
        self.shutdown();
        let Self { _temp, fs } = self;
        drop(fs);
        let pool = PoolEngine::open_with_options(
            &[_temp.path().join("member")],
            PoolOpenOptions {
                cache_mode_override: Some(CacheMode::WriteThrough),
                ram_cache_bytes_override: Some(2 * STRIPE as u64),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        Self {
            _temp,
            fs: UsbPoolFs::new(Arc::new(pool), Some("LIFECYCLE TEST".into())).unwrap(),
        }
    }

    fn shutdown(&self) {
        self.fs.pool.shutdown_with_mode(false).unwrap();
    }
}

fn wait_for_write_through_drain(pool: &PoolEngine) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while pool.stats().staged_bytes != 0 {
        assert!(std::time::Instant::now() < deadline, "WT drain stalled");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn write_through_threshold_allows_metadata_before_final_close() {
    let fixture = CacheFixture::with_cache_mode(16 * 1024 * 1024, CacheMode::WriteBack, 0);
    let cluster = usbpool_core::CLUSTER_SIZE;
    let bytes = vec![0x63; cluster];
    for (path, clusters) in [
        ("\\closed-0.bin", 1),
        ("\\closed-bulk.bin", 253),
        ("\\closed-254.bin", 1),
    ] {
        let ctx = create_file(&fixture.fs, path);
        write_file(&fixture.fs, &ctx, &bytes.repeat(clusters));
        fixture.fs.close(ctx);
    }

    let fixture = fixture.reopen_write_through();
    let fs = &fixture.fs;
    assert_eq!(fs.pool.stats().staged_bytes, (255 * cluster) as u64);
    let last = create_file(fs, "\\last.bin");
    let file = last.file_id;
    let mut info = FileInfo::default();
    let modified = crate::time::to_filetime(1_612_325_100_000_000_000);
    // WinFsp registers a dirty handle on mutation. Register it before the WT wake.
    fs.set_basic_info(
        &last,
        FILE_ATTRIBUTE_NORMAL,
        0,
        0,
        modified - 1,
        0,
        &mut info,
    )
    .unwrap();

    let usb_before = fs.pool.io_counters().usb_written_bytes;
    write_file(fs, &last, &bytes);
    fs.set_basic_info(&last, FILE_ATTRIBUTE_NORMAL, 0, 0, modified, 0, &mut info)
        .unwrap();
    assert_eq!(info.last_write_time, modified);
    assert_eq!(fs.pool.io_counters().usb_written_bytes, usb_before);
    fs.close(last);

    wait_for_write_through_drain(&fs.pool);
    assert!(fs.pool.io_counters().usb_written_bytes - usb_before >= (256 * cluster) as u64);
    for path in ["\\closed-0.bin", "\\closed-254.bin", "\\last.bin"] {
        let opened = fs.open(&name(path), 0, 0, &mut empty_open_info()).unwrap();
        let mut actual = vec![0; cluster];
        assert_eq!(fs.read(&opened, &mut actual, 0).unwrap() as usize, cluster);
        assert_eq!(actual, bytes);
        fs.close(opened);
    }
    assert_eq!(
        crate::time::to_filetime(fs.pool.stat_id(file).unwrap().modified_ns),
        modified,
    );
    fixture.shutdown();
}

#[test]
fn write_through_drains_a_file_whose_handle_stays_open() {
    let fixture = CacheFixture::with_cache_mode(16 * 1024 * 1024, CacheMode::WriteBack, 0);
    let fs = &fixture.fs;
    let ctx = create_file(fs, "\\still-open.bin");
    let cluster = usbpool_core::CLUSTER_SIZE;
    let bytes = vec![0x72; cluster];
    let mut info = FileInfo::default();
    for i in 0..255 {
        // Sparse offsets keep this on the staged WT path.
        let offset = (2 * i * cluster) as u64;
        assert_eq!(
            fs.write(&ctx, &bytes, offset, false, false, &mut info)
                .unwrap() as usize,
            cluster,
        );
    }
    fs.close(ctx);

    let fixture = fixture.reopen_write_through();
    let fs = &fixture.fs;
    let ctx = fs
        .open(
            &name("\\still-open.bin"),
            0,
            FILE_WRITE_DATA,
            &mut empty_open_info(),
        )
        .unwrap();
    assert_eq!(fs.pool.stats().staged_bytes, (255 * cluster) as u64);
    let offset = (510 * cluster) as u64;
    assert_eq!(
        fs.write(&ctx, &bytes, offset, false, false, &mut info)
            .unwrap() as usize,
        cluster,
    );
    wait_for_write_through_drain(&fs.pool);
    assert!(fs.pool.io_counters().usb_written_bytes >= (256 * cluster) as u64);
    let mut actual = vec![0; 511 * cluster];
    assert_eq!(
        fs.read(&ctx, &mut actual, 0).unwrap() as usize,
        actual.len()
    );
    for (i, data) in actual.chunks_exact(cluster).enumerate() {
        let expected = if i % 2 == 0 { 0x72 } else { 0 };
        assert!(data.iter().all(|&byte| byte == expected), "cluster {i}");
    }
    fs.close(ctx);
    fixture.shutdown();
}

fn empty_open_info() -> OpenFileInfo {
    // The test does not provide WinFsp's optional normalized-name output buffer; zero length ensures `opened` will not write through its null pointer.
    unsafe { std::mem::zeroed() }
}

fn empty_dir_marker() -> DirMarker<'static> {
    // DirMarker has no public constructor for its empty Option<U16CStr> state.
    unsafe { std::mem::zeroed() }
}

fn name(path: &str) -> U16CString {
    U16CString::from_str(path).unwrap()
}

fn create_file(fs: &UsbPoolFs, path: &str) -> FileContext {
    fs.create(
        &name(path),
        0,
        FILE_WRITE_DATA,
        FILE_ATTRIBUTE_NORMAL,
        None,
        0,
        None,
        false,
        &mut empty_open_info(),
    )
    .unwrap()
}

fn write_file(fs: &UsbPoolFs, ctx: &FileContext, bytes: &[u8]) {
    let mut info = FileInfo::default();
    assert_eq!(
        fs.write(ctx, bytes, 0, false, false, &mut info).unwrap() as usize,
        bytes.len()
    );
}

#[test]
fn allocation_checks_reuse_available_space_then_report_disk_full() {
    let fixture = CacheFixture::new(8 * STRIPE as u64);
    let fs = &fixture.fs;
    let ctx = create_file(fs, "\\allocation.bin");
    let mut info = FileInfo::default();
    let delta = STRIPE as u64;

    assert_eq!(fs.pool.volume_space().unwrap().reserved_write_bytes, 0);
    fs.set_file_size(&ctx, delta, true, &mut info).unwrap();
    let reserved = fs.pool.volume_space().unwrap().reserved_write_bytes;
    assert!(reserved >= delta);
    for _ in 0..3 {
        fs.set_file_size(&ctx, delta, true, &mut info).unwrap();
        assert_eq!(
            fs.pool.volume_space().unwrap().reserved_write_bytes,
            reserved
        );
    }
    assert_eq!(info.file_size, 0, "allocation checks leave EOF unchanged");

    assert!(matches!(
        fs.set_file_size(&ctx, i64::MAX as u64, true, &mut info),
        Err(FspError::NTSTATUS(STATUS_DISK_FULL))
    ));
    assert_eq!(
        fs.pool.volume_space().unwrap().reserved_write_bytes,
        reserved
    );
    fs.close(ctx);
    assert_eq!(fs.pool.volume_space().unwrap().reserved_write_bytes, 0);
    fixture.shutdown();
}

#[test]
fn explicit_flush_publishes_small_writes_after_cleanup() {
    let fixture = CacheFixture::new(4 * STRIPE as u64);
    let fs = &fixture.fs;
    let path = name("\\flush.bin");
    let ctx = create_file(fs, "\\flush.bin");
    let expected = vec![0x57; 8192];
    write_file(fs, &ctx, &expected);
    fs.cleanup(&ctx, Some(&path), 0);
    fs.close(ctx);

    let ctx = fs
        .open(&path, 0, FILE_WRITE_DATA, &mut empty_open_info())
        .unwrap();
    let mut info = FileInfo::default();
    fs.flush(Some(&ctx), &mut info).unwrap();
    assert_eq!(info.file_size, expected.len() as u64);
    assert_eq!(info.allocation_size, 16_384);
    assert_eq!(fs.pool.stats().staged_bytes, 0);
    let mut actual = vec![0; expected.len()];
    assert_eq!(
        fs.pool.read_at(ctx.file_id, 0, &mut actual).unwrap(),
        expected.len()
    );
    assert_eq!(actual, expected);
    fs.close(ctx);
    fixture.shutdown();
}

#[test]
fn copy_callback_sequence_preserves_explicit_times_and_attributes_after_close() {
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_READONLY,
    };

    let fixture = CacheFixture::new(8 * STRIPE as u64);
    let fs = &fixture.fs;
    let path = name("\\copy.bin");
    let ctx = create_file(fs, "\\copy.bin");
    let mut info = FileInfo::default();
    let len = 4096;
    let bytes = vec![0x63; len];
    let created = crate::time::to_filetime(1_612_325_100_000_000_000);
    let before = created + 10_000_000;
    let after = before + 10_000_000;
    let attrs = FILE_ATTRIBUTE_READONLY | FILE_ATTRIBUTE_ARCHIVE;

    fs.set_file_size(&ctx, len as u64, false, &mut info)
        .unwrap();
    assert_eq!(info.file_size, len as u64);
    fs.set_basic_info(
        &ctx,
        FILE_ATTRIBUTE_ARCHIVE,
        created,
        0,
        before,
        0,
        &mut info,
    )
    .unwrap();
    assert_eq!(info.creation_time, created);
    assert_eq!(info.last_write_time, before);
    write_file(fs, &ctx, &bytes);
    fs.set_basic_info(&ctx, attrs, 0, 0, after, 0, &mut info)
        .unwrap();
    fs.cleanup(&ctx, Some(&path), 0);
    fs.close(ctx);

    let reopened = fs.open(&path, 0, 0, &mut empty_open_info()).unwrap();
    fs.flush(Some(&reopened), &mut info).unwrap();
    assert_eq!(info.file_size, len as u64);
    assert_eq!(info.creation_time, created);
    assert_eq!(info.last_write_time, after);
    assert_eq!(info.file_attributes, attrs);
    let mut actual = vec![0; len];
    assert_eq!(fs.read(&reopened, &mut actual, 0).unwrap() as usize, len);
    assert_eq!(actual, bytes);
    fs.close(reopened);
    fixture.shutdown();
}

#[test]
fn writes_follow_winfsp_eof_and_constrained_io_semantics() {
    // WinFsp contract: WriteToEof appends regardless of the supplied offset, while
    // ConstrainedIo writes only through the current EOF and reports the shortened count.
    // Callers depend on the returned count and FileInfo to reflect the actual mutation.
    let fixture = CacheFixture::new(8 * STRIPE as u64);
    let fs = &fixture.fs;
    let ctx = create_file(fs, "\\write-semantics.bin");
    write_file(fs, &ctx, b"abcdef");

    let mut info = FileInfo::default();
    assert_eq!(
        fs.write(&ctx, b"XY", 1, true, false, &mut info).unwrap(),
        2,
        "WriteToEof should append the complete input"
    );
    assert_eq!(info.file_size, 8);

    assert_eq!(
        fs.write(&ctx, b"WXYZ", 6, false, true, &mut info).unwrap(),
        2,
        "ConstrainedIo should stop at EOF"
    );
    assert_eq!(info.file_size, 8);

    let mut actual = vec![0; 8];
    assert_eq!(
        fs.pool.read_at(ctx.file_id, 0, &mut actual).unwrap(),
        actual.len()
    );
    assert_eq!(&actual, b"abcdefWX");

    fs.pool.create_file("constrained-empty.bin", 0).unwrap();
    let empty = fs
        .open(
            &name("\\constrained-empty.bin"),
            0,
            FILE_WRITE_DATA,
            &mut empty_open_info(),
        )
        .unwrap();
    let tracked_before_write = empty.dirty_handle.load(Ordering::Acquire);
    let mut empty_info = FileInfo::default();
    assert_eq!(
        fs.write(&empty, b"ignored", 100, false, true, &mut empty_info)
            .unwrap(),
        0,
        "ConstrainedIo past EOF should be a successful zero-byte write"
    );
    assert_eq!(empty_info.file_size, 0);
    assert_eq!(
        empty.dirty_handle.load(Ordering::Acquire),
        tracked_before_write
    );
    assert_eq!(
        fs.write(&ctx, b"ignored", 0, true, true, &mut info)
            .unwrap(),
        0,
        "a constrained append starts at EOF and has no writable bytes"
    );
    assert_eq!(info.file_size, 8);

    fs.cleanup(&empty, None, 0);
    fs.close(empty);
    fs.cleanup(&ctx, None, 0);
    fs.close(ctx);
    fixture.shutdown();
}

#[test]
fn cleanup_then_close_releases_one_dirty_hint_and_close_alone_is_a_fallback() {
    // Cleanup releases each callback's tracking exactly once.
    let fixture = CacheFixture::new(8 * STRIPE as u64);
    let path = name("\\handles.bin");
    let created = fixture
        .fs
        .create(
            &path,
            0,
            FILE_WRITE_DATA,
            FILE_ATTRIBUTE_NORMAL,
            None,
            0,
            None,
            false,
            &mut empty_open_info(),
        )
        .unwrap();
    let file_id = fixture.fs.pool.stat_path("handles.bin").unwrap().id;
    let second = fixture
        .fs
        .open(&path, 0, FILE_WRITE_DATA, &mut empty_open_info())
        .unwrap();
    write_file(&fixture.fs, &second, b"keep open until cleanup");
    let replacement = fixture.fs.pool.create_file("replacement.bin", 0).unwrap();

    fixture.fs.cleanup(&created, None, 0);
    assert!(created.closed_noted.load(Ordering::Acquire));
    assert!(!second.closed_noted.load(Ordering::Acquire));
    fixture.fs.close(created);

    fixture.fs.cleanup(&second, None, 0);
    assert!(second.closed_noted.load(Ordering::Acquire));
    fixture.fs.close(second);
    fixture
        .fs
        .pool
        .rename("replacement.bin", "handles.bin", true)
        .unwrap();
    assert!(matches!(
        fixture.fs.pool.stat_id(file_id),
        Err(PoolError::NotFound)
    ));

    // Closing without cleanup is WinFsp's fallback path and must release the created dirty handle.
    let fallback = create_file(&fixture.fs, "\\close-fallback.bin");
    write_file(&fixture.fs, &fallback, b"closed without cleanup");
    let fallback_id = fixture.fs.pool.stat_path("close-fallback.bin").unwrap().id;
    fixture.fs.close(fallback);
    fixture
        .fs
        .pool
        .rename("handles.bin", "close-fallback.bin", true)
        .unwrap();
    assert!(matches!(
        fixture.fs.pool.stat_id(fallback_id),
        Err(PoolError::NotFound)
    ));

    // Delete cleanup still removes the node; the following close is harmless after cleanup completed.
    let deleted_path = name("\\delete-cleanup.bin");
    let deleted = fixture
        .fs
        .create(
            &deleted_path,
            0,
            FILE_WRITE_DATA,
            FILE_ATTRIBUTE_NORMAL,
            None,
            0,
            None,
            false,
            &mut empty_open_info(),
        )
        .unwrap();
    let deleted_id = fixture.fs.pool.stat_path("delete-cleanup.bin").unwrap().id;
    write_file(&fixture.fs, &deleted, b"delete on cleanup");
    fixture.fs.cleanup(
        &deleted,
        Some(&deleted_path),
        winfsp::constants::FspCleanupFlags::FspCleanupDelete as u32,
    );
    fixture.fs.close(deleted);
    assert!(fixture.fs.pool.stat_id(deleted_id).is_err());

    assert_eq!(
        fixture.fs.pool.stat_id(replacement.id).unwrap().name,
        "close-fallback.bin"
    );
    fixture.shutdown();
}

#[test]
fn empty_overwrite_advances_modified_and_accessed_times() {
    // WinFsp overwrite must advance both timestamps even when truncating an already-empty file is a core no-op.
    let fixture = CacheFixture::new(0);
    let path = name("\\empty-overwrite.bin");
    let ctx = create_file(&fixture.fs, "\\empty-overwrite.bin");
    let file_id = fixture.fs.pool.stat_path("empty-overwrite.bin").unwrap().id;
    let old_time = 1_000_000_000;
    fixture
        .fs
        .pool
        .set_file_times_and_attrs(file_id, None, None, Some(old_time), Some(old_time))
        .unwrap();
    assert_eq!(fixture.fs.pool.stat_id(file_id).unwrap().size, 0);

    let mut info = FileInfo::default();
    fixture
        .fs
        .overwrite(&ctx, FILE_ATTRIBUTE_NORMAL, true, 0, None, &mut info)
        .unwrap();

    let updated = fixture.fs.pool.stat_id(file_id).unwrap();
    assert_eq!(updated.size, 0);
    assert!(updated.modified_ns > old_time);
    assert!(updated.accessed_ns > old_time);
    assert_eq!(updated.modified_ns, updated.accessed_ns);
    let old_filetime = crate::time::to_filetime(old_time);
    assert!(info.last_write_time > old_filetime);
    assert!(info.last_access_time > old_filetime);
    assert!(info.change_time > old_filetime);
    fixture.fs.cleanup(&ctx, Some(&path), 0);
    fixture.fs.close(ctx);
    fixture.shutdown();
}

#[test]
fn rename_invalidates_a_dentry_lookup_that_started_before_the_rename() {
    // A parent stat already in flight must not repopulate the cache with the pre-rename name; open/create/rename lookups also must not hold the dentry mutex across core calls.
    let fixture = CacheFixture::new(0);
    let alpha = fixture.fs.pool.create_dir("alpha", 0).unwrap();
    fixture.fs.pool.create_dir("alpha/beta", 0).unwrap();
    let file = fixture
        .fs
        .pool
        .create_file("alpha/beta/file.txt", 0)
        .unwrap();
    fixture.fs.pool.create_dir("unrelated", 0).unwrap();
    fixture
        .fs
        .pool
        .create_file("unrelated/child.txt", 0)
        .unwrap();
    let alpha_ctx = fixture
        .fs
        .open(&name("\\alpha"), 0, FILE_WRITE_DATA, &mut empty_open_info())
        .unwrap();
    fixture.fs.invalidate_dentries();

    let (lookup_started_tx, lookup_started_rx) = mpsc::sync_channel(0);
    let (resume_lookup_tx, resume_lookup_rx) = mpsc::sync_channel(0);
    let epoch_before = fixture.fs.dentries.lock().unwrap().epoch;
    let fs = &fixture.fs;
    let alpha_id = alpha.id;
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let mut paused = false;
            fs.normalized_path_with(&file, |id| {
                assert!(
                    fs.dentries.try_lock().is_ok(),
                    "dentry mutex was held across a core stat"
                );
                let entry = fs.pool.stat_id(id).unwrap();
                if id == alpha_id && !paused {
                    paused = true;
                    lookup_started_tx.send(()).unwrap();
                    resume_lookup_rx.recv().unwrap();
                }
                Ok(entry)
            })
        });
        lookup_started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("parent stat did not reach the synchronization point");

        let unrelated_fs = &fixture.fs;
        let (unrelated_done_tx, unrelated_done_rx) = mpsc::sync_channel(1);
        let unrelated = scope.spawn(move || {
            let unrelated_ctx = unrelated_fs
                .open(
                    &name("\\unrelated"),
                    0,
                    FILE_WRITE_DATA,
                    &mut empty_open_info(),
                )
                .unwrap();
            let created = unrelated_fs
                .create(
                    &name("\\unrelated\\created.txt"),
                    0,
                    FILE_WRITE_DATA,
                    FILE_ATTRIBUTE_NORMAL,
                    None,
                    0,
                    None,
                    false,
                    &mut empty_open_info(),
                )
                .unwrap();
            unrelated_fs.cleanup(&created, None, 0);
            unrelated_fs.close(created);
            let mut buffer = [0; 4096];
            unrelated_fs
                .read_directory(&unrelated_ctx, None, empty_dir_marker(), &mut buffer)
                .unwrap();
            unrelated_fs.close(unrelated_ctx);
            unrelated_done_tx.send(()).unwrap();
        });

        let unrelated_completed_while_paused = unrelated_done_rx
            .recv_timeout(Duration::from_secs(5))
            .is_ok();
        if !unrelated_completed_while_paused {
            resume_lookup_tx.send(()).unwrap();
            let _ = worker.join().unwrap().unwrap();
            unrelated.join().unwrap();
            panic!("open/read_directory waited for the in-flight normalized-path core lookup");
        }

        let rename_result =
            fixture
                .fs
                .rename(&alpha_ctx, &name("\\alpha"), &name("\\renamed"), false);
        let epoch_after = fixture.fs.dentries.lock().unwrap().epoch;
        resume_lookup_tx.send(()).unwrap();

        let normalized = worker.join().unwrap().unwrap();
        unrelated.join().unwrap();
        rename_result.unwrap();
        assert_eq!(epoch_after, epoch_before.wrapping_add(2));
        assert_eq!(normalized, "\\renamed\\beta\\file.txt");
    });

    let cache = fixture.fs.dentries.lock().unwrap();
    assert_eq!(cache.entries.get(&alpha.id).unwrap().1, "renamed");
    drop(cache);
    fixture.fs.close(alpha_ctx);
    fixture.shutdown();
}

#[test]
fn delete_cleanup_keeps_cached_ancestors_and_evicts_only_the_deleted_directory() {
    let fixture = CacheFixture::new(0);
    let fs = &fixture.fs;
    let parent = fs.pool.create_dir("parent", 0).unwrap();
    let doomed = fs.pool.create_dir("parent/doomed", 0).unwrap();
    let other = fs.pool.create_dir("other", 0).unwrap();
    let other_child = fs.pool.create_file("other/child.bin", 0).unwrap();
    fs.normalized_path(&other_child).unwrap();
    let file = create_file(fs, "\\parent\\doomed\\child.bin");
    // opened() skips normalized_path when WinFsp supplies a zero-length name
    // buffer, so prime the dentry cache for this file explicitly like other_child.
    let file_entry = fs.pool.stat_id(file.file_id).unwrap();
    fs.normalized_path(&file_entry).unwrap();
    let delete = winfsp::constants::FspCleanupFlags::FspCleanupDelete as u32;
    let epoch_before = fixture.fs.dentries.lock().unwrap().epoch;

    fs.cleanup(&file, Some(&name("\\parent\\doomed\\child.bin")), delete);
    assert!(fs.pool.stat_id(file.file_id).is_err());
    fs.close(file);
    {
        let cache = fs.dentries.lock().unwrap();
        assert_eq!(cache.epoch, epoch_before);
        assert!(cache.entries.contains_key(&doomed.id));
    }

    let path = name("\\parent\\doomed");
    let directory = fs
        .open(&path, 0, FILE_WRITE_DATA, &mut empty_open_info())
        .unwrap();
    fs.cleanup(&directory, Some(&path), delete);
    fs.close(directory);
    assert!(fs.pool.stat_id(doomed.id).is_err());
    {
        let cache = fs.dentries.lock().unwrap();
        assert_eq!(cache.epoch, epoch_before.wrapping_add(2));
        assert!(!cache.entries.contains_key(&doomed.id));
        assert!(cache.entries.contains_key(&parent.id));
        assert!(cache.entries.contains_key(&other.id));
    }
    assert_eq!(
        fs.normalized_path_with(&other_child, |_| panic!(
            "cached parent should survive deletion"
        ))
        .unwrap(),
        "\\other\\child.bin"
    );
    fixture.shutdown();
}

#[test]
fn normalized_path_falls_back_to_uncached_walk_after_repeated_epoch_churn() {
    // Namespace churn can invalidate each cached walk attempt; after its bounded retries, normalized_path must finish through an uncached walk instead of failing or looping forever.
    let fixture = CacheFixture::new(0);
    fixture.fs.pool.create_dir("churn", 0).unwrap();
    let file = fixture.fs.pool.create_file("churn/file.txt", 0).unwrap();
    let mut stat_calls = 0;

    let path = fixture
        .fs
        .normalized_path_with(&file, |id| {
            stat_calls += 1;
            let entry = fixture.fs.pool.stat_id(id).unwrap();
            fixture.fs.invalidate_dentries();
            Ok(entry)
        })
        .unwrap();

    assert_eq!(path, "\\churn\\file.txt");
    assert!(
        stat_calls > 3,
        "expected retries followed by an uncached walk"
    );
    assert!(fixture.fs.dentries.lock().unwrap().entries.is_empty());
    fixture.shutdown();
}

fn open_dir(fs: &UsbPoolFs, path: &str) -> FileContext {
    // A zero-length optional normalized-name buffer is never written by open.
    fs.open(&name(path), FILE_DIRECTORY_FILE, 0, &mut empty_open_info())
        .unwrap()
}

fn dir_info_name(info: &DirInfo) -> String {
    // DirInfo<255> is repr(C) and shares the FSP_FSCTL_DIR_INFO header layout:
    // a u16 byte size followed by the FileInfo/union header and UTF-16 name.
    let header = std::mem::size_of::<DirInfo<0>>();
    let raw = info as *const DirInfo as *const u8;
    let size = unsafe { std::ptr::read_unaligned(raw.cast::<u16>()) } as usize;
    assert!(size >= header && (size - header) % 2 == 0);
    let units =
        unsafe { std::slice::from_raw_parts(raw.add(header).cast::<u16>(), (size - header) / 2) };
    String::from_utf16(units).unwrap()
}

fn assert_name_not_found(result: winfsp::Result<()>) {
    match result {
        Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND)) => {}
        Err(error) => panic!("expected STATUS_OBJECT_NAME_NOT_FOUND, got {error:?}"),
        Ok(()) => panic!("expected STATUS_OBJECT_NAME_NOT_FOUND, got success"),
    }
}

#[test]
fn get_dir_info_by_name_resolves_exact_children_case_insensitively() {
    // Contract (2026-12-19): with pass_query_directory_filename and
    // use_dir_info_by_name enabled, WinFsp's GetDirInfoByName callback must
    // resolve one child through stat_child and report the stored name and
    // metadata without enumerating the parent directory.
    let fixture = CacheFixture::new(0);
    let fs = &fixture.fs;
    fs.pool.create_dir("parent", 0).unwrap();
    let child = fs.pool.create_file("parent/MiXeD.TXT", 0).unwrap();
    assert_eq!(fs.pool.write_at(child.id, 0, b"abc").unwrap(), 3);
    let parent = open_dir(fs, "\\parent");
    let mut info = DirInfo::default();

    fs.get_dir_info_by_name(&parent, &name("mixed.txt"), &mut info)
        .unwrap();
    assert_eq!(dir_info_name(&info), "MiXeD.TXT");
    assert_eq!(info.file_info_mut().index_number, child.id);
    assert_eq!(info.file_info_mut().file_size, 3);
    assert_eq!(
        info.file_info_mut().file_attributes & FILE_ATTRIBUTE_DIRECTORY,
        0
    );

    assert_name_not_found(fs.get_dir_info_by_name(&parent, &name("missing.txt"), &mut info));
    fs.close(parent);
    fixture.shutdown();
}

#[test]
fn get_dir_info_by_name_reports_dot_entries_only_inside_subdirectories() {
    // Contract (2026-12-19): WinFsp forwards exact "."/".." lookups to
    // GetDirInfoByName. A subdirectory reports those names with its own and its
    // parent's metadata, the root has no dot entries, and invalid child names
    // resolve as STATUS_OBJECT_NAME_NOT_FOUND.
    let fixture = CacheFixture::new(0);
    let fs = &fixture.fs;
    let parent = fs.pool.create_dir("parent", 0).unwrap();
    let sub = fs.pool.create_dir("parent/sub", 0).unwrap();
    let sub_ctx = open_dir(fs, "\\parent\\sub");
    let mut info = DirInfo::default();

    fs.get_dir_info_by_name(&sub_ctx, &name("."), &mut info)
        .unwrap();
    assert_eq!(dir_info_name(&info), ".");
    assert_eq!(info.file_info_mut().index_number, sub.id);
    assert_ne!(
        info.file_info_mut().file_attributes & FILE_ATTRIBUTE_DIRECTORY,
        0
    );

    fs.get_dir_info_by_name(&sub_ctx, &name(".."), &mut info)
        .unwrap();
    assert_eq!(dir_info_name(&info), "..");
    assert_eq!(info.file_info_mut().index_number, parent.id);
    assert_name_not_found(fs.get_dir_info_by_name(&sub_ctx, &name("a/b"), &mut info));
    fs.close(sub_ctx);

    let root = open_dir(fs, "\\");
    assert_name_not_found(fs.get_dir_info_by_name(&root, &name("."), &mut info));
    assert_name_not_found(fs.get_dir_info_by_name(&root, &name(".."), &mut info));
    assert_name_not_found(fs.get_dir_info_by_name(&root, &name("a/b"), &mut info));
    assert_name_not_found(fs.get_dir_info_by_name(&root, &name("missing"), &mut info));
    fs.close(root);
    fixture.shutdown();
}
