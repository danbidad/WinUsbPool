use super::*;
use windows_sys::Win32::Foundation::STATUS_DISK_FULL;

use tempfile::{tempdir, TempDir};
use usbpool_core::{PoolInitOptions, PoolOpenOptions};

struct Fixture {
    _temp: TempDir,
    fs: UsbPoolFs,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempdir().unwrap();
        let roots = [temp.path().join("member")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("ssd")),
                reserve_percent: 0,
                member_quota_bytes: Some(4 * usbpool_core::v6::SLAB_DISK_BYTES),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let pool =
            Arc::new(PoolEngine::open_with_options(&roots, PoolOpenOptions::default()).unwrap());
        Self {
            _temp: temp,
            fs: UsbPoolFs::new(pool, Some("TEST".into())).unwrap(),
        }
    }

    fn shutdown(&self) {
        self.fs.pool.shutdown().unwrap();
    }
}

fn clean_file_context(file_id: u64) -> FileContext {
    crate::check_winfsp().unwrap();
    FileContext {
        file_id,
        is_dir: false,
        access: FILE_WRITE_DATA,
        dirty_handle: AtomicBool::new(false),
        closed_noted: AtomicBool::new(false),
        dir_buffer: DirBuffer::new(),
        dir_snapshot: Mutex::default(),
        reservation_gen: AtomicU64::new(0),
        space_reservation: Mutex::default(),
    }
}

#[test]
fn flush_persists_new_and_reopened_file_writes() {
    use usbpool_core::{CacheMode, RaidMode};

    crate::check_winfsp().unwrap();
    let temp = tempdir().unwrap();
    let roots = [temp.path().join("member")];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteBack,
            meta_dir: Some(temp.path().join("ssd")),
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let pool = Arc::new(PoolEngine::open(&roots).unwrap());
    let fs = UsbPoolFs::new(Arc::clone(&pool), None).unwrap();
    let path = winfsp::U16CString::from_str("\\new.bin").unwrap();
    // A zero-sized normalized-name buffer is valid for these direct callbacks.
    let mut open_info: OpenFileInfo = unsafe { std::mem::zeroed() };
    let ctx = fs
        .create(
            &path,
            0,
            FILE_WRITE_DATA,
            FILE_ATTRIBUTE_NORMAL,
            None,
            0,
            None,
            false,
            &mut open_info,
        )
        .unwrap();
    let mut info = FileInfo::default();
    let data = b"new file still visible";
    fs.write(&ctx, data, 0, false, false, &mut info).unwrap();
    fs.flush(Some(&ctx), &mut info).unwrap();
    assert_eq!(info.file_size, data.len() as u64);
    assert_eq!(info.allocation_size, 16_384);
    assert_eq!(pool.stats().staged_bytes, 0);
    let mut actual = vec![0; data.len()];
    assert_eq!(
        pool.read_at(ctx.file_id, 0, &mut actual).unwrap(),
        data.len()
    );
    assert_eq!(actual, data);
    fs.close(ctx);

    let ctx = fs.open(&path, 0, FILE_WRITE_DATA, &mut open_info).unwrap();
    let suffix = b" and extended";
    fs.write(&ctx, suffix, data.len() as u64, false, false, &mut info)
        .unwrap();
    fs.flush(Some(&ctx), &mut info).unwrap();
    let expected = [data.as_slice(), suffix.as_slice()].concat();
    assert_eq!(info.file_size, expected.len() as u64);
    fs.close(ctx);
    pool.shutdown_with_mode(false).unwrap();
    drop(fs);
    drop(pool);

    let reopened = PoolEngine::open(&roots).unwrap();
    let id = reopened.stat_path("new.bin").unwrap().id;
    let mut actual = vec![0; expected.len()];
    assert_eq!(
        reopened.read_at(id, 0, &mut actual).unwrap(),
        expected.len()
    );
    assert_eq!(actual, expected);
    reopened.shutdown_with_mode(false).unwrap();
}

mod read_directory_regression {
    use super::*;
    use std::sync::Barrier;
    use std::thread;
    use std::time::{Duration, Instant};
    use winfsp::U16CString;

    fn open_dir(fs: &UsbPoolFs, name: &str) -> FileContext {
        // A zero-length optional normalized-name buffer is never written by open.
        let mut info: OpenFileInfo = unsafe { std::mem::zeroed() };
        fs.open(
            &U16CString::from_str(name).unwrap(),
            FILE_DIRECTORY_FILE,
            0,
            &mut info,
        )
        .unwrap()
    }

    fn read_page(
        fs: &UsbPoolFs,
        ctx: &FileContext,
        pattern: Option<&str>,
        marker: Option<&str>,
    ) -> Vec<String> {
        read_names(marker, 512, |marker, buffer| {
            let pattern = pattern.map(|name| U16CString::from_str(name).unwrap());
            fs.read_directory(ctx, pattern.as_deref(), marker, buffer)
                .unwrap()
        })
    }

    fn read_names(
        marker: Option<&str>,
        capacity: usize,
        read: impl FnOnce(DirMarker<'_>, &mut [u8]) -> u32,
    ) -> Vec<String> {
        let marker = marker.map(|name| U16CString::from_str(name).unwrap());
        // winfsp 0.13 has no public DirMarker constructor. Its only field is
        // Option<&U16CStr>; keep the backing string alive through the callback.
        let marker: DirMarker<'_> = unsafe { std::mem::transmute(marker.as_deref()) };
        let mut buffer = vec![0u8; capacity];
        let bytes = read(marker, &mut buffer) as usize;

        // FSP_FSCTL_DIR_INFO stores a byte size followed by metadata and a UTF-16
        // name. Records are aligned to eight bytes, with size zero marking EOF.
        let header_size = std::mem::size_of::<DirInfo<0>>();
        let mut records = &buffer[..bytes];
        let mut names = Vec::new();
        while !records.is_empty() {
            let size = u16::from_le_bytes([records[0], records[1]]) as usize;
            if size == 0 {
                break;
            }
            let name: Vec<_> = records[header_size..size]
                .chunks_exact(2)
                .map(|unit| u16::from_le_bytes([unit[0], unit[1]]))
                .collect();
            names.push(String::from_utf16(&name).unwrap());
            records = &records[size.next_multiple_of(8)..];
        }
        names
    }

    #[test]
    fn utf16_names_fit_and_pages_resume_around_legacy_entries() {
        crate::check_winfsp().unwrap();
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        let names = [
            "a".repeat(254),
            "c".repeat(255),
            format!("{}😀", "e".repeat(253)),
        ];
        let legacy = ["b".repeat(256), format!("{}😀", "d".repeat(254))];
        for name in &names {
            fs.pool.create_file(name, 0).unwrap();
        }
        let root = open_dir(fs, "\\");
        let read = |marker, capacity| {
            read_names(marker, capacity, |marker, buffer| {
                fs.read_directory(&root, None, marker, buffer).unwrap()
            })
        };
        assert_eq!(read(None, 2048), names);
        assert_eq!(read(Some(&names[0]), 640), names[1..2]);
        assert_eq!(read(Some(&names[1]), 640), names[2..]);
        assert!(read(Some(&names[2]), 640).is_empty());

        // Mirror legacy entries returned by the core after loading an old database.
        // The callback uses this same writer and WinFsp buffer for both query modes.
        let mixed = DirBuffer::new();
        let lock = mixed.acquire(true, None).unwrap();
        for (index, name) in names.iter().enumerate() {
            let mut entry = fs.pool.stat_path(name).unwrap();
            write_directory_entry(&lock, &entry.name, &entry).unwrap();
            if let Some(name) = legacy.get(index) {
                entry.name.clone_from(name);
                write_directory_entry(&lock, &entry.name, &entry).unwrap();
            }
        }
        drop(lock);
        let read = |marker, capacity| {
            read_names(marker, capacity, |marker, buffer| {
                mixed.read(marker, buffer)
            })
        };
        assert_eq!(read(None, 2048), names);
        assert_eq!(read(None, 640), names[..1]);
        assert_eq!(read(Some(&names[0]), 640), names[1..2]);
        assert_eq!(read(Some(&names[1]), 640), names[2..]);
        assert!(read(Some(&names[2]), 640).is_empty());

        fs.close(root);
        fixture.shutdown();
    }

    #[test]
    fn first_callback_resumes_after_kernel_cached_page() {
        crate::check_winfsp().unwrap();
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        fs.pool.create_dir("files", 0).unwrap();
        let names: Vec<_> = (0..2050).map(|i| format!("file-{i:04}.txt")).collect();
        for name in &names {
            fs.pool.create_file(&format!("files/{name}"), 0).unwrap();
        }
        let ctx = open_dir(fs, "\\files");

        // The kernel has already returned '.', '..', and the first 513 files.
        let mut next = 513;
        while next < names.len() {
            let page = read_page(fs, &ctx, None, Some(&names[next - 1]));
            assert!(
                !page.is_empty(),
                "enumeration stopped before {}",
                names[next]
            );
            let end = next + page.len();
            assert_eq!(page, names[next..end]);
            next = end;
        }
        assert!(read_page(fs, &ctx, None, names.last().map(String::as_str)).is_empty());

        fs.close(ctx);
        fixture.shutdown();
    }

    #[test]
    fn restart_and_pattern_change_refresh_the_snapshot() {
        crate::check_winfsp().unwrap();
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        fs.pool.create_file("A.txt", 0).unwrap();
        fs.pool.create_file("B.bin", 0).unwrap();
        let root = open_dir(fs, "\\");

        assert_eq!(read_page(fs, &root, Some("*.txt"), None), ["A.txt"]);
        assert_eq!(read_page(fs, &root, Some("*"), Some("A.txt")), ["B.bin"]);
        fs.pool.create_file("C", 0).unwrap();
        // Unrestricted patterns share a snapshot until a restart.
        assert_eq!(read_page(fs, &root, Some("*.*"), Some("A.txt")), ["B.bin"]);
        assert_eq!(read_page(fs, &root, None, Some("A.txt")), ["B.bin"]);
        assert_eq!(read_page(fs, &root, None, None), ["A.txt", "B.bin", "C"]);

        fs.close(root);
        fixture.shutdown();
    }

    #[test]
    fn exact_names_and_dot_entries_follow_directory_rules() {
        crate::check_winfsp().unwrap();
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        fs.pool.create_dir("files", 0).unwrap();
        fs.pool.create_file("files/Étage.TXT", 0).unwrap();
        let root = open_dir(fs, "\\");
        let subdir = open_dir(fs, "\\files");

        assert_eq!(read_page(fs, &root, None, None), ["files"]);
        assert_eq!(read_page(fs, &root, Some("FILES"), None), ["files"]);
        assert!(read_page(fs, &root, Some("."), None).is_empty());
        assert!(read_page(fs, &root, Some(".."), None).is_empty());
        assert_eq!(read_page(fs, &subdir, None, None), [".", "..", "Étage.TXT"]);
        assert_eq!(read_page(fs, &subdir, Some("."), None), ["."]);
        assert_eq!(read_page(fs, &subdir, Some(".."), None), [".."]);
        assert_eq!(
            read_page(fs, &subdir, Some("étage.txt"), None),
            ["Étage.TXT"]
        );
        assert_eq!(read_page(fs, &subdir, Some("é*.txt"), None), ["Étage.TXT"]);

        fs.close(subdir);
        fs.close(root);
        fixture.shutdown();
    }

    #[test]
    fn continuation_survives_a_deleted_marker() {
        crate::check_winfsp().unwrap();
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        for name in ["a.txt", "b.txt", "c.txt"] {
            fs.pool.create_file(name, 0).unwrap();
        }
        let root = open_dir(fs, "\\");
        assert_eq!(
            read_page(fs, &root, None, None),
            ["a.txt", "b.txt", "c.txt"]
        );
        fs.pool.delete_path("b.txt").unwrap();

        assert_eq!(read_page(fs, &root, None, Some("b.txt")), ["c.txt"]);
        let fresh_root = open_dir(fs, "\\");
        assert_eq!(read_page(fs, &fresh_root, None, Some("b.txt")), ["c.txt"]);

        fs.close(fresh_root);
        fs.close(root);
        fixture.shutdown();
    }

    #[test]
    fn wildcard_pages_keep_their_snapshot_until_the_pattern_changes_or_restarts() {
        crate::check_winfsp().unwrap();
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        for name in ["d.TXT", "c.txt", "b.bin", "a.TXT"] {
            fs.pool.create_file(name, 0).unwrap();
        }
        let root = open_dir(fs, "\\");
        let pattern = U16CString::from_str("*.TxT").unwrap();
        let capacity = (std::mem::size_of::<DirInfo<0>>() + 2 * "a.TXT".len()).next_multiple_of(8);
        let first = read_names(None, capacity, |marker, buffer| {
            fs.read_directory(&root, Some(&pattern), marker, buffer)
                .unwrap()
        });
        assert_eq!(first, ["a.TXT"]);

        fs.pool.delete_path("a.TXT").unwrap();
        fs.pool.delete_path("c.txt").unwrap();
        fs.pool.create_file("e.txt", 0).unwrap();
        let marker = Some(first[0].as_str());
        assert_eq!(
            read_page(fs, &root, Some("*.TxT"), marker),
            ["c.txt", "d.TXT"]
        );
        assert_eq!(
            read_page(fs, &root, Some("*.*"), marker),
            ["b.bin", "d.TXT", "e.txt"]
        );
        assert_eq!(
            read_page(fs, &root, Some("*.TxT"), None),
            ["d.TXT", "e.txt"]
        );

        fs.close(root);
        fixture.shutdown();
    }

    #[test]
    fn wildcard_enumeration_preserves_dos_operators_and_dot_entries() {
        crate::check_winfsp().unwrap();
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        fs.pool.create_dir("files", 0).unwrap();
        for name in [
            "readme.txt.bak",
            "read.me.txt",
            "file12.txt",
            "file1.TXT",
            "file.txt",
            "file",
        ] {
            fs.pool.create_file(&format!("files/{name}"), 0).unwrap();
        }
        let root = open_dir(fs, "\\");
        let subdir = open_dir(fs, "\\files");
        assert!(read_page(fs, &root, Some(".*"), None).is_empty());
        assert_eq!(read_page(fs, &subdir, Some(".*"), None), [".", ".."]);
        for (pattern, expected) in [
            (
                "<.TXT",
                &["file.txt", "file1.TXT", "file12.txt", "read.me.txt"][..],
            ),
            ("FILE>.txt", &["file.txt", "file1.TXT"]),
            ("FILE\"", &["file"]),
            ("FILE?.txt", &["file1.TXT"]),
            ("READ*.TXT", &["read.me.txt"]),
        ] {
            assert_eq!(
                read_page(fs, &subdir, Some(pattern), None),
                expected,
                "{pattern}"
            );
        }
        fs.close(subdir);
        fs.close(root);
        fixture.shutdown();
    }

    // Reference for the previous wildcard path. The timed fixture enumerates the root
    // with short names, so there are no dot entries or overlong names to handle here.
    fn read_first_page_with_owned_listing(
        fs: &UsbPoolFs,
        root: u64,
        pattern: &U16CStr,
        dir_buffer: &DirBuffer,
        marker: DirMarker<'_>,
        buffer: &mut [u8],
    ) -> u32 {
        let pattern = path(pattern).unwrap();
        let dir = fs.pool.stat_id(root).unwrap();
        let lock = dir_buffer.acquire(true, None).unwrap();
        let compiled = CompiledDosPattern::new(&pattern);
        let mut scratch = Vec::with_capacity(260);
        let mut entries = fs.pool.list_dir_by_id(dir.id).unwrap();
        entries.retain(|entry| compiled.matches(&entry.name, &mut scratch));
        entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        for entry in entries {
            write_directory_entry(&lock, &entry.name, &entry).unwrap();
        }
        drop(lock);
        dir_buffer.read(marker, buffer)
    }

    #[test]
    fn large_directory_first_pages_across_concurrent_handles() {
        crate::check_winfsp().unwrap();
        let count = std::env::var("USBPOOL_DIR_SEARCH_TEST_ENTRIES")
            .map(|value| value.parse::<usize>().unwrap())
            .unwrap_or(10_000);
        assert!((10_000..=100_000).contains(&count) && count % 100 == 0);
        let fixture = Fixture::new();
        let fs = &fixture.fs;
        let names: Vec<_> = (0..count)
            .map(|index| {
                let ext = if index % 100 == 0 { "txt" } else { "bin" };
                format!("item-{index:06}.{ext}")
            })
            .collect();
        for name in names.iter().rev() {
            fs.pool.create_dir(name, 0).unwrap();
        }
        let root = fs.pool.stat_path("\\").unwrap().id;
        fs.pool.drain_cache().unwrap();
        let snapshot = fs.pool.list_dir_shared_by_id(root).unwrap();

        for (rate, pattern, step) in [(1, "ITEM-*.TXT", 100), (100, "ITEM-*", 1)] {
            let expected: Vec<_> = names.iter().step_by(step).map(String::as_str).collect();
            let pattern = U16CString::from_str(pattern).unwrap();
            for handles in [1, 10] {
                let start = Barrier::new(handles);
                let contexts: Vec<_> = (0..handles).map(|_| open_dir(fs, "\\")).collect();
                let (max_owned, max_shared) = thread::scope(|scope| {
                    let readers: Vec<_> = contexts
                        .into_iter()
                        .map(|context| {
                            let (start, pattern, expected) = (&start, &pattern, &expected);
                            scope.spawn(move || {
                                let read = |marker: DirMarker<'_>, buffer: &mut [u8]| {
                                    fs.read_directory(&context, Some(pattern), marker, buffer)
                                        .unwrap()
                                };
                                let mut owned = Duration::ZERO;
                                let old_buffer = DirBuffer::new();
                                let old_page = read_names(None, 512, |marker, buffer| {
                                    start.wait();
                                    let now = Instant::now();
                                    let size = read_first_page_with_owned_listing(
                                        fs,
                                        root,
                                        pattern,
                                        &old_buffer,
                                        marker,
                                        buffer,
                                    );
                                    owned = now.elapsed();
                                    size
                                });
                                drop(old_buffer);
                                let mut shared = Duration::ZERO;
                                let mut page = read_names(None, 512, |marker, buffer| {
                                    start.wait();
                                    let now = Instant::now();
                                    let size = read(marker, buffer);
                                    shared = now.elapsed();
                                    size
                                });
                                assert_eq!(page, old_page);
                                assert!(!page.is_empty() && page.len() < expected.len());
                                let mut next = 0;
                                while !page.is_empty() {
                                    let end = next + page.len();
                                    assert_eq!(page, expected[next..end]);
                                    next = end;
                                    page = read_names(
                                        page.last().map(String::as_str),
                                        64 * 1024,
                                        |marker, buffer| read(marker, buffer),
                                    );
                                }
                                assert_eq!(next, expected.len());
                                fs.close(context);
                                (owned, shared)
                            })
                        })
                        .collect();
                    readers
                        .into_iter()
                        .map(|reader| reader.join().unwrap())
                        .fold(
                            (Duration::ZERO, Duration::ZERO),
                            |(max_owned, max_shared), (owned, shared)| {
                                (max_owned.max(owned), max_shared.max(shared))
                            },
                        )
                });
                let current = fs.pool.list_dir_shared_by_id(root).unwrap();
                assert!(snapshot
                    .iter()
                    .map(|entry| (&entry.name, entry.id))
                    .eq(current.iter().map(|entry| (&entry.name, entry.id))));
                println!(
                    "children={count} match={rate}% handles={handles} max_owned={max_owned:?} max_shared={max_shared:?}"
                );
            }
        }
        fixture.shutdown();
    }
}

#[test]
fn allocation_size_growth_beyond_effective_free_returns_disk_full() {
    // F-06 contract: growing AllocationSize beyond the pool's effective free space must fail
    // with STATUS_DISK_FULL before recording the writable handle as dirty.
    let fixture = Fixture::new();
    let entry = fixture
        .fs
        .pool
        .create_file("allocation-full.bin", 0)
        .unwrap();
    let context = clean_file_context(entry.id);
    let space = fixture.fs.pool.volume_space().unwrap();
    let requested_size = space
        .effective_total_bytes
        .saturating_add(1024 * 1024 * 1024)
        .max(
            space
                .effective_free_bytes
                .saturating_add(1024 * 1024 * 1024),
        )
        .min(i64::MAX as u64);
    assert!(
        requested_size > space.effective_free_bytes && requested_size <= i64::MAX as u64,
        "requested size must exceed effective free space while fitting in i64::MAX"
    );

    let error = fixture
        .fs
        .set_file_size(&context, requested_size, true, &mut FileInfo::default())
        .unwrap_err();

    assert!(
        matches!(error, FspError::NTSTATUS(STATUS_DISK_FULL)),
        "{error:?}"
    );
    assert!(!context.dirty_handle.load(Ordering::Acquire));
    assert_eq!(fixture.fs.pool.stat_id(entry.id).unwrap().size, 0);
    fixture.shutdown();
}

#[test]
fn allocation_size_above_i64_max_returns_invalid_parameter() {
    // F-06 contract: AllocationSize values above i64::MAX are rejected as invalid parameters
    // before any capacity check or file mutation.
    let fixture = Fixture::new();
    let entry = fixture
        .fs
        .pool
        .create_file("allocation-range.bin", 0)
        .unwrap();
    let context = clean_file_context(entry.id);
    let requested_size = i64::MAX as u64 + 1;

    let error = fixture
        .fs
        .set_file_size(&context, requested_size, true, &mut FileInfo::default())
        .unwrap_err();

    assert!(
        matches!(error, FspError::NTSTATUS(STATUS_INVALID_PARAMETER)),
        "{error:?}"
    );
    assert!(!context.dirty_handle.load(Ordering::Acquire));
    assert_eq!(fixture.fs.pool.stat_id(entry.id).unwrap().size, 0);
    fixture.shutdown();
}

#[test]
fn ordinary_write_reports_disk_full_when_space_is_held_by_a_reservation() {
    let fixture = Fixture::new();
    let fs = &fixture.fs;
    let file = fs.pool.create_file("unreserved.bin", 0).unwrap();
    let ctx = clean_file_context(file.id);
    let free = fs.pool.volume_space().unwrap().effective_free_bytes;
    let guard = fs.pool.try_reserve_space(None, free).unwrap();
    assert!(matches!(
        fs.write(&ctx, &[1], 0, false, false, &mut FileInfo::default()),
        Err(FspError::NTSTATUS(STATUS_DISK_FULL))
    ));
    assert_eq!(fs.pool.stat_id(file.id).unwrap().size, 0);
    guard.release();
    fixture.shutdown();
}

#[test]
fn allocation_size_replaces_the_handles_reservation_and_close_releases_it() {
    let fixture = Fixture::new();
    let fs = &fixture.fs;
    let entry = fs
        .pool
        .create_file("allocation-reservation.bin", 0)
        .unwrap();
    let context = clean_file_context(entry.id);
    let stripe = fs.pool.metadata().stripe_size as u64;
    let mut info = FileInfo::default();
    fs.set_file_size(&context, stripe, true, &mut info).unwrap();
    let first = fs.pool.volume_space().unwrap().reserved_write_bytes;
    assert!(first >= stripe);
    fs.set_file_size(&context, stripe, true, &mut info).unwrap();
    assert_eq!(fs.pool.volume_space().unwrap().reserved_write_bytes, first);
    assert_eq!(fs.pool.stat_id(entry.id).unwrap().size, 0);

    let too_large = fs.pool.volume_space().unwrap().physical_usable_free_bytes + 1;
    let error = fs
        .set_file_size(&context, too_large, true, &mut info)
        .unwrap_err();
    assert!(matches!(error, FspError::NTSTATUS(STATUS_DISK_FULL)));
    assert_eq!(fs.pool.volume_space().unwrap().reserved_write_bytes, first);
    fs.flush(Some(&context), &mut info).unwrap();
    assert_eq!(fs.pool.volume_space().unwrap().reserved_write_bytes, first);
    fs.close(context);
    assert_eq!(fs.pool.volume_space().unwrap().reserved_write_bytes, 0);
    fixture.shutdown();
}

#[test]
fn setting_the_current_eof_does_not_dirty_a_clean_handle() {
    // F-06 contract: setting EOF to the current logical size is a no-op and must not turn a
    // clean writable handle into a tracked one.
    let fixture = Fixture::new();
    let entry = fixture.fs.pool.create_file("same-eof.bin", 0).unwrap();
    fixture
        .fs
        .pool
        .write_at(entry.id, 0, b"existing contents")
        .unwrap();
    let context = clean_file_context(entry.id);
    let current_size = fixture.fs.pool.stat_id(entry.id).unwrap().size;
    assert!(current_size > 0);

    fixture
        .fs
        .set_file_size(&context, current_size, false, &mut FileInfo::default())
        .unwrap();

    assert!(!context.dirty_handle.load(Ordering::Acquire));
    assert_eq!(
        fixture.fs.pool.stat_id(entry.id).unwrap().size,
        current_size
    );
    fixture.shutdown();
}

#[test]
fn dos_pattern_matching_handles_wildcards_case_and_dos_operators() {
    assert!(matches_dos_pattern("Report.TXT", "report.txt"));
    assert!(!matches_dos_pattern("Report.TXT", "report.bin"));

    assert!(matches_dos_pattern("*.txt", "README.txt"));
    assert!(matches_dos_pattern("*", "README"));
    assert!(matches_dos_pattern("file?.txt", "file1.txt"));
    assert!(!matches_dos_pattern("file?.txt", "file12.txt"));
    assert!(!matches_dos_pattern("file?.txt", "file.txt"));

    // DOS_STAR (<) consumes the name up to its final extension separator.
    assert!(matches_dos_pattern("<.txt", "README.txt"));
    assert!(matches_dos_pattern("<.txt", "README.archive.txt"));
    assert!(!matches_dos_pattern("<.txt", "README.txt.bak"));

    // DOS_QM (>) can skip at a period or name end; DOS_DOT (") is optional at name end.
    assert!(matches_dos_pattern("FILE>.TXT", "FILE1.TXT"));
    assert!(matches_dos_pattern("FILE>.TXT", "FILE.TXT"));
    assert!(!matches_dos_pattern("FILE>.TXT", "FILE12.TXT"));
    assert!(matches_dos_pattern("FILE\"", "FILE"));
    assert!(matches_dos_pattern("FILE\"", "FILE."));
    assert!(!matches_dos_pattern("FILE\"", "FILE.EXT"));
}

#[test]
fn compiled_dos_pattern_matches_wildcards_case_and_unicode() {
    let cases: &[(&str, &[(&str, bool)])] = &[
        ("*", &[("README", true), ("file.txt", true)]),
        ("*.*", &[("README", true), ("file.txt", true)]),
        (
            "<.txt",
            &[("README.archive.TXT", true), ("README.txt.bak", false)],
        ),
        (
            "file>.txt",
            &[
                ("FILE.TXT", true),
                ("file1.txt", true),
                ("file12.txt", false),
            ],
        ),
        (
            "file\"",
            &[("FILE", true), ("file.", true), ("file.ext", false)],
        ),
        (
            "école?.txt",
            &[
                ("ÉCOLE1.TXT", true),
                ("ÉCOLE.TXT", false),
                ("ecole1.txt", false),
            ],
        ),
    ];
    let mut scratch = Vec::with_capacity(260);
    for &(pattern, names) in cases {
        let compiled = CompiledDosPattern::new(pattern);
        for &(name, expected) in names {
            assert_eq!(
                compiled.matches(name, &mut scratch),
                expected,
                "{pattern:?} against {name:?}"
            );
        }
    }
}

#[test]
fn compiled_dos_pattern_fast_paths_handle_overlong_inputs() {
    let overlong = "a".repeat(u16::MAX as usize / 2 + 1);
    let mut scratch = vec![u16::from(b'x')];
    for pattern in ["*", "*.*"] {
        let compiled = CompiledDosPattern::new(pattern);
        assert!(matches!(compiled, CompiledDosPattern::MatchAll));
        assert!(compiled.matches(&overlong, &mut scratch));
    }
    let compiled = CompiledDosPattern::new(&overlong);
    assert!(matches!(compiled, CompiledDosPattern::TooLong));
    assert!(!compiled.matches("file.txt", &mut scratch));
    assert!(!CompiledDosPattern::new("*.txt").matches(&overlong, &mut scratch));
    assert_eq!(scratch, [u16::from(b'x')]);
}

#[test]
fn compiled_dos_pattern_reuses_scratch_for_long_and_short_names() {
    let compiled = CompiledDosPattern::new("*.txt");
    let long_name = format!("{}😀.txt", "a".repeat(MAX_NAME_UTF16_UNITS - 6));
    let mut scratch = Vec::with_capacity(260);
    let capacity = scratch.capacity();

    for _ in 0..1024 {
        assert!(compiled.matches(&long_name, &mut scratch));
        assert_eq!(scratch.len(), MAX_NAME_UTF16_UNITS);
        assert!(!compiled.matches("x", &mut scratch));
        assert_eq!(scratch, [u16::from(b'x')]);
        assert!(compiled.matches("x.txt", &mut scratch));
        assert_eq!(scratch.capacity(), capacity);
    }
}

#[test]
fn normalized_path_reuses_cached_parent_entries() {
    let fixture = Fixture::new();
    let alpha = fixture.fs.pool.create_dir("alpha", 0).unwrap();
    let beta = fixture.fs.pool.create_dir("alpha/beta", 0).unwrap();
    let file = fixture
        .fs
        .pool
        .create_file("alpha/beta/file.txt", 0)
        .unwrap();

    let expected = "\\alpha\\beta\\file.txt";
    assert_eq!(fixture.fs.normalized_path(&file).unwrap(), expected);
    let cache = fixture.fs.dentries.lock().unwrap();
    let cached_entries = cache.entries.len();
    assert!(cache.entries.contains_key(&alpha.id));
    assert!(cache.entries.contains_key(&beta.id));
    drop(cache);

    // A second walk should use the generation's cached parent dentries without another core lookup.
    let mut stat_calls = 0;
    assert_eq!(
        fixture
            .fs
            .normalized_path_with(&file, |id| {
                stat_calls += 1;
                fixture.fs.pool.stat_id(id).map_err(pool_error)
            })
            .unwrap(),
        expected
    );
    assert_eq!(stat_calls, 0);
    assert_eq!(
        fixture.fs.dentries.lock().unwrap().entries.len(),
        cached_entries
    );

    fixture.shutdown();
}

#[test]
fn sparse_control_sets_attributes_and_zeroes_only_the_requested_range() {
    let fixture = Fixture::new();
    crate::check_winfsp().unwrap();
    let entry = fixture.fs.pool.create_file("range.bin", 0).unwrap();
    let stripe = fixture.fs.pool.metadata().stripe_size;
    let original = vec![0xa7; stripe + 32];
    fixture.fs.pool.write_at(entry.id, 0, &original).unwrap();
    let context = FileContext {
        file_id: entry.id,
        is_dir: false,
        access: FILE_WRITE_DATA,
        dirty_handle: AtomicBool::new(false),
        closed_noted: AtomicBool::new(false),
        dir_buffer: DirBuffer::new(),
        dir_snapshot: Mutex::default(),
        reservation_gen: AtomicU64::new(0),
        space_reservation: Mutex::default(),
    };

    assert_eq!(
        fixture
            .fs
            .control(&context, IOCTL_USBPOOL_SET_SPARSE, &[], &mut [])
            .unwrap(),
        0
    );
    assert_ne!(
        fixture.fs.pool.stat_id(entry.id).unwrap().attributes & FILE_ATTRIBUTE_SPARSE_FILE,
        0
    );
    assert_eq!(
        fixture
            .fs
            .control(&context, IOCTL_USBPOOL_SET_SPARSE, &[0], &mut [])
            .unwrap(),
        0
    );
    assert_eq!(
        fixture.fs.pool.stat_id(entry.id).unwrap().attributes & FILE_ATTRIBUTE_SPARSE_FILE,
        0
    );

    let start = stripe - 7;
    let end = stripe + 9;
    let mut range = Vec::with_capacity(16);
    range.extend_from_slice(&(start as i64).to_le_bytes());
    range.extend_from_slice(&(end as i64).to_le_bytes());
    assert_eq!(
        fixture
            .fs
            .control(&context, IOCTL_USBPOOL_SET_ZERO_DATA, &range, &mut [])
            .unwrap(),
        0
    );

    let mut actual = vec![0; original.len()];
    assert_eq!(
        fixture.fs.pool.read_at(entry.id, 0, &mut actual).unwrap(),
        actual.len()
    );
    assert_eq!(&actual[..start], &original[..start]);
    assert!(actual[start..end].iter().all(|byte| *byte == 0));
    assert_eq!(&actual[end..], &original[end..]);
    assert!(context.dirty_handle.load(Ordering::Relaxed));

    fixture.shutdown();
}

#[test]
fn concurrent_writes_on_same_handle_commit_space_reservation() {
    crate::check_winfsp().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("member0"), dir.path().join("member1")];
    let meta = dir.path().join("meta");
    usbpool_core::PoolEngine::init(
        &roots,
        usbpool_core::PoolInitOptions {
            meta_dir: Some(meta),
            stripe_size: 262_144,
            member_quota_bytes: Some(2 * usbpool_core::v6::SLAB_DISK_BYTES),
            reserve_percent: 0,
            cache_mode: usbpool_core::CacheMode::WriteThrough,
            compression: usbpool_core::CompressionCodec::None,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = Arc::new(
        usbpool_core::PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                device_identity_overrides: roots
                    .iter()
                    .enumerate()
                    .map(|(index, root)| {
                        (
                            root.clone(),
                            usbpool_core::MemberDeviceIdentity {
                                volume_id: Some(format!("reservation-volume-{index}")),
                                physical_disk_id: Some(index as u32),
                                transport: usbpool_core::device_id::StorageTransport::NonUsb,
                            },
                        )
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let fs = UsbPoolFs::new(Arc::clone(&pool), None).unwrap();
    let entry = pool.create_file("concurrent.bin", 0).unwrap();
    let context = clean_file_context(entry.id);
    let stripe = pool.metadata().stripe_size;
    let total = (stripe * 4) as u64;
    let mut info = FileInfo::default();
    fs.set_file_size(&context, total, true, &mut info).unwrap();
    assert!(context.space_reservation.lock().unwrap().is_some());

    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4usize)
            .map(|idx| {
                let fs = &fs;
                let context = &context;
                scope.spawn(move || {
                    let data = vec![(idx as u8) + 0x20; stripe];
                    let mut write_info = FileInfo::default();
                    let written = fs
                        .write(
                            context,
                            &data,
                            (idx * stripe) as u64,
                            false,
                            false,
                            &mut write_info,
                        )
                        .unwrap();
                    assert_eq!(written as usize, stripe);
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    });

    fs.flush(Some(&context), &mut info).unwrap();
    assert!(context.space_reservation.lock().unwrap().is_none());
    let mut actual = vec![0u8; total as usize];
    assert_eq!(
        pool.read_at(entry.id, 0, &mut actual).unwrap(),
        actual.len()
    );
    for idx in 0..4usize {
        assert!(actual[idx * stripe..(idx + 1) * stripe]
            .iter()
            .all(|&b| b == (idx as u8) + 0x20));
    }
    fs.close(context);
    pool.shutdown().unwrap();
}
