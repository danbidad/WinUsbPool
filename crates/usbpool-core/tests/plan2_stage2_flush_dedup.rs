use std::fs;
use std::path::{Path, PathBuf};
use std::thread;

use rusqlite::Connection;
use usbpool_core::{rebuild_meta_from_members, CacheMode, PoolEngine, PoolInitOptions, RaidMode};

const STRIPE: usize = 4096;

struct Fixture {
    temp: tempfile::TempDir,
    roots: [PathBuf; 2],
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let meta = temp.path().join("meta");
        let roots = ["member-0", "member-1"].map(|name| temp.path().join(name));
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid0,
                cache_mode: CacheMode::WriteThrough,
                payload_mask: false,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { temp, roots, meta }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn counters(&self) -> (u64, u64) {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        db.query_row(
            "SELECT generation, next_write_gen FROM meta_state CROSS JOIN pack_state",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    }

    fn log_sizes(&self) -> [Vec<(String, u64)>; 2] {
        self.roots.each_ref().map(|root| {
            let mut files: Vec<_> = fs::read_dir(root.join("data"))
                .unwrap()
                .map(|entry| entry.unwrap())
                .filter_map(|entry| {
                    let name = entry.file_name().into_string().unwrap();
                    (name.starts_with("file_meta") && name.ends_with(".log"))
                        .then(|| (name, entry.metadata().unwrap().len()))
                })
                .collect();
            files.sort_unstable();
            files
        })
    }
}

fn log(root: &Path) -> PathBuf {
    root.join("data/file_meta.log")
}

fn write_file(pool: &PoolEngine, name: &str) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, &[51; STRIPE]).unwrap(), STRIPE);
    id
}

fn frame_generations(mut bytes: &[u8]) -> Vec<u64> {
    let mut generations = Vec::new();
    while !bytes.is_empty() {
        assert_eq!(&bytes[..8], b"USBFREC1");
        let len = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
        generations.push(u64::from_le_bytes(bytes[16..24].try_into().unwrap()));
        bytes = &bytes[28 + len..];
    }
    assert!(generations.windows(2).all(|pair| pair[0] < pair[1]));
    generations
}

#[test]
fn a_thousand_clean_flushes_add_no_bytes_segments_or_generations() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = write_file(&pool, "dedup.bin");
    let before_first = fixture.counters();
    pool.flush_file(id).unwrap();
    let counters = fixture.counters();
    assert_eq!(counters.1, before_first.1 + 1);
    let logs = fixture.log_sizes();
    assert!(logs.iter().all(|files| files.len() == 1 && files[0].1 > 0));

    let started = std::time::Instant::now();
    for _ in 0..1_000 {
        pool.flush_file(id).unwrap();
    }
    eprintln!("1000 clean flushes in {:?}", started.elapsed());
    assert_eq!(fixture.log_sizes(), logs);
    assert_eq!(fixture.counters(), counters);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn a_failed_replica_is_retried_alone_at_a_new_generation() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = write_file(&pool, "repair.bin");
    let healthy = log(&fixture.roots[0]);
    let failed = log(&fixture.roots[1]);
    let parked = failed.with_extension("parked");
    let initial = fs::read(&failed).unwrap();
    fs::rename(&failed, &parked).unwrap();
    fs::create_dir(&failed).unwrap();

    let before = fixture.counters().1;
    assert!(pool.flush_file(id).is_err());
    assert!(!pool.is_faulted());
    let primary = fs::read(&healthy).unwrap();
    assert_eq!(frame_generations(&primary).last(), Some(&before));
    assert_eq!(fs::read(&parked).unwrap(), initial);

    fs::remove_dir(&failed).unwrap();
    fs::rename(&parked, &failed).unwrap();
    // Place a newer record on both members before retrying the missing copy.
    let other = pool.create_file("interleaved.bin", 0).unwrap().id;
    pool.flush_file(other).unwrap();
    let next = fixture.counters().1;
    assert!(next > before + 1);
    let primary = fs::read(&healthy).unwrap();
    let secondary = fs::read(&failed).unwrap();
    pool.flush_file(id).unwrap();
    assert_eq!(fs::read(&healthy).unwrap(), primary);
    let repaired = fs::read(&failed).unwrap();
    assert!(repaired.starts_with(&secondary));
    assert_eq!(frame_generations(&repaired).last(), Some(&next));
    assert_eq!(fixture.counters().1, next + 1);

    let logs = fixture.log_sizes();
    let counters = fixture.counters();
    for _ in 0..10 {
        pool.flush_file(id).unwrap();
    }
    assert_eq!(fixture.log_sizes(), logs);
    assert_eq!(fixture.counters(), counters);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rename_and_data_mutations_invalidate_the_previous_flush() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = write_file(&pool, "old.bin");
    pool.flush_file(id).unwrap();
    pool.rename("old.bin", "new.bin", false).unwrap();
    let after_rename = fixture.counters().1;
    pool.flush_file(id).unwrap();
    assert_eq!(fixture.counters().1, after_rename + 1);
    for root in &fixture.roots {
        let data = fs::read(log(root)).unwrap();
        assert!(data.windows(7).any(|bytes| bytes == b"new.bin"));
        assert_eq!(frame_generations(&data).last(), Some(&after_rename));
    }

    let logs = fixture.log_sizes();
    for _ in 0..10 {
        pool.flush_file(id).unwrap();
    }
    assert_eq!(fixture.log_sizes(), logs);

    pool.write_at(id, STRIPE as u64, &[0; STRIPE]).unwrap();
    let before_growth_flush = fixture.counters().1;
    pool.flush_file(id).unwrap();
    assert_eq!(fixture.counters().1, before_growth_flush + 1);
    pool.set_file_size(id, STRIPE as u64).unwrap();
    let before_shrink_flush = fixture.counters().1;
    pool.flush_file(id).unwrap();
    assert_eq!(fixture.counters().1, before_shrink_flush + 1);
    pool.shutdown_with_mode(false).unwrap();

    let rebuilt = fixture.temp.path().join("rebuilt");
    rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
    let db = Connection::open(rebuilt.join("meta.db")).unwrap();
    let files: Vec<(u64, String, u64)> = db
        .prepare("SELECT id, name, size FROM nodes WHERE name IN ('new.bin', 'old.bin')")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(files, [(id, "new.bin".to_owned(), STRIPE as u64)]);
}

fn read_other_file(pool: &PoolEngine, id: u64) {
    assert_eq!(pool.stat_id(id).unwrap().size, STRIPE as u64);
    assert!(pool
        .list_dir("/")
        .unwrap()
        .iter()
        .any(|entry| entry.id == id));
    let mut bytes = [0; STRIPE];
    assert_eq!(pool.read_at(id, 0, &mut bytes).unwrap(), STRIPE);
    assert_eq!(bytes, [51; STRIPE]);
}

#[cfg(windows)]
#[test]
fn other_file_reads_complete_while_the_recovery_append_is_blocked() {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use std::ptr::null_mut;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    use windows_sys::Win32::Foundation::{ERROR_IO_INCOMPLETE, ERROR_IO_PENDING};
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;
    use windows_sys::Win32::System::Ioctl::FSCTL_REQUEST_BATCH_OPLOCK;
    use windows_sys::Win32::System::IO::{
        CancelIoEx, DeviceIoControl, GetOverlappedResult, OVERLAPPED,
    };

    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = write_file(&pool, "flushed.bin");
    let other = write_file(&pool, "other.bin");
    const TIMEOUT: Duration = Duration::from_secs(10);

    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_OVERLAPPED)
        .open(log(&fixture.roots[0]))
        .unwrap();
    let mut request = OVERLAPPED::default();
    let mut transferred = 0;
    let handle = file.as_raw_handle();
    // A batch oplock blocks the conflicting append open until this handle closes.
    let started = unsafe {
        DeviceIoControl(
            handle,
            FSCTL_REQUEST_BATCH_OPLOCK,
            null_mut(),
            0,
            null_mut(),
            0,
            &mut transferred,
            &mut request,
        )
    };
    assert_eq!(started, 0);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(ERROR_IO_PENDING as i32)
    );

    thread::scope(|scope| {
        let (flushed_tx, flushed_rx) = mpsc::channel();
        let pool = &pool;
        let flush = scope.spawn(move || flushed_tx.send(pool.flush_file(id)).unwrap());
        let deadline = Instant::now() + TIMEOUT;
        let break_result = loop {
            let broken = unsafe { GetOverlappedResult(handle, &request, &mut transferred, 0) };
            if broken != 0 {
                break Ok(());
            }
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(ERROR_IO_INCOMPLETE as i32)
                || Instant::now() >= deadline
            {
                unsafe {
                    CancelIoEx(handle, &request);
                    GetOverlappedResult(handle, &request, &mut transferred, 1);
                }
                break Err(error);
            }
            thread::sleep(Duration::from_millis(1));
        };
        let (read_tx, read_rx) = mpsc::channel();
        let read = scope.spawn(move || {
            read_other_file(pool, other);
            read_tx.send(()).unwrap();
        });
        let read_while_blocked = break_result
            .as_ref()
            .ok()
            .map(|()| read_rx.recv_timeout(TIMEOUT));
        let flush_while_blocked = flushed_rx.try_recv();
        drop(file);
        read.join().unwrap();
        flush.join().unwrap();
        break_result.unwrap();
        read_while_blocked.unwrap().unwrap();
        assert!(matches!(
            flush_while_blocked,
            Err(mpsc::TryRecvError::Empty)
        ));
        flushed_rx.recv_timeout(TIMEOUT).unwrap().unwrap();
    });
    pool.shutdown_with_mode(false).unwrap();
}

#[cfg(not(windows))]
#[test]
fn other_file_reads_complete_concurrently_with_flush() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = write_file(&pool, "flushed.bin");
    let other = write_file(&pool, "other.bin");
    let barrier = std::sync::Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            for _ in 0..100 {
                pool.flush_file(id).unwrap();
            }
        });
        barrier.wait();
        for _ in 0..100 {
            read_other_file(&pool, other);
        }
    });
    pool.shutdown_with_mode(false).unwrap();
}
