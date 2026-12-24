#![cfg(windows)]

use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Write};
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use usbpool_core::v6::pool::{
    diagnostic_snapshot,
    diagnostics::{self, TimingRow},
};
use usbpool_core::{CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode};
use usbpool_fs::{MountOptions, MountedPool};
use windows_sys::Win32::Foundation::ERROR_WRITE_PROTECT;
use windows_sys::Win32::Storage::FileSystem::{GetLogicalDrives, FILE_FLAG_NO_BUFFERING};

static MOUNT_TEST: Mutex<()> = Mutex::new(());

#[test]
fn mount_and_remount_a_real_drive() {
    let _mount_slot = MOUNT_TEST.lock().unwrap_or_else(|error| error.into_inner());
    let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
    fs::create_dir_all(&target).unwrap();
    let scratch = tempfile::tempdir_in(target).unwrap();
    let members: Vec<_> = (0..2)
        .map(|index| scratch.path().join(format!("member-{index}")))
        .collect();
    let meta = scratch.path().join("ssd-meta");
    PoolEngine::init(
        &members,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let index = meta.join("meta_core.db");
    assert!(index.is_file());

    let letter = (b'H'..=b'Z')
        .rev()
        .find(|&letter| logical_drives() & drive_bit(letter) == 0)
        .expect("no free drive letter from H: through Z:");
    let drive = format!("{}:", char::from(letter));
    let root = PathBuf::from(format!("{drive}\\"));
    verify_storage(&members, &drive, &root, letter);
    let (mounted, pool) = mount(&members, &drive);

    let src = root.join("Source");
    let dst = root.join("Destination");
    fs::create_dir(&src).unwrap();
    fs::create_dir(&dst).unwrap();
    let recreated = src.join("Recreated");
    fs::create_dir(&recreated).unwrap();
    fs::write(recreated.join("before.txt"), b"before").unwrap();
    assert_eq!(names(&recreated), ["before.txt"]);
    fs::remove_file(recreated.join("before.txt")).unwrap();
    fs::remove_dir(&recreated).unwrap();
    let recreated = src.join("reCREATED");
    fs::create_dir(&recreated).unwrap();
    fs::write(recreated.join("after.txt"), b"after").unwrap();
    assert_eq!(names(&recreated), ["after.txt"]);
    fs::remove_file(recreated.join("after.txt")).unwrap();
    fs::remove_dir(&recreated).unwrap();

    let small = b"usbpool smoke test";
    let mut small_file = File::create(src.join("Small.txt")).unwrap();
    small_file.write_all(small).unwrap();
    small_file.sync_all().unwrap();
    assert_eq!(pool.stats().staged_bytes, 0);
    drop(small_file);
    assert_eq!(fs::read(src.join("small.TXT")).unwrap(), small);

    let big: Vec<_> = (0_u32..(2 * 1024 * 1024 + 237))
        .map(|index| (index.wrapping_mul(2_654_435_761) >> 21) as u8)
        .collect();
    let big_path = src.join("big.bin");
    let mut file = File::create(&big_path).unwrap();
    file.write_all(&big).unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert_eq!(fs::read(&big_path).unwrap(), big);
    mounted.unmount_with_mode(true).unwrap();
    drop(pool);
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert_eq!(
        PoolEngine::inspect(&members)
            .unwrap()
            .dirty_write_intent_rows,
        0
    );

    let (mounted, _) = mount(&members, &drive);
    assert_eq!(fs::read(&big_path).unwrap(), big);
    assert_eq!(fs::read(src.join("Small.txt")).unwrap(), small);
    let copy = dst.join("copy.bin");
    assert_eq!(fs::copy(&big_path, &copy).unwrap(), big.len() as u64);
    assert_eq!(fs::read(&copy).unwrap(), big);
    fs::remove_file(copy).unwrap();

    let moved = dst.join("moved.txt");
    fs::rename(src.join("Small.txt"), &moved).unwrap();
    assert!(!src.join("Small.txt").exists());
    let replacement = dst.join("replacement.txt");
    fs::write(&replacement, b"obsolete contents").unwrap();
    fs::rename(&moved, &replacement).unwrap();
    assert!(!moved.exists());
    assert_eq!(fs::read(&replacement).unwrap(), small);

    // Opening an existing file for overwrite must truncate the old contents.
    fs::write(&replacement, b"new").unwrap();
    let mut file = OpenOptions::new().append(true).open(&replacement).unwrap();
    file.write_all(b" data").unwrap();
    drop(file);
    assert_eq!(fs::read(&replacement).unwrap(), b"new data");

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&big_path)
        .unwrap();
    let short = 333_333;
    let extended = 900_000;
    file.set_len(short as u64).unwrap();
    assert_eq!(file.metadata().unwrap().len(), short as u64);
    file.set_len(extended as u64).unwrap();
    let modified = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    file.set_times(FileTimes::new().set_modified(modified))
        .unwrap();
    assert_eq!(file.metadata().unwrap().modified().unwrap(), modified);
    let mut expected = big[..short].to_vec();
    expected.resize(extended, 0);
    let mut actual = Vec::new();
    file.read_to_end(&mut actual).unwrap();
    assert_eq!(actual, expected);
    drop(file);

    assert_eq!(names(&root), ["Destination", "Source"]);
    assert_eq!(names(&src), ["big.bin"]);
    assert_eq!(names(&dst), ["replacement.txt"]);
    let error = fs::remove_dir(&dst).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::DirectoryNotEmpty);
    fs::remove_file(&replacement).unwrap();
    fs::remove_dir(&dst).unwrap();
    fs::rename(&src, root.join("Renamed")).unwrap();
    assert_eq!(names(&root), ["Renamed"]);

    mounted.unmount_with_mode(true).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert_eq!(
        PoolEngine::inspect(&members)
            .unwrap()
            .dirty_write_intent_rows,
        0
    );

    let (mounted, _) = mount(&members, &drive);
    let persisted = root.join("Renamed").join("big.bin");
    assert_eq!(names(&root), ["Renamed"]);
    assert_eq!(names(&root.join("Renamed")), ["big.bin"]);
    assert_eq!(fs::read(&persisted).unwrap(), expected);
    assert_eq!(
        fs::metadata(persisted).unwrap().modified().unwrap(),
        modified
    );
    let fast_data: Vec<_> = (0_u32..(1024 * 1024 + 123))
        .map(|index| (index.wrapping_mul(2_654_435_761) >> 19) as u8)
        .collect();
    let fast_path = root.join("Fast.bin");
    let mut file = File::create(&fast_path).unwrap();
    file.write_all(&fast_data).unwrap();
    file.sync_all().unwrap();
    drop(file);
    mounted.unmount_with_mode(false).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);

    let (mounted, _) = mount(&members, &drive);
    assert_eq!(fs::read(fast_path).unwrap(), fast_data);
    mounted.unmount_with_mode(true).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert_eq!(
        PoolEngine::inspect(&members)
            .unwrap()
            .dirty_write_intent_rows,
        0
    );
    let (mounted, pool) = mount(&members, &drive);
    assert_eq!(fs::read(root.join("Fast.bin")).unwrap(), fast_data);
    let bench_mode = std::env::var("USBPOOL_TEST_MOUNT_BENCH");
    if matches!(bench_mode.as_deref(), Ok("1" | "timing")) {
        let trace = bench_mode.as_deref() == Ok("timing");
        diagnostics::set_enabled(trace);
        let before_fs = mounted.timing_snapshot();
        let before_core = core_timings(&pool);
        let rate = measure_mounted_write(&root, trace);
        if trace {
            print_timings("WinFsp", &before_fs, mounted.timing_snapshot());
            print_timings("mounted Core", &before_core, core_timings(&pool));
            measure_core_write(&pool);
            diagnostics::set_enabled(false);
        }
        verify_mounted_write(&root);
        assert!(rate >= 150.0, "WinFsp write throughput below 150 MiB/s");
    }
    mounted.unmount_with_mode(false).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);

    let original_db = fs::read(&index).unwrap();
    let (mounted, pool) = mount_with_access(&members, &drive, true);
    assert!(pool.is_read_only());
    assert!(!pool.is_degraded());
    assert_eq!(fs::read(root.join("Fast.bin")).unwrap(), fast_data);
    let write_error = fs::write(root.join("blocked.bin"), b"blocked").unwrap_err();
    assert_eq!(write_error.raw_os_error(), Some(ERROR_WRITE_PROTECT as i32));
    assert_eq!(
        pool.stat_path("/Fast.bin").unwrap().size,
        fast_data.len() as u64
    );
    drop(mounted);
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert_eq!(fs::read(&index).unwrap(), original_db);
    scratch.close().unwrap();
}

#[test]
fn mount_publishes_writes_and_restores_a_writable_degraded_pool() {
    let _mount_slot = MOUNT_TEST.lock().unwrap_or_else(|error| error.into_inner());
    let scratch = tempfile::tempdir().unwrap();
    let members: Vec<_> = (0..3)
        .map(|id| scratch.path().join(format!("member-{id}")))
        .collect();
    PoolEngine::init(
        &members,
        PoolInitOptions {
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteBack,
            stripe_size: 262_144,
            reserve_percent: 0,
            meta_dir: Some(scratch.path().join("local")),
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let letter = (b'H'..=b'Z')
        .rev()
        .find(|&letter| logical_drives() & drive_bit(letter) == 0)
        .expect("no free drive letter from H: through Z:");
    let drive = format!("{}:", char::from(letter));
    let root = PathBuf::from(format!("{drive}\\"));
    let (mounted, pool) = mount(&members, &drive);
    fs::create_dir(root.join("dir")).unwrap();
    let first = root.join("dir/source.bin");
    let target = root.join("dir/published.bin");
    let data: Vec<_> = (0..8303).map(|index| (index % 253) as u8).collect();
    let mut file = File::create(&first).unwrap();
    file.write_all(&data).unwrap();
    file.sync_all().unwrap();
    let id = pool.stat_path("dir/source.bin").unwrap().id;
    assert_eq!(pool.stats().staged_bytes, 0);
    drop(file);
    fs::write(&target, b"old target").unwrap();
    fs::rename(&first, &target).unwrap();
    assert_eq!(fs::read(&target).unwrap(), data);
    #[repr(align(4096))]
    struct Aligned([u8; 8192]);
    let mut buffer = Aligned([0; 8192]);
    OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_NO_BUFFERING)
        .open(&target)
        .unwrap()
        .read_exact(&mut buffer.0)
        .unwrap();
    assert_eq!(&buffer.0[..], &data[..buffer.0.len()]);
    let deleted = root.join("dir/deleted.bin");
    fs::write(&deleted, b"discarded").unwrap();
    fs::remove_file(&deleted).unwrap();
    assert!(!deleted.exists());
    let report = mounted
        .unmount_with_options(usbpool_core::ShutdownOptions {
            drain: true,
            backup_snapshot: true,
        })
        .unwrap();
    assert_eq!(report.pending_stage_bytes, 0);
    assert!(report.snapshot_backed_up);
    assert!(report.local_synced);
    drop(pool);
    let restored = PoolEngine::open_degraded(
        &members[1..],
        PoolOpenOptions {
            meta_dir_override: Some(scratch.path().join("usb-only")),
            ..fixture_open_options(&members)
        },
    )
    .unwrap();
    assert_eq!(restored.list_dir("dir").unwrap().len(), 1);
    let mut read = vec![0; data.len()];
    assert_eq!(restored.read_at(id, 0, &mut read).unwrap(), data.len());
    assert_eq!(read, data);

    let restored = Arc::new(restored);
    assert!(restored.is_degraded());
    assert!(!restored.is_read_only());
    assert_eq!(restored.missing_members(), vec![0]);
    let mounted = mount_engine(&restored, &drive);
    let degraded = root.join("dir/degraded.bin");
    let mut file = File::create(&degraded).unwrap();
    file.write_all(b"written while degraded").unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert_eq!(fs::read(degraded).unwrap(), b"written while degraded");
    mounted.unmount_with_mode(false).unwrap();
}

fn verify_storage(members: &[PathBuf], drive: &str, root: &Path, letter: u8) {
    let text = b"usbpool writes across stripes\r\n".repeat(55_000);
    let zeros = vec![0; 1024 * 1024];
    let database: Vec<_> = (0_u32..(512 * 1024 + 123))
        .map(|index| (index.wrapping_mul(2_654_435_761) >> 19) as u8)
        .collect();
    let files = [
        ("pattern.txt", text.as_slice()),
        ("zeros.bin", zeros.as_slice()),
        ("app.sqlite", database.as_slice()),
    ];

    let (mounted, _) = mount(members, drive);
    for (name, data) in files {
        fs::write(root.join(name), data).unwrap();
    }
    mounted.unmount_with_mode(true).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);

    let (mounted, _) = mount(members, drive);
    for (name, data) in files {
        let path = root.join(name);
        assert!(
            fs::read(&path).unwrap() == data,
            "{name} differed after remount"
        );
        fs::remove_file(path).unwrap();
    }
    mounted.unmount_with_mode(true).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);
}

const BLOCK: usize = 64 * 1024;
const BLOCKS: usize = 1024;
const BENCHMARK_FILE: &str = "benchmark.bin";

fn measure_mounted_write(root: &Path, trace: bool) -> f64 {
    #[repr(align(4096))]
    struct Aligned([u8; BLOCK]);

    let path = root.join(BENCHMARK_FILE);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(FILE_FLAG_NO_BUFFERING)
        .open(&path)
        .unwrap();
    let mut data = Aligned([0x5a; BLOCK]);
    let start = Instant::now();
    for index in 0..BLOCKS {
        data.0[..size_of::<usize>()].copy_from_slice(&index.to_le_bytes());
        file.write_all(&data.0).unwrap();
    }
    let write_done = trace.then(Instant::now);
    file.sync_all().unwrap();
    let flush_done = trace.then(Instant::now);
    drop(file);
    let end = Instant::now();
    let rate = 64.0 / (end - start).as_secs_f64();
    println!("WinFsp 64 MiB / 64 KiB, including flush and close: {rate:.2} MiB/s");
    if let (Some(write_done), Some(flush_done)) = (write_done, flush_done) {
        print_write_phases("WinFsp", start, write_done, flush_done, end);
    }
    rate
}

fn verify_mounted_write(root: &Path) {
    let path = root.join(BENCHMARK_FILE);
    let mut file = File::open(&path).unwrap();
    let mut data = vec![0; BLOCK];
    assert_eq!(file.metadata().unwrap().len(), (BLOCK * BLOCKS) as u64);
    for index in 0..BLOCKS {
        file.read_exact(&mut data).unwrap();
        assert_eq!(&data[..size_of::<usize>()], &index.to_le_bytes());
        assert!(data[size_of::<usize>()..].iter().all(|&byte| byte == 0x5a));
    }
    drop(file);
    fs::remove_file(path).unwrap();
}

fn measure_core_write(pool: &PoolEngine) {
    let path = "/benchmark-core.bin";
    let file = pool.create_file_opened(path, 0).unwrap().id;
    let mut data = vec![0x5a; BLOCK];
    let before = core_timings(pool);
    let start = Instant::now();
    for index in 0..BLOCKS {
        data[..size_of::<usize>()].copy_from_slice(&index.to_le_bytes());
        assert_eq!(
            pool.write_at(file, (index * BLOCK) as u64, &data).unwrap(),
            BLOCK
        );
    }
    let write_done = Instant::now();
    pool.flush_file(file).unwrap();
    let flush_done = Instant::now();
    pool.note_file_closed(file);
    let end = Instant::now();
    let rate = 64.0 / (end - start).as_secs_f64();
    println!("Core 64 MiB / 64 KiB, including flush and close: {rate:.2} MiB/s");
    print_write_phases("Core", start, write_done, flush_done, end);
    print_timings("direct Core", &before, core_timings(pool));
    assert_eq!(pool.stat_id(file).unwrap().size, (BLOCK * BLOCKS) as u64);
    for index in 0..BLOCKS {
        assert_eq!(
            pool.read_at(file, (index * BLOCK) as u64, &mut data)
                .unwrap(),
            BLOCK
        );
        assert_eq!(&data[..size_of::<usize>()], &index.to_le_bytes());
        assert!(data[size_of::<usize>()..].iter().all(|&byte| byte == 0x5a));
    }
    pool.delete_path(path).unwrap();
}

fn print_write_phases(label: &str, start: Instant, write: Instant, flush: Instant, end: Instant) {
    let ms = |duration: Duration| duration.as_secs_f64() * 1000.0;
    println!(
        "{label} phases: write {:.2} ms, flush {:.2} ms, close {:.2} ms",
        ms(write - start),
        ms(flush - write),
        ms(end - flush)
    );
}

fn core_timings(pool: &PoolEngine) -> Vec<TimingRow> {
    let metadata = pool.metadata();
    diagnostic_snapshot(&metadata.pool_id, &metadata.meta_dir)
        .unwrap()
        .map_or_else(Vec::new, |snapshot| snapshot.operations)
}

fn print_timings(label: &str, before: &[TimingRow], after: Vec<TimingRow>) {
    for row in after {
        let previous = before.iter().find(|sample| {
            sample.operation == row.operation && sample.drain_reason == row.drain_reason
        });
        let count = row.count - previous.map_or(0, |sample| sample.count);
        if count != 0 {
            let ms = (row.total_us - previous.map_or(0.0, |sample| sample.total_us)) / 1000.0;
            println!(
                "{label} {} {:?}: {count} calls, {ms:.2} ms total",
                row.operation, row.drain_reason
            );
        }
    }
}

fn mount(members: &[PathBuf], drive: &str) -> (MountedPool, Arc<PoolEngine>) {
    mount_with_access(members, drive, false)
}

fn mount_with_access(
    members: &[PathBuf],
    drive: &str,
    read_only: bool,
) -> (MountedPool, Arc<PoolEngine>) {
    let pool = Arc::new(
        PoolEngine::open_with_options(
            members,
            fixture_open_options(members).with_read_only(read_only),
        )
        .unwrap(),
    );
    (mount_engine(&pool, drive), pool)
}

fn fixture_open_options(members: &[PathBuf]) -> PoolOpenOptions {
    PoolOpenOptions {
        device_identity_overrides: members
            .iter()
            .enumerate()
            .map(|(id, root)| {
                (
                    root.clone(),
                    usbpool_core::MemberDeviceIdentity {
                        volume_id: Some(format!("mount-volume-{id}")),
                        physical_disk_id: Some(id as u32),
                        transport: usbpool_core::device_id::StorageTransport::Usb {
                            device_id: format!("mount-usb-{id}"),
                            hub_id: format!("mount-hub-{id}"),
                        },
                    },
                )
            })
            .collect(),
        ..Default::default()
    }
}

fn mount_engine(pool: &Arc<PoolEngine>, drive: &str) -> MountedPool {
    MountedPool::mount(
        Arc::clone(pool),
        MountOptions {
            mount_point: drive.into(),
            volume_label: Some("USB Pool Test".into()),
            debug: false,
            network_mode: false,
        },
    )
    .unwrap_or_else(|error| panic!("mount {drive}: {error:?}"))
}

fn logical_drives() -> u32 {
    // GetLogicalDrives has no input pointers or arguments.
    let drives = unsafe { GetLogicalDrives() };
    assert_ne!(drives, 0, "{}", std::io::Error::last_os_error());
    drives
}

fn drive_bit(letter: u8) -> u32 {
    1 << (letter - b'A')
}

fn names(path: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}
