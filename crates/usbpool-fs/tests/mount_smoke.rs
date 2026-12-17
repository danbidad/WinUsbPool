#![cfg(windows)]

use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Write};
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use usbpool_core::io::shard_path;
use usbpool_core::mask::DOMAIN_TAIL;
use usbpool_core::{
    CacheMode, MemberTarget, PayloadMask, PoolEngine, PoolFormat, PoolInitOptions, PoolOpenOptions,
    RaidMode,
};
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
    let mut members: Vec<_> = (0..2)
        .map(|index| scratch.path().join(format!("member-{index}")))
        .collect();
    let meta = scratch.path().join("ssd-meta");
    let manifest = PoolEngine::init(
        &members,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let mask = PayloadMask::from_hex(manifest.payload_mask_key.as_deref().unwrap()).unwrap();
    assert!(meta.join("meta.db").is_file());
    for member in &members {
        assert!(!member.join("meta.db").try_exists().unwrap());
    }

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
    let small_id = pool.stat_path("/Source/Small.txt").unwrap().id;
    assert!(members
        .iter()
        .all(|member| shard_bytes(member, small_id) == 0));
    assert_eq!(read_tail(&meta, &mask, small_id), small);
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
    let big_id = pool.stat_path("/Source/big.bin").unwrap().id;
    mounted.unmount().unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert_stripe_backing(&members, big_id);

    let new_member = scratch.path().join("member-2");
    let new_id = PoolEngine::add_member(&meta, &members, &new_member, false).unwrap();
    assert_eq!(new_id, 2);
    members.push(new_member);
    // The local member directories share a volume, so they report equal usage.
    PoolEngine::rebalance(&meta, &members, |_| {}).unwrap();
    let removed = PoolEngine::remove_member(&meta, &members, MemberTarget::Id(0), |_| {}).unwrap();
    assert_eq!(removed.removed_member_id, 0);
    assert!(removed.moved_stripes > 0);
    let removed_root = members.remove(0);
    assert!(!removed_root.join("pool.json").try_exists().unwrap());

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

    // Opening an existing file for overwrite must truncate and discard the old tail.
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
    assert!(
        !tail_path(&meta, big_id).exists(),
        "normal drain should move the SSD tail into a USB pack"
    );
    assert_stripe_backing(&members, big_id);

    let (mounted, pool) = mount(&members, &drive);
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
    let fast_id = pool.stat_path("/Fast.bin").unwrap().id;
    mounted.unmount_with_mode(false).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert!(PoolEngine::inspect(&members).unwrap().pending_dirty_stripes > 0);
    for member in &members {
        assert!(!shard_path(member, fast_id).try_exists().unwrap());
    }

    let (mounted, _) = mount(&members, &drive);
    assert_eq!(fs::read(fast_path).unwrap(), fast_data);
    mounted.unmount_with_mode(true).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert_eq!(
        PoolEngine::inspect(&members).unwrap().pending_dirty_stripes,
        0
    );
    assert_stripe_backing(&members, fast_id);
    let (mounted, _) = mount(&members, &drive);
    assert_eq!(fs::read(root.join("Fast.bin")).unwrap(), fast_data);
    if std::env::var_os("USBPOOL_TEST_MOUNT_BENCH").as_deref() == Some("1".as_ref()) {
        measure_mounted_write(&root);
    }
    mounted.unmount_with_mode(false).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);

    let original_db = fs::read(meta.join("meta.db")).unwrap();
    let (mounted, pool) = mount_with_access(&members, &drive, true);
    assert!(pool.is_read_only());
    assert!(!pool.is_degraded());
    assert_eq!(fs::read(root.join("Fast.bin")).unwrap(), fast_data);
    let write_error = fs::write(root.join("blocked.bin"), b"blocked").unwrap_err();
    assert_eq!(write_error.raw_os_error(), Some(ERROR_WRITE_PROTECT as i32));
    drop(mounted);
    assert_eq!(logical_drives() & drive_bit(letter), 0);
    assert!(pool.stat_path("/Fast.bin").is_err());
    assert_eq!(fs::read(meta.join("meta.db")).unwrap(), original_db);
    scratch.close().unwrap();
}

#[test]
fn format_v5_mount_publishes_normal_writes_and_recovers_from_usb_only() {
    let _mount_slot = MOUNT_TEST.lock().unwrap_or_else(|error| error.into_inner());
    let scratch = tempfile::tempdir().unwrap();
    let members: Vec<_> = (0..3).map(|id| scratch.path().join(format!("member-{id}"))).collect();
    PoolEngine::init(&members, PoolInitOptions {
        format: PoolFormat::V5,
        raid_mode: RaidMode::Raid5,
        cache_mode: CacheMode::WriteBack,
        stripe_size: 4096,
        destage_grace_secs: 3600,
        reserve_percent: 0,
        meta_dir: Some(scratch.path().join("local")),
        allow_shared_device_for_test: true,
        ..PoolInitOptions::default()
    }).unwrap();
    let letter = (b'H'..=b'Z').rev()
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
    let before_write = pool.stats();
    file.write_all(&data).unwrap();
    file.sync_all().unwrap();
    let id = pool.stat_path("dir/source.bin").unwrap().id;
    assert!(pool.stats().pending_dirty_stripes > 0);
    pool.sync_usb(id).unwrap();
    let after_write = pool.stats();
    assert!(after_write.client_bytes_written - before_write.client_bytes_written >= data.len() as u64);
    assert!(
        after_write.disks.iter().map(|disk| disk.bytes_written).sum::<u64>()
            > before_write.disks.iter().map(|disk| disk.bytes_written).sum::<u64>()
    );
    drop(file);
    fs::write(&target, b"old target").unwrap();
    fs::rename(&first, &target).unwrap();
    assert_eq!(fs::read(&target).unwrap(), data);
    #[repr(align(4096))]
    struct Aligned([u8; 8192]);
    let mut buffer = Aligned([0; 8192]);
    let before_read = pool.stats().client_bytes_read;
    OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_NO_BUFFERING)
        .open(&target)
        .unwrap()
        .read_exact(&mut buffer.0)
        .unwrap();
    assert_eq!(&buffer.0[..], &data[..buffer.0.len()]);
    assert!(pool.stats().client_bytes_read - before_read >= buffer.0.len() as u64);
    let deleted = root.join("dir/deleted.bin");
    fs::write(&deleted, b"discarded").unwrap();
    fs::remove_file(&deleted).unwrap();
    assert!(!deleted.exists());
    mounted.unmount().unwrap();
    drop(pool);
    let restored = PoolEngine::open_with_options(&members[1..], PoolOpenOptions {
        meta_dir_override: Some(scratch.path().join("usb-only")),
        ..PoolOpenOptions::default()
    }.with_read_only(true)).unwrap();
    assert_eq!(restored.list_dir("dir").unwrap().len(), 1);
    let mut read = vec![0; data.len()];
    assert_eq!(restored.read_at(id, 0, &mut read).unwrap(), data.len());
    assert_eq!(read, data);
}

fn verify_storage(members: &[PathBuf], drive: &str, root: &Path, letter: u8) {
    let text = b"usbpool compression works across stripes\r\n".repeat(55_000);
    let zeros = vec![0; 1024 * 1024];
    let database: Vec<_> = (0_u32..(512 * 1024 + 123))
        .map(|index| (index.wrapping_mul(2_654_435_761) >> 19) as u8)
        .collect();
    let files = [
        ("pattern.txt", text.as_slice()),
        ("zeros.bin", zeros.as_slice()),
        ("app.sqlite", database.as_slice()),
    ];

    let (mounted, pool) = mount(members, drive);
    for (name, data) in files {
        fs::write(root.join(name), data).unwrap();
    }
    let db_id = pool.stat_path("/app.sqlite").unwrap().id;
    mounted.unmount_with_mode(true).unwrap();
    assert_eq!(logical_drives() & drive_bit(letter), 0);

    let info = PoolEngine::inspect(members).unwrap();
    assert!(
        info.physical_usb_bytes < info.logical_usb_bytes / 2,
        "{info:?}"
    );
    assert!(info.zero_stripes_skipped >= 4, "{info:?}");
    assert!(info.hot_files_count >= 1, "{info:?}");
    assert_eq!(info.hot_tier_bytes, database.len() as u64);
    for member in members {
        assert_eq!(shard_bytes(member, db_id), 0);
    }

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

fn measure_mounted_write(root: &Path) {
    const BLOCK: usize = 64 * 1024;
    const BLOCKS: usize = 1024;
    #[repr(align(4096))]
    struct Aligned([u8; BLOCK]);

    let path = root.join("benchmark.bin");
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
    file.sync_all().unwrap();
    drop(file);
    let rate = 64.0 / start.elapsed().as_secs_f64();
    println!("WinFsp 64 MiB / 64 KiB, including flush and close: {rate:.2} MiB/s");
    let mut file = File::open(&path).unwrap();
    assert_eq!(file.metadata().unwrap().len(), (BLOCK * BLOCKS) as u64);
    for index in 0..BLOCKS {
        file.read_exact(&mut data.0).unwrap();
        assert_eq!(&data.0[..size_of::<usize>()], &index.to_le_bytes());
        assert!(data.0[size_of::<usize>()..]
            .iter()
            .all(|&byte| byte == 0x5a));
    }
    drop(file);
    fs::remove_file(path).unwrap();
    assert!(rate >= 150.0, "WinFsp write throughput below 150 MiB/s");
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
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            }
            .with_read_only(read_only),
        )
        .unwrap(),
    );
    let mounted = MountedPool::mount(
        Arc::clone(&pool),
        MountOptions {
            mount_point: drive.into(),
            volume_label: Some("USB Pool Test".into()),
            debug: false,
            network_mode: false,
        },
    )
    .unwrap_or_else(|error| panic!("mount {drive}: {error:?}"));
    (mounted, pool)
}

fn assert_stripe_backing(members: &[PathBuf], id: u64) {
    let stored: u64 = members.iter().map(|member| shard_bytes(member, id)).sum();
    assert!(stored > 0, "expected USB backing for file {id}");
}

fn shard_bytes(member: &Path, id: u64) -> u64 {
    match fs::metadata(shard_path(member, id)) {
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("cannot inspect shard for file {id}: {error}"),
    }
}

fn read_tail(meta: &Path, mask: &PayloadMask, id: u64) -> Vec<u8> {
    let mut data = fs::read(tail_path(meta, id)).unwrap();
    mask.apply(DOMAIN_TAIL, id, 0, 0, &mut data);
    data
}

fn tail_path(meta: &Path, id: u64) -> PathBuf {
    meta.join(format!("tails/{:02x}/{id:016x}.tail", id & 0xff))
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
