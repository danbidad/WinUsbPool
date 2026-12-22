use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use usbpool_core::{CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions};
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    FILE_FLAG_NO_BUFFERING, FILE_FLAG_SEQUENTIAL_SCAN, FILE_FLAG_WRITE_THROUGH,
};

use crate::format::{compression_label, print_stats, MIB};
use crate::{mib, Result};

const ALIGNMENT: usize = 4096;

#[derive(Clone, Copy, clap::ValueEnum)]
pub(crate) enum Suite {
    All,
    Seq,
    #[value(name = "rand4k")]
    Rand4k,
    Small,
    Sustained,
}

pub(crate) fn run_suite(
    dir: &Path,
    suite: Suite,
    size_mb: u64,
    block: usize,
    small_files: usize,
) -> Result<()> {
    static NEXT_RUN: AtomicU64 = AtomicU64::new(0);
    let mut scratch = Scratch::default();
    let root = loop {
        let id = NEXT_RUN.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!(".usbpool-bench-{}-{id}", std::process::id()));
        match scratch.create(path) {
            Ok(root) => break root,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    };
    if matches!(suite, Suite::Small) {
        small_file_workload(&root, small_files)?;
    } else {
        let size = mib(size_mb)?;
        if size > i64::MAX as u64 {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "file size is too large").into(),
            );
        }
        if matches!(suite, Suite::All | Suite::Seq) {
            sequential_workload(&root.join("seq.bin"), size, block, false)?;
        }
        if matches!(suite, Suite::All | Suite::Rand4k) {
            random_workload(&root.join("rand4k.bin"), size)?;
        }
        if matches!(suite, Suite::All) {
            small_file_workload(&root, small_files)?;
        }
        if matches!(suite, Suite::All | Suite::Sustained) {
            sequential_workload(&root.join("sustained.bin"), size, block, true)?;
        }
    }
    scratch.clean()?;
    Ok(())
}

fn sequential_workload(path: &Path, size: u64, block: usize, sustained: bool) -> Result<()> {
    if block == 0 {
        return Err(
            io::Error::new(io::ErrorKind::InvalidInput, "block size must be positive").into(),
        );
    }
    let block = (block as u64).min(size) as usize;
    let mut data = pattern(block)?;
    let mut buffer = zeroed_buffer(block)?;
    let mut output = OpenOptions::new().write(true).create_new(true).open(path)?;
    let started = Instant::now();
    let mut sample = (started, 0);
    for (offset, len) in chunks(size, block) {
        stamp_sequential(&mut data[..len], offset);
        output.write_all(&data[..len])?;
        if sustained {
            sample_throughput("write", offset + len as u64, &mut sample);
        }
    }
    output.sync_all()?;
    let write = rate(size, started);
    drop(output);

    let mut input = File::open(path)?;
    let started = Instant::now();
    let mut sample = (started, 0);
    for (offset, len) in chunks(size, block) {
        input.read_exact(&mut buffer[..len])?;
        if sustained {
            sample_throughput("read", offset + len as u64, &mut sample);
        }
    }
    let read = rate(size, started);
    if input.metadata()?.len() != size {
        return Err(
            io::Error::new(io::ErrorKind::InvalidData, "unexpected benchmark file size").into(),
        );
    }

    // Keep hashing outside the timed transfer so it does not limit the measured I/O rate.
    input.rewind()?;
    let mut expected = 0xcbf2_9ce4_8422_2325_u64;
    let mut actual = expected;
    for (offset, len) in chunks(size, block) {
        stamp_sequential(&mut data[..len], offset);
        input.read_exact(&mut buffer[..len])?;
        expected = fnv1a(expected, &data[..len]);
        actual = fnv1a(actual, &buffer[..len]);
    }
    if expected != actual {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} FNV-1a mismatch: expected {expected:016x}, read {actual:016x}",
                path.display()
            ),
        )
        .into());
    }
    let label = if sustained { "sustained" } else { "seq" };
    println!(
        "{label}: write {write:.2} MiB/s, read {read:.2} MiB/s, FNV-1a {actual:016x} verified"
    );
    drop(input);
    fs::remove_file(path)?;
    Ok(())
}

fn sample_throughput(operation: &str, bytes: u64, sample: &mut (Instant, u64)) {
    let now = Instant::now();
    let elapsed = now.duration_since(sample.0);
    if elapsed >= Duration::from_secs(1) {
        let transferred = bytes - sample.1;
        let throughput = transferred as f64 / MIB as f64 / elapsed.as_secs_f64();
        println!(
            "sustained {operation}: {throughput:.2} MiB/s over {:.2} s",
            elapsed.as_secs_f64()
        );
        *sample = (now, bytes);
    }
}

fn random_workload(path: &Path, size: u64) -> Result<()> {
    let blocks = usize::try_from(size / ALIGNMENT as u64)?;
    let mut order = Vec::new();
    order.try_reserve_exact(blocks)?;
    order.extend(0..blocks);
    let mut seed = 0xb863_c091_70a6_4ae1;
    shuffle(&mut order, &mut seed);
    let mut data = pattern(ALIGNMENT)?;
    let mut buffer = [0; ALIGNMENT];
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    file.set_len(size)?;
    let mut write_time = Duration::ZERO;
    for &index in &order {
        let offset = index as u64 * ALIGNMENT as u64;
        stamp(&mut data, offset);
        let start = Instant::now();
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&data)?;
        write_time += start.elapsed();
    }
    let sync = Instant::now();
    file.sync_all()?;
    let sync_time = sync.elapsed();
    drop(file);

    shuffle(&mut order, &mut seed);
    let mut file = File::open(path)?;
    let mut read_time = Duration::ZERO;
    for index in order {
        let offset = index as u64 * ALIGNMENT as u64;
        stamp(&mut data, offset);
        let start = Instant::now();
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buffer)?;
        read_time += start.elapsed();
        if buffer.as_slice() != data {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("rand4k data mismatch at byte {offset}"),
            )
            .into());
        }
    }
    for (operation, time) in [("write", write_time), ("read", read_time)] {
        let count = blocks as f64;
        let seconds = time.as_secs_f64();
        let iops = count / seconds.max(f64::EPSILON);
        let average_ms = seconds * 1000.0 / count;
        println!("rand4k {operation}: {iops:.2} IOPS, {average_ms:.4} ms average latency");
    }
    println!(
        "rand4k: final write sync {:.3} s, data verified",
        sync_time.as_secs_f64()
    );
    drop(file);
    fs::remove_file(path)?;
    Ok(())
}

fn small_file_workload(root: &Path, count: usize) -> Result<()> {
    if count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--small-files must be positive",
        )
        .into());
    }
    let dir = root.join("small");
    fs::create_dir(&dir)?;
    let mut data = pattern(8 * 1024)?;
    let started = Instant::now();
    for index in 0..count {
        stamp(&mut data, index as u64);
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dir.join(format!("{index}.bin")))?;
        output.write_all(&data[..small_file_size(index)])?;
    }
    let create = started.elapsed();

    let started = Instant::now();
    let entries = fs::read_dir(&dir)?.collect::<io::Result<Vec<_>>>()?;
    let enumerate = started.elapsed();
    if entries.len() != count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "small file enumeration count mismatch",
        )
        .into());
    }

    let started = Instant::now();
    for entry in &entries {
        let path = entry.path();
        let index = path
            .file_stem()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse::<usize>().ok())
            .filter(|&index| index < count)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "unexpected small file name")
            })?;
        stamp(&mut data, index as u64);
        if fs::read(&path)? != data[..small_file_size(index)] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("small file data mismatch: {}", path.display()),
            )
            .into());
        }
    }
    let read = started.elapsed();

    let started = Instant::now();
    for entry in entries {
        fs::remove_file(entry.path())?;
    }
    let delete = started.elapsed();
    for (phase, time) in [
        ("create", create),
        ("enumerate", enumerate),
        ("read and verify", read),
        ("delete", delete),
    ] {
        let seconds = time.as_secs_f64();
        let per_second = count as f64 / seconds.max(f64::EPSILON);
        println!("small {phase}: {count} files in {seconds:.3} s, {per_second:.2} files/sec");
    }
    Ok(())
}

fn small_file_size(index: usize) -> usize {
    (1 + index.wrapping_mul(5) % 8) * 1024
}

fn zeroed_buffer(len: usize) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    buffer.try_reserve_exact(len)?;
    buffer.resize(len, 0);
    Ok(buffer)
}

fn pattern(len: usize) -> Result<Vec<u8>> {
    let mut data = zeroed_buffer(len)?;
    let mut seed = 0x4cf5_ad43_2745_937f;
    for chunk in data.chunks_mut(8) {
        chunk.copy_from_slice(&next_random(&mut seed).to_le_bytes()[..chunk.len()]);
    }
    Ok(data)
}

fn stamp(data: &mut [u8], value: u64) {
    let len = data.len().min(8);
    data[..len].copy_from_slice(&value.to_le_bytes()[..len]);
}

fn stamp_sequential(data: &mut [u8], offset: u64) {
    for (index, page) in data.chunks_mut(ALIGNMENT).enumerate() {
        stamp(page, offset + index as u64 * ALIGNMENT as u64);
    }
}

fn fnv1a(mut digest: u64, data: &[u8]) -> u64 {
    for &byte in data {
        digest = (digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    digest
}

fn next_random(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

fn shuffle(order: &mut [usize], seed: &mut u64) {
    for index in (1..order.len()).rev() {
        order.swap(index, (next_random(seed) % (index as u64 + 1)) as usize);
    }
}

pub(crate) fn run(
    disks: &[PathBuf],
    meta: Option<&Path>,
    size_mb: u64,
    block: usize,
    options: PoolInitOptions,
) -> Result<()> {
    let size = mib(size_mb)?;
    if size > i64::MAX as u64 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "file size is too large").into());
    }
    if !block.is_multiple_of(ALIGNMENT) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--block-kb must be a multiple of 4 for direct I/O",
        )
        .into());
    }
    let block = (block as u64).min(size) as usize;
    let mut data = aligned_storage(block)?;
    let mut buffer = aligned_storage(block)?;
    let data = aligned_slice(&mut data, block);
    let buffer = aligned_slice(&mut buffer, block);
    let mut random = 0x1234_5678_u32;
    for byte in data.iter_mut() {
        random ^= random << 13;
        random ^= random >> 17;
        random ^= random << 5;
        *byte = random as u8;
    }
    let mut transfer = Transfer { size, data, buffer };

    let disks = disks
        .iter()
        .map(fs::canonicalize)
        .collect::<io::Result<Vec<_>>>()?;
    let temp = std::env::temp_dir();
    let meta_parent = meta.unwrap_or(&temp).canonicalize()?;
    let meta_path = meta_parent.join(format!("_usbpool_bench_meta_{}", std::process::id()));
    if disks
        .iter()
        .any(|disk| meta_path.starts_with(disk) || disk.starts_with(&meta_path))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "benchmark metadata must be outside all member paths; use --meta with a local SSD directory",
        )
        .into());
    }
    let mut scratch = Scratch::default();
    let meta_root = scratch.create(meta_path)?;
    let mut members = Vec::with_capacity(disks.len());
    for disk in &disks {
        members
            .push(scratch.create(disk.join(format!("_usbpool_bench_tmp_{}", std::process::id())))?);
    }

    #[cfg(windows)]
    println!("Phase 1: individual members, unbuffered direct I/O ({size_mb} MiB each)");
    #[cfg(not(windows))]
    println!("Phase 1: individual members, buffered I/O ({size_mb} MiB each)");
    let mut single = Rates::default();
    for (index, root) in members.iter().enumerate() {
        let rates = transfer.measure_member(&root.join("sequential.bin"))?;
        single.write += rates.write;
        single.read += rates.read;
        println!(
            "Member {index}: write {:.2} MiB/s, read {:.2} MiB/s",
            rates.write, rates.read
        );
    }
    let avg_write = single.write / disks.len() as f64;
    let avg_read = single.read / disks.len() as f64;

    let compression = compression_label(options.compression);
    println!("Phase 2: RAID 0 write-through ({size_mb} MiB), compression: {compression}");
    let (write_through, _) = transfer.measure_pool(
        &members,
        &meta_root,
        "write-through",
        PoolInitOptions {
            cache_mode: CacheMode::WriteThrough,
            ..options.clone()
        },
    )?;

    let cache = if options.max_cache_bytes == 0 {
        "RAM-only"
    } else {
        "RAM + local disk"
    };
    println!("Phase 3: RAID 0 write-back ({cache}, {size_mb} MiB), compression: {compression}");
    let (write_back, drained_write) = transfer.measure_pool(
        &members,
        &meta_root,
        "write-back",
        PoolInitOptions {
            cache_mode: CacheMode::WriteBack,
            ..options
        },
    )?;
    println!("Single-drive average: write {avg_write:.2} MiB/s, read {avg_read:.2} MiB/s");
    println!(
        "Write-through: write {:.2} MiB/s, read {:.2} MiB/s",
        write_through.write, write_through.read
    );
    println!(
        "Write-back: foreground write {:.2} MiB/s, write including drain {drained_write:.2} MiB/s, read {:.2} MiB/s",
        write_back.write, write_back.read
    );
    scratch.clean()?;
    Ok(())
}

struct Transfer<'a> {
    size: u64,
    data: &'a [u8],
    buffer: &'a mut [u8],
}

impl Transfer<'_> {
    fn measure_member(&mut self, path: &Path) -> Result<Rates> {
        let mut file = direct_write(path)?;
        let write_start = Instant::now();
        for (_, len) in chunks(self.size, self.data.len()) {
            file.write_all(&self.data[..len])?;
        }
        file.sync_all()?;
        let write = rate(self.size, write_start);
        drop(file);

        let mut file = direct_read(path)?;
        let read_start = Instant::now();
        for (_, len) in chunks(self.size, self.data.len()) {
            file.read_exact(&mut self.buffer[..len])?;
        }
        let read = rate(self.size, read_start);
        drop(file);
        fs::remove_file(path)?;
        Ok(Rates { write, read })
    }

    fn measure_pool(
        &mut self,
        members: &[PathBuf],
        meta_root: &Path,
        phase: &str,
        mut options: PoolInitOptions,
    ) -> Result<(Rates, f64)> {
        let members: Vec<_> = members.iter().map(|member| member.join(phase)).collect();
        options.meta_dir = Some(meta_root.join(phase));
        options.pool_name = format!("usbpool-bench-{phase}");
        let write_back = options.cache_mode == CacheMode::WriteBack;
        PoolEngine::init(&members, options)
            .map_err(|error| crate::format::member_error(&error, &crate::format::init_member_labels(&members)))?;
        let pool = crate::commands::open_engine(&members, PoolOpenOptions::default(), false, false)?;
        let file = pool
            .create_file("/sequential.bin", 0)
            .map_err(|error| crate::format::engine_error(&pool, &error))?;
        let write_start = Instant::now();
        for (offset, len) in chunks(self.size, self.data.len()) {
            if pool
                .write_at(file.id, offset, &self.data[..len])
                .map_err(|error| crate::format::engine_error(&pool, &error))?
                != len
            {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }
        }
        pool.flush_file(file.id)
            .map_err(|error| crate::format::engine_error(&pool, &error))?;
        let write = rate(self.size, write_start);
        let mut drained_write = write;
        if write_back {
            let drain_start = Instant::now();
            pool.drain_cache()
                .map_err(|error| crate::format::engine_error(&pool, &error))?;
            drained_write = rate(self.size, write_start);
            println!(
                "Foreground write: {write:.2} MiB/s, remaining USB drain: {:.3} s, write including drain: {drained_write:.2} MiB/s",
                drain_start.elapsed().as_secs_f64()
            );
        }

        println!("I/O before pool read");
        let before_read = pool.stats();
        print_stats(&pool, &before_read, None);
        let read_start = Instant::now();
        for (offset, len) in chunks(self.size, self.data.len()) {
            if pool
                .read_at(file.id, offset, &mut self.buffer[..len])
                .map_err(|error| crate::format::engine_error(&pool, &error))?
                != len
            {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
        }
        let read_time = read_start.elapsed();
        let read = self.size as f64 / MIB as f64 / read_time.as_secs_f64().max(f64::EPSILON);
        println!("I/O after pool read");
        print_stats(&pool, &pool.stats(), Some((&before_read, read_time)));
        pool.shutdown()
            .map_err(|error| crate::format::engine_error(&pool, &error))?;
        Ok((Rates { write, read }, drained_write))
    }
}

fn aligned_storage(block: usize) -> Result<Vec<u8>> {
    let length = block
        .checked_add(ALIGNMENT - 1)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "block size is too large"))?;
    let mut storage = Vec::new();
    storage.try_reserve_exact(length)?;
    storage.resize(length, 0);
    Ok(storage)
}

fn aligned_slice(storage: &mut [u8], block: usize) -> &mut [u8] {
    let offset = storage.as_ptr().align_offset(ALIGNMENT);
    &mut storage[offset..offset + block]
}

fn direct_write(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(windows)]
    options.custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_WRITE_THROUGH);
    options.open(path)
}

fn direct_read(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    options.custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_SEQUENTIAL_SCAN);
    options.open(path)
}

fn chunks(size: u64, block: usize) -> impl Iterator<Item = (u64, usize)> {
    (0..size)
        .step_by(block)
        .map(move |offset| (offset, (size - offset).min(block as u64) as usize))
}

fn rate(size: u64, start: Instant) -> f64 {
    size as f64 / MIB as f64 / start.elapsed().as_secs_f64().max(f64::EPSILON)
}

#[derive(Default)]
struct Rates {
    read: f64,
    write: f64,
}

#[derive(Default)]
struct Scratch(Vec<PathBuf>);

impl Scratch {
    fn create(&mut self, path: PathBuf) -> io::Result<PathBuf> {
        fs::create_dir(&path)?;
        self.0.push(path.clone());
        Ok(path)
    }

    fn clean(&mut self) -> io::Result<()> {
        let mut result = Ok(());
        self.0.retain(|path| {
            if let Err(error) = fs::remove_dir_all(path) {
                if error.kind() != io::ErrorKind::NotFound {
                    result = Err(io::Error::new(
                        error.kind(),
                        format!("cleaning {}: {error}", path.display()),
                    ));
                    return true;
                }
            }
            false
        });
        result
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = self.clean();
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::{run_suite, Suite};
    use std::fs;

    #[test]
    fn benchmark_suites_verify_data_and_clean_temporary_directories() {
        for suite in [
            Suite::Seq,
            Suite::Rand4k,
            Suite::Small,
            Suite::Sustained,
            Suite::All,
        ] {
            let temporary = tempfile::tempdir().unwrap();
            run_suite(temporary.path(), suite, 1, 4096, 50).unwrap();
            assert_eq!(
                fs::read_dir(temporary.path()).unwrap().count(),
                0,
                "benchmark left scratch files behind"
            );
        }
    }
}
