use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use usbpool_core::{CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions};
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    FILE_FLAG_NO_BUFFERING, FILE_FLAG_SEQUENTIAL_SCAN, FILE_FLAG_WRITE_THROUGH,
};

use crate::{compression_label, mib, print_stats, Result, MIB};

const ALIGNMENT: usize = 4096;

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

    let compression = compression_label(options.compression, options.compression_level);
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

    println!("Phase 3: RAID 0 SSD write-back ({size_mb} MiB), compression: {compression}");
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
        PoolEngine::init(&members, options)?;
        let pool = PoolEngine::open_with_options(
            &members,
            PoolOpenOptions {
                destage_grace_ms: write_back.then_some(0),
                ..PoolOpenOptions::default()
            },
        )?;
        let file = pool.create_file("/sequential.bin", 0)?;
        let write_start = Instant::now();
        for (offset, len) in chunks(self.size, self.data.len()) {
            if pool.write_at(file.id, offset, &self.data[..len])? != len {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }
        }
        pool.flush_file(file.id)?;
        let write = rate(self.size, write_start);
        let mut drained_write = write;
        if write_back {
            let drain_start = Instant::now();
            pool.drain_cache()?;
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
            if pool.read_at(file.id, offset, &mut self.buffer[..len])? != len {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
        }
        let read_time = read_start.elapsed();
        let read = self.size as f64 / MIB as f64 / read_time.as_secs_f64().max(f64::EPSILON);
        println!("I/O after pool read");
        print_stats(&pool, &pool.stats(), Some((&before_read, read_time)));
        pool.shutdown()?;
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
