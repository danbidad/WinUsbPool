use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::windows::{ffi::OsStrExt, fs::OpenOptionsExt},
    path::{Path, PathBuf},
    ptr,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use usbpool_win::volumes::{self, VolumeInfo};
use uuid::Uuid;

use crate::i18n::t;

const CHUNK_BYTES: usize = 256 * 1024;
const FILE_BYTES: usize = 16 * 1024 * 1024;
const MIN_FREE_BYTES: u64 = 64 * 1024 * 1024;
const PREP_SAMPLES: usize = 8;
const IO_SAMPLES: usize = 16;
const ALIGNMENT: usize = 4096;
const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkGrade {
    Excellent,
    Good,
    Caution,
    Poor,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VolumeBenchmarkResult {
    pub volume_guid: String,
    pub label: String,
    pub product_name: String,
    pub disk_number: Option<u32>,
    pub usb_speed: String,
    pub tested_at_unix_ms: u64,
    pub prep_ms: f64,
    pub seq_write_mbps: f64,
    pub seq_read_mbps: f64,
    pub sync_avg_ms: f64,
    pub sync_p95_ms: f64,
    pub sync_max_ms: f64,
    pub rand_read_avg_ms: f64,
    pub rand_read_mbps: f64,
    pub score: u32,
    pub grade: BenchmarkGrade,
    pub summary_ko: String,
    pub summary_en: String,
    pub warnings_ko: Vec<String>,
    pub warnings_en: Vec<String>,
    pub active_pool_warning: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VolumeBenchmarkProgress {
    pub run_id: String,
    pub volume_guid: String,
    pub label: String,
    pub index: usize,
    pub total: usize,
    pub stage: String,
    pub result: Option<VolumeBenchmarkResult>,
    pub error: Option<String>,
}

#[derive(Debug)]
pub(crate) enum BenchmarkError {
    Cancelled,
    Failed(String),
}

impl From<io::Error> for BenchmarkError {
    fn from(error: io::Error) -> Self {
        Self::Failed(error.to_string())
    }
}

type BenchmarkResult<T> = Result<T, BenchmarkError>;

pub(crate) fn check_cancelled(cancelled: &impl Fn() -> bool) -> BenchmarkResult<()> {
    if cancelled() {
        return Err(BenchmarkError::Cancelled);
    }
    Ok(())
}

// The GUI's existing Windows feature set omits Storage::FileSystem.
#[link(name = "kernel32")]
extern "system" {
    fn GetDiskFreeSpaceExW(
        directory: *const u16,
        caller_free_bytes: *mut u64,
        total_bytes: *mut u64,
        total_free_bytes: *mut u64,
    ) -> i32;
}

fn require_free_space(root: &Path) -> BenchmarkResult<()> {
    let path: Vec<_> = root.as_os_str().encode_wide().chain([0]).collect();
    let mut free = 0;
    // The path is NUL terminated. Windows permits null for the unused outputs.
    let ok =
        unsafe { GetDiskFreeSpaceExW(path.as_ptr(), &mut free, ptr::null_mut(), ptr::null_mut()) };
    if ok == 0 {
        return Err(io::Error::last_os_error().into());
    }
    if free < MIN_FREE_BYTES {
        return Err(BenchmarkError::Failed(
            t(
                "여유 공간이 64 MiB 이상 필요해요.",
                "At least 64 MiB of free space is required.",
            )
            .into_owned(),
        ));
    }
    Ok(())
}

struct Scratch {
    root: PathBuf,
    files: Vec<PathBuf>,
    removed: bool,
}

impl Scratch {
    fn new(root: &Path) -> BenchmarkResult<Self> {
        require_free_space(root)?;
        let root = root.join(format!(".winusbpool-bench-{}", Uuid::new_v4()));
        fs::create_dir(&root)?;
        Ok(Self {
            root,
            files: Vec::new(),
            removed: false,
        })
    }

    fn for_volume(volume: &VolumeInfo, cancelled: &impl Fn() -> bool) -> BenchmarkResult<Self> {
        let letter = volume
            .drive_letter
            .map(|letter| PathBuf::from(format!("{letter}:\\")));
        let guid = Path::new(&volume.volume_guid);
        let roots = letter
            .as_deref()
            .into_iter()
            .chain(volume.mount_folders.first().map(PathBuf::as_path))
            .chain([guid]);
        let mut errors = Vec::new();
        for root in roots {
            check_cancelled(cancelled)?;
            // A stale drive letter or mount directory may now refer to another volume.
            if root != guid
                && !volumes::mount_point_volume_guid(root)
                    .is_ok_and(|id| id.eq_ignore_ascii_case(&volume.volume_guid))
            {
                continue;
            }
            match Self::new(root) {
                Ok(scratch) => return Ok(scratch),
                Err(BenchmarkError::Failed(error)) => {
                    errors.push(format!("{}: {error}", root.display()));
                }
                Err(BenchmarkError::Cancelled) => return Err(BenchmarkError::Cancelled),
            }
        }
        Err(BenchmarkError::Failed(errors.join(" / ")))
    }

    fn create_file(&mut self, name: &str) -> io::Result<File> {
        let path = self.root.join(name);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        self.files.push(path);
        Ok(file)
    }

    fn remove_prep_file(&mut self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)?;
        self.files.retain(|file| file != path);
        Ok(())
    }

    fn cleanup(&mut self) -> io::Result<()> {
        if self.removed {
            return Ok(());
        }
        let mut first_error = None;
        self.files.retain(|file| match fs::remove_file(file) {
            Ok(()) => false,
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => {
                first_error.get_or_insert(error);
                true
            }
        });
        match fs::remove_dir(&self.root) {
            Ok(()) => self.removed = true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}

fn next_random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[derive(Clone)]
#[repr(C, align(4096))]
struct AlignedPage([u8; ALIGNMENT]);

fn milliseconds(duration: Duration) -> f64 {
    duration.as_secs_f64().max(1e-9) * 1000.0
}

fn mbps(bytes: usize, elapsed_ms: f64) -> f64 {
    bytes as f64 / (elapsed_ms * 1000.0)
}

fn grade(sync_avg: f64, sync_max: f64, write: f64) -> (BenchmarkGrade, u32) {
    use BenchmarkGrade::*;
    let (grade, low, high) = if sync_avg <= 60.0 && sync_max <= 300.0 && write >= 25.0 {
        (Excellent, 85, 100)
    } else if sync_avg <= 150.0 && sync_max <= 1000.0 && write >= 12.0 {
        (Good, 65, 84)
    } else if sync_avg > 300.0 || sync_max > 3000.0 || write < 5.0 {
        (Poor, 0, 39)
    } else {
        (Caution, 40, 64)
    };
    let quality = 0.40 * 60.0 / (60.0 + sync_avg)
        + 0.45 * 300.0 / (300.0 + sync_max)
        + 0.15 * write / (25.0 + write);
    (
        grade,
        low + (f64::from(high - low) * quality).round() as u32,
    )
}

impl VolumeBenchmarkResult {
    fn warn(&mut self, ko: &str, en: &str) {
        self.warnings_ko.push(ko.into());
        self.warnings_en.push(en.into());
    }

    fn assess(&mut self, cached_reads: bool) {
        (self.grade, self.score) = grade(self.sync_avg_ms, self.sync_max_ms, self.seq_write_mbps);
        let (ko, en) = match self.grade {
            BenchmarkGrade::Excellent => (
                "쓰기와 동기화가 빨라 RAID 5 멤버에 적합해요.",
                "Fast writes and flushes make this volume well suited to RAID 5.",
            ),
            BenchmarkGrade::Good => (
                "RAID 5 멤버로 사용하기에 무난해요.",
                "This volume is suitable for RAID 5.",
            ),
            BenchmarkGrade::Caution => (
                "쓰기나 동기화가 느려 풀의 성능을 제한할 수 있어요.",
                "Slow writes or flushes may limit pool performance.",
            ),
            BenchmarkGrade::Poor => (
                "쓰기 처리량이나 동기화 지연 때문에 RAID 5 멤버로 쓰기 어려워요.",
                "Write throughput or flush latency makes this volume a poor fit for RAID 5.",
            ),
        };
        self.summary_ko = ko.into();
        self.summary_en = en.into();
        if self.sync_max_ms > 3000.0 {
            self.warn(
                "동기화 최대 지연이 3초를 넘어 RAID 5 작업이 시간 초과될 수 있어요.",
                "A flush took more than 3 seconds and may cause RAID 5 timeouts.",
            );
        } else if self.sync_max_ms > 1000.0 {
            self.warn(
                "동기화 최대 지연이 1초를 넘어 쓰기가 간헐적으로 멈출 수 있어요.",
                "A flush took more than 1 second and may cause intermittent write stalls.",
            );
        }
        if self.sync_avg_ms > 150.0 {
            self.warn(
                "평균 동기화 지연이 150 ms를 넘어 반복 쓰기가 느릴 수 있어요.",
                "Average flush latency exceeded 150 ms and may slow repeated writes.",
            );
        }
        if self.seq_write_mbps < 10.0 {
            self.warn(
                "순차 쓰기가 10 MB/s 미만이라 풀 전체 쓰기 속도가 크게 떨어질 수 있어요.",
                "Sequential writes below 10 MB/s may severely limit pool write throughput.",
            );
        }
        if self.prep_ms > 10.0 {
            self.warn(
                "파일 준비 지연이 10 ms를 넘어 작은 파일을 다루는 작업이 느릴 수 있어요.",
                "File preparation took more than 10 ms and may slow small-file operations.",
            );
        }
        if cached_reads {
            self.warn(
                "일부 읽기는 Windows 캐시를 우회하지 못해 실제 USB보다 빠르게 측정될 수 있어요.",
                "Some reads could not bypass the Windows cache and may overstate USB performance.",
            );
        }
        if self.active_pool_warning {
            self.warn(
                "마운트된 풀의 멤버예요. 풀 작업과 벤치마크가 서로의 성능에 영향을 줄 수 있어요.",
                "This volume belongs to a mounted pool. Pool activity and the benchmark may affect each other.",
            );
        }
    }
}

fn read_with_fallback<T>(
    path: &Path,
    cancelled: &impl Fn() -> bool,
    mut measure: impl FnMut(File) -> BenchmarkResult<T>,
) -> BenchmarkResult<(T, bool)> {
    check_cancelled(cancelled)?;
    let unbuffered = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_NO_BUFFERING)
        .open(path);
    if let Ok(file) = unbuffered {
        match measure(file) {
            Ok(value) => return Ok((value, false)),
            Err(BenchmarkError::Cancelled) => return Err(BenchmarkError::Cancelled),
            Err(BenchmarkError::Failed(_)) => {}
        }
    }
    check_cancelled(cancelled)?;
    Ok((measure(File::open(path)?)?, true))
}

pub(crate) fn run(
    volume: &VolumeInfo,
    active_pool_warning: bool,
    cancelled: &impl Fn() -> bool,
    progress: impl FnMut(&str),
) -> BenchmarkResult<VolumeBenchmarkResult> {
    let scratch = Scratch::for_volume(volume, cancelled)?;
    measure(scratch, volume, active_pool_warning, cancelled, progress)
}

fn measure(
    mut scratch: Scratch,
    volume: &VolumeInfo,
    active_pool_warning: bool,
    cancelled: &impl Fn() -> bool,
    mut progress: impl FnMut(&str),
) -> BenchmarkResult<VolumeBenchmarkResult> {
    let measurements = measure_io(&mut scratch, cancelled, &mut progress);
    // Report cleanup errors to the caller. Drop also covers unwinding and retries failed cleanup.
    if let Err(error) = scratch.cleanup() {
        return Err(BenchmarkError::Failed(format!(
            "{} {}: {error}",
            t(
                "벤치마크 임시 폴더 정리에 실패했어요.",
                "Could not clean the benchmark directory."
            ),
            scratch.root.display()
        )));
    }
    let IoMeasurements {
        prep_ms,
        write_ms,
        sync_ms,
        seq_read,
        rand_read,
    } = measurements?;
    check_cancelled(cancelled)?;
    let (read_ms, seq_cached) = seq_read;
    let (random_ms, rand_cached) = rand_read;
    let mut result = VolumeBenchmarkResult {
        volume_guid: volume.volume_guid.clone(),
        label: volume.label.clone(),
        product_name: volume.product_name.clone(),
        disk_number: volume.disk_number,
        usb_speed: format!("{:?}", volume.usb_speed),
        tested_at_unix_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
        prep_ms,
        seq_write_mbps: mbps(FILE_BYTES, write_ms),
        seq_read_mbps: mbps(FILE_BYTES, read_ms),
        sync_avg_ms: sync_ms.iter().sum::<f64>() / IO_SAMPLES as f64,
        // Nearest-rank p95 for 16 samples is the largest sample.
        sync_p95_ms: sync_ms[IO_SAMPLES - 1],
        sync_max_ms: sync_ms[IO_SAMPLES - 1],
        rand_read_avg_ms: random_ms / IO_SAMPLES as f64,
        rand_read_mbps: mbps(IO_SAMPLES * CHUNK_BYTES, random_ms),
        score: 0,
        grade: BenchmarkGrade::Poor,
        summary_ko: String::new(),
        summary_en: String::new(),
        warnings_ko: Vec::new(),
        warnings_en: Vec::new(),
        active_pool_warning,
    };
    result.assess(seq_cached || rand_cached);
    Ok(result)
}

struct IoMeasurements {
    prep_ms: f64,
    write_ms: f64,
    sync_ms: [f64; IO_SAMPLES],
    seq_read: (f64, bool),
    rand_read: (f64, bool),
}

fn start_stage(
    cancelled: &impl Fn() -> bool,
    progress: &mut impl FnMut(&str),
    name: &str,
) -> BenchmarkResult<()> {
    check_cancelled(cancelled)?;
    progress(name);
    check_cancelled(cancelled)
}

fn measure_io(
    scratch: &mut Scratch,
    cancelled: &impl Fn() -> bool,
    progress: &mut impl FnMut(&str),
) -> BenchmarkResult<IoMeasurements> {
    start_stage(cancelled, progress, "prep")?;
    let prep_path = scratch.root.join("prep.bin");
    let mut prep_total = 0.0;
    for _ in 0..PREP_SAMPLES {
        check_cancelled(cancelled)?;
        let start = Instant::now();
        drop(scratch.create_file("prep.bin")?);
        drop(File::open(&prep_path)?);
        scratch.remove_prep_file(&prep_path)?;
        prep_total += milliseconds(start.elapsed());
    }

    start_stage(cancelled, progress, "seq_write")?;
    // Fill both write workloads up front so PRNG work does not enter the I/O timings.
    let data_len = FILE_BYTES + IO_SAMPLES * CHUNK_BYTES;
    let mut pages = vec![AlignedPage([0; ALIGNMENT]); data_len / ALIGNMENT];
    // Each repr(C) page is exactly 4096 bytes with no padding, and the vector is contiguous.
    let bytes =
        unsafe { std::slice::from_raw_parts_mut(pages.as_mut_ptr().cast::<u8>(), data_len) };
    let mut seed = 0x4d59_5df4_d0f3_3173;
    for chunk in bytes.chunks_exact_mut(CHUNK_BYTES) {
        check_cancelled(cancelled)?;
        for word in chunk.chunks_exact_mut(8) {
            word.copy_from_slice(&next_random(&mut seed).to_le_bytes());
        }
    }

    let mut file = scratch.create_file("sequential.bin")?;
    let start = Instant::now();
    for chunk in bytes[..FILE_BYTES].chunks_exact(CHUNK_BYTES) {
        check_cancelled(cancelled)?;
        file.write_all(chunk)?;
    }
    check_cancelled(cancelled)?;
    file.sync_all()?;
    let write_ms = milliseconds(start.elapsed());
    drop(file);

    start_stage(cancelled, progress, "stripe_sync")?;
    let mut file = scratch.create_file("stripes.bin")?;
    let mut sync = [0.0; IO_SAMPLES];
    for (sample, chunk) in sync
        .iter_mut()
        .zip(bytes[FILE_BYTES..].chunks_exact(CHUNK_BYTES))
    {
        check_cancelled(cancelled)?;
        let start = Instant::now();
        file.write_all(chunk)?;
        check_cancelled(cancelled)?;
        file.sync_all()?;
        *sample = milliseconds(start.elapsed());
    }
    drop(file);
    sync.sort_by(f64::total_cmp);

    start_stage(cancelled, progress, "seq_read")?;
    let path = scratch.root.join("sequential.bin");
    let buffer = &mut bytes[..CHUNK_BYTES];
    let seq_read = read_with_fallback(&path, cancelled, |mut file| {
        let start = Instant::now();
        for _ in 0..FILE_BYTES / CHUNK_BYTES {
            check_cancelled(cancelled)?;
            file.read_exact(buffer)?;
        }
        Ok(milliseconds(start.elapsed()))
    })?;

    start_stage(cancelled, progress, "rand_read")?;
    // Sample distinct 256 KiB positions in a deterministic order without replacement.
    let mut offsets: [usize; FILE_BYTES / CHUNK_BYTES] = std::array::from_fn(|i| i);
    for i in 0..IO_SAMPLES {
        let index = i + (next_random(&mut seed) % (offsets.len() - i) as u64) as usize;
        offsets.swap(i, index);
    }
    let rand_read = read_with_fallback(&path, cancelled, |mut file| {
        let start = Instant::now();
        for &offset in &offsets[..IO_SAMPLES] {
            check_cancelled(cancelled)?;
            file.seek(SeekFrom::Start((offset * CHUNK_BYTES) as u64))?;
            file.read_exact(buffer)?;
        }
        Ok(milliseconds(start.elapsed()))
    })?;
    Ok(IoMeasurements {
        prep_ms: prep_total / PREP_SAMPLES as f64,
        write_ms,
        sync_ms: sync,
        seq_read,
        rand_read,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        sync::atomic::{AtomicBool, Ordering},
    };

    fn volume() -> VolumeInfo {
        serde_json::from_value(serde_json::json!({
            "volume_guid": "test-volume",
            "disk_number": 4,
            "mount_folders": [],
            "access_paths": [],
            "label": "Benchmark test",
            "filesystem": "NTFS",
            "drive_type": "Removable",
            "bus_type": "Usb",
            "usb_speed": "SuperSpeed",
            "product_name": "Test device",
            "total_bytes": MIN_FREE_BYTES,
            "free_bytes": MIN_FREE_BYTES,
            "has_media": true,
            "is_system_protected": false,
        }))
        .unwrap()
    }

    #[test]
    fn benchmark_measures_io_and_cleans_scratch() {
        let parent = tempfile::tempdir().unwrap();
        let mut stages = Vec::new();
        let result = measure(
            Scratch::new(parent.path()).unwrap(),
            &volume(),
            true,
            &|| false,
            |stage| stages.push(stage.to_owned()),
        )
        .unwrap();
        assert_eq!(
            stages,
            ["prep", "seq_write", "stripe_sync", "seq_read", "rand_read"]
        );
        assert_eq!(result.volume_guid, "test-volume");
        assert_eq!(result.usb_speed, "SuperSpeed");
        assert!(result.tested_at_unix_ms > 0);
        for metric in [
            result.prep_ms,
            result.seq_write_mbps,
            result.seq_read_mbps,
            result.sync_avg_ms,
            result.sync_p95_ms,
            result.sync_max_ms,
            result.rand_read_avg_ms,
            result.rand_read_mbps,
        ] {
            assert!(metric.is_finite() && metric > 0.0, "{metric}");
        }
        assert!(result.sync_max_ms >= result.sync_avg_ms);
        assert_eq!(result.sync_p95_ms, result.sync_max_ms);
        assert!(result.active_pool_warning);
        assert!(result
            .warnings_en
            .iter()
            .any(|warning| warning.contains("mounted pool")));
        assert!(parent.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn benchmark_grades_thresholds_and_warns_in_both_languages() {
        use BenchmarkGrade::*;
        for (avg, max, write, expected, scores) in [
            (60.0, 300.0, 25.0, Excellent, 85..=100),
            (150.0, 1000.0, 12.0, Good, 65..=84),
            (300.0, 3000.0, 5.0, Caution, 40..=64),
            (300.1, 500.0, 25.0, Poor, 0..=39),
            (60.0, 3000.1, 25.0, Poor, 0..=39),
            (60.0, 300.0, 4.9, Poor, 0..=39),
        ] {
            let (actual, score) = grade(avg, max, write);
            assert_eq!(actual, expected);
            assert!(scores.contains(&score));
        }
        assert!(grade(210.0, 450.0, 20.0).1 > grade(290.0, 2700.0, 20.0).1);

        let mut result: VolumeBenchmarkResult = serde_json::from_value(serde_json::json!({
            "volume_guid": "test-volume", "label": "", "product_name": "", "usb_speed": "",
            "tested_at_unix_ms": 1, "prep_ms": 11.0, "seq_write_mbps": 4.0, "seq_read_mbps": 30.0,
            "sync_avg_ms": 310.0, "sync_max_ms": 3100.0, "sync_p95_ms": 3100.0,
            "rand_read_avg_ms": 1.0, "rand_read_mbps": 10.0,
            "score": 0, "grade": "poor", "summary_ko": "", "summary_en": "",
            "warnings_ko": [], "warnings_en": [], "active_pool_warning": true
        }))
        .unwrap();
        result.assess(true);
        assert_eq!(result.grade, Poor);
        assert_eq!(result.warnings_ko.len(), 6);
        assert_eq!(result.warnings_en.len(), 6);
        for expected in [
            "3 seconds",
            "150 ms",
            "10 MB/s",
            "10 ms",
            "Windows cache",
            "mounted pool",
        ] {
            assert!(result
                .warnings_en
                .iter()
                .any(|warning| warning.contains(expected)));
        }
    }

    #[test]
    fn benchmark_cancels_inside_stripe_loop_and_cleans_scratch() {
        let parent = tempfile::tempdir().unwrap();
        let scratch = Scratch::new(parent.path()).unwrap();
        let in_stripe = AtomicBool::new(false);
        let checks = Cell::new(0);
        let mut stages = Vec::new();
        let result = measure(
            scratch,
            &volume(),
            false,
            &|| {
                if in_stripe.load(Ordering::Acquire) {
                    checks.set(checks.get() + 1);
                }
                checks.get() >= 4
            },
            |stage| {
                stages.push(stage.to_owned());
                if stage == "stripe_sync" {
                    in_stripe.store(true, Ordering::Release);
                }
            },
        );
        assert!(matches!(result, Err(BenchmarkError::Cancelled)));
        assert_eq!(stages, ["prep", "seq_write", "stripe_sync"]);
        assert_eq!(checks.get(), 4);
        assert!(parent.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn benchmark_scratch_drop_removes_created_files() {
        let parent = tempfile::tempdir().unwrap();
        {
            let mut scratch = Scratch::new(parent.path()).unwrap();
            scratch
                .create_file("test.bin")
                .unwrap()
                .write_all(b"test")
                .unwrap();
        }
        assert!(parent.path().read_dir().unwrap().next().is_none());
    }
}
