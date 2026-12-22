//! v6.1 small-file, sequential I/O, and reopen benchmark.
//! Run with cargo run --release -p usbpool-core --example wup_speed_bench.
//! WUP_BENCH_LIVE_DIR (or --live-dir) measures a mounted pool via std::fs.
//! WUP_BENCH_USB_SIM selects uniform8 or heterogeneous8 quota scenarios
//! on eight local member directories. An empty value disables the scenarios.

use std::env;
use std::error::Error;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const MIB: usize = 1024 * 1024;
const STRIPE: usize = 256 * 1024;
const RAM_CACHE_BYTES: u64 = 512 * MIB as u64;
const MAX_CACHE_BYTES: u64 = 1024 * MIB as u64;

const PAYLOAD_SEED: u64 = 0x57ab_03fe_c903_21d1;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Deterministic xorshift payload fill (incompressible, stream-regenerable
/// for byte-exact verification without storing the whole file).
fn fill(buf: &mut [u8], state: &mut u64) {
    for word in buf.chunks_exact_mut(8) {
        *state ^= *state >> 12;
        *state ^= *state << 25;
        *state ^= *state >> 27;
        word.copy_from_slice(&state.wrapping_mul(0x2545_f491_4f6c_dd1d).to_le_bytes());
    }
    let rem = buf.len() % 8;
    if rem > 0 {
        let start = buf.len() - rem;
        let tail = &mut buf[start..];
        for byte in tail.iter_mut() {
            *state ^= *state >> 12;
            *state ^= *state << 25;
            *state ^= *state >> 27;
            *byte = (*state).wrapping_mul(0x2545_f491_4f6c_dd1d) as u8;
        }
    }
}

fn fnv1a(mut hash: u64, buf: &[u8]) -> u64 {
    for &byte in buf {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn percentile_ms(sorted_ms: &[f64], pct: f64) -> f64 {
    if sorted_ms.is_empty() {
        return f64::NAN;
    }
    let rank = ((pct / 100.0) * sorted_ms.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted_ms.len() - 1);
    sorted_ms[idx]
}

struct WindowStats {
    windows: usize,
    min: f64,
    p10: f64,
    avg: f64,
    max: f64,
    cv_pct: f64,
    rates: Vec<f64>,
}

/// Bucket cumulative (time_s, bytes) samples into 1-second windows and
/// compute min/p10/avg/max throughput (MiB/s) plus CV% (population stdev).
/// Only full 1-second windows are included; a trailing partial window is
/// reported through `windows == 0` fallback (overall average, CV = NaN).
fn window_stats(samples: &[(f64, u64)], window_secs: f64) -> WindowStats {
    let empty = WindowStats {
        windows: 0,
        min: f64::NAN,
        p10: f64::NAN,
        avg: f64::NAN,
        max: f64::NAN,
        cv_pct: f64::NAN,
        rates: Vec::new(),
    };
    let Some(&(_, total_bytes)) = samples.last() else {
        return empty;
    };
    let total_secs = samples.last().map(|(t, _)| *t).unwrap_or(0.0);
    let overall = total_bytes as f64 / MIB as f64 / total_secs.max(f64::MIN_POSITIVE);
    let full = (total_secs / window_secs).floor() as usize;
    if full == 0 {
        return WindowStats {
            avg: overall,
            ..empty
        };
    }
    let bytes_at = |t: f64| -> f64 {
        match samples
            .binary_search_by(|(st, _)| st.partial_cmp(&t).unwrap_or(std::cmp::Ordering::Equal))
        {
            Ok(i) => samples[i].1 as f64,
            Err(0) => 0.0,
            Err(i) => samples[i - 1].1 as f64,
        }
    };
    let mut rates = Vec::with_capacity(full);
    for w in 0..full {
        let start = w as f64 * window_secs;
        let end = start + window_secs;
        let mib = (bytes_at(end) - bytes_at(start)) / MIB as f64;
        rates.push(mib / window_secs);
    }
    let mut sorted = rates.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let avg = rates.iter().sum::<f64>() / rates.len() as f64;
    let variance = rates.iter().map(|r| (r - avg) * (r - avg)).sum::<f64>() / rates.len() as f64;
    WindowStats {
        windows: rates.len(),
        min: sorted[0],
        p10: percentile_ms(&sorted, 10.0),
        avg,
        max: sorted[sorted.len() - 1],
        cv_pct: variance.sqrt() / avg.max(f64::MIN_POSITIVE) * 100.0,
        rates,
    }
}

fn fmt_windows(stats: &WindowStats) -> String {
    let list: Vec<String> = stats.rates.iter().map(|r| format!("{r:.1}")).collect();
    format!(
        "windows={} window_min_mib_s={:.1} window_p10_mib_s={:.1} window_avg_mib_s={:.1} window_max_mib_s={:.1} window_cv_pct={:.1} window_rates_mib_s=[{}]",
        stats.windows, stats.min, stats.p10, stats.avg, stats.max, stats.cv_pct,
        list.join(",")
    )
}

/// Per-member quota proportions for an eight-member local RAID5 fixture.
struct SimScenario {
    name: &'static str,
    quota_weights: [u64; 8],
}

const SIM_UNIFORM: SimScenario = SimScenario {
    name: "uniform8",
    quota_weights: [38; 8],
};
const SIM_HETERO: SimScenario = SimScenario {
    name: "heterogeneous8",
    quota_weights: [15, 15, 15, 30, 57, 57, 57, 57],
};

/// Parse `WUP_BENCH_USB_SIM` (comma list of scenario names). Unset defaults
/// to both scenarios on an 8-member pool; an empty value disables them.
fn sim_scenarios(members: usize) -> Result<Vec<SimScenario>> {
    match env::var("WUP_BENCH_USB_SIM") {
        Err(_) => Ok(if members == 8 {
            vec![SIM_UNIFORM, SIM_HETERO]
        } else {
            Vec::new()
        }),
        Ok(value) => {
            let mut out = Vec::new();
            for token in value.split(',') {
                match token.trim() {
                    "" => {}
                    "uniform8" if members == 8 => out.push(SIM_UNIFORM),
                    "heterogeneous8" if members == 8 => out.push(SIM_HETERO),
                    other => {
                        return Err(format!(
                            "unknown WUP_BENCH_USB_SIM scenario {other:?} (members={members}; use uniform8,heterogeneous8 on an 8-member pool)"
                        )
                        .into())
                    }
                }
            }
            Ok(out)
        }
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("wup_speed_bench: {error}");
            ExitCode::FAILURE
        }
    }
}

fn fresh_work_dir() -> Result<PathBuf> {
    if let Ok(dir) = env::var("WUP_BENCH_DIR") {
        let path = PathBuf::from(dir);
        fs::create_dir_all(&path)?;
        return Ok(path);
    }
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let path = env::temp_dir().join(format!(
        "winusbpool-speed-bench-{}-{stamp}",
        std::process::id()
    ));
    fs::create_dir_all(&path)?;
    Ok(path)
}

fn run() -> Result<()> {
    // T14 live mode: std::fs measurement through the mounted WinFsp path.
    // Checked before the sim-child branch so a live run can never recurse
    // into offline pool init (which would fight the running GUI mount).
    if let Some(dir) = live_dir_arg() {
        return run_live_bench(&dir);
    }
    let started = Instant::now();
    let members = env_usize("WUP_BENCH_MEMBERS", 8).max(1);
    let small_count = env_usize("WUP_BENCH_SMALL_COUNT", 2000);
    let small_bytes = env_usize("WUP_BENCH_SMALL_BYTES", 4096);
    let big_mib = env_usize("WUP_BENCH_BIG_MIB", 1024);
    let chunk_bytes = env_usize("WUP_BENCH_CHUNK_MIB", 1) * MIB;
    let big_bytes = big_mib * MIB;

    let work = fresh_work_dir()?;
    let cleanup = env::var("WUP_BENCH_DIR").is_err();
    let roots: Vec<PathBuf> = (0..members)
        .map(|i| work.join(format!("member-{i}")))
        .collect();
    let meta = work.join("local");
    let raid = if members >= 3 {
        RaidMode::Raid5
    } else {
        RaidMode::Raid0
    };

    println!(
        "BENCH_CONFIG members={members} raid={} stripe={STRIPE} cache=writeback codec=none format=6 ram_mib={} stage_mib={} small_count={small_count} small_bytes={small_bytes} big_mib={big_mib} chunk_mib={} work={}",
        if raid == RaidMode::Raid5 { "raid5" } else { "raid0" },
        RAM_CACHE_BYTES / MIB as u64,
        MAX_CACHE_BYTES / MIB as u64,
        chunk_bytes / MIB,
        work.display()
    );

    PoolEngine::init(
        &roots,
        PoolInitOptions {
            pool_name: "wup_speed_bench".into(),
            stripe_size: STRIPE,
            raid_mode: raid,
            meta_dir: Some(meta.clone()),
            cache_mode: CacheMode::WriteBack,
            ram_cache_bytes: RAM_CACHE_BYTES,
            max_cache_bytes: MAX_CACHE_BYTES,
            compression: CompressionCodec::None,

            reserve_percent: 0,

            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )?;

    let open_options = || PoolOpenOptions {
        meta_dir_override: Some(meta.clone()),

        ..Default::default()
    };
    let pool = PoolEngine::open_with_options(&roots, open_options())?;

    let scenarios = sim_scenarios(members)?;
    if !scenarios.is_empty() {
        println!(
            "BENCH_SIM_CONFIG scenarios={} sim_mib={}",
            scenarios
                .iter()
                .map(|s| s.name)
                .collect::<Vec<_>>()
                .join(","),
            env_usize("WUP_BENCH_SIM_MIB", 512),
        );
    }

    let outcome = bench_all(&pool, small_count, small_bytes, big_bytes, chunk_bytes);
    let closed = pool.shutdown();
    drop(pool);
    outcome?;
    closed?;

    for scenario in &scenarios {
        run_sim_scenario(scenario)?;
    }

    // Phase 4: reopen read-only and verify integrity from member data.
    let reopened = PoolEngine::open_with_options(&roots, open_options().with_read_only(true))?;
    let verified = verify_reopened(&reopened, small_count, small_bytes, big_bytes, chunk_bytes);
    let closed = reopened.shutdown();
    verified?;
    closed?;

    drop(reopened);
    if cleanup {
        let _ = fs::remove_dir_all(&work);
    }
    println!("BENCH_DONE total_s={:.2}", started.elapsed().as_secs_f64());
    Ok(())
}

/// T14 live-dir selection: `--live-dir <path>` argument wins, then
/// `WUP_BENCH_LIVE_DIR`. Contract: either form enables live mode; a missing
/// argument value is an error rather than a silent fallback to offline mode,
/// because an offline run would format/open local member dirs and could
/// fight the mounted GUI pool. Reason: the live path must be explicit.
fn live_dir_arg() -> Option<PathBuf> {
    let mut args = env::args_os();
    while let Some(arg) = args.next() {
        if arg == "--live-dir" {
            return args.next().map(PathBuf::from);
        }
    }
    env::var_os("WUP_BENCH_LIVE_DIR").map(PathBuf::from)
}

/// Physical member free-space snapshot helper (Windows volume enumeration).
///
/// Contract: enumerate volumes with `FindFirstVolumeW`/`FindNextVolumeW`,
/// keep those whose `GetVolumeInformationW` label starts with `WUP`, and
/// sum `GetDiskFreeSpaceExW` first-value free bytes over them. Reason: the
/// member volumes have no drive letters, so a bare `WUP<i>` (relative,
/// error 3) or `WUP<i>:\` (treated as a drive letter, error 123) can never
/// resolve — only the `\\?\Volume{...}\` GUID path works. Returns None
/// off-Windows or when no WUP volume is visible; callers degrade to
/// client-side-only windows.
#[cfg(windows)]
fn wup_free_total() -> Option<u64> {
    #[link(name = "kernel32")]
    extern "system" {
        #[link_name = "FindFirstVolumeW"]
        fn find_first_volume_w(name: *mut u16, len: u32) -> *mut std::ffi::c_void;
        #[link_name = "FindNextVolumeW"]
        fn find_next_volume_w(handle: *mut std::ffi::c_void, name: *mut u16, len: u32) -> i32;
        #[link_name = "FindVolumeClose"]
        fn find_volume_close(handle: *mut std::ffi::c_void) -> i32;
        #[link_name = "GetVolumeInformationW"]
        fn get_volume_information_w(
            root: *const u16,
            volume_name: *mut u16,
            volume_name_size: u32,
            serial: *mut u32,
            max_comp_len: *mut u32,
            flags: *mut u32,
            fs_name: *mut u16,
            fs_name_size: u32,
        ) -> i32;
        #[link_name = "GetDiskFreeSpaceExW"]
        fn get_disk_free_space_ex_w(
            dir: *const u16,
            free_avail: *mut u64,
            total: *mut u64,
            total_free: *mut u64,
        ) -> i32;
    }
    const INVALID: *mut std::ffi::c_void = -1isize as *mut std::ffi::c_void;
    let mut buf = vec![0u16; 512];
    let handle = unsafe { find_first_volume_w(buf.as_mut_ptr(), buf.len() as u32) };
    if handle == INVALID || handle.is_null() {
        return None;
    }
    let mut total_free: u64 = 0;
    let mut found = false;
    loop {
        let mut volume_name = vec![0u16; 64];
        let mut serial: u32 = 0;
        let mut max_comp: u32 = 0;
        let mut flags: u32 = 0;
        let mut fs_name = vec![0u16; 64];
        let ok = unsafe {
            get_volume_information_w(
                buf.as_ptr(),
                volume_name.as_mut_ptr(),
                volume_name.len() as u32,
                &mut serial,
                &mut max_comp,
                &mut flags,
                fs_name.as_mut_ptr(),
                fs_name.len() as u32,
            )
        };
        if ok != 0 {
            // The volume label lands in the 2nd parameter buffer
            // (`volume_name`); `fs_name` receives e.g. "exFAT". Reading the
            // untouched `label` buffer here previously matched nothing.
            if let Some(end) = volume_name.iter().position(|&c| c == 0) {
                volume_name.truncate(end);
            }
            let label_str = String::from_utf16_lossy(&volume_name);
            if label_str.starts_with("WUP") {
                let mut free_avail: u64 = 0;
                let mut total: u64 = 0;
                let mut total_free_bytes: u64 = 0;
                let ok_free = unsafe {
                    get_disk_free_space_ex_w(
                        buf.as_ptr(),
                        &mut free_avail,
                        &mut total,
                        &mut total_free_bytes,
                    )
                };
                if ok_free != 0 {
                    total_free += free_avail;
                    found = true;
                }
            }
        }
        for slot in buf.iter_mut() {
            *slot = 0;
        }
        let next = unsafe { find_next_volume_w(handle, buf.as_mut_ptr(), buf.len() as u32) };
        if next == 0 {
            break;
        }
    }
    unsafe {
        find_volume_close(handle);
    }
    if found {
        Some(total_free)
    } else {
        None
    }
}

#[cfg(not(windows))]
fn wup_free_total() -> Option<u64> {
    None
}

/// Background sampler thread: poll `wup_free_total()` every 200 ms and push
/// `(elapsed_s, physical_bytes_written)` samples. Physical bytes are the
/// running maximum of (baseline - remaining) so allocator noise that makes
/// free space briefly grow cannot produce negative progress; window stats
/// then describe steady destage rather than sampling artifacts.
fn start_physical_sampler(
    stop: Arc<AtomicBool>,
    start: Instant,
) -> std::thread::JoinHandle<Vec<(f64, u64)>> {
    let baseline = wup_free_total();
    std::thread::spawn(move || {
        let mut samples: Vec<(f64, u64)> = Vec::new();
        let mut run_max: u64 = 0;
        let base = match baseline {
            Some(b) => b,
            None => return samples,
        };
        while !stop.load(Ordering::SeqCst) {
            if let Some(now) = wup_free_total() {
                let phys = base.saturating_sub(now);
                if phys > run_max {
                    run_max = phys;
                }
                samples.push((start.elapsed().as_secs_f64(), run_max));
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        samples
    })
}

/// T14 live measurement through the mounted WinFsp path (`Z:`) with
/// `std::fs` only — no `PoolEngine` open, no pool/mount mutation.
///
/// Contract:
/// - all writes stay inside `dir` (the caller-created
///   `Z:\.wup_live_bench_<ts>`); the directory must already exist and be
///   empty (pre-existing content aborts, so a wrong path can never be
///   measured-and-deleted by mistake);
/// - the file payload is the same xorshift stream as the offline harness
///   ([`fill`]/[`fnv1a`], `PAYLOAD_SEED`), so live numbers stay comparable
///   and the big read needs no stored copy (stream regeneration);
/// - small files: create+write+close timed per file, first 8 bytes tag the
///   index, first/last spot-checked via `read` before deletion (same shape
///   as offline Phase 1, minus attrs which `std::fs` exposes no API for);
/// - deletes are timed per file and the directory is asserted empty after;
/// - the committed set waits `WUP_BENCH_COMMIT_WAIT_SECS` (default 5) so
///   the delete runs against committed entries, not just cache;
/// - big writes use 1 MiB sequential chunks; client windows come from
///   write-call samples while a sampler thread records physical member
///   free-space deltas for the background USB destage rate/CV (the client
///   path can hide inside the 512 MiB RAM cache, so the sampler is the
///   only way to observe real USB streaming from `Z:`);
/// - big read is hash-verified against the write hash and throws on
///   mismatch, stopping for product-bug reporting instead of continuing.
fn run_live_bench(dir: &Path) -> Result<()> {
    let started = Instant::now();
    let small_count = env_usize("WUP_BENCH_SMALL_COUNT", 1000);
    let small_bytes = env_usize("WUP_BENCH_SMALL_BYTES", 4096);
    let committed_count = env_usize("WUP_BENCH_COMMITTED_COUNT", 200);
    let big_mib = env_usize("WUP_BENCH_BIG_MIB", 256);
    let commit_wait_secs = env_usize("WUP_BENCH_COMMIT_WAIT_SECS", 5);
    let chunk_bytes = env_usize("WUP_BENCH_CHUNK_MIB", 1) * MIB;
    // T19 contract: `--live-sync` (or WUP_BENCH_LIVE_SYNC=1) makes every
    // small-file create call File::sync_all() (= FlushFileBuffers on Windows,
    // the Explorer CopyFileEx pattern) before close, so the live numbers
    // measure the flush path instead of close-only writes. Default off keeps
    // the T14 baseline comparable.
    let live_sync = env::args_os().any(|a| a == "--live-sync")
        || env::var("WUP_BENCH_LIVE_SYNC")
            .map(|v| v == "1")
            .unwrap_or(false);

    if !dir.is_dir() {
        return Err(format!("live dir does not exist: {}", dir.display()).into());
    }
    if fs::read_dir(dir)?.next().is_some() {
        return Err(format!(
            "live dir must be empty before measurement: {}",
            dir.display()
        )
        .into());
    }
    println!(
        "BENCH_LIVE_CONFIG dir={} small_count={small_count} small_bytes={small_bytes} committed_count={committed_count} big_mib={big_mib} chunk_mib={} commit_wait_s={commit_wait_secs} sync={} mode=live-winfsp",
        dir.display(),
        chunk_bytes / MIB,
        if live_sync { "flushfilebuffers" } else { "close-only" }
    );

    // ---- Phase 1: small-file create/write/close -------------------------
    let small_dir = dir.join("small");
    fs::create_dir(&small_dir)?;
    let mut payload = vec![0u8; small_bytes];
    let mut seed = PAYLOAD_SEED;
    fill(&mut payload, &mut seed);
    let mut create_lat_ms: Vec<f64> = Vec::with_capacity(small_count);
    let t0 = Instant::now();
    for i in 0..small_count {
        let call = Instant::now();
        let mut data = payload.clone();
        data[..8].copy_from_slice(&(i as u64).to_le_bytes());
        let path = small_dir.join(format!("f-{i:05}.bin"));
        let mut file = File::create(&path)?;
        file.write_all(&data)?;
        // T19: Explorer-pattern measurement — FlushFileBuffers per file.
        if live_sync {
            file.sync_all()?;
        }
        drop(file);
        create_lat_ms.push(call.elapsed().as_secs_f64() * 1000.0);
    }
    let create_s = t0.elapsed().as_secs_f64();
    create_lat_ms.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let small_total = (small_count * small_bytes) as u64;
    println!(
        "BENCH_SMALL_CREATE files={small_count} bytes={small_total} elapsed_s={create_s:.3} ops_s={:.0} mb_s={:.1} p50_ms={:.3} p99_ms={:.3}",
        small_count as f64 / create_s,
        small_total as f64 / 1_000_000.0 / create_s,
        percentile_ms(&create_lat_ms, 50.0),
        percentile_ms(&create_lat_ms, 99.0),
    );
    // Spot-check first and last file content before they become the delete set.
    for i in [0usize, small_count.saturating_sub(1)] {
        if small_count == 0 {
            break;
        }
        let mut buf = vec![0u8; small_bytes];
        let path = small_dir.join(format!("f-{i:05}.bin"));
        File::open(&path)?.read_exact(&mut buf)?;
        if buf[..8] != (i as u64).to_le_bytes() || buf[8..] != payload[8..] {
            return Err(format!("live small file {i} content mismatch").into());
        }
    }
    println!("BENCH_SMALL_SPOTCHECK ok");

    // ---- Phase 2a: immediate batch delete ---------------------------------
    let (delete_count, delete_s, delete_lat_ms) = delete_files_timed(&small_dir)?;
    println!(
        "BENCH_SMALL_DELETE_IMMEDIATE files={delete_count} elapsed_s={delete_s:.3} files_s={:.0} p50_ms={:.3} p99_ms={:.3} max_ms={:.3}",
        delete_count as f64 / delete_s.max(f64::MIN_POSITIVE),
        percentile_ms(&delete_lat_ms, 50.0),
        percentile_ms(&delete_lat_ms, 99.0),
        delete_lat_ms.last().copied().unwrap_or(f64::NAN),
    );

    // ---- Phase 2b: committed set (create, wait, delete) -------------------
    let committed_dir = dir.join("committed");
    fs::create_dir(&committed_dir)?;
    let mut c_lat: Vec<f64> = Vec::with_capacity(committed_count);
    let t0 = Instant::now();
    for i in 0..committed_count {
        let call = Instant::now();
        let mut data = payload.clone();
        data[..8].copy_from_slice(&(i as u64).to_le_bytes());
        let path = committed_dir.join(format!("c-{i:05}.bin"));
        let mut file = File::create(&path)?;
        file.write_all(&data)?;
        // T19: same FlushFileBuffers-per-file contract as Phase 1.
        if live_sync {
            file.sync_all()?;
        }
        drop(file);
        c_lat.push(call.elapsed().as_secs_f64() * 1000.0);
    }
    let c_s = t0.elapsed().as_secs_f64();
    c_lat.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    println!(
        "BENCH_COMMITTED_CREATE files={committed_count} bytes={} elapsed_s={c_s:.3} ops_s={:.0} p50_ms={:.3} p99_ms={:.3}",
        (committed_count * small_bytes) as u64,
        committed_count as f64 / c_s.max(f64::MIN_POSITIVE),
        percentile_ms(&c_lat, 50.0),
        percentile_ms(&c_lat, 99.0),
    );
    let wait_start = Instant::now();
    std::thread::sleep(Duration::from_secs(commit_wait_secs as u64));
    println!(
        "BENCH_COMMIT_WAIT waited_s={:.3}",
        wait_start.elapsed().as_secs_f64()
    );
    let (c_delete_count, c_delete_s, c_delete_lat) = delete_files_timed(&committed_dir)?;
    println!(
        "BENCH_SMALL_DELETE_COMMITTED files={c_delete_count} elapsed_s={c_delete_s:.3} files_s={:.0} p50_ms={:.3} p99_ms={:.3} max_ms={:.3}",
        c_delete_count as f64 / c_delete_s.max(f64::MIN_POSITIVE),
        percentile_ms(&c_delete_lat, 50.0),
        percentile_ms(&c_delete_lat, 99.0),
        c_delete_lat.last().copied().unwrap_or(f64::NAN),
    );

    // ---- Phase 3: big sequential write + physical sampling ----------------
    let big_bytes = big_mib * MIB;
    let big_hash = live_big_write(dir, big_bytes, chunk_bytes)?;
    // Second big size (4x) when BIG_MIB is the 256 default; explicit
    // WUP_BENCH_BIG2_MIB overrides, 0 disables.
    let big2_mib = env_usize("WUP_BENCH_BIG2_MIB", 1024);
    if big2_mib > 0 && big2_mib != big_mib {
        let _ = live_big_write(dir, big2_mib * MIB, chunk_bytes)?;
    }

    // ---- Phase 4: big sequential read (hash-verified) --------------------
    live_big_read(dir, big_mib, big_bytes, chunk_bytes, big_hash)?;

    println!(
        "BENCH_LIVE_DONE total_s={:.2}",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

/// Timed per-file delete of every entry in `dir` (names sorted), returning
/// (count, elapsed_s, sorted per-call latencies_ms). Asserts the directory
/// is empty afterwards — same guarantee as the offline delete phase.
fn delete_files_timed(dir: &Path) -> Result<(usize, f64, Vec<f64>)> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .collect();
    paths.sort();
    let mut lat = Vec::with_capacity(paths.len());
    let t0 = Instant::now();
    for path in &paths {
        let call = Instant::now();
        fs::remove_file(path)?;
        lat.push(call.elapsed().as_secs_f64() * 1000.0);
    }
    let elapsed = t0.elapsed().as_secs_f64();
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    if fs::read_dir(dir)?.next().is_some() {
        return Err(format!("directory not empty after delete: {}", dir.display()).into());
    }
    Ok((paths.len(), elapsed, lat))
}

/// Live big sequential write: 1 MiB chunks of xorshift data, FNV-1a over
/// written bytes, client 1-second windows plus sampler-based physical
/// windows (total run and drain tail). Returns the write hash for the
/// read-phase comparison. See `run_live_bench` for the contract; the file
/// is named `big-<mib>.bin` inside `dir` and left for the read phase.
fn live_big_write(dir: &Path, bytes: usize, chunk_bytes: usize) -> Result<u64> {
    let mib = bytes / MIB;
    let path = dir.join(format!("big-{mib}.bin"));
    let stop = Arc::new(AtomicBool::new(false));
    let sampler_start = Instant::now();
    let sampler = start_physical_sampler(Arc::clone(&stop), sampler_start);
    let mut block = vec![0u8; chunk_bytes];
    let mut state = PAYLOAD_SEED;
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut samples: Vec<(f64, u64)> = Vec::new();
    let t0 = Instant::now();
    {
        let mut file = File::create(&path)?;
        let mut offset: u64 = 0;
        while (offset as usize) < bytes {
            fill(&mut block, &mut state);
            hash = fnv1a(hash, &block);
            file.write_all(&block)?;
            offset += block.len() as u64;
            samples.push((t0.elapsed().as_secs_f64(), offset));
        }
        file.sync_all()?;
    }
    let write_s = t0.elapsed().as_secs_f64();
    let write_stats = window_stats(&samples, 1.0);
    println!(
        "BENCH_BIG_WRITE bytes={bytes} elapsed_s={write_s:.3} mib_s={:.1} {} write_hash={hash:016x}",
        bytes as f64 / MIB as f64 / write_s,
        fmt_windows(&write_stats),
    );
    // Drain tail: wait for physical free space to settle (stable 3x1s, cap
    // 120 s so the whole live run stays inside the caller's timeout).
    // Contract: `None` (no WUP volumes visible, e.g. local smoke dirs)
    // counts as stable — there is nothing physical to wait for; the
    // previous `now.is_some()` guard made stable unreachable and the loop
    // only exited at the cap. Reason: sampler evidence is optional, the
    // client-side windows are always reported.
    let mut prev: Option<u64> = None;
    let mut stable = 0usize;
    let drain_t0 = Instant::now();
    let mut timed_out = false;
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let now = wup_free_total();
        if now == prev {
            stable += 1;
        } else {
            stable = 0;
            prev = now;
        }
        if stable >= 3 {
            break;
        }
        if drain_t0.elapsed().as_secs() > 120 {
            timed_out = true;
            break;
        }
    }
    let drain_s = drain_t0.elapsed().as_secs_f64();
    stop.store(true, Ordering::SeqCst);
    let phys_samples = sampler.join().unwrap_or_default();
    let total_s = sampler_start.elapsed().as_secs_f64();
    let phys_total = phys_samples.last().map(|(_, b)| *b).unwrap_or(0);
    let phys_stats = window_stats(&phys_samples, 1.0);
    println!(
        "BENCH_BIG_PHYSICAL_TOTAL bytes={bytes} physical_bytes={phys_total} elapsed_s={total_s:.3} physical_mib_s={:.1} drain_tail_s={drain_s:.3} timed_out={timed_out} {}",
        phys_total as f64 / MIB as f64 / total_s.max(f64::MIN_POSITIVE),
        fmt_windows(&phys_stats),
    );
    // Drain-only windows: rebase sample times/bytes at write completion.
    let drain_samples: Vec<(f64, u64)> = {
        let base_time = write_s;
        let base_bytes = phys_samples
            .iter()
            .rev()
            .find(|(t, _)| *t <= base_time)
            .map(|(_, b)| *b)
            .unwrap_or(0);
        phys_samples
            .iter()
            .filter(|(t, _)| *t >= base_time)
            .map(|(t, b)| (t - base_time, b.saturating_sub(base_bytes)))
            .collect()
    };
    let drain_stats = window_stats(&drain_samples, 1.0);
    let drain_phys = drain_samples.last().map(|(_, b)| *b).unwrap_or(0);
    println!(
        "BENCH_BIG_PHYSICAL_DRAIN bytes={bytes} physical_bytes={drain_phys} elapsed_s={drain_s:.3} physical_mib_s={:.1} {}",
        drain_phys as f64 / MIB as f64 / drain_s.max(f64::MIN_POSITIVE),
        fmt_windows(&drain_stats),
    );
    Ok(hash)
}

/// Live big sequential read: streams `big-<mib>.bin`, FNV-1a compared
/// against the write-phase hash. Mismatch returns Err (product-bug stop).
fn live_big_read(
    dir: &Path,
    mib: usize,
    bytes: usize,
    chunk_bytes: usize,
    expected_hash: u64,
) -> Result<()> {
    let path = dir.join(format!("big-{mib}.bin"));
    let mut file = File::open(&path)?;
    let mut block = vec![0u8; chunk_bytes];
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut samples: Vec<(f64, u64)> = Vec::new();
    let t0 = Instant::now();
    let mut offset: u64 = 0;
    while (offset as usize) < bytes {
        let want = chunk_bytes.min(bytes - offset as usize);
        file.read_exact(&mut block[..want])?;
        hash = fnv1a(hash, &block[..want]);
        offset += want as u64;
        samples.push((t0.elapsed().as_secs_f64(), offset));
    }
    let read_s = t0.elapsed().as_secs_f64();
    let stats = window_stats(&samples, 1.0);
    let matched = hash == expected_hash;
    println!(
        "BENCH_BIG_READ bytes={bytes} elapsed_s={read_s:.3} mib_s={:.1} {} read_hash={hash:016x} expected_hash={expected_hash:016x} hash_match={matched}",
        bytes as f64 / MIB as f64 / read_s,
        fmt_windows(&stats),
    );
    if !matched {
        return Err(format!(
            "live big read hash mismatch bytes={bytes} read={hash:016x} expected={expected_hash:016x}"
        )
        .into());
    }
    Ok(())
}

fn bench_all(
    pool: &PoolEngine,
    small_count: usize,
    small_bytes: usize,
    big_bytes: usize,
    chunk_bytes: usize,
) -> Result<()> {
    // ---- Phase 1: small-file create + write + attrs ----------------------
    pool.create_dir("small", 0)?;
    let mut payload = vec![0u8; small_bytes];
    let mut seed = PAYLOAD_SEED;
    fill(&mut payload, &mut seed);
    let names: Vec<String> = (0..small_count)
        .map(|i| format!("small/f-{i:05}.bin"))
        .collect();

    let mut create_lat_ms: Vec<f64> = Vec::with_capacity(small_count);
    let t0 = Instant::now();
    for (i, name) in names.iter().enumerate() {
        let call = Instant::now();
        let node = pool.create_file(name, 0x20)?;
        // Tag the first 8 bytes with the file index so spot checks are exact.
        let mut data = payload.clone();
        data[..8].copy_from_slice(&(i as u64).to_le_bytes());
        let written = pool.write_at(node.id, 0, &data)?;
        if written != small_bytes {
            return Err(format!("short write on {name}: {written}/{small_bytes}").into());
        }
        pool.set_file_times_and_attrs(node.id, Some(0x21), None, Some(1000 + i as i64), None)?;
        create_lat_ms.push(call.elapsed().as_secs_f64() * 1000.0);
    }
    let create_s = t0.elapsed().as_secs_f64();
    create_lat_ms.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let small_total_bytes = small_count * small_bytes;
    println!(
        "BENCH_SMALL_CREATE files={small_count} bytes={small_total_bytes} elapsed_s={create_s:.3} ops_s={:.0} mb_s={:.1} p50_ms={:.3} p99_ms={:.3}",
        small_count as f64 / create_s,
        small_total_bytes as f64 / 1_000_000.0 / create_s,
        percentile_ms(&create_lat_ms, 50.0),
        percentile_ms(&create_lat_ms, 99.0),
    );

    // Spot-check first and last file content before they become the delete set.
    for i in [0usize, small_count.saturating_sub(1)] {
        if small_count == 0 {
            break;
        }
        let entry = pool.stat_path(&names[i])?;
        let mut buf = vec![0u8; small_bytes];
        let n = pool.read_at(entry.id, 0, &mut buf)?;
        if n != small_bytes || buf[..8] != (i as u64).to_le_bytes() || buf[8..] != payload[8..] {
            return Err(format!("small file {i} content mismatch before delete").into());
        }
    }

    let syncs_before = member_syncs(pool);
    let t0 = Instant::now();
    pool.drain_all()?;
    println!(
        "BENCH_SMALL_DRAIN elapsed_s={:.3} member_syncs_delta={}",
        t0.elapsed().as_secs_f64(),
        member_syncs(pool).saturating_sub(syncs_before)
    );

    // ---- Phase 2: batch delete of committed files ------------------------
    let mut delete_lat_ms: Vec<f64> = Vec::with_capacity(names.len());
    let t0 = Instant::now();
    for name in &names {
        let call = Instant::now();
        pool.delete_path(name)?;
        delete_lat_ms.push(call.elapsed().as_secs_f64() * 1000.0);
    }
    let delete_s = t0.elapsed().as_secs_f64();
    delete_lat_ms.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    println!(
        "BENCH_SMALL_DELETE files={} elapsed_s={delete_s:.3} files_s={:.0} p50_ms={:.3} p99_ms={:.3} max_ms={:.3}",
        names.len(),
        names.len() as f64 / delete_s,
        percentile_ms(&delete_lat_ms, 50.0),
        percentile_ms(&delete_lat_ms, 99.0),
        delete_lat_ms.last().copied().unwrap_or(f64::NAN),
    );

    let syncs_before = member_syncs(pool);
    let t0 = Instant::now();
    pool.drain_all()?;
    println!(
        "BENCH_DELETE_DRAIN elapsed_s={:.3} member_syncs_delta={}",
        t0.elapsed().as_secs_f64(),
        member_syncs(pool).saturating_sub(syncs_before)
    );
    if !pool.list_dir("small")?.is_empty() {
        return Err("small directory not empty after delete phase".into());
    }

    // ---- Phase 3a: large sequential write ---------------------------------
    let big = pool.create_file("big.bin", 0)?;
    let mut block = vec![0u8; chunk_bytes];
    let mut state = PAYLOAD_SEED;
    let mut write_hash = 0xcbf2_9ce4_8422_2325u64;
    let mut write_samples: Vec<(f64, u64)> = Vec::new();
    // No pre-write baseline is taken here: drain progress is measured from
    // the committed-bytes counter delta at drain_all start (see
    // measure_drain_windows), so background commits during the write phase
    // cannot skew the drain windows either way.
    let t0 = Instant::now();
    let mut offset = 0u64;
    while (offset as usize) < big_bytes {
        fill(&mut block, &mut state);
        write_hash = fnv1a(write_hash, &block);
        let written = pool.write_at(big.id, offset, &block)?;
        if written != block.len() {
            return Err(format!("short sequential write at {offset}: {written}").into());
        }
        offset += written as u64;
        write_samples.push((t0.elapsed().as_secs_f64(), offset));
    }
    let write_s = t0.elapsed().as_secs_f64();
    let write_stats = window_stats(&write_samples, 1.0);
    println!(
        "BENCH_BIG_WRITE bytes={big_bytes} elapsed_s={write_s:.3} mib_s={:.1} {} write_hash={write_hash:016x}",
        big_bytes as f64 / MIB as f64 / write_s,
        fmt_windows(&write_stats),
    );

    // Drain-inclusive windows: client writes can hide inside the 512 MiB RAM
    // cache, so sample (elapsed, committed bytes) while drain_all() runs on a
    // scoped thread. Loop exit is driven by the drain_done flag (plus a
    // committed>=big_bytes fast path), never by the byte counter alone --
    // background destage counters captured mid-write would otherwise make
    // the delta permanently short (previous infinite-loop bug).
    //
    // Measure progress relative to the start of the explicit drain.
    let syncs_before = member_syncs(pool);
    let (drain_s, drain_stats, drain_committed, physical_stats, physical_written) =
        measure_drain_windows(pool)?;
    println!(
        "BENCH_BIG_WRITE_DRAIN bytes={big_bytes} committed_during_drain={drain_committed} elapsed_s={drain_s:.3} mib_s={:.1} {} member_syncs_delta={} physical_written_during_drain={physical_written} physical_mib_s={:.1} {}",
        drain_committed as f64 / MIB as f64 / drain_s.max(f64::MIN_POSITIVE),
        fmt_windows(&drain_stats),
        member_syncs(pool).saturating_sub(syncs_before),
        physical_written as f64 / MIB as f64 / drain_s.max(f64::MIN_POSITIVE),
        fmt_windows(&physical_stats),
    );

    // ---- Phase 3b: large sequential read (hash-verified) ------------------
    let mut read_hash = 0xcbf2_9ce4_8422_2325u64;
    let mut read_samples: Vec<(f64, u64)> = Vec::new();
    let t0 = Instant::now();
    let mut offset = 0u64;
    while (offset as usize) < big_bytes {
        let want = chunk_bytes.min(big_bytes - offset as usize);
        let n = pool.read_at(big.id, offset, &mut block[..want])?;
        if n != want {
            return Err(format!("short sequential read at {offset}: {n}/{want}").into());
        }
        read_hash = fnv1a(read_hash, &block[..want]);
        offset += n as u64;
        read_samples.push((t0.elapsed().as_secs_f64(), offset));
    }
    let read_s = t0.elapsed().as_secs_f64();
    if read_hash != write_hash {
        return Err("big file read hash differs from write hash".into());
    }
    let read_stats = window_stats(&read_samples, 1.0);
    println!(
        "BENCH_BIG_READ bytes={big_bytes} elapsed_s={read_s:.3} mib_s={:.1} {}",
        big_bytes as f64 / MIB as f64 / read_s,
        fmt_windows(&read_stats),
    );
    Ok(())
}

// The workload is append-only during this measurement. Extent bytes are
// cluster-rounded; physical member I/O is sampled separately.
fn committed_bytes(pool: &PoolEngine) -> u64 {
    pool.stats().logical_usb_bytes
}

fn member_syncs(pool: &PoolEngine) -> u64 {
    pool.stats().disks.iter().map(|disk| disk.sync_ops).sum()
}

fn physical_written_bytes(pool: &PoolEngine) -> u64 {
    pool.stats()
        .disks
        .iter()
        .map(|d| d.bytes_written)
        .sum::<u64>()
}

/// Sample allocated logical bytes and physical writes during the drain.
fn measure_drain_windows(pool: &PoolEngine) -> Result<(f64, WindowStats, u64, WindowStats, u64)> {
    let drain_done = Arc::new(AtomicBool::new(false));
    let (elapsed_s, samples, physical_samples) = std::thread::scope(|scope| {
        let committed0 = committed_bytes(pool);
        let physical0 = physical_written_bytes(pool);
        let flag = Arc::clone(&drain_done);
        let drainer = scope.spawn(move || {
            let result = pool.drain_all();
            flag.store(true, Ordering::SeqCst);
            result
        });
        let t0 = Instant::now();
        let mut samples: Vec<(f64, u64)> = Vec::new();
        let mut physical_samples: Vec<(f64, u64)> = Vec::new();
        loop {
            let stats = pool.stats();
            let committed = stats.logical_usb_bytes.saturating_sub(committed0);
            let physical: u64 = stats.disks.iter().map(|d| d.bytes_written).sum();
            let elapsed = t0.elapsed().as_secs_f64();
            samples.push((elapsed, committed));
            physical_samples.push((elapsed, physical.saturating_sub(physical0)));
            if drain_done.load(Ordering::SeqCst) || stats.staged_bytes == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let drain_result = drainer.join().map_err(|_| "drain thread panicked")?;
        // Final sample after drain completion so the last window is closed.
        let committed = committed_bytes(pool).saturating_sub(committed0);
        let physical = physical_written_bytes(pool).saturating_sub(physical0);
        let elapsed = t0.elapsed().as_secs_f64();
        samples.push((elapsed, committed));
        physical_samples.push((elapsed, physical));
        drain_result?;
        Ok::<(f64, Vec<(f64, u64)>, Vec<(f64, u64)>), Box<dyn Error>>((
            t0.elapsed().as_secs_f64(),
            samples,
            physical_samples,
        ))
    })?;
    let committed = samples.last().map(|(_, b)| *b).unwrap_or(0);
    let physical = physical_samples.last().map(|(_, b)| *b).unwrap_or(0);
    let stats = window_stats(&samples, 1.0);
    let physical_stats = window_stats(&physical_samples, 1.0);
    Ok((elapsed_s, stats, committed, physical_stats, physical))
}

/// Write and reopen a local RAID5 pool with uniform or heterogeneous quotas.
fn run_sim_scenario(scenario: &SimScenario) -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let work = scratch.path();
    let sim_bytes = env_usize("WUP_BENCH_SIM_MIB", 512) * MIB;
    let roots: Vec<_> = (0..scenario.quota_weights.len())
        .map(|id| work.join(format!("member-{id}")))
        .collect();
    let quota_unit = (sim_bytes as u64).div_ceil(100).max(4 * MIB as u64);
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            pool_name: "wup_speed_bench_sim".into(),
            raid_mode: RaidMode::Raid5,
            meta_dir: Some(work.join("local")),
            ram_cache_bytes: RAM_CACHE_BYTES,
            max_cache_bytes: MAX_CACHE_BYTES,
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            member_quotas_bytes: scenario
                .quota_weights
                .into_iter()
                .enumerate()
                .map(|(id, weight)| (id as u32, weight * quota_unit))
                .collect(),
            ..Default::default()
        },
    )?;
    let pool = PoolEngine::open(&roots)?;
    let measured = sim_write_once(&pool, scenario.name, sim_bytes);
    let closed = pool.shutdown();
    drop(pool);
    measured?;
    closed?;
    let reopened =
        PoolEngine::open_with_options(&roots, PoolOpenOptions::default().with_read_only(true))?;
    verify_sim_file(&reopened, "sim.bin", sim_bytes, MIB)?;
    reopened.shutdown()?;
    println!("BENCH_SIM_DONE scenario={}", scenario.name);
    Ok(())
}

fn sim_write_once(pool: &PoolEngine, scenario: &str, sim_bytes: usize) -> Result<()> {
    let chunk_bytes = MIB;
    let file = pool.create_file("sim.bin", 0)?;
    let mut block = vec![0u8; chunk_bytes];
    let mut state = PAYLOAD_SEED;
    let mut write_hash = 0xcbf2_9ce4_8422_2325u64;
    let mut write_samples: Vec<(f64, u64)> = Vec::new();
    let t0 = Instant::now();
    let mut offset = 0u64;
    while (offset as usize) < sim_bytes {
        fill(&mut block, &mut state);
        write_hash = fnv1a(write_hash, &block);
        let written = pool.write_at(file.id, offset, &block)?;
        if written != block.len() {
            return Err(format!("short sim write at {offset}: {written}").into());
        }
        offset += written as u64;
        write_samples.push((t0.elapsed().as_secs_f64(), offset));
    }
    let write_s = t0.elapsed().as_secs_f64();
    let write_stats = window_stats(&write_samples, 1.0);
    println!(
        "BENCH_SIM_WRITE scenario={scenario} bytes={sim_bytes} elapsed_s={write_s:.3} mib_s={:.1} {} write_hash={write_hash:016x}",
        sim_bytes as f64 / MIB as f64 / write_s,
        fmt_windows(&write_stats),
    );
    let syncs_before = member_syncs(pool);
    let (drain_s, drain_stats, drain_committed, physical_stats, physical_written) =
        measure_drain_windows(pool)?;
    println!(
        "BENCH_SIM_DRAIN scenario={scenario} bytes={sim_bytes} committed_during_drain={drain_committed} elapsed_s={drain_s:.3} mib_s={:.1} {} member_syncs_delta={} physical_written_during_drain={physical_written} physical_mib_s={:.1} {} write_hash={write_hash:016x}",
        drain_committed as f64 / MIB as f64 / drain_s.max(f64::MIN_POSITIVE),
        fmt_windows(&drain_stats),
        member_syncs(pool).saturating_sub(syncs_before),
        physical_written as f64 / MIB as f64 / drain_s.max(f64::MIN_POSITIVE),
        fmt_windows(&physical_stats),
    );
    Ok(())
}

/// Byte-exact streaming regeneration check of a sim file (same xorshift
/// stream as the writer; no whole-file buffering).
fn verify_sim_file(
    pool: &PoolEngine,
    name: &str,
    expected_bytes: usize,
    chunk_bytes: usize,
) -> Result<()> {
    let entry = pool.stat_path(name)?;
    if entry.size != expected_bytes as u64 {
        return Err(format!(
            "sim file {name} size {} != {expected_bytes} after reopen",
            entry.size
        )
        .into());
    }
    let mut state = PAYLOAD_SEED;
    let mut expected = vec![0u8; chunk_bytes];
    let mut actual = vec![0u8; chunk_bytes];
    let mut offset = 0u64;
    while (offset as usize) < expected_bytes {
        fill(&mut expected, &mut state);
        let want = chunk_bytes.min(expected_bytes - offset as usize);
        let n = pool.read_at(entry.id, offset, &mut actual[..want])?;
        if n != want || actual[..want] != expected[..want] {
            return Err(format!("sim file differs at offset {offset} after reopen").into());
        }
        offset += n as u64;
    }
    println!("BENCH_SIM_VERIFY reopen=ok bytes={expected_bytes}");
    Ok(())
}

fn verify_reopened(
    pool: &PoolEngine,
    small_count: usize,
    _small_bytes: usize,
    big_bytes: usize,
    chunk_bytes: usize,
) -> Result<()> {
    // Deleted small files must stay deleted after reopen.
    for i in 0..small_count {
        let name = format!("small/f-{i:05}.bin");
        match pool.stat_path(&name) {
            Err(PoolError::NotFound) => {}
            Ok(_) => return Err(format!("deleted file reappeared after reopen: {name}").into()),
            Err(error) => return Err(error.into()),
        }
    }
    // Byte-exact regeneration check of the big sequential file.
    let big = pool.stat_path("big.bin")?;
    if big.size != big_bytes as u64 {
        return Err(format!("big.bin size {} != {big_bytes} after reopen", big.size).into());
    }
    let mut state = PAYLOAD_SEED;
    let mut expected = vec![0u8; chunk_bytes];
    let mut actual = vec![0u8; chunk_bytes];
    let mut offset = 0u64;
    while (offset as usize) < big_bytes {
        fill(&mut expected, &mut state);
        let want = chunk_bytes.min(big_bytes - offset as usize);
        let n = pool.read_at(big.id, offset, &mut actual[..want])?;
        if n != want || actual[..want] != expected[..want] {
            return Err(format!("big.bin differs at offset {offset} after reopen").into());
        }
        offset += n as u64;
    }
    println!("BENCH_VERIFY reopen=ok big_verified_bytes={big_bytes} small_deleted={small_count}");
    Ok(())
}
