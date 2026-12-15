//! Set WINUSBPOOL_DELETE_BATCH=1 and WINUSBPOOL_PERF_GROUP_DELETE_SYNC=1 to group WAL syncs.
//! WINUSBPOOL_PERF_DELETE_4K=1 uses 4 KiB files instead of empty files in the delete pass.
//! Run against a fresh local metadata directory and fresh member directories.
//! Use the same size, file count, and WINUSBPOOL_DESTAGE_BATCH_MIB for comparisons.
//! The write wall time includes deterministic payload generation; write_calls_us does not.
//! Read latency is sampled until USB completion, including the background/drain period.
//! Cache pressure can trigger background writes even with the long drain-mode grace.
//! BG waits at most 15 minutes after writes return for all sequential bytes to commit.
//! WINUSBPOOL_PERF_CLEAN=1 also measures random 4 KiB reads from one clean SSD stage stripe.

use std::env;
use std::error::Error;
use std::fmt::Write as _;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::process::ExitCode;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, TryRecvError};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, PoolStatsSnapshot, RaidMode,
};

const MIB: usize = 1024 * 1024;
const STRIPE: usize = 256 * 1024;
const READ_INTERVAL: Duration = Duration::from_millis(10);
const BG_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const READ_FILE: &str = "read-4k.bin";
const WRITE_FILE: &str = "sequential.bin";
const CLEAN_FILE: &str = "clean-stage.bin";
const CLEAN_READ_SIZE: usize = 4096;
const CLEAN_READ_SAMPLES: usize = 1024;
const CLEAN_TIMEOUT: Duration = Duration::from_secs(60);
const PAYLOAD_SEED: u64 = 0x57ab_03fe_c903_21d1;
const USAGE: &str = "wup_perf <new_local_meta_dir> <size_mib> <file_count> <drain|bg> <new_member_dir>... (size_mib >= 64, 1 or 8 members)";

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn main() -> ExitCode {
    match run() {
        Ok(summary) => {
            println!("{summary}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("wup_perf: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<String> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let [meta, size, count, mode, members @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let raid = match members.len() {
        1 => RaidMode::Raid0,
        8 => RaidMode::Raid5,
        _ => return Err(USAGE.into()),
    };
    let bg = match mode.to_str() {
        Some("drain") => false,
        Some("bg") => true,
        _ => return Err(USAGE.into()),
    };
    let size_mib: u64 = size.to_str().ok_or(USAGE)?.parse()?;
    let size_bytes = size_mib
        .checked_mul(MIB as u64)
        .filter(|&bytes| size_mib >= 64 && bytes <= i64::MAX as u64)
        .ok_or("size_mib must be at least 64 and fit in the pool's file size range")?;
    let count: usize = count.to_str().ok_or(USAGE)?.parse()?;

    let meta = new_path(Path::new(meta))?;
    let roots = members
        .iter()
        .map(|root| new_path(Path::new(root)))
        .collect::<Result<Vec<_>>>()?;
    reserve_paths(&meta, &roots)?;

    let grace_secs = if bg { 0 } else { 24 * 60 * 60 };
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            pool_name: "wup_perf".into(),
            stripe_size: STRIPE,
            raid_mode: raid,
            force: false,
            meta_dir: Some(meta),
            cache_mode: CacheMode::WriteBack,
            ram_cache_bytes: 128 * MIB as u64,
            max_cache_bytes: 256 * MIB as u64,
            destage_grace_secs: grace_secs,
            compression: CompressionCodec::None,
            payload_mask: false,
            allow_shared_device_for_test: false,
            auto_tier: AutoTierConfig {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        },
    )?;

    let batch_mib = match env::var("WINUSBPOOL_DESTAGE_BATCH_MIB").as_deref() {
        Ok("8") => 8,
        Ok("16") => 16,
        _ => 4,
    };
    let mut summary = format!(
        "SUMMARY mode={} raid={} members={} size_mib={size_mib} files={count} batch_mib={batch_mib}",
        if bg { "bg" } else { "drain" },
        if raid == RaidMode::Raid5 { "raid5" } else { "raid0" },
        roots.len(),
    );

    let mut read_payload = [0; 4096];
    let mut read_seed = 0x3ed4_2ca1_005d_b122;
    fill(&mut read_payload, &mut read_seed);
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            destage_grace_ms: Some(grace_secs * 1000),
            group_delete_sync: env::var("WINUSBPOOL_PERF_GROUP_DELETE_SYNC").as_deref() == Ok("1"),
            ..Default::default()
        },
    )?;
    let measured = (|| {
        bench_stream(&pool, &read_payload, size_bytes, bg, &mut summary)?;
        if count != 0 {
            bench_delete_files(&pool, count, &mut summary)?;
        }
        Ok(())
    })();
    if let Err(error) = measured {
        if let Err(close_error) = pool.shutdown_with_mode(false) {
            eprintln!("wup_perf: closing after benchmark error: {close_error}");
        }
        return Err(error);
    }
    pool.shutdown()?;
    drop(pool);

    let reopened =
        PoolEngine::open_with_options(&roots, PoolOpenOptions::default().with_read_only(true))?;
    let verified = verify(&reopened, &read_payload, size_bytes, count, &mut summary);
    let closed = reopened.shutdown();
    verified?;
    closed?;
    if env::var("WINUSBPOOL_PERF_CLEAN").as_deref() == Ok("1") {
        drop(reopened);
        let clean_pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                // Give flush_file time to spill the RAM stripe before background destage.
                destage_grace_ms: Some(2000),
                ..Default::default()
            },
        )?;
        let measured = bench_clean_stage(&clean_pool, &mut summary);
        let closed = clean_pool.shutdown_with_mode(measured.is_ok());
        measured?;
        closed?;
    }
    Ok(summary)
}

fn new_path(path: &Path) -> Result<PathBuf> {
    let path = std::path::absolute(path)?;
    if path.components().any(|part| part == Component::ParentDir) {
        return Err(format!("use a new path without '..': {}", path.display()).into());
    }
    for ancestor in path.ancestors() {
        match fs::symlink_metadata(ancestor) {
            Ok(_) if ancestor == path => {
                return Err(format!("path already exists: {}", path.display()).into());
            }
            Ok(_) => {
                let parent = fs::canonicalize(ancestor)?;
                if !fs::metadata(&parent)?.is_dir() {
                    return Err(format!("parent is not a directory: {}", parent.display()).into());
                }
                return Ok(parent.join(path.strip_prefix(ancestor)?));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("checking {}: {error}", ancestor.display()).into()),
        }
    }
    Err(format!("no existing parent for {}", path.display()).into())
}

fn reserve_paths(meta: &Path, roots: &[PathBuf]) -> Result<()> {
    let paths: Vec<_> = std::iter::once(meta)
        .chain(roots.iter().map(PathBuf::as_path))
        .collect();
    let comparison: Vec<_> = paths
        .iter()
        .map(|path| {
            if cfg!(windows) {
                PathBuf::from(path.to_string_lossy().to_lowercase())
            } else {
                path.to_path_buf()
            }
        })
        .collect();
    for (index, path) in comparison.iter().enumerate() {
        if comparison[..index]
            .iter()
            .any(|other| path.starts_with(other) || other.starts_with(path))
        {
            return Err(format!("benchmark paths overlap: {}", paths[index].display()).into());
        }
    }
    for path in paths {
        fs::create_dir_all(path.parent().ok_or("missing benchmark directory parent")?)?;
        // Unlike create_dir_all, create_dir fails if the destination appeared after preflight.
        fs::create_dir(path).map_err(|error| format!("creating {}: {error}", path.display()))?;
    }
    Ok(())
}

fn fill(buf: &mut [u8], state: &mut u64) {
    for word in buf.chunks_exact_mut(8) {
        *state ^= *state >> 12;
        *state ^= *state << 25;
        *state ^= *state >> 27;
        word.copy_from_slice(&state.wrapping_mul(0x2545_f491_4f6c_dd1d).to_le_bytes());
    }
}

fn write_exact(pool: &PoolEngine, id: u64, offset: u64, bytes: &[u8]) -> Result<()> {
    let written = pool.write_at(id, offset, bytes)?;
    if written != bytes.len() {
        return Err(format!("short write to file {id} at {offset}: {written} bytes").into());
    }
    Ok(())
}

fn read_exact(pool: &PoolEngine, id: u64, offset: u64, buf: &mut [u8]) -> Result<()> {
    let read = pool.read_at(id, offset, buf)?;
    if read != buf.len() {
        return Err(format!("short read from file {id} at {offset}: {read} bytes").into());
    }
    Ok(())
}

fn sample_reads(
    pool: &PoolEngine,
    id: u64,
    expected: &[u8; 4096],
    stop: Receiver<()>,
) -> Result<Vec<(Instant, Duration)>> {
    let mut buf = [0; 4096];
    let mut samples = Vec::new();
    while let Err(TryRecvError::Empty) = stop.try_recv() {
        let start = Instant::now();
        read_exact(pool, id, 0, &mut buf)?;
        let end = Instant::now();
        if &buf != expected {
            return Err("4 KiB read returned different bytes during sequential writes".into());
        }
        samples.push((start, end - start));
        let until_next_read = READ_INTERVAL.saturating_sub(start.elapsed());
        if stop.recv_timeout(until_next_read) != Err(RecvTimeoutError::Timeout) {
            break;
        }
    }
    Ok(samples)
}

fn bench_stream(
    pool: &PoolEngine,
    read_payload: &[u8; 4096],
    size_bytes: u64,
    bg: bool,
    summary: &mut String,
) -> Result<()> {
    // Schedule the snapshot API's initial refresh before benchmark setup I/O.
    pool.stats_snapshot(Duration::MAX);
    let read_id = pool.create_file(READ_FILE, 0)?.id;
    write_exact(pool, read_id, 0, read_payload)?;
    pool.drain_cache()?;
    let write_id = pool.create_file(WRITE_FILE, 0)?.id;
    let before = pool.stats_snapshot(Duration::MAX);
    let mut block = vec![0; MIB];
    let ((write_calls, returned, committed, drained), read_samples) = thread::scope(|scope| {
        let (stop, signal) = mpsc::channel();
        let start = Instant::now();
        let reader = thread::Builder::new().spawn_scoped(scope, move || {
            sample_reads(pool, read_id, read_payload, signal).map_err(|error| error.to_string())
        })?;
        let writing = (|| -> Result<Duration> {
            let mut state = PAYLOAD_SEED;
            let mut calls = Duration::ZERO;
            for offset in (0..size_bytes).step_by(MIB) {
                fill(&mut block, &mut state);
                let call = Instant::now();
                write_exact(pool, write_id, offset, &block)?;
                calls += call.elapsed();
            }
            Ok(calls)
        })();
        let last_write = Instant::now();
        let completion = writing.and_then(|calls| {
            let committed = if bg {
                wait_background(pool, &before, size_bytes)?;
                Some(start.elapsed())
            } else {
                None
            };
            pool.drain_cache()?;
            Ok((calls, last_write - start, committed, start.elapsed()))
        });
        drop(stop);
        let reads = reader.join().map_err(|_| "read sampler panicked")?;
        let times = completion?;
        let samples = reads?
            .into_iter()
            .map(|(_, duration)| duration)
            .collect::<Vec<_>>();
        Ok::<_, Box<dyn Error>>((times, samples))
    })?;

    let after = pool.stats_snapshot(Duration::MAX);
    let committed_bytes = after.destage_committed_bytes - before.destage_committed_bytes;
    if committed_bytes != size_bytes || after.pending_dirty_stripes != 0 {
        return Err(format!(
            "after drain: committed {committed_bytes}/{size_bytes} bytes, {} dirty stripes",
            after.pending_dirty_stripes,
        ).into());
    }
    let read_count = read_samples.len();
    let read_p95 = p95_us(read_samples).ok_or("no 4 KiB read started during the write window")?;
    write!(
        summary,
        " write_return_us={} write_calls_us={} completion_us={} write_mib_s={:.2} completion_mib_s={:.2} read_4k_samples={read_count} read_4k_p95_us={read_p95}",
        returned.as_micros(), write_calls.as_micros(), drained.as_micros(),
        rate(size_bytes as f64 / MIB as f64, returned), rate(size_bytes as f64 / MIB as f64, drained),
    )?;
    if let Some(committed) = committed {
        write!(summary, " bg_commit_observed_us={}", committed.as_micros())?;
    }
    append_stats(summary, &before, &after)?;
    Ok(())
}

fn wait_background(pool: &PoolEngine, before: &PoolStatsSnapshot, size_bytes: u64) -> Result<()> {
    let start = Instant::now();
    loop {
        if pool.is_faulted() {
            return Err(format!("background destage fault: {:?}", pool.last_fault()).into());
        }
        let stats = pool.stats_snapshot(Duration::MAX);
        let committed = stats.destage_committed_bytes - before.destage_committed_bytes;
        if stats.pending_dirty_stripes == 0 && committed == size_bytes {
            return Ok(());
        }
        if start.elapsed() >= BG_TIMEOUT {
            return Err(format!(
                "background destage timed out: committed {committed}/{size_bytes} bytes, {} dirty stripes",
                stats.pending_dirty_stripes,
            ).into());
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn bench_clean_stage(pool: &PoolEngine, summary: &mut String) -> Result<()> {
    let mut payload = vec![0; STRIPE];
    let mut payload_seed = 0xbdc4_27ae_3952_f601;
    fill(&mut payload, &mut payload_seed);
    let id = pool.create_file(CLEAN_FILE, 0)?.id;
    write_exact(pool, id, 0, &payload)?;
    pool.flush_file(id)?;

    let deadline = Instant::now() + CLEAN_TIMEOUT;
    let before = loop {
        if pool.is_faulted() {
            return Err(format!("clean stage destage fault: {:?}", pool.last_fault()).into());
        }
        let stats = pool.stats_snapshot(Duration::MAX);
        let clean_stage_bytes = stats.clean_cache_bytes - stats.ram_clean_bytes;
        if stats.pending_dirty_stripes == 0
            && stats.pending_stage_bytes == 0
            && clean_stage_bytes == STRIPE as u64
        {
            break stats;
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return Err(format!(
                "clean stage timed out: {} dirty stripes, {} pending stage bytes, {clean_stage_bytes} clean stage bytes",
                stats.pending_dirty_stripes, stats.pending_stage_bytes,
            ).into());
        };
        thread::sleep(READ_INTERVAL.min(remaining));
    };

    let mut seed = 0x32d4_a807_fb05_219b;
    let mut random = [0; 8];
    let mut actual = [0; CLEAN_READ_SIZE];
    let mut samples = Vec::with_capacity(CLEAN_READ_SAMPLES);
    let start = Instant::now();
    for _ in 0..CLEAN_READ_SAMPLES {
        fill(&mut random, &mut seed);
        let block = u64::from_le_bytes(random) % (STRIPE / CLEAN_READ_SIZE) as u64;
        let offset = block as usize * CLEAN_READ_SIZE;
        let call = Instant::now();
        read_exact(pool, id, offset as u64, &mut actual)?;
        samples.push(call.elapsed());
        if actual != payload[offset..offset + CLEAN_READ_SIZE] {
            return Err(format!("clean stage read differs at offset {offset}").into());
        }
    }
    let elapsed = start.elapsed();
    let after = pool.stats_snapshot(Duration::MAX);
    let hits = after.clean_cache_hits - before.clean_cache_hits;
    let stage_bytes = after.stage_bytes_read - before.stage_bytes_read;
    // The aggregate hit counter includes RAM reads. Require stage bytes for every read.
    if hits != CLEAN_READ_SAMPLES as u64
        || stage_bytes != (CLEAN_READ_SAMPLES * CLEAN_READ_SIZE) as u64
    {
        return Err(format!(
            "expected {CLEAN_READ_SAMPLES} clean stage hits, got {hits} cache hits and {stage_bytes} stage bytes",
        ).into());
    }
    let p95 = p95_us(samples).ok_or("no clean stage reads sampled")?;
    write!(
        summary,
        " clean_read_4k_samples={CLEAN_READ_SAMPLES} clean_read_4k_elapsed_us={} clean_read_4k_p95_us={p95} clean_cache_hits={hits} clean_stage_bytes_read={stage_bytes} unlocked_clean_read_count={} unlocked_clean_read_retries={} unlocked_clean_read_us={}",
        elapsed.as_micros(),
        after.unlocked_clean_read_count - before.unlocked_clean_read_count,
        after.unlocked_clean_read_retries - before.unlocked_clean_read_retries,
        after.unlocked_clean_read_us - before.unlocked_clean_read_us,
    )?;
    Ok(())
}

fn append_stats(
    summary: &mut String,
    before: &PoolStatsSnapshot,
    after: &PoolStatsSnapshot,
) -> Result<()> {
    let mut shard_syncs = 0;
    let mut parity_syncs = 0;
    let mut member_bytes = 0;
    for (index, (first, last)) in before.disks.iter().zip(&after.disks).enumerate() {
        let shards = last.shard_sync_count - first.shard_sync_count;
        let parity = last.parity_sync_count - first.parity_sync_count;
        shard_syncs += shards;
        parity_syncs += parity;
        member_bytes += last.bytes_written - first.bytes_written;
        write!(summary, " member_{index}_shard_sync_count={shards} member_{index}_parity_sync_count={parity}")?;
    }
    write!(
        summary,
        " destage_batches={} destage_drain_batches={} destaged_bytes={} destage_committed_bytes={} destage_superseded_bytes={} stage_bytes_written={} member_bytes_written={member_bytes} shard_sync_count={shard_syncs} parity_sync_count={parity_syncs}",
        after.destage_batches - before.destage_batches,
        after.destage_drain_batches - before.destage_drain_batches,
        after.destaged_bytes - before.destaged_bytes,
        after.destage_committed_bytes - before.destage_committed_bytes,
        after.destage_superseded_bytes - before.destage_superseded_bytes,
        after.stage_bytes_written - before.stage_bytes_written,
    )?;
    Ok(())
}

fn empty_name(index: usize) -> String {
    format!("empty-{index}.bin")
}

fn rate(amount: f64, elapsed: Duration) -> f64 {
    amount / elapsed.max(Duration::from_nanos(1)).as_secs_f64()
}

fn p95_us(mut samples: Vec<Duration>) -> Option<u128> {
    let count = samples.len();
    let rank = (count - count / 20).checked_sub(1)?;
    Some(samples.select_nth_unstable(rank).1.as_micros())
}

fn bench_delete_files(pool: &PoolEngine, count: usize, summary: &mut String) -> Result<()> {
    let mut deletes = Vec::new();
    deletes.try_reserve_exact(count)?;
    let write_payload = env::var("WINUSBPOOL_PERF_DELETE_4K").as_deref() == Ok("1");
    let start = Instant::now();
    for index in 0..count {
        let entry = pool.create_file(&empty_name(index), 0)?;
        if write_payload && pool.write_at(entry.id, 0, &[0x5a; 4096])? != 4096 {
            return Err("short write while preparing deletion benchmark".into());
        }
    }
    let create = start.elapsed();
    pool.flush_all()?;
    if write_payload {
        pool.drain_cache()?;
    }
    write!(summary, " delete_file_bytes={}", if write_payload { 4096 } else { 0 })?;
    let create_with_flush = start.elapsed();
    let before = pool.stats().costs;

    let start = Instant::now();
    for index in 0..count {
        let name = empty_name(index);
        let call = Instant::now();
        pool.delete_path(&name)?;
        deletes.push(call.elapsed());
    }
    let delete = start.elapsed();
    pool.flush_all()?;
    let delete_with_flush = start.elapsed();
    let after = pool.stats().costs;
    write!(
        summary,
        " delete_meta_commits={} delete_meta_us={} delete_log_wait_us={} delete_lock_wait_us={}",
        after.metadata.commit.count - before.metadata.commit.count,
        after.metadata.commit.total_us - before.metadata.commit.total_us,
        after.recovery_replication_wait_us - before.recovery_replication_wait_us,
        after.state_lock.total_us - before.state_lock.total_us,
    )?;
    let delete_p95 = p95_us(deletes).ok_or("no file deletion sampled")?;
    write!(
        summary,
        " create_us={} create_with_flush_us={} create_files_s={:.2} create_with_flush_files_s={:.2} delete_us={} delete_with_flush_us={} delete_files_s={:.2} delete_with_flush_files_s={:.2} delete_p95_us={delete_p95}",
        create.as_micros(), create_with_flush.as_micros(), rate(count as f64, create), rate(count as f64, create_with_flush),
        delete.as_micros(), delete_with_flush.as_micros(), rate(count as f64, delete), rate(count as f64, delete_with_flush),
    )?;
    Ok(())
}

fn verify(
    pool: &PoolEngine,
    read_payload: &[u8; 4096],
    size_bytes: u64,
    count: usize,
    summary: &mut String,
) -> Result<()> {
    let read = pool.stat_path(READ_FILE)?;
    let sequential = pool.stat_path(WRITE_FILE)?;
    if read.size != read_payload.len() as u64 || sequential.size != size_bytes {
        return Err("file sizes differ after reopening the pool".into());
    }
    let mut actual = vec![0; MIB];
    read_exact(pool, read.id, 0, &mut actual[..read_payload.len()])?;
    if &actual[..read_payload.len()] != read_payload {
        return Err("4 KiB file differs after reopening the pool".into());
    }
    let mut expected = vec![0; MIB];
    let mut state = PAYLOAD_SEED;
    for offset in (0..size_bytes).step_by(MIB) {
        fill(&mut expected, &mut state);
        read_exact(pool, sequential.id, offset, &mut actual)?;
        if actual != expected {
            return Err(format!("sequential file differs at offset {offset} after reopening").into());
        }
    }
    for index in 0..count {
        let name = empty_name(index);
        match pool.stat_path(&name) {
            Err(PoolError::NotFound) => {}
            Ok(_) => return Err(format!("deleted file reappeared after reopen: {name}").into()),
            Err(error) => return Err(error.into()),
        }
    }
    let scrub = pool.scrub_with_repair(false)?;
    if scrub.cancelled
        || !scrub.errors.is_empty()
        || scrub.stripes_corrupt != 0
        || scrub.packs_corrupt != 0
        || scrub.parity_corrupt != 0
        || scrub.parity_degraded != 0
        || scrub.stripes_checked < size_bytes / STRIPE as u64
    {
        return Err(format!("scrub failed: {scrub:?}").into());
    }
    write!(
        summary,
        " verified_bytes={} verified_deleted={} scrub_stripes={} scrub_packs={} scrub_parity={}",
        size_bytes + read_payload.len() as u64, count,
        scrub.stripes_checked, scrub.packs_checked, scrub.parity_checked,
    )?;
    Ok(())
}
