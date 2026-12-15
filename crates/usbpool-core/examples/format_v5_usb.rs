//! Offline v4/v5 comparison on explicitly selected USB test directories.
//! The format v5 performance protocol uses eight members.
//! Set WUP_V5_TEST_ROOTS (semicolon-separated) and WUP_V5_TEST_META to empty locations.
//! Set WUP_V5_TEST_CASE to a trial label to run that trial in isolation.
//! WUP_V5_TEST_VERIFY_ONLY=1 rebuilds and verifies an existing selected trial.
//! WUP_V5_TEST_SYNC_EACH_BATCH=1 measures explicit USB completion for a selected v5 WriteBack trial.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolFormat,
    PoolInitOptions, PoolOpenOptions, RaidMode,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MIB: usize = 1024 * 1024;
const BATCH: usize = 4 * MIB;
const SEED: u64 = 0x1b76_7890_fe85_7603;

fn main() -> Result<()> {
    let roots: Vec<_> = std::env::var("WUP_V5_TEST_ROOTS")?
        .split(';')
        .map(PathBuf::from)
        .collect();
    if !(2..=256).contains(&roots.len()) || roots.iter().any(|path| !path.is_absolute()) {
        return Err(io::Error::other("specify 2 through 256 absolute USB test roots").into());
    }
    let meta = PathBuf::from(
        std::env::var_os("WUP_V5_TEST_META")
            .ok_or_else(|| io::Error::other("missing WUP_V5_TEST_META"))?,
    );
    let repeats = number("WUP_V5_TEST_REPEATS", 5)?;
    let bytes = number("WUP_V5_TEST_MIB", 1024)?
        .checked_mul(MIB)
        .ok_or_else(|| io::Error::other("test size overflow"))?;
    let operations = number("WUP_V5_TEST_OPERATIONS", 1000)?;
    if bytes < MIB || repeats == 0 {
        return Err(io::Error::other("invalid test size or repetition count").into());
    }
    let stripe = number("WUP_V5_TEST_STRIPE_KIB", 256)?
        .checked_mul(1024)
        .ok_or_else(|| io::Error::other("stripe size overflow"))?;
    let select = std::env::var("WUP_V5_TEST_CACHE").unwrap_or_else(|_| "both".into());
    let modes = match select.as_str() {
        "both" => vec![CacheMode::WriteThrough, CacheMode::WriteBack],
        "write-through" => vec![CacheMode::WriteThrough],
        "write-back" => vec![CacheMode::WriteBack],
        _ => return Err(io::Error::other("unknown WUP_V5_TEST_CACHE").into()),
    };
    let full_read = number("WUP_V5_TEST_REBUILD", 1)? != 0;
    let hubs = hub_groups(roots.len())?;
    let hub_limit = number(
        "WUP_V5_TEST_HUB_LIMIT",
        usbpool_core::UNPOWERED_HUB_MAX_CONCURRENT_WRITES,
    )?;
    let selected = std::env::var("WUP_V5_TEST_CASE").ok();
    let verify_only = number("WUP_V5_TEST_VERIFY_ONLY", 0)? != 0;
    let sync_each_batch = number("WUP_V5_TEST_SYNC_EACH_BATCH", 0)? != 0;
    if sync_each_batch
        && (verify_only
            || !selected
                .as_deref()
                .is_some_and(|label| label.starts_with("v5-WriteBack-")))
    {
        return Err(io::Error::other(
            "explicit USB completion requires a selected v5 WriteBack trial",
        )
        .into());
    }
    if verify_only && (selected.is_none() || !full_read) {
        return Err(
            io::Error::other("verification requires a selected trial and USB rebuild").into(),
        );
    }
    for cache in modes {
        for run in 0..repeats {
            let formats = if run % 2 == 0 {
                [PoolFormat::V4, PoolFormat::V5]
            } else {
                [PoolFormat::V5, PoolFormat::V4]
            };
            for format in formats {
                let label = format!("v{}-{cache:?}-{run}", format as u32);
                if selected.as_ref().is_some_and(|case| *case != label) {
                    continue;
                }
                let members: Vec<_> = roots.iter().map(|root| root.join(&label)).collect();
                let local = meta.join(&label);
                let settings = Run {
                    format,
                    cache,
                    stripe,
                    bytes,
                    operations,
                    full_read,
                    sync_each_batch,
                };
                if verify_only {
                    let mut input = vec![0; BATCH];
                    fill(&mut input, SEED);
                    let mut expected = input.clone();
                    let mut seed = SEED;
                    let mut patch = [0; 4096];
                    for _ in 0..operations {
                        let offset = random_patch(&mut seed, &mut patch);
                        expected[offset..offset + patch.len()].copy_from_slice(&patch);
                    }
                    println!(
                        "verification {}",
                        verify(&members, &local, settings, &input, &expected)?
                    );
                    return Ok(());
                }
                println!("starting {label}");
                let report = measure(&members, &local, settings, &hubs, hub_limit)?;
                println!(
                    "{}",
                    json!({"run": run, "label": label, "measurements": report})
                );
                if selected.is_some() {
                    return Ok(());
                }
            }
        }
    }
    if selected.is_some() {
        return Err(io::Error::other("WUP_V5_TEST_CASE did not match a trial label").into());
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Run {
    format: PoolFormat,
    cache: CacheMode,
    stripe: usize,
    bytes: usize,
    operations: usize,
    full_read: bool,
    sync_each_batch: bool,
}

fn measure(
    members: &[PathBuf],
    local: &Path,
    run: Run,
    hubs: &BTreeMap<u32, u32>,
    hub_limit: usize,
) -> Result<Value> {
    let mut settings = PoolInitOptions {
        format: run.format,
        stripe_size: run.stripe,
        raid_mode: RaidMode::Raid5,
        cache_mode: run.cache,
        compression: CompressionCodec::None,
        reserve_percent: 0,
        meta_dir: Some(local.join("working")),
        destage_grace_secs: 3600,
        payload_mask: true,
        ..Default::default()
    };
    settings.auto_tier.enabled = false;
    let manifest = PoolEngine::init(members, settings)?;
    let open_options = PoolOpenOptions {
        destage_grace_ms: Some(3_600_000),
        ..Default::default()
    };
    let pool = PoolEngine::open_with_options(members, open_options)?;
    pool.set_hub_write_limits(
        hubs.clone(),
        hubs.values().copied().map(|id| (id, hub_limit)).collect(),
    );
    let large = pool.create_file("large.bin", 0)?.id;
    let mixed = pool.create_file("random.bin", 0)?.id;
    let mut input = vec![0u8; BATCH];
    fill(&mut input, SEED);
    let mut seq_times = Vec::new();
    let mut usb_wait_times = Vec::new();
    let start = Instant::now();
    let mut write_at = 0;
    while write_at < run.bytes {
        let begin = Instant::now();
        let count = (run.bytes - write_at).min(input.len());
        pool.write_at(large, write_at as u64, &input[..count])?;
        seq_times.push(begin.elapsed());
        if run.sync_each_batch {
            let wait = Instant::now();
            pool.sync_usb(large)?;
            usb_wait_times.push(wait.elapsed());
        }
        write_at += count;
    }
    pool.drain_all()?;
    let sequential = latency(start.elapsed(), run.bytes, seq_times);
    if run.sync_each_batch {
        let elapsed = usb_wait_times.iter().sum();
        println!(
            "explicit USB completion {}",
            latency(elapsed, run.bytes, usb_wait_times)
        );
    }
    println!(
        "phase {:?} {:?} sequential {}",
        run.format, run.cache, sequential
    );

    let start = Instant::now();
    let mut small_times = Vec::new();
    for i in 0..run.operations {
        let begin = Instant::now();
        let id = pool.create_file(&format!("small-{i:04}.bin"), 0)?.id;
        pool.write_at(id, 0, &input[..4096])?;
        small_times.push(begin.elapsed());
    }
    pool.drain_all()?;
    let small = latency(start.elapsed(), run.operations * 4096, small_times);
    println!("phase {:?} {:?} small {}", run.format, run.cache, small);

    let mut expected = input.clone();
    pool.write_at(mixed, 0, &expected)?;
    pool.drain_all()?;
    let start = Instant::now();
    let mut random_times = Vec::new();
    let mut seed = SEED;
    let mut patch = [0; 4096];
    for _ in 0..run.operations {
        let offset = random_patch(&mut seed, &mut patch);
        let begin = Instant::now();
        pool.write_at(mixed, offset as u64, &patch)?;
        random_times.push(begin.elapsed());
        expected[offset..offset + 4096].copy_from_slice(&patch);
    }
    pool.drain_all()?;
    let random = latency(start.elapsed(), run.operations * 4096, random_times);
    println!("phase {:?} {:?} random {}", run.format, run.cache, random);
    let stats = pool.stats();
    let v5 = pool.v5_publication_metrics().ok();
    if let Some(metrics) = v5 {
        assert_eq!(metrics.log_appends, metrics.commits * 2);
        assert_eq!(metrics.log_syncs, metrics.commits * 2);
    }
    let mut verified_import_ms = None;
    if run.format == PoolFormat::V5 {
        let start = Instant::now();
        let hash = Sha256::digest(&input).into();
        let import = pool.begin_import("verified.bin", input.len() as u64, hash, false)?;
        pool.append_import(import, &input)?;
        pool.finish_import(import)?;
        verified_import_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
    }
    let mut report = json!({
        "format": run.format as u32, "cache": format!("{:?}", run.cache), "stripe": run.stripe,
        "pool_id": manifest.pool_id, "sequential": sequential, "small": small, "random": random,
        "engine_reported_allocated_bytes": stats.allocated_usb_bytes,
        "verified_import_ms": verified_import_ms, "v5": v5,
        "v4": (run.format == PoolFormat::V4).then(|| json!({
            "data_syncs": stats.disks.iter().map(|d| d.shard_sync_count).sum::<u64>(),
            "data_sync_us": stats.disks.iter().map(|d| d.shard_sync_us).sum::<u64>(),
            "parity_syncs": stats.disks.iter().map(|d| d.parity_sync_count).sum::<u64>(),
            "parity_sync_us": stats.disks.iter().map(|d| d.parity_sync_us).sum::<u64>(),
            "metadata_full_path_count": stats.costs.metadata.commit_full_path.count,
            "metadata_full_path_us": stats.costs.metadata.commit_full_path.total_us,
        })),
    });
    if let Err(error) = pool.shutdown() {
        println!("flushed workload {report}");
        return Err(error.into());
    }
    drop(pool);
    let verified = verify(members, local, run, &input, &expected)?;
    report
        .as_object_mut()
        .unwrap()
        .extend(verified.as_object().unwrap().clone());
    Ok(report)
}

fn verify(
    members: &[PathBuf],
    local: &Path,
    run: Run,
    input: &[u8],
    expected: &[u8],
) -> Result<Value> {
    let start = Instant::now();
    let mut head = None;
    if run.full_read {
        let target = local.join("usb-only");
        let report = rebuild_meta_from_members(members, &target, false)?;
        if report.lost_bytes != 0 || report.loss_bytes_unknown {
            return Err(io::Error::other("USB-only rebuild detected loss").into());
        }
        let restored = PoolEngine::open_with_options(
            members,
            PoolOpenOptions {
                meta_dir_override: Some(target),
                ..Default::default()
            }
            .with_read_only(true),
        )?;
        let mut other = vec![0; BATCH];
        let node = restored.stat_path("large.bin")?;
        assert_eq!(node.size, run.bytes as u64);
        for offset in (0..run.bytes).step_by(BATCH) {
            let count = (run.bytes - offset).min(BATCH);
            assert_eq!(
                restored.read_at(node.id, offset as u64, &mut other[..count])?,
                count
            );
            assert_eq!(&other[..count], &input[..count]);
        }
        let node = restored.stat_path("random.bin")?;
        assert_eq!(restored.read_at(node.id, 0, &mut other)?, BATCH);
        assert_eq!(other.as_slice(), expected);
        head = report
            .v5
            .as_ref()
            .map(|report| json!([report.head_seq, report.head_hash]));
        let hash: String = Sha256::digest(expected)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        println!(
            "verified {:?} {:?} head={} random_sha256={hash}",
            run.format,
            run.cache,
            json!(head)
        );
    }
    let rebuild_ms = run
        .full_read
        .then(|| start.elapsed().as_secs_f64() * 1000.0);
    let mut actual_usb = 0;
    for root in members {
        actual_usb += file_bytes(&root.join("data"))?;
    }
    Ok(json!({
        "actual_data_parity_bytes": actual_usb, "rebuild_and_verify_ms": rebuild_ms, "head": head,
    }))
}

fn number(env: &str, default: usize) -> Result<usize> {
    Ok(std::env::var(env)
        .ok()
        .map(|text| text.parse())
        .transpose()?
        .unwrap_or(default))
}

fn hub_groups(members: usize) -> Result<BTreeMap<u32, u32>> {
    let Ok(config) = std::env::var("WUP_V5_TEST_HUBS") else {
        return Ok(BTreeMap::new());
    };
    let groups: Vec<_> = config.split(',').collect();
    if groups.len() != members {
        return Err(io::Error::other("specify one hub ID or '-' for each WUP root").into());
    }
    let mut limits = BTreeMap::new();
    for (id, value) in groups
        .iter()
        .enumerate()
        .filter(|(_, value)| **value != "-")
    {
        limits.insert(id as u32, value.parse()?);
    }
    Ok(limits)
}

fn next(mut state: u64) -> u64 {
    state ^= state << 13;
    state ^= state >> 7;
    state ^ (state << 17)
}

fn fill(buf: &mut [u8], mut seed: u64) {
    for chunk in buf.chunks_mut(8) {
        seed = next(seed);
        chunk.copy_from_slice(&seed.to_le_bytes()[..chunk.len()]);
    }
}

fn random_patch(seed: &mut u64, patch: &mut [u8; 4096]) -> usize {
    *seed = next(*seed);
    let offset = (*seed as usize % (BATCH / patch.len())) * patch.len();
    fill(patch, *seed);
    offset
}

fn latency(elapsed: Duration, bytes: usize, mut samples: Vec<Duration>) -> Value {
    samples.sort_unstable();
    let sample = |pct: usize| {
        samples
            .get((samples.len() * pct / 100usize).min(samples.len().saturating_sub(1)))
            .map(|duration| duration.as_secs_f64() * 1000.0)
    };
    json!({
        "seconds": elapsed.as_secs_f64(),
        "mib_per_sec": bytes as f64 / MIB as f64 / elapsed.as_secs_f64(),
        "client_p50_ms": sample(50), "client_p95_ms": sample(95), "user_bytes": bytes,
        "samples": samples.len(),
    })
}

fn file_bytes(path: &Path) -> io::Result<u64> {
    if !path.is_dir() {
        return Ok(0);
    }
    fs::read_dir(path)?.try_fold(0, |total, entry| {
        let entry = entry?;
        let info = entry.metadata()?;
        Ok(total
            + if info.is_dir() {
                file_bytes(&entry.path())?
            } else {
                info.len()
            })
    })
}
