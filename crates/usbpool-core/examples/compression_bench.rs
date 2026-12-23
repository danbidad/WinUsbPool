#[cfg(test)]
use crate as usbpool_core;

use serde_json::{json, Value};
use std::{
    fs,
    hint::black_box,
    path::{Path, PathBuf},
    sync::Barrier,
    thread,
    time::Instant,
};
use usbpool_core::v6::{
    compression::{decode_exact_cu, encode_cu},
    slab_io::SlabMember,
    superblock::MemberRoot,
    V6Pool, V6PoolConfig,
};
use usbpool_core::{CacheMode, CompressionCodec as Codec, RaidMode};

pub const MIB: usize = 1 << 20;
pub const CU: usize = 1 << 18;
pub const CLUSTER: usize = 1 << 14;
pub const CODECS: [Codec; 4] = [Codec::None, Codec::Lz4, Codec::ZstdFast, Codec::Zstd];
pub const WORK: &str = "E:/wup-bench-phase2";
pub const OUT: &str = "C:/Users/pocketoy/.agents/.ai-companion/sessions/8809bb75-1dc9-4de8-a3ca-a4072a77fcfc/bench-results-01.json";

/// Immutable phase-1 raw result (plan §4.2 P2-R2-CRIT-3). No benchmark entry
/// point may ever write here: the file name or its canonical path matching
/// is an immediate panic instead of a silent overwrite.
pub const PROTECTED_OUT: &str = "C:/Users/pocketoy/.agents/.ai-companion/sessions/8809bb75-1dc9-4de8-a3ca-a4072a77fcfc/bench-results-01.json";

pub fn guard_bench_out(out: &Path) {
    let protected = Path::new(PROTECTED_OUT);
    let protected_canon = fs::canonicalize(protected).ok();
    let name_matches = out
        .file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case("bench-results-01.json"));
    let out_canon = fs::canonicalize(out).ok();
    assert!(
        !name_matches && out_canon != protected_canon,
        "refusing to overwrite immutable phase-1 result: {}",
        out.display()
    );
}

pub fn work_dir() -> tempfile::TempDir {
    let root = Path::new(WORK);
    // Exclusive creation prevents following or removing a pre-existing directory.
    fs::create_dir(root).unwrap();
    let dir = tempfile::Builder::new().prefix("run-").tempdir_in(root);
    if dir.is_err() {
        fs::remove_dir(root).unwrap();
    }
    dir.unwrap()
}

pub fn finish(dir: tempfile::TempDir) {
    dir.close().unwrap();
    fs::remove_dir(WORK).unwrap();
    assert!(!Path::new(WORK).exists());
}

pub fn result(out: &Path, key: &str, value: Value) {
    let mut all = match fs::read(out) {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes).unwrap(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => json!({}),
        Err(e) => panic!("{e}"),
    };
    all[key] = value;
    fs::write(out, serde_json::to_vec_pretty(&all).unwrap()).unwrap();
    println!("{key}: {} cases", all[key].as_array().map_or(1, Vec::len));
}

pub struct Fixture {
    pub pool: V6Pool,
    pub local: PathBuf,
    _dir: tempfile::TempDir,
}

impl Fixture {
    pub fn new(
        root: &Path,
        k: u32,
        codec: Codec,
        mode: CacheMode,
        ram: usize,
        quota: usize,
    ) -> Self {
        let dir = tempfile::tempdir_in(root).unwrap();
        let local = dir.path().join("local");
        let members: Vec<_> = (0..k)
            .map(|member_id| {
                let root = dir.path().join(format!("member-{member_id}"));
                fs::create_dir(&root).unwrap();
                SlabMember {
                    location: MemberRoot {
                        member_id,
                        root,
                        label: format!("bench-{member_id}"),
                    },
                    hub_id: None,
                }
            })
            .collect();
        let config = V6PoolConfig {
            pool_name: "Compression bench (isolated)".into(),
            raid_mode: RaidMode::Raid5,
            member_quota_bytes: Some((quota * MIB) as u64),
            max_cache_bytes: (ram * MIB) as u64,
            compression: codec,
            ..Default::default()
        };
        #[cfg(test)]
        let pool = V6Pool::init_registered(
            members.clone(),
            &local,
            config,
            *uuid::Uuid::new_v4().as_bytes(),
            mode,
            (ram * MIB) as u64,
            0,
        )
        .unwrap();
        #[cfg(test)]
        super::super::attach_test_identities(&pool, &members);
        #[cfg(not(test))]
        let pool = {
            assert_eq!(mode, CacheMode::WriteBack);
            let initialized = V6Pool::init(members.clone(), &local, config).unwrap();
            initialized.shutdown(false).unwrap();
            let identities = members
                .iter()
                .map(|member| {
                    let path = member.location.root.clone();
                    let label = member.location.label.clone();
                    (
                        path,
                        usbpool_core::MemberDeviceIdentity {
                            volume_id: Some(label.clone()),
                            physical_disk_id: Some(member.location.member_id),
                            transport: usbpool_core::device_id::StorageTransport::Usb {
                                device_id: label,
                                hub_id: "isolated-bench".into(),
                            },
                        },
                    )
                })
                .collect();
            V6Pool::open_with_device_identities(members, &local, Default::default(), identities)
                .unwrap()
        };
        pool.set_auto_backup_snapshot(false).unwrap();
        Self {
            pool,
            local,
            _dir: dir,
        }
    }

    pub fn db(&self) -> rusqlite::Connection {
        rusqlite::Connection::open_with_flags(
            self.local.join(usbpool_core::v6::meta_db::META_DB_FILE),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self.pool.shutdown(false);
    }
}

pub fn rng(seed: &mut u32) -> u32 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 17;
    *seed ^= *seed << 5;
    *seed
}

pub fn data(n: usize, random_slots: usize, mut seed: u32) -> Vec<u8> {
    let record = br#"{"level":"INFO","event":"wup compression benchmark","size":262144}"#;
    (0..n)
        .map(|i| {
            if i % CU < random_slots * CLUSTER {
                (rng(&mut seed) >> 16) as u8
            } else {
                record[i % record.len()]
            }
        })
        .collect()
}

pub fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.0
}

pub fn rate(bytes: usize, elapsed_ms: f64) -> f64 {
    bytes as f64 / MIB as f64 * 1000.0 / elapsed_ms
}

pub fn lat(samples: &mut [f64]) -> Value {
    if samples.is_empty() {
        return Value::Null;
    }
    samples.sort_by(f64::total_cmp);
    let q = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    json!({"n":samples.len(),"p50_ms":q(50),"p95_ms":q(95),"p99_ms":q(99),"max_ms":q(100)})
}

pub fn write(pool: &V6Pool, file: u64, bytes: &[u8], chunk: usize) -> f64 {
    let start = Instant::now();
    for (i, part) in bytes.chunks(chunk).enumerate() {
        assert_eq!(
            pool.write_at(file, (i * chunk) as u64, part).unwrap(),
            part.len()
        );
    }
    pool.flush_all_usb().unwrap();
    rate(bytes.len(), ms(start))
}

fn reads(
    pool: &V6Pool,
    file: u64,
    threads: usize,
    size: usize,
    count: usize,
    workload: &str,
) -> Value {
    let ready = Barrier::new(threads + 1);
    let mut samples = Vec::new();
    let elapsed = thread::scope(|scope| {
        let mut jobs = Vec::new();
        for tid in 0..threads {
            let ready = &ready;
            jobs.push(scope.spawn(move || {
                let mut buf = vec![0; size];
                let mut seed = (tid + 41) as u32;
                let mut latency = Vec::with_capacity(count);
                ready.wait();
                for i in 0..count {
                    let offset = match workload {
                        "hot" => {
                            let limit = if rng(&mut seed) % 10 < 8 { 16 } else { 256 };
                            rng(&mut seed) as usize % (limit * MIB / size) * size
                        }
                        "seq" => i * size,
                        _ => (tid * 32 * MIB) + (i * size) % (32 * MIB),
                    };
                    let t = Instant::now();
                    assert_eq!(pool.read_at(file, offset as u64, &mut buf).unwrap(), size);
                    latency.push(ms(t));
                    black_box(&buf);
                }
                latency
            }));
        }
        let start = Instant::now();
        ready.wait();
        for job in jobs {
            samples.extend(job.join().unwrap());
        }
        ms(start)
    });
    json!({"workload":workload,"threads":threads,"bytes_per_read":size,
        "mib_s":rate(samples.len()*size,elapsed),"latency":lat(&mut samples)})
}

fn b1(root: &Path) -> Value {
    let bytes = data(256 * MIB, 0, 1);
    let mut rows = Vec::new();
    for codec in CODECS {
        let fx = Fixture::new(root, 5, codec, CacheMode::WriteBack, 128, 512);
        let file = fx.pool.create_file("read.bin", 0).unwrap().id;
        write(&fx.pool, file, &bytes, MIB);
        let mut measures = vec![
            reads(&fx.pool, file, 1, 4096, 16384, "seq"),
            reads(&fx.pool, file, 1, 4096, 10000, "hot"),
        ];
        for size in [4096, CU] {
            for threads in [1, 2, 4, 8] {
                measures.push(reads(&fx.pool, file, threads, size, 2048, "parallel"));
            }
        }
        let scanned: usize = fx
            .db()
            .query_row(
                "SELECT coalesce(sum(cluster_len),0) FROM file_extents WHERE codec<>0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let verify = Instant::now();
        let lost = fx.pool.verify_logical_extents().unwrap();
        let verify_ms = ms(verify);
        let contender = fx.pool.create_file("contender.bin", 0).unwrap().id;
        let started = Barrier::new(2);
        let mixed = thread::scope(|scope| {
            let pool = &fx.pool;
            let ready = &started;
            let payload = &bytes[..64 * MIB];
            let writer = scope.spawn(move || {
                ready.wait();
                write(pool, contender, payload, 65536)
            });
            started.wait();
            let mut read = reads(pool, file, 4, 4096, 2048, "parallel");
            read["writer_mib_s"] = json!(writer.join().unwrap());
            read
        });
        rows.push(json!({"codec":codec,"reads":measures,"mixed_read_write":mixed,
            "verified_bytes":scanned*CLUSTER,"verify_ms":verify_ms,
            "verify_mib_s":(scanned!=0).then(||rate(scanned*CLUSTER,verify_ms)), "lost_ranges":lost.len()}));
        println!("B1 {codec:?} done");
    }
    json!(rows)
}

pub fn slot_stream(codec: Codec, units: usize, pattern: &[usize]) -> Vec<usize> {
    (0..units)
        .map(|i| {
            let bytes = data(CU, pattern[i % pattern.len()], (i + 1) as u32);
            encode_cu(codec, &bytes)
                .unwrap()
                .map_or(16, |(m, _)| m.physical_len as usize)
        })
        .collect()
}

fn b6(root: &Path) -> Value {
    let uniform = [1, 4, 8, 9, 11, 13, 15];
    let mut streams: Vec<_> = uniform
        .into_iter()
        .map(|slots| (json!({"uniform_slots":slots}), vec![slots; 2048]))
        .collect();
    let source = fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/v6/meta_db.rs")).unwrap();
    let text = fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")).unwrap();
    let binary = data(CU, 16, 482);
    let logs = data(CU, 0, 492);
    let sqlite = root.join("packing-corpus.sqlite");
    let db = rusqlite::Connection::open(&sqlite).unwrap();
    db.execute_batch(
        "CREATE TABLE sample(id INTEGER PRIMARY KEY, text TEXT, payload BLOB);
         WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<10000)
         INSERT INTO sample SELECT i,printf('synthetic event %08d',i),zeroblob(128) FROM seq;",
    )
    .unwrap();
    drop(db);
    let database = fs::read(sqlite).unwrap();
    let corpus: Vec<&[u8]> = vec![&logs, &text, &source, &database, &binary];
    let mut raw = vec![0; CU];
    for codec in &CODECS[1..] {
        let slots: Vec<_> = (0..2048)
            .map(|i| {
                let materials = &corpus[i % corpus.len()];
                for (offset, byte) in raw.iter_mut().enumerate() {
                    *byte = materials[(offset + i * 129) % materials.len()];
                }
                encode_cu(*codec, &raw)
                    .unwrap()
                    .map_or(16, |(meta, _)| meta.physical_len as usize)
            })
            .collect();
        streams.push((
            json!({"codec":codec,"workload":"mixed_text_log_rust_sqlite_binary_512_mib"}),
            slots,
        ));
    }
    let mut rows = Vec::new();
    for width in [16, 32, 64, 112] {
        for (workload, slots) in &streams {
            let mut single = width;
            let mut used = 0;
            for &n in slots {
                if used + n > width {
                    single += width;
                    used = 0;
                }
                used += n;
            }
            let payload: usize = slots.iter().sum();
            let split = payload.div_ceil(width) * width;
            rows.push(json!({"width":width,"workload":workload,"payload_slots":payload,
                "single_slots":single,"split_slots":split,"slack_pct":100.0*(single-payload) as f64/single as f64,
                "saved_pct":100.0*(single-split) as f64/single as f64}));
        }
    }
    json!(rows)
}

pub fn rss() -> Option<u64> {
    #[cfg(windows)]
    {
        #[repr(C)]
        struct ProcessMemoryCounters {
            size: u32,
            page_faults: u32,
            peak_working_set: usize,
            working_set: usize,
            quotas: [usize; 4],
            page_file: [usize; 2],
        }
        #[link(name = "kernel32")]
        extern "system" {
            fn GetCurrentProcess() -> isize;
            fn K32GetProcessMemoryInfo(
                handle: isize,
                counters: *mut ProcessMemoryCounters,
                size: u32,
            ) -> i32;
        }
        let mut info: ProcessMemoryCounters = unsafe { std::mem::zeroed() };
        let size = std::mem::size_of_val(&info) as u32;
        let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut info, size) };
        (ok != 0).then_some(info.working_set as u64)
    }
    #[cfg(not(windows))]
    {
        None
    }
}

fn b7_micro() -> Value {
    use zstd::zstd_safe::{CCtx, CParameter, DCtx, DParameter};
    let mut rows = Vec::new();
    let raw = data(CU, 4, 13);
    for (codec, level) in [(Codec::ZstdFast, 1), (Codec::Zstd, 3)] {
        let (meta, frame) = encode_cu(codec, &raw).unwrap().unwrap();
        let mut output = vec![0; raw.len()];
        let compressed = &frame[20..meta.compressed_bytes as usize];
        let mut buf = vec![0; frame.len() + CU];
        let new_encoder = || {
            let mut c = CCtx::create();
            c.set_parameter(CParameter::CompressionLevel(level))
                .unwrap();
            c.set_parameter(CParameter::WindowLog(18)).unwrap();
            c
        };
        let new_decoder = || {
            let mut d = DCtx::create();
            d.set_parameter(DParameter::WindowLogMax(18)).unwrap();
            d
        };
        for reuse in [false, true] {
            let before = rss();
            let mut encoder = reuse.then(|| {
                let mut c = zstd::bulk::Compressor::new(level).unwrap();
                c.set_parameter(CParameter::WindowLog(18)).unwrap();
                c
            });
            let started = Instant::now();
            for _ in 0..2000 {
                if let Some(c) = &mut encoder {
                    black_box(c.compress_to_buffer(&raw, &mut buf[..]).unwrap());
                } else {
                    black_box(encode_cu(codec, &raw).unwrap());
                }
            }
            let encode = rate(2000 * CU, ms(started));
            let encoder_rss = rss();
            drop(encoder);
            let decode_before = rss();
            let mut decoder = reuse.then(|| {
                let mut d = zstd::bulk::Decompressor::new().unwrap();
                d.set_parameter(DParameter::WindowLogMax(18)).unwrap();
                d
            });
            let started = Instant::now();
            for _ in 0..2000 {
                if let Some(d) = &mut decoder {
                    assert_eq!(
                        d.decompress_to_buffer(compressed, &mut output[..]).unwrap(),
                        CU
                    );
                    black_box(&output);
                } else {
                    black_box(decode_exact_cu(meta, &frame).unwrap());
                }
            }
            let decode = rate(2000 * CU, ms(started));
            let decoder_rss = rss();
            drop(decoder);
            let mut last_encoder = reuse.then(new_encoder);
            let start = Instant::now();
            for _ in 0..2000 {
                let mut temporary;
                let c = match &mut last_encoder {
                    Some(c) => c,
                    None => {
                        temporary = new_encoder();
                        &mut temporary
                    }
                };
                black_box(c.compress2(&mut buf[..], &raw).unwrap());
            }
            let matched_encode = rate(2000 * CU, ms(start));
            let mut last_decoder = reuse.then(new_decoder);
            let start = Instant::now();
            for _ in 0..2000 {
                let mut temporary;
                let d = match &mut last_decoder {
                    Some(d) => d,
                    None => {
                        temporary = new_decoder();
                        &mut temporary
                    }
                };
                assert_eq!(d.decompress(&mut output[..], compressed).unwrap(), CU);
                black_box(&output);
            }
            let matched_decode = rate(2000 * CU, ms(start));
            assert_eq!(output, raw);
            rows.push(json!({"codec":codec,"reuse":reuse,"encode_mib_s":encode,
                "decode_mib_s":decode,"matched_encode_mib_s":matched_encode,"matched_decode_mib_s":matched_decode,
                "encoder_context_bytes":last_encoder.as_ref().map(CCtx::sizeof),
                "decoder_context_bytes":last_decoder.as_ref().map(DCtx::sizeof),
                "rss_before_encode":before,
                "rss_after_encode":encoder_rss,"rss_before_decode":decode_before,"rss_after_decode":decoder_rss,
                "contexts_per_direction":if reuse {1} else {2000}}));
        }
    }
    json!(rows)
}

#[cfg(not(test))]
fn main() {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    assert_eq!(args.len(), 4);
    assert_eq!(args[0], "--work-dir");
    assert_eq!(args[2], "--out");
    assert_eq!(Path::new(&args[1]), Path::new(WORK));
    let out = Path::new(&args[3]);
    // plan §4.2 P2-R2-CRIT-3: arbitrary --out is accepted, but the immutable
    // phase-1 result path/name is rejected before any write happens.
    guard_bench_out(out);
    let dir = work_dir();
    let run = std::panic::catch_unwind(|| {
        result(out, "B1", b1(dir.path()));
        result(out, "B6", b6(dir.path()));
        result(out, "B7_micro", b7_micro());
    });
    finish(dir);
    run.unwrap();
}
