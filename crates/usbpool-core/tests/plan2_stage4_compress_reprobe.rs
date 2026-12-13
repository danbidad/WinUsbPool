use std::path::PathBuf;
use std::time::Instant;

use rusqlite::{Connection, OpenFlags};
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, PoolStatsSnapshot,
    RaidMode, StoredCodec,
};

const STRIPE: usize = 4096;
const MODES: [CacheMode; 2] = [CacheMode::WriteThrough, CacheMode::WriteBack];

struct Fixture {
    _dir: tempfile::TempDir,
    roots: [PathBuf; 1],
    meta: PathBuf,
}

impl Fixture {
    fn new(mode: CacheMode) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        let meta = dir.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid0,
                cache_mode: mode,
                compression: CompressionCodec::Zstd,
                max_cache_bytes: if mode == CacheMode::WriteThrough {
                    0
                } else {
                    2 * 1024 * 1024
                },
                ram_cache_bytes: 2 * 1024 * 1024,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            roots,
            meta,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(600_000),
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn metadata(&self) -> Connection {
        Connection::open_with_flags(self.meta.join("meta.db"), OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
    }

    fn in_backoff(&self, id: u64) -> bool {
        self.metadata()
            .query_row(
                "SELECT incompressible FROM nodes WHERE id = ?1",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn codecs(&self, id: u64) -> Vec<u8> {
        let db = self.metadata();
        let mut query = db
            .prepare("SELECT codec FROM stripe_map WHERE file_id = ?1 ORDER BY stripe_idx")
            .unwrap();
        let codecs = query.query_map([id], |row| row.get(0)).unwrap();
        codecs.collect::<rusqlite::Result<_>>().unwrap()
    }
}

fn noise(stripes: usize) -> Vec<u8> {
    let mut seed = 0x3d28_b3ab_8f72_d690_u64;
    (0..stripes * STRIPE / 8)
        .flat_map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed.to_le_bytes()
        })
        .collect()
}

fn write(pool: &PoolEngine, id: u64, offset: usize, data: &[u8]) {
    assert_eq!(pool.write_at(id, offset as u64, data).unwrap(), data.len());
    pool.drain_cache().unwrap();
}

fn assert_readback(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut output = vec![0xff; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut output).unwrap(), expected.len());
    assert!(
        output == expected,
        "file {id} differs from the written data"
    );
}

fn attempts(stats: &PoolStatsSnapshot) -> u64 {
    stats.compression.zstd.stripes_incompressible + stats.compression.zstd.stripes_compressed
}

#[test]
fn mixed_file_recovers_and_reduces_payload_against_noise() {
    let random = noise(20);
    let repeated = vec![9; 16 * STRIPE];
    let (head, random_tail) = random.split_at(4 * STRIPE);
    for mode in MODES {
        for (name, tail, compressed) in [
            ("mixed.bin", repeated.as_slice(), true),
            ("random.bin", random_tail, false),
        ] {
            let fixture = Fixture::new(mode);
            let pool = fixture.open();
            let id = pool.create_file(name, 0).unwrap().id;
            let start = Instant::now();
            write(&pool, id, 0, head);
            let head_stats = pool.stats();
            assert!(fixture.in_backoff(id));
            assert_eq!(attempts(&head_stats), 4);

            write(&pool, id, head.len(), tail);
            let elapsed = start.elapsed();
            let total = pool.stats();
            let tail_payload =
                total.compression.zstd.stored_bytes - head_stats.compression.zstd.stored_bytes;
            assert_eq!(fixture.in_backoff(id), !compressed);
            let expected_codecs = if compressed {
                assert!(tail_payload > 0 && tail_payload < (tail.len() / 4) as u64);
                assert_eq!(total.compression.zstd.stripes_compressed, 13);
                [
                    vec![StoredCodec::Raw as u8; 7],
                    vec![StoredCodec::Zstd as u8; 13],
                ]
                .concat()
            } else {
                assert_eq!(tail_payload, tail.len() as u64);
                assert_eq!(total.compression.zstd.stripes_compressed, 0);
                vec![StoredCodec::Raw as u8; 20]
            };
            assert_eq!(fixture.codecs(id), expected_codecs);
            assert_readback(&pool, id, &[head, tail].concat());

            let member_written: u64 = total.disks.iter().map(|disk| disk.bytes_written).sum();
            let mib_per_sec =
                (head.len() + tail.len()) as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();
            println!(
                "{mode:?} {name}: payload={} B, appended payload={tail_payload} B, physical={} B, member writes={member_written} B, attempts={}, encoding={} ns, throughput={mib_per_sec:.2} MiB/s",
                total.compression.zstd.stored_bytes,
                total.physical_usb_bytes,
                attempts(&total),
                total.compression.zstd.encode_time_ns,
            );
            pool.shutdown().unwrap();
        }
    }
}

#[test]
fn long_noise_stream_uses_exponential_backoff() {
    let fixture = Fixture::new(CacheMode::WriteThrough);
    let pool = fixture.open();
    let id = pool.create_file("noise.bin", 0).unwrap().id;
    let data = noise(128);
    let start = Instant::now();
    write(&pool, id, 0, &data);
    let elapsed = start.elapsed();
    let stats = pool.stats();
    assert_eq!(attempts(&stats), 9);
    assert_eq!(stats.compression.zstd.stripes_skipped, 119);
    assert_eq!(stats.compression.zstd.stripes_compressed, 0);
    assert_eq!(stats.compression.zstd.stored_bytes, data.len() as u64);
    assert!(fixture.in_backoff(id));
    assert_readback(&pool, id, &data);
    println!(
        "WriteThrough noise.bin: 128 stripes, payload={} B, physical={} B, attempts={}, encoding={} ns, elapsed={elapsed:?}",
        stats.compression.zstd.stored_bytes,
        stats.physical_usb_bytes,
        attempts(&stats),
        stats.compression.zstd.encode_time_ns,
    );
    pool.shutdown().unwrap();
}

#[test]
fn compressed_extensions_always_skip_nonzero_data() {
    let fixture = Fixture::new(CacheMode::WriteThrough);
    let pool = fixture.open();
    let data = vec![9; 16 * STRIPE];
    for name in ["video.mp4", "archive.zip", "photo.jpg"] {
        let id = pool.create_file(name, 0).unwrap().id;
        write(&pool, id, 0, &data);
        assert_eq!(fixture.codecs(id), vec![StoredCodec::Raw as u8; 16]);
        assert!(!fixture.in_backoff(id));
        assert_readback(&pool, id, &data);
    }
    let stats = pool.stats();
    assert_eq!(attempts(&stats), 0);
    assert_eq!(stats.compression.zstd.stripes_skipped, 48);
    pool.shutdown().unwrap();
}

#[test]
fn zeros_keep_their_own_codec_without_advancing_backoff() {
    for mode in MODES {
        let fixture = Fixture::new(mode);
        let pool = fixture.open();
        let id = pool.create_file("zeros.bin", 0).unwrap().id;
        let head = noise(4);
        let zeros = vec![0; 8 * STRIPE];
        let repeated = vec![9; 4 * STRIPE];
        write(&pool, id, 0, &head);
        let head_physical = pool.stats().physical_usb_bytes;
        write(&pool, id, head.len(), &zeros);
        let stats = pool.stats();
        assert_eq!(attempts(&stats), 4);
        assert_eq!(stats.compression.zero_stripes, 8);
        assert_eq!(stats.physical_usb_bytes, head_physical);
        assert!(fixture.in_backoff(id));
        let range: (u64, u64) = fixture
            .metadata()
            .query_row(
                "SELECT start_stripe, stripe_count FROM zero_ranges WHERE file_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(range, (4, 8));
        write(&pool, id, head.len() + zeros.len(), &repeated);
        assert_eq!(
            fixture.codecs(id),
            [
                vec![StoredCodec::Raw as u8; 7],
                vec![StoredCodec::Zstd as u8]
            ]
            .concat()
        );
        assert!(!fixture.in_backoff(id));
        assert_readback(&pool, id, &[head, zeros, repeated].concat());
        pool.shutdown().unwrap();
    }
}

#[test]
fn persisted_backoff_reprobes_and_recovery_survives_reopen() {
    for mode in MODES {
        let fixture = Fixture::new(mode);
        let pool = fixture.open();
        let id = pool.create_file("reopen.bin", 0).unwrap().id;
        let head = noise(4);
        write(&pool, id, 0, &head);
        pool.shutdown().unwrap();
        assert!(fixture.in_backoff(id));

        let pool = fixture.open();
        let repeated = vec![9; 4 * STRIPE];
        write(&pool, id, head.len(), &repeated);
        assert_eq!(attempts(&pool.stats()), 1);
        assert_eq!(pool.stats().compression.zstd.stripes_skipped, 3);
        pool.shutdown().unwrap();
        assert!(!fixture.in_backoff(id));

        let pool = fixture.open();
        write(&pool, id, head.len() + repeated.len(), &repeated[..STRIPE]);
        assert_eq!(pool.stats().compression.zstd.stripes_compressed, 1);
        assert_eq!(pool.stats().compression.zstd.stripes_skipped, 0);
        assert_readback(&pool, id, &[head, repeated, vec![9; STRIPE]].concat());
        pool.shutdown().unwrap();
    }
}
