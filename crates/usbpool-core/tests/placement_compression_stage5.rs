use std::collections::BTreeMap;
use std::path::PathBuf;

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::{
    CacheMode, CodecCompressionStatsSnapshot, CompressionCodec, CompressionStatsSnapshot,
    PoolEngine, PoolInitOptions, PoolOpenOptions,
};

const STRIPE: usize = 64 * 1024;

struct Fixture {
    _dir: TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(members: usize, cache_mode: CacheMode, compression: CompressionCodec) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|member| dir.path().join(format!("member-{member}")))
            .collect();
        let meta = dir.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                meta_dir: Some(meta.clone()),
                cache_mode,
                compression,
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

    fn open(&self, throughput_placement: Option<bool>) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                throughput_placement,
                destage_grace_ms: Some(600_000),
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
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

fn read_back(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut output = vec![0xff; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut output).unwrap(), expected.len());
    assert!(output == expected, "file {id} differs from its input");
}

#[test]
fn member_throughput_is_collected_by_default_and_preserves_hub_avoidance_when_enabled() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough, CompressionCodec::None);
    let data = noise(20);
    for enabled in [None, Some(true)] {
        let pool = fixture.open(enabled);
        pool.set_member_hub_groups(BTreeMap::from([(0, 7), (1, 7), (2, 9)]));
        let id = pool
            .create_file(&format!("io-{enabled:?}.bin"), 0)
            .unwrap()
            .id;
        assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
        pool.flush_file(id).unwrap();
        let disks = pool.stats().disks;
        assert_eq!(disks.len(), 3);
        assert!(disks.iter().all(|disk| disk.write_throughput_ewma_bps > 0));
        pool.shutdown().unwrap();

        // Reopen to force member reads after the write cache is discarded.
        let pool = fixture.open(enabled);
        read_back(&pool, id, &data);
        let read_disks = pool.stats().disks;
        assert!(read_disks
            .iter()
            .all(|disk| disk.read_throughput_ewma_bps > 0));
        let rates: Vec<_> = disks
            .iter()
            .zip(&read_disks)
            .map(|(write, read)| {
                (
                    write.write_throughput_ewma_bps,
                    read.read_throughput_ewma_bps,
                )
            })
            .collect();

        let db = Connection::open(fixture.meta.join("meta.db")).unwrap();
        let mut statement = db
            .prepare("SELECT disk_idx FROM stripe_map WHERE file_id = ?1 ORDER BY stripe_idx")
            .unwrap();
        let members: Vec<_> = statement
            .query_map([id], |row| row.get::<_, u32>(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(members.len(), 20);
        // WriteThrough starts a new hub selection for each member-width batch.
        let mut transitions = 0;
        for pair in members
            .chunks(fixture.roots.len())
            .flat_map(|batch| batch.windows(2))
        {
            assert_ne!(
                pair[0] == 2,
                pair[1] == 2,
                "same hub within a write batch: {members:?}"
            );
            transitions += 1;
        }
        assert_eq!(transitions, 13);
        println!("throughput placement={enabled:?}: write/read B/s per member={rates:?}, alternating hubs={transitions}");
        drop(statement);
        drop(db);
        pool.shutdown().unwrap();
    }
}

fn codec_snapshots(
    stats: &CompressionStatsSnapshot,
    codec: CompressionCodec,
) -> (
    &CodecCompressionStatsSnapshot,
    &CodecCompressionStatsSnapshot,
) {
    match codec {
        CompressionCodec::Lz4 => (&stats.lz4, &stats.zstd),
        CompressionCodec::Zstd => (&stats.zstd, &stats.lz4),
        CompressionCodec::None => unreachable!(),
    }
}

fn write_case(pool: &PoolEngine, mode: CacheMode, name: &str, input: &[u8]) {
    let id = pool.create_file(name, 0).unwrap().id;
    let before = pool.stats().compression;
    assert_eq!(pool.write_at(id, 0, input).unwrap(), input.len());
    if mode == CacheMode::WriteBack {
        assert_eq!(pool.stats().compression, before);
        pool.drain_cache().unwrap();
    } else {
        assert_ne!(pool.stats().compression, before);
    }
    read_back(pool, id, input);
}

#[test]
fn both_write_paths_distinguish_codec_savings_failures_skips_and_zeroes() {
    const STRIPES: usize = 12;
    let repeat = vec![0x67; STRIPE * STRIPES];
    let mut random = noise(STRIPES);
    // A zero stripe between failures must neither advance nor reset the streak.
    random[STRIPE..2 * STRIPE].fill(0);
    for mode in [CacheMode::WriteThrough, CacheMode::WriteBack] {
        for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
            let fixture = Fixture::new(1, mode, codec);
            let pool = fixture.open(None);
            assert_eq!(
                pool.stats().compression,
                CompressionStatsSnapshot::default()
            );

            write_case(&pool, mode, "repeat.bin", &repeat);
            let compressed = pool.stats().compression;
            let (saved, unused) = codec_snapshots(&compressed, codec);
            assert_eq!(*unused, CodecCompressionStatsSnapshot::default());
            assert_eq!(saved.stripes_compressed, STRIPES as u64);
            assert_eq!(saved.stripes_incompressible, 0);
            assert_eq!(saved.stripes_skipped, 0);
            assert_eq!(saved.input_bytes, repeat.len() as u64);
            assert!(saved.stored_bytes > 0 && saved.stored_bytes < saved.input_bytes / 2);
            assert!(saved.encode_time_ns > 0);
            let savings =
                100.0 * (saved.input_bytes - saved.stored_bytes) as f64 / saved.input_bytes as f64;

            write_case(&pool, mode, "random.bin", &random);
            let mixed = pool.stats().compression;
            let (mixed_codec, unused) = codec_snapshots(&mixed, codec);
            let random_bytes = (random.len() - STRIPE) as u64;
            assert_eq!(*unused, CodecCompressionStatsSnapshot::default());
            assert_eq!(mixed_codec.stripes_compressed, saved.stripes_compressed);
            // Item 28: 4 consecutive failures enter backoff (interval 4), then stripe 9 triggers 1 reprobe failure.
            assert_eq!(mixed_codec.stripes_incompressible, 5);
            assert_eq!(mixed_codec.stripes_skipped, (STRIPES - 1 - 5) as u64);
            assert_eq!(mixed_codec.input_bytes - saved.input_bytes, random_bytes);
            assert_eq!(mixed_codec.stored_bytes - saved.stored_bytes, random_bytes);
            assert!(mixed_codec.encode_time_ns > saved.encode_time_ns);
            assert_eq!(mixed.zero_stripes, 1);
            assert_eq!(mixed.zero_input_bytes, STRIPE as u64);
            println!("{mode:?}/{codec:?}: repeat {} -> {} bytes ({savings:.2}% saved, {} ns); random {random_bytes} -> {random_bytes} bytes (0% saved, {} failures, {} skips)",
                saved.input_bytes, saved.stored_bytes, saved.encode_time_ns,
                mixed_codec.stripes_incompressible, mixed_codec.stripes_skipped);

            write_case(&pool, mode, "extension.zip", &repeat[..STRIPE]);
            let extension = pool.stats().compression;
            let (extension_codec, _) = codec_snapshots(&extension, codec);
            assert_eq!(extension_codec.stripes_compressed, saved.stripes_compressed);
            assert_eq!(
                extension_codec.stripes_incompressible,
                mixed_codec.stripes_incompressible
            );
            assert_eq!(
                extension_codec.stripes_skipped,
                mixed_codec.stripes_skipped + 1
            );
            assert_eq!(
                extension_codec.input_bytes - mixed_codec.input_bytes,
                STRIPE as u64
            );
            assert_eq!(
                extension_codec.stored_bytes - mixed_codec.stored_bytes,
                STRIPE as u64
            );

            write_case(&pool, mode, "zero.bin", &vec![0; 2 * STRIPE]);
            let zero = pool.stats().compression;
            assert_eq!(codec_snapshots(&zero, codec).0, extension_codec);
            assert_eq!(zero.zero_stripes, 3);
            assert_eq!(zero.zero_input_bytes, 3 * STRIPE as u64);
            pool.shutdown().unwrap();
        }
    }
}

#[test]
fn metadata_only_zero_preallocation_uses_the_existing_zero_range_gauge() {
    let fixture = Fixture::new(1, CacheMode::WriteBack, CompressionCodec::Lz4);
    let pool = fixture.open(None);
    let id = pool.create_file("preallocated.bin", 0).unwrap().id;
    let len = 3 * STRIPE;
    pool.set_file_size(id, len as u64).unwrap();
    pool.drain_cache().unwrap();
    let stats = pool.stats();
    assert_eq!(stats.compression, CompressionStatsSnapshot::default());
    assert_eq!(stats.zero_stripes_skipped, 3);
    read_back(&pool, id, &vec![0; len]);
    pool.shutdown().unwrap();
}
