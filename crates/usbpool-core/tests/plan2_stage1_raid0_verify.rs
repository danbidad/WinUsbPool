use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::{CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions, RaidMode};

const STRIPE: usize = 4096;
const HEADER: usize = 44;

struct Fixture {
    roots: [PathBuf; 1],
    meta: PathBuf,
    _temp: TempDir,
}

impl Fixture {
    fn new(compression: CompressionCodec, payload_mask: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member")];
        let meta = temp.path().join("metadata");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid0,
                cache_mode: CacheMode::WriteThrough,
                compression,
                reserve_percent: 0,
                payload_mask,
                meta_dir: Some(meta.clone()),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        Self {
            roots,
            meta,
            _temp: temp,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn seed(&self, data: &[u8]) -> u64 {
        let pool = self.open();
        let id = pool.create_file("data.bin", 0).unwrap().id;
        assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
        pool.shutdown().unwrap();
        id
    }

    fn shard(&self, id: u64) -> PathBuf {
        shard_path(&self.roots[0], id)
    }

    fn flip_last_byte(&self, id: u64) -> Vec<u8> {
        let path = self.shard(id);
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(path, &bytes).unwrap();
        bytes
    }

    fn extent(&self, id: u64) -> (u64, usize, u8) {
        Connection::open(self.meta.join("meta.db"))
            .unwrap()
            .query_row(
                "SELECT disk_offset, stored_len, codec FROM stripe_map
                 WHERE file_id = ? AND stripe_idx = 0",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }
}

fn assert_invalid_data<T: std::fmt::Debug>(result: usbpool_core::Result<T>, message: &str) {
    match result.unwrap_err() {
        PoolError::Io(error) => {
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            assert!(error.to_string().contains(message), "{error}");
        }
        other => panic!("expected InvalidData, got {other:?}"),
    }
}

#[test]
fn corrupted_raw_stripe_rejects_reads_partial_overwrite_and_shrink() {
    let fixture = Fixture::new(CompressionCodec::None, true);
    let id = fixture.seed(&[42; STRIPE]);
    let damaged = fixture.flip_last_byte(id);
    let extent = fixture.extent(id);
    let pool = fixture.open();
    let entry = pool.stat_id(id).unwrap();

    let mut full = [0xAA; STRIPE];
    let mut first = [0xAA];
    assert_invalid_data(pool.read_at(id, 0, &mut full), "CRC32 mismatch");
    assert_invalid_data(pool.read_at(id, 0, &mut first), "CRC32 mismatch");
    assert!(full.iter().all(|&byte| byte != 42 && byte != 43));
    assert_ne!(first, [42]);
    assert_invalid_data(pool.write_at(id, 0, &[7]), "CRC32 mismatch");
    assert_invalid_data(pool.set_file_size(id, 1), "CRC32 mismatch");
    assert_eq!(pool.stat_id(id).unwrap(), entry);
    assert_eq!(pool.stats().legacy_unverified_reads, 0);
    pool.shutdown().unwrap();

    let pool = fixture.open();
    assert_eq!(pool.stat_id(id).unwrap(), entry);
    assert_eq!(fixture.extent(id), extent);
    assert_eq!(fs::read(fixture.shard(id)).unwrap(), damaged);
    let report = pool.scrub().unwrap();
    assert_eq!(report.stripes_checked, 1);
    assert_eq!(report.stripes_corrupt, 1);
    assert_eq!(report.stripes_repaired, 0);
    pool.shutdown().unwrap();
}

#[test]
fn full_overwrite_replaces_a_corrupted_raw_stripe_without_reading_it() {
    let fixture = Fixture::new(CompressionCodec::None, true);
    let id = fixture.seed(&[42; STRIPE]);
    fixture.flip_last_byte(id);
    let pool = fixture.open();
    let before = pool.stats().disks[0].bytes_read;

    assert_eq!(pool.write_at(id, 0, &[9; STRIPE]).unwrap(), STRIPE);
    assert_eq!(pool.stats().disks[0].bytes_read, before);
    let mut actual = [0; STRIPE];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), STRIPE);
    assert_eq!(actual, [9; STRIPE]);
    let report = pool.scrub().unwrap();
    assert_eq!(report.stripes_checked, 1);
    assert_eq!(report.stripes_corrupt, 0);
    pool.shutdown().unwrap();
}

#[test]
fn partial_reads_cache_verified_plaintext_and_see_overwrites() {
    let fixture = Fixture::new(CompressionCodec::None, true);
    let id = fixture.seed(&[42; STRIPE]);
    let pool = fixture.open();
    let before = pool.stats();
    let mut byte = [0];

    assert_eq!(pool.read_at(id, 17, &mut byte).unwrap(), 1);
    assert_eq!(byte, [42]);
    let verified = pool.stats();
    assert_eq!(
        verified.disks[0].bytes_read - before.disks[0].bytes_read,
        (STRIPE + HEADER) as u64
    );
    assert_eq!(verified.ram_clean_bytes, STRIPE as u64);
    assert_eq!(pool.read_at(id, 123, &mut byte).unwrap(), 1);
    assert_eq!(byte, [42]);
    let cached = pool.stats();
    assert_eq!(cached.ram_clean_hits, verified.ram_clean_hits + 1);
    assert_eq!(cached.disks[0].bytes_read, verified.disks[0].bytes_read);

    assert_eq!(pool.write_at(id, 17, &[7]).unwrap(), 1);
    assert_eq!(pool.read_at(id, 17, &mut byte).unwrap(), 1);
    assert_eq!(byte, [7]);
    pool.shutdown().unwrap();
}

#[test]
fn legacy_raw_shards_remain_readable_and_are_counted_separately() {
    for offset in [0, STRIPE] {
        let fixture = Fixture::new(CompressionCodec::None, false);
        let id = fixture.seed(&[42; STRIPE]);
        let mut bytes = vec![0x57; offset];
        bytes.extend_from_slice(&[42; STRIPE]);
        fs::write(fixture.shard(id), bytes).unwrap();
        Connection::open(fixture.meta.join("meta.db"))
            .unwrap()
            .execute(
                "UPDATE stripe_map SET disk_offset = ?1, write_gen = 0 WHERE file_id = ?2",
                rusqlite::params![offset, id],
            )
            .unwrap();
        let pool = fixture.open();

        assert_eq!(pool.stats().legacy_unverified_reads, 0);
        for count in 1..=2 {
            let mut byte = [0];
            assert_eq!(pool.read_at(id, 17, &mut byte).unwrap(), 1);
            assert_eq!(byte, [42]);
            let stats = pool.stats();
            assert_eq!(stats.legacy_unverified_reads, count);
            assert_eq!(stats.ram_clean_bytes, 0);
        }
        pool.shutdown().unwrap();
    }
}

#[test]
fn read_ahead_checks_compressed_crc_before_returning_a_partial_read() {
    for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
        let fixture = Fixture::new(codec, true);
        let id = fixture.seed(&[42; 3 * STRIPE]);
        assert!(fixture.extent(id).1 < STRIPE);
        fixture.flip_last_byte(id);
        let pool = fixture.open();
        let mut stripe = [0; STRIPE];

        for offset in [0, STRIPE] {
            assert_eq!(
                pool.read_at(id, offset as u64, &mut stripe).unwrap(),
                STRIPE
            );
            assert_eq!(stripe, [42; STRIPE]);
        }
        assert_invalid_data(
            pool.read_at(id, (2 * STRIPE) as u64, &mut [0]),
            "CRC32 mismatch",
        );
        assert_eq!(pool.stats().legacy_unverified_reads, 0);
        pool.shutdown().unwrap();
    }
}

#[test]
fn corrupted_magic_or_v2_header_checksum_is_rejected() {
    for field in [0, 10] {
        let fixture = Fixture::new(CompressionCodec::None, false);
        let id = fixture.seed(&[42; STRIPE]);
        let header = fixture.extent(id).0 as usize - HEADER;
        let shard = fixture.shard(id);
        let mut bytes = fs::read(&shard).unwrap();
        assert_eq!(&bytes[..8], b"USBSHDR1");
        assert_eq!(bytes[header + 8], 3);
        bytes[header + field] ^= 1;
        fs::write(shard, bytes).unwrap();
        let pool = fixture.open();

        assert_invalid_data(pool.read_at(id, 0, &mut [0]), "invalid stripe frame header");
        assert_eq!(pool.stats().legacy_unverified_reads, 0);
        pool.shutdown().unwrap();
    }
}
