use std::fs;
use std::path::{Path, PathBuf};

use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;

struct Fixture {
    pool: PoolEngine,
    roots: Vec<PathBuf>,
    _temp: tempfile::TempDir,
}

impl Fixture {
    fn new(
        members: usize,
        raid_mode: RaidMode,
        stripe_size: usize,
        compression: CompressionCodec,
        pack_replication: u8,
    ) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|index| temp.path().join(format!("member{index}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(temp.path().join("meta")),
                cache_mode: CacheMode::WriteThrough,
                stripe_size,
                raid_mode,
                compression,
                pack_replication,
                allow_shared_device_for_test: true,
                reserve_percent: 0,
                max_cache_bytes: 0,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _temp: temp,
            roots,
            pool,
        }
    }

    fn write_file(&self, name: &str, bytes: &[u8]) -> u64 {
        let id = self.pool.create_file(name, 0).unwrap().id;
        assert_eq!(self.pool.write_at(id, 0, bytes).unwrap(), bytes.len());
        self.pool.flush_file(id).unwrap();
        id
    }

    fn bytes_in(&self, directory: &str, suffixes: &[&str]) -> u64 {
        self.roots
            .iter()
            .map(|root| file_bytes(&root.join(directory), suffixes))
            .sum()
    }

    fn shard_bytes(&self) -> u64 {
        self.bytes_in("data", &[".shd", ".shd.compact"])
    }

    fn parity_bytes(&self) -> u64 {
        self.bytes_in("data", &[".par", ".par.compact"])
    }

    fn allocated_bytes(&self) -> u64 {
        self.shard_bytes() + self.parity_bytes() + self.bytes_in("packs", &[".pak"])
    }
}

fn file_bytes(path: &Path, suffixes: &[&str]) -> u64 {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(error) => panic!("{}: {error}", path.display()),
    };
    if metadata.is_dir() {
        fs::read_dir(path)
            .unwrap()
            .map(|entry| file_bytes(&entry.unwrap().path(), suffixes))
            .sum()
    } else if path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| suffixes.iter().any(|suffix| name.ends_with(suffix)))
    {
        metadata.len()
    } else {
        0
    }
}

#[test]
fn raid5_reports_parity_and_frame_cost_for_an_uncompressed_stripe() {
    let fixture = Fixture::new(2, RaidMode::Raid5, STRIPE, CompressionCodec::None, 2);
    fixture.write_file("raw.bin", &[0x5a; STRIPE]);
    let stats = fixture.pool.stats();

    assert_eq!(stats.logical_usb_bytes, 4096);
    assert_eq!(stats.payload_usb_bytes, 4096);
    assert_eq!(stats.stripe_header_usb_bytes, 93);
    assert_eq!(stats.parity_usb_bytes, 4128);
    assert_eq!(stats.parity_usb_bytes, fixture.parity_bytes());
    assert_eq!(fixture.shard_bytes(), 4189);
    assert_eq!(stats.pack_overhead_usb_bytes, 0);
    assert_eq!(stats.pending_reclaim_usb_bytes, 0);
    assert_eq!(stats.active_protected_usb_bytes, 8317);
    assert_eq!(stats.physical_usb_bytes, 8317);
    assert_eq!(stats.allocated_usb_bytes, fixture.allocated_bytes());
    assert_eq!(stats.allocated_usb_bytes, 8317);
    assert_eq!(stats.compression_ratio(), 1.0);
    assert_eq!(stats.compression_saved_percent(), 0.0);
    assert!((stats.storage_overhead_percent() - 100.0 * (8317.0 - 4096.0) / 4096.0).abs() < 1e-10);
    fixture.pool.shutdown().unwrap();
}

#[test]
fn raid0_counts_one_pack_payload_and_both_pack_copies() {
    let fixture = Fixture::new(2, RaidMode::Raid0, STRIPE, CompressionCodec::None, 2);
    let tail = b"replicated tail";
    fixture.write_file("stripe.bin", &[0x5a; STRIPE]);
    fixture.write_file("tail.txt", tail);
    let stats = fixture.pool.stats();
    let data_bytes = fixture.shard_bytes();
    let primary_bytes = file_bytes(&fixture.roots[0].join("packs"), &[".pak"]);
    let replica_bytes = file_bytes(&fixture.roots[1].join("packs"), &[".pak"]);
    let pack_header = 36;
    let pack_payload = 10 + 42 + "tail.txt".len() as u64 + tail.len() as u64;

    assert_eq!(stats.logical_usb_bytes, (STRIPE + tail.len()) as u64);
    assert_eq!(primary_bytes, pack_header + pack_payload);
    assert_eq!(replica_bytes, primary_bytes);
    assert_eq!(stats.payload_usb_bytes, STRIPE as u64 + pack_payload);
    assert_eq!(stats.pack_overhead_usb_bytes, pack_header + replica_bytes);
    assert_eq!(stats.stripe_header_usb_bytes, data_bytes - STRIPE as u64);
    assert_eq!(stats.parity_usb_bytes, 0);
    assert_eq!(stats.pending_reclaim_usb_bytes, 0);
    assert_eq!(
        stats.active_protected_usb_bytes,
        data_bytes + primary_bytes + replica_bytes
    );
    assert_eq!(stats.physical_usb_bytes, stats.active_protected_usb_bytes);
    assert_eq!(stats.allocated_usb_bytes, fixture.allocated_bytes());
    fixture.pool.shutdown().unwrap();
}

#[test]
fn overwritten_frames_count_as_allocated_until_compaction() {
    const LARGE_STRIPE: usize = 256 * 1024;
    let fixture = Fixture::new(1, RaidMode::Raid0, LARGE_STRIPE, CompressionCodec::None, 1);
    let mut data = vec![1; LARGE_STRIPE];
    let id = fixture.write_file("overwrite.bin", &data);
    let initial = fixture.pool.stats();
    assert_eq!(initial.pending_reclaim_usb_bytes, 0);

    data.fill(2);
    assert_eq!(fixture.pool.write_at(id, 0, &data).unwrap(), data.len());
    fixture.pool.flush_file(id).unwrap();
    let before_compaction = fixture.pool.stats();
    assert_eq!(
        before_compaction.active_protected_usb_bytes,
        initial.active_protected_usb_bytes
    );
    assert_eq!(
        before_compaction.pending_reclaim_usb_bytes,
        LARGE_STRIPE as u64 + 44
    );
    assert_eq!(
        before_compaction.allocated_usb_bytes,
        fixture.allocated_bytes()
    );
    assert_eq!(
        before_compaction.allocated_usb_bytes,
        before_compaction.active_protected_usb_bytes + before_compaction.pending_reclaim_usb_bytes
    );

    // Four stale raw frames exceed the compaction threshold.
    for byte in 3..=5 {
        data.fill(byte);
        assert_eq!(fixture.pool.write_at(id, 0, &data).unwrap(), data.len());
        fixture.pool.drain_cache().unwrap();
    }
    let compacted = fixture.pool.stats();
    assert_eq!(compacted.pending_reclaim_usb_bytes, 0);
    assert_eq!(
        compacted.active_protected_usb_bytes,
        initial.active_protected_usb_bytes
    );
    assert_eq!(compacted.allocated_usb_bytes, initial.allocated_usb_bytes);
    assert_eq!(compacted.allocated_usb_bytes, fixture.allocated_bytes());
    let mut readback = vec![0; data.len()];
    assert_eq!(
        fixture.pool.read_at(id, 0, &mut readback).unwrap(),
        data.len()
    );
    assert_eq!(readback, data);
    fixture.pool.shutdown().unwrap();
}

#[test]
fn compression_metrics_use_payload_instead_of_protected_size() {
    let fixture = Fixture::new(1, RaidMode::Raid0, STRIPE, CompressionCodec::Zstd, 1);
    let empty = fixture.pool.stats();
    assert_eq!(empty.compression_ratio(), 1.0);
    assert_eq!(empty.compression_saved_percent(), 0.0);
    assert_eq!(empty.storage_overhead_percent(), 0.0);

    fixture.write_file("repeat.bin", &[0x5a; STRIPE]);
    let stats = fixture.pool.stats();
    assert_eq!(stats.logical_usb_bytes, STRIPE as u64);
    assert!(stats.payload_usb_bytes > 0);
    assert!(stats.payload_usb_bytes < stats.active_protected_usb_bytes);
    assert!(stats.active_protected_usb_bytes < stats.logical_usb_bytes);
    assert_eq!(stats.active_protected_usb_bytes, fixture.allocated_bytes());
    let logical = stats.logical_usb_bytes as f64;
    let payload = stats.payload_usb_bytes as f64;
    assert!((stats.compression_ratio() - logical / payload).abs() < 1e-10);
    assert!(
        (stats.compression_saved_percent() - 100.0 * (logical - payload) / logical).abs() < 1e-10
    );
    assert_eq!(stats.storage_overhead_percent(), 0.0);
    fixture.pool.shutdown().unwrap();
}
