use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rusqlite::Connection;
use tempfile::{tempdir, TempDir};
use usbpool_core::io::shard_path;
use usbpool_core::pack::pack_path;
use usbpool_core::{
    CompressionCodec, FileTier, MemberDeviceIdentity, PoolEngine, PoolInitOptions, PoolOpenOptions,
    StoredCodec,
};

const STRIPE: usize = 256 * 1024;

struct Fixture {
    _temp: TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(members: usize, mut opts: PoolInitOptions) -> Self {
        let temp = tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|idx| temp.path().join(format!("usb{idx}")))
            .collect();
        let meta = temp.path().join("ssd");
        opts.meta_dir = Some(meta.clone());
        let manifest = PoolEngine::init(&roots, opts).unwrap();
        assert_eq!(manifest.format_version, 4);
        Self {
            _temp: temp,
            roots,
            meta,
        }
    }

    fn open(&self, opts: PoolOpenOptions) -> PoolEngine {
        PoolEngine::open_with_options(&self.roots, opts).unwrap()
    }

    fn stage(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("stage/{:02x}/{id:016x}.stg", id & 0xff))
    }

    fn shard_bytes(&self, id: u64) -> u64 {
        self.roots
            .iter()
            .map(|root| file_bytes(&shard_path(root, id)))
            .sum()
    }

    fn db(&self) -> Connection {
        Connection::open(self.meta.join("meta.db")).unwrap()
    }
}

fn file_bytes(path: &Path) -> u64 {
    match fs::metadata(path) {
        Ok(info) => info.len(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
        Err(err) => panic!("{err}"),
    }
}

fn read(pool: &PoolEngine, id: u64, offset: usize, expected: &[u8]) {
    let mut data = vec![0xF5; expected.len()];
    assert_eq!(
        pool.read_at(id, offset as u64, &mut data).unwrap(),
        expected.len()
    );
    assert!(data == expected, "bytes differ at offset {offset}");
}

fn noise(size: usize, mut seed: u64) -> Vec<u8> {
    if seed == 0 {
        seed = 1;
    }
    let mut result = Vec::with_capacity(size);
    while result.len() < size {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let word = seed.to_le_bytes();
        result.extend_from_slice(&word[..(size - result.len()).min(word.len())]);
    }
    result
}

fn until(mut condition: impl FnMut() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < Duration::from_secs(8), "timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn compressed_shards_reopen_with_parallel_and_unaligned_reads() {
    for codec in [CompressionCodec::Zstd, CompressionCodec::Lz4] {
        let fixture = Fixture::new(
            3,
            PoolInitOptions {
                compression: codec,
                reserve_percent: 0,
                ..PoolInitOptions::default()
            },
        );
        let pool = fixture.open(PoolOpenOptions::default());
        let id = pool.create_file("bulk.txt", 0).unwrap().id;
        let data: Vec<_> = b"repeatable text across all members\r\n"
            .iter()
            .copied()
            .cycle()
            .take(STRIPE * 20 + 123)
            .collect();
        pool.write_at(id, 0, &data).unwrap();
        assert_eq!(fixture.shard_bytes(id), 0);
        pool.drain_cache().unwrap();
        let physical = fixture.shard_bytes(id);
        assert!(physical > 0 && physical < data.len() as u64 * 30 / 100);
        let frame_bytes = 20 * 44 + 3 * (42 + "bulk.txt".len() as u64);
        let db = Connection::open(fixture.meta.join("meta.db")).unwrap();
        let pack_id: u64 = db
            .query_row("SELECT pack_id FROM small_packs", [], |row| row.get(0))
            .unwrap();
        drop(db);
        let pack_bytes: u64 = fixture
            .roots
            .iter()
            .map(|root| file_bytes(&pack_path(root, pack_id)))
            .sum();
        let stats = pool.stats();
        assert_eq!(
            stats.payload_usb_bytes + frame_bytes + 36,
            physical + pack_bytes
        );
        assert_eq!(stats.physical_usb_bytes, physical + pack_bytes);
        assert_eq!(stats.logical_usb_bytes, data.len() as u64);
        assert!(stats.disks.iter().all(|disk| disk.write_ops > 0));
        let write_ops: u64 = stats.disks.iter().map(|disk| disk.write_ops).sum();
        // Scheduling and placement can vary the number of members touched
        // per batch. Writes must still be coalesced by member.
        assert!(write_ops < 20, "uncoalesced member writes: {write_ops}");
        assert!(!fixture.stage(id).exists());
        pool.shutdown().unwrap();

        let info = PoolEngine::inspect(&fixture.roots).unwrap();
        assert_eq!(info.physical_usb_bytes + frame_bytes, physical + pack_bytes);
        let pool = fixture.open(PoolOpenOptions::default());
        read(&pool, id, 0, &data);
        for start in [17, STRIPE - 29, 5 * STRIPE + 923, 18 * STRIPE - 107] {
            read(&pool, id, start, &data[start..start + 123_456]);
        }
        for pos in (0..STRIPE * 2).step_by(8192) {
            read(&pool, id, pos, &data[pos..pos + 8192]);
        }
        pool.shutdown().unwrap();
    }
}

#[test]
fn all_zero_stripes_are_indexed_without_member_io() {
    let fixture = Fixture::new(3, PoolInitOptions::default());
    let overrides: BTreeMap<PathBuf, MemberDeviceIdentity> = fixture
        .roots
        .iter()
        .enumerate()
        .map(|(idx, root)| {
            (
                root.clone(),
                MemberDeviceIdentity {
                    volume_id: Some(format!("vol-{idx}")),
                    physical_disk_id: Some(idx as u32),
                },
            )
        })
        .collect();
    let pool = fixture.open(PoolOpenOptions {
        device_identity_overrides: overrides,
        ..Default::default()
    });
    let id = pool.create_file("all-zero.zip", 0).unwrap().id;
    let data = vec![0; 8 * STRIPE];
    pool.write_at(id, 0, &data).unwrap();
    pool.shutdown().unwrap();
    assert_eq!(fixture.shard_bytes(id), 0);
    let info = PoolEngine::inspect(&fixture.roots).unwrap();
    assert_eq!(info.zero_stripes_skipped, 8);
    assert_eq!(info.logical_usb_bytes, data.len() as u64);
    let pool = fixture.open(PoolOpenOptions::default());
    read(&pool, id, 0, &data);
    assert!(pool
        .stats()
        .disks
        .iter()
        .all(|disk| disk.read_ops == 0 && disk.write_ops == 0));
}

#[test]
fn extension_skip_and_four_failed_attempts_store_raw_then_reset() {
    let fixture = Fixture::new(
        2,
        PoolInitOptions {
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    );
    let pool = fixture.open(PoolOpenOptions::default());
    let mut raw = Vec::new();
    for name in ["backup.ZIP", "video.mp4"] {
        let id = pool.create_file(name, 0).unwrap().id;
        raw.push(id);
        pool.write_at(id, 0, &vec![7; STRIPE]).unwrap();
    }
    let id = pool.create_file("entropy.bin", 0).unwrap().id;
    raw.push(id);
    let mut data = noise(4 * STRIPE, 235);
    data.extend(vec![3; STRIPE]);
    pool.write_at(id, 0, &data).unwrap();
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().incompressible_files_skipped, 1);
    let db = fixture.db();
    for (idx, file) in raw.into_iter().enumerate() {
        let raw_count: u32 = db
            .query_row(
                "SELECT count(*) FROM stripe_map WHERE file_id=?1 AND codec=?2 AND stored_len=?3",
                rusqlite::params![file, StoredCodec::Raw as u8, STRIPE],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(raw_count, if idx == 2 { 5 } else { 1 });
    }
    read(&pool, id, 0, &data);
    drop(db);
    pool.shutdown().unwrap();
    let pool = fixture.open(PoolOpenOptions::default());
    assert_eq!(pool.stats().incompressible_files_skipped, 1);
    pool.set_file_size(id, 0).unwrap();
    assert_eq!(fixture.shard_bytes(id), 0);
    pool.write_at(id, 0, &vec![4; STRIPE]).unwrap();
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().incompressible_files_skipped, 0);
    assert!(fixture.shard_bytes(id) < STRIPE as u64 / 10);
}

#[test]
fn compaction_reclaims_appended_compressed_extents_and_preserves_data() {
    let fixture = Fixture::new(
        1,
        PoolInitOptions {
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    );
    let pool = fixture.open(PoolOpenOptions {
        auto_tier_enabled_override: Some(false),
        ..PoolOpenOptions::default()
    });
    let id = pool.create_file("compact.bin", 0).unwrap().id;
    let mut data = noise(STRIPE / 2, 432);
    data.resize(STRIPE, 0);
    pool.write_at(id, 0, &data).unwrap();
    pool.drain_cache().unwrap();
    let live = fixture.shard_bytes(id);
    assert!((100_000..STRIPE as u64).contains(&live));
    let mut peak = live;
    for index in 0..12 {
        data[..STRIPE / 2].copy_from_slice(&noise(STRIPE / 2, index + 932));
        pool.write_at(id, 0, &data).unwrap();
        pool.drain_cache().unwrap();
        let physical = fixture.shard_bytes(id);
        read(&pool, id, 0, &data);
        if physical < peak {
            assert!(peak - physical > 850_000);
            let stats = pool.stats();
            assert_eq!(
                physical,
                stats.payload_usb_bytes + 44 + 42 + "compact.bin".len() as u64
            );
            assert_eq!(stats.physical_usb_bytes, physical);
            pool.shutdown().unwrap();
            let pool = fixture.open(PoolOpenOptions::default());
            read(&pool, id, 0, &data);
            return;
        }
        peak = physical;
    }
    panic!("stale compressed extents were not reclaimed");
}

#[test]
fn reserved_capacity_is_excluded_per_member() {
    let fixture = Fixture::new(3, PoolInitOptions::default());
    let overrides: BTreeMap<PathBuf, MemberDeviceIdentity> = fixture
        .roots
        .iter()
        .enumerate()
        .map(|(idx, root)| {
            (
                root.clone(),
                MemberDeviceIdentity {
                    volume_id: Some(format!("vol-{idx}")),
                    physical_disk_id: Some(idx as u32),
                },
            )
        })
        .collect();
    let pool = fixture.open(PoolOpenOptions {
        device_identity_overrides: overrides,
        ..Default::default()
    });
    let space = pool.volume_space().unwrap();
    for member in &space.members {
        let reserved = member.total_bytes * 15 / 100;
        assert_eq!(member.reserved_bytes, reserved);
        assert_eq!(member.usable_total_bytes, member.total_bytes - reserved);
        assert_eq!(
            member.usable_free_bytes,
            member.free_bytes.saturating_sub(reserved)
        );
    }
    assert_eq!(
        space.effective_total_bytes,
        space
            .members
            .iter()
            .map(|m| m.usable_total_bytes)
            .sum::<u64>()
    );
    assert_eq!(
        space.effective_free_bytes,
        space
            .members
            .iter()
            .map(|m| m.usable_free_bytes)
            .sum::<u64>()
    );
    assert_eq!(
        space.reserved_total_bytes,
        space.members.iter().map(|m| m.reserved_bytes).sum::<u64>()
    );
    assert_eq!(pool.stats().reserved_usb_bytes, space.reserved_total_bytes);
}

#[test]
fn cooldown_and_limit_pause_background_batches_but_drain_interrupts() {
    const BATCH: usize = 16 * STRIPE;
    for (limit, cooldown) in [(1, 0), (0, 5000)] {
        let fixture = Fixture::new(
            1,
            PoolInitOptions {
                compression: CompressionCodec::None,
                reserve_percent: 0,
                ram_cache_bytes: (2 * BATCH) as u64,
                ..PoolInitOptions::default()
            },
        );
        let pool = fixture.open(PoolOpenOptions {
            destage_grace_ms: Some(60_000),
            destage_limit_mbps_override: Some(limit),
            destage_cooldown_ms_override: Some(cooldown),
            ..PoolOpenOptions::default()
        });
        let id = pool.create_file("regular.bin", 0).unwrap().id;
        // Each write reaches the force threshold, isolating the pause from grace.
        let data = vec![42; BATCH];
        pool.write_at(id, 0, &data).unwrap();
        until(|| pool.stats().logical_usb_bytes == BATCH as u64);
        pool.write_at(id, BATCH as u64, &data).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(pool.stats().logical_usb_bytes, BATCH as u64);
        let drain = Instant::now();
        pool.drain_cache().unwrap();
        assert!(drain.elapsed() < Duration::from_secs(3));
        assert_eq!(pool.stats().logical_usb_bytes, (2 * BATCH) as u64);
    }
}

#[test]
fn hot_rule_and_random_writes_survive_drain_shutdown_and_reopen() {
    let fixture = Fixture::new(
        2,
        PoolInitOptions {
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    );
    let pool = fixture.open(PoolOpenOptions {
        destage_grace_ms: Some(500),
        ..PoolOpenOptions::default()
    });
    let rule = pool.create_file("app.SQLITE", 0).unwrap();
    assert_eq!(rule.tier, FileTier::HotRule);
    let auto = pool.create_file("random.dat", 0).unwrap();
    assert_eq!(auto.tier, FileTier::Normal);
    let rule_data = vec![97; STRIPE * 2 + 111];
    let mut auto_data = vec![82; STRIPE * 2];
    pool.write_at(rule.id, 0, &rule_data).unwrap();
    pool.write_at(auto.id, 0, &auto_data).unwrap();
    for (index, offset) in [392, STRIPE + 19, 724].into_iter().enumerate() {
        pool.write_at(auto.id, offset as u64, &[51]).unwrap();
        auto_data[offset] = 51;
        let expected = if index == 2 {
            FileTier::HotAuto
        } else {
            FileTier::Normal
        };
        assert_eq!(pool.stat_id(auto.id).unwrap().tier, expected);
    }
    let renamed = pool.create_file("rename.me", 0).unwrap();
    pool.rename("rename.me", "rename.DB-WAL", false).unwrap();
    assert_eq!(pool.stat_id(renamed.id).unwrap().tier, FileTier::HotRule);
    std::thread::sleep(Duration::from_millis(550));
    pool.drain_cache().unwrap();
    assert_eq!(
        pool.stats().hot_tier_bytes,
        (rule_data.len() + auto_data.len()) as u64
    );
    pool.shutdown_with_mode(true).unwrap();
    for id in [rule.id, auto.id] {
        assert_eq!(fixture.shard_bytes(id), 0);
        assert!(fixture.stage(id).exists());
    }

    let pool = fixture.open(PoolOpenOptions::default());
    assert_eq!(pool.stat_id(rule.id).unwrap().tier, FileTier::HotRule);
    assert_eq!(pool.stat_id(auto.id).unwrap().tier, FileTier::HotAuto);
    read(&pool, rule.id, 0, &rule_data);
    read(&pool, auto.id, 0, &auto_data);
    pool.drain_all().unwrap();
    assert_eq!(pool.stats().hot_tier_bytes, 0);
    assert!(fixture.shard_bytes(rule.id) > 0);
    assert!(!fixture.stage(rule.id).exists());
    read(&pool, rule.id, 0, &rule_data);
    read(&pool, auto.id, 0, &auto_data);
}

#[test]
fn idle_time_and_lru_budget_demote_and_reclaim_staging() {
    let mut opts = PoolInitOptions {
        reserve_percent: 0,
        ..PoolInitOptions::default()
    };
    opts.auto_tier.max_hot_tier_bytes = (STRIPE * 2) as u64;
    let fixture = Fixture::new(2, opts);
    let pool = fixture.open(PoolOpenOptions::default());
    let first = pool.create_file("first.db", 0).unwrap().id;
    let second = pool.create_file("second.db", 0).unwrap().id;
    let data = vec![6; STRIPE * 2];
    pool.write_at(first, 0, &data).unwrap();
    pool.write_at(second, 0, &data).unwrap();
    until(|| {
        pool.stat_id(first).unwrap().tier == FileTier::Normal
            && pool.stats().clean_cache_bytes == (2 * STRIPE) as u64
    });
    assert!(fixture.stage(first).is_file());
    assert_eq!(pool.stat_id(second).unwrap().tier, FileTier::HotRule);
    assert!(fixture.shard_bytes(first) > 0);
    assert_eq!(fixture.shard_bytes(second), 0);
    pool.shutdown().unwrap();
    let pool = fixture.open(PoolOpenOptions {
        cold_after_secs_override: Some(1),
        ..PoolOpenOptions::default()
    });
    until(|| {
        pool.stat_id(second).unwrap().tier == FileTier::Normal
            && pool.stats().pending_dirty_stripes == 0
            && pool.stats().clean_cache_bytes == (2 * STRIPE) as u64
    });
    assert!(fixture.stage(second).is_file());
    assert_eq!(pool.stats().clean_cache_bytes, (2 * STRIPE) as u64);
    for id in [first, second] {
        assert!(fixture.shard_bytes(id) < data.len() as u64 / 10);
        read(&pool, id, 0, &data);
    }
}

#[test]
fn reopen_resolves_both_compaction_journal_phases() {
    let fixture = Fixture::new(
        1,
        PoolInitOptions {
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    );
    let pool = fixture.open(PoolOpenOptions::default());
    let id = pool.create_file("journal.txt", 0).unwrap().id;
    pool.write_at(id, 0, &vec![1; STRIPE]).unwrap();
    pool.drain_cache().unwrap();
    let current = vec![2; STRIPE];
    pool.write_at(id, 0, &current).unwrap();
    pool.shutdown().unwrap();

    let shard = shard_path(&fixture.roots[0], id);
    let temp = shard.with_extension("shd.compact");
    let physical = file_bytes(&shard);
    let db = fixture.db();
    let (offset, len): (usize, usize) = db
        .query_row(
            "SELECT disk_offset, stored_len FROM stripe_map WHERE file_id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(offset > 0);
    fs::write(&temp, b"interrupted copy").unwrap();
    db.execute("INSERT INTO pending_compaction VALUES (?1, 0, 0)", [id])
        .unwrap();
    drop(db);

    let pool = fixture.open(PoolOpenOptions::default());
    assert!(!temp.exists());
    assert_eq!(file_bytes(&shard), physical);
    read(&pool, id, 0, &current);
    pool.shutdown().unwrap();

    let bytes = fs::read(&shard).unwrap();
    let header_len = 44;
    fs::write(&temp, &bytes[offset - header_len..offset + len]).unwrap();
    let mut db = fixture.db();
    let tx = db.transaction().unwrap();
    tx.execute("UPDATE stripe_map SET disk_offset=?2 WHERE file_id=?1", rusqlite::params![id, header_len])
        .unwrap();
    tx.execute("INSERT INTO pending_compaction VALUES (?1, 0, 1)", [id])
        .unwrap();
    tx.commit().unwrap();
    drop(db);
    let pool = fixture.open(PoolOpenOptions::default());
    assert!(!temp.exists());
    assert_eq!(file_bytes(&shard), (header_len + len) as u64);
    read(&pool, id, 0, &current);
    pool.shutdown().unwrap();
    assert_eq!(
        fixture
            .db()
            .query_row("SELECT count(*) FROM pending_compaction", [], |row| row
                .get::<_, u32>(0),)
            .unwrap(),
        0
    );
}

#[test]
fn oversized_hot_file_demotes_and_legacy_format_reports_configuration_error() {
    let mut opts = PoolInitOptions {
        reserve_percent: 0,
        ..PoolInitOptions::default()
    };
    opts.auto_tier.max_hot_file_bytes = STRIPE as u64;
    opts.auto_tier.hot_extensions = vec!["SQLITE".into()];
    let fixture = Fixture::new(1, opts);
    let pool = fixture.open(PoolOpenOptions::default());
    assert_eq!(pool.manifest().auto_tier.hot_extensions, ["sqlite"]);
    let entry = pool.create_file("oversized.sqlite", 0).unwrap();
    assert_eq!(entry.tier, FileTier::HotRule);
    let data = vec![23; STRIPE * 2];
    pool.write_at(entry.id, 0, &data).unwrap();
    assert_eq!(pool.stat_id(entry.id).unwrap().tier, FileTier::Normal);
    pool.shutdown().unwrap();
    assert!(fixture.shard_bytes(entry.id) > 0);
    assert!(!fixture.stage(entry.id).exists());

    let path = fixture.roots[0].join("pool.json");
    let mut json: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    json["format_version"] = 2.into();
    json.as_object_mut().unwrap().remove("auto_tier");
    fs::write(path, serde_json::to_vec(&json).unwrap()).unwrap();
    assert!(matches!(
        PoolEngine::open(&fixture.roots),
        Err(usbpool_core::PoolError::InvalidConfig(message)) if message.contains("version 2")
    ));
}

#[test]
fn a_partial_raw_read_detects_a_truncated_extent() {
    let fixture = Fixture::new(
        1,
        PoolInitOptions {
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    );
    let pool = fixture.open(PoolOpenOptions::default());
    let id = pool.create_file("raw.zip", 0).unwrap().id;
    pool.write_at(id, 0, &vec![19; STRIPE]).unwrap();
    pool.shutdown().unwrap();
    let shard = shard_path(&fixture.roots[0], id);
    fs::OpenOptions::new()
        .write(true)
        .open(shard)
        .unwrap()
        .set_len(128)
        .unwrap();
    let pool = fixture.open(PoolOpenOptions::default());
    assert!(matches!(
        pool.read_at(id, 0, &mut [0; 32]),
        Err(usbpool_core::PoolError::InvalidPoolState(_))
    ));
}

#[test]
fn reopening_trims_unindexed_appends_and_preserves_dirty_ssd_data() {
    use std::io::Write;

    let fixture = Fixture::new(
        1,
        PoolInitOptions {
            reserve_percent: 0,
            ..PoolInitOptions::default()
        },
    );
    let pool = fixture.open(PoolOpenOptions::default());
    let id = pool.create_file("append.zip", 0).unwrap().id;
    pool.write_at(id, 0, &vec![1; STRIPE]).unwrap();
    pool.drain_cache().unwrap();
    let latest = vec![2; STRIPE];
    pool.write_at(id, 0, &latest).unwrap();
    pool.shutdown_with_mode(false).unwrap();
    let shard = shard_path(&fixture.roots[0], id);
    let committed_end = file_bytes(&shard);
    fs::OpenOptions::new()
        .append(true)
        .open(&shard)
        .unwrap()
        .write_all(&latest)
        .unwrap();

    let pool = fixture.open(PoolOpenOptions::default());
    assert_eq!(file_bytes(&shard), committed_end);
    read(&pool, id, 0, &latest);
    pool.drain_cache().unwrap();
    read(&pool, id, 0, &latest);
    assert!(!fixture.stage(id).exists());
}
