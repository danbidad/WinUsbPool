use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension};
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::pack::pack_path;
use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, RaidMode, StoredCodec,
};

const STRIPE: usize = 4096;

struct Fixture {
    _temp: TempDir,
    meta: PathBuf,
    roots: Vec<PathBuf>,
}

impl Fixture {
    fn new(members: usize, raid_mode: RaidMode, pack_replication: u8) -> Self {
        Self::with_options(
            members,
            raid_mode,
            Some(pack_replication),
            CompressionCodec::None,
        )
    }

    fn with_writeback_compression(
        members: usize,
        raid_mode: RaidMode,
        pack_replication: u8,
        compression: CompressionCodec,
    ) -> Self {
        Self::with_cache_and_compression(
            members,
            raid_mode,
            Some(pack_replication),
            CacheMode::WriteBack,
            compression,
        )
    }

    fn with_default_pack_replication(members: usize, raid_mode: RaidMode) -> Self {
        Self::with_options(members, raid_mode, None, CompressionCodec::None)
    }

    fn with_options(
        members: usize,
        raid_mode: RaidMode,
        pack_replication: Option<u8>,
        compression: CompressionCodec,
    ) -> Self {
        Self::with_cache_and_compression(
            members,
            raid_mode,
            pack_replication,
            CacheMode::WriteThrough,
            compression,
        )
    }

    fn with_cache_and_compression(
        members: usize,
        raid_mode: RaidMode,
        pack_replication: Option<u8>,
        cache_mode: CacheMode,
        compression: CompressionCodec,
    ) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let meta = temp.path().join("ssd");
        let roots = (0..members)
            .map(|id| temp.path().join(format!("member{id}")))
            .collect::<Vec<_>>();
        let mut options = PoolInitOptions {
            meta_dir: Some(meta.clone()),
            stripe_size: STRIPE,
            raid_mode,
            cache_mode,
            allow_shared_device_for_test: true,
            compression,
            payload_mask: false,
            reserve_percent: 0,
            destage_grace_secs: 3600,
            auto_tier: AutoTierConfig {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        };
        if let Some(replication) = pack_replication {
            options.pack_replication = replication;
        }
        PoolEngine::init(&roots, options).unwrap();
        Self {
            _temp: temp,
            meta,
            roots,
        }
    }

    fn open(&self, grace_ms: Option<u64>) -> PoolEngine {
        PoolEngine::open_with_options(&self.roots, self.open_options(grace_ms)).unwrap()
    }

    fn open_options(&self, grace_ms: Option<u64>) -> PoolOpenOptions {
        PoolOpenOptions {
            destage_grace_ms: grace_ms,
            auto_tier_enabled_override: Some(false),
            ..Default::default()
        }
    }

    fn db(&self) -> Connection {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }

    fn small_pack_location(&self, file_id: u64) -> (u64, u32) {
        self.db()
            .query_row(
                "SELECT p.pack_id, p.disk_idx
                 FROM small_pack_entries e
                 JOIN small_packs p USING (pack_id)
                 WHERE e.file_id = ?1",
                [file_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }
}

fn payload(len: usize, seed: usize) -> Vec<u8> {
    (0..len)
        .map(|index| ((index.wrapping_mul(31) + seed.wrapping_mul(17)) % 251 + 1) as u8)
        .collect()
}

fn write(pool: &PoolEngine, name: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

fn assert_read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(actual, expected);
}

fn wait_until(mut condition: impl FnMut() -> bool, message: &str) {
    let deadline = Instant::now() + Duration::from_secs(12);
    while !condition() {
        assert!(Instant::now() < deadline, "{message}");
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_small_pack(fixture: &Fixture, file_ids: &[u64]) {
    let db = fixture.db();
    wait_until(
        || {
            file_ids.iter().all(|id| {
                db.query_row(
                    "SELECT 1 FROM small_pack_entries WHERE file_id = ?1",
                    [id],
                    |_| Ok(()),
                )
                .optional()
                .unwrap()
                .is_some()
            })
        },
        "small files were not packed",
    );
}

fn corrupt_byte(path: &Path, offset: usize) {
    let mut bytes = fs::read(path).unwrap();
    assert!(offset < bytes.len());
    bytes[offset] ^= 0x40;
    fs::write(path, bytes).unwrap();
}

#[test]
fn raid0_degraded_read_survives_missing_member_failure_and_rejects_writes_exactly() {
    let fixture = Fixture::new(3, RaidMode::Raid0, 1);
    let pool = fixture.open(Some(0));
    let expected = [payload(STRIPE, 1), payload(STRIPE, 2), payload(STRIPE, 3)];
    let ids = expected
        .iter()
        .enumerate()
        .map(|(index, bytes)| write(&pool, &format!("single-{index}.bin"), bytes))
        .collect::<Vec<_>>();
    pool.drain_cache().unwrap();

    let placement = fixture.db();
    let members = ids
        .iter()
        .map(|id| {
            placement
                .query_row(
                    "SELECT disk_idx FROM stripe_map WHERE file_id = ?1 AND stored_len > 0",
                    [id],
                    |row| row.get::<_, u32>(0),
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        members
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
    drop(placement);
    pool.shutdown_with_mode(false).unwrap();

    let missing = 1u32;
    let offline = members
        .iter()
        .position(|member| *member == missing)
        .unwrap();
    let online = members
        .iter()
        .position(|member| *member != missing)
        .unwrap();
    let roots = fixture
        .roots
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != missing as usize)
        .map(|(_, path)| path.clone())
        .collect::<Vec<_>>();
    let degraded = PoolEngine::open_degraded(&roots, fixture.open_options(Some(0))).unwrap();
    assert!(degraded.is_degraded());
    assert_eq!(degraded.missing_members(), vec![missing]);

    assert!(degraded.read_at(ids[offline], 0, &mut [0; STRIPE]).is_err());
    assert_read(&degraded, ids[online], &expected[online]);
    match degraded.write_at(ids[online], 0, b"blocked") {
        Err(PoolError::InvalidPoolState(message)) => {
            assert_eq!(message, "pool is read-only in degraded mode");
        }
        other => panic!("expected exact degraded read-only error, got {other:?}"),
    }
    degraded.shutdown_with_mode(false).unwrap();
}

#[test]
fn raid5_fully_destaged_multistripe_files_recover_with_each_member_missing() {
    for missing in 0..3u32 {
        let fixture =
            Fixture::with_writeback_compression(3, RaidMode::Raid5, 1, CompressionCodec::Zstd);
        let pool = fixture.open(Some(0));
        let expected = payload(9 * STRIPE, missing as usize + 11);
        let id = write(&pool, "parity-recovery.bin", &expected);
        let compressed = vec![0x6d; 5 * STRIPE];
        let compressed_id = write(&pool, "compressed.bin", &compressed);
        pool.drain_cache().unwrap();
        assert_eq!(pool.stats().pending_dirty_stripes, 0);
        let db = fixture.db();
        for (file_id, stripe_count) in [(id, 9u64), (compressed_id, 5)] {
            let durable_stripes: u64 = db
                .query_row(
                    "SELECT COUNT(*) FROM stripe_map WHERE file_id = ?1 AND stored_len > 0",
                    [file_id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(durable_stripes, stripe_count);
        }
        let zstd_stripes: u64 = db
            .query_row(
                "SELECT COUNT(*) FROM stripe_map WHERE file_id = ?1 AND codec = ?2",
                rusqlite::params![compressed_id, StoredCodec::Zstd as u8],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            zstd_stripes, 5,
            "compressed file should use Zstd on every stripe"
        );
        drop(db);
        pool.shutdown_with_mode(false).unwrap();
        fs::remove_dir_all(&fixture.roots[missing as usize]).unwrap();

        let roots = fixture
            .roots
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != missing as usize)
            .map(|(_, path)| path.clone())
            .collect::<Vec<_>>();
        let degraded = PoolEngine::open_degraded(&roots, fixture.open_options(Some(0))).unwrap();
        assert!(degraded.is_degraded());
        assert_eq!(degraded.missing_members(), vec![missing]);
        assert_read(&degraded, id, &expected);
        assert_read(&degraded, compressed_id, &compressed);
        degraded.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn two_member_raid5_write_through_recovers_after_one_member_directory_is_deleted() {
    let fixture = Fixture::new(2, RaidMode::Raid5, 1);
    let pool = fixture.open(Some(0));
    let expected = payload(7 * STRIPE, 83);
    let id = write(&pool, "two-member.bin", &expected);
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 0);
    pool.shutdown_with_mode(false).unwrap();

    fs::remove_dir_all(&fixture.roots[1]).unwrap();
    let online = vec![fixture.roots[0].clone()];
    let degraded = PoolEngine::open_degraded(&online, fixture.open_options(Some(0))).unwrap();
    assert!(degraded.is_degraded());
    assert_eq!(degraded.missing_members(), vec![1]);
    assert_read(&degraded, id, &expected);
    degraded.shutdown_with_mode(false).unwrap();
}

#[test]
fn raid5_parity_tracks_overwrites_and_truncation_after_a_member_is_lost() {
    let fixture = Fixture::new(3, RaidMode::Raid5, 1);
    let pool = fixture.open(Some(0));
    let mut expected = payload(7 * STRIPE + 123, 29);
    let id = write(&pool, "mutated.bin", &expected);

    let patch = payload(STRIPE + 211, 41);
    let offset = STRIPE as u64 - 83;
    pool.write_at(id, offset, &patch).unwrap();
    expected[offset as usize..offset as usize + patch.len()].copy_from_slice(&patch);
    let overwrite = payload(STRIPE, 47);
    pool.write_at(id, (4 * STRIPE) as u64, &overwrite).unwrap();
    expected[4 * STRIPE..5 * STRIPE].copy_from_slice(&overwrite);

    let final_size = 3 * STRIPE + 177;
    pool.set_file_size(id, final_size as u64).unwrap();
    expected.truncate(final_size);
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_dirty_stripes, 0);
    pool.shutdown_with_mode(false).unwrap();

    let missing = 2usize;
    let roots = fixture
        .roots
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != missing)
        .map(|(_, path)| path.clone())
        .collect::<Vec<_>>();
    let degraded = PoolEngine::open_degraded(&roots, fixture.open_options(Some(0))).unwrap();
    assert_eq!(degraded.missing_members(), vec![missing as u32]);
    assert_read(&degraded, id, &expected);
    degraded.shutdown_with_mode(false).unwrap();
}

#[test]
fn raid5_compaction_keeps_historical_frames_for_unchanged_stripes() {
    let fixture = Fixture::new(3, RaidMode::Raid5, 1);
    let pool = fixture.open(None);
    let mut expected = payload(640 * STRIPE, 11);
    let id = write(&pool, "compacted.bin", &expected);
    let original_member: usize = fixture
        .db()
        .query_row(
            "SELECT disk_idx FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 0",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    for seed in [34, 55, 79] {
        let updated = payload(expected.len() - STRIPE, seed);
        pool.write_at(id, STRIPE as u64, &updated).unwrap();
        expected[STRIPE..].copy_from_slice(&updated);
    }
    pool.drain_cache().unwrap();
    let physical: u64 = fixture
        .roots
        .iter()
        .filter_map(|root| fs::metadata(shard_path(root, id)).ok())
        .map(|info| info.len())
        .sum();
    assert!(
        physical < 3 * expected.len() as u64,
        "stale frames were not compacted"
    );
    pool.shutdown_with_mode(false).unwrap();

    fs::remove_dir_all(&fixture.roots[original_member]).unwrap();
    let degraded = PoolEngine::open_degraded(&fixture.roots, fixture.open_options(None)).unwrap();
    assert_eq!(degraded.missing_members(), vec![original_member as u32]);
    assert_read(&degraded, id, &expected);
    degraded.shutdown().unwrap();
}

#[test]
fn replicated_small_packs_read_after_primary_corruption_and_primary_removal() {
    let fixture = Fixture::new(2, RaidMode::Raid0, 2);
    let pool = fixture.open(Some(10));
    let first = payload(1700, 3);
    let second = payload(2300, 5);
    let first_id = write(&pool, "small-a.bin", &first);
    let second_id = write(&pool, "small-b.bin", &second);
    pool.drain_cache().unwrap();
    wait_for_small_pack(&fixture, &[first_id, second_id]);
    let (pack_id, primary) = fixture.small_pack_location(first_id);
    assert_eq!(fixture.small_pack_location(second_id).0, pack_id);
    pool.shutdown_with_mode(false).unwrap();

    let primary_path = pack_path(&fixture.roots[primary as usize], pack_id);
    let replica_path = fixture
        .roots
        .iter()
        .enumerate()
        .find(|(id, root)| *id != primary as usize && pack_path(root, pack_id).is_file())
        .map(|(_, root)| pack_path(root, pack_id))
        .expect("replicated pack should have a second member copy");
    assert!(primary_path.is_file());
    assert!(replica_path.is_file());
    let primary_size = fs::metadata(&primary_path).unwrap().len() as usize;
    assert!(primary_size > 36);
    corrupt_byte(&primary_path, primary_size - 1);

    let pool = fixture.open(Some(10));
    assert_read(&pool, first_id, &first);
    assert_read(&pool, second_id, &second);
    pool.shutdown_with_mode(false).unwrap();

    let online = fixture
        .roots
        .iter()
        .enumerate()
        .filter(|(id, _)| *id != primary as usize)
        .map(|(_, root)| root.clone())
        .collect::<Vec<_>>();
    let degraded = PoolEngine::open_degraded(&online, fixture.open_options(Some(10))).unwrap();
    assert!(degraded.is_degraded());
    assert_eq!(degraded.missing_members(), vec![primary]);
    assert_read(&degraded, first_id, &first);
    assert_read(&degraded, second_id, &second);
    degraded.shutdown_with_mode(false).unwrap();
}

#[test]
fn scrub_repairs_a_bit_flipped_raid5_shard_and_replicated_pack() {
    let fixture = Fixture::new(3, RaidMode::Raid5, 2);
    let pool = fixture.open(Some(10));
    let large = payload(6 * STRIPE + 317, 67);
    let small = payload(1900, 71);
    let large_id = write(&pool, "scrub-large.bin", &large);
    let small_id = write(&pool, "scrub-small.bin", &small);
    pool.drain_cache().unwrap();
    wait_for_small_pack(&fixture, &[small_id]);

    let (stripe_member, stripe_offset, stripe_len): (u32, u64, u32) = fixture
        .db()
        .query_row(
            "SELECT disk_idx, disk_offset, stored_len
             FROM stripe_map
             WHERE file_id = ?1 AND stored_len > 0
             ORDER BY stripe_idx LIMIT 1",
            [large_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(stripe_len as usize, STRIPE);
    let (pack_id, pack_member) = fixture.small_pack_location(small_id);
    pool.shutdown_with_mode(false).unwrap();

    let shard = shard_path(&fixture.roots[stripe_member as usize], large_id);
    corrupt_byte(&shard, stripe_offset as usize + stripe_len as usize / 2);
    let pack = pack_path(&fixture.roots[pack_member as usize], pack_id);
    let pack_size = fs::metadata(&pack).unwrap().len() as usize;
    assert!(pack_size > 36);
    corrupt_byte(&pack, pack_size - 1);

    let pool = fixture.open(Some(10));
    let corrupted = STRIPE / 2;
    let mut single = [0];
    let read_single = |single: &mut [u8; 1]| {
        assert_eq!(pool.read_at(large_id, corrupted as u64, single).unwrap(), 1);
    };
    read_single(&mut single);
    assert_eq!(single, [large[corrupted]]);
    let bytes_read = || {
        pool.stats()
            .disks
            .iter()
            .map(|disk| disk.bytes_read)
            .sum::<u64>()
    };
    let before = bytes_read();
    read_single(&mut single);
    assert_eq!(single, [large[corrupted]]);
    assert_eq!(bytes_read(), before);
    let start = corrupted - 1;
    let mut unaligned = vec![0; STRIPE + 3];
    assert_eq!(
        pool.read_at(large_id, start as u64, &mut unaligned).unwrap(),
        unaligned.len()
    );
    assert_eq!(unaligned, large[start..start + unaligned.len()]);
    let mut full = vec![0; STRIPE];
    assert_eq!(pool.read_at(large_id, 0, &mut full).unwrap(), STRIPE);
    assert_eq!(full, large[..STRIPE]);

    let repaired = pool.scrub().unwrap();
    assert!(repaired.stripes_checked > 0);
    assert!(repaired.packs_checked > 0);
    assert_eq!(repaired.stripes_corrupt, 1);
    assert_eq!(repaired.packs_corrupt, 1);
    assert_eq!(repaired.stripes_repaired, 1);
    assert_eq!(repaired.packs_repaired, 1);
    assert!(
        repaired.errors.is_empty(),
        "scrub errors: {:?}",
        repaired.errors
    );
    let before = bytes_read();
    read_single(&mut single);
    assert_eq!(single, [large[corrupted]]);
    assert!(bytes_read() > before);

    let clean = pool.scrub().unwrap();
    assert!(clean.stripes_checked > 0);
    assert!(clean.packs_checked > 0);
    assert_eq!(clean.stripes_corrupt, 0);
    assert_eq!(clean.packs_corrupt, 0);
    assert_eq!(clean.stripes_repaired, 0);
    assert_eq!(clean.packs_repaired, 0);
    assert!(clean.errors.is_empty(), "scrub errors: {:?}", clean.errors);
    assert_read(&pool, large_id, &large);
    assert_read(&pool, small_id, &small);
    let replacement = large[corrupted] ^ 0xff;
    pool.write_at(large_id, corrupted as u64, &[replacement])
        .unwrap();
    read_single(&mut single);
    assert_eq!(single, [replacement]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn v4_default_single_copy_pack_schema_adds_replica_column_on_reopen() {
    let fixture = Fixture::with_default_pack_replication(1, RaidMode::Raid0);
    let pool = fixture.open(Some(10));
    let expected = payload(1200, 97);
    let id = write(&pool, "legacy-pack.bin", &expected);
    pool.drain_cache().unwrap();
    wait_for_small_pack(&fixture, &[id]);
    assert_eq!(pool.manifest().pack_replication, 1);
    assert_eq!(pool.manifest().format_version, 4);
    pool.shutdown_with_mode(false).unwrap();

    let db = fixture.db();
    db.execute("ALTER TABLE small_packs DROP COLUMN replica_disk_idx", [])
        .unwrap();
    let replica_column: u64 = db
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('small_packs') WHERE name = 'replica_disk_idx'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(replica_column, 0);
    drop(db);

    let reopened = fixture.open(Some(10));
    let replica_column: u64 = fixture
        .db()
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('small_packs') WHERE name = 'replica_disk_idx'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(replica_column, 1);
    assert_read(&reopened, id, &expected);
    reopened.shutdown_with_mode(false).unwrap();
}

#[test]
fn scrub_detects_and_repairs_parity_with_intact_data() {
    let f = Fixture::new(2, RaidMode::Raid5, 2);
    let pool = f.open(None);
    let data = payload(6 * STRIPE, 13);
    let id = write(&pool, "protected", &data);
    let (disk, offset): (usize, usize) = f
        .db()
        .query_row(
            "SELECT parity_disk, parity_offset FROM parity_groups ORDER BY group_id LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let path = f.roots[disk].join("data/parity.par");
    corrupt_byte(&path, offset + 32);
    let damaged = fs::read(&path).unwrap();
    let check = pool.scrub_with_repair(false).unwrap();
    assert!(check.parity_checked > 0);
    assert_eq!(check.parity_corrupt, 1);
    assert_eq!(check.parity_repaired, 0);
    assert_eq!(fs::read(&path).unwrap(), damaged);
    let repair = pool.scrub().unwrap();
    assert_eq!(repair.parity_corrupt, 1);
    assert_eq!(repair.parity_repaired, 1);
    assert!(repair.errors.is_empty(), "{:?}", repair.errors);
    assert_eq!(pool.scrub().unwrap().parity_corrupt, 0);
    assert_read(&pool, id, &data);
    pool.shutdown().unwrap();
}

#[test]
fn raid5_reclaims_stale_parity_on_drain_and_last_delete() {
    let f = Fixture::new(2, RaidMode::Raid5, 2);
    let pool = f.open(None);
    let data = payload(6 * STRIPE, 21);
    let id = write(&pool, "live", &data);
    for seed in 22..25 {
        pool.write_at(id, 0, &payload(data.len(), seed)).unwrap();
        pool.flush_file(id).unwrap();
    }
    pool.shutdown_with_mode(false).unwrap();
    let expected = (6 * (32 + STRIPE)) as u64;
    let parity_bytes = || {
        f.roots
            .iter()
            .map(|root| fs::metadata(root.join("data/parity.par")).map_or(0, |meta| meta.len()))
            .sum::<u64>()
    };
    assert_eq!(parity_bytes(), expected);
    let pool = f.open(None);
    assert_read(&pool, id, &payload(data.len(), 24));
    pool.delete_path("live").unwrap();
    wait_until(|| parity_bytes() == 0, "deleted file parity was not reclaimed");
    pool.shutdown().unwrap();
}

#[test]
fn mixed_deletes_reclaim_backing_on_drain_and_shutdown() {
    let f = Fixture::with_writeback_compression(2, RaidMode::Raid5, 2, CompressionCodec::None);
    let pool = f.open(None);
    let small = payload(128, 12);
    let large = payload(2 * STRIPE + 128, 21);
    let keep_small = write(&pool, "keep-small", &small);
    let keep_large = write(&pool, "keep-large", &large);
    let mut deleted = Vec::new();
    for i in 0..140 {
        let path = format!("remove-{i}");
        let data = if i % 10 == 0 { &small } else { &large };
        deleted.push((write(&pool, &path, data), path, data.len() == small.len()));
    }
    pool.drain_cache().unwrap();
    for &(id, _, is_small) in &deleted {
        f.small_pack_location(id);
        assert_eq!(f.roots.iter().any(|root| shard_path(root, id).exists()), !is_small);
    }

    let cached = write(&pool, "cached", &large);
    pool.flush_file(cached).unwrap();
    let local = |id, dir, ext| {
        f.meta.join(dir).join(format!("{:02x}", id & 0xff)).join(format!("{id:016x}.{ext}"))
    };
    assert!(local(cached, "stage", "stg").exists());
    assert!(local(cached, "tails", "tail").exists());
    pool.delete_path("cached").unwrap();
    let assert_clean = |id| {
        assert!(!local(id, "stage", "stg").exists());
        assert!(!local(id, "tails", "tail").exists());
        assert!(f.roots.iter().all(|root| !shard_path(root, id).exists()));
    };
    let assert_no_cleanup_rows = || {
        let count: u64 = f.db().query_row("SELECT count(*) FROM pending_cleanup", [], |row| row.get(0)).unwrap();
        assert_eq!(count, 0);
    };

    let (drained, shutdown) = deleted.split_at(130);
    for (_, path, _) in drained {
        pool.delete_path(path).unwrap();
    }
    pool.drain_cache().unwrap();
    assert_clean(cached);
    for &(id, _, _) in drained {
        assert_clean(id);
    }
    assert_no_cleanup_rows();

    for (_, path, _) in shutdown {
        pool.delete_path(path).unwrap();
    }
    pool.shutdown().unwrap();
    for &(id, _, _) in shutdown {
        assert_clean(id);
    }
    assert_no_cleanup_rows();

    let pool = f.open(None);
    let report = pool.scrub_with_repair(false).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_read(&pool, keep_small, &small);
    assert_read(&pool, keep_large, &large);
    pool.shutdown().unwrap();
}

#[test]
fn scrub_right_after_delete_waits_for_shard_cleanup() {
    let f = Fixture::new(2, RaidMode::Raid5, 2);
    let pool = f.open(None);
    let data = payload(2 * STRIPE, 21);
    let id = write(&pool, "remove", &data);
    let keep = write(&pool, "keep", &data);
    pool.drain_cache().unwrap();
    assert!(f.roots.iter().any(|root| shard_path(root, id).exists()));
    pool.delete_path("remove").unwrap();
    let report = pool.scrub_with_repair(true).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert!(f.roots.iter().all(|root| !shard_path(root, id).exists()));
    assert_read(&pool, keep, &data);
    pool.shutdown().unwrap();
}

#[test]
fn raid5_recovers_both_parity_compaction_crash_stages() {
    for ready in [false, true] {
        let f = Fixture::new(2, RaidMode::Raid5, 2);
        let pool = f.open(None);
        let data = payload(STRIPE, 31);
        let id = write(&pool, "file", &data);
        pool.shutdown().unwrap();
        let db = f.db();
        let (group, disk): (u64, usize) = db
            .query_row(
                "SELECT group_id, parity_disk FROM parity_groups",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let path = f.roots[disk].join("data/parity.par");
        let compact = f.roots[disk].join("data/parity.par.compact");
        let frame = fs::read(&path).unwrap();
        fs::write(&compact, &frame).unwrap();
        fs::write(&path, [vec![0; frame.len()], frame].concat()).unwrap();
        db.execute(
            "UPDATE parity_groups SET parity_offset = ?1 WHERE group_id = ?2",
            ((if ready { 0 } else { STRIPE + 32 }) as u64, group),
        )
        .unwrap();
        db.execute(
            "INSERT INTO pending_parity_compaction VALUES (?1, ?2)",
            (disk, ready),
        )
        .unwrap();
        drop(db);

        let degraded =
            PoolEngine::open_degraded(&[f.roots[disk].clone()], f.open_options(None)).unwrap();
        assert_read(&degraded, id, &data);
        degraded.shutdown().unwrap();
        assert!(compact.exists());
        let pool = f.open(None);
        assert!(!compact.exists());
        assert_eq!(
            f.db()
                .query_row("SELECT count(*) FROM pending_parity_compaction", [], |r| {
                    r.get::<_, usize>(0)
                })
                .unwrap(),
            0
        );
        assert_eq!(pool.scrub_with_repair(false).unwrap().parity_corrupt, 0);
        pool.shutdown().unwrap();
        let degraded =
            PoolEngine::open_degraded(&[f.roots[disk].clone()], f.open_options(None)).unwrap();
        assert_read(&degraded, id, &data);
        degraded.shutdown().unwrap();
    }
}
