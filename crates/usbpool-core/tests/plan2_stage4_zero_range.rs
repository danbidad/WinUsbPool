use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::io::shard_path;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions,
    PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;

struct Fixture {
    dir: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(raid: RaidMode, mode: CacheMode) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let count = if raid == RaidMode::Raid5 { 3 } else { 1 };
        let roots: Vec<_> = (0..count)
            .map(|i| dir.path().join(format!("member{i}")))
            .collect();
        let meta = dir.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: raid,
                cache_mode: mode,
                compression: CompressionCodec::None,
                stripe_size: STRIPE,
                max_cache_bytes: 16 * 1024 * 1024,
                ram_cache_bytes: 16 * 1024 * 1024,
                allow_shared_device_for_test: true,
                meta_dir: Some(meta.clone()),
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, roots, meta }
    }

    fn options(meta: &Path, grace_ms: u64) -> PoolOpenOptions {
        PoolOpenOptions {
            meta_dir_override: Some(meta.to_path_buf()),
            auto_tier_enabled_override: Some(false),
            destage_grace_ms: Some(grace_ms),
            ..Default::default()
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(&self.roots, Self::options(&self.meta, 60_000)).unwrap()
    }

    fn db(&self) -> Connection {
        let db = Connection::open(self.meta.join("meta.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }

    fn parity_bytes(&self) -> u64 {
        self.roots
            .iter()
            .map(|root| fs::metadata(root.join("data/parity.par")).map_or(0, |meta| meta.len()))
            .sum()
    }
}

fn generation(db: &Connection) -> u64 {
    db.query_row("SELECT generation FROM meta_state", [], |row| row.get(0))
        .unwrap()
}

fn data_bytes_written(pool: &PoolEngine) -> u64 {
    pool.stats()
        .disks
        .iter()
        .map(|disk| disk.bytes_written)
        .sum()
}

fn check(pool: &PoolEngine, id: u64, expected: &[u8]) {
    assert_eq!(pool.stat_id(id).unwrap().size, expected.len() as u64);
    let mut actual = vec![0xa5; expected.len() + 1];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(&actual[..expected.len()], expected);
    assert_eq!(actual[expected.len()], 0xa5);
}

#[test]
fn aligned_and_unaligned_ranges_survive_reopen_and_member_loss() {
    for raid in [RaidMode::Raid0, RaidMode::Raid5] {
        for mode in [CacheMode::WriteThrough, CacheMode::WriteBack] {
            let fixture = Fixture::new(raid, mode);
            let pool = fixture.open();
            let db = fixture.db();
            let mut files = Vec::new();
            for stripes in [128, 512] {
                let id = pool
                    .create_file(&format!("aligned-{stripes}"), 0)
                    .unwrap()
                    .id;
                let mut data: Vec<_> = (0..(stripes + 5) * STRIPE)
                    .map(|i| (i / STRIPE % 251 + 1) as u8)
                    .collect();
                pool.write_at(id, 0, &data).unwrap();
                pool.drain_cache().unwrap();
                check(&pool, id, &data);
                let gen_before = generation(&db);
                let shard_before = data_bytes_written(&pool);
                let parity_before = fixture.parity_bytes();
                let started = Instant::now();
                let first = STRIPE;
                let end = (stripes + 1) * STRIPE;
                pool.zero_range(id, first as u64, end as u64).unwrap();
                let elapsed = started.elapsed();
                let commits = generation(&db) - gen_before;
                let shard_bytes = data_bytes_written(&pool) - shard_before;
                assert_eq!(commits, 1);
                assert_eq!(shard_bytes, 0);
                assert_eq!(fixture.parity_bytes(), parity_before);
                let zero_count: u64 = db.query_row(
                    "SELECT stripe_count FROM zero_ranges WHERE file_id = ?1 AND start_stripe = 1",
                    [id],
                    |row| row.get(0),
                ).unwrap();
                assert_eq!(zero_count, stripes as u64);
                eprintln!("{raid:?}/{mode:?} aligned {stripes}: {commits} commit, {shard_bytes} shard bytes, 0 parity growth bytes, {elapsed:?}");
                data[first..end].fill(0);
                check(&pool, id, &data);
                files.push((id, data));
            }

            let id = pool.create_file("partial-edges-and-tail", 0).unwrap().id;
            let mut data = vec![0x6d; 138 * STRIPE + 3072];
            pool.write_at(id, 0, &data).unwrap();
            pool.drain_cache().unwrap();
            let gen_before = generation(&db);
            let shard_before = data_bytes_written(&pool);
            let parity_before = fixture.parity_bytes();
            let started = Instant::now();
            let end = 130 * STRIPE + 1024;
            pool.zero_range(id, 1024, end as u64).unwrap();
            data[1024..end].fill(0);
            let elapsed = started.elapsed();
            check(&pool, id, &data);
            pool.drain_cache().unwrap();
            let commits = generation(&db) - gen_before;
            let shard_bytes = data_bytes_written(&pool) - shard_before;
            let parity_growth = fixture.parity_bytes().saturating_sub(parity_before);
            assert!((2..=8).contains(&commits), "{commits}");
            assert!(shard_bytes <= 2 * (STRIPE as u64 + 64), "{shard_bytes}");
            assert!(
                parity_growth <= 2 * (STRIPE as u64 + 128),
                "{parity_growth}"
            );
            eprintln!("{raid:?}/{mode:?} partial: {commits} commits, {shard_bytes} shard bytes, {parity_growth} parity growth bytes, {elapsed:?}");
            let gen_before = generation(&db);
            let bytes_before = data_bytes_written(&pool);
            let started = Instant::now();
            let end = data.len() - 1024;
            pool.zero_range(id, (137 * STRIPE) as u64, end as u64)
                .unwrap();
            let elapsed = started.elapsed();
            data[137 * STRIPE..end].fill(0);
            check(&pool, id, &data);
            pool.drain_cache().unwrap();
            let commits = generation(&db) - gen_before;
            let pack_bytes = data_bytes_written(&pool) - bytes_before;
            assert!((1..=4).contains(&commits), "{commits}");
            assert!(pack_bytes <= 2 * (3072 + 256), "{pack_bytes}");
            eprintln!("{raid:?}/{mode:?} file tail: {commits} commits, {pack_bytes} pack bytes, {elapsed:?}");
            files.push((id, data));
            let scrub = pool.scrub().unwrap();
            assert!(scrub.errors.is_empty(), "{:?}", scrub.errors);
            pool.shutdown().unwrap();
            drop(db);

            let pool = fixture.open();
            for (id, data) in &files {
                check(&pool, *id, data);
            }
            assert!(pool.scrub().unwrap().errors.is_empty());
            pool.shutdown().unwrap();

            if raid == RaidMode::Raid5 {
                let db = fixture.db();
                let missing: usize = db
                    .query_row(
                        "SELECT disk_idx FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 0",
                        [files[0].0],
                        |row| row.get(0),
                    )
                    .unwrap();
                drop(db);
                let online: Vec<_> = fixture
                    .roots
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| *i != missing)
                    .map(|(_, root)| root.clone())
                    .collect();
                let pool =
                    PoolEngine::open_degraded(&online, Fixture::options(&fixture.meta, 60_000))
                        .unwrap();
                for (id, data) in &files {
                    check(&pool, *id, data);
                }
                pool.shutdown().unwrap();
            }

            for root in &fixture.roots {
                let backups = root.join("meta_backups");
                if backups.exists() {
                    fs::remove_dir_all(backups).unwrap();
                }
            }
            let rebuilt = fixture.dir.path().join("rebuilt");
            let report = rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
            assert_eq!(report.lost_bytes, 0);
            let pool =
                PoolEngine::open_with_options(&fixture.roots, Fixture::options(&rebuilt, 60_000))
                    .unwrap();
            for (id, data) in &files {
                check(&pool, *id, data);
            }
            assert!(pool.scrub().unwrap().errors.is_empty());
            pool.shutdown().unwrap();
        }
    }
}

#[test]
fn former_win_fsp_loop_committed_for_each_stripe() {
    let fixture = Fixture::new(RaidMode::Raid0, CacheMode::WriteThrough);
    let pool = fixture.open();
    let db = fixture.db();
    let id = pool.create_file("loop-baseline", 0).unwrap().id;
    let count = 128;
    pool.write_at(id, 0, &vec![0x31; count * STRIPE]).unwrap();
    pool.drain_cache().unwrap();
    let gen_before = generation(&db);
    let bytes_before = data_bytes_written(&pool);
    let started = Instant::now();
    for idx in 0..count {
        pool.write_at(id, (idx * STRIPE) as u64, &[0; STRIPE])
            .unwrap();
    }
    let elapsed = started.elapsed();
    let commits = generation(&db) - gen_before;
    let bytes = data_bytes_written(&pool) - bytes_before;
    assert_eq!(commits, 2 * count as u64);
    assert_eq!(bytes, 0);
    eprintln!("RAID0/WriteThrough former loop {count}: {commits} commits, {bytes} shard bytes, {elapsed:?}");
    check(&pool, id, &vec![0; count * STRIPE]);
    pool.shutdown().unwrap();
}

#[test]
fn zeroing_unflushed_growth_preserves_previously_saved_tail() {
    let fixture = Fixture::new(RaidMode::Raid5, CacheMode::WriteBack);
    let pool = fixture.open();
    let mut files = Vec::new();
    for (name, first) in [("tail-covered", 0), ("tail-retained", STRIPE)] {
        let id = pool.create_file(name, 0).unwrap().id;
        let mut data = vec![0x59; 1368];
        pool.write_at(id, 0, &data).unwrap();
        pool.drain_cache().unwrap();
        let new_size = 32 * STRIPE;
        pool.write_at(id, data.len() as u64, &vec![0x72; new_size - data.len()])
            .unwrap();
        data.resize(new_size, 0x72);
        let before = data_bytes_written(&pool);
        pool.zero_range(id, first as u64, new_size as u64).unwrap();
        let written = data_bytes_written(&pool) - before;
        if first == 0 {
            assert_eq!(written, 0);
        } else {
            let shards: Vec<_> = fixture
                .roots
                .iter()
                .filter_map(|root| fs::metadata(shard_path(root, id)).ok())
                .collect();
            assert_eq!(shards.len(), 1);
            // A new shard includes the file hint as well as the stripe frame.
            assert_eq!(written, shards[0].len());
            assert!((STRIPE as u64..2 * STRIPE as u64).contains(&written));
        }
        data[first..].fill(0);
        check(&pool, id, &data);
        files.push((id, data));
    }
    pool.shutdown_with_mode(false).unwrap();
    let pool = fixture.open();
    for (id, data) in files {
        check(&pool, id, &data);
    }
    assert!(pool.scrub().unwrap().errors.is_empty());
    pool.shutdown().unwrap();
}

#[test]
fn stale_range_and_concurrent_shrink_never_extend_eof() {
    let fixture = Fixture::new(RaidMode::Raid5, CacheMode::WriteBack);
    let pool = fixture.open();
    let id = pool.create_file("shrink", 0).unwrap().id;
    let original = vec![0x45; 16 * STRIPE + 3017];
    let start = STRIPE + 101;
    let smaller = 4 * STRIPE + 107;
    let mut expected = original[..smaller].to_vec();
    expected[start..].fill(0);
    pool.write_at(id, 0, &original).unwrap();
    let stale_end = pool.stat_id(id).unwrap().size;
    pool.set_file_size(id, smaller as u64).unwrap();
    pool.zero_range(id, start as u64, stale_end).unwrap();
    check(&pool, id, &expected);
    pool.zero_range(id, (smaller + 1) as u64, u64::MAX).unwrap();
    check(&pool, id, &expected);

    for _ in 0..6 {
        pool.write_at(id, 0, &original).unwrap();
        let barrier = Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                pool.set_file_size(id, smaller as u64).unwrap();
            });
            barrier.wait();
            pool.zero_range(id, start as u64, stale_end).unwrap();
        });
        check(&pool, id, &expected);
    }
    pool.shutdown().unwrap();
}

#[test]
fn cached_and_dirty_stripes_are_invalidated_immediately() {
    for raid in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(raid, CacheMode::WriteBack);
        let pool =
            PoolEngine::open_with_options(&fixture.roots, Fixture::options(&fixture.meta, 0))
                .unwrap();
        let id = pool.create_file("stage-clean", 0).unwrap().id;
        pool.write_at(id, 0, &vec![0x32; 8 * STRIPE]).unwrap();
        pool.flush_file(id).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while pool.stats().clean_cache_bytes < (8 * STRIPE) as u64 {
            assert!(
                Instant::now() < deadline,
                "stage clean cache was not populated"
            );
            thread::sleep(Duration::from_millis(10));
        }
        let hits = pool.stats().clean_cache_hits;
        check(&pool, id, &vec![0x32; 8 * STRIPE]);
        assert!(pool.stats().clean_cache_hits >= hits + 8);
        pool.zero_range(id, STRIPE as u64, (7 * STRIPE) as u64)
            .unwrap();
        let mut data = vec![0x32; 8 * STRIPE];
        data[STRIPE..7 * STRIPE].fill(0);
        check(&pool, id, &data);
        pool.shutdown().unwrap();

        let pool = fixture.open();
        check(&pool, id, &data);
        let read_bytes = || {
            pool.stats()
                .disks
                .iter()
                .map(|disk| disk.bytes_read)
                .sum::<u64>()
        };
        let before = read_bytes();
        check(&pool, id, &data);
        assert_eq!(
            read_bytes(),
            before,
            "member data should be served from memory"
        );
        pool.zero_range(id, 0, STRIPE as u64).unwrap();
        data[..STRIPE].fill(0);
        check(&pool, id, &data);

        let id = pool.create_file("dirty", 0).unwrap().id;
        let mut data = vec![0x17; 16 * STRIPE];
        pool.write_at(id, 0, &data).unwrap();
        pool.flush_file(id).unwrap();
        pool.write_at(id, (4 * STRIPE) as u64, &vec![0x93; 4 * STRIPE])
            .unwrap();
        assert!(pool.stats().pending_stage_bytes > 0);
        pool.write_at(id, (16 * STRIPE) as u64, &vec![0x47; 4 * STRIPE])
            .unwrap();
        assert!(pool.stats().ram_dirty_bytes > 0);
        let before = data_bytes_written(&pool);
        pool.zero_range(id, STRIPE as u64, (20 * STRIPE) as u64)
            .unwrap();
        assert_eq!(data_bytes_written(&pool), before);
        data.resize(20 * STRIPE, 0);
        data[STRIPE..].fill(0);
        check(&pool, id, &data);
        pool.shutdown_with_mode(false).unwrap();
        let pool = fixture.open();
        check(&pool, id, &data);
        pool.shutdown().unwrap();
    }
}
