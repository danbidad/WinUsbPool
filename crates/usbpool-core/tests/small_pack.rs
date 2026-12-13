use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension};
use usbpool_core::mask::DOMAIN_META_BACKUP;
use usbpool_core::pack::pack_path;
use usbpool_core::{
    CacheMode, CompressionCodec, FileTier, MemberTarget, PayloadMask, PoolEngine, PoolInitOptions,
    PoolManifest, PoolOpenOptions,
};

const STRIPE: usize = 256 * 1024;
const SMALL_PACK_MIN_BATCH: usize = 512 * 1024;

struct Fixture {
    _temp: tempfile::TempDir,
    roots: Vec<PathBuf>,
    manifest: PoolManifest,
}

impl Fixture {
    fn new(members: usize) -> Self {
        Self::new_with_pack_replication(members, 1)
    }

    fn new_with_pack_replication(members: usize, pack_replication: u8) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|i| temp.path().join(format!("usb{i}")))
            .collect();
        let manifest = PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                meta_dir: Some(temp.path().join("ssd")),
                reserve_percent: 0,
                compression: CompressionCodec::Zstd,
                pack_replication,
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _temp: temp,
            roots,
            manifest,
        }
    }

    fn open(&self, grace: Option<u64>) -> PoolEngine {
        self.open_with_mode(grace, None)
    }

    fn open_with_mode(&self, grace: Option<u64>, mode: Option<CacheMode>) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: grace,
                cache_mode_override: mode,
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn open_with_retries(
        &self,
        grace: Option<u64>,
        max_cache_bytes: Option<u64>,
        retry_delays: Vec<Duration>,
    ) -> PoolEngine {
        PoolEngine::open_with_retry_delays(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: grace,
                max_cache_bytes_override: max_cache_bytes,
                ..Default::default()
            },
            retry_delays,
        )
        .unwrap()
    }

    fn db(&self) -> Connection {
        let conn = Connection::open(self.manifest.meta_dir.join("meta.db")).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        conn
    }

    fn entry_pack(&self, file_id: u64) -> Option<(u64, usize)> {
        self.db()
            .query_row(
                "SELECT p.pack_id, p.disk_idx FROM small_pack_entries e
             JOIN small_packs p USING (pack_id) WHERE e.file_id = ?1",
                [file_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .unwrap()
    }

    fn pack_record(&self, file_id: u64) -> Option<(u64, u32, Option<u32>)> {
        self.db()
            .query_row(
                "SELECT p.pack_id, p.disk_idx, p.replica_disk_idx FROM small_pack_entries e
             JOIN small_packs p USING (pack_id) WHERE e.file_id = ?1",
                [file_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .unwrap()
    }

    fn next_pack_id(&self) -> u64 {
        self.db()
            .query_row(
                "SELECT next_pack_id FROM pack_state WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn file_times(&self, file_id: u64) -> (i64, i64) {
        self.db()
            .query_row(
                "SELECT modified_ns, last_write_ns FROM nodes WHERE id = ?1",
                [file_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }

    fn small_pack_counts(&self) -> (u64, u64) {
        let db = self.db();
        let packs = db
            .query_row("SELECT COUNT(*) FROM small_packs", [], |row| row.get(0))
            .unwrap();
        let entries = db
            .query_row("SELECT COUNT(*) FROM small_pack_entries", [], |row| {
                row.get(0)
            })
            .unwrap();
        (packs, entries)
    }

    fn tail(&self, file: u64) -> PathBuf {
        self.manifest
            .meta_dir
            .join("tails")
            .join(format!("{:02x}", file & 0xff))
            .join(format!("{file:016x}.tail"))
    }

    fn pack_files(&self, pool: PoolEngine, files: &[u64]) -> PoolEngine {
        pool.shutdown_with_mode(false).unwrap();
        let pool = self.open(Some(10));
        wait_until(|| {
            files
                .iter()
                .all(|&file| self.entry_pack(file).is_some() && !self.tail(file).exists())
        });
        pool
    }
}

fn wait_until(mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(12);
    while !done() {
        assert!(
            Instant::now() < deadline,
            "background pack operation did not complete"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for(timeout: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if done() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn pack_write_ops(pool: &PoolEngine) -> Vec<u64> {
    pool.stats()
        .disks
        .iter()
        .map(|stats| stats.write_ops)
        .collect()
}

fn write(pool: &PoolEngine, name: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

fn write_preallocated(pool: &PoolEngine, name: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    pool.note_file_opened(id);
    pool.set_file_size(id, data.len() as u64).unwrap();
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

fn assert_read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut actual = vec![0; expected.len() + 1];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(&actual[..expected.len()], expected);
}

#[test]
fn packs_small_files_across_members_and_reads_from_memory_without_restoring_tails() {
    let f = Fixture::new(2);
    let pool = f.open(None);
    pool.create_dir("folder", 0).unwrap();
    // Cross the 4 MiB raw target so the second pack must receive a separate placement.
    let files: Vec<_> = (0..42)
        .map(|i| write(&pool, &format!("folder/file{i:02}"), &vec![i; 100 * 1024]))
        .collect();
    let pool = f.pack_files(pool, &files);
    let mut members: Vec<_> = files
        .iter()
        .map(|&id| f.entry_pack(id).unwrap().1)
        .collect();
    members.sort_unstable();
    members.dedup();
    assert_eq!(members, [0, 1]);
    let reads = || {
        pool.stats()
            .disks
            .iter()
            .map(|stats| stats.read_ops)
            .sum::<u64>()
    };
    let first = reads();
    // The pack writer warms the shared raw-pack cache, so a post-pack read must not touch USB.
    assert_read(&pool, files[0], &vec![0; 100 * 1024]);
    assert_eq!(reads(), first);
    for (i, &id) in files.iter().enumerate() {
        assert_read(&pool, id, &vec![i as u8; 100 * 1024]);
        assert!(!f.tail(id).exists());
    }
    assert_eq!(reads(), first);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn pending_small_file_packs_after_idle_without_explicit_flush() {
    let f = Fixture::new(1);
    let pool = f.open(Some(20));
    let data = b"pending data";
    let id = write(&pool, "dirty", data);
    wait_until(|| f.entry_pack(id).is_some() && !f.tail(id).exists());
    assert_read(&pool, id, data);
    pool.shutdown_with_mode(false).unwrap();
}

// A recent last-write timestamp must prevent a one-hour-old mtime from making a
// sub-512 KiB batch idle. Once the eligible tail bytes reach 512 KiB, they pack.
// This protects callers that preserve historical mtimes while writing new content.
#[test]
fn recent_write_with_old_mtime_waits_for_minimum_batch_then_packs() {
    let f = Fixture::new(1);
    let grace_ms = 1_500;
    let pool = f.open(Some(grace_ms));
    let first_data = vec![1; 8 * 1024];
    let first = write(&pool, "recent-old-mtime", &first_data);
    pool.flush_all().unwrap();

    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let old_mtime = now_ns - 60 * 60 * 1_000_000_000;
    pool.set_file_times_and_attrs(first, None, None, Some(old_mtime), None)
        .unwrap();
    wait_until(|| f.file_times(first).0 == old_mtime);
    let (modified_ns, last_write_ns) = f.file_times(first);
    assert_eq!(modified_ns, old_mtime);
    assert!(now_ns - last_write_ns < 5 * 1_000_000_000);

    // The configured grace has elapsed, but the fresh last-write and sub-threshold
    // batch must keep this file unpacked despite its preserved historical mtime.
    thread::sleep(Duration::from_millis(grace_ms + 1_500));
    assert!(f.entry_pack(first).is_none());

    let second_data = vec![2; 252 * 1024];
    let third_data = vec![3; SMALL_PACK_MIN_BATCH - first_data.len() - second_data.len()];
    let second = write(&pool, "second", &second_data);
    let third = write(&pool, "third", &third_data);
    pool.flush_all().unwrap();

    wait_until(|| {
        [first, second, third]
            .iter()
            .all(|&id| f.entry_pack(id).is_some() && !f.tail(id).exists())
    });
    let pack_id = f.entry_pack(first).unwrap().0;
    assert!([second, third]
        .iter()
        .all(|&id| f.entry_pack(id).is_some_and(|(id, _)| id == pack_id)));
    assert_read(&pool, first, &first_data);
    assert_read(&pool, second, &second_data);
    assert_read(&pool, third, &third_data);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn write_through_threshold_batch_packs_before_grace_and_warms_the_read_cache() {
    // User-requested contract: a 512 KiB eligible RAM tail batch must publish USB .pak files,
    // then exact reads must be served from the warmed pack cache without USB reads. File times
    // and attributes changed before packing must remain committed and survive a reopen.
    let mode = CacheMode::WriteThrough;
    let f = Fixture::new(1);
    let pool = f.open_with_mode(Some(60_000), Some(mode));
    let first_data = vec![0x11; 255 * 1024];
    let second_data = vec![0x22; 255 * 1024];
    let third_data = vec![0x33; 2 * 1024];
    let first = write_preallocated(&pool, "batch-first", &first_data);
    pool.set_file_times_and_attrs(first, Some(0x21), Some(101), Some(202), Some(303))
        .unwrap();
    let second = write_preallocated(&pool, "batch-second", &second_data);
    let third = write_preallocated(&pool, "batch-third", &third_data);
    for id in [first, second, third] {
        pool.note_file_closed(id);
    }

    assert!(
        wait_for(Duration::from_millis(1_500), || {
            [first, second, third]
                .iter()
                .all(|&id| f.entry_pack(id).is_some() && !f.tail(id).exists())
        }),
        "eligible 512 KiB WriteThrough batch did not pack before the idle cutoff"
    );
    let pack_id = f.entry_pack(first).unwrap().0;
    assert!([second, third]
        .iter()
        .all(|&id| f.entry_pack(id).is_some_and(|(id, _)| id == pack_id)));
    let reads = || {
        pool.stats()
            .disks
            .iter()
            .map(|stats| stats.read_ops)
            .sum::<u64>()
    };
    let reads_after_pack = reads();
    assert_read(&pool, first, &first_data);
    assert_read(&pool, second, &second_data);
    assert_read(&pool, third, &third_data);
    assert_eq!(
        reads(),
        reads_after_pack,
        "mode={mode:?}: read after pack should use the warmed RAM cache"
    );

    let metadata = |entry: &usbpool_core::FileEntry| {
        (
            entry.attributes,
            entry.created_ns,
            entry.modified_ns,
            entry.accessed_ns,
        )
    };
    assert_eq!(
        metadata(&pool.stat_id(first).unwrap()),
        (0x21, 101, 202, 303),
        "mode={mode:?}: live metadata after packing"
    );
    assert_eq!(
        f.db()
            .query_row(
                "SELECT attributes, created_ns, modified_ns, accessed_ns FROM nodes WHERE id = ?1",
                [first],
                |row| Ok((row.get::<_, u32>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?)),
            )
            .unwrap(),
        (0x21, 101, 202, 303),
        "mode={mode:?}: metadata should be committed to SQLite"
    );
    pool.shutdown_with_mode(false).unwrap();

    let reopened = f.open_with_mode(Some(60_000), Some(mode));
    assert_eq!(
        metadata(&reopened.stat_id(first).unwrap()),
        (0x21, 101, 202, 303),
        "mode={mode:?}: metadata should survive reopening"
    );
    assert_read(&reopened, first, &first_data);
    assert_read(&reopened, second, &second_data);
    assert_read(&reopened, third, &third_data);
    reopened.shutdown_with_mode(false).unwrap();
}

// A primary write failure must remove a replica that already completed and
// preserve the file data for a later retry of the small-file pack.
#[test]
fn failed_primary_pack_write_removes_successful_replica() {
    assert_replicated_pack_write_rollback(0);
}

// A replica write failure must remove the completed primary for the same reason:
// a pack is indexed only after every configured copy has been written.
#[test]
fn failed_replica_pack_write_removes_successful_primary() {
    assert_replicated_pack_write_rollback(1);
}

fn assert_replicated_pack_write_rollback(blocked_member: usize) {
    let f = Fixture::new_with_pack_replication(2, 2);
    let pool = f.open_with_retries(None, Some(0), Vec::new());
    let data = vec![7; 16 * 1024];
    let file = write(&pool, "replicated-failure", &data);
    let pack_id = f.next_pack_id();
    let blocked_path = pack_path(&f.roots[blocked_member], pack_id);
    fs::create_dir_all(blocked_path.parent().unwrap()).unwrap();
    fs::create_dir(&blocked_path).unwrap();

    let writes_before = pack_write_ops(&pool);
    assert!(pool.flush_file(file).is_err());
    let writes_after = pack_write_ops(&pool);
    let successful_member = 1 - blocked_member;
    assert_eq!(writes_after[blocked_member], writes_before[blocked_member]);
    assert_eq!(
        writes_after[successful_member],
        writes_before[successful_member] + 1
    );

    assert!(blocked_path.is_dir());
    assert!(!pack_path(&f.roots[successful_member], pack_id).exists());
    assert!(f.pack_record(file).is_none());
    assert_eq!(f.small_pack_counts(), (0, 0));
    assert_read(&pool, file, &data);
    pool.shutdown_with_mode(false).unwrap();
}

// Both pack copies must be dispatched independently: the replica should finish
// while the primary is waiting for its member path to recover. This prevents a
// slow or disconnected primary from serially blocking the other durable copy.
#[test]
fn replicated_pack_writes_overlap_primary_member_retry() {
    let f = Fixture::new_with_pack_replication(2, 2);
    let pool = f.open_with_retries(None, Some(0), vec![Duration::from_secs(5)]);
    let data = vec![9; 32 * 1024];
    let file = write(&pool, "parallel-replica", &data);
    let pack_id = f.next_pack_id();
    let primary_path = pack_path(&f.roots[0], pack_id);
    let replica_path = pack_path(&f.roots[1], pack_id);
    let data_root = f.roots[0].join("data");
    let saved_data_root = f.roots[0].join("data.pack-test-saved");
    let writes_before = pack_write_ops(&pool);
    fs::rename(&data_root, &saved_data_root).unwrap();

    let (replica_completed_first, primary_absent, flush_result) = thread::scope(|scope| {
        let pack = scope.spawn(|| pool.flush_file(file));
        let replica_completed_first = wait_for(Duration::from_secs(2), || {
            replica_path.is_file() && pack_write_ops(&pool)[1] > writes_before[1]
        });
        let primary_absent = !primary_path.exists() && !data_root.exists();
        let restore = fs::rename(&saved_data_root, &data_root);
        let flush_result = pack.join().unwrap();
        restore.unwrap();
        (replica_completed_first, primary_absent, flush_result)
    });

    assert!(
        replica_completed_first,
        "replica did not finish during the primary retry"
    );
    assert!(
        primary_absent,
        "primary path should still be unavailable when replica finishes"
    );
    flush_result.unwrap();

    assert_eq!(f.pack_record(file), Some((pack_id, 0, Some(1))));
    assert!(primary_path.is_file());
    assert!(replica_path.is_file());
    assert_read(&pool, file, &data);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn file_count_backpressure_packs_before_the_idle_cutoff() {
    let f = Fixture::new(1);
    let pool = f.open(None);
    // Create and flush most of the files first so the threshold is crossed by
    // pending writes while all files are still young.
    let oldest = write(&pool, "oldest", b"a");
    for i in 1..2000 {
        write(&pool, &format!("count{i:04}"), b"a");
    }
    pool.flush_all().unwrap();
    assert!(f.entry_pack(oldest).is_none());
    write(&pool, "threshold", b"b");
    wait_until(|| f.entry_pack(oldest).is_some() && !f.tail(oldest).exists());
    assert_read(&pool, oldest, b"a");
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn hot_files_stay_on_ssd_and_normal_tails_pack() {
    let f = Fixture::new(1);
    let pool = f.open(None);
    let large = vec![3; STRIPE + 37];
    let large_id = write(&pool, "large", &large);
    let hot = write(&pool, "hot.db", b"hot rule");
    let auto = write(&pool, "auto", b"hot automatically");
    for _ in 0..3 {
        pool.write_at(auto, 0, b"h").unwrap();
    }
    let small = write(&pool, "normal", b"eligible");
    let empty = pool.create_file("empty", 0).unwrap().id;
    let pool = f.pack_files(pool, &[small, large_id]);
    assert_eq!(pool.stat_id(hot).unwrap().tier, FileTier::HotRule);
    assert_eq!(pool.stat_id(auto).unwrap().tier, FileTier::HotAuto);
    for id in [hot, auto] {
        assert!(f.entry_pack(id).is_none());
        assert!(f.tail(id).is_file());
    }
    assert!(f.entry_pack(empty).is_none());
    assert_read(&pool, large_id, &large);
    pool.shutdown().unwrap();
}

#[test]
fn modifies_shrinks_and_promotes_packed_files() {
    let f = Fixture::new(1);
    let pool = f.open(None);
    let a = write(&pool, "modify", b"abcdef");
    let b = write(&pool, "expand", b"prefix");
    let c = write(&pool, "shrink", b"0123456789");
    let d = write(&pool, "rename", b"make hot");
    let pool = f.pack_files(pool, &[a, b, c, d]);
    pool.shutdown_with_mode(false).unwrap();
    let pool = f.open(None);
    pool.write_at(a, 2, b"ZZ").unwrap();
    pool.flush_file(a).unwrap();
    assert_eq!(f.entry_pack(a), None);
    assert!(f.tail(a).is_file());
    assert_read(&pool, a, b"abZZef");
    pool.set_file_size(c, 3).unwrap();
    assert_eq!(f.entry_pack(c), None);
    assert_read(&pool, c, b"012");
    pool.rename("rename", "rename.db", false).unwrap();
    assert_eq!(f.entry_pack(d), None);
    assert_eq!(pool.stat_id(d).unwrap().tier, FileTier::HotRule);
    assert_read(&pool, d, b"make hot");
    pool.write_at(b, STRIPE as u64, b"more").unwrap();
    pool.shutdown().unwrap();
    let pool = f.open(None);
    assert!(f.entry_pack(b).is_some());
    let mut expanded = vec![0; STRIPE];
    expanded[..6].copy_from_slice(b"prefix");
    expanded.extend_from_slice(b"more");
    assert_read(&pool, b, &expanded);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn deletion_reclaims_empty_packs_and_gc_preserves_survivors() {
    let f = Fixture::new(1);
    let pool = f.open(None);
    let files: Vec<_> = (0..10)
        .map(|i| write(&pool, &format!("file{i}"), &vec![i; 4096]))
        .collect();
    let pool = f.pack_files(pool, &files);
    let (old, disk) = f.entry_pack(files[0]).unwrap();
    assert!(files
        .iter()
        .all(|&id| f.entry_pack(id) == Some((old, disk))));
    let old_path = pack_path(&f.roots[disk], old);
    // S-02: one deleted entry in a ten-entry pack is not enough dead data to
    // trigger GC; the pack should be compacted once exactly half its entries die.
    pool.delete_path("file0").unwrap();
    thread::sleep(Duration::from_millis(250));
    assert!(old_path.exists());
    assert!(files[1..]
        .iter()
        .all(|&id| f.entry_pack(id) == Some((old, disk))));
    for i in 1..5 {
        pool.delete_path(&format!("file{i}")).unwrap();
    }
    wait_until(|| !old_path.exists());
    let (replacement, disk) = f.entry_pack(files[5]).unwrap();
    assert_ne!(replacement, old);
    for (i, &id) in files.iter().enumerate().skip(5) {
        assert_eq!(f.entry_pack(id), Some((replacement, disk)));
        assert_read(&pool, id, &vec![i as u8; 4096]);
    }
    for i in 5..10 {
        pool.delete_path(&format!("file{i}")).unwrap();
    }
    wait_until(|| !pack_path(&f.roots[disk], replacement).exists());
    assert_eq!(
        f.db()
            .query_row("SELECT COUNT(*) FROM small_packs", [], |r| r
                .get::<_, u64>(0))
            .unwrap(),
        0
    );
    pool.shutdown_with_mode(false).unwrap();
}

// S-02: one-byte payloads have more TOC overhead than live bytes, so GC must
// use the backfilled original count/byte totals and leave wholly live packs alone.
#[test]
fn one_byte_pack_backfills_legacy_totals_without_repacking_live_entries() {
    let f = Fixture::new(1);
    let pool = f.open(None);
    let files: Vec<_> = (0..12)
        .map(|i| write(&pool, &format!("tiny{i:02}.bin"), &[i as u8]))
        .collect();
    let pool = f.pack_files(pool, &files);
    let (pack, disk) = f.entry_pack(files[0]).unwrap();
    assert!(files
        .iter()
        .all(|&id| f.entry_pack(id) == Some((pack, disk))));
    let path = pack_path(&f.roots[disk], pack);
    assert!(path.is_file());

    let db = f.db();
    let initial: (u64, u64, u64, u64) = db
        .query_row(
            "SELECT total_count, total_bytes, live_count, live_bytes FROM small_packs WHERE pack_id = ?1",
            [pack],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(
        initial,
        (
            files.len() as u64,
            files.len() as u64,
            files.len() as u64,
            files.len() as u64
        )
    );

    // A zero total_count models a pack row written before S-02 tracked the
    // original totals. Its first GC scan may read it to reconstruct those totals.
    db.execute(
        "UPDATE small_packs SET total_count = 0, total_bytes = 0 WHERE pack_id = ?1",
        [pack],
    )
    .unwrap();
    drop(db);
    wait_until(|| {
        f.db()
            .query_row(
                "SELECT total_count = ?2 AND total_bytes = ?2 FROM small_packs WHERE pack_id = ?1",
                rusqlite::params![pack, files.len() as u64],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false)
    });

    assert!(path.is_file());
    assert!(files
        .iter()
        .all(|&id| f.entry_pack(id) == Some((pack, disk))));
    for (i, &id) in files.iter().enumerate() {
        assert_read(&pool, id, &[i as u8]);
    }
    assert_eq!(
        f.db()
            .query_row("SELECT count(*) FROM small_packs", [], |row| row
                .get::<_, u64>(0))
            .unwrap(),
        1
    );

    // Reopen without a warm pack cache. With no deleted entries, maintenance
    // must not repeatedly read the one-byte pack merely because its TOC is large.
    pool.shutdown_with_mode(false).unwrap();
    let pool = f.open(Some(10));
    let pack_reads = || {
        pool.stats()
            .disks
            .iter()
            .map(|stats| stats.read_ops)
            .sum::<u64>()
    };
    let reads_before_idle = pack_reads();
    thread::sleep(Duration::from_millis(250));
    assert_eq!(pack_reads(), reads_before_idle);
    assert!(files
        .iter()
        .all(|&id| f.entry_pack(id) == Some((pack, disk))));

    // One deletion remains below the GC threshold, while exactly half dead
    // entries triggers repacking and leaves the six live payloads readable.
    pool.delete_path("tiny00.bin").unwrap();
    thread::sleep(Duration::from_millis(250));
    assert!(path.exists());
    assert!(files[1..]
        .iter()
        .all(|&id| f.entry_pack(id) == Some((pack, disk))));
    for i in 1..6 {
        pool.delete_path(&format!("tiny{i:02}.bin")).unwrap();
    }
    wait_until(|| !path.exists());
    let (replacement, disk) = f.entry_pack(files[6]).unwrap();
    assert_ne!(replacement, pack);
    for (i, &id) in files.iter().enumerate().skip(6) {
        assert_eq!(f.entry_pack(id), Some((replacement, disk)));
        assert_read(&pool, id, &[i as u8]);
    }
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn recovers_orphans_and_retains_packed_file_after_member_removal() {
    let f = Fixture::new(2);
    let pool = f.open(None);
    let bytes = vec![17; 128 * 1024];
    let id = write(&pool, "packed", &bytes);
    let pool = f.pack_files(pool, &[id]);
    pool.shutdown_with_mode(false).unwrap();
    let (pack, disk) = f.entry_pack(id).unwrap();
    let other = 1 - disk;
    let live = pack_path(&f.roots[disk], pack);
    let stale_copy = pack_path(&f.roots[other], pack);
    fs::create_dir_all(stale_copy.parent().unwrap()).unwrap();
    fs::copy(&live, &stale_copy).unwrap();
    let orphan = pack_path(&f.roots[other], 0xaa);
    fs::create_dir_all(orphan.parent().unwrap()).unwrap();
    fs::write(&orphan, b"unpublished").unwrap();
    let temp = orphan.with_extension("pak.tmp");
    fs::write(&temp, b"interrupted").unwrap();
    fs::write(f.tail(id), b"stale SSD duplicate").unwrap();
    f.db()
        .execute(
            "INSERT INTO pending_pack_cleanup VALUES (?1, ?2)",
            (pack, other),
        )
        .unwrap();

    let pool = f.open(None);
    assert!(!stale_copy.exists() && !orphan.exists() && !temp.exists());
    assert!(!f.tail(id).exists());
    assert!(live.is_file());
    assert_read(&pool, id, &bytes);
    pool.shutdown_with_mode(false).unwrap();
    let report = PoolEngine::remove_member(
        &f.manifest.meta_dir,
        &f.roots,
        MemberTarget::Id(disk as u32),
        |_| {},
    )
    .unwrap();
    assert!(report.moved_bytes > 0);
    assert!(!live.exists());
    assert_eq!(f.entry_pack(id), Some((pack, other)));
    let pool = PoolEngine::open(&[f.roots[other].clone()]).unwrap();
    assert_read(&pool, id, &bytes);
    pool.shutdown_with_mode(false).unwrap();
}

fn backups(root: &Path) -> Vec<PathBuf> {
    // Count snapshots only: cumulative member deltas (PLAN2 item 04) live in the
    // same directory and are rotated by their own rules.
    let mut paths: Vec<_> = fs::read_dir(root.join("meta_backups"))
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("meta_") && name.ends_with(".db.zst"))
                && !path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.contains("delta"))
        })
        .collect();
    paths.sort();
    paths
}

#[test]
fn normal_shutdown_backs_up_sqlite_to_two_members_only_tracks_changes_and_rotates() {
    let f = Fixture::new(3);
    let pool = f.open(None);
    write(&pool, "first", b"one");
    pool.shutdown().unwrap();
    let first = backups(&f.roots[0]);
    assert_eq!(first.len(), 1);
    assert_eq!(backups(&f.roots[1]).len(), 1);
    assert!(backups(&f.roots[2]).is_empty());
    f.open(None).shutdown().unwrap();
    assert_eq!(backups(&f.roots[0]), first);

    for i in 0..3 {
        let pool = f.open(None);
        write(&pool, &format!("change{i}"), b"new data");
        pool.shutdown().unwrap();
    }
    for root in &f.roots[..2] {
        let paths = backups(root);
        assert_eq!(paths.len(), 2);
        assert!(!first[0].exists());
        let latest = paths.last().unwrap();
        let filename = latest.file_name().unwrap().to_str().unwrap();
        let generation = u64::from_str_radix(&filename[5..21], 16).unwrap();
        let mut data = fs::read(latest).unwrap();
        PayloadMask::from_hex(f.manifest.payload_mask_key.as_deref().unwrap())
            .unwrap()
            .apply(DOMAIN_META_BACKUP, generation, 0, 0, &mut data);
        let snapshot = zstd::stream::decode_all(data.as_slice()).unwrap();
        let path = f._temp.path().join("restored.db");
        fs::write(&path, snapshot).unwrap();
        let restored = Connection::open(path).unwrap();
        let check: String = restored
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(check, "ok");
        assert_eq!(
            restored
                .query_row("SELECT generation FROM meta_state", [], |r| r
                    .get::<_, u64>(0))
                .unwrap(),
            generation
        );
        assert_eq!(
            restored
                .query_row("SELECT size FROM nodes WHERE name = 'change2'", [], |r| r
                    .get::<_, u64>(
                    0
                ))
                .unwrap(),
            8
        );
        let live_generation = f
            .db()
            .query_row("SELECT last_backup_gen FROM pack_state", [], |r| {
                r.get::<_, u64>(0)
            })
            .unwrap();
        assert_eq!(generation, live_generation);
    }
    assert!(backups(&f.roots[2]).is_empty());
    assert!(!f.manifest.meta_dir.join("meta_backup.tmp").exists());
}
