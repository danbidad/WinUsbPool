use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

use rusqlite::Connection;
use usbpool_core::{
    io::shard_path, rebuild_meta_from_members, CacheMode, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;
const ROTATE_BYTES: u64 = 1024 * 1024;
const MAX_PAYLOAD_BYTES: u32 = 16 * 1024 * 1024;

struct Fixture {
    temp: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let meta = temp.path().join("meta");
        let roots = (0..2)
            .map(|index| temp.path().join(format!("member-{index}")))
            .collect::<Vec<_>>();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid0,
                cache_mode: CacheMode::WriteThrough,
                payload_mask: false,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { temp, roots, meta }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn db(&self) -> Connection {
        Connection::open(self.meta.join("meta.db")).unwrap()
    }

    fn generation(&self) -> u64 {
        counter(&self.db(), "SELECT generation FROM meta_state WHERE id = 1")
    }

    fn next_write_gen(&self) -> u64 {
        counter(
            &self.db(),
            "SELECT next_write_gen FROM pack_state WHERE id = 1",
        )
    }

    fn snapshot(&self, member: usize, generation: u64) -> PathBuf {
        snapshot_path(&self.roots[member], generation)
    }
}

fn counter(db: &Connection, query: &str) -> u64 {
    db.query_row(query, [], |row| row.get(0)).unwrap()
}

fn log(root: &Path) -> PathBuf {
    root.join("data/file_meta.log")
}

fn segment(root: &Path, max_write_gen: u64) -> PathBuf {
    root.join(format!("data/file_meta_{max_write_gen:016x}.log"))
}

fn snapshot_path(root: &Path, generation: u64) -> PathBuf {
    root.join(format!("meta_backups/meta_{generation:016x}.db.zst"))
}

fn frame(version: u16, op: u8, id: u64, generation: u64, fields: &[u8]) -> Vec<u8> {
    let mut bytes = b"USBFREC1".to_vec();
    bytes.extend(version.to_le_bytes());
    bytes.extend([op, 0]);
    bytes.extend((16 + fields.len() as u32).to_le_bytes());
    bytes.extend(generation.to_le_bytes());
    bytes.extend(id.to_le_bytes());
    bytes.extend(generation.to_le_bytes());
    bytes.extend(fields);
    let mut crc = !0u32;
    for &byte in &bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
        }
    }
    bytes.extend((!crc).to_le_bytes());
    bytes
}

fn empty_file_frame(id: u64, generation: u64, name: &str) -> Vec<u8> {
    let mut fields = [0; 16].to_vec(); // Exact length and modification time.
    fields.extend((name.len() as u32).to_le_bytes());
    fields.extend(name.as_bytes());
    fields.extend(0u32.to_le_bytes()); // No zero ranges.
    frame(1, 1, id, generation, &fields)
}

#[test]
fn streaming_rebuild_handles_ten_times_as_many_records_and_resynchronizes() {
    let fixture = Fixture::new();
    let names = [
        "first.bin",
        "after-length.bin",
        "after-crc.bin",
        "after-torn.bin",
    ];
    let pool = fixture.open();
    let ids = names.map(|name| pool.create_file(name, 0).unwrap().id);
    pool.shutdown_with_mode(false).unwrap();

    for records in [2500usize, 25000] {
        let mut oversized = frame(2, 3, ids[0], 1, &[]);
        oversized[12..16].copy_from_slice(&(MAX_PAYLOAD_BYTES + 1).to_le_bytes());
        let mut bad_crc = frame(2, 3, ids[0], 2, &[]);
        *bad_crc.last_mut().unwrap() ^= 1;
        let mut torn = frame(2, 3, ids[0], 3, &[]);
        torn[12..16].copy_from_slice(&MAX_PAYLOAD_BYTES.to_le_bytes());
        torn.truncate(28);
        let mut bytes = empty_file_frame(ids[0], 10, names[0]);
        bytes.extend(oversized);
        bytes.extend(empty_file_frame(ids[1], 11, names[1]));
        bytes.extend(bad_crc);
        bytes.extend(empty_file_frame(ids[2], 12, names[2]));
        bytes.extend(torn);
        bytes.resize(64 * 1024 - 3, 0); // Split the next MAGIC across reader fills.
        for index in 3..records {
            bytes.extend(empty_file_frame(ids[3], 10 + index as u64, names[3]));
        }
        for root in &fixture.roots {
            fs::write(log(root), &bytes).unwrap();
        }

        let started = Instant::now();
        let pool = fixture.open();
        let open_elapsed = started.elapsed();
        for (name, id) in names.into_iter().zip(ids) {
            assert_eq!(pool.stat_path(name).unwrap().id, id);
        }
        pool.shutdown_with_mode(false).unwrap();

        let rebuilt = fixture.temp.path().join(format!("rebuilt-{records}"));
        let started = Instant::now();
        let report = rebuild_meta_from_members(&fixture.roots, &rebuilt, false).unwrap();
        let rebuild_elapsed = started.elapsed();
        eprintln!("{records} records/member, open {open_elapsed:?}, rebuild {rebuild_elapsed:?}");
        assert_eq!(report.used_backup_gen, None);
        assert_eq!(report.skipped_corrupt, 3 * fixture.roots.len() as u64);
        let db = Connection::open(rebuilt.join("meta.db")).unwrap();
        assert_eq!(
            counter(&db, "SELECT next_write_gen FROM pack_state"),
            11 + records as u64
        );
        for (name, id) in names.into_iter().zip(ids) {
            let recovered = db
                .query_row(
                    "SELECT id, size FROM nodes WHERE name = ?1",
                    [name],
                    |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?)),
                )
                .unwrap();
            assert_eq!(recovered, (id, 0));
        }
    }
}

#[test]
fn completed_future_version_is_rejected_in_active_and_closed_segments() {
    let fixture = Fixture::new();
    let root = &fixture.roots[1];
    let future = frame(3, 3, 2, 1, &[]);
    for path in [log(root), segment(root, 1)] {
        fs::write(&path, &future).unwrap();
        let opened = PoolEngine::open(&fixture.roots);
        assert!(matches!(opened, Err(PoolError::InvalidConfig(message))
            if message == "unsupported recovery log version 3"));
        let rebuilt = fixture.temp.path().join("future-rebuild");
        let recovered = rebuild_meta_from_members(&fixture.roots, &rebuilt, false);
        assert!(matches!(recovered, Err(PoolError::InvalidConfig(message))
            if message == "unsupported recovery log version 3"));
        assert_eq!(fs::read(&path).unwrap(), future);
        fs::remove_file(path).unwrap();
    }
}

fn copy_tree(source: &Path, dest: &Path) {
    fs::create_dir_all(dest).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = dest.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn assert_restored_files(
    fixture: &Fixture,
    generation: u64,
    deleted: u64,
    shrunk: u64,
    historical: &[(usize, u64, Vec<u8>)],
) {
    let recovery = fixture.temp.path().join(format!("restore-{generation}"));
    let roots: Vec<_> = fixture
        .roots
        .iter()
        .enumerate()
        .map(|(index, root)| {
            let target = recovery.join(format!("member-{index}"));
            copy_tree(root, &target);
            for entry in fs::read_dir(target.join("meta_backups")).unwrap() {
                let entry = entry.unwrap();
                if entry.path() != snapshot_path(&target, generation) {
                    if entry.file_type().unwrap().is_dir() {
                        fs::remove_dir(entry.path()).unwrap();
                    } else {
                        fs::remove_file(entry.path()).unwrap();
                    }
                }
            }
            target
        })
        .collect();
    for (index, id, bytes) in historical {
        fs::write(shard_path(&roots[*index], *id), bytes).unwrap();
    }
    let meta = recovery.join("rebuilt");
    let report = rebuild_meta_from_members(&roots, &meta, false).unwrap();
    assert_eq!(report.used_backup_gen, Some(generation));
    let db = Connection::open(meta.join("meta.db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM nodes WHERE id = ?1",
            [deleted],
            |row| row.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    drop(db);
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            meta_dir_override: Some(meta),
            ..Default::default()
        },
    )
    .unwrap();
    let entry = pool.stat_path("shrink.bin").unwrap();
    assert_eq!((entry.id, entry.size), (shrunk, STRIPE as u64));
    let mut data = vec![0; STRIPE * 2];
    assert_eq!(pool.read_at(shrunk, 0, &mut data).unwrap(), STRIPE);
    assert_eq!(&data[..STRIPE], &[42; STRIPE]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rotation_prunes_only_after_replication_and_legacy_snapshot_retirement() {
    let fixture = Fixture::new();
    // Diverge the counters so comparing against metadata generation cannot pass.
    fixture
        .db()
        .execute("UPDATE pack_state SET next_write_gen = 10000", [])
        .unwrap();
    let pool = fixture.open();
    let deleted = pool.create_file("delete.bin", 0).unwrap().id;
    let shrunk = pool.create_file("shrink.bin", 0).unwrap().id;
    for id in [deleted, shrunk] {
        pool.write_at(id, 0, &[42; STRIPE * 2]).unwrap();
        pool.flush_file(id).unwrap();
    }
    pool.shutdown().unwrap();
    let legacy = fixture.generation();
    let mut historical = Vec::new();
    for (index, root) in fixture.roots.iter().enumerate() {
        for id in [deleted, shrunk] {
            if let Ok(bytes) = fs::read(shard_path(root, id)) {
                historical.push((index, id, bytes));
            }
        }
    }
    assert!(historical.iter().any(|(_, id, _)| *id == deleted));
    assert!(historical.iter().any(|(_, id, _)| *id == shrunk));
    fixture
        .db()
        .execute_batch("DROP TABLE snapshot_write_gen; DROP TABLE member_snapshot_write_gen;")
        .unwrap();
    fs::remove_file(fixture.snapshot(1, legacy)).unwrap();

    let pool = fixture.open();
    pool.delete_path("delete.bin").unwrap();
    pool.set_file_size(shrunk, STRIPE as u64).unwrap();
    let closed_max = fixture.next_write_gen() - 1;
    for root in &fixture.roots {
        let path = log(root);
        let contents = fs::read(&path).unwrap();
        let previous = 28 + u32::from_le_bytes(contents[12..16].try_into().unwrap()) as usize;
        let mut out = fs::OpenOptions::new().append(true).open(&path).unwrap();
        let padding = contents[..previous].repeat((ROTATE_BYTES as usize).div_ceil(previous));
        out.write_all(&padding).unwrap();
        out.sync_all().unwrap();
        assert!(out.metadata().unwrap().len() >= ROTATE_BYTES);
    }
    let first = &fixture.roots[0];
    let already_closed = segment(first, closed_max);
    fs::copy(log(first), &already_closed).unwrap();
    let duplicate = first.join(format!(
        "data/file_meta_{closed_max:016x}_0000000000000001.log"
    ));
    pool.flush_file(shrunk).unwrap();
    assert_eq!(
        fs::read(&already_closed).unwrap(),
        fs::read(&duplicate).unwrap()
    );
    for root in &fixture.roots {
        assert!(segment(root, closed_max).is_file());
        assert!(log(root).metadata().unwrap().len() < ROTATE_BYTES);
    }
    let current = fixture.generation();
    let cutoff = fixture.next_write_gen();
    assert!(current < closed_max && closed_max < cutoff);
    let blocked = fixture.snapshot(1, current).with_extension("zst.tmp");
    fs::create_dir(&blocked).unwrap();
    pool.shutdown().unwrap();
    assert_eq!(pool.stats().metadata_backup_replicas, 1);
    assert!(fixture.snapshot(0, current).is_file());
    for root in &fixture.roots {
        assert!(segment(root, closed_max).is_file());
    }
    assert_restored_files(&fixture, legacy, deleted, shrunk, &historical);

    // Isolate the replica gate: only the new known snapshot is visible, but
    // the blocked member still cannot accept its replica.
    let parked = fixture.temp.path().join("legacy-snapshot.parked");
    fs::rename(fixture.snapshot(0, legacy), &parked).unwrap();
    let pool = fixture.open();
    pool.shutdown_with_mode(false).unwrap();
    assert_eq!(pool.stats().metadata_backup_replicas, 1);
    for root in &fixture.roots {
        assert!(segment(root, closed_max).is_file());
    }
    fs::rename(parked, fixture.snapshot(0, legacy)).unwrap();

    fs::remove_dir(&blocked).unwrap();
    let pool = fixture.open();
    pool.shutdown_with_mode(false).unwrap();
    assert_eq!(pool.stats().metadata_backup_replicas, 2);
    assert!(fixture.snapshot(0, legacy).is_file());
    for root in &fixture.roots {
        assert!(segment(root, closed_max).is_file());
        fs::write(segment(root, cutoff), frame(1, 3, 1000, cutoff, &[])).unwrap();
    }

    let published = fixture.temp.path().join("published.db");
    let compressed = fs::File::open(fixture.snapshot(0, current)).unwrap();
    fs::write(&published, zstd::stream::decode_all(compressed).unwrap()).unwrap();
    let db = Connection::open(published).unwrap();
    assert_eq!(counter(&db, "PRAGMA user_version"), 1);
    assert_eq!(
        counter(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name IN
             ('snapshot_write_gen', 'member_snapshot_write_gen')"
        ),
        0
    );
    assert_eq!(
        counter(&db, "SELECT next_write_gen FROM pack_state"),
        cutoff
    );
    drop(db);

    let pool = fixture.open();
    pool.create_dir("advance-snapshot", 0).unwrap();
    pool.shutdown().unwrap();
    assert_eq!(pool.stats().metadata_backup_replicas, 2);
    assert!(!fixture.snapshot(0, legacy).exists());
    for root in &fixture.roots {
        assert!(!segment(root, closed_max).exists());
        assert!(segment(root, cutoff).is_file());
        assert!(log(root).is_file());
    }
    assert!(!duplicate.exists());
    assert_restored_files(&fixture, current, deleted, shrunk, &historical);
}
