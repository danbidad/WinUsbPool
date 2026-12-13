use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use rusqlite::Connection;
use serde_json::{json, Value};
use usbpool_core::io::shard_path;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions,
    RebuildReport,
};

struct Fixture {
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(dir: &Path, name: &str, member_count: usize) -> Self {
        let roots: Vec<_> = (0..member_count)
            .map(|i| dir.join(format!("{name}-{i}")))
            .collect();
        let meta = dir.join(format!("{name}-meta"));
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                cache_mode: CacheMode::WriteThrough,
                stripe_size: 4096,
                payload_mask: false,
                ..Default::default()
            },
        )
        .unwrap();
        Self { roots, meta }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn snapshot(&self, name: &str) -> u64 {
        let pool = self.open();
        let id = pool.create_dir(name, 0).unwrap().id;
        pool.shutdown().unwrap();
        id
    }

    fn delta(&self, name: &str) -> PathBuf {
        let pool = self.open();
        pool.create_dir(name, 0).unwrap();
        pool.shutdown_with_mode(false).unwrap();
        self.journal()
    }

    fn journal(&self) -> PathBuf {
        let path = fs::read_dir(self.roots[0].join("meta_backups"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("delta_")
            })
            .max()
            .unwrap();
        for root in &self.roots {
            let log = root.join("data/file_meta.log");
            if log.exists() {
                fs::remove_file(log).unwrap();
            }
        }
        path
    }

    fn rebuild(&self, name: &str) -> (RebuildReport, Connection) {
        let target = self.meta.with_file_name(name);
        let report = rebuild_meta_from_members(&self.roots, &target, false).unwrap();
        (report, Connection::open(target.join("meta.db")).unwrap())
    }
}

fn exists(db: &Connection, name: &str) -> bool {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM nodes WHERE name = ?1)",
        [name],
        |row| row.get(0),
    )
    .unwrap()
}

fn decoded(path: &Path) -> Vec<u8> {
    zstd::stream::decode_all(fs::File::open(path).unwrap()).unwrap()
}

#[test]
fn mixed_pool_backup_rejects_foreign_delta_and_reports_legacy_replay() {
    let dir = tempfile::tempdir().unwrap();
    let own = Fixture::new(dir.path(), "own", 2);
    let other = Fixture::new(dir.path(), "other", 1);
    assert_eq!(own.snapshot("original"), other.snapshot("other-original"));
    let own_path = own.delta("own-latest");
    let own_raw = decoded(&own_path);
    let pool = other.open();
    pool.delete_path("other-original").unwrap();
    pool.create_dir("foreign", 0).unwrap();
    pool.shutdown_with_mode(false).unwrap();
    let other_path = other.journal();
    assert_eq!(
        &own_path.file_name().unwrap().to_str().unwrap()[..22],
        &other_path.file_name().unwrap().to_str().unwrap()[..22]
    );
    let foreign = own.roots[1]
        .join("meta_backups")
        .join(other_path.file_name().unwrap());
    fs::copy(other_path, &foreign).unwrap();

    let (report, db) = own.rebuild("v2");
    let foreign = fs::canonicalize(foreign).unwrap();
    assert_eq!(report.skipped_foreign_deltas, [foreign.clone()]);
    assert!(report.unverified_legacy_deltas.is_empty());
    assert!(exists(&db, "own-latest"));
    assert!(exists(&db, "original"));
    assert!(!exists(&db, "foreign"));

    let lines: Vec<_> = own_raw.split_inclusive(|&byte| byte == b'\n').collect();
    let legacy =
        zstd::stream::encode_all(lines[1..lines.len() - 1].concat().as_slice(), 3).unwrap();
    let other_replica = own.roots[1]
        .join("meta_backups")
        .join(own_path.file_name().unwrap());
    fs::remove_file(other_replica).unwrap();
    fs::write(&own_path, legacy).unwrap();
    let (report, db) = own.rebuild("legacy");
    assert_eq!(report.skipped_foreign_deltas, [foreign]);
    assert_eq!(
        report.unverified_legacy_deltas,
        [fs::canonicalize(own_path).unwrap()]
    );
    assert!(exists(&db, "own-latest"));
}

fn write_large_journal(path: &Path, header: &[u8], id: u64, end: u64, valid_footer: bool) {
    let mut writer = zstd::stream::Encoder::new(fs::File::create(path).unwrap(), 3).unwrap();
    writer.include_checksum(true).unwrap();
    writer.write_all(header).unwrap();
    let mut crc = !0u32;
    let count = 100_000;
    let mut record = json!({
        "op": "SetAttrs", "generation": end, "file_id": id, "parent_id": 1, "name": "initial",
        "kind": 1, "size": 0, "previous_size": 0, "attributes": 3, "created_ns": 0,
        "modified_ns": 0, "accessed_ns": 0, "next_write_gen": 1
    });
    let table: [u32; 256] = std::array::from_fn(|index| {
        (0..8).fold(index as u32, |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1))
        })
    });
    for update in 0..count {
        record["modified_ns"] = json!(update);
        let mut line = serde_json::to_vec(&record).unwrap();
        line.push(b'\n');
        for &byte in &line {
            crc = (crc >> 8) ^ table[((crc ^ u32::from(byte)) & 0xff) as usize];
        }
        writer.write_all(&line).unwrap();
    }
    writeln!(
        writer,
        "{}",
        json!({"end_gen": end, "record_count": count,
        "records_crc32": !crc ^ u32::from(!valid_footer)})
    )
    .unwrap();
    writer.finish().unwrap();
}

#[test]
fn large_delta_applies_and_bad_footer_rolls_back_before_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = Fixture::new(dir.path(), "streaming", 1);
    let id = fixture.snapshot("initial");
    let journal = fixture.delta("fallback");
    let raw = decoded(&journal);
    let header = raw.split_inclusive(|&byte| byte == b'\n').next().unwrap();
    let fields: Value = serde_json::from_slice(header).unwrap();
    let base = fields["base_gen"].as_u64().unwrap();
    let end = base + 2;
    let path = journal.with_file_name(format!("delta_{base:016x}_{end:016x}.jsonl.zst"));
    let modified = |db: &Connection| -> i64 {
        db.query_row("SELECT modified_ns FROM nodes WHERE id = ?1", [id], |row| {
            row.get(0)
        })
        .unwrap()
    };
    let original = modified(&Connection::open(fixture.meta.join("meta.db")).unwrap());

    write_large_journal(&path, header, id, end, true);
    let (report, db) = fixture.rebuild("valid-large");
    assert_eq!(report.skipped_corrupt, 0);
    assert_eq!(modified(&db), 99_999);
    assert!(!exists(&db, "fallback"));

    write_large_journal(&path, header, id, end, false);
    let (report, db) = fixture.rebuild("corrupt-footer");
    assert_eq!(report.skipped_corrupt, 1);
    assert_eq!(modified(&db), original);
    assert!(exists(&db, "fallback"));
}

#[test]
fn v3_frame_from_a_different_pool_is_rejected_on_read_and_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let own = Fixture::new(dir.path(), "own", 1);
    let other = Fixture::new(dir.path(), "other", 1);
    let write = |fixture: &Fixture, byte| {
        let pool = fixture.open();
        let file = pool.create_file("payload", 0).unwrap();
        pool.write_at(file.id, 0, &[byte; 4096]).unwrap();
        pool.shutdown().unwrap();
        file.id
    };
    let id = write(&own, 5);
    assert_eq!(id, write(&other, 9));
    fs::copy(
        shard_path(&other.roots[0], id),
        shard_path(&own.roots[0], id),
    )
    .unwrap();
    let mut data = [0; 4096];
    let pool = PoolEngine::open_with_options(&own.roots, PoolOpenOptions::default()).unwrap();
    let error = pool.read_at(id, 0, &mut data).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("stripe belongs to a different pool"),
        "{error}"
    );
    pool.shutdown_with_mode(false).unwrap();
    let (report, _) = own.rebuild("foreign-shard");
    assert_eq!(report.recovered_stripes, 0);
    assert!(report.skipped_corrupt > 0);
}
