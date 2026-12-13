use std::fs;
use std::path::PathBuf;

use usbpool_core::{
    rebuild_meta_from_members, CacheMode, FileRecoveryStatus, PoolEngine, PoolError,
    PoolInitOptions, PoolOpenOptions, RebuildReport,
};

const ORIGINAL: &[u8] = b"original file contents";
const STRIPE: usize = 4096;
const REUSED: &[u8] = &[0x7d; STRIPE];
const SET_STATE: u8 = 5;
const DELETE: u8 = 3;
const RENAME: u8 = 4;

struct Fixture {
    dir: tempfile::TempDir,
    roots: [PathBuf; 2],
}

impl Fixture {
    fn new(payload_mask: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member0"), dir.path().join("member1")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(dir.path().join("source")),
                payload_mask,
                cache_mode: CacheMode::WriteThrough,
                stripe_size: STRIPE,
                max_cache_bytes: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, roots }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn retain_records(&self, retain: impl Fn(u8, u64) -> bool) {
        for root in &self.roots {
            let path = root.join("data/file_meta.log");
            let bytes = fs::read(&path).unwrap();
            let mut remaining = bytes.as_slice();
            let mut kept = Vec::new();
            while !remaining.is_empty() {
                assert_eq!(&remaining[..8], b"USBFREC1");
                assert_eq!(
                    remaining[11], 0,
                    "record filtering requires an unmasked log"
                );
                let len = u32::from_le_bytes(remaining[12..16].try_into().unwrap()) as usize;
                let (frame, rest) = remaining.split_at(24 + len + 4);
                let id = u64::from_le_bytes(frame[24..32].try_into().unwrap());
                if retain(frame[10], id) {
                    kept.extend_from_slice(frame);
                }
                remaining = rest;
            }
            fs::write(path, kept).unwrap();
        }
    }

    fn rebuild(&self) -> (PoolEngine, RebuildReport) {
        for root in &self.roots {
            let mut removed = 0;
            for entry in fs::read_dir(root.join("meta_backups")).unwrap() {
                let entry = entry.unwrap();
                if entry.file_name().to_string_lossy().starts_with("delta_") {
                    fs::remove_file(entry.path()).unwrap();
                    removed += 1;
                }
            }
            assert!(removed > 0, "fast shutdown must have published a delta");
        }
        let rebuilt = self.dir.path().join("rebuilt");
        let report = rebuild_meta_from_members(&self.roots, &rebuilt, false).unwrap();
        assert!(report.used_backup_gen.is_some());
        let pool = PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                meta_dir_override: Some(rebuilt),
                ..Default::default()
            },
        )
        .unwrap();
        (pool, report)
    }
}

fn write(pool: &PoolEngine, path: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(path, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

fn assert_file(pool: &PoolEngine, path: &str, id: u64, data: &[u8]) {
    let entry = pool
        .stat_path(path)
        .unwrap_or_else(|error| panic!("{path}: {error}"));
    assert_eq!(entry.id, id);
    assert_eq!(entry.size, data.len() as u64);
    let mut bytes = vec![0; data.len()];
    assert_eq!(pool.read_at(id, 0, &mut bytes).unwrap(), data.len());
    assert_eq!(bytes, data);
}

fn assert_paths(pool: &PoolEngine, dir: &str, expected: &[(&str, u64)]) {
    let entries = pool.list_dir(dir).unwrap();
    let mut paths: Vec<_> = entries
        .iter()
        .map(|entry| (entry.name.as_str(), entry.id))
        .collect();
    paths.sort_unstable();
    assert_eq!(paths, expected);
}

fn assert_recovered(report: &RebuildReport, count: usize) {
    assert_eq!(report.file_reports.len(), count);
    assert_eq!(report.recovered_files, count as u64);
    assert_eq!(report.lost_bytes, 0);
    assert!(!report.loss_bytes_unknown);
}

#[test]
fn rename_after_snapshot_survives_with_or_without_flush() {
    for before in [false, true] {
        for after in [false, true] {
            let fixture = Fixture::new(after);
            let pool = fixture.open();
            let id = write(&pool, "old.bin", ORIGINAL);
            pool.shutdown().unwrap();

            let pool = fixture.open();
            if before {
                pool.flush_file(id).unwrap();
            }
            pool.rename("old.bin", "new.bin", false).unwrap();
            if after {
                pool.flush_file(id).unwrap();
            }
            pool.shutdown_with_mode(false).unwrap();
            if !after {
                // Fast shutdown can emit SetState for pending files. Keep Rename as
                // the only path evidence newer than the base snapshot in this case.
                fixture.retain_records(|op, file| op != SET_STATE || file != id);
            }

            let (pool, report) = fixture.rebuild();
            assert_file(&pool, "new.bin", id, ORIGINAL);
            assert!(matches!(
                pool.stat_path("old.bin"),
                Err(PoolError::NotFound)
            ));
            assert_paths(&pool, "", &[("new.bin", id)]);
            assert_recovered(&report, 1);
            pool.shutdown_with_mode(false).unwrap();
        }
    }
}

#[test]
fn previous_name_can_be_reused_by_a_new_file() {
    let fixture = Fixture::new(false);
    let pool = fixture.open();
    let moved = write(&pool, "old.bin", ORIGINAL);
    pool.shutdown().unwrap();

    let pool = fixture.open();
    pool.rename("old.bin", "new.bin", false).unwrap();
    let reused = write(&pool, "old.bin", REUSED);
    pool.flush_file(reused).unwrap();
    assert!(fixture
        .roots
        .iter()
        .any(|root| usbpool_core::io::shard_path(root, reused).exists()));
    pool.shutdown_with_mode(false).unwrap();
    fixture.retain_records(|op, id| op != SET_STATE || id != moved);

    let (pool, report) = fixture.rebuild();
    assert_ne!(moved, reused);
    assert_file(&pool, "new.bin", moved, ORIGINAL);
    assert_file(&pool, "old.bin", reused, REUSED);
    assert_paths(&pool, "", &[("new.bin", moved), ("old.bin", reused)]);
    assert_recovered(&report, 2);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn directory_rename_preserves_its_subtree() {
    let fixture = Fixture::new(true);
    let pool = fixture.open();
    let dir = pool.create_dir("dir_a", 0).unwrap().id;
    let child = write(&pool, "dir_a/sub.bin", ORIGINAL);
    pool.shutdown().unwrap();

    let pool = fixture.open();
    pool.rename("dir_a", "dir_b", false).unwrap();
    pool.shutdown_with_mode(false).unwrap();

    let (pool, report) = fixture.rebuild();
    assert_paths(&pool, "", &[("dir_b", dir)]);
    assert_paths(&pool, "dir_b", &[("sub.bin", child)]);
    assert_file(&pool, "dir_b/sub.bin", child, ORIGINAL);
    assert_recovered(&report, 1);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn rename_record_alone_can_replace_an_existing_file() {
    let fixture = Fixture::new(false);
    let pool = fixture.open();
    let source = write(&pool, "a.bin", ORIGINAL);
    let victim = write(&pool, "b.bin", REUSED);
    pool.shutdown().unwrap();

    let pool = fixture.open();
    pool.rename("a.bin", "b.bin", true).unwrap();
    pool.shutdown_with_mode(false).unwrap();
    fixture
        .retain_records(|op, id| (op, id) != (DELETE, victim) && (op, id) != (SET_STATE, source));

    let (pool, report) = fixture.rebuild();
    assert_file(&pool, "b.bin", source, ORIGINAL);
    assert_paths(&pool, "", &[("b.bin", source)]);
    assert_recovered(&report, 1);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn missing_intermediate_rename_leaves_both_files_and_reports_the_conflict() {
    for retain_rename in [false, true] {
        let fixture = Fixture::new(false);
        let pool = fixture.open();
        let source = write(&pool, "a.bin", ORIGINAL);
        let occupant = write(&pool, "b.bin", REUSED);
        pool.shutdown().unwrap();

        let pool = fixture.open();
        pool.rename("b.bin", "elsewhere.bin", false).unwrap();
        pool.rename("a.bin", "b.bin", false).unwrap();
        pool.flush_file(source).unwrap();
        pool.shutdown_with_mode(false).unwrap();
        fixture.retain_records(|op, id| id != occupant && (op != RENAME || retain_rename));

        let (pool, report) = fixture.rebuild();
        assert_file(&pool, "a.bin", source, ORIGINAL);
        assert_file(&pool, "b.bin", occupant, REUSED);
        assert_paths(&pool, "", &[("a.bin", source), ("b.bin", occupant)]);
        assert!(report.loss_bytes_unknown);
        assert_eq!(report.unverifiable_files, 1);
        let conflicted = report
            .file_reports
            .iter()
            .find(|file| file.file_id == source)
            .unwrap();
        assert_eq!(conflicted.status, FileRecoveryStatus::Unverifiable);
        assert_eq!(conflicted.notes, ["path_conflict"]);
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn set_state_can_move_an_existing_file_without_a_rename_record() {
    let fixture = Fixture::new(false);
    let pool = fixture.open();
    let id = write(&pool, "old.bin", ORIGINAL);
    pool.shutdown().unwrap();

    let pool = fixture.open();
    pool.create_dir("new_dir", 0).unwrap();
    pool.rename("old.bin", "new_dir/new.bin", false).unwrap();
    pool.flush_file(id).unwrap();
    pool.shutdown_with_mode(false).unwrap();
    fixture.retain_records(|op, _| op != RENAME);

    let (pool, report) = fixture.rebuild();
    assert_file(&pool, "new_dir/new.bin", id, ORIGINAL);
    assert_paths(&pool, "new_dir", &[("new.bin", id)]);
    assert!(matches!(
        pool.stat_path("old.bin"),
        Err(PoolError::NotFound)
    ));
    assert_recovered(&report, 1);
    pool.shutdown_with_mode(false).unwrap();
}
