use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::meta_backup::backup_meta_online_to_members;
use usbpool_core::{
    rebuild_meta_from_members, AutoTierConfig, CacheMode, CompressionCodec, FileRecoveryStatus,
    PoolEngine, PoolInitOptions, PoolOpenOptions, RebuildReport,
};

const STRIPE: usize = 4096;
const HEADER: usize = 44;
const WRITE_GEN: usize = 28;

struct Fixture {
    dir: TempDir,
    roots: [PathBuf; 1],
    meta: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        let meta = dir.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                reserve_percent: 0,
                compression: CompressionCodec::None,
                payload_mask: false,
                cache_mode: CacheMode::WriteThrough,
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, roots, meta }
    }

    fn open(&self, meta: &Path) -> PoolEngine {
        let pool = PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                meta_dir_override: Some(meta.to_owned()),
                ..Default::default()
            },
        )
        .unwrap();
        let interval = Duration::from_secs(3600);
        pool.set_metadata_backup_intervals(interval, interval);
        pool
    }

    fn write(&self, pool: &PoolEngine, id: u64, value: u8) -> usize {
        assert_eq!(pool.write_at(id, 0, &[value; STRIPE]).unwrap(), STRIPE);
        pool.flush_file(id).unwrap();
        pool.drain_cache().unwrap();
        Connection::open(self.meta.join("meta.db"))
            .unwrap()
            .query_row(
                "SELECT disk_offset FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 0",
                [id],
                |row| row.get::<_, usize>(0),
            )
            .unwrap()
            - HEADER
    }

    fn history(&self) -> (u64, PathBuf, usize, usize) {
        let pool = self.open(&self.meta);
        let id = pool.create_file("data.bin", 0).unwrap().id;
        let first = self.write(&pool, id, 1);
        let latest = self.write(&pool, id, 2);
        assert!(first < latest);
        pool.shutdown_with_mode(false).unwrap();
        (id, shard_path(&self.roots[0], id), first, latest)
    }

    fn backup(&self) -> u64 {
        backup_meta_online_to_members(&self.meta, &[(0, self.roots[0].clone())], None)
            .unwrap()
            .unwrap()
    }

    fn rebuild(&self) -> (PathBuf, RebuildReport) {
        let meta = self.dir.path().join("rebuilt");
        let report = rebuild_meta_from_members(&self.roots, &meta, false).unwrap();
        (meta, report)
    }
}

fn convert_to_v1(header: &mut [u8]) {
    assert_eq!(&header[..2], b"U3");
    assert_eq!(header[8], 3);
    header[..8].copy_from_slice(b"USBSTRP1");
    let flags = header[9];
    header[8..12].copy_from_slice(&[1, 0, flags & 7, (flags >> 3) & 1]);
}

fn generation(bytes: &[u8], header: usize) -> u64 {
    u64::from_le_bytes(bytes[header + WRITE_GEN..][..8].try_into().unwrap())
}

fn assert_latest(fixture: &Fixture, meta: &Path, id: u64) {
    let pool = fixture.open(meta);
    let mut actual = [0; STRIPE];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), STRIPE);
    assert_eq!(actual, [2; STRIPE]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn superseded_v3_frame_with_flipped_generation_cannot_win_rebuild() {
    let fixture = Fixture::new();
    let (id, path, first, latest) = fixture.history();
    let mut bytes = fs::read(&path).unwrap();
    let old_gen = generation(&bytes, first);
    bytes[first + WRITE_GEN] ^= 64;
    assert_eq!(generation(&bytes, first), old_gen ^ 64);
    assert!(generation(&bytes, first) > generation(&bytes, latest));
    fs::write(path, bytes).unwrap();
    let (meta, report) = fixture.rebuild();
    assert!(report.skipped_corrupt >= 1);
    assert_eq!(report.file_reports[0].status, FileRecoveryStatus::Recovered);
    assert_eq!(report.lost_bytes, 0);
    assert_latest(&fixture, &meta, id);
}

#[test]
fn scrub_rejects_a_bit_flip_in_each_protected_v3_field() {
    let fixture = Fixture::new();
    let (id, path, _, latest) = fixture.history();
    let bytes = fs::read(&path).unwrap();
    assert_eq!(bytes[latest + 8], 3);
    let pool = fixture.open(&fixture.meta);
    for (field, offset, bit) in [
        ("write_gen", WRITE_GEN, 64),
        ("file_id", 12, 1),
        ("pool_fingerprint", 2, 1),
        ("stripe_idx", 20, 1),
        ("stored_len", 36, 1),
        ("codec", 9, 1),
        ("masked", 9, 8),
        ("payload_crc32", 40, 1),
    ] {
        let mut damaged = bytes.clone();
        damaged[latest + offset] ^= bit;
        fs::write(&path, damaged).unwrap();
        let report = pool.scrub_with_repair(false).unwrap();
        assert_eq!(report.stripes_checked, 1, "{field}");
        assert_eq!(report.stripes_corrupt, 1, "{field}");
        assert!(!report.errors.is_empty(), "{field}");
    }
    fs::write(path, bytes).unwrap();
    assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
    pool.shutdown_with_mode(false).unwrap();
    assert_latest(&fixture, &fixture.meta, id);
}

#[test]
fn legacy_frames_pass_scrub_and_a_post_snapshot_append_can_win_rebuild() {
    let fixture = Fixture::new();
    let pool = fixture.open(&fixture.meta);
    let id = pool.create_file("data.bin", 0).unwrap().id;
    let first = fixture.write(&pool, id, 1);
    let backup = fixture.backup();
    let latest = fixture.write(&pool, id, 2);
    pool.shutdown_with_mode(false).unwrap();
    let path = shard_path(&fixture.roots[0], id);
    let mut bytes = fs::read(&path).unwrap();
    for offset in [first, latest] {
        convert_to_v1(&mut bytes[offset..][..HEADER]);
    }
    fs::write(path, bytes).unwrap();
    let pool = fixture.open(&fixture.meta);
    let scrub = pool.scrub_with_repair(false).unwrap();
    assert_eq!(scrub.stripes_checked, 1);
    assert!(scrub.errors.is_empty());
    pool.shutdown_with_mode(false).unwrap();
    let (meta, report) = fixture.rebuild();
    assert_eq!(report.used_backup_gen, Some(backup));
    assert_eq!(report.file_reports[0].status, FileRecoveryStatus::Recovered);
    assert_eq!(report.lost_bytes, 0);
    assert_latest(&fixture, &meta, id);
}

#[test]
fn conflicting_legacy_generations_preserve_latest_data_and_report_uncertainty() {
    for with_snapshot in [false, true] {
        let fixture = Fixture::new();
        let (id, path, first, latest) = fixture.history();
        let backup = with_snapshot.then(|| fixture.backup());
        if !with_snapshot {
            let backups = fixture.roots[0].join("meta_backups");
            if backups.exists() {
                fs::remove_dir_all(backups).unwrap();
            }
        }
        let mut bytes = fs::read(&path).unwrap();
        for offset in [first, latest] {
            convert_to_v1(&mut bytes[offset..][..HEADER]);
        }
        bytes[first + WRITE_GEN] ^= 64;
        assert!(generation(&bytes, first) > generation(&bytes, latest));
        fs::write(path, bytes).unwrap();
        let (meta, report) = fixture.rebuild();
        assert_eq!(report.used_backup_gen, backup);
        assert!(report.loss_bytes_unknown);
        assert_eq!(report.unverifiable_files, 1);
        assert_eq!(report.recovered_files, 0);
        let file = &report.file_reports[0];
        assert_eq!(file.status, FileRecoveryStatus::Unverifiable);
        assert_eq!(file.lost_bytes, None);
        assert!(file.notes.iter().any(|note| note == "generation_conflict"));
        assert_latest(&fixture, &meta, id);
    }
}

#[test]
fn verified_v2_header_wins_over_a_contradictory_legacy_copy() {
    let fixture = Fixture::new();
    let (id, path, first, latest) = fixture.history();
    let mut bytes = fs::read(&path).unwrap();
    convert_to_v1(&mut bytes[first..][..HEADER]);
    bytes[first + WRITE_GEN] ^= 64;
    assert!(generation(&bytes, first) > generation(&bytes, latest));
    fs::write(path, bytes).unwrap();
    let (meta, report) = fixture.rebuild();
    assert!(report.skipped_corrupt >= 1);
    assert_eq!(report.file_reports[0].status, FileRecoveryStatus::Recovered);
    assert_latest(&fixture, &meta, id);
}

#[test]
fn corrupt_legacy_payload_cannot_raise_the_next_write_generation() {
    let fixture = Fixture::new();
    let (id, path, first, _) = fixture.history();
    let mut bytes = fs::read(&path).unwrap();
    convert_to_v1(&mut bytes[first..][..HEADER]);
    bytes[first + WRITE_GEN + 6] ^= 64;
    bytes[first + HEADER] ^= 1;
    let forged_gen = generation(&bytes, first);
    fs::write(path, bytes).unwrap();
    let (meta, report) = fixture.rebuild();
    assert!(report.skipped_corrupt >= 1);
    let next_gen: u64 = Connection::open(meta.join("meta.db"))
        .unwrap()
        .query_row("SELECT next_write_gen FROM pack_state", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert!(next_gen < forged_gen);
    assert_latest(&fixture, &meta, id);
}
