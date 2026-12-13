use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::Connection;
use usbpool_core::pack::pack_path;
use usbpool_core::{
    PackProtectionStatus, PackReReplicationReport, PoolEngine, PoolError, PoolInitOptions,
    PoolOpenOptions, RaidMode, MAX_PACK_REPLICATION, MIN_PACK_REPLICATION,
};

const FILE_BYTES: &[u8] = b"pack replication regression";

#[test]
fn init_matches_configured_replication_to_actual_copies() {
    for raid_mode in [RaidMode::Raid0, RaidMode::Raid5] {
        for requested in 0..=3 {
            for members in 1..=3 {
                let dir = tempfile::tempdir().unwrap();
                let roots = member_roots(dir.path(), members);
                let meta_dir = dir.path().join("metadata");
                let label = format!("{raid_mode:?}, replication={requested}, members={members}");
                let result = PoolEngine::init(&roots, options(&meta_dir, raid_mode, requested));
                let expected = match (raid_mode, requested, members) {
                    (RaidMode::Raid0, 1, _) => 1,
                    (RaidMode::Raid0, 2, 2..=3) | (RaidMode::Raid5, 1..=2, 2..=3) => 2,
                    _ => {
                        assert!(
                            matches!(result, Err(PoolError::InvalidConfig(_))),
                            "{label}"
                        );
                        assert!(!meta_dir.exists(), "{label}");
                        assert!(roots.iter().all(|root| !root.exists()), "{label}");
                        continue;
                    }
                };
                assert_eq!(result.unwrap().pack_replication, expected, "{label}");
                let id = write_pack(&roots);
                let (pack, primary, replica) = pack_record(&meta_dir, id);
                assert_eq!(replica.is_some(), expected == 2, "{label}");
                assert!(pack_path(&roots[primary], pack).is_file(), "{label}");
                if let Some(replica) = replica {
                    assert_ne!(replica, primary, "{label}");
                    assert!(pack_path(&roots[replica], pack).is_file(), "{label}");
                }
                assert_eq!(
                    roots
                        .iter()
                        .filter(|root| pack_path(root, pack).is_file())
                        .count(),
                    usize::from(expected),
                    "{label}"
                );
            }
        }
    }
}

#[test]
fn opens_legacy_replication_above_supported_maximum() {
    let dir = tempfile::tempdir().unwrap();
    let roots = member_roots(dir.path(), 2);
    let meta_dir = dir.path().join("metadata");
    PoolEngine::init(&roots, options(&meta_dir, RaidMode::Raid0, 2)).unwrap();
    let id = write_pack(&roots);

    set_manifest_replication(&roots[..1], 3);
    assert!(matches!(
        PoolEngine::open(&roots),
        Err(PoolError::MemberMismatch(_))
    ));
    set_manifest_replication(&roots[1..], 3);
    set_metadata_replication(&meta_dir, 3);

    let pool = PoolEngine::open(&roots).unwrap();
    assert_eq!(
        pool.pack_protection_status(),
        PackProtectionStatus {
            configured_replication: 3,
            supported_max_replication: MAX_PACK_REPLICATION,
            target_replication: 2,
            effective_replication: 2,
            total_packs: 1,
            under_replicated_packs: 0,
            config_exceeds_supported: true,
            insufficient_members: false,
        }
    );
    assert_file_readable(&pool, id);
    pool.shutdown().unwrap();
}

#[test]
fn replicates_a_legacy_single_copy_when_both_members_are_available() {
    let fixture = SingleCopy::new();
    let degraded = PoolEngine::open_degraded(
        &fixture.roots[fixture.primary..=fixture.primary],
        PoolOpenOptions::default(),
    )
    .unwrap();
    assert!(degraded.is_degraded());
    assert_file_readable(&degraded, fixture.id);
    let status = degraded.pack_protection_status();
    assert_eq!(status.effective_replication, MIN_PACK_REPLICATION);
    assert!(status.insufficient_members);
    assert_eq!(status.under_replicated_packs, 1);
    assert_eq!(
        degraded.re_replicate_packs().unwrap(),
        PackReReplicationReport {
            remaining_under_replicated: 1,
            ..Default::default()
        }
    );
    assert!(!fixture.replica_path().exists());
    degraded.shutdown().unwrap();

    let pool = PoolEngine::open(&fixture.roots).unwrap();
    let status = pool.pack_protection_status();
    assert_eq!(status.total_packs, 1);
    assert_eq!(status.effective_replication, 2);
    assert!(!status.insufficient_members);
    assert_eq!(status.under_replicated_packs, 1);
    assert_eq!(
        pool.re_replicate_packs().unwrap(),
        PackReReplicationReport {
            checked_packs: 1,
            replicated_packs: 1,
            ..Default::default()
        }
    );
    assert_eq!(pool.pack_protection_status().under_replicated_packs, 0);
    assert_eq!(
        fs::read(fixture.primary_path()).unwrap(),
        fs::read(fixture.replica_path()).unwrap()
    );
    let scrub = pool.scrub().unwrap();
    assert_eq!(scrub.packs_checked, 1);
    assert_eq!(scrub.packs_corrupt, 0);
    assert!(scrub.errors.is_empty(), "{:?}", scrub.errors);
    assert_eq!(
        pool.re_replicate_packs().unwrap(),
        PackReReplicationReport::default()
    );
    pool.shutdown().unwrap();
    assert_eq!(
        pack_record(&fixture.meta_dir, fixture.id).2,
        Some(1 - fixture.primary)
    );
}

#[test]
fn refuses_to_copy_a_corrupt_original() {
    let fixture = SingleCopy::new();
    let mut corrupt = fs::read(fixture.primary_path()).unwrap();
    *corrupt.last_mut().unwrap() ^= 1;
    fs::write(fixture.primary_path(), &corrupt).unwrap();

    let pool = PoolEngine::open(&fixture.roots).unwrap();
    assert_eq!(
        pool.re_replicate_packs().unwrap(),
        PackReReplicationReport {
            checked_packs: 1,
            replicated_packs: 0,
            failed_packs: vec![fixture.pack],
            remaining_under_replicated: 1,
        }
    );
    assert_eq!(fs::read(fixture.primary_path()).unwrap(), corrupt);
    assert!(!fixture.replica_path().exists());
    pool.shutdown().unwrap();
    assert_eq!(pack_record(&fixture.meta_dir, fixture.id).2, None);
}

#[test]
fn detects_corrupt_and_missing_recorded_replicas() {
    let fixture = SingleCopy::new();
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    assert_eq!(pool.re_replicate_packs().unwrap().replicated_packs, 1);
    let mut corrupt = fs::read(fixture.replica_path()).unwrap();
    *corrupt.last_mut().unwrap() ^= 1;
    fs::write(fixture.replica_path(), corrupt).unwrap();
    assert_eq!(pool.pack_protection_status().under_replicated_packs, 1);
    fs::remove_file(fixture.replica_path()).unwrap();
    assert_eq!(pool.pack_protection_status().under_replicated_packs, 1);
    assert_file_readable(&pool, fixture.id);
    pool.shutdown().unwrap();
}

#[test]
fn cleans_up_a_verified_replica_if_metadata_publication_fails() {
    let fixture = SingleCopy::new();
    let db = Connection::open(fixture.meta_dir.join("meta.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_replica BEFORE UPDATE OF replica_disk_idx ON small_packs
         BEGIN SELECT RAISE(ABORT, 'injected replica publication failure'); END;",
    )
    .unwrap();
    let original = fs::read(fixture.primary_path()).unwrap();
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    let report = pool.re_replicate_packs().unwrap();
    assert_eq!(report.failed_packs, [fixture.pack]);
    assert_eq!(report.remaining_under_replicated, 1);
    assert_eq!(fs::read(fixture.primary_path()).unwrap(), original);
    assert!(!fixture.replica_path().exists());
    pool.shutdown().unwrap();

    db.execute_batch("DROP TRIGGER reject_replica").unwrap();
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    assert_eq!(pool.re_replicate_packs().unwrap().replicated_packs, 1);
    pool.shutdown().unwrap();
}

struct SingleCopy {
    _dir: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta_dir: PathBuf,
    id: u64,
    pack: u64,
    primary: usize,
}

impl SingleCopy {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = member_roots(dir.path(), 2);
        let meta_dir = dir.path().join("metadata");
        let mut opts = options(&meta_dir, RaidMode::Raid0, 1);
        opts.payload_mask = true;
        PoolEngine::init(&roots, opts).unwrap();
        let id = write_pack(&roots);
        let (pack, primary, replica) = pack_record(&meta_dir, id);
        assert_eq!(replica, None);
        // Degraded pools are read-only. Upgrade the legacy target after the
        // single copy has been written through the normal engine path.
        set_manifest_replication(&roots, 2);
        set_metadata_replication(&meta_dir, 2);
        Self {
            _dir: dir,
            roots,
            meta_dir,
            id,
            pack,
            primary,
        }
    }

    fn primary_path(&self) -> PathBuf {
        pack_path(&self.roots[self.primary], self.pack)
    }

    fn replica_path(&self) -> PathBuf {
        pack_path(&self.roots[1 - self.primary], self.pack)
    }
}

fn options(meta_dir: &Path, raid_mode: RaidMode, pack_replication: u8) -> PoolInitOptions {
    PoolInitOptions {
        meta_dir: Some(meta_dir.to_path_buf()),
        stripe_size: 4096,
        reserve_percent: 0,
        raid_mode,
        pack_replication,
        allow_shared_device_for_test: true,
        ..Default::default()
    }
}

fn member_roots(dir: &Path, count: usize) -> Vec<PathBuf> {
    (0..count).map(|n| dir.join(format!("member{n}"))).collect()
}

fn write_pack(roots: &[PathBuf]) -> u64 {
    let pool = PoolEngine::open(roots).unwrap();
    let id = pool.create_file("packed", 0).unwrap().id;
    pool.write_at(id, 0, FILE_BYTES).unwrap();
    pool.shutdown().unwrap();
    id
}

fn assert_file_readable(pool: &PoolEngine, id: u64) {
    let mut bytes = [0; FILE_BYTES.len()];
    assert_eq!(pool.read_at(id, 0, &mut bytes).unwrap(), bytes.len());
    assert_eq!(&bytes, FILE_BYTES);
}

fn pack_record(meta_dir: &Path, id: u64) -> (u64, usize, Option<usize>) {
    Connection::open(meta_dir.join("meta.db"))
        .unwrap()
        .query_row(
            "SELECT pack_id, disk_idx, replica_disk_idx
         FROM small_pack_entries JOIN small_packs USING (pack_id) WHERE file_id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

fn set_manifest_replication(roots: &[PathBuf], value: u8) {
    for root in roots {
        let path = root.join("pool.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        manifest["pack_replication"] = value.into();
        fs::write(path, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();
    }
}

fn set_metadata_replication(meta_dir: &Path, value: u8) {
    // Pools created by older versions persisted the same value in both stores.
    let db = Connection::open(meta_dir.join("meta.db")).unwrap();
    let settings: String = db
        .query_row("SELECT settings FROM meta_state WHERE id = 1", [], |row| {
            row.get(0)
        })
        .unwrap();
    let mut settings: serde_json::Value = serde_json::from_str(&settings).unwrap();
    settings["pack_replication"] = value.into();
    db.execute(
        "UPDATE meta_state SET settings = ?1 WHERE id = 1",
        [serde_json::to_string(&settings).unwrap()],
    )
    .unwrap();
}
