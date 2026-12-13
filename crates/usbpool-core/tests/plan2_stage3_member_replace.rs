use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use rusqlite::Connection;
use usbpool_core::{
    CacheMode, MemberTarget, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
    TransferProgress, TransferReport,
};

const STRIPE: usize = 4096;

struct Fixture {
    _temp: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
    replacement: PathBuf,
    files: Vec<(u64, Vec<u8>)>,
}

impl Fixture {
    fn new(mode: RaidMode, members: usize, stripes: usize) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|i| temp.path().join(format!("member{i}")))
            .collect();
        let meta = temp.path().join("metadata");
        let replacement = temp.path().join("replacement");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                raid_mode: mode,
                pack_replication: 2,
                reserve_percent: 0,
                cache_mode: CacheMode::WriteThrough,
                allow_shared_device_for_test: true,
                meta_dir: Some(meta.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let mut files = Vec::new();
        for i in 0..3 {
            let file = pool.create_file(&format!("packed-{i}"), 0).unwrap().id;
            let bytes = vec![0x53 + i; 137 + usize::from(i)];
            pool.write_at(file, 0, &bytes).unwrap();
            files.push((file, bytes));
        }
        if stripes != 0 {
            let file = pool.create_file("striped", 0).unwrap().id;
            let data: Vec<_> = (0..stripes)
                .flat_map(|i| vec![0x20 + i as u8; STRIPE])
                .collect();
            pool.write_at(file, 0, &data).unwrap();
            files.push((file, data));
        }
        pool.shutdown().unwrap();
        Self {
            _temp: temp,
            roots,
            meta,
            replacement,
            files,
        }
    }

    fn db(&self) -> Connection {
        Connection::open(self.meta.join("meta.db")).unwrap()
    }

    fn replace(
        &self,
        target: usize,
        cancel: &AtomicBool,
        progress: impl FnMut(TransferProgress),
    ) -> Result<TransferReport, PoolError> {
        PoolEngine::replace_member_with_options(
            &self.meta,
            &self.roots,
            MemberTarget::Id(target as u32),
            &self.replacement,
            false,
            true,
            cancel,
            progress,
        )
    }

    fn remaining(&self, target: usize) -> Vec<PathBuf> {
        self.roots
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != target)
            .map(|(_, root)| root.clone())
            .collect()
    }

    fn assert_files(&self, pool: &PoolEngine) {
        for (id, bytes) in &self.files {
            let mut read = vec![0; bytes.len()];
            assert_eq!(pool.read_at(*id, 0, &mut read).unwrap(), bytes.len());
            assert_eq!(&read, bytes, "file {id}");
        }
    }

    fn assert_protected(&self, roots: &[PathBuf]) {
        let pool = PoolEngine::open(roots).unwrap();
        let scrub = pool.scrub().unwrap();
        assert!(scrub.errors.is_empty(), "{:?}", scrub.errors);
        self.assert_files(&pool);
        pool.shutdown().unwrap();
        for missing in 0..roots.len() {
            let online: Vec<_> = roots
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != missing)
                .map(|(_, path)| path.clone())
                .collect();
            let pool = PoolEngine::open_degraded(&online, PoolOpenOptions::default()).unwrap();
            self.assert_files(&pool);
            pool.shutdown().unwrap();
        }
    }
}

const INVENTORY: &str = "SELECT (SELECT count(*) FROM stripe_map WHERE disk_idx = ?1),
            (SELECT count(*) FROM small_packs WHERE disk_idx = ?1 OR replica_disk_idx = ?1),
            (SELECT count(*) FROM parity_groups WHERE parity_disk = ?1)";

fn inventory(db: &Connection, target: usize) -> (usize, usize, usize) {
    db.query_row(INVENTORY, [target], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
    })
    .unwrap()
}

#[test]
fn preflight_reports_exact_protection_blockers_and_additional_space() {
    let fixture = Fixture::new(RaidMode::Raid5, 2, 9);
    let db = fixture.db();
    let (_, packs, _) = inventory(&db, 0);
    let groups: usize = db
        .query_row("SELECT count(*) FROM parity_groups", [], |r| r.get(0))
        .unwrap();
    assert!(packs > 0 && groups > 0);
    let target = MemberTarget::Id(0);
    let report =
        PoolEngine::preflight_remove_member(&fixture.meta, &fixture.roots, target.clone()).unwrap();
    assert!(!report.movable);
    assert_eq!(report.blocking_replicated_packs, packs);
    assert_eq!(report.blocking_parity_groups, groups);
    assert_eq!(report.missing_independent_members, 1);
    let report = PoolEngine::preflight_rebalance(&fixture.meta, &fixture.roots).unwrap();
    assert!(!report.movable);
    assert_eq!(report.blocking_replicated_packs, packs);
    assert_eq!(report.blocking_parity_groups, groups);
    assert!(matches!(
        PoolEngine::rebalance(&fixture.meta, &fixture.roots, |_| {}),
        Err(PoolError::InvalidPoolState(_))
    ));
    assert!(
        PoolEngine::remove_member(&fixture.meta, &fixture.roots, target.clone(), |_| {}).is_err()
    );
    let report = PoolEngine::preflight_replace_member(
        &fixture.meta,
        &fixture.roots,
        target.clone(),
        &fixture.replacement,
    )
    .unwrap();
    assert!(report.movable, "{:?}", report.reasons);
    assert!(!fixture.replacement.exists());

    // Force a preflight deficit without filling the real volume.
    let (pack, actual): (u64, u64) = db
        .query_row(
            "SELECT pack_id, stored_len FROM small_packs LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let impossible = report.available_bytes + 4 * 1024 * 1024 * 1024;
    db.execute(
        "UPDATE small_packs SET stored_len = ?1 WHERE pack_id = ?2",
        [impossible, pack],
    )
    .unwrap();
    let report = PoolEngine::preflight_replace_member(
        &fixture.meta,
        &fixture.roots,
        target.clone(),
        &fixture.replacement,
    )
    .unwrap();
    assert!(!report.movable);
    assert!(report.extra_space_needed_bytes >= 32 * STRIPE as u64);
    assert!(matches!(
        fixture.replace(0, &AtomicBool::new(false), |_| {}),
        Err(PoolError::OutOfSpace(_))
    ));
    assert!(!fixture.replacement.exists());
    assert_eq!(inventory(&db, 0).1, packs);
    db.execute(
        "UPDATE small_packs SET stored_len = ?1 WHERE pack_id = ?2",
        [actual, pack],
    )
    .unwrap();
    fixture.assert_protected(&fixture.roots);
    let id = PoolEngine::add_member_with_options(
        &fixture.meta,
        &fixture.roots,
        &fixture.replacement,
        false,
        true,
    )
    .unwrap();
    assert_eq!(id, 2);
    let mut roots = fixture.roots.clone();
    roots.push(fixture.replacement.clone());
    assert!(
        PoolEngine::preflight_remove_member(&fixture.meta, &roots, target)
            .unwrap()
            .movable
    );
}

#[test]
fn raid5_replacement_resumes_at_each_copy_phase_and_before_retirement() {
    let fixture = Fixture::new(RaidMode::Raid5, 2, 12);
    let db = fixture.db();
    let target = (0..2)
        .find(|&i| {
            let (data, packs, parity) = inventory(&db, i);
            data > 0 && packs > 0 && parity > 1
        })
        .unwrap();
    let original = inventory(&db, target);
    let cancel = AtomicBool::new(false);
    assert!(PoolEngine::replace_member(
        &fixture.meta,
        &fixture.roots,
        MemberTarget::Id(target as u32),
        &fixture.replacement,
        false,
        |_| panic!("shared-device default must reject"),
    )
    .is_err());
    assert!(!fixture.replacement.exists());

    for phase in 0..4 {
        cancel.store(false, Ordering::Release);
        let before = inventory(&db, target);
        let result = fixture.replace(target, &cancel, |progress| {
            let after = inventory(&db, target);
            if match phase {
                0 => after.0 < before.0,
                1 => after.1 < before.1,
                2 => after.2 < before.2,
                _ => progress.moved_bytes == progress.total_bytes,
            } {
                cancel.store(true, Ordering::Release);
            }
        });
        assert!(
            matches!(result, Err(PoolError::Cancelled)),
            "phase {phase}: {result:?}"
        );
        assert!(fixture.roots[target].join("pool.json").exists());
        let after = inventory(&db, target);
        match phase {
            0 => assert_eq!(after, (original.0 - 1, original.1, original.2)),
            1 => assert_eq!(after, (0, original.1 - 1, original.2)),
            2 => assert_eq!(after, (0, 0, original.2 - 1)),
            _ => assert_eq!(after, (0, 0, 0)),
        }
    }
    let report = fixture
        .replace(target, &AtomicBool::new(false), |_| {})
        .unwrap();
    assert_eq!(report.removed_member_id, Some(target as u32));
    assert_eq!(report.moved_bytes, 0);
    assert!(!fixture.roots[target].join("pool.json").exists());
    let mut roots = fixture.remaining(target);
    roots.push(fixture.replacement.clone());
    fixture.assert_protected(&roots);
}

#[test]
fn remove_resumes_with_an_independent_member_for_raid5_and_replicated_packs() {
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(mode, 2, if mode == RaidMode::Raid5 { 12 } else { 0 });
        PoolEngine::add_member_with_options(
            &fixture.meta,
            &fixture.roots,
            &fixture.replacement,
            false,
            true,
        )
        .unwrap();
        let mut roots = fixture.roots.clone();
        roots.push(fixture.replacement.clone());
        let cancel = AtomicBool::new(false);
        let target = MemberTarget::Path(roots[0].clone());
        let db = fixture.db();
        let before = inventory(&db, 0);
        let result = PoolEngine::remove_member_cancellable(
            &fixture.meta,
            &roots,
            target.clone(),
            &cancel,
            |_| cancel.store(true, Ordering::Release),
        );
        assert!(matches!(result, Err(PoolError::Cancelled)));
        assert_ne!(inventory(&db, 0), before);
        assert!(roots[0].join("pool.json").exists());
        let result = PoolEngine::remove_member(&fixture.meta, &roots, target, |_| {}).unwrap();
        assert_eq!(result.removed_member_id, 0);
        fixture.assert_protected(&roots[1..]);
    }
}

#[test]
fn disconnected_source_recovers_a_replica_and_preserves_it_if_neither_copy_is_available() {
    for primary_lost in [true, false] {
        let fixture = Fixture::new(RaidMode::Raid0, 2, 0);
        let (pack, primary, replica): (u64, usize, usize) = fixture
            .db()
            .query_row(
                "SELECT pack_id, disk_idx, replica_disk_idx FROM small_packs LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        let (target, survivor) = if primary_lost {
            (primary, replica)
        } else {
            (replica, primary)
        };
        let offline = fixture.roots[target].with_extension("offline");
        fs::rename(&fixture.roots[target], &offline).unwrap();
        let surviving_copy = usbpool_core::pack::pack_path(&fixture.roots[survivor], pack);
        let source_bytes = fs::read(&surviving_copy).unwrap();
        let saved = surviving_copy.with_extension("saved");
        fs::rename(&surviving_copy, &saved).unwrap();
        let before = inventory(&fixture.db(), target);
        assert!(fixture
            .replace(target, &AtomicBool::new(false), |_| {})
            .is_err());
        assert_eq!(inventory(&fixture.db(), target), before);
        fs::rename(&saved, &surviving_copy).unwrap();
        assert_eq!(fs::read(&surviving_copy).unwrap(), source_bytes);

        let cancel = AtomicBool::new(false);
        let result = fixture.replace(target, &cancel, |_| cancel.store(true, Ordering::Release));
        assert!(matches!(result, Err(PoolError::Cancelled)), "{result:?}");
        assert_eq!(inventory(&fixture.db(), target).1, before.1 - 1);
        fixture
            .replace(target, &AtomicBool::new(false), |_| {})
            .unwrap();
        let mut roots = fixture.remaining(target);
        roots.push(fixture.replacement.clone());
        fixture.assert_protected(&roots);
    }
}

#[test]
fn disconnected_destination_does_not_switch_unverified_items() {
    let fixture = Fixture::new(RaidMode::Raid5, 2, 12);
    let db = fixture.db();
    let target = (0..2).find(|&i| inventory(&db, i).0 > 1).unwrap();
    let before = inventory(&db, target);
    let original = fixture.roots[target].join("data");
    assert!(original.is_dir());
    let destination = fixture.replacement.join("packs");
    let offline = fixture.replacement.join("packs.offline");
    let mut disconnected = false;
    let result = fixture.replace(target, &AtomicBool::new(false), |progress| {
        if !disconnected && progress.moved_stripes == progress.total_stripes {
            if destination.exists() {
                fs::rename(&destination, &offline).unwrap();
            } else {
                fs::create_dir(&offline).unwrap();
            }
            fs::write(&destination, b"unavailable destination").unwrap();
            disconnected = true;
        }
    });
    assert!(disconnected);
    assert!(result.is_err());
    assert_eq!(inventory(&db, target), (0, before.1, before.2));
    assert!(fixture.roots[target].join("pool.json").exists());
    fs::remove_file(&destination).unwrap();
    fs::rename(&offline, &destination).unwrap();
    let destination_data = fixture.replacement.join("data");
    let offline_data = fixture.replacement.join("data.offline");
    fs::rename(&destination_data, &offline_data).unwrap();
    let result = fixture.replace(target, &AtomicBool::new(false), |_| {});
    assert!(
        matches!(result, Err(PoolError::MemberMismatch(_))),
        "{result:?}"
    );
    assert_eq!(inventory(&db, target), (0, before.1, before.2));
    fs::rename(&offline_data, &destination_data).unwrap();
    fixture
        .replace(target, &AtomicBool::new(false), |_| {})
        .unwrap();
    let mut roots = fixture.remaining(target);
    roots.push(fixture.replacement.clone());
    fixture.assert_protected(&roots);
}

#[test]
fn historical_parity_operands_survive_detached_source_and_relocation_recovery() {
    let mut fixture = Fixture::new(RaidMode::Raid5, 3, 16);
    let (file, bytes) = fixture.files.last_mut().unwrap();
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    bytes[..STRIPE].fill(0xf1);
    pool.write_at(*file, 0, &bytes[..STRIPE]).unwrap();
    pool.shutdown().unwrap();
    let file = *file;
    let db = fixture.db();
    let historical = "SELECT p.disk_idx, p.disk_offset + p.stored_len
        FROM parity_group_stripes p
        WHERE p.file_id = ?1 AND p.stripe_idx = 0 AND NOT EXISTS (
            SELECT 1 FROM stripe_map s WHERE s.file_id = p.file_id AND s.stripe_idx = p.stripe_idx
            AND s.disk_idx = p.disk_idx AND s.disk_offset = p.disk_offset
        )";
    let (target, _): (usize, u64) = db
        .query_row(historical, [file], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    fs::rename(
        &fixture.roots[target],
        fixture.roots[target].with_extension("offline"),
    )
    .unwrap();
    let cancel = AtomicBool::new(false);
    let first = fixture.replace(target, &cancel, |_| {
        let (disk, _): (usize, u64) = db
            .query_row(historical, [file], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        if disk != target {
            cancel.store(true, Ordering::Release);
        }
    });
    assert!(matches!(first, Err(PoolError::Cancelled)), "{first:?}");
    let (disk, end): (usize, u64) = db
        .query_row(historical, [file], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(disk, 3);
    let shard = usbpool_core::io::shard_path(&fixture.replacement, file);
    assert_eq!(fs::metadata(&shard).unwrap().len(), end);
    let mut handle = fs::OpenOptions::new().append(true).open(&shard).unwrap();
    handle.write_all(b"uncommitted relocation").unwrap();
    handle.sync_all().unwrap();
    drop(handle);
    db.execute(
        "INSERT INTO pending_relocation VALUES (?1, ?2)",
        [file, disk as u64],
    )
    .unwrap();

    fixture
        .replace(target, &AtomicBool::new(false), |_| {})
        .unwrap();
    assert!(fs::metadata(&shard).unwrap().len() >= end);
    assert_eq!(
        db.query_row("SELECT count(*) FROM pending_relocation", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        0
    );
    let mut roots = fixture.remaining(target);
    roots.push(fixture.replacement.clone());
    fixture.assert_protected(&roots);
}
