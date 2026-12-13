use std::collections::BTreeMap;
use std::fs;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::{
    resolve_pool_members, scan_pools, MemberDeviceIdentity, MemberState, MemberTarget, PoolEngine,
    PoolError, PoolInitOptions, PoolOpenOptions, TransferProgress,
};

const STRIPE: usize = 4096;

struct PoolFixture {
    dir: TempDir,
    meta: PathBuf,
    roots: Vec<PathBuf>,
}

impl PoolFixture {
    fn new(count: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("ssd");
        let roots: Vec<_> = (0..count)
            .map(|i| dir.path().join(format!("disk{i}")).join(".usbpool"))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, meta, roots }
    }

    fn db(&self) -> Connection {
        Connection::open(self.meta.join("meta.db")).unwrap()
    }
}

fn random_bytes(len: usize) -> Vec<u8> {
    let mut value = 17u64;
    (0..len)
        .map(|_| {
            value ^= value << 13;
            value ^= value >> 7;
            value ^= value << 17;
            value as u8
        })
        .collect()
}

fn write(pool: &PoolEngine, name: &str, bytes: &[u8]) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, bytes).unwrap(), bytes.len());
    id
}

fn assert_read(pool: &PoolEngine, id: u64, bytes: &[u8]) {
    let mut actual = vec![0; bytes.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), bytes.len());
    assert_eq!(actual, bytes);
}

#[test]
fn add_and_evacuate_mixed_extents_across_gapped_member_ids() {
    let mut fixture = PoolFixture::new(2);
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    let files = [
        (vec![113; 40 * STRIPE], "compressed"),
        (random_bytes(80 * STRIPE + 33), "raw"),
        (vec![0; 20 * STRIPE], "zero"),
    ]
    .map(|(bytes, name)| (write(&pool, name, &bytes), bytes));
    let new = fixture.dir.path().join("new");
    assert!(PoolEngine::add_member(&fixture.meta, &fixture.roots, &new, false).is_err());
    assert!(
        PoolEngine::remove_member(&fixture.meta, &fixture.roots, MemberTarget::Id(1), |_| {})
            .is_err()
    );
    assert!(PoolEngine::rebalance(&fixture.meta, &fixture.roots, |_| {}).is_err());
    pool.shutdown().unwrap();

    let old_manifests: Vec<_> = fixture
        .roots
        .iter()
        .map(|p| fs::read(p.join("pool.json")).unwrap())
        .collect();
    assert_eq!(
        PoolEngine::add_member(&fixture.meta, &fixture.roots, &new, false).unwrap(),
        2
    );
    for (path, old) in fixture.roots.iter().zip(old_manifests) {
        assert_eq!(fs::read(path.join("pool.json")).unwrap(), old);
    }
    assert!(
        matches!(PoolEngine::open(&fixture.roots), Err(PoolError::MemberMismatch(msg)) if msg.contains("[2]"))
    );
    fixture.roots.push(new.clone());
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    let post = vec![41; 7 * STRIPE];
    let post_id = write(&pool, "post-add", &post);
    pool.shutdown().unwrap();
    let written: u64 = fixture.db().query_row(
        "SELECT count(*) FROM stripe_map WHERE file_id = ?1 AND disk_idx = 2 AND stored_len > 0",
        [post_id], |row| row.get(0)).unwrap();
    assert!(written > 0);

    let target = fixture.roots[1].clone();
    let mut completed = TransferProgress::default();
    let interrupted = catch_unwind(AssertUnwindSafe(|| {
        PoolEngine::remove_member(
            &fixture.meta,
            &fixture.roots,
            MemberTarget::Id(1),
            |progress| {
                completed = progress;
                panic!("simulate an interruption after a durable batch");
            },
        )
        .unwrap();
    }));
    assert!(interrupted.is_err());
    assert!(completed.moved_stripes > 0 && completed.moved_stripes < completed.total_stripes);

    assert!(
        matches!(PoolEngine::open(&[fixture.roots[0].clone(), new.clone()]),
        Err(PoolError::MemberMismatch(msg)) if msg.contains("[1]"))
    );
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
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            destage_grace_ms: Some(60_000),
            device_identity_overrides: overrides,
            ..Default::default()
        },
    )
    .unwrap();
    let member_space = pool.volume_space().unwrap();
    assert_eq!(member_space.members[1].state, MemberState::Removing);
    assert_eq!(
        member_space.effective_total_bytes,
        member_space.members[0].usable_total_bytes + member_space.members[2].usable_total_bytes
    );
    for (id, bytes) in &files {
        assert_read(&pool, *id, bytes);
    }
    let during = random_bytes(12 * STRIPE);
    let during_id = write(&pool, "during-removal", &during);
    pool.drain_cache().unwrap();
    let removing_destinations: u64 = fixture
        .db()
        .query_row(
            "SELECT count(*) FROM stripe_map WHERE file_id = ?1 AND disk_idx = 1",
            [during_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(removing_destinations, 0);
    let dirty = vec![57; 3 * STRIPE];
    let dirty_id = write(&pool, "dirty", &dirty);
    pool.shutdown_with_mode(false).unwrap();

    let summary = PoolEngine::remove_member(
        &fixture.meta,
        &fixture.roots,
        MemberTarget::Path(target.clone()),
        |_| {},
    )
    .unwrap();
    assert_eq!(summary.removed_member_id, 1);
    assert_eq!(
        summary.moved_stripes + completed.moved_stripes,
        completed.total_stripes
    );
    assert!(!target.join("pool.json").exists() && !target.join("data").exists());
    fixture.roots.remove(1);
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    for (id, bytes) in &files {
        assert_read(&pool, *id, bytes);
    }
    assert_read(&pool, post_id, &post);
    assert_read(&pool, during_id, &during);
    assert_read(&pool, dirty_id, &dirty);
    let new_bytes = random_bytes(9 * STRIPE);
    let new_id = write(&pool, "after-removal", &new_bytes);
    pool.shutdown().unwrap();
    let pool = PoolEngine::open(&fixture.roots).unwrap();
    assert_read(&pool, new_id, &new_bytes);
    pool.shutdown().unwrap();
    assert_eq!(
        PoolEngine::add_member(&fixture.meta, &fixture.roots, &target, false).unwrap(),
        3
    );
}

#[test]
fn open_rejects_member_manifest_with_unregistered_id() {
    let fixture = PoolFixture::new(2);
    let manifest_path = fixture.roots[1].join("pool.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    manifest["member_id"] = 19.into();
    fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(
        matches!(PoolEngine::open(&fixture.roots), Err(PoolError::MemberMismatch(msg))
        if msg.contains("missing member IDs [1]") && msg.contains("unknown member IDs [19]"))
    );
}

#[test]
fn last_member_is_protected() {
    let fixture = PoolFixture::new(1);
    assert!(
        matches!(PoolEngine::remove_member(&fixture.meta, &fixture.roots, MemberTarget::Id(0), |_| {}),
        Err(PoolError::InvalidConfig(msg)) if msg.contains("last active member"))
    );
    assert!(fixture.roots[0].join("pool.json").exists());
    assert_eq!(
        PoolEngine::rebalance(&fixture.meta, &fixture.roots, |_| {})
            .unwrap()
            .moved_stripes,
        0
    );
}

#[test]
fn scan_groups_canonical_members_and_resolves_by_ssd_metadata() {
    let a = PoolFixture::new(2);
    let b = PoolFixture::new(1);
    let first = a.roots[0].parent().unwrap().to_owned();
    let dirs = [first, a.roots[0].clone(), b.roots[0].clone()];
    let pools = scan_pools(&dirs).unwrap();
    let by_meta = |meta: &Path| {
        pools
            .iter()
            .find(|p| p.meta_dir == fs::canonicalize(meta).unwrap())
            .unwrap()
    };
    let scanned = by_meta(&a.meta);
    assert_eq!(scanned.found_members.len(), 1);
    assert_eq!(scanned.expected_member_ids, Some(vec![0, 1]));
    assert_eq!(scanned.missing_member_ids, [1]);
    assert_eq!(by_meta(&b.meta).expected_member_ids, Some(vec![0]));
    assert!(matches!(resolve_pool_members(&a.meta, &[], &dirs),
        Err(PoolError::MemberMismatch(msg)) if msg.contains("[1]")));

    a.db()
        .execute("UPDATE members SET state = 1 WHERE member_id = 1", [])
        .unwrap();
    let all = [dirs.as_slice(), &a.roots[1..]].concat();
    let pools = scan_pools(&all).unwrap();
    let scanned = pools.iter().find(|p| p.pool_id == scanned.pool_id).unwrap();
    assert_eq!(scanned.removing_member_ids, [1]);
    assert!(scanned.missing_member_ids.is_empty());
    let resolved = resolve_pool_members(&a.meta, &[], &all).unwrap();
    PoolEngine::open(&resolved).unwrap().shutdown().unwrap();
    assert_eq!(
        resolve_pool_members(Path::new("absent"), &a.roots, &[]).unwrap(),
        a.roots
    );
}

#[cfg(windows)]
#[test]
fn windows_volume_enumeration_tolerates_unavailable_media() {
    scan_pools(&[]).unwrap();
}
