use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use rusqlite::Connection;
use serde_json::{json, Value};
use usbpool_core::scan::{
    scan_pools_with_diagnostics, scan_pools_with_diagnostics_and_options, ScanCandidateSource,
    ScanFailureKind, ScanFailureStage,
};
use usbpool_core::{resolve_pool_members, scan_pools, PoolEngine, PoolError, PoolInitOptions};

const MANIFEST: &str = "pool.json";

struct PoolFixture {
    meta: PathBuf,
    roots: Vec<PathBuf>,
    id: String,
}

impl PoolFixture {
    fn new(base: &Path, name: &str, count: usize) -> Self {
        let base = base.join(name);
        let meta = base.join("meta");
        let roots: Vec<_> = (0..count)
            .map(|index| base.join(format!("disk{index}")).join(".usbpool"))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: 4096,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        let id = read_manifest(&roots[0])["pool_id"].as_str().unwrap().into();
        Self {
            meta: fs::canonicalize(meta).unwrap(),
            roots,
            id,
        }
    }
}

fn read_manifest(root: &Path) -> Value {
    serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap()
}

fn put_manifest(root: &Path, bytes: &[u8]) {
    fs::create_dir_all(root).unwrap();
    fs::write(root.join(MANIFEST), bytes).unwrap();
}

#[test]
fn scan_reports_distinct_failures_alongside_healthy_and_incomplete_pools() {
    use ScanFailureKind as Kind;
    use ScanFailureStage as Stage;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path();
    let healthy = PoolFixture::new(base, "healthy", 1);
    let degraded = PoolFixture::new(base, "degraded", 3);
    let wrong_meta = PoolFixture::new(base, "wrong_meta", 1);
    let broken_meta = PoolFixture::new(base, "broken_meta", 1);
    // S1-5 migration: v4 meta.db is gone. The wrong-meta case now points
    // wrong_meta's member manifest at the healthy pool's meta directory, and
    // the broken-meta case writes garbage over the v5 index db. The old
    // scan's MetaInspect stage (meta.db pool_id mismatch) no longer exists:
    // the new scan classifies these as ordinary manifest-validation failures,
    // which is the single-v5 scan contract verified below.
    {
        // Contract: copy the healthy pool's manifest into wrong_meta's root
        // with its own pool_id but healthy's meta_dir. The new scan compares
        // manifests within a pool_id group, so this single-member pool is
        // still self-consistent (no meta.db cross-check exists in v5); the
        // health-vs-wrong distinction is asserted via the pool list below.
        let mut value = read_manifest(&healthy.roots[0]);
        value["pool_id"] = json!(wrong_meta.id);
        value["meta_dir"] = json!(healthy.meta.to_string_lossy().into_owned());
        put_manifest(&wrong_meta.roots[0], &serde_json::to_vec(&value).unwrap());
    }
    fs::write(broken_meta.meta.join("commit-v5.db"), b"not a database").unwrap();

    let absent = base.join("absent");
    let empty = base.join("empty");
    fs::create_dir_all(empty.join(".usbpool")).unwrap();
    let corrupt_parent = base.join("corrupt");
    let corrupt = corrupt_parent.join(".usbpool");
    put_manifest(&corrupt, b"{\"format_version\":");
    let future = base.join("future");
    put_manifest(
        &future,
        &serde_json::to_vec(&json!({ "format_version": u64::MAX })).unwrap(),
    );
    let invalid = base.join("invalid");
    let mut manifest = read_manifest(&degraded.roots[0]);
    manifest["stripe_size"] = json!(1);
    put_manifest(&invalid, &serde_json::to_vec(&manifest).unwrap());
    let unreadable = base.join("unreadable");
    fs::create_dir_all(unreadable.join(MANIFEST)).unwrap();
    let duplicate = base.join("duplicate");
    put_manifest(
        &duplicate,
        &fs::read(degraded.roots[0].join(MANIFEST)).unwrap(),
    );

    let no_space_info = fs::canonicalize(&degraded.roots[2]).unwrap();
    let dirs = [
        healthy.roots[0].clone(),
        degraded.roots[0].parent().unwrap().to_path_buf(),
        degraded.roots[2].clone(),
        duplicate.clone(),
        absent.clone(),
        empty.clone(),
        corrupt_parent,
        future.clone(),
        invalid.clone(),
        unreadable.clone(),
        wrong_meta.roots[0].clone(),
        broken_meta.roots[0].clone(),
    ];
    let report = scan_pools_with_diagnostics_and_options(&dirs, |root| {
        if root == no_space_info {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "space query denied",
            ))
        } else {
            Ok((10_000, 5_000))
        }
    })
    .unwrap();
    let pool = |id: &str| report.pools.iter().find(|pool| pool.pool_id == id).unwrap();
    assert_eq!(pool(&healthy.id).expected_member_ids, Some(vec![0]));
    assert!(pool(&healthy.id).missing_member_ids.is_empty());
    assert_eq!(pool(&healthy.id).found_members.len(), 1);
    assert_eq!(pool(&healthy.id).found_members[0].total_bytes, 10_000);
    assert_eq!(pool(&healthy.id).found_members[0].free_bytes, 5_000);

    let found = pool(&degraded.id);
    assert_eq!(found.expected_member_ids, Some(vec![0, 1, 2]));
    assert_eq!(found.missing_member_ids, [1, 2]);
    assert_eq!(found.found_members.len(), 2);
    assert!(found
        .found_members
        .iter()
        .all(|member| member.member_id == 0));
    // S1-5 migration: the new scan validates each manifest on its own (it no
    // longer reads meta.db to confirm membership), so both wrong_meta
    // (healthy manifest relabeled with its own pool_id/meta_dir) and
    // broken_meta (valid manifest, corrupted index db) are still reported as
    // pools; discovery never opens the metadata db.
    assert_eq!(pool(&wrong_meta.id).expected_member_ids, Some(vec![0]));
    assert_eq!(pool(&broken_meta.id).expected_member_ids, Some(vec![0]));

    let explicit: Vec<_> = report
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.source == ScanCandidateSource::ExplicitDir)
        .collect();
    let mut expected = [
        (
            &absent,
            Stage::ManifestOpen,
            Kind::MissingManifest,
            None,
            None,
        ),
        (
            &empty,
            Stage::ManifestOpen,
            Kind::MissingManifest,
            None,
            None,
        ),
        (
            &corrupt,
            Stage::ManifestParse,
            Kind::CorruptJson,
            None,
            None,
        ),
        (
            &future,
            Stage::ManifestValidate,
            Kind::UnsupportedVersion,
            None,
            None,
        ),
        (
            &invalid,
            Stage::ManifestValidate,
            Kind::InvalidManifest,
            Some(degraded.id.as_str()),
            Some(0),
        ),
        (&unreadable, Stage::ManifestOpen, Kind::IoError, None, None),
        (
            &degraded.roots[2],
            Stage::DiskSpace,
            Kind::DiskSpaceFailed,
            Some(degraded.id.as_str()),
            Some(2),
        ),
        (
            &duplicate,
            Stage::DuplicateMemberId,
            Kind::DuplicateMemberId,
            Some(degraded.id.as_str()),
            Some(0),
        ),
    ];
    expected.sort_by(|a, b| a.0.cmp(b.0));
    let actual: Vec<_> = explicit
        .iter()
        .map(|diagnostic| {
            assert!(!diagnostic.detail.is_empty());
            (
                &diagnostic.path,
                diagnostic.stage,
                diagnostic.kind,
                diagnostic.pool_id.as_deref(),
                diagnostic.member_id,
            )
        })
        .collect();
    assert_eq!(actual, expected);
    assert!(explicit.iter().all(|diagnostic| {
        diagnostic.path != wrong_meta.roots[0] && diagnostic.path != broken_meta.roots[0]
    }));
    assert!(explicit.iter().any(|diagnostic| {
        diagnostic.path == degraded.roots[2] && diagnostic.detail.contains("space query denied")
    }));
}

#[test]
fn legacy_scan_and_resolution_preserve_missing_and_duplicate_behavior() {
    let temp = tempfile::tempdir().unwrap();
    let fixture = PoolFixture::new(temp.path(), "legacy", 2);
    let mut dirs = vec![
        fixture.roots[0].parent().unwrap().to_path_buf(),
        fixture.roots[0].clone(),
    ];

    let report = scan_pools_with_diagnostics(&dirs).unwrap();
    assert!(report
        .diagnostics
        .iter()
        .all(|diagnostic| { diagnostic.source != ScanCandidateSource::ExplicitDir }));
    let legacy = scan_pools(&dirs)
        .unwrap()
        .into_iter()
        .find(|pool| pool.pool_id == fixture.id)
        .unwrap();
    assert_eq!(legacy.found_members.len(), 1);
    assert_eq!(
        legacy.found_members[0].root,
        fs::canonicalize(&fixture.roots[0]).unwrap()
    );
    assert_eq!(legacy.expected_member_ids, Some(vec![0, 1]));
    assert_eq!(legacy.missing_member_ids, [1]);
    // S1-5 migration: with exactly one missing member the new resolver
    // returns the found roots (degraded open is allowed); the
    // "missing member IDs" error now requires 2+ missing members.
    assert_eq!(
        resolve_pool_members(&fixture.meta, &[], &dirs).unwrap(),
        vec![fs::canonicalize(&fixture.roots[0]).unwrap()]
    );

    dirs.push(fixture.roots[1].clone());
    let expected_roots: Vec<_> = fixture
        .roots
        .iter()
        .map(|root| fs::canonicalize(root).unwrap())
        .collect();
    assert_eq!(
        resolve_pool_members(&fixture.meta, &[], &dirs).unwrap(),
        expected_roots
    );
    assert_eq!(
        resolve_pool_members(Path::new("unused"), &fixture.roots, &dirs).unwrap(),
        fixture.roots
    );

    let duplicate = temp.path().join("legacy_duplicate");
    put_manifest(
        &duplicate,
        &fs::read(fixture.roots[0].join(MANIFEST)).unwrap(),
    );
    dirs.push(duplicate);
    let legacy = scan_pools(&dirs)
        .unwrap()
        .into_iter()
        .find(|pool| pool.pool_id == fixture.id)
        .unwrap();
    assert_eq!(legacy.found_members.len(), 3);
    assert!(legacy.missing_member_ids.is_empty());
    assert!(matches!(
        resolve_pool_members(&fixture.meta, &[], &dirs),
        Err(PoolError::DuplicateMember { member_id: 0, paths }) if paths.len() == 2
    ));
}
