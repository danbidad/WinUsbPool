use super::support::Fixture;
use std::fs;
use usbpool_core::{
    resolve_pool_members,
    scan::{scan_pools_with_diagnostics, ScanFailureKind},
    v6::SUPERBLOCK_FILE,
    RaidMode, FORMAT_VERSION_V6,
};

#[test]
fn scan_reports_missing_corrupt_and_duplicate_members_and_resolves_survivors() {
    let fx = Fixture::new(RaidMode::Raid5, 3);
    let absent = fx.temp.path().join("unformatted");
    let corrupt = fx.temp.path().join("corrupt");
    let duplicate = fx.temp.path().join("duplicate");
    for path in [&absent, &corrupt, &duplicate] {
        fs::create_dir(path).unwrap();
    }
    fs::write(corrupt.join(SUPERBLOCK_FILE), b"truncated").unwrap();
    fs::copy(
        fx.roots[0].join(SUPERBLOCK_FILE),
        duplicate.join(SUPERBLOCK_FILE),
    )
    .unwrap();
    let roots = [fx.roots[0].clone(), fx.roots[1].clone()];
    let candidates = [
        roots[0].clone(),
        roots[1].clone(),
        absent.clone(),
        corrupt.clone(),
        duplicate,
    ];
    let report = scan_pools_with_diagnostics(&candidates).unwrap();
    let pool_id = fx.open().metadata().pool_id.clone();
    let pool = report
        .pools
        .iter()
        .find(|entry| entry.pool_id == pool_id)
        .unwrap();
    assert_eq!(pool.format_version, FORMAT_VERSION_V6);
    assert_eq!(pool.missing_member_ids, [2]);
    for kind in [
        ScanFailureKind::MissingManifest,
        ScanFailureKind::UnsupportedVersion,
        ScanFailureKind::DuplicateMemberId,
    ] {
        assert!(
            report.diagnostics.iter().any(|item| item.kind == kind),
            "missing {kind:?}"
        );
    }
    assert_eq!(
        resolve_pool_members(&fx.meta, &[], &roots).unwrap().len(),
        2
    );
}
