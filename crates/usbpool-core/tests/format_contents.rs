use std::fs;
use std::path::PathBuf;

use tempfile::TempDir;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolError, PoolFormat, PoolInitOptions,
    PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;

struct Fixture {
    _temp: TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
    pool_id: String,
    member_manifests: Vec<Vec<u8>>,
}

impl Fixture {
    fn new(format: PoolFormat, cache_mode: CacheMode) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..3)
            .map(|index| temp.path().join(format!("member-{index}")))
            .collect();
        for (index, root) in roots.iter().enumerate() {
            fs::create_dir_all(root).unwrap();
            fs::write(root.join("host-note.txt"), format!("member host data {index}"))
                .unwrap();
        }
        let meta = temp.path().join("metadata");
        let manifest = PoolEngine::init(
            &roots,
            PoolInitOptions {
                format,
                pool_name: "format-contents-contract".into(),
                stripe_size: STRIPE,
                raid_mode: if format == PoolFormat::V5 {
                    RaidMode::Raid5
                } else {
                    RaidMode::Raid0
                },
                cache_mode,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                meta_dir: Some(meta.clone()),
                allow_shared_device_for_test: true,
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        fs::write(meta.join("host-note.txt"), b"external metadata host data").unwrap();
        let member_manifests = roots
            .iter()
            .map(|root| fs::read(root.join("pool.json")).unwrap())
            .collect();

        Self {
            _temp: temp,
            roots,
            meta,
            pool_id: manifest.pool_id,
            member_manifests,
        }
    }

    fn open_options(&self) -> PoolOpenOptions {
        PoolOpenOptions {
            meta_dir_override: Some(self.meta.clone()),
            destage_grace_ms: Some(60_000),
            ..PoolOpenOptions::default()
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(&self.roots, self.open_options()).unwrap()
    }

    fn open_with_meta(&self, meta: PathBuf) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                meta_dir_override: Some(meta),
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap()
    }

    fn assert_pool_and_host_files_preserved(&self) {
        for (index, (root, manifest)) in self
            .roots
            .iter()
            .zip(&self.member_manifests)
            .enumerate()
        {
            assert_eq!(fs::read(root.join("pool.json")).unwrap(), *manifest);
            assert_eq!(
                fs::read(root.join("host-note.txt")).unwrap(),
                format!("member host data {index}").as_bytes()
            );
        }
        assert_eq!(
            fs::read(self.meta.join("host-note.txt")).unwrap(),
            b"external metadata host data"
        );
    }
}

fn payload(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|index| seed.wrapping_add((index * 37) as u8).rotate_left((index % 8) as u32))
        .collect()
}

fn write(pool: &PoolEngine, id: u64, expected: &[u8]) {
    assert_eq!(pool.write_at(id, 0, expected).unwrap(), expected.len());
}

fn assert_read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(actual, expected);
}

fn populate_nested(pool: &PoolEngine, empty_files: usize) -> (u64, u64, u64) {
    pool.create_dir("outer", 0).unwrap();
    pool.create_dir("outer/middle", 0).unwrap();
    pool.create_dir("outer/middle/inner", 0).unwrap();

    let first = pool
        .create_file("outer/middle/inner/first.bin", 0)
        .unwrap();
    let first_bytes = payload(0x31, 2 * STRIPE + 29);
    write(pool, first.id, &first_bytes);

    let second = pool
        .create_file("outer/middle/inner/second.bin", 0)
        .unwrap();
    let second_bytes = payload(0xa2, STRIPE + 71);
    write(pool, second.id, &second_bytes);

    let mut last_id = second.id;
    for index in 0..empty_files {
        last_id = pool
            .create_file(
                &format!("outer/middle/inner/empty-{index:04}.bin"),
                0,
            )
            .unwrap()
            .id;
    }

    (first.id, last_id, second.id)
}

// Contract from the format_contents request: v4 must delete a deep tree through
// its batched-delete path, preserve member registration/configuration and host
// files, then reopen an empty pool that can reuse the same names safely.
#[test]
fn v4_format_batches_nested_deletes_and_preserves_pool_and_host_state() {
    let fixture = Fixture::new(PoolFormat::V4, CacheMode::WriteBack);
    let pool = fixture.open();
    let (first_id, last_id, second_id) = populate_nested(&pool, 130);
    let first_bytes = payload(0x31, 2 * STRIPE + 29);
    let second_bytes = payload(0xa2, STRIPE + 71);
    assert_read(&pool, first_id, &first_bytes);
    assert_read(&pool, second_id, &second_bytes);
    pool.shutdown().unwrap();

    PoolEngine::format_contents(&fixture.roots, &fixture.pool_id, fixture.open_options()).unwrap();
    fixture.assert_pool_and_host_files_preserved();

    let pool = fixture.open();
    assert_eq!(pool.manifest().pool_id, fixture.pool_id);
    assert_eq!(pool.manifest().pool_name, "format-contents-contract");
    assert_eq!(pool.manifest().format_version, 4);
    assert!(pool.list_dir("").unwrap().is_empty());
    assert!(matches!(pool.stat_id(first_id), Err(PoolError::NotFound)));
    assert!(matches!(pool.stat_id(second_id), Err(PoolError::NotFound)));
    assert!(matches!(pool.stat_id(last_id), Err(PoolError::NotFound)));

    pool.create_dir("outer", 0).unwrap();
    pool.create_dir("outer/middle", 0).unwrap();
    pool.create_dir("outer/middle/inner", 0).unwrap();
    let reused = pool
        .create_file("outer/middle/inner/first.bin", 0)
        .unwrap();
    assert!(reused.id > last_id);
    let replacement = payload(0xe7, 3 * STRIPE + 11);
    write(&pool, reused.id, &replacement);
    pool.shutdown().unwrap();

    let reopened = fixture.open();
    assert_read(&reopened, reused.id, &replacement);
    assert!(matches!(reopened.stat_id(first_id), Err(PoolError::NotFound)));
    reopened.shutdown().unwrap();
    fixture.assert_pool_and_host_files_preserved();
}

// Contract from the format_contents request and the v5 DELETE-only replay
// change: deleting more than one commit batch must leave no tree or data-group
// references after replay, preserve the maximum node ID, and allow safe reuse.
#[test]
fn v5_format_replays_batched_delete_only_commits_and_preserves_remaining_data_consistency() {
    // Three directories, two data files, and these entries exceed the 1024-op
    // delete commit bound, so replay must apply more than one DELETE-only commit.
    let fixture = Fixture::new(PoolFormat::V5, CacheMode::WriteThrough);
    let pool = fixture.open();
    let (first_id, last_id, second_id) = populate_nested(&pool, 1020);
    let first_bytes = payload(0x31, 2 * STRIPE + 29);
    let second_bytes = payload(0xa2, STRIPE + 71);
    assert_read(&pool, first_id, &first_bytes);
    assert_read(&pool, second_id, &second_bytes);
    pool.shutdown().unwrap();

    PoolEngine::format_contents(&fixture.roots, &fixture.pool_id, fixture.open_options()).unwrap();
    fixture.assert_pool_and_host_files_preserved();

    // An empty local index forces replay to rebuild the formatted view from the
    // durable v5 logs instead of accepting stale local namespace rows.
    let replay_meta = fixture._temp.path().join("replayed-metadata");
    let pool = fixture.open_with_meta(replay_meta.clone());
    assert_eq!(pool.manifest().pool_id, fixture.pool_id);
    assert_eq!(pool.manifest().pool_name, "format-contents-contract");
    assert_eq!(pool.manifest().format_version, 5);
    assert!(pool.list_dir("").unwrap().is_empty());
    assert!(matches!(pool.stat_id(first_id), Err(PoolError::NotFound)));
    assert!(matches!(pool.stat_id(second_id), Err(PoolError::NotFound)));
    assert!(matches!(pool.stat_id(last_id), Err(PoolError::NotFound)));
    let report = pool.v5_report(true).unwrap();
    assert_eq!(report.status, usbpool_core::commit_v5::RecoveryStatus::Complete);
    assert_eq!(report.lost_bytes, 0);
    assert!(report.inconsistent_parity.is_empty());
    assert_eq!(report.verification_state, usbpool_core::commit_v5::VerificationState::Verified);

    pool.create_dir("outer", 0).unwrap();
    pool.create_dir("outer/middle", 0).unwrap();
    pool.create_dir("outer/middle/inner", 0).unwrap();
    let reused = pool
        .create_file("outer/middle/inner/first.bin", 0)
        .unwrap();
    assert!(reused.id > last_id);
    let replacement = payload(0x5c, STRIPE + 113);
    write(&pool, reused.id, &replacement);
    pool.shutdown().unwrap();

    let reopened = fixture.open_with_meta(replay_meta);
    assert_read(&reopened, reused.id, &replacement);
    assert!(matches!(reopened.stat_id(first_id), Err(PoolError::NotFound)));
    let final_report = reopened.v5_report(true).unwrap();
    assert_eq!(final_report.status, usbpool_core::commit_v5::RecoveryStatus::Complete);
    assert_eq!(final_report.lost_bytes, 0);
    assert!(final_report.inconsistent_parity.is_empty());
    reopened.shutdown().unwrap();
    fixture.assert_pool_and_host_files_preserved();
}

// Contract from the format_contents request: an expected ID from another pool
// must reject the operation before it removes any logical entry or backing data.
#[test]
fn format_rejects_another_pools_id_without_deleting_contents() {
    for format in [PoolFormat::V4, PoolFormat::V5] {
        let selected = Fixture::new(format, CacheMode::WriteThrough);
        let other = Fixture::new(format, CacheMode::WriteThrough);
        let pool = selected.open();
        let file = pool.create_file("must-survive.bin", 0).unwrap();
        let expected = payload(0x82, STRIPE + 23);
        write(&pool, file.id, &expected);
        pool.shutdown().unwrap();

        let result = PoolEngine::format_contents(
            &selected.roots,
            &other.pool_id,
            selected.open_options(),
        );
        assert!(matches!(result, Err(PoolError::MemberMismatch(_))));
        selected.assert_pool_and_host_files_preserved();

        let pool = selected.open();
        assert_eq!(pool.list_dir("").unwrap().len(), 1);
        assert_eq!(pool.stat_path("must-survive.bin").unwrap().id, file.id);
        assert_read(&pool, file.id, &expected);
        pool.shutdown().unwrap();
    }
}
