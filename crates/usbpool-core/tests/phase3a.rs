use std::collections::BTreeMap;
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use tempfile::TempDir;
use usbpool_core::meta_backup::backup_meta_online_to_members;
use usbpool_core::placement::{CapacityPlacement, MemberPlacementHint};
use usbpool_core::{
    rebuild_meta_from_members, AutoTierConfig, CacheMode, CompressionCodec, MemberTarget,
    PoolEngine, PoolInitOptions, PoolOpenOptions, ShutdownOptions,
};

const STRIPE: usize = 4096;

struct Fixture {
    dir: TempDir,
    roots: Vec<PathBuf>,
    meta: PathBuf,
}

impl Fixture {
    fn new(members: usize, cache_mode: CacheMode) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = (0..members)
            .map(|index| dir.path().join(format!("member{index}")))
            .collect::<Vec<_>>();
        let meta = dir.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                reserve_percent: 0,
                payload_mask: false,
                cache_mode,
                compression: CompressionCodec::None,
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..AutoTierConfig::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, roots, meta }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(0),
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn member_roots(&self) -> Vec<(u32, PathBuf)> {
        self.roots
            .iter()
            .enumerate()
            .map(|(id, root)| (id as u32, root.clone()))
            .collect()
    }
}

fn until(mut condition: impl FnMut() -> bool, message: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "{message}");
        thread::sleep(Duration::from_millis(10));
    }
}

fn snapshot_generation(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("meta_")?.strip_suffix(".db.zst")?;
    (hex.len() == 16)
        .then(|| u64::from_str_radix(hex, 16).ok())
        .flatten()
}

fn delta_generations(name: &str) -> Option<(u64, u64)> {
    let body = name.strip_prefix("delta_")?.strip_suffix(".jsonl.zst")?;
    let (base, end) = body.split_once('_')?;
    if base.len() != 16 || end.len() != 16 {
        return None;
    }
    Some((
        u64::from_str_radix(base, 16).ok()?,
        u64::from_str_radix(end, 16).ok()?,
    ))
}

fn snapshot_generations(root: &Path) -> Vec<u64> {
    let dir = root.join("meta_backups");
    if !dir.exists() {
        return Vec::new();
    }
    let mut generations = fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            if !entry.file_type().ok()?.is_file() {
                return None;
            }
            let name = entry.file_name();
            snapshot_generation(name.to_str()?)
        })
        .collect::<Vec<_>>();
    generations.sort_unstable();
    generations
}

fn delta_path(root: &Path, base: u64) -> Option<(u64, PathBuf)> {
    let dir = root.join("meta_backups");
    let mut latest = None;
    for entry in fs::read_dir(dir).ok()? {
        let entry = entry.ok()?;
        let file_type = entry.file_type().ok()?;
        if !file_type.is_file() {
            continue;
        }
        if let Some((_, end)) = entry
            .file_name()
            .to_str()
            .and_then(delta_generations)
            .filter(|(file_base, _)| *file_base == base)
        {
            if latest
                .as_ref()
                .is_none_or(|(latest_end, _)| end > *latest_end)
            {
                latest = Some((end, entry.path()));
            }
        }
    }
    latest
}

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251 + 1) as u8).collect()
}

#[test]
fn placement_feedback_prefers_faster_and_less_queued_members_at_equal_capacity() {
    let free = 64 * 1024;
    let mut by_latency = CapacityPlacement::new(1, &[(0, free), (1, free)]);
    by_latency.update_feedback(&[
        MemberPlacementHint {
            member_id: 0,
            usable_free_bytes: free,
            write_latency_ewma_us: 100,
            write_throughput_ewma_bps: 0,
            pending_ops: 0,
            hub_group: None,
        },
        MemberPlacementHint {
            member_id: 1,
            usable_free_bytes: free,
            write_latency_ewma_us: 300,
            write_throughput_ewma_bps: 0,
            pending_ops: 0,
            hub_group: None,
        },
    ]);
    let mut latency_counts = [0; 2];
    for _ in 0..64 {
        latency_counts[by_latency.place(1).unwrap() as usize] += 1;
    }
    assert!(
        latency_counts[0] > latency_counts[1],
        "equal-capacity members with 100us vs 300us latency were placed {latency_counts:?}"
    );

    let mut by_queue = CapacityPlacement::new(1, &[(0, free), (1, free)]);
    by_queue.update_feedback(&[
        MemberPlacementHint {
            member_id: 0,
            usable_free_bytes: free,
            write_latency_ewma_us: 100,
            write_throughput_ewma_bps: 0,
            pending_ops: 0,
            hub_group: None,
        },
        MemberPlacementHint {
            member_id: 1,
            usable_free_bytes: free,
            write_latency_ewma_us: 100,
            write_throughput_ewma_bps: 0,
            pending_ops: 5,
            hub_group: None,
        },
    ]);
    let mut queue_counts = [0; 2];
    for _ in 0..64 {
        queue_counts[by_queue.place(1).unwrap() as usize] += 1;
    }
    assert!(
        queue_counts[0] > queue_counts[1],
        "equal-capacity members with 0 vs 5 pending operations were placed {queue_counts:?}"
    );
}

#[test]
fn hub_avoidance_alternates_2_plus_1_members_and_falls_back_when_needed() {
    let mut placement = CapacityPlacement::new(1, &[(0, 1000), (1, 1000), (2, 1000)]);
    placement.update_feedback(&[
        MemberPlacementHint {
            member_id: 0,
            usable_free_bytes: 1000,
            hub_group: Some(7),
            ..Default::default()
        },
        MemberPlacementHint {
            member_id: 1,
            usable_free_bytes: 1000,
            hub_group: Some(7),
            ..Default::default()
        },
        MemberPlacementHint {
            member_id: 2,
            usable_free_bytes: 1000,
            hub_group: Some(9),
            ..Default::default()
        },
    ]);
    let mut previous_hub = None;
    let mut hubs = Vec::new();
    for _ in 0..8 {
        let member = placement.place_with_avoid_hub(1, previous_hub).unwrap();
        let hub = if member == 2 { 9 } else { 7 };
        hubs.push(hub);
        previous_hub = Some(hub);
    }
    assert!(
        hubs.windows(2).all(|pair| pair[0] != pair[1]),
        "adjacent stripes reused a hub: {hubs:?}"
    );

    let mut one_hub = CapacityPlacement::new(1, &[(4, 100)]);
    one_hub.update_feedback(&[MemberPlacementHint {
        member_id: 4,
        usable_free_bytes: 100,
        hub_group: Some(7),
        ..Default::default()
    }]);
    assert_eq!(one_hub.place_with_avoid_hub(1, Some(7)).unwrap(), 4);
}

#[test]
fn pool_hub_groups_are_used_for_adjacent_stripe_placement() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough);
    let pool = fixture.open();
    pool.set_member_hub_groups(BTreeMap::from([(0, 7), (1, 7), (2, 9)]));
    let file = pool.create_file("adjacent.bin", 0).unwrap();
    let data = payload(STRIPE * 8);
    assert_eq!(pool.write_at(file.id, 0, &data).unwrap(), data.len());
    pool.flush_file(file.id).unwrap();

    let db = Connection::open(fixture.meta.join("meta.db")).unwrap();
    let mut statement = db
        .prepare(
            "SELECT stripe_idx, disk_idx FROM stripe_map
             WHERE file_id = ?1 AND stored_len > 0 ORDER BY stripe_idx",
        )
        .unwrap();
    let placements = statement
        .query_map([file.id], |row| {
            Ok((row.get::<_, u64>(0)?, row.get::<_, u32>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(placements.len(), 8);
    let stripe_hubs = placements
        .iter()
        .map(|(_, member)| match member {
            0 | 1 => 7,
            2 => 9,
            other => panic!("unexpected member ID {other}"),
        })
        .collect::<Vec<_>>();
    assert!(stripe_hubs.contains(&7) && stripe_hubs.contains(&9));
    assert!(
        stripe_hubs.windows(2).all(|pair| pair[0] != pair[1]),
        "PoolEngine did not separate adjacent stripes across hubs: {stripe_hubs:?}"
    );
    drop(statement);
    drop(db);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn online_snapshots_are_valid_on_two_members_and_rotate_to_two_generations() {
    let fixture = Fixture::new(2, CacheMode::WriteThrough);
    let pool = fixture.open();
    let roots = fixture.member_roots();
    let mut generations = Vec::new();
    for index in 0..3 {
        let name = format!("snapshot-{index}");
        let file = pool.create_file(&name, 0).unwrap();
        let generation = backup_meta_online_to_members(&fixture.meta, &roots, None)
            .unwrap()
            .expect("both active members have space for the snapshot");
        assert!(generations
            .last()
            .is_none_or(|previous| generation > *previous));
        generations.push(generation);

        for (member_index, (_, root)) in roots.iter().enumerate() {
            let backup = root
                .join("meta_backups")
                .join(format!("meta_{generation:016x}.db.zst"));
            assert!(
                backup.is_file(),
                "missing snapshot on member {member_index}"
            );
            let db_copy = fixture
                .dir
                .path()
                .join(format!("snapshot-{member_index}-{generation:016x}.db"));
            let decoded = zstd::stream::decode_all(Cursor::new(fs::read(backup).unwrap()))
                .expect("snapshot should be a valid zstd stream");
            fs::write(&db_copy, decoded).unwrap();
            let db = Connection::open_with_flags(&db_copy, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .expect("online backup should be a valid SQLite database");
            let copied_generation: u64 = db
                .query_row(
                    "SELECT generation FROM meta_state WHERE id = 1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let copied_name: String = db
                .query_row("SELECT name FROM nodes WHERE id = ?1", [file.id], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(copied_generation, generation);
            assert_eq!(copied_name, name);
        }
    }
    for root in &fixture.roots {
        let saved = snapshot_generations(root);
        assert_eq!(saved, generations[1..], "snapshot rotation on {root:?}");
    }
    assert_eq!(
        backup_meta_online_to_members(&fixture.meta, &[], None).unwrap(),
        None
    );
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn cumulative_delta_restores_post_snapshot_tree_and_file_data() {
    let fixture = Fixture::new(2, CacheMode::WriteThrough);
    let pool = fixture.open();
    pool.create_dir("target", 0).unwrap();
    let keep = pool.create_file("keep.bin", 0).unwrap();
    let keep_data = payload(STRIPE * 2);
    pool.write_at(keep.id, 0, &keep_data).unwrap();
    pool.flush_file(keep.id).unwrap();
    let rename_me = pool.create_file("rename-me", 0).unwrap();
    let replace_me = pool.create_file("replace-me", 0).unwrap();
    let replace_target = pool.create_file("replace-target", 0).unwrap();
    let delete_me = pool.create_file("delete-me", 0).unwrap();
    pool.drain_cache().unwrap();

    pool.set_metadata_backup_intervals(Duration::from_millis(25), Duration::from_millis(10));
    until(
        || {
            fixture
                .roots
                .iter()
                .all(|root| !snapshot_generations(root).is_empty())
        },
        "periodic snapshot was not published to both active members",
    );
    let base = snapshot_generations(&fixture.roots[0])
        .into_iter()
        .max()
        .unwrap();
    assert!(fixture
        .roots
        .iter()
        .all(|root| snapshot_generations(root).contains(&base)));
    pool.set_metadata_backup_intervals(Duration::from_secs(3600), Duration::from_millis(10));

    let empty = pool.create_dir("empty-after-snapshot", 0).unwrap();
    pool.rename("rename-me", "renamed", false).unwrap();
    pool.rename("replace-me", "replace-target", true).unwrap();
    pool.delete_path("delete-me").unwrap();
    let updated_keep = pool
        .set_file_times_and_attrs(keep.id, Some(0x20), None, None, None)
        .unwrap();
    assert_eq!(updated_keep.attributes, 0x20);

    let expected_end: u64 = Connection::open(fixture.meta.join("meta.db"))
        .unwrap()
        .query_row(
            "SELECT max(generation) FROM meta_delta WHERE generation > ?1",
            [base],
            |row| row.get::<_, Option<u64>>(0),
        )
        .unwrap()
        .expect("post-snapshot operations should be journaled");
    until(
        || {
            fixture
                .roots
                .iter()
                .all(|root| delta_path(root, base).is_some_and(|(end, _)| end >= expected_end))
        },
        "cumulative metadata delta did not reach the final changed generation",
    );
    let delta_paths = fixture
        .roots
        .iter()
        .map(|root| delta_path(root, base).unwrap())
        .collect::<Vec<_>>();
    assert!(delta_paths.iter().all(|(end, _)| *end == expected_end));
    assert!(delta_paths
        .windows(2)
        .all(|pair| fs::read(&pair[0].1).unwrap() == fs::read(&pair[1].1).unwrap()));

    let records = zstd::stream::decode_all(Cursor::new(fs::read(&delta_paths[0].1).unwrap()))
        .unwrap()
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    let has_record = |op: &str, id: u64| {
        records.iter().any(|record| {
            record.get("op").and_then(|value| value.as_str()) == Some(op)
                && record.get("file_id").and_then(|value| value.as_u64()) == Some(id)
        })
    };
    assert!(has_record("Create", empty.id));
    assert!(has_record("Rename", rename_me.id));
    assert!(has_record("Rename", replace_me.id));
    assert!(has_record("Delete", replace_target.id));
    assert!(has_record("Delete", delete_me.id));
    assert!(has_record("SetAttrs", keep.id));

    let shutdown = pool
        .shutdown_with_options(ShutdownOptions {
            drain: false,
            require_usb_backup: false,
        })
        .unwrap();
    assert_eq!(shutdown.snapshot_replicas, 2);
    assert_eq!(shutdown.delta_replicas, 2);
    assert_eq!(shutdown.backup_generation, Some(expected_end));
    assert!(shutdown.member_errors.is_empty());
    fs::remove_file(fixture.meta.join("meta.db")).unwrap();
    let report = rebuild_meta_from_members(&fixture.roots, &fixture.meta, false).unwrap();
    assert_eq!(report.used_backup_gen, Some(base));

    let restored = fixture.open();
    let restored_keep = restored.stat_path("keep.bin").unwrap();
    assert_eq!(restored_keep.id, keep.id);
    assert_eq!(restored_keep.attributes, 0x20);
    let mut actual = vec![0; keep_data.len()];
    assert_eq!(
        restored.read_at(restored_keep.id, 0, &mut actual).unwrap(),
        keep_data.len()
    );
    assert_eq!(actual, keep_data);
    let restored_empty = restored.stat_path("empty-after-snapshot").unwrap();
    assert_eq!(restored_empty.id, empty.id);
    assert!(restored
        .list_dir_by_id(restored_empty.id)
        .unwrap()
        .is_empty());
    assert_eq!(restored.stat_path("renamed").unwrap().id, rename_me.id);
    assert_eq!(
        restored.stat_path("replace-target").unwrap().id,
        replace_me.id
    );
    assert!(restored.stat_path("replace-me").is_err());
    assert!(restored.stat_path("delete-me").is_err());
    assert!(restored.stat_id(replace_target.id).is_err());
    restored.shutdown_with_mode(false).unwrap();
}

#[test]
fn corrupt_and_missing_snapshot_are_recreated_from_local_metadata() {
    let fixture = Fixture::new(2, CacheMode::WriteThrough);
    let pool = fixture.open();
    let folder = pool.create_dir("folder", 0).unwrap();
    pool.shutdown().unwrap();
    let generation = snapshot_generations(&fixture.roots[0])[0];
    let paths = fixture
        .roots
        .iter()
        .map(|root| {
            root.join("meta_backups")
                .join(format!("meta_{generation:016x}.db.zst"))
        })
        .collect::<Vec<_>>();
    let mut damaged = fs::read(&paths[0]).unwrap();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x80;
    fs::write(&paths[0], &damaged).unwrap();
    fs::remove_file(&paths[1]).unwrap();

    let pool = fixture.open();
    assert_eq!(pool.stats().metadata_backup_replicas, 0);
    let report = pool
        .shutdown_with_options(ShutdownOptions {
            drain: false,
            require_usb_backup: false,
        })
        .unwrap();
    assert_eq!(report.snapshot_replicas, 2);
    assert!(report.portable_ready);
    assert_ne!(fs::read(&paths[1]).unwrap(), damaged);

    let destination = fixture.dir.path().join("restored-snapshot");
    let rebuilt = rebuild_meta_from_members(&fixture.roots[1..], &destination, false).unwrap();
    assert_eq!(rebuilt.used_backup_gen, Some(generation));
    let restored = PoolEngine::open_with_options(
        &fixture.roots[1..],
        PoolOpenOptions {
            meta_dir_override: Some(destination),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(restored.stat_path("folder").unwrap().id, folder.id);
    restored.shutdown().unwrap();
}

#[test]
fn legacy_snapshot_with_a_mismatched_filename_generation_is_rejected() {
    let fixture = Fixture::new(2, CacheMode::WriteThrough);
    let pool = fixture.open();
    pool.create_dir("saved", 0).unwrap();
    pool.shutdown().unwrap();
    let generation = snapshot_generations(&fixture.roots[0])[0];
    let dir = fixture.roots[0].join("meta_backups");
    fs::rename(
        dir.join(format!("meta_{generation:016x}.db.zst")),
        dir.join(format!("meta_{:016x}.db.zst", generation + 100)),
    )
    .unwrap();
    let rebuilt =
        rebuild_meta_from_members(&fixture.roots, &fixture.dir.path().join("restored"), false)
            .unwrap();
    assert_eq!(rebuilt.skipped_corrupt, 1);
    assert_eq!(rebuilt.used_backup_gen, Some(generation));
    let pool = fixture.open();
    assert_eq!(pool.stats().metadata_backup_replicas, 1);
    pool.shutdown().unwrap();
}

#[test]
fn consecutive_retirements_preserve_files_and_resume_partial_backup() {
    let fixture = Fixture::new(3, CacheMode::WriteThrough);
    let pool = fixture.open();
    let folder = pool.create_dir("folder", 0).unwrap().id;
    let empty = pool.create_file("folder/empty", 0).unwrap().id;
    let zeros = pool.create_file("zeros", 0).unwrap().id;
    pool.set_file_size(zeros, (3 * STRIPE) as u64).unwrap();
    let data = pool.create_file("data", 0).unwrap().id;
    let payload = vec![77; STRIPE];
    pool.write_at(data, 0, &payload).unwrap();
    pool.shutdown().unwrap();

    let blocked = fixture.roots[2].join("meta_backups");
    assert!(!blocked.exists());
    fs::write(&blocked, b"blocked").unwrap();
    let remove =
        || PoolEngine::remove_member(&fixture.meta, &fixture.roots, MemberTarget::Id(0), |_| {});
    assert!(remove().is_err());
    assert!(fixture.roots[0].join("data").is_dir());
    assert!(fixture.roots[0].join("meta_backups").is_dir());
    let (backup_gen, verified): (u64, String) = Connection::open(fixture.meta.join("meta.db"))
        .unwrap()
        .query_row(
            "SELECT backup_gen, backup_verified_members FROM pending_remove WHERE member_id = 0",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(verified, "[1]");
    let saved = fixture.roots[1]
        .join("meta_backups")
        .join(format!("meta_{backup_gen:016x}.db.zst"));
    let untouched = fs::read(&saved).unwrap();
    fs::remove_file(blocked).unwrap();
    remove().unwrap();
    assert_eq!(fs::read(saved).unwrap(), untouched);
    assert!(!fixture.roots[0].join("data").exists());
    PoolEngine::remove_member(
        &fixture.meta,
        &fixture.roots[1..],
        MemberTarget::Id(1),
        |_| {},
    )
    .unwrap();

    let destination = fixture.dir.path().join("restored-retire");
    let rebuilt = rebuild_meta_from_members(&fixture.roots[2..], &destination, false).unwrap();
    assert!(rebuilt.used_backup_gen.unwrap() > backup_gen);
    let restored = PoolEngine::open_with_options(
        &fixture.roots[2..],
        PoolOpenOptions {
            meta_dir_override: Some(destination),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(restored.stat_path("folder").unwrap().id, folder);
    for (path, id, expected) in [
        ("folder/empty", empty, vec![]),
        ("zeros", zeros, vec![0; 3 * STRIPE]),
        ("data", data, payload),
    ] {
        let entry = restored.stat_path(path).unwrap();
        assert_eq!(entry.id, id);
        assert_eq!(entry.size, expected.len() as u64);
        let mut actual = vec![0xff; expected.len() + 1];
        assert_eq!(
            restored.read_at(id, 0, &mut actual).unwrap(),
            expected.len()
        );
        assert_eq!(actual[..expected.len()], expected);
    }
    restored.shutdown().unwrap();
}

#[test]
fn shutdown_reports_partial_and_total_backup_failure_and_clears_warning() {
    let fixture = Fixture::new(2, CacheMode::WriteThrough);
    let blocked = fixture
        .roots
        .iter()
        .map(|root| root.join("meta_backups"))
        .collect::<Vec<_>>();
    for path in &blocked {
        fs::write(path, b"blocked").unwrap();
    }
    let pool = fixture.open();
    pool.create_dir("latest", 0).unwrap();
    let report = pool
        .shutdown_with_options(ShutdownOptions::default())
        .unwrap();
    assert!(report.local_synced);
    assert!(!report.portable_ready);
    assert_eq!(report.backup_generation, None);
    assert_eq!(report.snapshot_replicas, 0);
    assert_eq!(report.delta_replicas, 0);
    assert_eq!(
        report
            .member_errors
            .iter()
            .map(|error| error.member_id)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(report
        .member_errors
        .iter()
        .all(|error| !error.reason.is_empty()));
    assert!(pool.stats().last_stats_error.is_some());

    let options = ShutdownOptions {
        drain: false,
        require_usb_backup: true,
    };
    let pool = fixture.open();
    assert!(pool.shutdown_with_options(options).is_err());
    assert!(pool.stats().last_stats_error.is_some());

    fs::remove_file(&blocked[0]).unwrap();
    let pool = fixture.open();
    let report = pool.shutdown_with_options(options).unwrap();
    assert!(report.local_synced && report.portable_ready);
    assert!(report.backup_generation.is_some());
    assert_eq!(report.snapshot_replicas, 1);
    assert_eq!(report.member_errors.len(), 1);
    assert_eq!(report.member_errors[0].member_id, 1);
    assert!(pool.stats().last_stats_error.is_some());

    let pool = fixture.open();
    assert!(pool.stats().last_stats_error.is_some());
    fs::remove_file(&blocked[1]).unwrap();
    pool.set_metadata_backup_intervals(Duration::from_millis(15), Duration::from_millis(15));
    until(
        || pool.stats().metadata_backup_replicas == 2,
        "missing member backup was not retried",
    );
    assert!(pool.stats().last_stats_error.is_none());
    let report = pool.shutdown_with_options(options).unwrap();
    assert!(report.portable_ready);
    assert!(report.member_errors.is_empty());
}
