use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::meta_backup::backup_meta_online_to_members;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, MemberTarget, PoolEngine,
    PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;
const FRAME_HEADER: usize = 44;

struct Fixture {
    dir: TempDir,
    meta: PathBuf,
    roots: Vec<PathBuf>,
}

impl Fixture {
    fn new(member_count: usize, raid_mode: RaidMode) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = (0..member_count)
            .map(|id| dir.path().join(format!("member{id}")))
            .collect::<Vec<_>>();
        let meta = dir.path().join("metadata");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                raid_mode,
                allow_shared_device_for_test: true,
                reserve_percent: 0,
                compression: CompressionCodec::None,
                payload_mask: false,
                cache_mode: CacheMode::WriteThrough,
                auto_tier: usbpool_core::AutoTierConfig {
                    enabled: false,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, meta, roots }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(10),
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn backup(&self) -> u64 {
        let members = self
            .roots
            .iter()
            .enumerate()
            .map(|(id, root)| (id as u32, root.clone()))
            .collect::<Vec<_>>();
        backup_meta_online_to_members(&self.meta, &members, None)
            .unwrap()
            .expect("the fixture members have space for a metadata backup")
    }

    fn discard_backups(&self) {
        for root in &self.roots {
            let backups = root.join("meta_backups");
            if backups.exists() {
                fs::remove_dir_all(backups).unwrap();
            }
        }
    }

    fn keep_only_backup(&self, generation: u64) {
        let keep = format!("meta_{generation:016x}.db.zst");
        for root in &self.roots {
            let backups = root.join("meta_backups");
            if !backups.exists() {
                continue;
            }
            for entry in fs::read_dir(backups).unwrap() {
                let path = entry.unwrap().path();
                if path.file_name().and_then(|name| name.to_str()) != Some(&keep) {
                    fs::remove_file(path).unwrap();
                }
            }
        }
    }
}

fn stripe_data(count: usize) -> Vec<u8> {
    (0..count)
        .flat_map(|idx| std::iter::repeat(((idx * 37 + 11) % 251 + 1) as u8).take(STRIPE))
        .collect()
}

fn write_file(pool: &PoolEngine, path: &str, data: &[u8]) -> u64 {
    let file = pool.create_file(path, 0).unwrap();
    assert_eq!(pool.write_at(file.id, 0, data).unwrap(), data.len());
    pool.flush_file(file.id).unwrap();
    pool.drain_cache().unwrap();
    file.id
}

fn assert_file(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let file = pool.stat_id(id).unwrap();
    assert_eq!(file.size, expected.len() as u64);
    let mut actual = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert_eq!(actual, expected);
}

fn current_extent(meta: &Path, file_id: u64, stripe_idx: u64) -> (usize, u64, usize, u8) {
    let db = Connection::open(meta.join("meta.db")).unwrap();
    db.query_row(
        "SELECT disk_idx, disk_offset, stored_len, codec FROM stripe_map
         WHERE file_id = ?1 AND stripe_idx = ?2",
        (file_id, stripe_idx),
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )
    .unwrap()
}

fn frame_generation(root: &Path, file_id: u64, stripe_idx: u64, payload_offset: u64) -> u64 {
    let bytes = fs::read(shard_path(root, file_id)).unwrap();
    let header_start = payload_offset as usize - FRAME_HEADER;
    let header = &bytes[header_start..header_start + FRAME_HEADER];
    assert!(&header[..8] == b"USBSTRP1" || (&header[..2] == b"U3" && header[8] == 3));
    assert_eq!(
        u64::from_le_bytes(header[12..20].try_into().unwrap()),
        file_id
    );
    assert_eq!(
        u64::from_le_bytes(header[20..28].try_into().unwrap()),
        stripe_idx
    );
    u64::from_le_bytes(header[28..36].try_into().unwrap())
}

fn shard_frame_count(root: &Path, file_id: u64) -> usize {
    let path = shard_path(root, file_id);
    if !path.exists() {
        return 0;
    }
    let bytes = fs::read(path).unwrap();
    let mut offset = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let mut count = 0;
    while offset < bytes.len() {
        assert!(offset + FRAME_HEADER <= bytes.len());
        let magic = &bytes[offset..offset + 8];
        assert!(magic == b"USBSTRP1" || (magic.starts_with(b"U3") && bytes[offset + 8] == 3));
        let len = u32::from_le_bytes(bytes[offset + 36..offset + 40].try_into().unwrap()) as usize;
        offset += FRAME_HEADER + len;
        count += 1;
    }
    count
}

#[test]
fn offline_member_removal_rebuilds_from_a_pre_move_backup_without_lost_bytes() {
    // M-01(a): after a snapshot, offline removal must publish new searchable generations
    // for moved live RAID0 frames. Rebuild must find the full payload after source cleanup.
    let mut fixture = Fixture::new(2, RaidMode::Raid0);
    let data = stripe_data(24);
    let pool = fixture.open();
    let id = write_file(&pool, "removed-member.bin", &data);
    let backup_gen = fixture.backup();
    pool.shutdown_with_mode(false).unwrap();

    let removed =
        PoolEngine::remove_member(&fixture.meta, &fixture.roots, MemberTarget::Id(0), |_| {})
            .unwrap();
    assert!(
        removed.moved_stripes > 0,
        "the removed member held file data"
    );
    fixture.roots.remove(0);
    // Exercise the moved frames using the pre-move index even though removal now publishes a newer snapshot.
    fixture.keep_only_backup(backup_gen);

    fs::remove_file(fixture.meta.join("meta.db")).unwrap();
    let rebuilt_meta = fixture.dir.path().join("rebuilt-meta");
    let report = rebuild_meta_from_members(&fixture.roots, &rebuilt_meta, false).unwrap();
    assert_eq!(report.used_backup_gen, Some(backup_gen));
    assert_eq!(report.lost_bytes, 0);
    assert!(report.lost_ranges.is_empty());

    let rebuilt = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt_meta),
            ..Default::default()
        },
    )
    .unwrap();
    assert_file(&rebuilt, id, &data);
    rebuilt.shutdown_with_mode(false).unwrap();
}

#[test]
fn a_pre_backup_superseded_frame_cannot_replace_a_missing_latest_member() {
    // M-01(b): a backup records the current write generation. If the latest extent's
    // member is missing, an older physical frame on a surviving member is stale and must
    // be reported lost instead of reviving superseded file contents.
    let fixture = Fixture::new(2, RaidMode::Raid0);
    let old_data = stripe_data(16);
    let latest_data = vec![0xd4; STRIPE];
    let pool = fixture.open();
    let id = write_file(&pool, "superseded.bin", &old_data);
    let (old_disk, old_offset, _, _) = current_extent(&fixture.meta, id, 0);
    assert!(
        (1..16).any(|idx| current_extent(&fixture.meta, id, idx).0 == old_disk),
        "keep an unrelated live stripe on the old member so its stale frame remains on disk"
    );

    let mut latest = latest_data.clone();
    let mut latest_disk = old_disk;
    for attempt in 0..8 {
        if attempt != 0 {
            latest.fill(0x80 + attempt as u8);
        }
        assert_eq!(pool.write_at(id, 0, &latest).unwrap(), STRIPE);
        pool.flush_file(id).unwrap();
        pool.drain_cache().unwrap();
        (latest_disk, _, _, _) = current_extent(&fixture.meta, id, 0);
        if latest_disk != old_disk {
            break;
        }
    }
    assert_ne!(
        latest_disk, old_disk,
        "the latest extent must be on another member"
    );
    let (latest_disk, latest_offset, _, _) = current_extent(&fixture.meta, id, 0);
    assert!(
        frame_generation(&fixture.roots[old_disk], id, 0, old_offset)
            < frame_generation(&fixture.roots[latest_disk], id, 0, latest_offset)
    );
    let backup_gen = fixture.backup();
    pool.shutdown_with_mode(false).unwrap();
    fixture.keep_only_backup(backup_gen);

    let rebuilt_meta = fixture.dir.path().join("partial-meta");
    let available = vec![fixture.roots[old_disk].clone()];
    let report = rebuild_meta_from_members(&available, &rebuilt_meta, false).unwrap();
    assert_eq!(report.used_backup_gen, Some(backup_gen));
    assert!(report.missing_members.contains(&(latest_disk as u32)));
    assert!(report.lost_bytes >= STRIPE as u64);
    assert!(report
        .lost_ranges
        .iter()
        .any(|range| range.file_id == id && range.offset == 0 && range.len >= STRIPE as u64));

    let degraded = PoolEngine::open_degraded(
        &available,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt_meta),
            ..Default::default()
        },
    )
    .unwrap();
    let mut actual = vec![0; STRIPE];
    assert!(degraded.read_at(id, 0, &mut actual).is_err());
    assert_ne!(
        actual,
        old_data[..STRIPE],
        "the superseded contents must not be resurrected"
    );
    degraded.shutdown_with_mode(false).unwrap();
}

#[test]
fn raid5_compaction_keeps_old_parity_only_frame_generation_and_rebuilds_latest_data() {
    // M-01(c): compaction must retain the original generation of a frame kept only by a
    // still-live parity group. A no-backup rebuild must then prefer the newer live stripe.
    let fixture = Fixture::new(3, RaidMode::Raid5);
    let stripe_count = 1200;
    let mut expected = stripe_data(stripe_count);
    let pool = fixture.open();
    let id = write_file(&pool, "raid5-compaction.bin", &expected);
    let (old_disk, old_offset, _, _) = current_extent(&fixture.meta, id, 0);
    let old_generation = frame_generation(&fixture.roots[old_disk], id, 0, old_offset);
    let initial_frames_by_disk = fixture
        .roots
        .iter()
        .map(|root| shard_frame_count(root, id))
        .collect::<Vec<_>>();
    let initial_frames = initial_frames_by_disk.iter().sum::<usize>();
    assert_eq!(initial_frames, stripe_count);

    expected[..STRIPE].fill(0xd3);
    assert_eq!(pool.write_at(id, 0, &expected[..STRIPE]).unwrap(), STRIPE);
    assert_eq!(
        pool.write_at(id, (2 * STRIPE) as u64, &expected[2 * STRIPE..])
            .unwrap(),
        expected.len() - 2 * STRIPE
    );
    pool.drain_cache().unwrap();

    let db = Connection::open(fixture.meta.join("meta.db")).unwrap();
    let old_group: u64 = db
        .query_row(
            "SELECT group_id FROM parity_group_stripes
             WHERE file_id = ?1 AND stripe_idx = 0 AND disk_idx = ?2 AND disk_offset = ?3
             LIMIT 1",
            (id, old_disk, old_offset),
            |row| row.get(0),
        )
        .unwrap();
    let (retained_disk, retained_offset): (usize, u64) = db
        .query_row(
            "SELECT disk_idx, disk_offset FROM parity_group_stripes
             WHERE group_id = ?1 AND file_id = ?2 AND stripe_idx = 0",
            (old_group, id),
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let (live_disk, live_offset, _, _) = current_extent(&fixture.meta, id, 0);
    let live_generation = frame_generation(&fixture.roots[live_disk], id, 0, live_offset);
    let retained_generation =
        frame_generation(&fixture.roots[retained_disk], id, 0, retained_offset);
    assert_eq!(retained_disk, old_disk);
    assert_eq!(retained_generation, old_generation);
    assert!(live_generation > retained_generation);

    let latest_written_on_retained_disk: usize = db
        .query_row(
            "SELECT count(*) FROM stripe_map WHERE file_id = ?1 AND disk_idx = ?2
             AND stripe_idx != 1 AND stored_len > 0",
            (id, old_disk),
            |row| row.get(0),
        )
        .unwrap();
    let no_compaction_frames = initial_frames_by_disk[old_disk] + latest_written_on_retained_disk;
    let retained_shard_frames = shard_frame_count(&fixture.roots[old_disk], id);
    assert!(
        retained_shard_frames < no_compaction_frames,
        "the shard containing the parity-only frame must itself have reclaimed stale frames"
    );

    let final_frames = fixture
        .roots
        .iter()
        .map(|root| shard_frame_count(root, id))
        .sum::<usize>();
    assert!(
        final_frames < stripe_count * 2 - 300,
        "expected RAID5 shard compaction to reclaim stale frames: {final_frames} frames remain"
    );
    drop(db);
    pool.shutdown().unwrap();

    fixture.discard_backups();
    fs::remove_file(fixture.meta.join("meta.db")).unwrap();
    let rebuilt_meta = fixture.dir.path().join("scanned-meta");
    let report = rebuild_meta_from_members(&fixture.roots, &rebuilt_meta, false).unwrap();
    assert_eq!(report.used_backup_gen, None);
    assert_eq!(report.lost_bytes, 0);

    let rebuilt = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt_meta),
            ..Default::default()
        },
    )
    .unwrap();
    assert_file(&rebuilt, id, &expected);
    rebuilt.shutdown_with_mode(false).unwrap();
}

#[test]
fn raid0_live_compaction_after_backup_rebuilds_the_whole_file() {
    // M-01(a): compaction after a metadata backup must refresh live frame generations so
    // rebuild can discover moved extents even when the snapshot still names old offsets.
    let fixture = Fixture::new(1, RaidMode::Raid0);
    let stripe_count = 400;
    let mut expected = stripe_data(stripe_count);
    let pool = fixture.open();
    pool.set_metadata_backup_intervals(Duration::from_secs(3600), Duration::from_secs(3600));
    let id = write_file(&pool, "raid0-compaction.bin", &expected);
    let backup_gen = fixture.backup();
    let initial_gen = {
        let (disk, offset, _, _) = current_extent(&fixture.meta, id, stripe_count as u64 - 1);
        frame_generation(&fixture.roots[disk], id, stripe_count as u64 - 1, offset)
    };
    let initial_frames = shard_frame_count(&fixture.roots[0], id);
    assert_eq!(initial_frames, stripe_count);

    let overwritten = 300;
    for stripe_idx in 0..overwritten {
        expected[stripe_idx * STRIPE..(stripe_idx + 1) * STRIPE]
            .fill(0x70 + (stripe_idx % 101) as u8);
    }
    assert_eq!(
        pool.write_at(id, 0, &expected[..overwritten * STRIPE])
            .unwrap(),
        overwritten * STRIPE
    );
    pool.drain_cache().unwrap();
    let frames_after_compaction = shard_frame_count(&fixture.roots[0], id);
    assert!(frames_after_compaction < initial_frames + overwritten - 100);
    let (live_disk, live_offset, _, _) = current_extent(&fixture.meta, id, stripe_count as u64 - 1);
    assert!(
        frame_generation(
            &fixture.roots[live_disk],
            id,
            stripe_count as u64 - 1,
            live_offset
        ) > initial_gen,
        "compaction should refresh the generation of an unchanged live extent"
    );
    pool.shutdown_with_mode(false).unwrap();

    fixture.keep_only_backup(backup_gen);
    fs::remove_file(fixture.meta.join("meta.db")).unwrap();
    let rebuilt_meta = fixture.dir.path().join("rebuilt-compacted-meta");
    let report = rebuild_meta_from_members(&fixture.roots, &rebuilt_meta, false).unwrap();
    assert_eq!(report.used_backup_gen, Some(backup_gen));
    assert_eq!(report.lost_bytes, 0);
    assert!(report.lost_ranges.is_empty());

    let rebuilt = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            meta_dir_override: Some(rebuilt_meta),
            ..Default::default()
        },
    )
    .unwrap();
    assert_file(&rebuilt, id, &expected);
    rebuilt.shutdown_with_mode(false).unwrap();
}
