use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use rusqlite::Connection;
use usbpool_core::io::shard_path;
use usbpool_core::meta_backup::backup_meta_online_to_members;
use usbpool_core::{
    rebuild_meta_from_members, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions,
    PoolOpenOptions, RaidMode, StoredCodec,
};

const STRIPE: usize = 4096;
const STRIPES: usize = 8;
const OVERWRITE: usize = 2;
const FRAME_HEADER: usize = 44;
const NAME: &str = "committed.bin";

struct Extent {
    disk: usize,
    offset: usize,
    len: usize,
    generation: u64,
}

fn extent(meta: &Path, file_id: u64, stripe: usize) -> Extent {
    Connection::open(meta.join("meta.db"))
        .unwrap()
        .query_row(
            "SELECT disk_idx, disk_offset, stored_len, write_gen, codec FROM stripe_map
             WHERE file_id = ?1 AND stripe_idx = ?2",
            (file_id, stripe),
            |row| {
                assert_eq!(row.get::<_, u8>(4)?, StoredCodec::Raw as u8);
                Ok(Extent {
                    disk: row.get(0)?,
                    offset: row.get(1)?,
                    len: row.get(2)?,
                    generation: row.get(3)?,
                })
            },
        )
        .unwrap()
}

fn copy_tree(source: &Path, dest: &Path) {
    fs::create_dir_all(dest).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = dest.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn open_options(meta: &Path) -> PoolOpenOptions {
    PoolOpenOptions {
        meta_dir_override: Some(meta.to_owned()),
        destage_grace_ms: Some(60_000),
        auto_tier_enabled_override: Some(false),
        ..Default::default()
    }
}

// FNV-1a is only for comparing the diagnostic lines. Assertions compare actual bytes.
fn hash(bytes: &[u8]) -> String {
    let value = bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
    });
    format!("{value:016x}")
}

#[test]
fn rebuild_from_old_raid5_snapshot_with_one_uncommitted_data_frame() {
    let donor = tempfile::tempdir().unwrap();
    let members: Vec<_> = (0..3u32)
        .map(|disk| (disk, donor.path().join(format!("member-{disk}"))))
        .collect();
    let roots: Vec<_> = members.iter().map(|(_, root)| root.clone()).collect();
    let meta = donor.path().join("meta");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta.clone()),
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteBack,
            stripe_size: STRIPE,
            compression: CompressionCodec::None,
            payload_mask: false,
            reserve_percent: 0,
            allow_shared_device_for_test: true,
            ..Default::default()
        },
    )
    .unwrap();

    let old: Vec<_> = (0..STRIPES * STRIPE)
        .map(|i| ((i % 251 + 17 * (i / STRIPE)) % 251) as u8)
        .collect();
    let begin = OVERWRITE * STRIPE;
    let mut intended = old.clone();
    for byte in &mut intended[begin..begin + 2 * STRIPE] {
        *byte ^= 0xff;
    }
    let pool = PoolEngine::open_with_options(&roots, open_options(&meta)).unwrap();
    let file_id = pool.create_file(NAME, 0).unwrap().id;
    assert_eq!(pool.write_at(file_id, 0, &old).unwrap(), old.len());
    pool.drain_cache().unwrap();
    pool.shutdown().unwrap();
    drop(pool);

    let snapshot = backup_meta_online_to_members(&meta, &members, None)
        .unwrap()
        .expect("the old committed snapshot must be on the members");
    let old_extent = extent(&meta, file_id, OVERWRITE);
    let parity_disk: usize = Connection::open(meta.join("meta.db"))
        .unwrap()
        .query_row(
            "SELECT g.parity_disk FROM parity_groups g
             JOIN parity_group_stripes s USING (group_id)
             WHERE s.file_id = ?1 AND s.stripe_idx = ?2 AND s.write_gen = ?3",
            (file_id, OVERWRITE, old_extent.generation),
            |row| row.get(0),
        )
        .unwrap();
    assert_ne!(old_extent.disk, parity_disk);

    let images = tempfile::tempdir().unwrap();
    let committed: Vec<_> = roots
        .iter()
        .enumerate()
        .map(|(disk, root)| {
            let image = images.path().join(format!("committed-{disk}"));
            copy_tree(root, &image);
            image
        })
        .collect();

    // A normal overwrite supplies CRC-protected frames with the same pool identity.
    // The crash image gets just the first data frame. Its old parity, snapshot and
    // recovery log come from the copies taken before this overwrite.
    let pool = PoolEngine::open_with_options(&roots, open_options(&meta)).unwrap();
    assert_eq!(
        pool.write_at(file_id, begin as u64, &intended[begin..begin + 2 * STRIPE])
            .unwrap(),
        2 * STRIPE
    );
    pool.drain_cache().unwrap();
    pool.shutdown().unwrap();
    drop(pool);
    let new_extent = extent(&meta, file_id, OVERWRITE);
    assert!(new_extent.generation > old_extent.generation);
    assert_eq!(new_extent.len, STRIPE);
    let new_shard = fs::read(shard_path(&roots[new_extent.disk], file_id)).unwrap();
    let frame_start = new_extent.offset - FRAME_HEADER;
    let frame = &new_shard[frame_start..new_extent.offset + new_extent.len];
    let previous_shard = fs::read(shard_path(&committed[new_extent.disk], file_id)).unwrap();
    assert_eq!(frame_start, previous_shard.len());
    assert!(new_shard.starts_with(&previous_shard));
    assert_eq!(&frame[FRAME_HEADER..], &intended[begin..begin + STRIPE]);
    donor.close().unwrap();

    println!(
        "old_snapshot={snapshot} old_gen={} appended_gen={} stripe={OVERWRITE} old_data_disk={} old_parity_disk={parity_disk} appended_data_disk={} appended_bytes={} old_hash={} intended_hash={}",
        old_extent.generation,
        new_extent.generation,
        old_extent.disk,
        new_extent.disk,
        frame.len(),
        hash(&old),
        hash(&intended)
    );

    for interrupted in [false, true] {
        for missing in [None, Some(0), Some(1), Some(2)] {
            let run = tempfile::tempdir().unwrap();
            let mut available = Vec::new();
            for (disk, source) in committed.iter().enumerate() {
                if Some(disk) == missing {
                    continue;
                }
                let member = run.path().join(format!("member-{disk}"));
                copy_tree(source, &member);
                if interrupted && disk == new_extent.disk {
                    let mut shard = OpenOptions::new()
                        .append(true)
                        .open(shard_path(&member, file_id))
                        .unwrap();
                    shard.write_all(frame).unwrap();
                    shard.sync_all().unwrap();
                }
                available.push(member);
            }

            // Start each rebuild with independent member copies. A complete rebuild
            // can append parity and would otherwise change the inputs for degraded cases.
            let rebuilt = run.path().join("rebuilt-meta");
            assert!(!rebuilt.exists());
            let report = rebuild_meta_from_members(&available, &rebuilt, false).unwrap();
            assert_eq!(report.used_backup_gen, Some(snapshot));
            assert_eq!(
                report.missing_members,
                missing
                    .map(|disk| disk as u32)
                    .into_iter()
                    .collect::<Vec<_>>()
            );
            let opts = open_options(&rebuilt).with_read_only(true);
            let pool = if missing.is_some() {
                PoolEngine::open_degraded(&available, opts)
            } else {
                PoolEngine::open_with_options(&available, opts)
            }
            .unwrap();
            let file = pool.stat_id(file_id).unwrap();
            assert_eq!(file.name, NAME);
            assert_eq!(file.size, old.len() as u64);
            let mut actual = vec![0; old.len()];
            let mut unreadable = Vec::new();
            for (idx, bytes) in actual.chunks_exact_mut(STRIPE).enumerate() {
                match pool.read_at(file_id, (idx * STRIPE) as u64, bytes) {
                    Ok(n) => assert_eq!(n, STRIPE),
                    Err(err) => unreadable.push((idx, err)),
                }
            }
            pool.shutdown_with_mode(false).unwrap();

            let view = if !unreadable.is_empty() {
                "unreadable"
            } else if actual == old {
                "old"
            } else if actual == intended {
                "intended"
            } else {
                "mixed"
            };
            let observed_hash = unreadable.is_empty().then(|| hash(&actual));
            println!(
                "interrupted={interrupted} missing={missing:?} view={view} hash={observed_hash:?} recovered_files={} lost_bytes={} unprotected_stripes={} regenerated_parity_groups={} unreadable={unreadable:?}",
                report.recovered_files, report.lost_bytes, report.unprotected_stripes,
                report.regenerated_parity_groups
            );

            if !interrupted || missing == Some(new_extent.disk) {
                // The committed copy must survive loss of any single member. When
                // the only newer frame is on the missing member, the inputs are
                // identical to the corresponding committed control.
                assert!(unreadable.is_empty());
                assert_eq!(report.lost_bytes, 0);
                assert!(report.lost_ranges.is_empty());
                assert!(actual == old, "committed bytes changed");
            } else {
                // At the interrupted boundary, retain every unaffected stripe.
                // The selected stripe can expose the current ambiguity in the
                // diagnostics. It must never return bytes from neither frame, or
                // give an unreported read error.
                assert!(actual[..begin] == old[..begin]);
                assert!(actual[begin + STRIPE..] == old[begin + STRIPE..]);
                if unreadable.is_empty() {
                    let bytes = &actual[begin..begin + STRIPE];
                    assert!(
                        bytes == &old[begin..begin + STRIPE]
                            || bytes == &intended[begin..begin + STRIPE]
                    );
                } else {
                    for (idx, _) in unreadable {
                        assert_eq!(idx, OVERWRITE);
                        let offset = (idx * STRIPE) as u64;
                        assert!(report.lost_ranges.iter().any(|range| {
                            range.file_id == file_id
                                && range.offset <= offset
                                && range.offset + range.len >= offset + STRIPE as u64
                        }));
                    }
                }
            }
        }
    }
}
