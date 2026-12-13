use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use rusqlite::Connection;
use usbpool_core::{CacheMode, PoolEngine, PoolInitOptions, RaidMode, ScrubMode, ScrubOptions};

const STRIPE: usize = 4096;

#[test]
fn incremental_checks_new_changed_and_stale_files_and_promotes_when_due() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("member")];
    let meta = temp.path().join("metadata");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            stripe_size: STRIPE,
            raid_mode: RaidMode::Raid0,
            cache_mode: CacheMode::WriteThrough,
            reserve_percent: 0,
            meta_dir: Some(meta.clone()),
            ..PoolInitOptions::default()
        },
    )
    .unwrap();

    // Reopen an older schema while keeping the real file and extent metadata.
    let pool = PoolEngine::open(&roots).unwrap();
    let unchanged = pool.create_file("unchanged", 0).unwrap().id;
    let changed = pool.create_file("changed", 0).unwrap().id;
    for id in [unchanged, changed] {
        pool.write_at(id, 0, &vec![0x23; STRIPE]).unwrap();
    }
    pool.shutdown().unwrap();
    let db = Connection::open(meta.join("meta.db")).unwrap();
    db.execute_batch(
        "DROP TABLE scrub_checkpoint;
         DROP TABLE scrub_state;
         DROP TABLE scrub_file_state;
         ALTER TABLE nodes DROP COLUMN last_write_gen;",
    )
    .unwrap();

    let pool = PoolEngine::open(&roots).unwrap();
    assert_eq!(pool.scrub().unwrap().stripes_checked, 2);
    let cancel = AtomicBool::new(false);
    let incremental = ScrubOptions {
        repair: false,
        mode: ScrubMode::Incremental,
        ..ScrubOptions::default()
    };
    let skipped = pool
        .scrub_cancellable(incremental.clone(), &cancel)
        .unwrap();
    assert_eq!(skipped.mode, ScrubMode::Incremental);
    assert_eq!(skipped.stripes_checked, 0);
    assert_eq!(skipped.skipped_unchanged_stripes, 2);

    pool.write_at(changed, 0, &vec![0x44; STRIPE]).unwrap();
    let new = pool.create_file("new", 0).unwrap().id;
    pool.write_at(new, 0, &vec![0x33; STRIPE]).unwrap();
    let updated = pool
        .scrub_cancellable(incremental.clone(), &cancel)
        .unwrap();
    assert_eq!(updated.stripes_checked, 2);
    assert_eq!(updated.skipped_unchanged_stripes, 1);

    db.execute(
        "UPDATE scrub_file_state SET last_scrubbed_ns = 1 WHERE file_id = ?1",
        [unchanged],
    )
    .unwrap();
    let stale = pool
        .scrub_cancellable(
            ScrubOptions {
                stale_after: Some(Duration::from_secs(3600)),
                ..incremental.clone()
            },
            &cancel,
        )
        .unwrap();
    assert_eq!(stale.mode, ScrubMode::Incremental);
    assert_eq!(stale.stripes_checked, 1);
    assert_eq!(stale.skipped_unchanged_stripes, 2);

    let offset: u64 = db
        .query_row(
            "SELECT disk_offset FROM stripe_map WHERE file_id = ?1 AND stripe_idx = 0",
            [unchanged],
            |row| row.get(0),
        )
        .unwrap();
    let mut shard = OpenOptions::new()
        .read(true)
        .write(true)
        .open(usbpool_core::io::shard_path(&roots[0], unchanged))
        .unwrap();
    shard.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0];
    shard.read_exact(&mut byte).unwrap();
    shard.seek(SeekFrom::Start(offset)).unwrap();
    shard.write_all(&[byte[0] ^ 0xff]).unwrap();
    shard.sync_all().unwrap();
    drop(shard);
    assert_eq!(
        pool.scrub_cancellable(incremental.clone(), &cancel)
            .unwrap()
            .stripes_corrupt,
        0
    );
    db.execute("UPDATE scrub_state SET last_full_scrub_ns = 1", [])
        .unwrap();
    let promoted = pool
        .scrub_cancellable(
            ScrubOptions {
                full_scrub_interval: Some(Duration::from_secs(3600)),
                ..incremental
            },
            &cancel,
        )
        .unwrap();
    assert_eq!(promoted.mode, ScrubMode::Full);
    assert!(promoted.promoted_to_full);
    assert_eq!(promoted.stripes_checked, 3);
    assert_eq!(promoted.stripes_corrupt, 1);
    assert_eq!(promoted.stripes_repaired, 0);
    pool.shutdown().unwrap();
}
