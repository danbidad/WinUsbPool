mod format_v5_support;

use std::fs;

use format_v5_support::{Fixture, bytes, file_packs, open, read};
use rusqlite::Connection;
use usbpool_core::commit_v5::RecoveryStatus;
use usbpool_core::{CacheMode, CompressionCodec};

const STRIPE: usize = 256 * 1024;

#[test]
fn one_thousand_files_pack_across_raid5_and_survive_one_missing_member() {
    let fixture = Fixture::with_stripe(8, CacheMode::WriteBack, CompressionCodec::Zstd, true, STRIPE);
    let pool = fixture.open();
    let files = (0..1000).map(|n| {
        let data = bytes(n + 1, 3850);
        let id = pool.create_file(&format!("file-{n:04}.dat"), 0).unwrap().id;
        pool.write_at(id, 0, &data).unwrap();
        (id, data)
    }).collect::<Vec<_>>();
    assert_eq!(pool.stats().ram_dirty_bytes, 3_850_000);
    pool.drain_all().unwrap();
    let db = Connection::open(fixture.meta.join("commit-v5.db")).unwrap();
    let (groups, parity_bytes): (u64, u64) = db.query_row(
        "SELECT COUNT(*), SUM(stored_len+32) FROM parity_groups", [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    let blocks: u64 = db.query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0)).unwrap();
    assert_eq!(blocks, 3_850_000u64.div_ceil(STRIPE as u64));
    assert_eq!(groups, blocks.div_ceil(7));
    assert!(parity_bytes < 3_850_000, "{parity_bytes} parity bytes");
    let full_groups: u64 = db.query_row(
        "SELECT COUNT(*) FROM (SELECT group_id FROM blocks GROUP BY group_id HAVING COUNT(*)=7)",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(full_groups, 2);
    drop(db);
    for (id, data) in &files {
        read(&pool, *id, data);
    }
    pool.shutdown().unwrap();
    drop(pool);

    // A fresh index and empty plaintext cache force USB replay and reconstruction.
    let roots = &fixture.roots[1..];
    let degraded = open(roots, &fixture.temp.path().join("without-member-zero"), true);
    let report = degraded.v5_report(true).unwrap();
    assert_eq!(report.status, RecoveryStatus::Degraded);
    assert_eq!(report.lost_bytes, 0);
    assert!(report.recovered_stripes > 0);
    for (id, data) in files {
        read(&degraded, id, &data);
    }
}

#[test]
fn png_tail_stores_only_valid_raw_bytes_in_data_and_parity() {
    let fixture = Fixture::with_stripe(3, CacheMode::WriteBack, CompressionCodec::Zstd, true, STRIPE);
    let pool = fixture.open();
    let files = (0..400).map(|n| {
        let mut data = vec![0x5c; 68];
        data[0] = n as u8;
        let id = pool.create_file(&format!("{n:03}.png"), 0).unwrap().id;
        pool.write_at(id, 0, &data).unwrap();
        (id, data)
    }).collect::<Vec<_>>();
    pool.drain_all().unwrap();
    let paths = file_packs(&fixture, files[0].0);
    let logical = 400 * 68;
    assert_eq!(paths.len(), 2);
    assert_eq!(paths.iter().map(|path| fs::metadata(path).unwrap().len()).sum::<u64>(),
        2 * logical + 44 + 32);
    let db = Connection::open(fixture.meta.join("commit-v5.db")).unwrap();
    let row = db.query_row(
        "SELECT codec, valid_len, stored_len FROM blocks", [],
        |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?, row.get::<_, u64>(2)?)),
    ).unwrap();
    assert_eq!(row, (0, logical, logical));
    drop(db);
    pool.shutdown().unwrap();
    drop(pool);
    let usb = open(&fixture.roots, &fixture.temp.path().join("png-replay"), true);
    for (id, data) in files {
        read(&usb, id, &data);
    }
}

#[test]
fn scrub_repacks_live_extents_and_reclaims_the_old_shared_group() {
    let fixture = Fixture::new(3, CacheMode::WriteBack, CompressionCodec::None, true);
    let pool = fixture.open();
    let mut files = Vec::new();
    for n in 0..24 {
        let path = format!("small-{n}");
        let data = bytes(n + 1, 100);
        let id = pool.create_file(&path, 0).unwrap().id;
        pool.write_at(id, 0, &data).unwrap();
        files.push((path, id, data));
    }
    pool.drain_all().unwrap();
    let old = file_packs(&fixture, files[23].1);
    assert_eq!(old.len(), 2);
    for (name, _, _) in files.drain(..18) {
        pool.delete_path(&name).unwrap();
    }
    pool.drain_all().unwrap();
    assert!(old.iter().all(|path| path.is_file()));
    let report = pool.scrub_with_repair(true).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    pool.drain_all().unwrap();
    assert!(old.iter().all(|path| !path.exists()));
    let db = Connection::open(fixture.meta.join("commit-v5.db")).unwrap();
    assert_eq!(db.query_row("SELECT COUNT(*) FROM blocks WHERE valid_len=600", [], |row| row.get::<_, u64>(0)).unwrap(), 1);
    drop(db);
    pool.shutdown().unwrap();
    drop(pool);
    let usb = open(&fixture.roots, &fixture.temp.path().join("compaction-replay"), true);
    for (_, id, data) in files {
        read(&usb, id, &data);
    }
}
