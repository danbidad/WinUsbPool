use super::redo_crash::mirror_overwrite;
use super::support::{make, read, Fixture};
use std::{
    fs,
    time::{Duration, Instant},
};
use usbpool_core::{
    v6::{allocator::SlabKind, meta_db::extents, redo::REDO_FILE},
    CacheMode, FsBackend, PoolEngine, PoolOpenOptions, RaidMode, CLUSTER_SIZE,
};

fn open_wb(fixture: &Fixture) -> PoolEngine {
    fixture.open_with_cache_mode(Some(CacheMode::WriteBack))
}

#[test]
fn closed_mirror_streams_share_one_row_and_survive_local_flush() {
    // T4: deleting one file and truncating a second in a shared Small row must
    // preserve every surviving byte, including the partial cluster after reopen.
    let fixture = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_wb(&fixture);
    let mut files = Vec::new();
    for index in 0..16u8 {
        let file = FsBackend::create_file_opened(&pool, &format!("small-{index}"), 0)
            .unwrap()
            .id;
        let data = vec![index + 1; 4096];
        pool.write_at(file, 0, &data).unwrap();
        assert_eq!(read(&pool, file), data);
        files.push((file, data));
    }
    for &(file, _) in &files {
        pool.note_file_closed(file);
    }

    let stage = rusqlite::Connection::open(fixture.meta.join("stage_v6.db")).unwrap();
    let staged: u64 = stage
        .query_row("SELECT count(*) FROM staged_clusters", [], |row| row.get(0))
        .unwrap();
    assert_eq!(staged, 0);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stats = pool.stats();
        if stats.logical_usb_bytes == (16 * CLUSTER_SIZE) as u64 {
            break;
        }
        assert!(Instant::now() < deadline, "closed streams did not publish");
        std::thread::sleep(Duration::from_millis(10));
    }
    let (slab, row, _) = fixture.address(files[0].0, 0);
    assert_eq!(fixture.slab_kind(slab), SlabKind::Small);
    for &(file, _) in &files {
        let (actual_slab, actual_row, _) = fixture.address(file, 0);
        assert_eq!((actual_slab, actual_row), (slab, row));
    }
    pool.delete_path("small-0").unwrap();
    pool.set_file_size(files[1].0, 17).unwrap();
    pool.flush_file(files[1].0).unwrap();
    drop(stage);
    drop(pool);

    let pool = open_wb(&fixture);
    assert!(pool.stat_path("small-0").is_err());
    assert_eq!(read(&pool, files[1].0), files[1].1[..17]);
    for (file, data) in &files[2..] {
        assert_eq!(&read(&pool, *file), data);
    }
}

#[test]
fn partial_overwrite_preserves_unpublished_small_file() {
    // T2: read-modify-write of an unpublished WB stream must use its buffered
    // contents for the rest of the cluster, including after recovery.
    let fixture = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_wb(&fixture);
    let file = FsBackend::create_file_opened(&pool, "partial", 0)
        .unwrap()
        .id;
    let mut expected: Vec<_> = (0..4096).map(|i| (i % 251 + 1) as u8).collect();
    assert_eq!(pool.write_at(file, 0, &expected).unwrap(), expected.len());
    assert!(extents(&fixture.db(), file).unwrap().is_empty());
    expected[1234] = 0xf7;
    assert_eq!(pool.write_at(file, 1234, &[0xf7]).unwrap(), 1);
    assert_eq!(read(&pool, file), expected);
    pool.flush_file(file).unwrap();
    drop(pool);
    assert_eq!(read(&open_wb(&fixture), file), expected);
}

#[test]
fn raid0_closed_small_files_drain_all_lanes_and_clear_intents() {
    // T5: a partial RAID0 row can touch fewer lanes than the slab contains.
    // Untouched lanes must not keep the row pending or leave stale intents.
    for members in [2, 4] {
        let (fixture, _) = Fixture::with_identities(members, 64 * 1024 * 1024, RaidMode::Raid0);
        let pool = open_wb(&fixture);
        let mut files = Vec::new();
        for clusters in [1, 15, 16, 17] {
            let file = FsBackend::create_file_opened(&pool, &format!("raid0-{clusters}"), 0)
                .unwrap()
                .id;
            let data = vec![clusters as u8; clusters * CLUSTER_SIZE];
            assert_eq!(pool.write_at(file, 0, &data).unwrap(), data.len());
            pool.note_file_closed(file);
            let db = fixture.db();
            let deadline = Instant::now() + Duration::from_secs(15);
            while extents(&db, file).unwrap().is_empty() {
                assert!(
                    Instant::now() < deadline,
                    "{members} members, {clusters} clusters: row did not publish"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            pool.flush_all().unwrap();
            let intents: u64 = fixture
                .db()
                .query_row("SELECT count(*) FROM write_intent_bitmap", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(intents, 0, "{members} members, {clusters} clusters");
            files.push((file, data));
        }
        drop(pool);
        let pool = open_wb(&fixture);
        for (file, data) in files {
            assert_eq!(read(&pool, file), data);
        }
    }
}

#[test]
fn complete_crc_damage_at_end_of_redo_batch_blocks_wb_recovery() {
    // T11: a full-length last record with a bad CRC is corruption. Recovery
    // must preserve the entire journal and must not apply the preceding record.
    let fixture = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_wb(&fixture);
    let first = make(&pool, "first", &vec![0x51; 16 * CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    let second = make(&pool, "second", &vec![0x52; CLUSTER_SIZE]);
    pool.flush_all().unwrap();
    drop(pool);
    let first_record = mirror_overwrite(&fixture, first, 0x61);
    let path = fixture.meta.join(REDO_FILE);
    let mut second_record = mirror_overwrite(&fixture, second, 0x62);
    second_record.tx_seq = first_record.tx_seq + 1;
    // The on-disk batch is the concatenation of the encoded records.
    let mut corrupt = first_record.encode().unwrap();
    corrupt.extend(second_record.encode().unwrap());
    let last_crc = corrupt.len() - 8;
    corrupt[last_crc] ^= 1;
    fs::write(&path, &corrupt).unwrap();

    let error = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteBack),
            device_identity_overrides: fixture.identities.clone(),
            ..Default::default()
        },
    )
    .err()
    .expect("damaged redo must prevent open");
    assert!(
        error.to_string().contains("redo record checksum"),
        "{error:?}"
    );
    assert_eq!(fs::read(path).unwrap(), corrupt);
    let (slab, row, slot) = fixture.address(first, 0);
    for member in fixture.members(slab) {
        assert_eq!(
            fixture.read_cluster(member, slab, row, slot),
            vec![0x51; CLUSTER_SIZE]
        );
    }
}
