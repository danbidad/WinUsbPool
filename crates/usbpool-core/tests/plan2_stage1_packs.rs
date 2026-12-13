use std::fs;

use rusqlite::Connection;
use usbpool_core::pack::pack_path;
use usbpool_core::{MemberTarget, PoolEngine, PoolError, PoolInitOptions};

#[test]
fn corrupt_unmasked_source_pack_is_preserved_until_a_successful_retry() {
    assert_corrupt_source_is_retryable(false);
}

#[test]
fn corrupt_masked_source_pack_is_preserved_until_a_successful_retry() {
    assert_corrupt_source_is_retryable(true);
}

fn assert_corrupt_source_is_retryable(payload_mask: bool) {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("member0"), temp.path().join("member1")];
    let meta_dir = temp.path().join("ssd");
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(meta_dir.clone()),
            stripe_size: 4096,
            reserve_percent: 0,
            payload_mask,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open(&roots).unwrap();
    pool.create_dir("dir", 0).unwrap();
    let files =
        [("dir/one", vec![0x11; 128]), ("dir/two", vec![0x22; 256])].map(|(path, bytes)| {
            let id = pool.create_file(path, 0).unwrap().id;
            pool.write_at(id, 0, &bytes).unwrap();
            (id, path, bytes)
        });
    pool.shutdown().unwrap();

    let db = Connection::open(meta_dir.join("meta.db")).unwrap();
    let location = |file_id| {
        db.query_row(
            "SELECT pack_id, disk_idx FROM small_pack_entries JOIN small_packs USING (pack_id)
             WHERE file_id = ?1",
            [file_id],
            |row| Ok((row.get::<_, u64>(0)?, row.get::<_, usize>(1)?)),
        )
        .unwrap()
    };
    let (pack_id, source) = location(files[0].0);
    assert_eq!(location(files[1].0), (pack_id, source));
    let destination = 1 - source;
    let source_path = pack_path(&roots[source], pack_id);
    let dest_path = pack_path(&roots[destination], pack_id);
    let original = fs::read(&source_path).unwrap();
    assert_eq!(original[11], u8::from(payload_mask));
    let mut corrupted = original.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    fs::write(&source_path, &corrupted).unwrap();

    let remove =
        || PoolEngine::remove_member(&meta_dir, &roots, MemberTarget::Id(source as u32), |_| {});
    let error = remove().unwrap_err();
    let PoolError::InvalidPoolState(message) = error else {
        panic!("{error}");
    };
    assert!(message.contains(&format!("pack {pack_id} source verification failed")));
    assert!(message.contains("CRC32 mismatch"));
    for (id, path, _) in &files {
        assert!(message.contains(&format!("file {id} ({path})")));
        assert_eq!(location(*id), (pack_id, source));
    }
    assert_eq!(fs::read(&source_path).unwrap(), corrupted);
    assert!(!dest_path.exists());

    fs::write(&source_path, &original).unwrap();
    assert_eq!(remove().unwrap().removed_member_id, source as u32);
    assert!(!source_path.exists());
    assert_eq!(fs::read(&dest_path).unwrap(), original);
    let pool = PoolEngine::open(&[roots[destination].clone()]).unwrap();
    for (id, _, expected) in files {
        assert_eq!(location(id), (pack_id, destination));
        let mut bytes = vec![0; expected.len()];
        assert_eq!(pool.read_at(id, 0, &mut bytes).unwrap(), expected.len());
        assert_eq!(bytes, expected);
    }
    pool.shutdown_with_mode(false).unwrap();
}
