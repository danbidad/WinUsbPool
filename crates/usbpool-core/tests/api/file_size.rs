use super::support::Fixture;
use usbpool_core::{RaidMode, CLUSTER_SIZE};

#[test]
fn resizing_keeps_partial_cluster_data_and_releases_truncated_clusters() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = fx.open();
    let id = pool.create_file("resized", 0).unwrap().id;
    let data = vec![0x5a; 2 * CLUSTER_SIZE];
    assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
    assert_eq!(
        pool.set_file_size(id, data.len() as u64).unwrap().size,
        data.len() as u64
    );
    assert!(pool.stats().staged_bytes > 0);
    pool.flush_all().unwrap();
    let before = pool.volume_space().unwrap().effective_free_bytes;
    pool.set_file_size(id, 128).unwrap();
    assert_eq!(
        pool.volume_space().unwrap().effective_free_bytes,
        before + CLUSTER_SIZE as u64
    );
    pool.set_file_size(id, data.len() as u64).unwrap();
    pool.shutdown().unwrap();
    drop(pool);
    let pool = fx.open();
    let mut actual = vec![0; data.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), data.len());
    assert_eq!(actual[..128], data[..128]);
    assert!(actual[128..].iter().all(|&byte| byte == 0));
}
