use std::collections::BTreeMap;
use usbpool_core::{
    device_id::StorageTransport, v6::STRIPE_SIZE, CacheMode, MemberDeviceIdentity, PoolEngine,
    PoolInitOptions, PoolOpenOptions, RaidMode,
};

#[test]
fn full_raid5_rows_publish_before_explicit_drain_in_writeback_mode() {
    let temp = tempfile::tempdir().unwrap();
    let roots = (0..3)
        .map(|i| temp.path().join(format!("member-{i}")))
        .collect::<Vec<_>>();
    let identities: BTreeMap<_, _> = roots
        .iter()
        .cloned()
        .enumerate()
        .map(|(id, root)| {
            let identity = MemberDeviceIdentity {
                volume_id: Some(format!("vol-{id}")),
                physical_disk_id: Some(id as u32),
                transport: StorageTransport::NonUsb,
            };
            (root, identity)
        })
        .collect();
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteBack,
            meta_dir: Some(temp.path().join("meta")),
            device_identity_overrides: identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            device_identity_overrides: identities,
            ..Default::default()
        },
    )
    .unwrap();
    let id = pool.create_file("stream", 0).unwrap().id;
    let row = vec![0x26; 2 * STRIPE_SIZE];
    for (i, chunk) in row.chunks(4096).enumerate() {
        assert_eq!(
            pool.write_at(id, (i * chunk.len()) as u64, chunk).unwrap(),
            chunk.len()
        );
    }
    let stats = pool.stats();
    assert_eq!(stats.staged_bytes, 0);
    assert_eq!(stats.logical_usb_bytes, row.len() as u64);
    assert_eq!(stats.slabs_large, 1);
    assert!(stats
        .disks
        .iter()
        .all(|disk| disk.bytes_written >= STRIPE_SIZE as u64));
}
