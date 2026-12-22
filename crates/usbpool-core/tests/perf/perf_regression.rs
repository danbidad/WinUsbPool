use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Instant};
use usbpool_core::{
    device_id::StorageTransport, MemberDeviceIdentity, PoolEngine, PoolInitOptions,
    PoolOpenOptions, RaidMode, CLUSTER_SIZE,
};

#[test]
fn local_sequential_and_small_file_workloads_remain_exact_after_reopen() {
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
            meta_dir: Some(temp.path().join("meta")),
            device_identity_overrides: identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let open_options = || PoolOpenOptions {
        device_identity_overrides: identities.clone(),
        ..Default::default()
    };
    let pool = PoolEngine::open_with_options(&roots, open_options()).unwrap();
    let start = Instant::now();
    let id = pool.create_file("large", 0).unwrap().id;
    let mut buf = vec![0x71; 1024 * 1024];
    let mut written = Sha256::new();
    for block in 0_u64..64 {
        buf[..8].copy_from_slice(&block.to_le_bytes());
        assert_eq!(
            pool.write_at(id, block * buf.len() as u64, &buf).unwrap(),
            buf.len()
        );
        written.update(&buf);
    }
    assert!(pool.stats().slabs_large > 0);
    for i in 0..128 {
        let node = pool.create_file(&format!("small-{i}"), 0).unwrap();
        assert_eq!(
            pool.write_at(node.id, 0, &buf[..CLUSTER_SIZE]).unwrap(),
            CLUSTER_SIZE
        );
        pool.set_file_times_and_attrs(node.id, Some(0x21), None, Some(i), None)
            .unwrap();
    }
    pool.drain_all().unwrap();
    assert_eq!(pool.stats().staged_bytes, 0);
    for i in (0..128).step_by(2) {
        pool.delete_path(&format!("small-{i}")).unwrap();
    }
    pool.shutdown().unwrap();
    drop(pool);
    let pool = PoolEngine::open_with_options(&roots, open_options()).unwrap();
    let mut actual = Sha256::new();
    for block in 0_u64..64 {
        assert_eq!(
            pool.read_at(id, block * buf.len() as u64, &mut buf)
                .unwrap(),
            buf.len()
        );
        actual.update(&buf);
    }
    assert_eq!(actual.finalize(), written.finalize());
    assert_eq!(pool.list_dir("/").unwrap().len(), 65);
    assert!(!pool.stats().stats_incomplete);
    eprintln!(
        "local stream and namespace workload: {:.2}s",
        start.elapsed().as_secs_f64()
    );
}
