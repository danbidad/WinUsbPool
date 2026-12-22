use std::{collections::BTreeMap, path::PathBuf};
use usbpool_core::{
    device_id::StorageTransport, v6::SLAB_DISK_BYTES, MemberDeviceIdentity, PoolEngine,
    PoolInitOptions, PoolOpenOptions, RaidMode,
};

pub struct Fixture {
    pub temp: tempfile::TempDir,
    pub roots: Vec<PathBuf>,
    pub meta: PathBuf,
    pub identities: BTreeMap<PathBuf, MemberDeviceIdentity>,
}

impl Fixture {
    pub fn new(mode: RaidMode, count: usize) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = (0..count)
            .map(|id| temp.path().join(format!("member-{id}")))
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
        let meta = temp.path().join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                raid_mode: mode,
                reserve_percent: 0,
                member_quota_bytes: Some(3 * SLAB_DISK_BYTES),
                device_identity_overrides: identities.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            temp,
            roots,
            meta,
            identities,
        }
    }

    pub fn open_options(&self) -> PoolOpenOptions {
        PoolOpenOptions {
            device_identity_overrides: self.identities.clone(),
            ..Default::default()
        }
    }

    pub fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(&self.roots, self.open_options()).unwrap()
    }
}
