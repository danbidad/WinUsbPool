use super::support::Fixture;
use std::fs;
use usbpool_core::{v6::SUPERBLOCK_FILE, PoolEngine, PoolInitOptions, RaidMode};

#[test]
fn corrupt_superblock_is_rejected_without_mutating_member_bytes() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let block = fx.roots[0].join(SUPERBLOCK_FILE);
    let mut bytes = fs::read(&block).unwrap();
    bytes[0] ^= 1;
    fs::write(&block, &bytes).unwrap();
    assert!(PoolEngine::open(&fx.roots).is_err());
    assert!(PoolEngine::inspect(&fx.roots).is_err());
    assert!(PoolEngine::init(
        &fx.roots,
        PoolInitOptions {
            meta_dir: Some(fx.meta.clone()),
            ..Default::default()
        }
    )
    .is_err());
    assert_eq!(fs::read(block).unwrap(), bytes);
}
