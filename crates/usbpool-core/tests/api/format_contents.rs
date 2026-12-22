use super::support::Fixture;
use std::fs;
use usbpool_core::{
    v6::SUPERBLOCK_FILE, PoolEngine, PoolError, PoolOpenOptions, RaidMode, SuperblockV6,
    FORMAT_VERSION_V6,
};

#[test]
fn formatting_checks_pool_identity_then_clears_namespace_and_snapshots() {
    let fx = Fixture::new(RaidMode::Raid5, 3);
    let pool = fx.open();
    let pool_id = pool.metadata().pool_id.clone();
    pool.create_dir("dir", 0).unwrap();
    let id = pool.create_file("dir/file", 0).unwrap().id;
    pool.write_at(id, 0, b"keep until explicitly formatted")
        .unwrap();
    pool.shutdown().unwrap();
    drop(pool);
    assert!(matches!(
        PoolEngine::format_contents(&fx.roots, "other-pool-id", fx.open_options()),
        Err(PoolError::MemberMismatch(_))
    ));
    let pool = fx.open();
    assert_eq!(pool.stat_path("dir/file").unwrap().id, id);
    drop(pool);
    PoolEngine::format_contents(&fx.roots, &pool_id, fx.open_options()).unwrap();
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            meta_dir_override: Some(fx.temp.path().join("restored")),
            ..fx.open_options()
        },
    )
    .unwrap();
    assert_eq!(pool.metadata().format_version, FORMAT_VERSION_V6);
    assert_eq!(pool.metadata().pool_id, pool_id);
    assert!(pool.list_dir("/").unwrap().is_empty());
    assert_eq!(pool.stats().slabs_small, 0);
}

#[test]
fn format_contents_synchronizes_connected_stale_members() {
    let fx = Fixture::new(RaidMode::Raid5, 3);
    let pool = fx.open();
    let pool_id = pool.metadata().pool_id.clone();
    let id = pool.create_file("before-format", 0).unwrap().id;
    pool.write_at(id, 0, b"discard this file").unwrap();
    pool.shutdown().unwrap();
    drop(pool);

    // Reproduce a generation advance that left most connected members stale.
    for root in &fx.roots[1..] {
        let mut block = SuperblockV6::read_member_root(root).unwrap();
        block.member_gen = block.pool_gen.checked_sub(1).unwrap();
        fs::write(root.join(SUPERBLOCK_FILE), block.encode().unwrap()).unwrap();
    }

    PoolEngine::format_contents(&fx.roots, &pool_id, fx.open_options()).unwrap();

    let generation = SuperblockV6::read_member_root(&fx.roots[0])
        .unwrap()
        .pool_gen;
    for root in &fx.roots {
        let block = SuperblockV6::read_member_root(root).unwrap();
        assert_eq!(block.pool_gen, generation);
        assert_eq!(block.member_gen, generation);
    }
    let pool = fx.open();
    assert!(pool.missing_members().is_empty());
    assert!(pool.list_dir("/").unwrap().is_empty());
}
