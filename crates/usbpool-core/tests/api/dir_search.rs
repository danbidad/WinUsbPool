use super::support::Fixture;
use std::{
    sync::{Arc, Barrier},
    thread,
};
use usbpool_core::{PoolError, RaidMode};

#[test]
fn directory_snapshots_are_sorted_and_stable_for_concurrent_readers() {
    let fx = Fixture::new(RaidMode::Raid0, 1);
    let pool = Arc::new(fx.open());
    let dir = pool.create_dir("Directory", 0).unwrap().id;
    for name in ["zeta", "alpha", "Beta"] {
        pool.create_file(&format!("directory/{name}"), 0).unwrap();
    }
    let old = pool.list_dir_shared_by_id(dir).unwrap();
    assert_eq!(
        old.iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "Beta", "zeta"]
    );
    assert_eq!(pool.stat_child(dir, "ALPHA").unwrap().id, old[0].id);
    let gate = Barrier::new(4);
    thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                gate.wait();
                let listing = pool.list_dir_shared_by_id(dir).unwrap();
                assert_eq!(listing.len(), 3);
                assert_eq!(old[0].name, "alpha");
            });
        }
        gate.wait();
        pool.rename("directory/alpha", "directory/gamma", false)
            .unwrap();
    });
    assert_eq!(old[0].name, "alpha");
    assert!(matches!(
        pool.stat_child(dir, "alpha"),
        Err(PoolError::NotFound)
    ));
    let current = pool.list_dir_shared_by_id(dir).unwrap();
    assert_eq!(
        current
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["Beta", "gamma", "zeta"]
    );
}
