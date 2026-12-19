#![allow(dead_code)]
//! Shared fixture for the v5 integration binary (migrated from tests/format_v5_support/mod.rs).

use std::fs;
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use usbpool_core::v5::{codec, LOG_NAME};
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
};

pub const S: usize = 4096;

pub struct Fixture {
    pub temp: TempDir,
    pub roots: Vec<PathBuf>,
    pub meta: PathBuf,
}

impl Fixture {
    pub fn new(members: usize, cache: CacheMode, codec: CompressionCodec, mask: bool) -> Self {
        Self::with_stripe(members, cache, codec, mask, S)
    }

    pub fn with_stripe(members: usize, cache: CacheMode, codec: CompressionCodec, mask: bool, stripe_size: usize) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = (0..members)
            .map(|id| temp.path().join(format!("member-{id}")))
            .collect::<Vec<_>>();
        let meta = temp.path().join("local");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size,
                reserve_percent: 0,
                raid_mode: RaidMode::Raid5,
                cache_mode: cache,
                compression: codec,
                payload_mask: mask,
                meta_dir: Some(meta.clone()),
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        Self { temp, roots, meta }
    }

    pub fn open(&self) -> PoolEngine {
        open(&self.roots, &self.meta, false)
    }
}

pub fn open(roots: &[PathBuf], meta: &Path, read_only: bool) -> PoolEngine {
    PoolEngine::open_with_options(roots, options(meta).with_read_only(read_only)).unwrap()
}

pub fn options(meta: &Path) -> PoolOpenOptions {
    PoolOpenOptions {
        meta_dir_override: Some(meta.to_path_buf()),
        ..Default::default()
    }
}

pub fn bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

pub fn read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut observed = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut observed).unwrap(), expected.len());
    assert!(
        observed == expected,
        "expected {}, observed {}",
        hash(expected),
        hash(&observed)
    );
}

pub fn hash(bytes: &[u8]) -> String {
    codec::digest(bytes)
        .into_iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap().map(Result::unwrap) {
        let out = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &out);
        } else {
            fs::copy(entry.path(), out).unwrap();
        }
    }
}

pub fn image(fixture: &Fixture, label: &str) -> Vec<PathBuf> {
    fixture
        .roots
        .iter()
        .enumerate()
        .map(|(i, root)| {
            let target = fixture.temp.path().join(label).join(format!("member-{i}"));
            copy(root, &target);
            target
        })
        .collect()
}

pub fn logs(roots: &[PathBuf]) -> Vec<Vec<u8>> {
    roots[..2]
        .iter()
        .map(|root| fs::read(root.join(LOG_NAME)).unwrap())
        .collect()
}

pub fn pack_path(root: &Path, pack: u64) -> PathBuf {
    root.join("data/packs").join(format!("v5-{pack:016x}.bin"))
}

pub fn pack_paths(root: &Path) -> Vec<PathBuf> {
    fs::read_dir(root.join("data/packs")).into_iter().flatten()
        .map(|entry| entry.unwrap().path()).collect()
}

pub fn file_packs(fixture: &Fixture, id: u64) -> Vec<PathBuf> {
    let db = rusqlite::Connection::open(fixture.meta.join("commit-v5.db")).unwrap();
    let mut query = db.prepare(
        "WITH owned AS (
             SELECT DISTINCT b.group_id FROM file_extents e JOIN blocks b USING (block_id)
             WHERE e.file_id=?1
         )
         SELECT b.member, b.pack_id FROM blocks b JOIN owned USING (group_id)
         UNION SELECT g.member, b.pack_id FROM parity_groups g
         JOIN owned ON g.id=owned.group_id JOIN blocks b USING (group_id)
         WHERE g.member < 256"
    ).unwrap();
    query.query_map([id], |row| {
        Ok(pack_path(&fixture.roots[row.get::<_, usize>(0)?], row.get(1)?))
    }).unwrap().map(Result::unwrap).collect()
}
