use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use tempfile::{tempdir, TempDir};
use usbpool_core::config::validate_manifests;
use usbpool_core::io::shard_path;
use usbpool_core::{
    inspect_member_devices, AutoTierConfig, CacheMode, CompressionCodec, MemberDeviceIdentity,
    NodeKind, PoolEngine, PoolError, PoolInitOptions, PoolManifest, PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 4096;
const DISKS: usize = 3;
const ROW: usize = STRIPE * DISKS;

fn framed_bytes(path: &str, stripes: u64, shards: u64) -> u64 {
    stripes * (STRIPE as u64 + 44) + shards * (42 + path.len() as u64)
}

struct Fixture {
    roots: Vec<PathBuf>,
    meta: PathBuf,
    _dir: TempDir,
}

impl Fixture {
    fn options() -> PoolInitOptions {
        PoolInitOptions {
            stripe_size: STRIPE,
            pool_name: "test pool".into(),
            compression: CompressionCodec::None,
            reserve_percent: 0,
            auto_tier: AutoTierConfig {
                enabled: false,
                ..AutoTierConfig::default()
            },
            ..PoolInitOptions::default()
        }
    }

    fn new() -> Self {
        Self::with_options(Self::options())
    }

    fn with_options(mut options: PoolInitOptions) -> Self {
        let dir = tempdir().unwrap();
        let roots = (0..DISKS)
            .map(|idx| dir.path().join(format!("member{idx}")))
            .collect::<Vec<_>>();
        options.meta_dir = Some(dir.path().join("ssd"));
        let meta = PoolEngine::init(&roots, options).unwrap().meta_dir;
        Self {
            roots,
            meta,
            _dir: dir,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn delayed(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap()
    }

    fn tail(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("tails/{:02x}/{id:016x}.tail", id & 0xff))
    }

    fn stage(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("stage/{:02x}/{id:016x}.stg", id & 0xff))
    }

    fn shard_bytes(&self, id: u64) -> u64 {
        self.roots
            .iter()
            .filter_map(|root| match fs::metadata(shard_path(root, id)) {
                Ok(info) => Some(info.len()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
                Err(err) => panic!("{err}"),
            })
            .sum()
    }

    fn assert_no_shards(&self, id: u64) {
        assert!(self.roots.iter().all(|root| !shard_path(root, id).exists()));
    }

    fn manifests(&self) -> Vec<PoolManifest> {
        self.roots
            .iter()
            .map(|root| serde_json::from_slice(&fs::read(root.join("pool.json")).unwrap()).unwrap())
            .collect()
    }
}

fn pattern(len: usize, seed: u32) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect()
}

fn assert_read(pool: &PoolEngine, id: u64, expected: &[u8], start: usize, len: usize) {
    let mut buf = vec![0xa5; len];
    let n = pool.read_at(id, start as u64, &mut buf).unwrap();
    let start = start.min(expected.len());
    assert_eq!(n, len.min(expected.len() - start));
    assert_eq!(&buf[..n], &expected[start..start + n]);
    assert!(buf[n..].iter().all(|byte| *byte == 0xa5));
}

#[test]
fn manifests_validate_and_shuffled_roots_are_sorted() {
    let fixture = Fixture::new();
    let manifests = fixture.manifests();
    validate_manifests(&manifests).unwrap();
    let mut bad = manifests.clone();
    bad[1].pool_id = uuid::Uuid::new_v4().to_string();
    assert!(matches!(
        validate_manifests(&bad),
        Err(PoolError::MemberMismatch(_))
    ));
    validate_manifests(&manifests[..2]).unwrap();
    assert!(matches!(
        PoolEngine::open(&fixture.roots[..2]),
        Err(PoolError::MemberMismatch(message)) if message.contains("[2]")
    ));
    bad = manifests.clone();
    bad[1].member_id = 0;
    assert!(matches!(
        validate_manifests(&bad),
        Err(PoolError::MemberMismatch(_))
    ));

    let shuffled = [
        fixture.roots[2].clone(),
        fixture.roots[0].clone(),
        fixture.roots[1].clone(),
    ];
    let pool = PoolEngine::open(&shuffled).unwrap();
    assert_eq!(pool.manifest(), &manifests[0]);
    let info = PoolEngine::inspect(&shuffled).unwrap();
    assert_eq!(info.manifest, manifests[0]);
    for (idx, member) in info.members.iter().enumerate() {
        assert_eq!(member.member_id, idx as u32);
        assert_eq!(member.root, fs::canonicalize(&fixture.roots[idx]).unwrap());
        assert!(member.total_bytes > 0);
        assert!(member.free_bytes <= member.total_bytes);
    }
    let mut seen_volumes = BTreeSet::new();
    let topology = inspect_member_devices(&info.members.iter().map(|m| m.root.clone()).collect::<Vec<_>>());
    let expected_total = info
        .members
        .iter()
        .zip(topology.members.iter())
        .filter_map(|(m, dev)| {
            dev.identity
                .volume_id
                .as_ref()
                .map_or(true, |id| seen_volumes.insert(id.clone()))
                .then_some(m.total_bytes)
        })
        .sum::<u64>();
    assert_eq!(info.effective_total_bytes, expected_total);
    let space = pool.volume_space().unwrap();
    seen_volumes.clear();
    let expected_free = space
        .members
        .iter()
        .zip(pool.device_topology_report().members.iter())
        .filter_map(|(m, dev)| {
            dev.identity
                .volume_id
                .as_ref()
                .map_or(true, |id| seen_volumes.insert(id.clone()))
                .then_some(m.free_bytes)
        })
        .sum::<u64>();
    assert_eq!(space.effective_free_bytes, expected_free);
    pool.shutdown().unwrap();
    let overrides: BTreeMap<PathBuf, MemberDeviceIdentity> = shuffled
        .iter()
        .enumerate()
        .map(|(idx, root)| {
            (
                root.clone(),
                MemberDeviceIdentity {
                    volume_id: Some(format!("vol-{idx}")),
                    physical_disk_id: Some(idx as u32),
                },
            )
        })
        .collect();
    let distinct_pool = PoolEngine::open_with_options(
        &shuffled,
        PoolOpenOptions {
            device_identity_overrides: overrides,
            ..Default::default()
        },
    )
    .unwrap();
    let distinct_space = distinct_pool.volume_space().unwrap();
    assert_eq!(
        distinct_space.effective_total_bytes,
        distinct_space.members.iter().map(|m| m.usable_total_bytes).sum::<u64>()
    );
    distinct_pool.shutdown().unwrap();
}

#[test]
fn init_validates_options_and_force_preserves_unrelated_files() {
    let fixture = Fixture::new();
    let original = fixture.manifests()[0].clone();
    assert!(matches!(
        PoolEngine::init(&fixture.roots, Fixture::options()),
        Err(PoolError::AlreadyExists)
    ));
    let opts = PoolInitOptions {
        raid_mode: RaidMode::Raid5,
        ..Fixture::options()
    };
    assert!(matches!(
        PoolEngine::init(&fixture.roots[..1], opts),
        Err(PoolError::InvalidConfig(_))
    ));
    let opts = PoolInitOptions {
        stripe_size: STRIPE + 1,
        ..Fixture::options()
    };
    assert!(matches!(
        PoolEngine::init(&fixture.roots, opts),
        Err(PoolError::InvalidConfig(_))
    ));

    let pool = fixture.open();
    let entry = pool.create_file("old", 0).unwrap();
    pool.write_at(entry.id, 0, b"old content").unwrap();
    pool.shutdown().unwrap();
    let keep = fixture.roots[0].join("keep.txt");
    fs::write(&keep, b"unrelated").unwrap();
    for directory in ["data", "packs", "meta_backups"] {
        let path = fixture.roots[0].join(directory);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("old artifact"), b"owned").unwrap();
    }
    let opts = PoolInitOptions {
        force: true,
        meta_dir: Some(fixture._dir.path().join("replacement-ssd")),
        ..Fixture::options()
    };
    let fresh = PoolEngine::init(&fixture.roots, opts).unwrap();
    assert_ne!(original.pool_id, fresh.pool_id);
    assert_eq!(fs::read(keep).unwrap(), b"unrelated");
    for directory in ["data", "packs", "meta_backups"] {
        assert!(!fixture.roots[0].join(directory).join("old artifact").exists());
    }
    assert!(fixture
        .roots
        .iter()
        .all(|root| !shard_path(root, entry.id).exists()));
    let pool = fixture.open();
    assert!(matches!(pool.stat_path("old"), Err(PoolError::NotFound)));
    pool.shutdown().unwrap();
}

#[test]
fn force_init_and_add_member_preserve_unowned_pool_paths() {
    let fixture = Fixture::new();
    let replacement_meta = fixture._dir.path().join("replacement-ssd");
    let contents = b"irreplaceable\0family photos";
    for conflict in [
        "data",
        "packs",
        "meta_backups",
        "meta.db",
        "pool.json.tmp",
        "pool.json",
    ] {
        let candidate = fixture._dir.path().join(format!("candidate-{conflict}"));
        fs::create_dir(&candidate).unwrap();
        let candidate = fs::canonicalize(candidate).unwrap();
        let path = candidate.join(conflict);
        let file = if ["data", "packs", "meta_backups"].contains(&conflict) {
            path.join("photos").join("family.txt")
        } else {
            path.clone()
        };
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, contents).unwrap();

        let result = PoolEngine::init(
            std::slice::from_ref(&candidate),
            PoolInitOptions {
                force: true,
                meta_dir: Some(replacement_meta.clone()),
                ..Fixture::options()
            },
        );
        assert!(matches!(result, Err(PoolError::InvalidPoolState(message))
            if message.contains(&*path.to_string_lossy())));
        assert_eq!(fs::read(&file).unwrap(), contents);
        assert!(!replacement_meta.exists());

        let result = PoolEngine::add_member(&fixture.meta, &fixture.roots, &candidate, true);
        assert!(matches!(result, Err(PoolError::InvalidPoolState(message))
            if message.contains(&*path.to_string_lossy())));
        assert_eq!(fs::read(&file).unwrap(), contents);
    }
}

#[test]
fn small_files_spill_to_ssd_on_flush_and_pack_on_drain() {
    let fixture = Fixture::with_options(PoolInitOptions {
        payload_mask: false,
        ..Fixture::options()
    });
    let pool = fixture.open();
    for idx in 0..9 {
        let entry = pool.create_file(&format!("small-{idx}"), 0).unwrap();
        let data = pattern(113 + idx, idx as u32 + 19);
        pool.write_at(entry.id, 0, &data).unwrap();
        assert!(fixture
            .roots
            .iter()
            .all(|root| !shard_path(root, entry.id).exists()));
        pool.flush_file(entry.id).unwrap();
        assert_eq!(fs::read(fixture.tail(entry.id)).unwrap(), data);
        fixture.assert_no_shards(entry.id);
        assert_read(&pool, entry.id, &data, 0, data.len());
    }
    pool.drain_cache().unwrap();
    assert_eq!(pool.stats().pending_tail_bytes, 0);
    assert!(pool.stats().disks.iter().any(|disk| disk.bytes_written > 0));
    pool.shutdown().unwrap();
}

#[test]
fn coalesced_and_random_io_remains_byte_exact() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let file = pool.create_file("large", 0).unwrap();
    let id = file.id;
    let mut expected = pattern(ROW * 7 + 3731, 47);
    for (index, bytes) in expected.chunks(257).enumerate() {
        assert_eq!(
            pool.write_at(id, (index * 257) as u64, bytes).unwrap(),
            bytes.len()
        );
    }
    assert_eq!(pool.stat_id(id).unwrap().size, expected.len() as u64);
    pool.drain_cache().unwrap();
    let full_rows = pool.stats();
    assert!(full_rows.disks.iter().all(|disk| disk.bytes_written > 0));
    assert!(
        full_rows
            .disks
            .iter()
            .map(|disk| disk.bytes_written)
            .sum::<u64>()
            >= (ROW * 7) as u64
    );
    for (i, (start, len)) in [
        (STRIPE - 9, 43),
        (ROW - 31, 75),
        (13, 17),
        (ROW * 4 + 17, ROW + 11),
        (ROW * 2 + 837, 103),
    ]
    .into_iter()
    .enumerate()
    {
        let overwrite = pattern(len, i as u32 + 100);
        pool.write_at(id, start as u64, &overwrite).unwrap();
        expected[start..start + len].copy_from_slice(&overwrite);
    }
    // Reads combine dirty stripes, clean stripes and the SSD tail.
    for (start, len) in [
        (0, 3),
        (3, 10),
        (13, 257),
        (270, ROW + 17),
        (STRIPE - 1, 2),
        (ROW - 3, 80),
        (expected.len() - 12, 100),
        (expected.len() + 6, 7),
        (0, expected.len()),
    ] {
        assert_read(&pool, id, &expected, start, len);
    }
    let stats = pool.stats();
    for disk in stats.disks {
        assert!(disk.read_ops > 0 && disk.write_ops > 0);
        assert!(disk.bytes_read > 0 && disk.bytes_written > 0);
    }
    pool.shutdown().unwrap();
}

#[test]
fn shrink_extension_sparse_gaps_and_prefetch_invalidation() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = pool.create_file("sparse", 0).unwrap().id;
    let mut expected = pattern(ROW * 3, 101);
    pool.write_at(id, 0, &expected).unwrap();
    pool.drain_cache().unwrap();

    assert_read(&pool, id, &expected, 0, 41);
    assert_read(&pool, id, &expected, 41, 41);
    pool.write_at(id, 82, b"fresh").unwrap();
    expected[82..87].copy_from_slice(b"fresh");
    assert_read(&pool, id, &expected, 82, 1000);
    assert_read(&pool, id, &expected, 1082, 51);

    let short = ROW + STRIPE + 33;
    assert_eq!(
        pool.set_file_size(id, short as u64).unwrap().size,
        short as u64
    );
    let db = rusqlite::Connection::open(fixture.meta.join("meta.db")).unwrap();
    for (disk, root) in fixture.roots.iter().enumerate() {
        let expected_end: u64 = db.query_row(
            "SELECT COALESCE(MAX(disk_offset + stored_len), 0) FROM stripe_map WHERE file_id = ?1 AND disk_idx = ?2",
            (id, disk), |row| row.get(0),
        ).unwrap();
        let actual_end = fs::metadata(shard_path(root, id)).map_or(0, |meta| meta.len());
        assert_eq!(actual_end, expected_end);
    }
    expected.truncate(short);
    assert_read(&pool, id, &expected, 0, short + 61);

    let long = ROW * 4 + 71;
    pool.set_file_size(id, long as u64).unwrap();
    expected.resize(long, 0);
    assert_read(&pool, id, &expected, short - 19, long);
    pool.write_at(id, (long + ROW) as u64, b"end").unwrap();
    expected.resize(long + ROW, 0);
    expected.extend_from_slice(b"end");
    assert_read(&pool, id, &expected, long - 4, ROW + 11);
    pool.shutdown().unwrap();
}

#[test]
fn tree_rename_replace_delete_and_persistence() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    assert_eq!(pool.stat_path("/").unwrap().id, 1);
    pool.create_dir(r"\MiXeD", 0x10).unwrap();
    pool.create_dir("/Destination", 0x10).unwrap();
    let original = pool.create_file("/mixed/Älpha.TXT", 0x20).unwrap();
    pool.write_at(original.id, 0, b"persistent bytes").unwrap();
    assert_eq!(
        pool.stat_path(r"\MIXED\älpha.txt").unwrap().name,
        "Älpha.TXT"
    );
    assert_eq!(pool.list_dir("mixed").unwrap().len(), 1);
    assert!(matches!(
        pool.delete_path("mixed"),
        Err(PoolError::NotEmpty)
    ));
    assert!(matches!(
        pool.create_file("/mixed/älpha.txt", 0),
        Err(PoolError::AlreadyExists)
    ));
    assert!(matches!(
        pool.rename("mixed", "mixed/child", false),
        Err(PoolError::InvalidPath)
    ));

    let replaced = pool.create_file("destination/target", 0).unwrap();
    pool.write_at(replaced.id, 0, b"discarded").unwrap();
    pool.flush_file(replaced.id).unwrap();
    assert!(matches!(
        pool.rename("mixed/älpha.txt", "destination/target", false),
        Err(PoolError::AlreadyExists)
    ));
    pool.rename("mixed/älpha.txt", "destination/TARGET", true)
        .unwrap();
    assert!(matches!(
        pool.stat_id(replaced.id),
        Err(PoolError::NotFound)
    ));
    assert!(fixture
        .roots
        .iter()
        .all(|root| !shard_path(root, replaced.id).exists()));
    pool.rename("destination/target", "Destination/Target", false)
        .unwrap();
    assert_eq!(pool.stat_path("destination/TARGET").unwrap().name, "Target");
    pool.rename("mixed", "destination/MOVED", false).unwrap();
    assert_eq!(
        pool.stat_path(r"DESTINATION\moved").unwrap().kind,
        NodeKind::Directory
    );
    pool.delete_path("Destination/MOVED").unwrap();
    let current = pool
        .set_file_times_and_attrs(original.id, Some(0x21), Some(11), Some(22), Some(33))
        .unwrap();
    pool.write_at(original.id, current.size, b" plus buffered suffix")
        .unwrap();
    let final_entry = pool.stat_id(original.id).unwrap();
    pool.shutdown().unwrap();
    pool.shutdown().unwrap();
    assert!(matches!(
        pool.write_at(original.id, 0, b"x"),
        Err(PoolError::InvalidPoolState(_))
    ));

    assert!(fixture.meta.join("meta.db").is_file());
    for root in &fixture.roots {
        assert!(!root.join("meta.db").exists());
    }
    let reopened = fixture.open();
    assert_eq!(
        reopened.stat_path("destination/target").unwrap(),
        final_entry
    );
    assert_eq!(final_entry.attributes, 0x21);
    assert_eq!((final_entry.created_ns, final_entry.accessed_ns), (11, 33));
    assert_read(
        &reopened,
        original.id,
        b"persistent bytes plus buffered suffix",
        0,
        64,
    );
    assert!(matches!(
        reopened.stat_path("mixed"),
        Err(PoolError::NotFound)
    ));
    assert_eq!(reopened.list_dir("destination").unwrap().len(), 1);
    reopened.shutdown().unwrap();
}

#[test]
fn metadata_directory_can_be_relocated() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let file = pool.create_file("relocated", 0).unwrap();
    pool.write_at(file.id, 0, b"still here").unwrap();
    pool.shutdown_with_mode(false).unwrap();
    let moved = fixture._dir.path().join("moved-ssd");
    fs::rename(&fixture.meta, &moved).unwrap();
    assert!(PoolEngine::open(&fixture.roots).is_err());
    let info = PoolEngine::inspect_with_meta(&fixture.roots, Some(&moved)).unwrap();
    assert_eq!(info.meta_dir, fs::canonicalize(&moved).unwrap());
    assert_eq!(info.ssd_tail_bytes, 10);
    let repaired = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            meta_dir_override: Some(moved),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    assert_read(&repaired, file.id, b"still here", 0, 10);
    repaired.shutdown().unwrap();
}

#[test]
fn disappearing_member_faults_pool_and_blocks_later_writes() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = pool.create_file("fault", 0).unwrap().id;
    pool.write_at(id, 0, &vec![1; STRIPE]).unwrap();
    pool.shutdown().unwrap();
    let pool = fixture.open();
    let disk = fixture
        .roots
        .iter()
        .position(|root| shard_path(root, id).exists())
        .unwrap();
    let data = fixture.roots[disk].join("data");
    let hidden = fixture.roots[disk].join("offline-data");
    fs::rename(&data, &hidden).unwrap();
    let mut bytes = [0; 7];
    assert!(
        matches!(pool.read_at(id, 0, &mut bytes), Err(PoolError::MemberDisconnected { member_index, .. }) if member_index == disk)
    );
    assert!(pool.is_faulted());
    assert!(matches!(
        pool.write_at(id, 0, b"blocked"),
        Err(PoolError::PoolFaulted(_))
    ));
    assert!(matches!(
        pool.create_file("blocked", 0),
        Err(PoolError::PoolFaulted(_))
    ));
    fs::rename(hidden, data).unwrap();
    assert!(pool.shutdown().is_err());
}

#[cfg(windows)]
#[test]
fn active_engine_excludes_other_writers_and_force_init() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    assert!(PoolEngine::open(&fixture.roots).is_err());
    let opts = PoolInitOptions {
        force: true,
        meta_dir: Some(fixture._dir.path().join("rejected-ssd")),
        ..Fixture::options()
    };
    assert!(PoolEngine::init(&fixture.roots, opts).is_err());
    assert!(!fixture._dir.path().join("rejected-ssd").exists());
    assert_eq!(
        PoolEngine::inspect(&fixture.roots).unwrap().manifest,
        *pool.manifest()
    );
    pool.shutdown().unwrap();
    fixture.open().shutdown().unwrap();
}

#[test]
fn sequential_reads_use_the_prefetched_row() {
    let fixture = Fixture::new();
    let pool = fixture.open();
    let id = pool.create_file("prefetch", 0).unwrap().id;
    let expected = pattern(ROW * 3, 224);
    pool.write_at(id, 0, &expected).unwrap();
    pool.drain_cache().unwrap();
    assert_read(&pool, id, &expected, 0, 128);
    let before = pool.stats();
    assert_read(&pool, id, &expected, 128, 128);
    assert_read(&pool, id, &expected, 256, 128);
    let after = pool.stats();
    let prefetched: u64 = after
        .disks
        .iter()
        .zip(before.disks)
        .map(|(a, b)| a.bytes_read - b.bytes_read)
        .sum();
    assert!(prefetched >= ROW as u64);
    assert_read(&pool, id, &expected, 384, 128);
    let cached = pool.stats();
    assert_eq!(after.disks, cached.disks);
    assert_eq!(cached.client_bytes_read, after.client_bytes_read + 128);
    pool.shutdown().unwrap();
}

#[test]
fn sequential_partial_writes_promote_without_creating_a_tail_file() {
    let fixture = Fixture::with_options(PoolInitOptions {
        payload_mask: false,
        ..Fixture::options()
    });
    let pool = fixture.delayed();
    let id = pool.create_file("promoted", 0).unwrap().id;
    let data = pattern(STRIPE, 471);
    let block = STRIPE / 4;
    for (index, chunk) in data.chunks_exact(block).enumerate() {
        let offset = index * block;
        pool.write_at(id, offset as u64, chunk).unwrap();
        let end = offset + block;
        assert_eq!(pool.stat_id(id).unwrap().size, end as u64);
        assert_read(&pool, id, &data[..end], 0, end);
        assert!(!fixture.tail(id).exists());
    }
    assert!(!fixture.stage(id).exists());
    assert_eq!(
        PoolEngine::inspect(&fixture.roots)
            .unwrap()
            .pending_dirty_stripes,
        0
    );
    pool.flush_file(id).unwrap();
    assert_eq!(
        PoolEngine::inspect(&fixture.roots)
            .unwrap()
            .pending_dirty_stripes,
        1
    );
    assert!(!fixture.tail(id).exists());
    assert_eq!(fs::read(fixture.stage(id)).unwrap(), data);
    fixture.assert_no_shards(id);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn staged_append_drain_and_shrink_obey_the_stripe_boundary() {
    let fixture = Fixture::with_options(PoolInitOptions {
        payload_mask: false,
        ..Fixture::options()
    });
    let pool = fixture.delayed();
    let id = pool.create_file("append", 0).unwrap().id;
    let data = pattern(STRIPE + 150, 1337);
    pool.write_at(id, 0, &data[..100]).unwrap();
    fixture.assert_no_shards(id);
    assert!(!fixture.tail(id).exists());
    assert_read(&pool, id, &data[..100], 0, 100);
    pool.flush_file(id).unwrap();
    let initial = PoolEngine::inspect(&fixture.roots).unwrap();
    assert_eq!(initial.ssd_tail_bytes, 100);
    assert!(initial.ssd_meta_bytes > 0);
    pool.write_at(id, 100, &data[100..STRIPE + 100]).unwrap();
    assert_eq!(fs::read(fixture.tail(id)).unwrap(), data[..100]);
    pool.flush_file(id).unwrap();
    assert_eq!(
        fs::metadata(fixture.stage(id)).unwrap().len(),
        STRIPE as u64
    );
    assert_eq!(
        fs::read(fixture.tail(id)).unwrap(),
        data[STRIPE..STRIPE + 100]
    );
    fixture.assert_no_shards(id);
    assert_read(&pool, id, &data[..STRIPE + 100], 0, STRIPE + 200);
    let info = PoolEngine::inspect(&fixture.roots).unwrap();
    assert_eq!(info.ssd_stage_bytes, STRIPE as u64);
    assert_eq!(info.pending_dirty_stripes, 1);
    assert_eq!(info.ssd_tail_bytes, 100);
    assert_eq!(pool.stats().pending_stage_bytes, STRIPE as u64);
    pool.drain_cache().unwrap();
    assert_eq!(fixture.shard_bytes(id), framed_bytes("append", 1, 1));
    assert!(!fixture.stage(id).exists());
    let stats = pool.stats();
    assert_eq!(stats.pending_stage_bytes, 0);
    assert_eq!(stats.pending_dirty_stripes, 0);
    assert_eq!(stats.destaged_bytes, STRIPE as u64);
    assert!(stats.stage_bytes_read >= STRIPE as u64);
    assert_eq!(stats.stage_bytes_written, STRIPE as u64);
    assert!(stats.tail_bytes_written >= 200);
    assert!(!fixture.tail(id).exists());

    pool.write_at(id, (STRIPE + 100) as u64, &data[STRIPE + 100..])
        .unwrap();
    assert_read(&pool, id, &data, 0, data.len());
    pool.set_file_size(id, (STRIPE + 100) as u64).unwrap();
    assert_eq!(
        fs::read(fixture.tail(id)).unwrap(),
        data[STRIPE..STRIPE + 100]
    );
    pool.set_file_size(id, (STRIPE - 20) as u64).unwrap();
    assert_eq!(fs::read(fixture.tail(id)).unwrap(), data[..STRIPE - 20]);
    fixture.assert_no_shards(id);
    assert_read(&pool, id, &data[..STRIPE - 20], 0, data.len());
    pool.set_file_size(id, 0).unwrap();
    assert!(!fixture.tail(id).exists());
    fixture.assert_no_shards(id);
    pool.shutdown().unwrap();
    assert!(fixture.meta.join("meta.db").is_file());
    for root in &fixture.roots {
        for name in ["meta.db", "meta.db-wal", "meta.db-shm"] {
            assert!(!root.join(name).exists());
        }
    }
}

#[test]
fn temporary_files_and_rename_replacements_discard_dirty_stripes() {
    let fixture = Fixture::new();
    let pool = fixture.delayed();
    let id = pool.create_file("temp", 0).unwrap().id;
    let data = pattern(ROW + 11, 153);
    pool.write_at(id, 0, &data).unwrap();
    assert!(!fixture.stage(id).exists());
    assert_eq!(pool.stats().ram_dirty_stripes, 3);
    fixture.assert_no_shards(id);
    pool.delete_path("temp").unwrap();
    assert!(!fixture.stage(id).exists());
    assert!(!fixture.tail(id).exists());

    let old = pool.create_file("old", 0).unwrap().id;
    pool.write_at(old, 0, &data).unwrap();
    pool.create_file("new", 0).unwrap();
    pool.rename("new", "old", true).unwrap();
    pool.drain_cache().unwrap();
    fixture.assert_no_shards(id);
    fixture.assert_no_shards(old);
    assert!(!fixture.stage(old).exists());
    assert!(!fixture.tail(old).exists());
    assert_eq!(pool.stats().pending_dirty_stripes, 0);
    assert!(pool
        .stats()
        .disks
        .iter()
        .all(|disk| disk.bytes_written == 0));
}

#[test]
fn fast_unmount_preserves_staged_data_and_reopen_drains_it() {
    let fixture = Fixture::new();
    let pool = fixture.delayed();
    let id = pool.create_file("persist", 0).unwrap().id;
    let data = pattern(ROW * 17 + 91, 723);
    pool.write_at(id, 0, &data).unwrap();
    pool.flush_file(id).unwrap();
    pool.flush_all().unwrap();
    pool.shutdown_with_mode(false).unwrap();
    fixture.assert_no_shards(id);
    assert!(fixture.stage(id).exists());

    let pool = fixture.open();
    assert_read(&pool, id, &data, 0, data.len() + 1);
    pool.drain_cache().unwrap();
    assert!(!fixture.stage(id).exists());
    assert_eq!(fixture.shard_bytes(id), framed_bytes("persist", 51, 3));
    assert_read(&pool, id, &data, 0, data.len());
}

#[test]
fn background_destages_after_the_grace_period() {
    use std::time::{Duration, Instant};

    let fixture = Fixture::new();
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            destage_grace_ms: Some(25),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    let id = pool.create_file("background", 0).unwrap().id;
    let data = pattern(ROW, 991);
    pool.write_at(id, 0, &data).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while pool.stats().pending_dirty_stripes != 0 {
        assert!(Instant::now() < deadline, "background destage timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(fixture.shard_bytes(id), framed_bytes("background", 3, 3));
    let stats = pool.stats();
    assert_eq!(stats.clean_cache_bytes, ROW as u64);
    assert_eq!(stats.ram_clean_bytes, ROW as u64);
    assert!(!fixture.stage(id).exists());
}

#[test]
fn write_through_and_write_back_rmw_are_byte_exact() {
    for mode in [CacheMode::WriteBack, CacheMode::WriteThrough] {
        let fixture = Fixture::new();
        let pool = PoolEngine::open_with_options(
            &fixture.roots,
            PoolOpenOptions {
                cache_mode_override: Some(mode),
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        let id = pool.create_file("mixed", 0).unwrap().id;
        let mut data = pattern(ROW + 88, 143);
        pool.write_at(id, 0, &data).unwrap();
        pool.drain_cache().unwrap();
        let before = pool.stats();
        let start = STRIPE - 23;
        let patch = pattern(83, 827);
        pool.write_at(id, start as u64, &patch).unwrap();
        data[start..start + patch.len()].copy_from_slice(&patch);
        let after = pool.stats();
        let usb_read_bytes = |stats: &usbpool_core::PoolStatsSnapshot| {
            stats.disks.iter().map(|disk| disk.bytes_read).sum::<u64>()
        };
        if mode == CacheMode::WriteBack {
            assert_eq!(
                usb_read_bytes(&after) - usb_read_bytes(&before),
                (2 * (STRIPE + 44)) as u64
            );
            assert_eq!(after.pending_dirty_stripes, 2);
            assert_eq!(
                after.disks,
                before
                    .disks
                    .iter()
                    .zip(&after.disks)
                    .map(|(a, b)| {
                        let mut snapshot = a.clone();
                        snapshot.bytes_read = b.bytes_read;
                        snapshot.read_ops = b.read_ops;
                        if b.read_ops > a.read_ops {
                            assert!(b.read_latency_ewma_us > 0);
                            assert!(b.read_throughput_ewma_bps > 0);
                            snapshot.read_latency_ewma_us = b.read_latency_ewma_us;
                            snapshot.read_throughput_ewma_bps = b.read_throughput_ewma_bps;
                        }
                        snapshot
                    })
                    .collect::<Vec<_>>()
            );
        } else {
            assert_eq!(
                usb_read_bytes(&after) - usb_read_bytes(&before),
                (2 * (STRIPE + 44)) as u64
            );
            assert_eq!(after.pending_dirty_stripes, 0);
            assert!(!fixture.stage(id).exists());
        }
        assert_read(&pool, id, &data, 0, data.len() + 1);
        pool.drain_cache().unwrap();
        assert_read(&pool, id, &data, 0, data.len());
    }
}

#[test]
fn write_back_capacity_applies_backpressure_to_large_writes() {
    let fixture = Fixture::new();
    let limit = (ROW * 2) as u64;
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            max_cache_bytes_override: Some(limit),
            ram_cache_bytes_override: Some(limit),
            destage_grace_ms: Some(60_000),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    let id = pool.create_file("large", 0).unwrap().id;
    let data = pattern(ROW * 9 + 191, 177);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| pool.write_at(id, 0, &data));
        while !writer.is_finished() {
            assert!(pool.stats().pending_stage_bytes <= limit);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(writer.join().unwrap().unwrap(), data.len());
    });
    assert!(pool.stats().pending_stage_bytes <= limit);
    assert!(pool.stats().destaged_bytes >= (ROW * 5) as u64);
    assert_read(&pool, id, &data, 0, data.len());
    pool.drain_cache().unwrap();
    assert_eq!(fixture.shard_bytes(id), framed_bytes("large", 27, 3));
    assert_read(&pool, id, &data, 0, data.len());
}

#[test]
fn v1_manifests_and_invalid_cache_limits_are_rejected() {
    let fixture = Fixture::new();
    let mut manifests = fixture.manifests();
    manifests[0].max_cache_bytes = (STRIPE * 2 - 1) as u64;
    assert!(matches!(
        validate_manifests(&manifests),
        Err(PoolError::InvalidConfig(_))
    ));
    let bad = PoolOpenOptions {
        max_cache_bytes_override: Some(1),
        ..PoolOpenOptions::default()
    };
    assert!(matches!(
        PoolEngine::open_with_options(&fixture.roots, bad),
        Err(PoolError::InvalidConfig(_))
    ));

    let path = fixture.roots[0].join("pool.json");
    let mut json = serde_json::to_value(&manifests[0]).unwrap();
    let fields = json.as_object_mut().unwrap();
    fields.insert("format_version".into(), 1.into());
    fields.remove("meta_dir");
    fields.remove("max_cache_bytes");
    fields.remove("cache_mode");
    fs::write(path, serde_json::to_vec(&json).unwrap()).unwrap();
    assert!(matches!(
        PoolEngine::open(&fixture.roots),
        Err(PoolError::InvalidConfig(_))
    ));
}

#[test]
fn ungraceful_process_exit_recovers_committed_ssd_data() {
    const CHILD_ROOT: &str = "USBPOOL_TEST_CRASH_ROOT";
    let data = pattern(ROW * 4 + 121, 1485);
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        let roots = (0..DISKS)
            .map(|idx| root.join(format!("member{idx}")))
            .collect::<Vec<_>>();
        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        let id = pool.create_file("crash", 0).unwrap().id;
        pool.write_at(id, 0, &data).unwrap();
        pool.flush_file(id).unwrap();
        // A later unflushed overwrite and tail promotion must leave the
        // previously committed bytes and EOF recoverable.
        let replacement = vec![0x42; STRIPE];
        pool.write_at(id, 1, &replacement).unwrap();
        pool.write_at(id, data.len() as u64, &replacement).unwrap();
        std::process::exit(37);
    }
    let fixture = Fixture::new();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ungraceful_process_exit_recovers_committed_ssd_data",
        ])
        .env(CHILD_ROOT, fixture._dir.path())
        .output()
        .unwrap();
    assert_eq!(status.status.code(), Some(37), "{:?}", status);
    let pool = fixture.delayed();
    let id = pool.stat_path("crash").unwrap().id;
    fixture.assert_no_shards(id);
    assert_read(&pool, id, &data, 0, data.len());
    pool.drain_cache().unwrap();
    assert_read(&pool, id, &data, 0, data.len());
}

#[test]
fn destage_disconnect_retains_dirty_data_for_reopen() {
    let fixture = Fixture::new();
    let pool = fixture.delayed();
    let id = pool.create_file("interrupted", 0).unwrap().id;
    let data = pattern(STRIPE + 7, 243);
    pool.write_at(id, 0, &data).unwrap();

    // A fresh equal-capacity placement starts at the lowest ID.
    let disk = 0;
    let path = fixture.roots[disk].join("data");
    let offline = fixture.roots[disk].join("offline");
    fs::rename(&path, &offline).unwrap();
    assert!(matches!(
        pool.drain_cache(),
        Err(PoolError::MemberDisconnected { member_index, .. }) if member_index == disk
    ));
    assert!(pool.is_faulted());
    assert_eq!(pool.stats().ram_dirty_bytes, STRIPE as u64);
    assert_read(&pool, id, &data, 0, data.len());
    assert!(matches!(
        pool.write_at(id, 0, b"blocked"),
        Err(PoolError::PoolFaulted(_))
    ));
    pool.shutdown_with_mode(false).unwrap();

    fs::rename(offline, path).unwrap();
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            ..PoolOpenOptions::default()
        },
    )
    .unwrap();
    assert_read(&pool, id, &data, 0, data.len());
    assert_eq!(pool.stats().pending_stage_bytes, 0);
    assert_eq!(fixture.shard_bytes(id), framed_bytes("interrupted", 1, 1));
}

#[test]
fn interrupted_overwrite_replays_the_ssd_undo_records() {
    let fixture = Fixture::new();
    let pool = fixture.delayed();
    let id = pool.create_file("rollback", 0).unwrap().id;
    let data = pattern(STRIPE + 127, 724);
    pool.write_at(id, 0, &data).unwrap();
    pool.shutdown_with_mode(false).unwrap();

    // Model interruption after replacing both data files and before publishing the SQLite update.
    let db = rusqlite::Connection::open(fixture.meta.join("meta.db")).unwrap();
    db.execute(
        "INSERT INTO ssd_undo VALUES (?1, 0, ?2), (?1, -1, ?3)",
        rusqlite::params![id, &data[..STRIPE], &data[STRIPE..]],
    )
    .unwrap();
    drop(db);
    fs::write(fixture.stage(id), vec![0; STRIPE]).unwrap();
    fs::write(fixture.tail(id), vec![0; 11]).unwrap();

    let pool = fixture.delayed();
    assert_read(&pool, id, &data, 0, data.len());
    pool.set_file_size(id, (STRIPE - 20) as u64).unwrap();
    assert_read(&pool, id, &data[..STRIPE - 20], 0, data.len());
    assert!(!fixture.stage(id).exists());
    fixture.assert_no_shards(id);
}

#[test]
fn client_io_stats_exclude_internal_stage_destage_reads() {
    let fixture = Fixture::new();
    let pool = fixture.delayed();
    let id = pool.create_file("copy-only", 0).unwrap().id;
    let data = pattern(2 * STRIPE + 123, 919);

    // Partial chunked write exercises tail read-modify-write and SSD staging.
    pool.write_at(id, 0, &data[..100]).unwrap();
    pool.write_at(id, 100, &data[100..]).unwrap();
    pool.flush_file(id).unwrap();
    pool.drain_cache().unwrap();

    let after_write = pool.stats();
    assert_eq!(after_write.client_bytes_written, data.len() as u64);
    assert_eq!(after_write.client_bytes_read, 0);
    assert!(after_write.stage_bytes_read >= (2 * STRIPE) as u64);

    assert_read(&pool, id, &data, 0, data.len());
    let after_read = pool.stats();
    assert_eq!(after_read.client_bytes_written, data.len() as u64);
    assert_eq!(after_read.client_bytes_read, data.len() as u64);
}

#[test]
fn stat_security_path_and_child_follow_v4_visibility_and_name_rules() {
    // Contract (2026-12-19): stat_security_path and stat_child back the file
    // system's GetSecurityByName and exact child lookups on v4 pools. They must
    // share stat_path's case-insensitive resolution, visible attribute updates,
    // hidden-delete behavior, directory-parent requirement, and invalid-name
    // rejection, returning the same errors as the namespace operations.
    let fixture = Fixture::new();
    let pool = fixture.open();
    let dir = pool.create_dir("Dir", 0x10).unwrap();
    let file = pool.create_file(r"dir\MiXeD.TXT", 0x20).unwrap();

    assert_eq!(
        pool.stat_security_path("").unwrap(),
        (NodeKind::Directory, 0x10)
    );
    assert_eq!(
        pool.stat_security_path("/DIR/mixed.txt").unwrap(),
        (NodeKind::File, 0x20)
    );
    assert_eq!(pool.stat_child(1, "dir").unwrap().id, dir.id);

    let child = pool.stat_child(dir.id, "MIXED.txt").unwrap();
    assert_eq!(child.id, file.id);
    assert_eq!(child.name, "MiXeD.TXT");
    assert_eq!(child.kind, NodeKind::File);
    assert_eq!(child.attributes, 0x20);

    pool.write_at(file.id, 0, b"abcde").unwrap();
    pool.set_file_times_and_attrs(file.id, Some(0x21), Some(11), Some(22), Some(33))
        .unwrap();
    assert_eq!(
        pool.stat_security_path("dir/MIXED.TXT").unwrap(),
        (NodeKind::File, 0x21)
    );
    let updated = pool.stat_child(dir.id, "mixed.txt").unwrap();
    assert_eq!(updated.size, 5);
    assert_eq!(updated.attributes, 0x21);
    assert_eq!(
        (updated.created_ns, updated.modified_ns, updated.accessed_ns),
        (11, 22, 33)
    );

    assert!(matches!(
        pool.stat_security_path("bad*name"),
        Err(PoolError::InvalidPath)
    ));
    assert!(matches!(
        pool.stat_security_path("dir/mixed.txt/nested"),
        Err(PoolError::NotADirectory)
    ));
    assert!(matches!(
        pool.stat_security_path("dir/missing.txt"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(file.id, "child"),
        Err(PoolError::NotADirectory)
    ));
    assert!(matches!(
        pool.stat_child(dir.id, "missing.txt"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(999_999, "missing.txt"),
        Err(PoolError::NotFound)
    ));
    for bad_name in ["", "bad/name", r"bad\name", "bad*name", "trailing."] {
        assert!(
            matches!(
                pool.stat_child(dir.id, bad_name),
                Err(PoolError::InvalidPath)
            ),
            "{bad_name:?} should be rejected before child lookup"
        );
    }

    pool.delete_path("dir/mixed.txt").unwrap();
    assert!(matches!(
        pool.stat_security_path("dir/mixed.txt"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(dir.id, "mixed.txt"),
        Err(PoolError::NotFound)
    ));
    pool.delete_path("dir").unwrap();
    assert!(matches!(
        pool.stat_security_path("dir"),
        Err(PoolError::NotFound)
    ));
    assert!(matches!(
        pool.stat_child(dir.id, "anything"),
        Err(PoolError::NotFound)
    ));
    pool.shutdown().unwrap();
}
