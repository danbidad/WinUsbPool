use super::support::independent_identity;
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Instant};
use usbpool_core::{
    v6::{meta_db::META_DB_FILE, SLAB_DISK_BYTES},
    CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode, CLUSTER_SIZE,
};

const GIB: u64 = 1024 * 1024 * 1024;
const MEMBER_GIB: [u64; 8] = [15, 15, 15, 30, 57, 57, 57, 57];
const CHUNK: usize = 4 * 1024 * 1024;

struct Retained {
    name: String,
    size: u64,
    hash: [u8; 32],
}

fn write_file(pool: &PoolEngine, name: &str, size: u64, buffer: &mut [u8]) -> Retained {
    let id = pool.create_file(name, 0).unwrap().id;
    let mut hash = Sha256::new();
    let mut offset = 0;
    let start = Instant::now();
    let mut milestone = 4 * GIB;
    while offset < size {
        let count = (size - offset).min(buffer.len() as u64) as usize;
        buffer[..8].copy_from_slice(&offset.to_le_bytes());
        buffer[8..8 + name.len()].copy_from_slice(name.as_bytes());
        assert_eq!(
            pool.write_at(id, offset, &buffer[..count])
                .unwrap_or_else(|e| panic!("{name} at {offset}/{size}: {e}")),
            count
        );
        hash.update(&buffer[..count]);
        offset += count as u64;
        if offset >= milestone {
            eprintln!(
                "{name}: {offset}/{size} bytes in {:.1}s",
                start.elapsed().as_secs_f64()
            );
            milestone += 4 * GIB;
        }
    }
    pool.flush_file(id)
        .unwrap_or_else(|e| panic!("flush {name}: {e}"));
    Retained {
        name: name.to_owned(),
        size,
        hash: hash.finalize().into(),
    }
}

fn verify(pool: &PoolEngine, file: &Retained, buffer: &mut [u8]) {
    let entry = pool.stat_path(&file.name).unwrap();
    assert_eq!(entry.size, file.size);
    let mut hash = Sha256::new();
    let mut offset = 0;
    while offset < entry.size {
        let count = (entry.size - offset).min(buffer.len() as u64) as usize;
        assert_eq!(
            pool.read_at(entry.id, offset, &mut buffer[..count])
                .unwrap(),
            count
        );
        hash.update(&buffer[..count]);
        offset += count as u64;
    }
    let actual: [u8; 32] = hash.finalize().into();
    assert_eq!(actual, file.hash, "{}", file.name);
}

fn mapped_bytes(db: &Connection) -> u64 {
    let clusters: u64 = db
        .query_row(
            "SELECT COALESCE(sum(cluster_len), 0) FROM file_extents",
            [],
            |row| row.get(0),
        )
        .unwrap();
    clusters * CLUSTER_SIZE as u64
}

fn saturation(root: &Path, divisor: u64) {
    let start = Instant::now();
    let roots: Vec<_> = (1..=MEMBER_GIB.len())
        .map(|index| root.join(format!("WUP{index}")))
        .collect();
    let meta = root.join("meta");
    let requested = MEMBER_GIB.map(|gib| gib * GIB / divisor);
    let identities: std::collections::BTreeMap<_, _> = roots
        .iter()
        .enumerate()
        .map(|(id, root)| {
            (
                root.clone(),
                independent_identity(&format!("commercial-{id}")),
            )
        })
        .collect();
    let open = |ram_cache_bytes_override| {
        PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                cache_mode_override: Some(CacheMode::WriteThrough),
                device_identity_overrides: identities.clone(),
                ram_cache_bytes_override,
                ..Default::default()
            },
        )
        .unwrap()
    };
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: RaidMode::Raid5,
            meta_dir: Some(meta.clone()),
            reserve_percent: 0,
            device_identity_overrides: identities.clone(),
            member_quotas_bytes: requested
                .into_iter()
                .enumerate()
                .map(|(id, quota)| (id as u32, quota))
                .collect(),
            ..Default::default()
        },
    )
    .unwrap();
    let mut pool = open(None);
    let space = pool.volume_space().unwrap();
    for member in &space.members {
        assert_eq!(
            member.usable_total_bytes,
            requested[member.member_id as usize]
        );
    }
    let total = space.effective_total_bytes;
    eprintln!(
        "commercial capacity: logical={total} physical={} bytes",
        space.physical_usable_total_bytes
    );

    let mut seed = 0xf53a_901e_4e87_acb1_u64;
    let mut buffer = vec![0; CHUNK];
    for word in buffer.chunks_exact_mut(8) {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        word.copy_from_slice(&seed.to_le_bytes());
    }
    let mut retained = Vec::new();
    let mut retained_bytes = 0;
    for target in [30, 60, 90] {
        let long_size = (total / 20 / CLUSTER_SIZE as u64) * CLUSTER_SIZE as u64;
        let long_name = format!("retained-{target}");
        retained.push(write_file(&pool, &long_name, long_size, &mut buffer));
        retained_bytes += long_size;
        let mirror_name = format!("mirror-{target}");
        let mirror_id = pool.create_file(&mirror_name, 0).unwrap().id;
        let mut mirror_data = vec![target as u8; CLUSTER_SIZE];
        pool.write_at(mirror_id, 0, &mirror_data).unwrap();
        pool.flush_file(mirror_id).unwrap();
        retained_bytes += CLUSTER_SIZE as u64;
        assert!(pool.stats().slabs_large > 0 && pool.stats().slabs_small > 0);

        let db =
            Connection::open_with_flags(meta.join(META_DB_FILE), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let width: u8 = db
            .query_row(
                "SELECT k FROM slabs WHERE kind=0 ORDER BY slab_id LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            width,
            if divisor == 240 { 4 } else { 5 },
            "initial L slab width"
        );

        drop(db);
        // Retained files exercise sequential L placement. Fill to the target
        // with S placement so claiming a whole new L slab cannot jump past it.
        pool.shutdown().unwrap();
        drop(pool);
        pool = open(Some(0));
        let db =
            Connection::open_with_flags(meta.join(META_DB_FILE), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        buffer.fill(0x6d);
        let short_name = format!("install-{target}");
        let short_id = pool.create_file(&short_name, 0).unwrap().id;
        let mut short_size = 0;
        loop {
            let space = pool.volume_space().unwrap();
            let occupied = space.effective_total_bytes - space.effective_free_bytes;
            let target_bytes = (space.effective_total_bytes * target / 100)
                .div_ceil(CLUSTER_SIZE as u64)
                * CLUSTER_SIZE as u64;
            if occupied >= target_bytes {
                break;
            }
            let count = (target_bytes - occupied).min(buffer.len() as u64) as usize;
            assert_eq!(
                pool.write_at(short_id, short_size, &buffer[..count])
                    .unwrap_or_else(|error| panic!("{short_name} at {short_size}: {error}")),
                count
            );
            short_size += count as u64;
            pool.flush_file(short_id).unwrap();
        }
        pool.flush_file(short_id).unwrap();
        let occupied = retained_bytes + short_size;
        let patch = vec![target as u8; CLUSTER_SIZE];
        let patch_offset = (short_size / 2 / CLUSTER_SIZE as u64) * CLUSTER_SIZE as u64;
        assert_eq!(
            pool.write_at(short_id, patch_offset, &patch).unwrap(),
            patch.len()
        );
        pool.flush_file(short_id).unwrap();
        let mut patched = vec![0; patch.len()];
        assert_eq!(
            pool.read_at(short_id, patch_offset, &mut patched).unwrap(),
            patch.len()
        );
        assert_eq!(patched, patch);

        let peak = pool.volume_space().unwrap();
        let used = peak.effective_total_bytes - peak.effective_free_bytes;
        assert_eq!(mapped_bytes(&db), occupied, "mapped payload at {target}%");
        let actual_percent = used as f64 * 100.0 / peak.effective_total_bytes as f64;
        assert!(
            (actual_percent - target as f64).abs() <= 5.0,
            "target={target} actual={actual_percent:.2}%"
        );
        let stats = pool.stats();
        let slabs = stats.slabs_large + stats.slabs_small;
        let member_slab_files = stats.physical_usb_bytes / SLAB_DISK_BYTES;
        eprintln!(
            "target={target}% payload={occupied} used={used} ({:.2}%) slabs={slabs} member_slab_files={member_slab_files} elapsed={:.2}s",
            actual_percent,
            start.elapsed().as_secs_f64()
        );
        if target == 90 && divisor < 240 {
            // Count the member files contributed by every RAID slab.
            assert!(
                member_slab_files >= 100,
                "expected at least 100 member slab files"
            );
        }
        let patch_offset = CLUSTER_SIZE / 2;
        let patch = [0xaf; 23];
        pool.write_at(mirror_id, patch_offset as u64, &patch)
            .unwrap();
        pool.flush_file(mirror_id).unwrap();
        mirror_data[patch_offset..patch_offset + patch.len()].copy_from_slice(&patch);
        retained.push(Retained {
            name: mirror_name,
            size: CLUSTER_SIZE as u64,
            hash: Sha256::digest(&mirror_data).into(),
        });

        pool.delete_path(&short_name).unwrap();
        let deleted = pool.volume_space().unwrap();
        assert_eq!(mapped_bytes(&db), retained_bytes);
        assert!(deleted.effective_free_bytes >= peak.effective_free_bytes);
        assert_eq!(
            deleted.physical_usable_free_bytes,
            peak.physical_usable_free_bytes
        );
        let removed = pool.compact_slabs(30).unwrap();
        let after = pool.volume_space().unwrap();
        let lost = short_size;
        let recovered = occupied - mapped_bytes(&db);
        drop(db);
        let rate = recovered as f64 * 100.0 / lost as f64;
        eprintln!(
            "target={target}% reclaimed={recovered}/{lost} ({rate:.2}%) physical_reclaimed={} removed_slabs={removed} elapsed={:.2}s",
            after.physical_usable_free_bytes.saturating_sub(peak.physical_usable_free_bytes),
            start.elapsed().as_secs_f64()
        );
        assert!(recovered * 100 >= lost * 95, "recovery rate {rate:.2}%");
        assert!(removed > 0);
        assert!(after.physical_usable_free_bytes > deleted.physical_usable_free_bytes);
        pool.shutdown().unwrap();
        drop(pool);
        pool = open(None);
        assert!(pool.stat_path(&short_name).is_err());
        for file in &retained {
            verify(&pool, file, &mut buffer);
        }
    }
    pool.shutdown().unwrap();
    eprintln!(
        "verified {} retained bytes in {:.2}s",
        retained_bytes,
        start.elapsed().as_secs_f64()
    );
}

#[test]
fn commercial_scaled() {
    let scratch = tempfile::tempdir().unwrap();
    saturation(scratch.path(), 240);
}

fn commercial_on_scratch_disk(divisor: u64) {
    let root = std::env::var_os("USBPOOL_LARGE_TEST_DIR")
        .expect("USBPOOL_LARGE_TEST_DIR must name the test scratch directory");
    let root = Path::new(&root);
    assert!(root.is_absolute(), "the test scratch path must be absolute");
    let name = root
        .file_name()
        .expect("the scratch path must name a directory");
    let scratch = tempfile::Builder::new()
        .prefix(name)
        .rand_bytes(0)
        .tempdir_in(root.parent().unwrap())
        .expect("the scratch directory must be new");
    saturation(scratch.path(), divisor);
    scratch
        .close()
        .expect("remove commercial scratch directory");
}

#[test]
#[ignore = "requires USBPOOL_LARGE_TEST_DIR and at least 60 GiB free for slabs, metadata and staging"]
fn commercial_tens_of_gib() {
    // The member quotas total 50.5 GiB, giving about 25 GiB initial logical capacity.
    commercial_on_scratch_disk(6);
}

#[test]
#[ignore = "commercial_250gib"]
fn commercial_250gib() {
    commercial_on_scratch_disk(1);
}
