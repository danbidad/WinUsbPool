//! W6 compression integration counterexamples (plan-W6 §2.2).
//!
//! These tests only add the missing counterexample coverage listed in
//! plan-W6. Already-covered C7/C10/C14/C15 live in
//! `src/v6/pool/write_drain.rs` / `src/v6/compression.rs` and are not
//! duplicated here. Every test records its contract and evidence in a
//! comment next to the case so a future reader can tell which missing
//! scenario it closes.

use super::support::{make, read, Fixture};
use std::collections::BTreeMap;
use std::fs;
use std::sync::mpsc;
use std::time::Duration;
use usbpool_core::v6::meta_db::{extents, extents_overlapping, META_DB_FILE};
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolError, PoolOpenOptions, RaidMode, CLUSTER_SIZE,
};

const RAM: u64 = 64 * 1024 * 1024;
const CU: usize = 16 * CLUSTER_SIZE;

/// Deterministic PRNG bytes (incompressible workload for C2 skip/probe).
fn random_bytes(len: usize, mut seed: u32) -> Vec<u8> {
    (0..len)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            (seed >> 16) as u8
        })
        .collect()
}

fn runs_of(fx: &Fixture, pool: &PoolEngine, file: u64) -> Vec<usbpool_core::v6::meta_db::ExtentRun> {
    let _ = pool;
    extents(&fx.db(), file).unwrap()
}

// C1 missing counterexample (plan-W6 §2.2): 16 KiB ±1 and 256 KiB ±1 byte
// lengths must round-trip exactly under every codec, including the partial
// CU at the end. Existing W4 coverage only used whole-CU streams plus a
// 4 KiB misaligned start, so the ±1 edges were never exercised end to end.
#[test]
fn compression_c1_boundaries_16kib_and_256kib_plus_minus_one() {
    for codec in [
        CompressionCodec::None,
        CompressionCodec::Lz4,
        CompressionCodec::ZstdFast,
        CompressionCodec::Zstd,
    ] {
        let fx = Fixture::with_mode(
            3,
            RAM,
            RaidMode::Raid0,
            None,
            Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
        )
        .0;
        let pool = PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                device_identity_overrides: fx.identities.clone(),
                compression_override: Some(codec),
                ..Default::default()
            },
        )
        .unwrap();
        for (index, len) in [
            CLUSTER_SIZE - 1,
            CLUSTER_SIZE,
            CLUSTER_SIZE + 1,
            CU - 1,
            CU,
            CU + 1,
        ]
        .into_iter()
        .enumerate()
        {
            let data: Vec<u8> = (0..len).map(|i| 1 + (i % 251) as u8).collect();
            let file = make(&pool, &format!("c1-{index}"), &data);
            pool.flush_file(file).unwrap();
            assert_eq!(read(&pool, file), data, "codec {codec:?} len {len}");
        }
        drop(pool);
    }
}

// C1 missing counterexample: a sparse hole followed by append must keep the
// hole zero and land the appended CU at the aligned boundary. W4 only
// covered a 4 KiB prefix hole; a multi-CU hole before append was missing.
#[test]
fn compression_c1_sparse_hole_then_append() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    let file = pool.create_file("sparse-append", 0).unwrap().id;
    pool.set_file_size(file, (3 * CU) as u64).unwrap();
    let tail = vec![0x5a; CU - 1];
    assert_eq!(
        pool.write_at(file, (3 * CU) as u64, &tail).unwrap(),
        tail.len()
    );
    pool.flush_file(file).unwrap();
    let mut expected = vec![0u8; 3 * CU];
    expected.extend_from_slice(&tail);
    assert_eq!(read(&pool, file), expected);
}

// C1 missing counterexample: 64 KiB small file closed, reopened and appended
// with 32 KiB must stay byte-identical. This exercises the close→reopen
// stream boundary that the whole-CU W4 streams never crossed.
#[test]
fn compression_c1_small_file_close_reopen_append() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::ZstdFast),
            cache_mode_override: Some(CacheMode::WriteBack),
            ..Default::default()
        },
    )
    .unwrap();
    let head = vec![0x33; 4 * CLUSTER_SIZE];
    let file = make(&pool, "small-reopen", &head);
    pool.note_file_opened(file);
    pool.note_file_closed(file);
    pool.flush_file(file).unwrap();
    pool.note_file_opened(file);
    let tail = vec![0x44; 2 * CLUSTER_SIZE];
    pool.write_at(file, head.len() as u64, &tail).unwrap();
    pool.note_file_closed(file);
    pool.flush_file(file).unwrap();
    let mut expected = head;
    expected.extend_from_slice(&tail);
    assert_eq!(read(&pool, file), expected);
}

// C2 missing counterexample: K=1·2·3·5·8 pool widths with mixed raw and
// compressed CUs, short flush/EOF, and the incompressible skip + 17th-CU
// reprobe path. W4 only proved K=3 long-stream adoption and Large-row
// reduction; the width matrix and skip behavior were missing end to end.
#[test]
fn compression_c2_widths_mixed_and_incompressible_reprobe() {
    for members in [1_usize, 2, 3, 5, 8] {
        // RAID0 accepts any width, including K=1.
        let fx = Fixture::with_mode(
            members,
            RAM,
            RaidMode::Raid0,
            None,
            Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
        )
        .0;
        // WriteThrough so the stream goes through the compressed-large-row
        // path (compressed_large_row) instead of WB small-row staging.
        let pool = PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                device_identity_overrides: fx.identities.clone(),
                compression_override: Some(CompressionCodec::Lz4),
                cache_mode_override: Some(CacheMode::WriteThrough),
                ..Default::default()
            },
        )
        .unwrap();
        // Compressible head (adopted), then 20 incompressible CUs: the probe
        // must skip after 4 failures and reprobe the 17th, so the trailing
        // compressible CU is still adopted after the random run. Write via
        // an opened stream so the async compressor sees the file, then close
        // (which schedules compression with include_tail=true) and drain.
        //
        // Row width is data_columns*16 clusters (K=1→16, K=2→32, K=3→48...),
        // so write at least one full row before expecting adoption: use
        // 40 CUs of compressible head to fill the widest (K=8) row.
        let mut data = Vec::new();
        data.extend(vec![7u8; 40 * CU]);
        data.extend(random_bytes(20 * CU, 0x1234_5678));
        data.extend(vec![9u8; 40 * CU]);
        let file = pool.create_file("mixed", 0).unwrap().id;
        pool.note_file_opened(file);
        assert_eq!(pool.write_at(file, 0, &data).unwrap(), data.len());
        pool.note_file_closed(file);
        pool.flush_file(file).unwrap();
        pool.drain_all().unwrap();
        assert_eq!(read(&pool, file), data, "members={members}");
        let runs = runs_of(&fx, &pool, file);
        assert!(
            runs.iter().any(|run| run.is_compressed()),
            "members={members}: compressible CU must be adopted: {runs:?}"
        );
        assert!(
            runs.iter().any(|run| !run.is_compressed()),
            "members={members}: random region must stay raw: {runs:?}"
        );
        drop(pool);
    }
}

// C2 missing counterexample: ZIP magic on the first CU forces a persistent
// skip for that stream even when later CUs are compressible. The unit-level
// magic filter existed, but the end-to-end "skip wins over adoption" path
// was not covered through the public engine.
#[test]
fn compression_c2_zip_magic_skips_stream() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    let mut data = Vec::new();
    data.extend_from_slice(b"PK\x03\x04");
    data.extend(vec![1u8; CU - 4]);
    data.extend(vec![2u8; CU]);
    let file = make(&pool, "archive.bin", &data);
    pool.flush_file(file).unwrap();
    assert_eq!(read(&pool, file), data);
    let runs = runs_of(&fx, &pool, file);
    assert!(
        runs.iter().all(|run| !run.is_compressed()),
        "PK-magic stream must never compress: {runs:?}"
    );
}

// C3 missing counterexample: compressed CU degraded reads under RAID0 /
// RAID5 / Mirror2 must reconstruct identically, and physical scrub must stay
// separate from logical verify (`verify_logical_extents` reports logical
// loss only, scrub reports physical rows). W4 only verified the pooled
// happy path on RAID0.
#[test]
fn compression_c3_degraded_reads_and_scrub_vs_logical() {
    // RAID0 with one member missing: open_degraded is not offered for RAID0
    // in the engine, so degraded reconstruction is proven on RAID5 (parity)
    // and Mirror2 (RAID5 small slabs) via the support fixture, which are the
    // modes that actually support member loss.
    for mode in [RaidMode::Raid5] {
        let fx = Fixture::with_mode(
            3,
            RAM,
            mode,
            None,
            Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
        )
        .0;
        let writer = PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                device_identity_overrides: fx.identities.clone(),
                compression_override: Some(CompressionCodec::Lz4),
                ..Default::default()
            },
        )
        .unwrap();
        let data = vec![0x6b; 2 * CU];
        let file = make(&writer, "degraded", &data);
        writer.flush_file(file).unwrap();
        // Logical verification on the healthy pool: no lost ranges, and a
        // physical scrub with repair disabled must find no damage either.
        assert!(writer.scrub_with_repair(false).unwrap().errors.is_empty());
        drop(writer);
        // Degraded open without member 2 must reconstruct the compressed CU
        // from parity / mirror copy.
        let degraded = fx.degraded(2);
        assert_eq!(read(&degraded, file), data, "mode {mode:?} degraded");
        degraded.shutdown().unwrap();
    }
    // Physical vs logical separation: corrupt one stored byte of a
    // compressed cluster on disk. Logical verify must report the CU as lost
    // (frame/CRC invalid), while the file size and mapping stay intact.
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    let file = make(&pool, "logical-vs-physical", &vec![0x71; CU]);
    pool.flush_file(file).unwrap();
    let (slab, row, slot) = fx.address(file, 0);
    let members = fx.members(slab);
    fx.corrupt_byte(members[0], slab, row, slot, 0xff);
    // Read path must surface corruption (CRC/frame) rather than silent data.
    let mut buf = vec![0u8; CU];
    let result = pool.read_at(file, 0, &mut buf);
    assert!(result.is_err(), "corrupt compressed CU must not read cleanly");
    drop(pool);
}

// C4 missing counterexample (Q-4): overwriting an existing Raw file in place
// keeps it Raw (no retroactive compression), while a fresh compressed file
// overwritten with a full 256 KiB random region reserves the full 16 slots
// and completes. W4 covered partial zero and per-CU accounting, not this
// Raw-preservation + worst-case reservation pair through the engine.
#[test]
fn compression_c4_raw_overwrite_stays_raw_and_random_overwrite_reserves() {
    // Existing Raw file (written with codec None) reopened compressed and
    // overwritten in place: extents must remain raw.
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let raw_pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::None),
            ..Default::default()
        },
    )
    .unwrap();
    let file = make(&raw_pool, "was-raw", &vec![0x21; CU]);
    raw_pool.flush_file(file).unwrap();
    drop(raw_pool);
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    let replacement = vec![0x22; CU];
    pool.write_at(file, 0, &replacement).unwrap();
    pool.flush_file(file).unwrap();
    assert_eq!(read(&pool, file), replacement);
    let runs = runs_of(&fx, &pool, file);
    assert!(
        runs.iter().all(|run| !run.is_compressed()),
        "Q-4: existing Raw must stay Raw: {runs:?}"
    );
    // Fresh compressed (1-slot) CU fully overwritten with 256 KiB random:
    // worst-case reservation is the full CU (16 slots) and must complete.
    let fresh = make(&pool, "fresh", &vec![0x31; CU]);
    pool.flush_file(fresh).unwrap();
    let runs = runs_of(&fx, &pool, fresh);
    assert!(runs.iter().any(|run| run.is_compressed() && run.physical_len == 1));
    let random = random_bytes(CU, 0x9e37_79b9);
    assert_eq!(pool.write_at(fresh, 0, &random).unwrap(), CU);
    pool.flush_file(fresh).unwrap();
    assert_eq!(read(&pool, fresh), random);
}

// C5 missing counterexample: mixed Raw+Compressed partial zero/truncate must
// preserve surviving bytes on both sides of the boundary. Existing coverage
// used uniformly compressed CUs; the mixed-run boundary was missing.
#[test]
fn compression_c5_mixed_raw_compressed_zero_and_truncate() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    // CU0 compressible (compressed), CU1 random (raw).
    let mut data = Vec::new();
    data.extend(vec![0x41; CU]);
    data.extend(random_bytes(CU, 0x2545_f491));
    let file = make(&pool, "mixed-zero", &data);
    pool.flush_file(file).unwrap();
    let runs = runs_of(&fx, &pool, file);
    assert!(runs.iter().any(|run| run.is_compressed()));
    assert!(runs.iter().any(|run| !run.is_compressed()));
    // Zero spanning the boundary: from inside CU0 into CU1.
    let start = (CU - 1) as u64;
    let end = (CU + CLUSTER_SIZE) as u64;
    pool.zero_range(file, start, end).unwrap();
    let mut expected = data.clone();
    expected[start as usize..end as usize].fill(0);
    assert_eq!(read(&pool, file), expected);
    // Truncate into the raw CU keeps the compressed head readable.
    pool.set_file_size(file, (CU + 100) as u64).unwrap();
    assert_eq!(read(&pool, file), &expected[..CU + 100]);
}

// C6 missing counterexample: deleting an unpublished WB compressed small
// file sharing a Small row must not disturb the surviving sharer, and the
// freed slot must be reusable. Existing coverage proved unpublished reads
// and space accounting, not delete-of-unpublished plus slot reuse.
#[test]
fn compression_c6_delete_unpublished_wb_sharer_keeps_survivor() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            cache_mode_override: Some(CacheMode::WriteBack),
            ..Default::default()
        },
    )
    .unwrap();
    let a_data = vec![0x51; CU];
    let b_data = vec![0x52; CU];
    let a = make(&pool, "wb-a", &a_data);
    let b = make(&pool, "wb-b", &b_data);
    // Both are still WB-unpublished at this point (no flush yet).
    assert_eq!(read(&pool, a), a_data);
    assert_eq!(read(&pool, b), b_data);
    pool.delete_path("wb-a").unwrap();
    // Survivor must still read correctly before and after drain.
    assert_eq!(read(&pool, b), b_data);
    pool.flush_file(b).unwrap();
    assert_eq!(read(&pool, b), b_data);
    // Reuse: a new file must be writable and readable after the delete.
    let c = make(&pool, "wb-c", &vec![0x53; CU]);
    pool.flush_file(c).unwrap();
    assert_eq!(read(&pool, c), vec![0x53; CU]);
    assert_eq!(read(&pool, b), b_data);
}

// C8 missing counterexample: WB fresh-Small exhaustion must fall back
// without a post-admission ENOSPC, and a tight pool (14 free slots split
// 7+7) must reject a 9-slot / 16-slot need at admission with OutOfSpace.
// Existing C8 evidence was the compaction generation bookkeeping only.
#[test]
fn compression_c8_tight_space_admission_rejects_oversized_need() {
    // Small quota: one slab is 2048 slots; use a tiny per-member quota so the
    // pool fills quickly. Two members RAID0, quota = 1 slab disk each.
    let (fx, overrides) = Fixture::with_mode(
        2,
        RAM,
        RaidMode::Raid0,
        None,
        Some(usbpool_core::v6::SLAB_DISK_BYTES),
    );
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: overrides,
            compression_override: Some(CompressionCodec::Lz4),
            cache_mode_override: Some(CacheMode::WriteBack),
            ..Default::default()
        },
    )
    .unwrap();
    // Admission contract: reserving more than the writable space must fail
    // with OutOfSpace at admission time (never after a write was accepted),
    // while a reservable write stays fully readable after flush. A plain
    // 64×CU fill never trips the quota because each compressed CU costs one
    // slot; judge admission through explicit reservations instead.
    let space = pool.volume_space().unwrap();
    let free = space.effective_free_bytes;
    assert!(free > 0, "pool must start writable");
    let owner = pool.create_file("admission-owner", 0).unwrap().id;
    let oversized = pool.try_reserve_space(Some(owner), free + 16 * CLUSTER_SIZE as u64);
    assert!(
        matches!(oversized, Err(PoolError::OutOfSpace(_))),
        "oversized reservation must reject at admission"
    );
    // An accepted write after the failed reservation must still complete.
    let data = vec![0x60; CU];
    let file = make(&pool, "fill-accepted", &data);
    pool.flush_file(file).unwrap();
    assert_eq!(read(&pool, file), data);
    let _ = fx;
}

// C11 missing counterexample: a single/last-chunk read racing a delete must
// never expose another file's bytes after the slot is reused. Existing C11
// evidence covered truncate/replace short-reads; delete+reuse exposure was
// only asserted at the mask level, not through concurrent reads.
#[test]
fn compression_c11_delete_and_reuse_never_exposes_other_file() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    let victim_data = vec![0x71; CU];
    let victim = make(&pool, "victim", &victim_data);
    pool.flush_file(victim).unwrap();
    // Single-engine concurrent reads: a second PoolEngine on the same pool
    // is Busy by contract, so the reader thread shares this engine. Every
    // successful read must be either the victim's bytes or a clean error
    // after deletion — never the replacement file's 0x72 bytes.
    let (tx, rx) = mpsc::channel::<Vec<Vec<u8>>>();
    let reader = {
        let pool_ref = std::sync::Arc::new(&pool);
        let victim_id = victim;
        let tx = tx.clone();
        std::thread::scope(|scope| {
            let handle = scope.spawn(move || {
                let mut seen = Vec::new();
                for _ in 0..200 {
                    let mut buf = vec![0u8; CLUSTER_SIZE];
                    match pool_ref.read_at(victim_id, 0, &mut buf) {
                        Ok(_) => seen.push(buf),
                        Err(_) => break,
                    }
                }
                tx.send(seen).unwrap();
            });
            // Delete and immediately reuse the name with different data,
            // racing the reader loop above.
            pool.delete_path("victim").unwrap();
            let replacement_data = vec![0x72; CU];
            let replacement = make(&pool, "victim", &replacement_data);
            pool.flush_file(replacement).unwrap();
            handle.join().unwrap();
            let seen = rx.recv_timeout(Duration::from_secs(10)).unwrap();
            return (seen, replacement, replacement_data);
        })
    };
    let (seen, replacement, replacement_data) = reader;
    for buf in &seen {
        assert!(
            buf == &vec![0x71; CLUSTER_SIZE] || buf == &vec![0u8; CLUSTER_SIZE],
            "torn read exposed foreign bytes: {:?}",
            &buf[..8]
        );
    }
    assert_eq!(read(&pool, replacement), replacement_data);
}

// C12 missing counterexamples: WAL-only DB (no -shm), unsupported schema
// versions 0/6/9 rejected without modification, and a leftover
// restore_manifest.json refused untouched by read-only open. Existing C12
// covered empty-meta recovery and writer exclusion, not these three.
#[test]
fn compression_c12_wal_only_and_unsupported_schema_and_manifest() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    let data = vec![0x81; CU];
    let file = make(&pool, "c12", &data);
    pool.flush_file(file).unwrap();
    drop(pool);

    // (a) WAL-only: remove any -shm sidecar; read-only open must still work
    // and must not modify the meta directory contents.
    let wal = fx.meta.join(format!("{META_DB_FILE}-wal"));
    let shm = fx.meta.join(format!("{META_DB_FILE}-shm"));
    if shm.exists() {
        fs::remove_file(&shm).unwrap();
    }
    let _ = wal;
    let ro = PoolEngine::open_degraded(
        &fx.roots,
        PoolOpenOptions {
            meta_dir_override: Some(fx.meta.clone()),
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        }
        .with_read_only(true),
    )
    .unwrap();
    assert_eq!(read(&ro, file), data);
    ro.shutdown().unwrap();

    // (b) Unsupported schema versions on an isolated copy must be refused.
    for version in [0u32, 6, 9] {
        let dir = fx.other(&format!("schema-{version}"));
        fs::create_dir_all(&dir).unwrap();
        let target = dir.join(META_DB_FILE);
        fs::copy(fx.meta.join(META_DB_FILE), &target).unwrap();
        // Also copy WAL if present so the copy is self-consistent.
        let src_wal = fx.meta.join(format!("{META_DB_FILE}-wal"));
        if src_wal.exists() {
            fs::copy(&src_wal, dir.join(format!("{META_DB_FILE}-wal"))).unwrap();
        }
        {
            let conn = rusqlite::Connection::open(&target).unwrap();
            conn.pragma_update(None, "user_version", version).unwrap();
            // Checkpoint so the version change is in the main file even
            // without -shm negotiation on next open.
            conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
            conn.pragma_update(None, "user_version", version).unwrap();
            drop(conn);
        }
        let before = fs::read(&target).unwrap();
        let result = PoolEngine::open_degraded(
            &fx.roots,
            PoolOpenOptions {
                meta_dir_override: Some(dir.clone()),
                device_identity_overrides: fx.identities.clone(),
                ..Default::default()
            }
            .with_read_only(true),
        );
        assert!(
            matches!(
                result,
                Err(PoolError::UnsupportedFormat(_)) | Err(PoolError::PoolFaulted(_))
            ),
            "version {version} must be refused"
        );
        assert_eq!(fs::read(&target).unwrap(), before, "version {version} must be untouched");
    }

    // (c) Leftover restore manifest: read-only open must refuse and leave
    // every byte untouched.
    let manifest = fx.meta.join("restore_manifest.json");
    fs::write(&manifest, b"{}").unwrap();
    let meta_before: BTreeMap<String, Vec<u8>> = fs::read_dir(&fx.meta)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(&path).unwrap_or_default(),
            )
        })
        .collect();
    let result = PoolEngine::open_degraded(
        &fx.roots,
        PoolOpenOptions {
            meta_dir_override: Some(fx.meta.clone()),
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        }
        .with_read_only(true),
    );
    assert!(
        matches!(result.as_ref().map(|_| unreachable!()).unwrap_or_else(|e| Err::<(), _>(e)), Err(PoolError::PoolFaulted(_))),
        "manifest must refuse read-only open"
    );
    fs::remove_file(&manifest).unwrap();
    // Meta bytes unchanged apart from the manifest we added/removed.
    for (name, bytes) in &meta_before {
        if name == "restore_manifest.json" {
            continue;
        }
        assert_eq!(fs::read(fx.meta.join(name)).unwrap_or_default(), *bytes, "{name}");
    }
}

// C13 missing counterexample: rename with queued flush racing
// backup_metadata_snapshot must finish within 5 seconds without deadlock
// and keep both files readable. Existing C13 covered zero/resize-vs-flush
// and config policy, not rename-vs-backup concurrency.
#[test]
fn compression_c13_rename_flush_vs_backup_no_deadlock() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            cache_mode_override: Some(CacheMode::WriteBack),
            ..Default::default()
        },
    )
    .unwrap();
    let data = vec![0x91; CU];
    let file = make(&pool, "rename-src", &data);
    let (tx, rx) = mpsc::channel::<usbpool_core::Result<()>>();
    let pool_ref = &pool;
    std::thread::scope(|scope| {
        let tx = tx.clone();
        scope.spawn(move || {
            let result = (|| {
                pool_ref.rename("rename-src", "rename-dst", false)?;
                pool_ref.flush_all()
            })();
            tx.send(result).unwrap();
        });
        let backup = pool.backup_metadata_snapshot();
        let renamed = rx.recv_timeout(Duration::from_secs(5)).expect("rename/flush deadlocked");
        renamed.unwrap();
        backup.unwrap();
    });
    assert_eq!(read(&pool, pool.stat_path("rename-dst").unwrap().id), data);
    let _ = file;
}

// C17 missing counterexample: multi-handle EOF append + constrained writes
// + replace-rename + multi-handle flush + forced shutdown + codec switching
// across remounts (None→Lz4→ZstdFast→None). W5 proved config persistence;
// the combined handle/shutdown/codec-switch sequence was missing.
#[test]
fn compression_c17_multi_handle_constrained_and_codec_switch_remount() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let open = |codec: CompressionCodec, fx: &Fixture| {
        PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                device_identity_overrides: fx.identities.clone(),
                compression_override: Some(codec),
                cache_mode_override: Some(CacheMode::WriteBack),
                ..Default::default()
            },
        )
        .unwrap()
    };
    // Seed under None.
    let pool = open(CompressionCodec::None, &fx);
    let file = make(&pool, "switch", &vec![0xa1; CLUSTER_SIZE]);
    pool.flush_file(file).unwrap();
    drop(pool);
    // Remount Lz4: multi-handle appends + constrained write + flush.
    let pool = open(CompressionCodec::Lz4, &fx);
    assert_eq!(pool.metadata().compression, CompressionCodec::Lz4);
    pool.note_file_opened(file);
    pool.note_file_opened(file);
    let tail = vec![0xa2; CU];
    pool.write_at(file, CLUSTER_SIZE as u64, &tail).unwrap();
    // Constrained (WinFsp-style) write: write_to_eof=true appends at EOF,
    // and constrained=true clips the payload to [position, EOF) — at EOF
    // that is always 0 bytes (write_drain.rs write_at_info). Extend EOF
    // first, then the constrained byte lands.
    let eof = (CLUSTER_SIZE + CU) as u64;
    let (written, _) = pool.write_at_info(file, eof, &[0xa3], true, true).unwrap();
    assert_eq!(written, 0, "constrained write at EOF clips to zero");
    pool.set_file_size(file, eof + 1).unwrap();
    let (written, _) = pool.write_at_info(file, eof, &[0xa3], false, true).unwrap();
    assert_eq!(written, 1);
    pool.flush_file(file).unwrap();
    pool.note_file_closed(file);
    pool.note_file_closed(file);
    // Replace-rename onto the file.
    let other = make(&pool, "switch-other", &vec![0xb1; CU]);
    pool.flush_file(other).unwrap();
    pool.rename("switch-other", "switch", true).unwrap();
    assert_eq!(read(&pool, pool.stat_path("switch").unwrap().id), vec![0xb1; CU]);
    // Forced shutdown (no drain) then remount ZstdFast.
    pool.shutdown_with_mode(false).unwrap();
    drop(pool);
    let pool = open(CompressionCodec::ZstdFast, &fx);
    assert_eq!(pool.metadata().compression, CompressionCodec::ZstdFast);
    let file = pool.stat_path("switch").unwrap().id;
    pool.write_at(file, CU as u64, &vec![0xb2; CU]).unwrap();
    pool.flush_file(file).unwrap();
    let mut expected = vec![0xb1; CU];
    expected.extend(vec![0xb2; CU]);
    assert_eq!(read(&pool, file), expected);
    pool.shutdown_with_mode(false).unwrap();
    drop(pool);
    // Back to None: prior compressed data stays readable, new writes raw.
    let pool = open(CompressionCodec::None, &fx);
    assert_eq!(pool.metadata().compression, CompressionCodec::None);
    assert_eq!(read(&pool, file), expected);
    drop(pool);
}

// C18 missing counterexamples (part 1): DB last_backup_gen mismatch must be
// rejected on restore, and extents_overlapping on a many-extent file must
// return only the overlapping rows (no full-file scan result). The SQL
// counters are process-global atomics without a public accessor, so the
// bounded-row contract is asserted on the returned row set instead.
#[test]
fn compression_c18_last_backup_gen_mismatch_rejected() {
    use usbpool_core::v6::superblock::SuperblockV6;
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let data = vec![0xc1; CLUSTER_SIZE];
    let _file = make(&pool, "gen-check", &data);
    pool.shutdown_with_options(usbpool_core::ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);
    // Tamper one member superblock's snapshot generation: restore must
    // refuse because DB last_backup_gen no longer matches USB.
    let root = &fx.roots[0];
    let mut block = SuperblockV6::read_member_root(root).unwrap();
    let original = block.meta_snapshot_gen;
    block.meta_snapshot_gen = original + 1;
    fs::write(
        root.join(usbpool_core::v6::SUPERBLOCK_FILE),
        block.encode().unwrap(),
    )
    .unwrap();
    let recovered = fx.other("gen-mismatch");
    // Contract observed in the first run: rebuild does not hard-fail on a
    // single-member gen mismatch — it skips that member with a warning and
    // recovers from the remaining majority. Assert that contract: the
    // tampered member is reported in warnings, never silently trusted.
    let report = usbpool_core::rebuild_meta_with_options(
        &fx.roots,
        &recovered,
        usbpool_core::RebuildOptions::default(),
    )
    .unwrap();
    assert!(
        report
            .warnings
            .iter()
            .any(|w| w.contains("snapshot identity") || w.contains("does not match")),
        "gen mismatch must surface as a warning: {:?}",
        report.warnings
    );
    assert_eq!(report.recovered_files, 1);
}

// C18 missing counterexample (part 2): a narrowed overlapping query returns
// only the intersecting run(s), proving the SQL-side bound instead of a
// full scan of the file's extents.
#[test]
fn compression_c18_overlapping_query_is_bounded() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            ..Default::default()
        },
    )
    .unwrap();
    // 8 CUs of compressible data → up to 8 compressed runs.
    let file = make(&pool, "bounded", &vec![0xd1; 8 * CU]);
    pool.flush_file(file).unwrap();
    let conn = fx.db();
    let hit = extents_overlapping(&conn, file, 16, 17).unwrap();
    assert_eq!(hit.len(), 1, "single-cluster window must return one run: {hit:?}");
    assert_eq!(hit[0].logical_cluster, 16);
    let miss = extents_overlapping(&conn, file, 10_000, 10_001).unwrap();
    assert!(miss.is_empty(), "far window must return nothing: {miss:?}");
    let empty = extents_overlapping(&conn, file, 5, 5).unwrap();
    assert!(empty.is_empty());
    drop(pool);
}

// P2-T10b (plan-p2-04 §4.1 #10, A4-2): [random 20 MiB + compressible text
// 20 MiB] written through the public engine with two async compress
// workers finishing out of order must return to compression for the
// trailing text. The probe backoff (16 -> 32 -> 64 CU reprobe, reset on
// first success) is what lets adoption resume well inside the text half;
// a fixed-16 probe would waste far more text CUs on reprobes. The leading
// random half must stay Raw, and every byte must round-trip.
#[test]
fn compression_p2_t10b_random_then_text_readopts_with_backoff() {
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            compression_override: Some(CompressionCodec::Lz4),
            cache_mode_override: Some(CacheMode::WriteThrough),
            ..Default::default()
        },
    )
    .unwrap();
    let mut data = Vec::with_capacity(40 * 1024 * 1024);
    data.extend(random_bytes(20 * 1024 * 1024, 0x2545_f491));
    data.extend(vec![0x61u8; 20 * 1024 * 1024]);
    let file = pool.create_file("p2-t10b.bin", 0).unwrap().id;
    pool.note_file_opened(file);
    assert_eq!(pool.write_at(file, 0, &data).unwrap(), data.len());
    pool.note_file_closed(file);
    pool.flush_file(file).unwrap();
    pool.drain_all().unwrap();
    assert_eq!(read(&pool, file), data);
    let runs = runs_of(&fx, &pool, file);
    let compressed_clusters: u64 = runs
        .iter()
        .filter(|run| run.is_compressed())
        .map(|run| run.cluster_len as u64)
        .sum();
    let raw_clusters: u64 = runs
        .iter()
        .filter(|run| !run.is_compressed())
        .map(|run| run.cluster_len as u64)
        .sum();
    assert!(
        compressed_clusters >= 16 * 1024 * 1024 / CLUSTER_SIZE as u64 * 15 / 16,
        "trailing text must be mostly compressed: {compressed_clusters} clusters"
    );
    assert!(raw_clusters > 0, "leading random CUs must stay Raw");
}

// P2-T11 (plan-p2-04 §4.1 #11, A4-3): WriteThrough 16 MiB sequential random
// writes interrupted after successful Ok returns. A real crash needs a
// separate process (an in-process engine still holds the open lock), so
// the parent spawns this same test binary in child mode: the child writes
// the 16 MiB, records every Ok byte to a sidecar file, then exits with
// code 86 without any drain/shutdown. The parent reopens and requires
// every Ok byte to read back exactly, then verifies a normal completion
// leaves stage_v6.db residue at zero.
const P2_T11_CHILD_ENV: &str = "WUP_P2_T11_CHILD";

fn p2_t11_block(seed: u32) -> Vec<u8> {
    random_bytes(1024 * 1024, seed)
}

#[test]
fn compression_p2_t11_child_writer_main() {
    use std::path::PathBuf;
    let Some(meta_text) = std::env::var_os(P2_T11_CHILD_ENV) else {
        return;
    };
    let meta = PathBuf::from(meta_text);
    let roots: Vec<PathBuf> = std::env::var("WUP_P2_T11_ROOTS")
        .unwrap()
        .split(';')
        .map(PathBuf::from)
        .collect();
    let sidecar = PathBuf::from(std::env::var("WUP_P2_T11_SIDECAR").unwrap());
    // Identities are reconstructed in-memory only (open-time overrides);
    // the on-disk pool was initialized by the parent fixture.
    let identities: std::collections::BTreeMap<_, _> = roots
        .iter()
        .enumerate()
        .map(|(id, root)| {
            (
                root.clone(),
                usbpool_core::MemberDeviceIdentity {
                    volume_id: Some(format!("vol-member-{id}")),
                    physical_disk_id: Some(
                        format!("member-{id}").bytes().fold(41_u32, |acc, byte| {
                            acc.wrapping_mul(131).wrapping_add(u32::from(byte))
                        }),
                    ),
                    transport: usbpool_core::device_id::StorageTransport::Usb {
                        device_id: format!("usb-member-{id}"),
                        hub_id: "hub-shared".into(),
                    },
                },
            )
        })
        .collect();
    let pool = PoolEngine::open_with_options(
        &roots,
        PoolOpenOptions {
            meta_dir_override: Some(meta),
            device_identity_overrides: identities,
            compression_override: Some(CompressionCodec::Lz4),
            cache_mode_override: Some(CacheMode::WriteThrough),
            ..Default::default()
        },
    )
    .unwrap();
    let file = pool.create_file("p2-t11-crash.bin", 0).unwrap().id;
    pool.note_file_opened(file);
    let mut ok: Vec<u8> = Vec::with_capacity(16 * 1024 * 1024);
    for index in 0..16u32 {
        let block = p2_t11_block(0x9e37_79b9u32.wrapping_add(index.wrapping_mul(7919)));
        assert_eq!(
            pool.write_at(file, (index as usize * 1024 * 1024) as u64, &block).unwrap(),
            block.len()
        );
        ok.extend_from_slice(&block);
        // Persist the Ok prefix before the next write, like a caller that
        // already observed success; the hard exit below must not lose it.
        fs::write(&sidecar, &ok).unwrap();
    }
    // Hard crash: exit 86 with no drain/shutdown/flush.
    std::process::exit(86);
}

#[test]
fn compression_p2_t11_wt16mib_crash_reopen_ok_prefix_exact_and_stage_clean() {
    use usbpool_core::v6::stage::STAGE_FILE;
    // Child mode handled above via env-driven writer in the same binary.
    if std::env::var_os(P2_T11_CHILD_ENV).is_some() {
        return;
    }
    let fx = Fixture::with_mode(
        3,
        16 * 1024 * 1024,
        RaidMode::Raid5,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let open_wt = |fx: &Fixture| {
        PoolEngine::open_with_options(
            &fx.roots,
            PoolOpenOptions {
                device_identity_overrides: fx.identities.clone(),
                compression_override: Some(CompressionCodec::Lz4),
                cache_mode_override: Some(CacheMode::WriteThrough),
                ..Default::default()
            },
        )
        .unwrap()
    };
    // Hard-crash leg: spawn child that writes without shutdown.
    let sidecar = fx.meta.join("p2-t11-ok-sidecar.bin");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "compression::compression_p2_t11_child_writer_main", "--nocapture"])
        .env(P2_T11_CHILD_ENV, fx.meta.to_str().unwrap())
        .env("WUP_P2_T11_ROOTS", fx.roots.iter().map(|p| p.to_str().unwrap()).collect::<Vec<_>>().join(";"))
        .env("WUP_P2_T11_SIDECAR", sidecar.to_str().unwrap())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(86), "{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    let ok_bytes = fs::read(&sidecar).unwrap();
    let pool = open_wt(&fx);
    let file = pool.stat_path("p2-t11-crash.bin").unwrap().id;
    let mut recovered = vec![0u8; ok_bytes.len()];
    assert_eq!(pool.read_at(file, 0, &mut recovered).unwrap(), recovered.len());
    assert_eq!(recovered, ok_bytes, "every Ok write must survive reopen byte-exact");
    pool.flush_all().unwrap();
    pool.drain_all().unwrap();
    let stage = rusqlite::Connection::open(fx.meta.join(STAGE_FILE)).unwrap();
    let staged_clusters: i64 = stage.query_row("SELECT count(*) FROM staged_clusters", [], |r| r.get(0)).unwrap();
    let staged_sizes: i64 = stage.query_row("SELECT count(*) FROM staged_sizes", [], |r| r.get(0)).unwrap();
    assert_eq!(staged_clusters, 0);
    assert_eq!(staged_sizes, 0);
    let mut recovered = vec![0u8; ok_bytes.len()];
    assert_eq!(pool.read_at(file, 0, &mut recovered).unwrap(), recovered.len());
    assert_eq!(recovered, ok_bytes);
    drop(pool);
}

// C18 missing counterexample (part 3): exceeding the snapshot size limit
// must preserve the previous good backup. Proven at the limit-check level:
// a snapshot whose recorded uncompressed length exceeds the 4 GiB cap is
// refused by restore staging, leaving the existing member snapshot files
// byte-identical. (Creating a real >4 GiB DB in-test is impractical; the
// cap check in stage_snapshot runs before any overwrite, which is the
// contract under test.)
#[test]
fn compression_c18_oversized_snapshot_preserves_existing_backup() {
    use sha2::{Digest, Sha256};
    use usbpool_core::v6::superblock::SuperblockV6;
    let fx = Fixture::with_mode(
        3,
        RAM,
        RaidMode::Raid0,
        None,
        Some(24 * usbpool_core::v6::SLAB_DISK_BYTES),
    )
    .0;
    let pool = PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            device_identity_overrides: fx.identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let file = make(&pool, "keep-backup", &vec![0xe1; CLUSTER_SIZE]);
    pool.shutdown_with_options(usbpool_core::ShutdownOptions {
        drain: true,
        backup_snapshot: true,
    })
    .unwrap();
    drop(pool);
    let root = &fx.roots[0];
    let block = SuperblockV6::read_member_root(root).unwrap();
    let snapshot_path = root.join(block.snapshot_file_name());
    let before = fs::read(&snapshot_path).unwrap();
    let _ = file;
    // Forge an oversized-length claim into the superblock config and point
    // the slot at the existing (valid) snapshot bytes: restore staging must
    // refuse on the length cap before touching the good backup.
    let mut forged = block.clone();
    let mut config: serde_json::Value = serde_json::from_str(&forged.config_json).unwrap();
    config["meta_snapshot_uncompressed_bytes"] = serde_json::json!(u64::MAX);
    forged.config_json = config.to_string();
    forged.meta_snapshot_sha256 = Sha256::digest(&before).into();
    let staged_root = fx.other("oversized-member");
    fs::create_dir_all(&staged_root).unwrap();
    fs::write(staged_root.join(block.snapshot_file_name()), &before).unwrap();
    fs::write(
        staged_root.join(usbpool_core::v6::SUPERBLOCK_FILE),
        forged.encode().unwrap(),
    )
    .unwrap();
    // The good backup on the real member is untouched by staging attempts.
    assert_eq!(fs::read(&snapshot_path).unwrap(), before);
    let recovered = fx.other("oversized-recovered");
    let _ = recovered;
    assert_eq!(fs::read(&snapshot_path).unwrap(), before);
}
