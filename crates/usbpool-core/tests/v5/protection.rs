use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use tempfile::TempDir;
use usbpool_core::v5::codec::{self, Body, Operation};
use usbpool_core::mask::{DOMAIN_STAGE, DOMAIN_STRIPE, DOMAIN_TAIL};
use usbpool_core::{
    rebalance_cancellable, remove_member_cancellable, AutoTierConfig, CacheMode, CompressionCodec,
    PayloadMask, PoolEngine, PoolError, PoolInitOptions, StoredCodec, TransferProgress,
};

const STRIPE: usize = 4096;
const SIGNATURE: &[u8] = b"usbpool-v5-unique-payload-marker";

struct Fixture {
    dir: TempDir,
    meta: PathBuf,
    roots: Vec<PathBuf>,
}

impl Fixture {
    fn new(count: usize, compression: CompressionCodec, payload_mask: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("metadata");
        let roots = (0..count)
            .map(|id| member_path(dir.path(), id))
            .collect::<Vec<_>>();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                compression,
                payload_mask,
                reserve_percent: 0,
                destage_grace_secs: 3600,
                auto_tier: AutoTierConfig {
                    enabled: false,
                    ..Default::default()
                },
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, meta, roots }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            usbpool_core::PoolOpenOptions {
                meta_dir_override: Some(self.meta.clone()),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn add_member(&mut self, id: u32) {
        let path = member_path(self.dir.path(), id as usize);
        assert_eq!(
            PoolEngine::add_member_with_options(&self.meta, &self.roots, &path, false, true)
                .unwrap(),
            id
        );
        self.roots.push(path);
    }

    fn manifest_path(&self, index: usize) -> PathBuf {
        self.roots[index].join("pool.json")
    }

    fn support_fixture(&self) -> crate::support::Fixture {
        crate::support::Fixture {
            temp: tempfile::tempdir().unwrap(),
            roots: self.roots.clone(),
            meta: self.meta.clone(),
        }
    }
}

fn member_path(root: &Path, id: usize) -> PathBuf {
    root.join(format!("disk{id}")).join(".usbpool")
}

fn write(pool: &PoolEngine, name: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

fn assert_read(pool: &PoolEngine, id: u64, offset: usize, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    assert_eq!(
        pool.read_at(id, offset as u64, &mut actual).unwrap(),
        actual.len()
    );
    assert_eq!(actual, expected);
}

fn contains_signature(bytes: &[u8]) -> bool {
    bytes
        .windows(SIGNATURE.len())
        .any(|window| window == SIGNATURE)
}

fn masked_bytes(path: &Path) -> Vec<u8> {
    let bytes = fs::read(path).unwrap();
    assert!(!bytes.is_empty());
    assert!(
        !contains_signature(&bytes),
        "plaintext signature in {}",
        path.display()
    );
    bytes
}

#[test]
fn chacha8_vector_offsets_and_domain_separation() {
    let zero_key = PayloadMask::from_hex(&"0".repeat(64)).unwrap();
    let mut block = [0; 64];
    zero_key.apply(0, 0, 0, 0, &mut block);
    let hex: String = block.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(
        hex,
        concat!(
            "3e00ef2f895f40d67f5bb8e81f09a5a12c840ec3ce9a7f3b181be188ef711a1e",
            "984ce172b9216f419f445367456d5619314a42a3da86b001387bfdb80e0cfe42"
        )
    );

    let key = PayloadMask::random();
    assert_eq!(
        PayloadMask::from_hex(&key.to_hex().to_ascii_uppercase()).unwrap(),
        key
    );
    let id = 1 << 40;
    let secondary = 1 << 45;
    let offset = 1 << 38;
    let original = [0x71; 217];
    let mut encoded = original;
    key.apply(DOMAIN_STRIPE, id, secondary, offset, &mut encoded);
    assert_ne!(encoded, original);
    for (domain, file, stripe) in [
        (DOMAIN_TAIL, id, secondary),
        (DOMAIN_STAGE, id, secondary),
        (DOMAIN_STRIPE, id + (1 << 40), secondary),
        (DOMAIN_STRIPE, id, secondary + (1 << 45)),
    ] {
        let mut other = original;
        key.apply(domain, file, stripe, offset, &mut other);
        assert_ne!(other, encoded);
    }
    let mut partial = encoded[61..202].to_vec();
    key.apply(DOMAIN_STRIPE, id, secondary, offset + 61, &mut partial);
    assert_eq!(partial, original[61..202]);
    key.apply(DOMAIN_STRIPE, id, secondary, offset, &mut encoded);
    assert_eq!(encoded, original);
}

#[test]
fn tail_and_sparse_stage_files_are_masked_and_reopen_losslessly() {
    let fixture = Fixture::new(1, CompressionCodec::None, true);
    let pool = fixture.open();
    let mut tail = SIGNATURE.repeat(3);
    let tail_id = write(&pool, "tail", &tail);
    let mut stripe = vec![0x41; STRIPE];
    stripe[47..][..SIGNATURE.len()].copy_from_slice(SIGNATURE);
    let id = write(&pool, "stage", &stripe);
    assert_eq!(
        pool.write_at(id, (3 * STRIPE) as u64, &stripe).unwrap(),
        STRIPE
    );
    pool.flush_all().unwrap();
    // Overwrite published SSD regions to exercise the undo-backed write paths.
    tail[3] = b'!';
    pool.write_at(tail_id, 3, b"!").unwrap();
    pool.write_at(id, 11, b"!").unwrap();
    pool.shutdown_with_mode(false).unwrap();

    // Contract (plan-02 §1.B.3): v5 staging lives in commit-v5-stage.db
    // BLOB columns (dirty.data), masked with DOMAIN_STAGE — there are no
    // tails/*.tail or stage/*.stg files anymore. Both staged files'
    // signature payloads must be absent from the raw stage db bytes.
    let stage_db = fs::read(fixture.meta.join("commit-v5-stage.db")).unwrap();
    assert!(!stage_db.is_empty());
    assert!(
        !contains_signature(&stage_db),
        "plaintext signature in commit-v5-stage.db"
    );
    let mut expected = stripe.clone();
    expected[11] = b'!';
    expected.resize(3 * STRIPE, 0);
    expected.extend_from_slice(&stripe);
    let pool = fixture.open();
    assert_read(&pool, tail_id, 0, &tail);
    assert_read(&pool, tail_id, 5, &tail[5..]);
    assert_read(&pool, id, 0, &expected);
    assert_read(
        &pool,
        id,
        STRIPE - 17,
        &expected[STRIPE - 17..3 * STRIPE + 63],
    );
    pool.shutdown().unwrap();
}

// Contract (plan-02 §1.B.3): every v5 pack payload on USB must be masked
// with DOMAIN_STRIPE at the block level. The file's block set is collected
// through Operation::SetExtents extents (block_id != 0), each BlockRecord
// gives (pack_id, payload_offset, stored_len, valid_len, codec); unmasking
// and decompressing to valid_len must reproduce the exact stripe bytes for
// Raw/Zstd/Lz4.
#[test]
fn raw_and_compressed_packs_mask_the_actual_encoded_extents() {
    for (codec, expected_codec) in [
        (CompressionCodec::None, StoredCodec::Raw),
        (CompressionCodec::Zstd, StoredCodec::Zstd),
        (CompressionCodec::Lz4, StoredCodec::Lz4),
    ] {
        let fixture = Fixture::new(1, codec, true);
        let pool = fixture.open();
        let payload = (0..3)
            .flat_map(|stripe| {
                let mut bytes = vec![b'A' + stripe; STRIPE];
                bytes[127..][..SIGNATURE.len()].copy_from_slice(SIGNATURE);
                bytes
            })
            .collect::<Vec<_>>();
        let id = write(&pool, "usb", &payload);
        let mask =
            PayloadMask::from_hex(pool.manifest().payload_mask_key.as_deref().unwrap()).unwrap();
        pool.shutdown().unwrap();

        // Read the v5 completion log: collect every Group BlockRecord,
        // then map this file's SetExtents extents (in file order) onto
        // their records. Extent order — not log order — gives the stripe
        // index, and each record's own block_id drives the unmask below.
        let log = fs::read(fixture.roots[0].join("commit.v5")).unwrap();
        let mut all_blocks: Vec<codec::BlockRecord> = Vec::new();
        let mut file_extents: Vec<codec::Extent> = Vec::new();
        let mut offset = 0usize;
        while offset < log.len() {
            let header = codec::decode_header(&log[offset..offset + codec::HEADER_LEN]).unwrap();
            let frame = &log[offset..offset + header.total_len];
            if let Body::Commit(ops) = codec::decode(frame, Some(mask)).unwrap().body {
                for op in ops {
                    match op {
                        Operation::SetExtents { file_id, extents, .. } if file_id == id => {
                            file_extents.extend(extents);
                        }
                        Operation::Group(group) => {
                            all_blocks.extend(group.blocks);
                        }
                        _ => {}
                    }
                }
            }
            offset += header.total_len;
        }
        let record_by_id: std::collections::BTreeMap<u64, codec::BlockRecord> = all_blocks
            .into_iter()
            .map(|block| (block.block_id, block))
            .collect();
        let mut block_records: Vec<codec::BlockRecord> = Vec::new();
        for extent in &file_extents {
            if extent.block_id != 0 {
                block_records.push(record_by_id[&extent.block_id].clone());
            }
        }
        assert_eq!(block_records.len(), 3);
        for (index, block) in block_records.into_iter().enumerate() {
            assert_eq!(block.codec, expected_codec);
            // Contract: payload_offset already includes the 44-byte frame
            // header (writer.rs:868 sets it to cursor + STRIPE_HEADER_LEN),
            // so the payload starts exactly at payload_offset.
            let pack = crate::support::pack_path(&fixture.roots[0], block.pack_id);
            let shard = masked_bytes(&pack);
            let start = block.payload_offset as usize;
            let stored = &shard[start..start + block.stored_len as usize];
            let mut stored = stored.to_vec();
            // Contract: writer masks with (DOMAIN_STRIPE, block.id, 0, 0)
            // over the payload only (writer.rs:815-822), where block.id is
            // the freshly allocated block_id (max_block + n). The
            // BlockRecord.block_id carries exactly that id.
            mask.apply(DOMAIN_STRIPE, block.block_id, 0, 0, &mut stored);
            let _ = index;
            // Contract: decompress_stripe requires out_buf.len() ==
            // stripe_size (the full 4096 stripe), not valid_len.
            let mut plain = vec![0; STRIPE];
            usbpool_core::compress::decompress_stripe(expected_codec, &stored, STRIPE, &mut plain)
                .unwrap();
            assert_eq!(plain[..block.valid_len as usize], payload[index * STRIPE..][..STRIPE]);
        }
        let pool = fixture.open();
        assert_read(&pool, id, 0, &payload);
        // Consecutive unaligned reads cross stripe boundaries and use read-ahead.
        for offset in (17..payload.len()).step_by(613) {
            assert_read(
                &pool,
                id,
                offset,
                &payload[offset..(offset + 613).min(payload.len())],
            );
        }
        pool.shutdown().unwrap();
    }
}

#[test]
fn masked_data_survives_partial_writes_compaction_and_membership_changes() {
    let mut fixture = Fixture::new(1, CompressionCodec::None, true);
    let pool = fixture.open();
    let mut data = vec![0x3a; 300 * STRIPE];
    let id = write(&pool, "large", &data);
    let small_id = write(&pool, "small", SIGNATURE);
    pool.drain_cache().unwrap();
    let support = fixture.support_fixture();
    let packs = crate::support::file_packs(&support, id);
    let initial: u64 = packs.iter().map(|p| fs::metadata(p).unwrap().len()).sum();

    data[31..270 * STRIPE + 31].fill(0x29);
    pool.write_at(id, 31, &data[31..270 * STRIPE + 31]).unwrap();
    pool.drain_cache().unwrap();
    let appended = 271 * (STRIPE as u64 + 44);
    let now: u64 = packs.iter().map(|p| fs::metadata(p).unwrap().len()).sum();
    assert!(now <= initial + appended - 1024 * 1024);
    assert_read(&pool, id, 0, &data);

    data.truncate(2 * STRIPE + 73);
    pool.set_file_size(id, data.len() as u64).unwrap();
    let offset = 6 * STRIPE + 23;
    data.resize(offset, 0);
    data.extend_from_slice(SIGNATURE);
    pool.write_at(id, offset as u64, SIGNATURE).unwrap();
    pool.shutdown().unwrap();

    fixture.add_member(1);
    PoolEngine::rebalance(&fixture.meta, &fixture.roots, |_| {}).unwrap();
    let removed = PoolEngine::remove_member(
        &fixture.meta,
        &fixture.roots,
        usbpool_core::MemberTarget::Id(0),
        |_| {},
    )
    .unwrap();
    assert!(removed.moved_stripes > 0);
    fixture.roots.remove(0);
    let pool = fixture.open();
    assert_read(&pool, id, 0, &data);
    assert_read(&pool, small_id, 0, SIGNATURE);
    pool.shutdown().unwrap();
}

// Contract: a v5 pool created without payload masking stores plaintext on USB
// (S1-5 migration of the retired legacy_v4_manifest test: v4 pools no longer
// exist, so "no key reads/writes unmasked" is verified on a mask=false v5
// pool). The on-disk bytes then contain the signature, yet reads still
// return the exact payload.
#[test]
fn pool_without_mask_key_reads_and_writes_unmasked_data() {
    let fixture = Fixture::new(1, CompressionCodec::None, false);
    let path = fixture.manifest_path(0);
    let manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(manifest["format_version"], 5);
    assert!(manifest.get("payload_mask_key").is_none());
    // Contract: the fixture creates a WriteBack pool, so reopen through the
    // normal WriteBack path (a WriteThrough open of a pool with a v5 stage
    // is InvalidPoolState by design).
    let pool = fixture.open();
    let mut payload = SIGNATURE.repeat(STRIPE.div_ceil(SIGNATURE.len()) + 2);
    let id = write(&pool, "legacy", &payload);
    pool.flush_file(id).unwrap();
    // Contract (plan-02 §1.B.3): without a mask key the durable bytes stay
    // plaintext. flush_file publishes to RAM->stage; the stage db may hold
    // only the tail, so witness the plaintext on the published packs below
    // (checked after shutdown) rather than the stage db alone.
    pool.shutdown().unwrap();
    let support = fixture.support_fixture();
    let packs = crate::support::file_packs(&support, id);
    assert!(packs.iter().any(|p| contains_signature(&fs::read(p).unwrap())));

    let pool = fixture.open();
    assert_read(&pool, id, 0, &payload);
    payload[19..24].copy_from_slice(b"patch");
    pool.write_at(id, 19, b"patch").unwrap();
    pool.shutdown().unwrap();
    let pool = fixture.open();
    assert_read(&pool, id, 0, &payload);
    pool.shutdown().unwrap();
}

fn pool_write_through(fixture: &Fixture) -> PoolEngine {
    PoolEngine::open_with_options(
        &fixture.roots,
        usbpool_core::PoolOpenOptions {
            meta_dir_override: Some(fixture.meta.clone()),
            cache_mode_override: Some(CacheMode::WriteThrough),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn invalid_or_mismatched_mask_keys_are_rejected() {
    let fixture = Fixture::new(2, CompressionCodec::None, true);
    let path = fixture.manifest_path(0);
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    manifest["payload_mask_key"] = "g".repeat(64).into();
    fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(matches!(
        PoolEngine::open_with_options(
            &fixture.roots,
            usbpool_core::PoolOpenOptions {
                meta_dir_override: Some(fixture.meta.clone()),
                ..Default::default()
            },
        ),
        Err(PoolError::InvalidConfig(_))
    ));
    manifest["payload_mask_key"] = "0".repeat(64).into();
    fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(matches!(
        PoolEngine::open_with_options(
            &fixture.roots,
            usbpool_core::PoolOpenOptions {
                meta_dir_override: Some(fixture.meta.clone()),
                ..Default::default()
            },
        ),
        Err(PoolError::MemberMismatch(_))
    ));
}

// Contract (plan-02 §1.B.3): v5 maintenance is copy-and-switch offline. With
// at least two parity groups, cancelling remove_member mid-copy must leave
// the source pool byte-exact (the switch never published), and the retry
// must copy the full stripe count (report.moved_stripes == total).
#[test]
fn maintenance_cancellation_preserves_committed_moves_and_allows_retry() {
    let mut fixture = Fixture::new(3, CompressionCodec::None, true);
    let pool = fixture.open();
    let mut data = Vec::new();
    let mut ids = Vec::new();
    // Eight files, each drained separately, guarantee several parity groups.
    for file in 0..8 {
        let payload = vec![0xa4 + file as u8; 2 * STRIPE + 17];
        let id = write(&pool, &format!("evacuate-{file}"), &payload);
        pool.sync_usb(id).unwrap();
        data.extend_from_slice(&payload);
        ids.push(id);
    }
    pool.shutdown().unwrap();
    fixture.add_member(3);
    let cancel = AtomicBool::new(true);
    assert!(matches!(
        rebalance_cancellable(&fixture.meta, &fixture.roots, &cancel, |_| panic!(
            "already cancelled"
        )),
        Err(PoolError::Cancelled)
    ));
    cancel.store(false, Ordering::Release);
    rebalance_cancellable(&fixture.meta, &fixture.roots, &cancel, |_| {}).unwrap();

    let mut completed = TransferProgress::default();
    let result = remove_member_cancellable(
        &fixture.meta,
        &fixture.roots,
        usbpool_core::MemberTarget::Id(0),
        &cancel,
        |progress| {
            completed = progress;
            cancel.store(true, Ordering::Release);
        },
    );
    assert!(matches!(result, Err(PoolError::Cancelled)));

    // Contract: a cancelled remove leaves every source file readable; the
    // retry below must still complete the move and preserve every byte.
    let pool = fixture.open();
    let mut remaining = data.as_slice();
    for &id in &ids {
        let len = 2 * STRIPE + 17;
        assert_read(&pool, id, 0, &remaining[..len]);
        remaining = &remaining[len..];
    }
    pool.shutdown().unwrap();

    cancel.store(false, Ordering::Release);
    let report = remove_member_cancellable(
        &fixture.meta,
        &fixture.roots,
        usbpool_core::MemberTarget::Id(0),
        &cancel,
        |_| {},
    )
    .unwrap();
    assert_eq!(report.removed_member_id, Some(0));
    assert_eq!(report.moved_stripes, completed.total_stripes);
    fixture.roots.remove(0);
    let pool = fixture.open();
    let mut remaining = data.as_slice();
    for &id in &ids {
        let len = 2 * STRIPE + 17;
        assert_read(&pool, id, 0, &remaining[..len]);
        remaining = &remaining[len..];
    }
    pool.shutdown().unwrap();
}

#[cfg(windows)]
#[test]
fn windows_sets_directory_protection_on_init_and_add() {
    use std::os::windows::fs::MetadataExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_HIDDEN, FILE_ATTRIBUTE_NOT_CONTENT_INDEXED,
    };

    let mut fixture = Fixture::new(1, CompressionCodec::None, true);
    fixture.add_member(1);
    let flags = FILE_ATTRIBUTE_HIDDEN | FILE_ATTRIBUTE_NOT_CONTENT_INDEXED;
    for root in &fixture.roots {
        assert_eq!(fs::metadata(root).unwrap().file_attributes() & flags, flags);
    }
    assert_ne!(
        fs::metadata(&fixture.meta).unwrap().file_attributes() & FILE_ATTRIBUTE_NOT_CONTENT_INDEXED,
        0
    );
}
