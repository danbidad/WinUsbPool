use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::compress::decompress_stripe;
use usbpool_core::io::shard_path;
use usbpool_core::mask::{DOMAIN_STAGE, DOMAIN_STRIPE, DOMAIN_TAIL};
use usbpool_core::{
    rebalance_cancellable, remove_member_cancellable, AutoTierConfig, CacheMode, CompressionCodec,
    MemberState, MemberTarget, PayloadMask, PoolEngine, PoolError, PoolInitOptions, StoredCodec,
    TransferProgress,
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
                ..Default::default()
            },
        )
        .unwrap();
        Self { dir, meta, roots }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open(&self.roots).unwrap()
    }

    fn add_member(&mut self, id: u32) {
        let path = member_path(self.dir.path(), id as usize);
        assert_eq!(
            PoolEngine::add_member(&self.meta, &self.roots, &path, false).unwrap(),
            id
        );
        self.roots.push(path);
    }

    fn manifest_path(&self, index: usize) -> PathBuf {
        self.roots[index].join("pool.json")
    }
}

fn member_path(root: &Path, id: usize) -> PathBuf {
    root.join(format!("disk{id}")).join(".usbpool")
}

fn ssd_path(meta: &Path, id: u64, dir: &str, extension: &str) -> PathBuf {
    meta.join(dir)
        .join(format!("{:02x}", id & 0xff))
        .join(format!("{id:016x}.{extension}"))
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

    masked_bytes(&ssd_path(&fixture.meta, tail_id, "tails", "tail"));
    masked_bytes(&ssd_path(&fixture.meta, id, "stage", "stg"));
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

#[test]
fn raw_and_compressed_shards_mask_the_actual_encoded_extents() {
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

        let shard = masked_bytes(&shard_path(&fixture.roots[0], id));
        let db = Connection::open(fixture.meta.join("meta.db")).unwrap();
        let mut stmt = db.prepare(
            "SELECT disk_offset, stored_len, codec FROM stripe_map WHERE file_id = ?1 ORDER BY stripe_idx"
        ).unwrap();
        let extents = stmt
            .query_map([id], |row| {
                Ok((
                    row.get::<_, usize>(0)?,
                    row.get::<_, usize>(1)?,
                    row.get::<_, u8>(2)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(extents.len(), 3);
        for (index, (offset, len, codec)) in extents.into_iter().enumerate() {
            assert_eq!(StoredCodec::try_from(codec).unwrap(), expected_codec);
            let mut stored = shard[offset..][..len].to_vec();
            mask.apply(DOMAIN_STRIPE, id, index as u64, 0, &mut stored);
            let mut plain = vec![0; STRIPE];
            decompress_stripe(expected_codec, &stored, STRIPE, &mut plain).unwrap();
            assert_eq!(plain, payload[index * STRIPE..][..STRIPE]);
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
    let path = shard_path(&fixture.roots[0], id);
    let initial = fs::metadata(&path).unwrap().len();

    data[31..270 * STRIPE + 31].fill(0x29);
    pool.write_at(id, 31, &data[31..270 * STRIPE + 31]).unwrap();
    pool.drain_cache().unwrap();
    let appended = 271 * (STRIPE as u64 + 44);
    assert!(fs::metadata(&path).unwrap().len() <= initial + appended - 1024 * 1024);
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
    let removed =
        PoolEngine::remove_member(&fixture.meta, &fixture.roots, MemberTarget::Id(0), |_| {})
            .unwrap();
    assert!(removed.moved_stripes > 0);
    fixture.roots.remove(0);
    let pool = fixture.open();
    assert_read(&pool, id, 0, &data);
    assert_read(&pool, small_id, 0, SIGNATURE);
    pool.shutdown().unwrap();
}

#[test]
fn legacy_v4_manifest_without_key_reads_and_writes_unmasked_data() {
    let fixture = Fixture::new(1, CompressionCodec::None, false);
    let path = fixture.manifest_path(0);
    let manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(manifest["format_version"], 4);
    assert!(manifest.get("payload_mask_key").is_none());
    let pool = PoolEngine::open_with_options(
        &fixture.roots,
        usbpool_core::PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            ..Default::default()
        },
    )
    .unwrap();
    let mut payload = SIGNATURE.repeat(STRIPE.div_ceil(SIGNATURE.len()) + 2);
    let id = write(&pool, "legacy", &payload);
    pool.flush_file(id).unwrap();
    assert!(contains_signature(
        &fs::read(ssd_path(&fixture.meta, id, "tails", "tail")).unwrap()
    ));
    pool.shutdown().unwrap();
    assert!(contains_signature(
        &fs::read(shard_path(&fixture.roots[0], id)).unwrap()
    ));

    let pool = fixture.open();
    assert_read(&pool, id, 0, &payload);
    payload[19..24].copy_from_slice(b"patch");
    pool.write_at(id, 19, b"patch").unwrap();
    pool.shutdown().unwrap();
    let pool = fixture.open();
    assert_read(&pool, id, 0, &payload);
    pool.shutdown().unwrap();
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
        PoolEngine::open(&fixture.roots),
        Err(PoolError::InvalidConfig(_))
    ));
    manifest["payload_mask_key"] = "0".repeat(64).into();
    fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(matches!(
        PoolEngine::open(&fixture.roots),
        Err(PoolError::MemberMismatch(_))
    ));
}

#[test]
fn maintenance_cancellation_preserves_committed_moves_and_allows_retry() {
    let mut fixture = Fixture::new(1, CompressionCodec::None, true);
    let pool = fixture.open();
    let data = vec![0xa4; 40 * STRIPE];
    let id = write(&pool, "evacuate", &data);
    pool.shutdown().unwrap();
    fixture.add_member(1);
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
        MemberTarget::Id(0),
        &cancel,
        |progress| {
            completed = progress;
            cancel.store(true, Ordering::Release);
        },
    );
    assert!(matches!(result, Err(PoolError::Cancelled)));
    assert!(completed.moved_stripes > 0 && completed.moved_stripes < completed.total_stripes);
    let pool = fixture.open();
    assert_eq!(
        pool.volume_space().unwrap().members[0].state,
        MemberState::Removing
    );
    assert_read(&pool, id, 0, &data);
    pool.shutdown().unwrap();

    cancel.store(false, Ordering::Release);
    let report = remove_member_cancellable(
        &fixture.meta,
        &fixture.roots,
        MemberTarget::Id(0),
        &cancel,
        |_| {},
    )
    .unwrap();
    assert_eq!(report.removed_member_id, Some(0));
    assert_eq!(
        report.moved_stripes + completed.moved_stripes,
        completed.total_stripes
    );
    fixture.roots.remove(0);
    let pool = fixture.open();
    assert_read(&pool, id, 0, &data);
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
