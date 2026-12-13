use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::PathBuf;

use rusqlite::{Connection, params};
use usbpool_core::{PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions};

const STRIPE: usize = 128 * 1024;
const TAIL_LEN: usize = 64 * 1024;
const RAM_CAP: u64 = 2 * STRIPE as u64;

struct Fixture {
    _temp: tempfile::TempDir,
    roots: [PathBuf; 2],
    meta: PathBuf,
}

impl Fixture {
    fn new(payload_mask: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = [temp.path().join("member0"), temp.path().join("member1")];
        let meta = temp.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta.clone()),
                stripe_size: STRIPE,
                payload_mask,
                reserve_percent: 0,
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _temp: temp,
            roots,
            meta,
        }
    }

    fn open(&self) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                ram_cache_bytes_override: Some(RAM_CAP),
                destage_grace_ms: Some(60_000),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn db(&self) -> Connection {
        Connection::open(self.meta.join("meta.db")).unwrap()
    }

    fn tail(&self, id: u64) -> PathBuf {
        self.meta
            .join(format!("tails/{:02x}/{id:016x}.tail", id & 0xff))
    }

    fn put(pool: &PoolEngine, name: &str, bytes: &[u8]) -> u64 {
        let id = pool.create_file(name, 0).unwrap().id;
        pool.write_at(id, 0, bytes).unwrap();
        pool.flush_file(id).unwrap();
        id
    }

    fn tail_meta(&self, id: u64) -> (u64, u64, u64, u32) {
        self.db()
            .query_row(
                "SELECT file_offset, tail_len, write_gen, crc32 FROM local_tails WHERE file_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
    }

    fn count(&self, table: &str) -> u64 {
        self.db()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    }

    fn assert_no_packs(&self) {
        assert_eq!(self.count("small_packs"), 0);
        for root in &self.roots {
            let packs = root.join("packs");
            if packs.exists() {
                for bucket in fs::read_dir(packs).unwrap() {
                    let bucket = bucket.unwrap();
                    assert!(bucket.file_type().unwrap().is_dir());
                    assert!(fs::read_dir(bucket.path()).unwrap().next().is_none());
                }
            }
        }
    }
}

fn assert_invalid_data(error: PoolError, reason: &str) {
    let PoolError::Io(error) = error else {
        panic!("expected local tail I/O error, got {error}");
    };
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(error.to_string().contains(reason), "{error}");
}

#[test]
fn bit_flipped_tail_blocks_partial_reads_writes_shrink_and_packing() {
    let fixture = Fixture::new(true);
    let pool = fixture.open();
    let id = Fixture::put(&pool, "damaged", &vec![12; TAIL_LEN]);
    let warm =
        ["warm1", "warm2", "warm3"].map(|name| Fixture::put(&pool, name, &vec![3; 72 * 1024]));
    pool.shutdown_with_mode(false).unwrap();

    let expected_meta = fixture.tail_meta(id);
    assert_eq!((expected_meta.0, expected_meta.1), (0, TAIL_LEN as u64));
    let mut corrupt = fs::read(fixture.tail(id)).unwrap();
    corrupt[0] ^= 1;
    fs::write(fixture.tail(id), &corrupt).unwrap();

    let pool = fixture.open();
    let mut result = [0xaa];
    // The corruption is outside the requested byte, so verifying only the slice would miss it.
    assert_invalid_data(pool.read_at(id, 100, &mut result).unwrap_err(), "CRC32");
    assert_eq!(result, [0xaa]);
    for warm_id in warm {
        assert_eq!(pool.read_at(warm_id, 0, &mut result).unwrap(), 1);
        assert_eq!(result, [3]);
    }
    let stats = pool.stats();
    assert_eq!(stats.ram_cache_cap_bytes, RAM_CAP);
    assert!(stats.ram_clean_bytes + TAIL_LEN as u64 > RAM_CAP);
    assert_invalid_data(pool.read_at(id, 0, &mut result).unwrap_err(), "CRC32");
    assert_eq!(result, [3]);
    assert_invalid_data(pool.write_at(id, 100, &[99]).unwrap_err(), "CRC32");
    assert_invalid_data(
        pool.set_file_size(id, (TAIL_LEN - 1) as u64).unwrap_err(),
        "CRC32",
    );
    assert_invalid_data(pool.set_file_size(id, 0).unwrap_err(), "CRC32");
    assert_invalid_data(pool.shutdown().unwrap_err(), "CRC32");
    fixture.assert_no_packs();
    assert_eq!(fs::read(fixture.tail(id)).unwrap(), corrupt);
    assert_eq!(fixture.tail_meta(id), expected_meta);
}

#[test]
fn trailing_garbage_blocks_disk_packing_even_with_a_verified_ram_copy() {
    let fixture = Fixture::new(false);
    let pool = fixture.open();
    let id = Fixture::put(&pool, "oversized", &vec![12; TAIL_LEN]);
    pool.shutdown_with_mode(false).unwrap();

    let pool = fixture.open();
    assert_eq!(pool.read_at(id, 0, &mut [0]).unwrap(), 1);
    assert_eq!(pool.stats().ram_clean_bytes, TAIL_LEN as u64);
    OpenOptions::new()
        .append(true)
        .open(fixture.tail(id))
        .unwrap()
        .write_all(&[99])
        .unwrap();
    assert_invalid_data(pool.shutdown().unwrap_err(), "length");
    fixture.assert_no_packs();
    let corrupt = fs::read(fixture.tail(id)).unwrap();
    assert_eq!(corrupt.len(), TAIL_LEN + 1);
    assert_eq!(corrupt[TAIL_LEN], 99);

    let pool = fixture.open();
    assert_invalid_data(pool.read_at(id, 0, &mut [0]).unwrap_err(), "length");
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn partial_write_across_the_stripe_boundary_leaves_the_full_stripe_intact() {
    let fixture = Fixture::new(false);
    let pool = fixture.open();
    let id = Fixture::put(&pool, "boundary", &vec![12; STRIPE + TAIL_LEN]);
    pool.shutdown_with_mode(false).unwrap();
    let mut corrupt = fs::read(fixture.tail(id)).unwrap();
    corrupt[1] ^= 1;
    fs::write(fixture.tail(id), &corrupt).unwrap();

    let pool = fixture.open();
    let offset = STRIPE as u64 - 1;
    assert_invalid_data(pool.write_at(id, offset, &[99, 99]).unwrap_err(), "CRC32");
    let mut full_stripe_byte = [0];
    assert_eq!(pool.read_at(id, offset, &mut full_stripe_byte).unwrap(), 1);
    assert_eq!(full_stripe_byte, [12]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn interrupted_replacement_restores_bytes_and_checksum_before_packing() {
    let fixture = Fixture::new(true);
    let pool = fixture.open();
    let bytes = vec![12; STRIPE + TAIL_LEN];
    let id = Fixture::put(&pool, "rollback", &bytes);
    pool.shutdown_with_mode(false).unwrap();

    let (offset, len, generation, crc) = fixture.tail_meta(id);
    let original = fs::read(fixture.tail(id)).unwrap();
    assert_eq!(offset, STRIPE as u64);
    {
        let mut db = fixture.db();
        let tx = db.transaction().unwrap();
        tx.execute(
            "INSERT INTO ssd_undo VALUES (?1, -1, ?2)",
            params![id, &bytes[STRIPE..]],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO ssd_undo_tail_meta VALUES (?1, ?2, ?3, ?4)",
            params![id, offset, generation, crc],
        )
        .unwrap();
        // Make recovery prove it restores the undo metadata as well as the payload.
        tx.execute(
            "UPDATE local_tails SET write_gen = write_gen + 1 WHERE file_id = ?1",
            [id],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    fs::write(fixture.tail(id), vec![0; TAIL_LEN - 1]).unwrap();

    fixture
        .db()
        .execute(
            "UPDATE ssd_undo_tail_meta SET write_gen = write_gen + 1",
            [],
        )
        .unwrap();
    let result = PoolEngine::open(&fixture.roots);
    let Err(PoolError::InvalidPoolState(message)) = result else {
        panic!("expected corrupt undo to block opening");
    };
    assert!(message.contains("invalid SSD undo record"));
    assert_eq!(fs::read(fixture.tail(id)).unwrap(), vec![0; TAIL_LEN - 1]);
    assert_eq!(fixture.count("ssd_undo"), 1);
    fixture
        .db()
        .execute("UPDATE ssd_undo_tail_meta SET write_gen = ?1", [generation])
        .unwrap();

    let pool = fixture.open();
    assert_eq!(fs::read(fixture.tail(id)).unwrap(), original);
    assert_eq!(fixture.tail_meta(id), (offset, len, generation, crc));
    assert_eq!(fixture.count("ssd_undo"), 0);
    assert_eq!(fixture.count("ssd_undo_tail_meta"), 0);
    let mut actual = vec![0; TAIL_LEN];
    assert_eq!(
        pool.read_at(id, STRIPE as u64, &mut actual).unwrap(),
        TAIL_LEN
    );
    assert_eq!(actual, bytes[STRIPE..]);
    assert_eq!(pool.stats().legacy_unverified_reads, 0);
    pool.shutdown().unwrap();
    assert_eq!(fixture.count("small_pack_entries"), 1);
    assert_eq!(fixture.count("local_tails"), 0);
    assert!(!fixture.tail(id).exists());
    let pool = fixture.open();
    assert_eq!(
        pool.read_at(id, STRIPE as u64, &mut actual).unwrap(),
        TAIL_LEN
    );
    assert_eq!(actual, bytes[STRIPE..]);
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn overwriting_and_shrinking_publish_new_checksums_and_aligned_growth_clears_them() {
    let fixture = Fixture::new(false);
    let pool = fixture.open();
    let id = Fixture::put(&pool, "rewritten", &vec![12; TAIL_LEN]);
    let original = fixture.tail_meta(id);
    pool.write_at(id, 100, &[99]).unwrap();
    pool.flush_file(id).unwrap();
    let overwritten = fixture.tail_meta(id);
    assert!(overwritten.2 > original.2);
    assert_ne!(overwritten.3, original.3);
    assert_eq!(fixture.count("ssd_undo"), 0);
    assert_eq!(fixture.count("ssd_undo_tail_meta"), 0);

    pool.set_file_size(id, 101).unwrap();
    let shrunk = fixture.tail_meta(id);
    assert_eq!((shrunk.0, shrunk.1), (0, 101));
    assert!(shrunk.2 > overwritten.2);
    assert_eq!(fixture.count("ssd_undo"), 0);
    assert_eq!(fixture.count("ssd_undo_tail_meta"), 0);
    pool.shutdown_with_mode(false).unwrap();

    let pool = fixture.open();
    let mut actual = [0];
    assert_eq!(pool.read_at(id, 100, &mut actual).unwrap(), 1);
    assert_eq!(actual, [99]);
    pool.set_file_size(id, STRIPE as u64).unwrap();
    pool.flush_file(id).unwrap();
    assert_eq!(fixture.count("local_tails"), 0);
    assert!(!fixture.tail(id).exists());
    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn older_tails_with_missing_or_null_checksum_are_counted_on_each_read() {
    for missing_schema in [true, false] {
        let fixture = Fixture::new(false);
        let pool = fixture.open();
        let id = Fixture::put(&pool, "legacy", &vec![12; TAIL_LEN]);
        pool.shutdown_with_mode(false).unwrap();
        let db = fixture.db();
        if missing_schema {
            db.execute_batch("DROP TABLE local_tails; DROP TABLE ssd_undo_tail_meta;")
                .unwrap();
        } else {
            db.execute(
                "UPDATE local_tails SET crc32 = NULL WHERE file_id = ?1",
                [id],
            )
            .unwrap();
        }
        drop(db);

        let pool = fixture.open();
        for reads in 1..=2 {
            let mut actual = [0];
            assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), 1);
            assert_eq!(actual, [12]);
            assert_eq!(pool.stats().legacy_unverified_reads, reads);
        }
        let version: u64 = fixture
            .db()
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 1);
        assert_eq!(fixture.count("ssd_undo_tail_meta"), 0);
        pool.shutdown().unwrap();
        assert_eq!(fixture.count("small_pack_entries"), 1);
    }
}
