use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use usbpool_core::pack::{decode, pack_path, parse_toc};
use usbpool_core::{CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions};

const STRIPE: usize = 256 * 1024;

struct Fixture {
    temp: tempfile::TempDir,
    roots: Vec<PathBuf>,
    meta_dir: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let roots = vec![temp.path().join("usb0")];
        let meta_dir = temp.path().join("ssd");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                meta_dir: Some(meta_dir.clone()),
                reserve_percent: 0,
                compression: CompressionCodec::None,
                payload_mask: false,
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            temp,
            roots,
            meta_dir,
        }
    }

    fn open(&self, grace_ms: Option<u64>) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                destage_grace_ms: grace_ms,
                auto_tier_enabled_override: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn db(&self) -> Connection {
        let conn = Connection::open(self.meta_dir.join("meta.db")).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        conn
    }

    fn live_generation(&self) -> i64 {
        self.db()
            .query_row(
                "SELECT generation FROM meta_state WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    // Read a copy of the main database file without its WAL sidecar. This
    // exposes which generation has actually been checkpointed into meta.db.
    fn main_generation(&self, label: &str) -> i64 {
        let snapshot = self.temp.path().join(format!("main-{label}.db"));
        for attempt in 0..10 {
            fs::copy(self.meta_dir.join("meta.db"), &snapshot).unwrap();
            let result = Connection::open_with_flags(&snapshot, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT generation FROM meta_state WHERE id = 1",
                        [],
                        |row| row.get(0),
                    )
                });
            match result {
                Ok(gen) => return gen,
                Err(_) if attempt < 9 => thread::sleep(Duration::from_millis(50)),
                Err(err) => panic!("failed reading main_generation snapshot: {err}"),
            }
        }
        unreachable!()
    }

    fn wal_len(&self) -> u64 {
        fs::metadata(self.meta_dir.join("meta.db-wal"))
            .map(|metadata| metadata.len())
            .unwrap_or(0)
    }

    fn pack_entry(&self, file_id: u64) -> Option<(u64, usize)> {
        self.db()
            .query_row(
                "SELECT p.pack_id, p.disk_idx FROM small_pack_entries e
                 JOIN small_packs p USING (pack_id) WHERE e.file_id = ?1",
                [file_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .unwrap()
    }
}

fn write_small(pool: &PoolEngine, path: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(path, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(12);
    while !predicate() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for small-file pack"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn clean_file_flush_leaves_wal_and_flush_all_and_shutdown_checkpoint_it() {
    let f = Fixture::new();
    let pool = f.open(None);

    let generation_before_create = f.live_generation();
    let clean = pool.create_file("clean", 0).unwrap();
    wait_until(|| f.live_generation() > generation_before_create && f.wal_len() > 0);
    let live_after_create = f.live_generation();
    let main_before_flush = f.main_generation("before-clean-flush");
    assert!(live_after_create > main_before_flush);
    let wal_before_flush = f.wal_len();
    assert!(wal_before_flush > 0, "metadata commit should be in the WAL");

    pool.flush_file(clean.id).unwrap();
    let live_after_flush = f.live_generation();
    assert!(live_after_flush > live_after_create);
    assert!(f.wal_len() > wal_before_flush);
    assert_eq!(
        f.main_generation("after-clean-flush"),
        main_before_flush,
        "a clean file flush must not checkpoint metadata"
    );

    pool.flush_all().unwrap();
    assert_eq!(f.wal_len(), 0, "flush_all should truncate the metadata WAL");
    assert_eq!(f.main_generation("after-flush-all"), live_after_flush);

    let after_flush_all = pool.create_file("after-flush-all", 0).unwrap();
    wait_until(|| f.live_generation() > live_after_flush && f.wal_len() > 0);
    let live_before_shutdown = f.live_generation();
    assert!(live_before_shutdown > live_after_flush);
    assert!(f.wal_len() > 0);
    assert_eq!(
        f.main_generation("before-shutdown"),
        live_after_flush,
        "the new metadata generation should remain only in the WAL before shutdown"
    );

    pool.shutdown_with_mode(false).unwrap();
    assert_eq!(
        f.wal_len(),
        0,
        "shutdown should checkpoint the metadata WAL"
    );
    assert_eq!(
        f.main_generation("after-shutdown"),
        live_before_shutdown,
        "shutdown must checkpoint metadata committed after flush_all"
    );
    assert!(after_flush_all.id > clean.id);
}

#[test]
fn idle_worker_passively_checkpoints_metadata_after_the_interval() {
    let f = Fixture::new();
    let pool = f.open(None);

    let generation_before_create = f.live_generation();
    pool.create_file("periodic-checkpoint", 0).unwrap();
    wait_until(|| f.live_generation() > generation_before_create && f.wal_len() > 0);
    let expected_generation = f.live_generation();
    let initial_main_generation = f.main_generation("before-periodic-checkpoint");
    assert!(expected_generation > initial_main_generation);
    assert!(f.wal_len() > 0);

    let deadline = Instant::now() + Duration::from_secs(45);
    let mut snapshot_index = 0;
    loop {
        snapshot_index += 1;
        if f.main_generation(&format!("periodic-{snapshot_index}")) == expected_generation {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "idle worker did not checkpoint generation {expected_generation}"
        );
        thread::sleep(Duration::from_millis(250));
    }

    pool.shutdown_with_mode(false).unwrap();
}

#[test]
fn pack_toc_uses_parent_then_lowercase_extension_then_file_id_order() {
    let f = Fixture::new();
    let pool = f.open(None);
    let zeta_parent_id = pool.create_dir("zeta", 0).unwrap().id;
    let alpha_parent_id = pool.create_dir("alpha", 0).unwrap().id;

    // Create in a deliberately different order from the TOC key. The zeta
    // parent has the lower ID even though its name sorts after alpha.
    let files = vec![
        (
            write_small(&pool, "zeta/one.TXT", b"one"),
            "zeta/one.TXT",
            b"one".as_slice(),
        ),
        (
            write_small(&pool, "zeta/two.bin", b"two"),
            "zeta/two.bin",
            b"two".as_slice(),
        ),
        (
            write_small(&pool, "zeta/same.txt", b"same"),
            "zeta/same.txt",
            b"same".as_slice(),
        ),
        (
            write_small(&pool, "zeta/three.CSV", b"three"),
            "zeta/three.CSV",
            b"three".as_slice(),
        ),
        (
            write_small(&pool, "alpha/parent.txt", b"parent txt"),
            "alpha/parent.txt",
            b"parent txt".as_slice(),
        ),
        (
            write_small(&pool, "alpha/parent.bin", b"parent bin"),
            "alpha/parent.bin",
            b"parent bin".as_slice(),
        ),
    ];

    pool.shutdown_with_mode(false).unwrap();
    let pool = f.open(Some(10));
    wait_until(|| files.iter().all(|(id, _, _)| f.pack_entry(*id).is_some()));

    let entries: Vec<_> = files
        .iter()
        .map(|(id, _, _)| (*id, f.pack_entry(*id).unwrap()))
        .collect();
    let (pack_id, disk_idx) = entries[0].1;
    assert!(entries
        .iter()
        .all(|(_, entry)| *entry == (pack_id, disk_idx)));

    let raw = decode(
        fs::read(pack_path(&f.roots[disk_idx], pack_id)).unwrap(),
        pack_id,
        None,
    )
    .unwrap();
    let toc = parse_toc(&raw).unwrap();

    let mut expected = files.clone();
    expected.sort_by_key(|(id, path, _)| {
        let path = Path::new(path);
        let parent = if path.starts_with("zeta") {
            zeta_parent_id
        } else {
            alpha_parent_id
        };
        let extension = path.extension().unwrap().to_string_lossy().to_lowercase();
        (parent, extension, *id)
    });
    assert_eq!(
        toc.iter().map(|entry| entry.file_id).collect::<Vec<_>>(),
        expected.iter().map(|(id, _, _)| *id).collect::<Vec<_>>()
    );
    for (entry, (_, path, data)) in toc.iter().zip(expected) {
        assert_eq!(entry.path, path);
        assert_eq!(entry.data_len, data.len());
        assert_eq!(
            &raw[entry.data_offset..entry.data_offset + entry.data_len],
            data
        );
    }

    pool.shutdown_with_mode(false).unwrap();
}
