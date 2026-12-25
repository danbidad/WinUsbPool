use super::*;
use crate::v6::{slab_bin_name, slab_crc_name, DATA_DIR_NAME};
use sha2::{Digest, Sha256};
use std::io::{Seek, SeekFrom, Write};

mod compression_crash;
#[cfg(test)] mod compression_bench_probe;
mod concurrency;
mod metadata;
mod mirror;
mod namespace;
mod parity;
mod replay;
mod slab_lifecycle;
mod space_cache;
mod stall_repro;
mod write_durability;
mod writeback;

const ROW: usize = 2 * super::super::STRIPE_SIZE;

struct Fixture {
    dir: tempfile::TempDir,
    members: Vec<SlabMember>,
}

fn test_identities(members: &[SlabMember]) -> BTreeMap<PathBuf, crate::MemberDeviceIdentity> {
    members
        .iter()
        .map(|member| {
            let root = member.location.root.clone();
            let label = root.to_string_lossy().into_owned();
            (
                root,
                crate::MemberDeviceIdentity {
                    volume_id: Some(label.clone()),
                    physical_disk_id: Some(member.location.member_id),
                    transport: crate::device_id::StorageTransport::Usb {
                        device_id: label,
                        hub_id: "test-hub".into(),
                    },
                },
            )
        })
        .collect()
}

fn attach_test_identities(pool: &V6Pool, members: &[SlabMember]) {
    pool.with(|s| {
        s.device_identities.extend(test_identities(members));
        Ok(())
    })
    .unwrap();
}

impl Fixture {
    fn new() -> Self {
        Self::with_member_count(3)
    }

    fn with_member_count(count: u32) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let members = (0..count)
            .map(|id| {
                let root = dir.path().join(format!("usb-{id}"));
                fs::create_dir(&root).unwrap();
                SlabMember {
                    location: MemberRoot {
                        member_id: id,
                        label: format!("WUP{id}"),
                        root,
                    },
                    hub_id: None,
                }
            })
            .collect();
        Self { dir, members }
    }

    fn init(&self) -> V6Pool {
        self.init_with_mode(RaidMode::Raid5)
    }

    fn init_with_mode(&self, raid_mode: RaidMode) -> V6Pool {
        let pool = V6Pool::init(
            self.members.clone(),
            &self.dir.path().join("local"),
            V6PoolConfig {
                raid_mode,
                member_quota_bytes: Some(4 * SLAB_DISK_BYTES),
                ..V6PoolConfig::default()
            },
        )
        .unwrap();
        attach_test_identities(&pool, &self.members);
        pool
    }

    fn open(&self, meta: &str, missing: Option<u32>) -> V6Pool {
        let members: Vec<_> = self
            .members
            .iter()
            .filter(|m| Some(m.location.member_id) != missing)
            .cloned()
            .collect();
        V6Pool::open_with_device_identities(
            members.clone(),
            &self.dir.path().join(meta),
            V6OpenOptions::default(),
            test_identities(&members),
        )
        .unwrap()
    }

    fn bin(&self, id: u32, slab: u32) -> PathBuf {
        self.members[id as usize]
            .location
            .root
            .join(DATA_DIR_NAME)
            .join(slab_bin_name(slab))
    }

    fn crc(&self, id: u32, slab: u32) -> PathBuf {
        crate::v6::local_slab_crc_path(&self.dir.path().join("local"), id, slab)
    }

    fn assert_removed(&self, slab: u32) {
        for member in &self.members {
            let data = member.location.root.join(DATA_DIR_NAME);
            assert!(!data.join(slab_bin_name(slab)).exists());
            assert!(!data.join(slab_crc_name(slab)).exists());
            assert!(!self.crc(member.location.member_id, slab).exists());
        }
    }
}

fn make(pool: &V6Pool, path: &str) -> u64 {
    pool.create_file(path, 0).unwrap().id
}

fn read(pool: &V6Pool, file: u64) -> Vec<u8> {
    let mut buf = vec![0; pool.stat_id(file).unwrap().size as usize];
    assert_eq!(pool.read_at(file, 0, &mut buf).unwrap(), buf.len());
    buf
}

fn wait_for_state(pool: &V6Pool, condition: impl Fn(&State) -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(guard) = pool.inner.state.try_lock() {
            if condition(guard.as_ref().unwrap()) {
                return true;
            }
        }
        thread::sleep(Duration::from_millis(5));
    }
    false
}

const CLEANUP_MTIME: i64 = 1_612_325_106_000_000_000;
const CLEANUP_ATTRS: u32 = 0x20;

fn stop_cleanup_workers(pool: &V6Pool) {
    pool.stop_workers();
    for worker in pool.threads.lock().unwrap().drain(..) {
        worker.join().unwrap();
    }
}

fn cleanup_marker_counts(pool: &V6Pool, file: u64) -> (u64, u64) {
    pool.with(|s| {
        Ok(s.db.connection().query_row(
            "SELECT (SELECT count(*) FROM v6_stage_size_cleanup WHERE file_id=?1),
                    (SELECT count(*) FROM v6_stage_cleanup WHERE file_id=?1)",
            [file],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?)
    })
    .unwrap()
}

fn set_cleanup_test_info(pool: &V6Pool, file: u64) {
    pool.set_file_times_and_attrs(file, Some(CLEANUP_ATTRS), None, Some(CLEANUP_MTIME), None)
        .unwrap();
}

fn address(pool: &V6Pool, file: u64, logical: u64) -> Address {
    pool.with(|s| Ok(s.locate(file, logical)?.unwrap()))
        .unwrap()
}

fn assert_parity(pool: &V6Pool, id: u32, row: u8) {
    pool.with(|s| {
        let slab = s.slab(id)?;
        let images = s.row_images(&slab, row)?;
        assert_eq!(images.recovered, None);
        let mut sum = vec![0; super::super::STRIPE_SIZE];
        for image in images.images.values() {
            for (a, b) in sum.iter_mut().zip(image) {
                *a ^= b;
            }
        }
        assert!(sum.iter().all(|&b| b == 0));
        Ok(())
    })
    .unwrap();
}

fn set_cluster_first_byte(fx: &Fixture, id: u32, addr: Address, byte: u8) {
    let mut f = OpenOptions::new()
        .write(true)
        .open(fx.bin(id, addr.slab))
        .unwrap();
    f.seek(SeekFrom::Start(
        u64::from(addr.row) * crate::v6::STRIPE_SIZE as u64 + u64::from(addr.slot % 16) * CLUSTER,
    ))
    .unwrap();
    f.write_all(&[byte]).unwrap();
    f.sync_all().unwrap();
}

fn corrupt(fx: &Fixture, id: u32, addr: Address) {
    set_cluster_first_byte(fx, id, addr, 0xff);
}

fn mirror_crash_row(s: &mut State, addr: Address, byte: u8) -> Result<RowWork> {
    let slab = s.slab(addr.slab)?;
    let writes = crate::v6::degraded::prepare_mirror_writes(
        &slab,
        &[(addr.slot, vec![byte; CLUSTER_SIZE])],
    )?;
    Ok((
        addr.slab,
        addr.row,
        RedoKind::Rmw,
        writes.into(),
        Publish::default(),
    ))
}

fn mirror_crash_overwrite(pool: &V6Pool, addr: Address) -> Result<()> {
    let _drain = pool.inner.lock_drain("crash_test");
    pool.with(|s| {
        let row = mirror_crash_row(s, addr, 0x52)?;
        s.commit_drain_rows(vec![row])
    })
}

fn mirror_crash_open(root: &Path, members: Vec<SlabMember>) -> Result<V6Pool> {
    let identities = test_identities(&members);
    V6Pool::open_with_device_identities(
        members,
        &root.join("local"),
        V6OpenOptions::default(),
        identities,
    )
}

fn mirror_crash_replacement(root: &Path, name: &str) -> SlabMember {
    SlabMember {
        location: MemberRoot {
            root: root.join(name),
            member_id: 1,
            label: name.into(),
        },
        hub_id: None,
    }
}

#[test]
fn wt_cleanup_crash_child() {
    let Some(root) = std::env::var_os("USBPOOL_TEST_WT_CLEANUP_ROOT").map(PathBuf::from) else {
        return;
    };
    let point = std::env::var("USBPOOL_TEST_WT_CLEANUP_POINT").unwrap();
    let members = (0..3)
        .map(|id| SlabMember {
            location: MemberRoot {
                root: root.join(format!("usb-{id}")),
                member_id: id,
                label: format!("WUP{id}"),
            },
            hub_id: None,
        })
        .collect();
    let pool = mirror_crash_open(&root, members).unwrap();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteThrough), None, None)
        .unwrap();
    let file = pool.stat_path("target").unwrap().id;
    if point == "completed-range" {
        pool.write_at(file, 0, &vec![0x5a; CLUSTER_SIZE]).unwrap();
        pool.set_file_size(file, 0).unwrap();
        assert_eq!(cleanup_marker_counts(&pool, file), (1, 1));
    } else {
        pool.write_at(file, 0, b"old").unwrap();
        set_cleanup_test_info(&pool, file);
        if point == "completed-size" {
            let other = pool.stat_path("other").unwrap().id;
            pool.write_at(other, 0, b"other").unwrap();
        }
        assert_eq!(cleanup_marker_counts(&pool, file), (1, 0));
        pool.with(|s| {
            assert_eq!(
                s.pending_size_cleanup.contains(&file),
                point != "completed-size"
            );
            assert_eq!(
                s.completed_size_cleanup.contains(&file),
                point == "completed-size"
            );
            Ok(())
        })
        .unwrap();
    }
    if point != "after-info" {
        assert_eq!(pool.write_at(file, 0, b"new content").unwrap(), 11);
        assert_eq!(cleanup_marker_counts(&pool, file), (0, 0));
    }
    // Exit without running SQLite connection or pool destructors.
    std::process::exit(86);
}

#[test]
fn mirror_crash_child() {
    use mirror_crash_hooks::{Fault, FAULT};

    let Some(root) = std::env::var_os("USBPOOL_TEST_MIRROR_CRASH_ROOT").map(PathBuf::from) else {
        return;
    };
    let count: u32 = std::env::var("USBPOOL_TEST_MIRROR_CRASH_MEMBERS")
        .unwrap()
        .parse()
        .unwrap();
    let point = std::env::var("USBPOOL_TEST_MIRROR_CRASH_POINT").unwrap();
    let members: Vec<_> = (0..count)
        .map(|id| SlabMember {
            location: MemberRoot {
                root: root.join(format!("usb-{id}")),
                member_id: id,
                label: format!("WUP{id}"),
            },
            hub_id: None,
        })
        .collect();
    let online = members
        .iter()
        .filter(|member| {
            !matches!(
                point.as_str(),
                "replacement-row" | "partial-evidence-before-redo"
            ) || member.location.member_id != 1
        })
        .cloned()
        .collect();
    let pool = mirror_crash_open(&root, online).unwrap();
    match point.as_str() {
        "replacement-row" => {
            let replacement = mirror_crash_replacement(&root, "replacement");
            pool.rebuild_replaced_member_report(replacement).unwrap();
        }
        "last-bitmap" => {
            pool.resync_member_report(members[1].clone()).unwrap();
        }
        "move-before-publish" | "move-published" | "reclaim-member" => {
            pool.compact_slabs(30).unwrap();
        }
        // W6 C16: drive a real COW batch through zero_range on the seeded
        // compressed CU so the cow-* crash hooks fire inside
        // commit_cow_clusters / replay_cow_batch. The seed file "moving"
        // holds one compressed CU (0x62); zeroing a middle byte range
        // leaves survivors, so commit_cow_clusters takes the S1->S5 path
        // and crashes at cow-before-publish after S3. Recovery replay then
        // either republishes (full batch present) or aborts (tail missing).
        "cow-before-publish" | "cow-abort-before-truncate"
        | "cow-abort-after-truncate" => {
            let file = pool.stat_path("moving").unwrap().id;
            pool.zero_range(file, 20 * 1024, 200 * 1024).unwrap();
        }
        // W6 C16 (second crash): the first cow-before-publish child left a
        // full batch in redo + v6_pending_batch(state=0). Reopening replays
        // it; plant a tail-missing batch first so replay converts it to
        // Aborting and crashes at cow-abort-before-truncate, then a second
        // child crashes at cow-abort-after-truncate after the redo cut.
        "cow-replay-abort" => {
            let file = pool.stat_path("moving").unwrap().id;
            pool.with(|s| {
                let batch_seq = s.alloc_seq()?;
                let missing_seq = s.alloc_seq()?;
                s.db.commit_full(s.tx_seq, |tx| {
                    tx.execute(
                        "INSERT INTO v6_pending_batch VALUES (?1,0,?2,?3,?1)",
                        params![
                            batch_seq,
                            serde_json::to_string(&[batch_seq, missing_seq])?,
                            serde_json::to_string(&Publish::default())?,
                        ],
                    )?;
                    Ok(())
                })?;
                // One batch-member redo record only: the second seq is a
                // missing tail, which replay_cow_batch turns into Aborting.
                let record = RedoRecord {
                    kind: RedoKind::Rmw,
                    flags: REDO_FLAG_BATCH_MEMBER,
                    tx_seq: batch_seq,
                    pool_id: s.pool_id,
                    pool_gen: s.generation,
                    slab_id: 1,
                    stripe_idx: 0,
                    member_writes: Vec::new(),
                };
                s.redo.append_batch_and_sync(&[&record])?;
                let _ = file;
                Ok(())
            })
            .unwrap();
            // Exit without destructors like wt_cleanup_crash_child: the
            // planted batch must survive exactly as written to redo + DB.
            std::process::exit(86);
        }
        _ => {
            let file = pool.stat_path("crash-data").unwrap().id;
            if point == "partial-evidence" {
                assert!(pool.missing_members().is_empty());
                FAULT.set(Some(Fault::WriteDisconnect));
            }
            mirror_crash_overwrite(&pool, address(&pool, file, 0)).unwrap();
        }
    }
    panic!("crash point was not reached: {point}");
}

fn measure_meta_commits(pool: &V6Pool) -> Arc<Timings> {
    let timings = Arc::new(Timings::default());
    pool.with(|state| {
        state.db.timings = Some(timings.clone());
        Ok(())
    })
    .unwrap();
    timings
}

fn meta_commits(timings: &Timings, operation: &str) -> u64 {
    timings
        .snapshot()
        .iter()
        .filter(|row| row.operation == operation)
        .map(|row| row.count)
        .sum()
}

fn inject_node_commit_failure(pool: &V6Pool, event: &str) {
    pool.with(|state| {
        state.db.connection().execute_batch(&format!(
            "CREATE TEMP TABLE t2_parent(id INTEGER PRIMARY KEY);
             CREATE TEMP TABLE t2_child(id INTEGER REFERENCES t2_parent
                 DEFERRABLE INITIALLY DEFERRED);
             CREATE TEMP TRIGGER t2_fail_commit AFTER {event} ON main.nodes
             BEGIN INSERT INTO t2_child VALUES (1); END;"
        ))?;
        Ok(())
    })
    .unwrap();
}

fn remove_node_commit_failure(pool: &V6Pool) {
    pool.with(|state| {
        state.db.connection().execute_batch(
            "DROP TRIGGER t2_fail_commit; DROP TABLE t2_child; DROP TABLE t2_parent;",
        )?;
        Ok(())
    })
    .unwrap();
}
