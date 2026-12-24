use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use rusqlite::Connection;
use tempfile::TempDir;
use usbpool_core::{
    device_id::StorageTransport,
    v6::{
        allocator::{SlabKind, SlabLayout},
        crc32c::{decode_crc_row, encode_crc_row, verify_cluster_crc},
        layout as layout_mode,
        meta_db::{extents, META_DB_FILE},
        redo::RedoMemberWrite,
        local_slab_crc_path, slab_bin_name, DATA_DIR_NAME, SLAB_BYTES, SLAB_CRC_BYTES,
        SLAB_CRC_ROW_BYTES, SLAB_DISK_BYTES, STRIPE_CLUSTERS, STRIPE_SIZE,
    },
    CacheMode, MemberDeviceIdentity, PoolEngine, PoolInitOptions, PoolOpenOptions, RaidMode,
    CLUSTER_SIZE,
};

pub const ROW: usize = 2 * STRIPE_SIZE;

pub struct Fixture {
    dir: TempDir,
    pub roots: Vec<PathBuf>,
    pub meta: PathBuf,
    /// Injected identities for this pool's own members. The engine verifies
    /// physical independence per open (pool.rs placement_members), so a plain
    /// `PoolEngine::open` without overrides makes every tempdir member
    /// unverifiable and placement reports OutOfSpace; the fixture therefore
    /// carries its overrides and re-supplies them on every open.
    pub identities: BTreeMap<PathBuf, MemberDeviceIdentity>,
}

/// Independent physical-device identity for one fixture member (A02/A16/A33).
/// Backing the same-directory fixtures with distinct volume/disk/USB ids is what
/// lets the engine treat a replacement root as an independent physical device;
/// without injected identities the P02 check rejects it as unverifiable.
pub fn independent_identity(tag: &str) -> MemberDeviceIdentity {
    MemberDeviceIdentity {
        volume_id: Some(format!("vol-{tag}")),
        physical_disk_id: Some(tag.bytes().fold(41_u32, |acc, byte| {
            acc.wrapping_mul(131).wrapping_add(u32::from(byte))
        })),
        transport: StorageTransport::Usb {
            device_id: format!("usb-{tag}"),
            hub_id: "hub-shared".into(),
        },
    }
}

impl Fixture {
    pub fn new(count: usize, ram_cache_bytes: u64) -> Self {
        Self::with_mode(count, ram_cache_bytes, RaidMode::Raid5, None, None).0
    }

    /// Pool with per-member device identities injected at init and open, so the
    /// strict physical-independence checks accept this fixture's own members and
    /// a later replacement root (pass its identity map to `replacement_open`).
    pub fn with_identities(
        count: usize,
        ram_cache_bytes: u64,
        raid_mode: RaidMode,
    ) -> (Self, BTreeMap<PathBuf, MemberDeviceIdentity>) {
        Self::with_mode(count, ram_cache_bytes, raid_mode, None, None)
    }

    pub fn with_mode(
        count: usize,
        ram_cache_bytes: u64,
        raid_mode: RaidMode,
        identity_overrides: Option<BTreeMap<PathBuf, MemberDeviceIdentity>>,
        member_quota_bytes: Option<u64>,
    ) -> (Self, BTreeMap<PathBuf, MemberDeviceIdentity>) {
        let dir = tempfile::tempdir().unwrap();
        let roots = (0..count)
            .map(|n| dir.path().join(format!("WUP{}", n + 1)))
            .collect::<Vec<_>>();
        let meta = dir.path().join("meta");
        let overrides = identity_overrides.unwrap_or_else(|| {
            roots
                .iter()
                .enumerate()
                .map(|(id, root)| (root.clone(), independent_identity(&format!("member-{id}"))))
                .collect()
        });
        // P02 init requires a verified independent topology unless the fixture
        // opts into shared-device creation; identities are injected instead so
        // protection checks run for real in every fixture.
        let shared = overrides.is_empty();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode,
                meta_dir: Some(meta.clone()),
                reserve_percent: 0,
                allow_shared_device_for_test: shared,
                device_identity_overrides: overrides.clone(),
                member_quota_bytes: Some(member_quota_bytes.unwrap_or(24 * SLAB_DISK_BYTES)),
                ram_cache_bytes,
                ..Default::default()
            },
        )
        .unwrap();
        let fixture_identities = roots
            .iter()
            .enumerate()
            .map(|(id, root)| {
                (
                    root.clone(),
                    overrides
                        .get(root)
                        .cloned()
                        .unwrap_or_else(|| independent_identity(&format!("member-{id}"))),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let fixture = Self {
            dir,
            roots,
            meta,
            identities: fixture_identities.clone(),
        };
        (fixture, fixture_identities)
    }

    pub fn other(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    pub fn open(&self) -> PoolEngine {
        self.open_with_cache_mode(None)
    }

    pub fn open_write_through(&self) -> PoolEngine {
        self.open_with_cache_mode(Some(CacheMode::WriteThrough))
    }

    pub fn open_with_cache_mode(&self, cache_mode_override: Option<CacheMode>) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                cache_mode_override,
                device_identity_overrides: self.identities.clone(),
                ..Default::default()
            },
        )
        .unwrap()
    }

    pub fn without(&self, missing: &[u32]) -> Vec<PathBuf> {
        self.roots
            .iter()
            .enumerate()
            .filter(|(id, _)| !missing.contains(&(*id as u32)))
            .map(|(_, root)| root.clone())
            .collect()
    }

    pub fn degraded(&self, missing: u32) -> PoolEngine {
        PoolEngine::open_degraded(
            &self.without(&[missing]),
            PoolOpenOptions {
                device_identity_overrides: self.identities.clone(),
                ..Default::default()
            },
        )
        .unwrap()
    }

    /// Open with injected identities so replacement/independence checks consult
    /// this fixture's verified topology instead of the host probe (P02 contract:
    /// overrides are in-memory only and are re-supplied on every open).
    pub fn open_with_overrides(
        &self,
        overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    ) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                device_identity_overrides: overrides.clone(),
                ..Default::default()
            },
        )
        .unwrap()
    }

    pub fn degraded_with_overrides(
        &self,
        root_ids: &[u32],
        overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    ) -> PoolEngine {
        PoolEngine::open_degraded(
            &self.without(root_ids),
            PoolOpenOptions {
                device_identity_overrides: overrides.clone(),
                ..Default::default()
            },
        )
        .unwrap()
    }

    /// Open the pool with member `missing` absent and `replacement` standing in
    /// for it, carrying both the surviving members' identities and the
    /// replacement root's own verified identity (A16/A29 replacement contract).
    pub fn replacement_open(
        &self,
        missing: u32,
        replacement: &Path,
        overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    ) -> PoolEngine {
        let mut roots = self.without(&[missing]);
        roots.push(replacement.to_path_buf());
        PoolEngine::open_degraded(
            &roots,
            PoolOpenOptions {
                device_identity_overrides: overrides.clone(),
                ..Default::default()
            },
        )
        .unwrap()
    }

    pub fn db(&self) -> Connection {
        // Read-write so WAL frames committed by a still-open pool are visible;
        // the connection is only ever used for SELECTs in tests.
        Connection::open(self.meta.join(META_DB_FILE)).unwrap()
    }

    pub fn address(&self, file: u64, logical: u64) -> (u32, u8, usize) {
        let run = extents(&self.db(), file)
            .unwrap()
            .into_iter()
            .find(|run| {
                (run.logical_cluster..run.logical_cluster + u64::from(run.cluster_len))
                    .contains(&logical)
            })
            .unwrap();
        let slot = run.slab_slot_start as usize + (logical - run.logical_cluster) as usize;
        (run.slab_id, (slot / 128) as u8, slot % 128)
    }

    pub fn members(&self, slab: u32) -> Vec<u32> {
        let blob: Vec<u8> = self
            .db()
            .query_row(
                "SELECT members_blob FROM slabs WHERE slab_id=?1",
                [slab],
                |r| r.get(0),
            )
            .unwrap();
        blob.chunks_exact(4)
            .map(|bytes| u32::from_le_bytes(bytes.try_into().unwrap()))
            .collect()
    }

    pub fn paths(&self, member: u32, slab: u32) -> (PathBuf, PathBuf) {
        let dir = self.roots[member as usize].join(DATA_DIR_NAME);
        (dir.join(slab_bin_name(slab)), local_slab_crc_path(&self.meta, member, slab))
    }

    pub fn assert_removed(&self, slab: u32) {
        for member in 0..self.roots.len() as u32 {
            let (bin, crc) = self.paths(member, slab);
            assert!(!bin.exists(), "{}", bin.display());
            assert!(!crc.exists(), "{}", crc.display());
        }
    }

    pub fn read_row(&self, member: u32, slab: u32, row: u8) -> (Vec<u8>, [u32; STRIPE_CLUSTERS]) {
        let (bin, crc) = self.paths(member, slab);
        assert_eq!(fs::metadata(&bin).unwrap().len(), SLAB_BYTES);
        assert_eq!(fs::metadata(&crc).unwrap().len(), SLAB_CRC_BYTES);
        let mut image = vec![0; STRIPE_SIZE];
        let mut crc_bytes = [0; SLAB_CRC_ROW_BYTES];
        read_at(&bin, u64::from(row) * STRIPE_SIZE as u64, &mut image);
        read_at(
            &crc,
            u64::from(row) * SLAB_CRC_ROW_BYTES as u64,
            &mut crc_bytes,
        );
        let crcs = decode_crc_row(&crc_bytes);
        for (cluster, crc) in image.chunks_exact(CLUSTER_SIZE).zip(crcs) {
            assert!(
                verify_cluster_crc(cluster, crc),
                "member {member} slab {slab} row {row}"
            );
        }
        (image, crcs)
    }

    pub fn assert_parity(&self, slab: u32, row: u8) {
        let mut xor = vec![0; STRIPE_SIZE];
        for id in self.members(slab) {
            let (image, _) = self.read_row(id, slab, row);
            for (dst, src) in xor.iter_mut().zip(image) {
                *dst ^= src;
            }
        }
        assert!(xor.iter().all(|&byte| byte == 0), "slab {slab} row {row}");
    }

    /// Stored slab kind (0 = Large, 1 = Small; see `pool.rs:3097-3118`).
    pub fn slab_kind(&self, slab: u32) -> SlabKind {
        let kind: i64 = self
            .db()
            .query_row("SELECT kind FROM slabs WHERE slab_id=?1", [slab], |r| {
                r.get(0)
            })
            .unwrap();
        match kind {
            0 => SlabKind::Large,
            1 => SlabKind::Small,
            other => panic!("unexpected slab kind {other} for slab {slab}"),
        }
    }

    pub fn slab_layout(&self, slab: u32, mode: RaidMode) -> SlabLayout {
        layout_mode(mode, self.slab_kind(slab))
    }

    /// Physical participation of one slab: every member must have both the data
    /// and CRC files, and no other member may carry them, so an S slab is an
    /// exact two-copy placement and an L slab a full-width parity placement.
    pub fn partaking_members(&self, slab: u32) -> Vec<u32> {
        (0..self.roots.len() as u32)
            .filter(|&member| {
                let (bin, crc) = self.paths(member, slab);
                bin.exists() || crc.exists()
            })
            .collect()
    }

    /// Mirror-only verification for a whole slab row (A01/A08/A10/A20): the row
    /// image, cluster-by-cluster, must be present and CRC-valid on exactly the
    /// two participating members; non-participants carry no files at all.
    /// `live_mask` restricts CRC/data equality checks to the live clusters so
    /// freed slots (which keep stale on-disk bytes) are not compared.
    pub fn assert_mirror_row(&self, slab: u32, row: u8, live_mask: u16) {
        assert_eq!(
            self.slab_kind(slab),
            SlabKind::Small,
            "slab {slab} is not an S slab"
        );
        let members = self.members(slab);
        assert_eq!(members.len(), 2, "mirror slab {slab} must have K=2");
        assert_ne!(members[0], members[1], "mirror members {members:?}");
        assert_eq!(
            self.partaking_members(slab),
            members,
            "slab {slab} files must exist only on its two members"
        );
        let (first, first_crcs) = self.read_row(members[0], slab, row);
        let (second, second_crcs) = self.read_row(members[1], slab, row);
        // CRC rows must agree on live clusters; freed slots keep stale CRCs on
        // disk after a delete (plan-02 C2: deleted slots are not rewritten),
        // so only live slots are compared here.
        for cluster in 0..STRIPE_CLUSTERS {
            if live_mask & (1 << cluster) == 0 {
                continue;
            }
            assert_eq!(
                first_crcs[cluster], second_crcs[cluster],
                "slab {slab} row {row} cluster {cluster} crc differs"
            );
            let range = cluster * CLUSTER_SIZE..(cluster + 1) * CLUSTER_SIZE;
            assert_eq!(
                &first[range.clone()],
                &second[range],
                "slab {slab} row {row} cluster {cluster} copies differ"
            );
        }
    }

    /// Live-cluster mask of one row (0xFFFF for a full mirror row). `used_mask`
    /// is stored as a 16-byte little-endian u128 blob (meta_db.rs:30,480).
    pub fn stripe_mask(&self, slab: u32, row: u8) -> u16 {
        let bytes: Vec<u8> = self
            .db()
            .query_row(
                "SELECT used_mask FROM stripe_alloc WHERE slab_id=?1 AND stripe_idx=?2",
                [slab, u32::from(row)],
                |r| r.get(0),
            )
            .unwrap();
        let mask = u128::from_le_bytes(bytes.try_into().expect("16-byte used_mask"));
        mask as u16
    }

    /// Overwrite one byte inside a member's slab image (data corruption only;
    /// the CRC file is left intact so the cluster CRC now fails).
    pub fn corrupt_byte(&self, member: u32, slab: u32, row: u8, slot: usize, byte: u8) {
        let (bin, _) = self.paths(member, slab);
        let offset = u64::from(row) * STRIPE_SIZE as u64 + (slot * CLUSTER_SIZE) as u64;
        let mut file = OpenOptions::new().write(true).open(&bin).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&[byte]).unwrap();
        file.sync_all().unwrap();
    }

    pub fn read_cluster(&self, member: u32, slab: u32, row: u8, slot: usize) -> Vec<u8> {
        let (bin, _) = self.paths(member, slab);
        let offset = u64::from(row) * STRIPE_SIZE as u64 + (slot * CLUSTER_SIZE) as u64;
        let mut data = vec![0; CLUSTER_SIZE];
        read_at(&bin, offset, &mut data);
        data
    }

    /// Read one cluster plus its stored CRC and report whether they agree.
    pub fn cluster_crc_ok(&self, member: u32, slab: u32, row: u8, slot: usize) -> bool {
        let (_, crcs) = {
            let (bin, crc) = self.paths(member, slab);
            let mut crc_bytes = [0; SLAB_CRC_ROW_BYTES];
            read_at(
                &crc,
                u64::from(row) * SLAB_CRC_ROW_BYTES as u64,
                &mut crc_bytes,
            );
            let crcs = decode_crc_row(&crc_bytes);
            let mut image = vec![0; STRIPE_SIZE];
            read_at(&bin, u64::from(row) * STRIPE_SIZE as u64, &mut image);
            (image, crcs)
        };
        let data = self.read_cluster(member, slab, row, slot);
        verify_cluster_crc(&data, crcs[slot])
    }

    /// Replace a whole slab file on one member with `src` bytes (used to stage
    /// a both-copies-valid-but-divergent row for A11/A27-style conflicts).
    pub fn replace_slab_file(&self, member: u32, slab: u32, src: &Path) {
        let (bin, _) = self.paths(member, slab);
        let bytes = fs::read(src).unwrap();
        let mut file = OpenOptions::new().write(true).open(&bin).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_all().unwrap();
    }

    pub fn apply_one_write(&self, slab: u32, row: u8, write: &RedoMemberWrite) {
        let (bin, crc) = self.paths(write.member_id, slab);
        let mut chunks = write.data_bytes.chunks_exact(CLUSTER_SIZE);
        for cluster in 0..STRIPE_CLUSTERS {
            if write.cluster_mask & (1 << cluster) != 0 {
                let offset = u64::from(row) * STRIPE_SIZE as u64 + (cluster * CLUSTER_SIZE) as u64;
                write_at(&bin, offset, chunks.next().unwrap());
            }
        }
        assert!(chunks.next().is_none());
        write_at(
            &crc,
            u64::from(row) * SLAB_CRC_ROW_BYTES as u64,
            &encode_crc_row(&write.row_crcs),
        );
    }
}

pub fn make(pool: &PoolEngine, name: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

pub fn read(pool: &PoolEngine, id: u64) -> Vec<u8> {
    let mut buf = vec![0; pool.stat_id(id).unwrap().size as usize];
    assert_eq!(pool.read_at(id, 0, &mut buf).unwrap(), buf.len());
    buf
}

/// Completed member operations from the flight recorder (A08/A34 evidence).
pub fn completed_ops(pool: &PoolEngine, op: &str) -> usize {
    pool.io_flight_snapshot()
        .events
        .iter()
        .filter(|event| event.phase == usbpool_core::IoTracePhase::Done && event.op == op)
        .count()
}

/// Completed read byte total attributed to one member (A34 alternation ratio).
pub fn completed_read_bytes(pool: &PoolEngine, member: usize) -> u64 {
    pool.io_flight_snapshot()
        .events
        .iter()
        .filter(|event| {
            event.phase == usbpool_core::IoTracePhase::Done
                && event.op == "read"
                && event.member_id == member
        })
        .map(|event| event.bytes as u64)
        .sum()
}

fn read_at(path: &Path, offset: u64, data: &mut [u8]) {
    let mut file = fs::File::open(path).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.read_exact(data).unwrap();
}

fn write_at(path: &Path, offset: u64, data: &[u8]) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(data).unwrap();
    file.sync_all().unwrap();
}
