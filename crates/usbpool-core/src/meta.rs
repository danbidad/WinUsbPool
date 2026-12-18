use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt::Write as _;
use std::fs;
use std::ops::Bound::{Excluded, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use lru::LruCache;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};

use crate::compress::StoredCodec;
use crate::io::shard_path;
use crate::mask::PayloadMask;
use crate::recovery_log::{Operation as RecoveryOperation, Record as RecoveryRecord};
use crate::shard_frame::{self, STRIPE_HEADER_LEN};
use crate::stage::StripeKey;
use crate::stats::{MetadataCostStats, PoolStatsSnapshot};
use crate::{MemberRecord, MemberState, PoolError, PoolManifest, RaidMode, Result};

#[path = "meta_packs.rs"]
mod packs;

pub(crate) use packs::{pack_physical_signature, PackUsageBreakdown, SmallPackEntry, SmallPackRecord};

const ROOT_ID: u64 = 1;
const META_BATCH_MAX_OPS: usize = 256;
const DIR_LISTING_MAX_DIRS: usize = 64;
const DIR_LISTING_MAX_ENTRIES: usize = 250_000;
const CURRENT_META_SCHEMA_VERSION: i32 = 1;
pub(crate) const DB_NAME: &str = "meta.db";
pub const MAX_NAME_UTF16_UNITS: usize = 255;

pub(crate) struct PendingDeleteLog {
    pub targets: (u32, Option<u32>),
    pub frames: Vec<Vec<u8>>,
}

pub(crate) fn validate_schema_version(user_version: i32) -> Result<()> {
    if user_version > CURRENT_META_SCHEMA_VERSION {
        return Err(PoolError::InvalidConfig(format!(
            "unsupported metadata schema version {user_version}"
        )));
    }
    Ok(())
}

pub(crate) fn check_schema_version(conn: &Connection) -> Result<i32> {
    let version = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    validate_schema_version(version)?;
    Ok(version)
}

pub(crate) fn read_pool_id(conn: &Connection) -> rusqlite::Result<String> {
    conn.query_row("SELECT pool_id FROM meta_state WHERE id = 1", [], |row| {
        row.get(0)
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InspectedMetaDir {
    pub pool_id: String,
    pub pool_name: String,
    pub raid_mode: Option<RaidMode>,
    pub expected_member_ids: Vec<u32>,
}

/// Read the pool identity, RAID mode, and expected membership from an existing metadata DB.
pub fn inspect_meta_dir(root: &Path) -> Result<InspectedMetaDir> {
    let conn = Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let (pool_id, settings): (String, String) = conn.query_row(
        "SELECT pool_id, settings FROM meta_state WHERE id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let (pool_name, raid_mode) = serde_json::from_str::<PoolManifest>(&settings)
        .map(|settings| (settings.pool_name, Some(settings.raid_mode)))
        .unwrap_or_default();
    let expected_member_ids = read_members(&conn)?
        .into_iter()
        .map(|member| member.member_id)
        .collect();
    Ok(InspectedMetaDir {
        pool_id,
        pool_name,
        raid_mode,
        expected_member_ids,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeKind {
    File,
    Directory,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum FileTier {
    #[default]
    Normal = 0,
    HotAuto = 1,
    HotRule = 2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StripeExtent {
    pub write_gen: u64,
    // Persisted member ID, independent of worker position.
    pub disk_idx: usize,
    pub disk_offset: u64,
    pub stored_len: usize,
    pub codec: StoredCodec,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileEntry {
    pub id: u64,
    pub parent_id: u64,
    pub name: String,
    pub kind: NodeKind,
    pub size: u64,
    pub created_ns: i64,
    pub modified_ns: i64,
    pub accessed_ns: i64,
    pub attributes: u32,
    pub tier: FileTier,
    pub(crate) last_write_ns: i64,
    pub(crate) random_writes: u32,
    pub(crate) incompressible: bool,
}

enum DeferredMetaOp {
    Create(FileEntry),
    SetTimesAndAttrs {
        id: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    },
}

const ZERO_RANGE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS zero_ranges (
    file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
    start_stripe INTEGER NOT NULL CHECK(start_stripe >= 0),
    stripe_count INTEGER NOT NULL CHECK(stripe_count > 0),
    PRIMARY KEY (file_id, start_stripe)
);";

struct ZeroRangeUpdate {
    old: Vec<(u64, u64)>,
    new: Vec<(u64, u64)>,
    legacy: bool,
    stripe_delta: i64,
}

impl ZeroRangeUpdate {
    fn apply(&mut self, tx: &Transaction<'_>, id: u64) -> Result<()> {
        if self.old == self.new {
            return Ok(());
        }
        self.stripe_delta = if self.legacy {
            // Rebuild also opens legacy databases. Keep their on-disk representation
            // until a live mutation changes zero coverage, then convert atomically.
            let persisted = read_zero_ranges(tx, id)?;
            tx.execute(
                "DELETE FROM stripe_map WHERE file_id = ?1 AND codec = ?2",
                params![id, StoredCodec::Zero as u8],
            )?;
            apply_zero_ranges_diff(tx, id, &persisted, &self.new)?
        } else {
            apply_zero_ranges_diff(tx, id, &self.old, &self.new)?
        };
        Ok(())
    }
}

const SCRUB_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS scrub_file_state (
        file_id INTEGER PRIMARY KEY REFERENCES nodes(id) ON DELETE CASCADE,
        last_scrubbed_gen INTEGER NOT NULL DEFAULT 0,
        last_scrubbed_ns INTEGER NOT NULL DEFAULT 0,
        last_clean_gen INTEGER NOT NULL DEFAULT 0,
        last_clean_ns INTEGER NOT NULL DEFAULT 0,
        unresolved_gen INTEGER NOT NULL DEFAULT 0,
        unresolved_errors INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS scrub_state (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        last_full_scrub_gen INTEGER NOT NULL DEFAULT 0,
        last_full_scrub_ns INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS pack_scrub_state (
        pack_id INTEGER PRIMARY KEY,
        last_verified_sig TEXT NOT NULL,
        last_verified_at_ns INTEGER NOT NULL,
        unresolved INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS parity_scrub_state (
        group_id INTEGER PRIMARY KEY,
        last_verified_sig TEXT NOT NULL,
        last_verified_at_ns INTEGER NOT NULL,
        unresolved INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS scrub_checkpoint (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        pool_id TEXT NOT NULL, member_ids TEXT NOT NULL, mode TEXT NOT NULL,
        started_gen INTEGER NOT NULL, started_ns INTEGER NOT NULL,
        last_completed_file_id INTEGER NOT NULL,
        last_completed_stripe_idx INTEGER NOT NULL,
        last_completed_parity_id INTEGER NOT NULL,
        last_completed_pack_id INTEGER NOT NULL,
        stripes_checked INTEGER NOT NULL DEFAULT 0,
        stripes_corrupt INTEGER NOT NULL DEFAULT 0,
        stripes_repaired INTEGER NOT NULL DEFAULT 0,
        parity_checked INTEGER NOT NULL DEFAULT 0,
        parity_corrupt INTEGER NOT NULL DEFAULT 0,
        parity_repaired INTEGER NOT NULL DEFAULT 0,
        packs_checked INTEGER NOT NULL DEFAULT 0,
        packs_corrupt INTEGER NOT NULL DEFAULT 0,
        packs_repaired INTEGER NOT NULL DEFAULT 0
    );";

const LOCAL_TAIL_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS local_tails (
        file_id INTEGER PRIMARY KEY REFERENCES nodes(id) ON DELETE CASCADE,
        file_offset INTEGER NOT NULL CHECK(file_offset >= 0),
        tail_len INTEGER NOT NULL CHECK(tail_len > 0),
        write_gen INTEGER NOT NULL DEFAULT 0,
        crc32 INTEGER
    );
    CREATE TABLE IF NOT EXISTS ssd_undo_tail_meta (
        file_id INTEGER PRIMARY KEY,
        file_offset INTEGER NOT NULL CHECK(file_offset >= 0),
        write_gen INTEGER NOT NULL DEFAULT 0,
        crc32 INTEGER
    );";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LocalTailMeta {
    pub file_offset: u64,
    pub tail_len: u64,
    pub write_gen: u64,
    pub crc32: Option<u32>,
}

pub(crate) struct SsdUndo {
    pub file_id: u64,
    pub stripe_idx: i64,
    pub data: Vec<u8>,
    pub tail_meta: Option<LocalTailMeta>,
}

struct DirListingCache {
    listings: LruCache<u64, Arc<[FileEntry]>>,
    entry_count: usize,
}

impl DirListingCache {
    fn new() -> Self {
        Self {
            listings: LruCache::unbounded(),
            entry_count: 0,
        }
    }

    fn insert(&mut self, dir_id: u64, entries: &Arc<[FileEntry]>) {
        if entries.len() > DIR_LISTING_MAX_ENTRIES {
            return;
        }
        while self.listings.len() >= DIR_LISTING_MAX_DIRS
            || self.entry_count + entries.len() > DIR_LISTING_MAX_ENTRIES
        {
            let (_, evicted) = self.listings.pop_lru().unwrap();
            self.entry_count -= evicted.len();
        }
        self.listings.put(dir_id, Arc::clone(entries));
        self.entry_count += entries.len();
    }

    fn invalidate(&mut self, dir_id: u64) {
        if let Some(entries) = self.listings.pop(&dir_id) {
            self.entry_count -= entries.len();
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MetaPhysicalUsage {
    pub logical_usb_bytes: u64,
    pub payload_usb_bytes: u64,
    pub stripe_header_usb_bytes: u64,
    pub parity_usb_bytes: u64,
    pub pack_overhead_usb_bytes: u64,
    pub active_protected_usb_bytes: u64,
    pub pending_reclaim_usb_bytes: u64,
    pub compressed_original_bytes: u64,
    pub compressed_physical_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PhysicalScrubState {
    pub last_verified_sig: String,
    pub last_verified_at_ns: i64,
    pub unresolved: bool,
}

impl PhysicalScrubState {
    fn allows_skip(&self, sig: &str, now_ns: i64, stale_after_ns: Option<i64>) -> bool {
        !self.unresolved
            && self.last_verified_sig == sig
            && stale_after_ns.is_none_or(|interval| {
                now_ns.saturating_sub(self.last_verified_at_ns).max(0) < interval
            })
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ScrubPageBounds {
    pub generation: i64,
    last_stripe: Option<StripeKey>,
    last_pack: u64,
    last_parity: u64,
}

pub(crate) struct ScrubStripePage {
    pub stripes: Vec<(StripeKey, StripeExtent)>,
    // The last candidate, even if its generation made it ineligible.
    pub next_after: Option<StripeKey>,
}

pub(crate) fn parity_physical_signature(group: &crate::parity::Group) -> String {
    let mut sig = format!(
        "v1:{}:{}:{}:{}:{}",
        group.id, group.disk, group.offset, group.size, group.crc
    );
    for &((file, stripe), extent) in &group.stripes {
        write!(
            sig,
            ";{}:{}:{}:{}:{}:{}",
            file,
            stripe,
            extent.disk_idx,
            extent.disk_offset,
            extent.stored_len,
            extent.codec as u8
        )
        .expect("writing to a String cannot fail");
    }
    sig
}

enum PhysicalScrubTarget {
    Pack,
    Parity,
}

impl PhysicalScrubTarget {
    fn tables(&self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Pack => ("pack_scrub_state", "pack_id", "small_packs"),
            Self::Parity => ("parity_scrub_state", "group_id", "parity_groups"),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct MetaUsageCounters {
    pub meta_stats_rev: u64,
    pub pack_stats_rev: u64,
    pub extent_logical_bytes: u64,
    pub extent_payload_bytes: u64,
    pub zero_extent_count: u64,
    pub zero_range_stripes: u64,
    pub framed_extent_count: u64,
    pub hot_files_count: u64,
    pub incompressible_files_skipped: u64,
    pub cached_parity_bytes: Option<u64>,
    pub cached_unpacked_tail_bytes: Option<u64>,
    pub cached_pack_usage: Option<PackUsageBreakdown>,
    pub recompute_hits: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CachedMetaUsageSummary {
    pub extent_logical_bytes: u64,
    pub extent_payload_bytes: u64,
    pub zero_extent_count: u64,
    pub zero_range_stripes: u64,
    pub framed_extent_count: u64,
    pub stripe_header_bytes: u64,
    pub hot_files_count: u64,
    pub incompressible_files_skipped: u64,
    pub parity_bytes: u64,
    pub unpacked_tail_bytes: u64,
    pub pack_usage: PackUsageBreakdown,
}

#[derive(Default)]
struct UsageSqlChanges {
    parity: bool,
    tail: bool,
    pack: bool,
}

impl MetaUsageCounters {
    fn add_extent(&mut self, stripe: u64, extent: StripeExtent) {
        self.extent_logical_bytes += stripe;
        self.extent_payload_bytes += extent.stored_len as u64;
        self.zero_extent_count += u64::from(extent.codec == StoredCodec::Zero);
        self.framed_extent_count += u64::from(extent.stored_len != 0);
    }

    fn remove_extent(&mut self, stripe: u64, extent: StripeExtent) {
        self.extent_logical_bytes -= stripe;
        self.extent_payload_bytes -= extent.stored_len as u64;
        self.zero_extent_count -= u64::from(extent.codec == StoredCodec::Zero);
        self.framed_extent_count -= u64::from(extent.stored_len != 0);
    }

    fn add_node(&mut self, entry: &FileEntry) {
        self.hot_files_count += u64::from(entry.tier != FileTier::Normal);
        self.incompressible_files_skipped += u64::from(entry.incompressible);
    }

    fn remove_node(&mut self, entry: &FileEntry) {
        self.hot_files_count -= u64::from(entry.tier != FileTier::Normal);
        self.incompressible_files_skipped -= u64::from(entry.incompressible);
    }

    fn summary(
        &self,
        parity_bytes: u64,
        unpacked_tail_bytes: u64,
        pack_usage: PackUsageBreakdown,
    ) -> CachedMetaUsageSummary {
        CachedMetaUsageSummary {
            extent_logical_bytes: self.extent_logical_bytes,
            extent_payload_bytes: self.extent_payload_bytes,
            zero_extent_count: self.zero_extent_count,
            zero_range_stripes: self.zero_range_stripes,
            framed_extent_count: self.framed_extent_count,
            stripe_header_bytes: self.framed_extent_count * STRIPE_HEADER_LEN as u64,
            hot_files_count: self.hot_files_count,
            incompressible_files_skipped: self.incompressible_files_skipped,
            parity_bytes,
            unpacked_tail_bytes,
            pack_usage,
        }
    }
}

pub struct MetaStore {
    cost_stats: Arc<MetadataCostStats>,
    pub(crate) conn: Connection,
    _snapshot: Option<MetadataSnapshot>,
    nodes: HashMap<u64, FileEntry>,
    children: HashMap<u64, HashMap<String, u64>>,
    dir_listing_cache: Mutex<DirListingCache>,
    hot: BTreeSet<u64>,
    usage: RefCell<MetaUsageCounters>,
    pack_entries: HashMap<u64, SmallPackEntry>,
    local_tails: HashMap<u64, LocalTailMeta>,
    pub(crate) explicit_zero_coverage: bool,
    extents: BTreeMap<StripeKey, StripeExtent>,
    live_bytes: BTreeMap<(u64, usize), (u64, u64)>,
    zero_ranges: HashMap<u64, Vec<(u64, u64)>>,
    legacy_zero_stripes: HashMap<u64, Vec<u64>>,
    lost_ranges: BTreeMap<u64, Vec<(u64, u64)>>,
    // Live ranges can shrink before the corresponding buffered writes are durable.
    live_lost_ranges: BTreeMap<u64, Vec<(u64, u64)>>,
    stripe_size: u64,
    next_file_id: u64,
    generation: i64,
    defer_meta_commits: bool,
    deferred_ops: Vec<DeferredMetaOp>,
    deferred_since: Option<Instant>,
    deferred_creates: HashMap<u64, usize>,
    deferred_attrs: HashMap<u64, usize>,
}

// SQLite may create or update shared memory even when a WAL database is opened
// read-only. Read the DB and recovery journals through disposable files instead.
pub(crate) struct MetadataSnapshot(pub(crate) PathBuf);

impl MetadataSnapshot {
    pub(crate) fn copy(db: &Path) -> std::io::Result<Self> {
        let path = std::env::temp_dir().join(format!("usbpool-meta-{}.db", uuid::Uuid::new_v4()));
        let mut dest = Self::new_file(&path)?;
        let snapshot = Self(path);
        let copied = fs::File::open(db).and_then(|mut source| std::io::copy(&mut source, &mut dest));
        drop(dest);
        copied?;

        for suffix in ["-wal", "-journal"] {
            let mut source = match fs::File::open(Self::sidecar(db, suffix)) {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            let mut dest = Self::new_file(&Self::sidecar(&snapshot.0, suffix))?;
            std::io::copy(&mut source, &mut dest)?;
        }
        Ok(snapshot)
    }

    fn new_file(path: &Path) -> std::io::Result<fs::File> {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(path)
    }

    fn sidecar(db: &Path, suffix: &str) -> PathBuf {
        let mut path = db.as_os_str().to_os_string();
        path.push(suffix);
        path.into()
    }
}

impl Drop for MetadataSnapshot {
    fn drop(&mut self) {
        for suffix in ["-wal", "-journal", "-shm", ""] {
            let _ = remove_if_present(&Self::sidecar(&self.0, suffix));
        }
    }
}

impl MetaStore {
    pub(crate) fn can_reinitialize(
        db: &Path,
        prior_pools: &BTreeSet<String>,
        has_cache_data: bool,
    ) -> bool {
        let Ok(snapshot) = MetadataSnapshot::copy(db) else {
            return false;
        };
        let Ok(conn) = Connection::open_with_flags(&snapshot.0, OpenFlags::SQLITE_OPEN_READ_ONLY)
        else {
            return false;
        };
        let pool = read_pool_id(&conn);
        pool.is_ok_and(|id| prior_pools.contains(&id))
            || (!has_cache_data
                && conn
                    .query_row("SELECT NOT EXISTS(SELECT 1 FROM nodes WHERE id != 1)", [], |row| {
                        row.get::<_, bool>(0)
                    })
                    .unwrap_or(false))
    }

    pub(crate) fn initialize(root: &Path, manifest: &PoolManifest, count: usize) -> Result<Self> {
        let source = root.join(DB_NAME);
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&source)?;
        let mut conn = Connection::open(&source)?;
        configure(&conn)?;
        let time = now_ns();
        let tx = conn.transaction()?;
        tx.execute_batch(
            "CREATE TABLE nodes (
                id INTEGER PRIMARY KEY,
                parent_id INTEGER NOT NULL,
                name TEXT NOT NULL,
                kind INTEGER NOT NULL CHECK(kind IN (0, 1)),
                size INTEGER NOT NULL CHECK(size >= 0),
                created_ns INTEGER NOT NULL,
                modified_ns INTEGER NOT NULL,
                accessed_ns INTEGER NOT NULL,
                attributes INTEGER NOT NULL,
                tier INTEGER NOT NULL DEFAULT 0 CHECK(tier IN (0, 1, 2)),
                last_write_ns INTEGER NOT NULL DEFAULT 0,
                random_writes INTEGER NOT NULL DEFAULT 0,
                incompressible INTEGER NOT NULL DEFAULT 0,
                last_write_gen INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE meta_state (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                next_file_id INTEGER NOT NULL,
                generation INTEGER NOT NULL,
                pool_id TEXT NOT NULL,
                next_member_id INTEGER NOT NULL,
                settings TEXT NOT NULL,
                explicit_zero_coverage INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE members (
                member_id INTEGER PRIMARY KEY,
                state INTEGER NOT NULL CHECK(state IN (0, 1)),
                added_at_unix_ms INTEGER NOT NULL
            );
            CREATE TABLE pending_add (
                member_id INTEGER PRIMARY KEY,
                root BLOB NOT NULL
            );
            CREATE TABLE pending_remove (
                member_id INTEGER PRIMARY KEY,
                root BLOB NOT NULL,
                backup_gen INTEGER,
                backup_verified_members TEXT NOT NULL DEFAULT '[]'
            );
            CREATE TABLE pending_relocation (
                file_id INTEGER NOT NULL,
                disk_idx INTEGER NOT NULL,
                PRIMARY KEY (file_id, disk_idx)
            );
            CREATE TABLE pending_reclaim (
                file_id INTEGER NOT NULL,
                disk_idx INTEGER NOT NULL,
                PRIMARY KEY (file_id, disk_idx)
            );
            CREATE TABLE dirty_stripes (
                file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
                stripe_idx INTEGER NOT NULL CHECK(stripe_idx >= 0),
                write_gen INTEGER NOT NULL DEFAULT 0,
                crc32 INTEGER,
                PRIMARY KEY (file_id, stripe_idx)
            );
            CREATE TABLE stripe_map (
                file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
                stripe_idx INTEGER NOT NULL CHECK(stripe_idx >= 0),
                disk_idx INTEGER NOT NULL REFERENCES members(member_id),
                disk_offset INTEGER NOT NULL CHECK(disk_offset >= 0),
                stored_len INTEGER NOT NULL CHECK(stored_len >= 0),
                codec INTEGER NOT NULL CHECK(codec IN (0, 1, 2, 3)),
                write_gen INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (file_id, stripe_idx)
            );
            CREATE TABLE pending_compaction (
                file_id INTEGER NOT NULL,
                disk_idx INTEGER NOT NULL,
                ready INTEGER NOT NULL CHECK(ready IN (0, 1)),
                PRIMARY KEY (file_id, disk_idx)
            );
            CREATE TABLE ssd_undo (
                file_id INTEGER NOT NULL,
                stripe_idx INTEGER NOT NULL CHECK(stripe_idx >= -1),
                data BLOB NOT NULL,
                PRIMARY KEY (file_id, stripe_idx)
            );
            CREATE TABLE pending_cleanup (
                file_id INTEGER PRIMARY KEY,
                full_bytes INTEGER
            );",
        )?;
        tx.execute_batch(SCRUB_SCHEMA)?;
        tx.execute_batch(LOCAL_TAIL_SCHEMA)?;
        tx.execute(
            "INSERT INTO meta_state VALUES (1, 2, 1, ?1, ?2, ?3, 1)",
            params![manifest.pool_id, count, serde_json::to_string(manifest)?],
        )?;
        for id in 0..count {
            tx.execute(
                "INSERT INTO members VALUES (?1, 0, ?2)",
                params![id, manifest.created_at_unix_ms],
            )?;
        }
        insert(
            &tx,
            &FileEntry {
                id: ROOT_ID,
                parent_id: ROOT_ID,
                name: String::new(),
                kind: NodeKind::Directory,
                size: 0,
                created_ns: time,
                modified_ns: time,
                accessed_ns: time,
                attributes: 0x10,
                tier: FileTier::Normal,
                last_write_ns: 0,
                random_writes: 0,
                incompressible: false,
            },
        )?;
        tx.commit()?;
        Self::load(conn)
    }

    pub(crate) fn inspect_members(root: &Path) -> Result<(String, Vec<MemberRecord>)> {
        // Discovery also runs before an explicitly read-only mount.
        let snapshot = MetadataSnapshot::copy(&root.join(DB_NAME))?;
        let conn = Connection::open_with_flags(&snapshot.0, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let pool_id = read_pool_id(&conn)?;
        Ok((pool_id, read_members(&conn)?))
    }

    pub(crate) fn members(&self) -> Result<Vec<MemberRecord>> {
        read_members(&self.conn)
    }

    pub(crate) fn check_settings(&self, manifest: &PoolManifest, meta_dir: &Path) -> Result<()> {
        let json: String =
            self.conn
                .query_row("SELECT settings FROM meta_state WHERE id = 1", [], |row| {
                    row.get(0)
                })?;
        let mut stored: PoolManifest = serde_json::from_str(&json)?;
        stored.member_id = manifest.member_id;
        if stored.meta_dir == meta_dir {
            stored.meta_dir = manifest.meta_dir.clone();
        }
        if &stored != manifest {
            return Err(PoolError::MemberMismatch(
                "manifest settings differ from metadata".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn next_member_id(&self) -> Result<u32> {
        let next: u64 = self.conn.query_row(
            "SELECT next_member_id FROM meta_state WHERE id = 1",
            [],
            |row| row.get(0),
        )?;
        u32::try_from(next).map_err(|_| PoolError::InvalidConfig("member IDs exhausted".into()))
    }

    pub(crate) fn pending_add(&self) -> Result<Option<(u32, PathBuf)>> {
        Ok(self
            .conn
            .query_row("SELECT member_id, root FROM pending_add", [], |row| {
                Ok((row.get(0)?, read_path(row.get(1)?)?))
            })
            .optional()?)
    }

    pub(crate) fn begin_add(&self, id: u32, root: &Path) -> Result<()> {
        self.conn.execute(
            "INSERT INTO pending_add VALUES (?1, ?2)",
            params![id, encode_path(root)],
        )?;
        Ok(())
    }

    pub(crate) fn register_member(&mut self, id: u32) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            tx.execute(
                "INSERT INTO members VALUES (?1, 0, ?2)",
                params![id, now_ns() / 1_000_000],
            )?;
            tx.execute(
                "UPDATE meta_state SET next_member_id = ?1 WHERE id = 1",
                [u64::from(id) + 1],
            )?;
            tx.execute("DELETE FROM pending_add WHERE member_id = ?1", [id])?;
            Ok(())
        })
    }

    pub(crate) fn mark_removing(&mut self, id: u32) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            tx.execute("UPDATE members SET state = 1 WHERE member_id = ?1", [id])?;
            Ok(())
        })
    }

    pub(crate) fn forget_member(&mut self, id: u32, root: &Path) -> Result<()> {
        self.ensure_retirement_backup_columns()?;
        self.commit(self.next_file_id, |tx| {
            tx.execute("DELETE FROM members WHERE member_id = ?1", [id])?;
            tx.execute("DELETE FROM pending_reclaim WHERE disk_idx = ?1", [id])?;
            tx.execute(
                "INSERT INTO pending_remove (member_id, root) VALUES (?1, ?2)",
                params![id, encode_path(root)],
            )?;
            Ok(())
        })
    }

    pub(crate) fn inspect_retirements(root: &Path) -> Result<Vec<(u32, PathBuf)>> {
        let conn =
            Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Self::read_retirements(&conn)
    }

    pub(crate) fn retirements(&self) -> Result<Vec<(u32, PathBuf)>> {
        Self::read_retirements(&self.conn)
    }

    fn read_retirements(conn: &Connection) -> Result<Vec<(u32, PathBuf)>> {
        let mut stmt = conn.prepare("SELECT member_id, root FROM pending_remove")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, read_path(r.get(1)?)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn ensure_retirement_backup_columns(&self) -> Result<()> {
        for (column, definition) in [
            ("backup_gen", "INTEGER"),
            ("backup_verified_members", "TEXT NOT NULL DEFAULT '[]'"),
        ] {
            let exists: bool = self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('pending_remove') WHERE name = ?1)",
                [column],
                |row| row.get(0),
            )?;
            if !exists {
                self.conn.execute(
                    &format!("ALTER TABLE pending_remove ADD COLUMN {column} {definition}"),
                    [],
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn retirement_backup(&self, id: u32) -> Result<(Option<u64>, Vec<u32>)> {
        self.ensure_retirement_backup_columns()?;
        let (generation, members): (_, String) = self.conn.query_row(
            "SELECT backup_gen, backup_verified_members FROM pending_remove WHERE member_id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok((generation, serde_json::from_str(&members)?))
    }

    pub(crate) fn record_retirement_backup(
        &self,
        id: u32,
        generation: u64,
        members: &[u32],
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE pending_remove SET backup_gen = ?2, backup_verified_members = ?3 WHERE member_id = ?1",
            params![id, generation, serde_json::to_string(members)?],
        )?;
        Ok(())
    }

    pub(crate) fn finish_retirement(&self, id: u32) -> Result<()> {
        self.conn
            .execute("DELETE FROM pending_remove WHERE member_id = ?1", [id])?;
        Ok(())
    }

    pub(crate) fn durable_maintenance(&self) -> Result<()> {
        self.conn.pragma_update(None, "synchronous", "FULL")?;
        Ok(())
    }

    pub(crate) fn with_full_sync<T>(
        &mut self,
        action: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let previous: i64 = self
            .conn
            .pragma_query_value(None, "synchronous", |row| row.get(0))?;
        if previous == 2 {
            // Offline maintenance already uses FULL throughout.
            return action(self);
        }
        self.conn.pragma_update(None, "synchronous", "FULL")?;
        let result = action(self);
        let restored = self.conn.pragma_update(None, "synchronous", "NORMAL");
        let value = result?;
        restored?;
        Ok(value)
    }

    pub(crate) fn flush_wal(&mut self) -> Result<()> {
        // Advance the generation to ensure this transaction writes a WAL frame.
        // This syncs earlier commits even while a backup reader pins the WAL.
        self.commit_full(|_| Ok(()))
    }

    pub(crate) fn begin_relocation(&mut self, destinations: &[(u64, usize)]) -> Result<()> {
        let tx = self.conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        for &(file, disk) in destinations {
            tx.execute(
                "INSERT INTO pending_relocation VALUES (?1, ?2)",
                params![file, disk],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn commit_relocation(
        &mut self,
        extents: &[(StripeKey, StripeExtent)],
        reclaim: &[(u64, usize)],
    ) -> Result<()> {
        self.commit(self.next_file_id, |tx| {
            put_extents(tx, extents)?;
            for &(file, disk) in reclaim {
                tx.execute(
                    "INSERT OR IGNORE INTO pending_reclaim VALUES (?1, ?2)",
                    params![file, disk],
                )?;
            }
            tx.execute("DELETE FROM pending_relocation", [])?;
            Ok(())
        })?;
        self.update_extents(extents);
        Ok(())
    }

    pub(crate) fn relocations(&self) -> Result<Vec<(u64, usize)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, disk_idx FROM pending_relocation")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn commit_member_stripe(
        &mut self,
        key: StripeKey,
        old: StripeExtent,
        new: StripeExtent,
        live: bool,
        groups: &[u64],
    ) -> Result<()> {
        let extents = [(key, new)];
        self.commit(self.next_file_id, |tx| {
            if live {
                put_extents(tx, &extents)?;
            }
            for &group in groups {
                crate::parity::relocate_stripe_in_tx(
                    tx, group, key.0, key.1, old.disk_idx, new.disk_idx, new.disk_offset,
                )?;
                if (old.stored_len, old.codec, old.write_gen) != (new.stored_len, new.codec, new.write_gen) {
                    tx.execute(
                        "UPDATE parity_group_stripes SET stored_len = ?1, codec = ?2, write_gen = ?7
                         WHERE group_id = ?3 AND file_id = ?4 AND stripe_idx = ?5 AND disk_idx = ?6",
                        params![new.stored_len, new.codec as u8, group, key.0, key.1, new.disk_idx, new.write_gen],
                    )?;
                }
            }
            tx.execute(
                "DELETE FROM pending_relocation WHERE file_id = ?1 AND disk_idx = ?2",
                params![key.0, new.disk_idx],
            )?;
            Ok(())
        })?;
        if live {
            self.update_extents(&extents);
        }
        Ok(())
    }

    pub(crate) fn commit_member_parity(
        &mut self, group: u64, old: u32, new: u32, offset: u64,
    ) -> Result<()> {
        self.commit_full(|tx| crate::parity::relocate_parity_disk(tx, group, old, new, offset))
    }

    pub(crate) fn clear_relocations(&self) -> Result<()> {
        self.conn.execute("DELETE FROM pending_relocation", [])?;
        Ok(())
    }

    pub(crate) fn reclaims(&self) -> Result<Vec<(u64, usize)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, disk_idx FROM pending_reclaim")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn clear_reclaim(&self, file: u64, disk: usize) -> Result<()> {
        self.conn.execute(
            "DELETE FROM pending_reclaim WHERE file_id = ?1 AND disk_idx = ?2",
            params![file, disk],
        )?;
        Ok(())
    }

    pub(crate) fn open(root: &Path, pool_id: &str) -> Result<Self> {
        let conn = Self::open_checked(&root.join(DB_NAME), pool_id)?;
        Self::load(conn)
    }

    pub(crate) fn open_read_only(root: &Path, pool_id: &str) -> Result<Self> {
        // SQLite opens WAL shared memory independently of the main DB access flags.
        // Stage and tail paths still point at the original metadata directory.
        let snapshot = MetadataSnapshot::copy(&root.join(DB_NAME))?;
        {
            let conn = Self::open_checked(&snapshot.0, pool_id)?;
            Self::ensure_schema(&conn)?;
        }
        let conn = Connection::open_with_flags(&snapshot.0, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut meta = Self::load_index(conn)?;
        meta._snapshot = Some(snapshot);
        Ok(meta)
    }

    fn open_checked(path: &Path, pool_id: &str) -> Result<Connection> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        // Reject a future version in a committed WAL without checkpointing it on close.
        use rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE;
        conn.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
        check_schema_version(&conn)?;
        conn.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, false)?;
        check_pool_id(&conn, pool_id)?;
        let check: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
        if check != "ok" {
            return Err(PoolError::InvalidPoolState(check));
        }
        configure(&conn)?;
        Ok(conn)
    }

    pub(crate) fn inspect_stats(
        root: &Path,
        pool_id: &str,
        stripe: u64,
    ) -> Result<PoolStatsSnapshot> {
        let mut conn =
            Connection::open_with_flags(root.join(DB_NAME), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        check_pool_id(&conn, pool_id)?;
        let tx = conn.transaction()?;
        let (stripes, physical_usb_bytes, zero_stripes_skipped): (u64, u64, u64) = tx.query_row(
            "SELECT count(*), coalesce(sum(stored_len), 0), count(CASE WHEN codec = 3 THEN 1 END)
             FROM stripe_map",
            [],
            |row| Ok((row.get::<_, u64>(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let range_stripes: u64 = if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'zero_ranges')",
            [], |row| row.get::<_, bool>(0),
        )? {
            let mut query = tx.prepare("SELECT stripe_count FROM zero_ranges")?;
            let mut counts = query.query_map([], |row| row.get::<_, u64>(0))?;
            counts.try_fold(0u64, |sum, count| count.map(|count| sum.saturating_add(count)))?
        } else {
            0
        };
        let pending_dirty_stripes =
            tx.query_row("SELECT count(*) FROM dirty_stripes", [], |row| row.get(0))?;
        let (hot_files_count, tails) = tx.query_row(
            "SELECT count(*), coalesce(sum(size % ?1), 0) FROM nodes WHERE tier <> 0",
            [stripe],
            |row| Ok((row.get(0)?, row.get::<_, u64>(1)?)),
        )?;
        let hot_dirty: u64 = tx.query_row(
            "SELECT count(*) FROM dirty_stripes JOIN nodes ON nodes.id = file_id WHERE tier <> 0",
            [],
            |row| row.get(0),
        )?;
        let incompressible_files_skipped = tx.query_row(
            "SELECT count(*) FROM nodes WHERE incompressible <> 0",
            [],
            |row| row.get(0),
        )?;
        let has_packs: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'small_packs')",
            [], |row| row.get(0),
        )?;
        let (packed_logical, packed_physical) = if has_packs {
            packs::packed_usage(&tx)?
        } else {
            (0, 0)
        };
        Ok(PoolStatsSnapshot {
            logical_usb_bytes: stripes.saturating_add(range_stripes)
                .saturating_mul(stripe)
                .saturating_add(packed_logical),
            physical_usb_bytes: physical_usb_bytes.saturating_add(packed_physical),
            zero_stripes_skipped: zero_stripes_skipped.saturating_add(range_stripes),
            pending_dirty_stripes,
            hot_files_count,
            hot_tier_bytes: tails.saturating_add(hot_dirty.saturating_mul(stripe)),
            incompressible_files_skipped,
            ..PoolStatsSnapshot::default()
        })
    }

    fn load(conn: Connection) -> Result<Self> {
        let user_version = check_schema_version(&conn)?;
        Self::ensure_schema(&conn)?;
        let store = Self::load_index(conn)?;
        if user_version != CURRENT_META_SCHEMA_VERSION {
            store.conn.pragma_update(None, "user_version", CURRENT_META_SCHEMA_VERSION)?;
        }
        Ok(store)
    }

    fn ensure_schema(conn: &Connection) -> Result<()> {
        ensure_integer_column(conn, "meta_state", "explicit_zero_coverage")?;
        ensure_integer_column(conn, "stripe_map", "write_gen")?;
        packs::ensure_pack_schema(conn)?;
        crate::parity::ensure_schema(conn)?;
        conn.execute_batch(ZERO_RANGE_SCHEMA)?;
        conn.execute_batch(LOCAL_TAIL_SCHEMA)?;
        let has_last_write_gen = {
            let mut stmt = conn.prepare("PRAGMA table_info(nodes)")?;
            let columns = stmt.query_map([], |row| row.get::<_, String>(1))?;
            columns.collect::<rusqlite::Result<Vec<_>>>()?.iter().any(|name| name == "last_write_gen")
        };
        if !has_last_write_gen {
            conn.execute(
                "ALTER TABLE nodes ADD COLUMN last_write_gen INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        conn.execute_batch(SCRUB_SCHEMA)?;
        conn.execute_batch(
            "CREATE TRIGGER IF NOT EXISTS delete_pack_scrub_state AFTER DELETE ON small_packs
             BEGIN DELETE FROM pack_scrub_state WHERE pack_id = OLD.pack_id; END;
             CREATE TRIGGER IF NOT EXISTS delete_parity_scrub_state AFTER DELETE ON parity_groups
             BEGIN DELETE FROM parity_scrub_state WHERE group_id = OLD.group_id; END;",
        )?;
        {
            let tx = conn.unchecked_transaction()?;
            let columns = {
                let mut stmt = tx.prepare("PRAGMA table_info(scrub_file_state)")?;
                let names = stmt.query_map([], |row| row.get::<_, String>(1))?;
                names.collect::<rusqlite::Result<Vec<_>>>()?
            };
            for column in [
                "last_clean_gen",
                "last_clean_ns",
                "unresolved_gen",
                "unresolved_errors",
            ] {
                if !columns.iter().any(|name| name == column) {
                    tx.execute(
                        &format!("ALTER TABLE scrub_file_state ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0"),
                        [],
                    )?;
                }
            }
            if !columns.iter().any(|name| name == "last_clean_gen") {
                tx.execute(
                    "UPDATE scrub_file_state
                     SET last_clean_gen = last_scrubbed_gen, last_clean_ns = last_scrubbed_ns",
                    [],
                )?;
            }
            tx.commit()?;
        }
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS lost_ranges (
                file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
                offset INTEGER NOT NULL CHECK(offset >= 0),
                len INTEGER NOT NULL CHECK(len > 0),
                PRIMARY KEY (file_id, offset)
            );",
        )?;
        if !dirty_stripes_have_crc32(conn)? {
            conn.execute("ALTER TABLE dirty_stripes ADD COLUMN crc32 INTEGER", [])?;
        }
        if !dirty_stripes_have_write_gen(conn)? {
            conn.execute(
                "ALTER TABLE dirty_stripes ADD COLUMN write_gen INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        Ok(())
    }

    fn load_index(conn: Connection) -> Result<Self> {
        let settings: String =
            conn.query_row("SELECT settings FROM meta_state WHERE id = 1", [], |row| {
                row.get(0)
            })?;
        let stripe_size = serde_json::from_str::<PoolManifest>(&settings)?.stripe_size as u64;
        let lost_ranges = {
            let mut query = conn
                .prepare("SELECT file_id, offset, len FROM lost_ranges ORDER BY file_id, offset")?;
            let mut rows = query.query([])?;
            let mut ranges = BTreeMap::<u64, Vec<(u64, u64)>>::new();
            while let Some(row) = rows.next()? {
                ranges
                    .entry(row.get(0)?)
                    .or_default()
                    .push((row.get(1)?, row.get(2)?));
            }
            ranges
        };
        let (next_file_id, generation): (u64, i64) = conn.query_row(
            "SELECT next_file_id, generation FROM meta_state WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let explicit_zero_coverage = conn.query_row(
            "SELECT explicit_zero_coverage FROM meta_state WHERE id = 1",
            [], |row| row.get(0),
        )?;
        let pack_entries = packs::load_entries(&conn)?;
        let local_tails = {
            let mut stmt = conn.prepare(
                "SELECT file_id, file_offset, tail_len, write_gen, crc32 FROM local_tails",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get(0)?, LocalTailMeta {
                    file_offset: row.get(1)?,
                    tail_len: row.get(2)?,
                    write_gen: row.get(3)?,
                    crc32: row.get(4)?,
                }))
            })?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let mut store = Self {
            conn,
            _snapshot: None,
            nodes: HashMap::new(),
            children: HashMap::new(),
            dir_listing_cache: Mutex::new(DirListingCache::new()),
            hot: BTreeSet::new(),
            usage: RefCell::new(MetaUsageCounters::default()),
            pack_entries,
            local_tails,
            explicit_zero_coverage,
            extents: BTreeMap::new(),
            live_bytes: BTreeMap::new(),
            zero_ranges: HashMap::new(),
            legacy_zero_stripes: HashMap::new(),
            lost_ranges,
            live_lost_ranges: BTreeMap::new(),
            stripe_size,
            next_file_id,
            generation,
            defer_meta_commits: false,
            deferred_ops: Vec::new(),
            deferred_since: None,
            cost_stats: Arc::default(),
            deferred_creates: HashMap::new(),
            deferred_attrs: HashMap::new(),
        };
        {
            let mut stmt = store.conn.prepare(
                "SELECT id, parent_id, name, kind, size, created_ns, modified_ns, accessed_ns, attributes, tier, last_write_ns, random_writes, incompressible FROM nodes",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let kind = match row.get::<_, i64>(3)? {
                    0 => NodeKind::File,
                    1 => NodeKind::Directory,
                    _ => return Err(invalid_tree()),
                };
                let entry = FileEntry {
                    id: row.get(0)?,
                    parent_id: row.get(1)?,
                    name: row.get(2)?,
                    kind,
                    size: row.get(4)?,
                    created_ns: row.get(5)?,
                    modified_ns: row.get(6)?,
                    accessed_ns: row.get(7)?,
                    attributes: row.get(8)?,
                    tier: match row.get::<_, u8>(9)? {
                        0 => FileTier::Normal,
                        1 => FileTier::HotAuto,
                        2 => FileTier::HotRule,
                        _ => return Err(invalid_tree()),
                    },
                    last_write_ns: row.get(10)?,
                    random_writes: row.get(11)?,
                    incompressible: row.get(12)?,
                };
                if entry.tier != FileTier::Normal {
                    store.hot.insert(entry.id);
                }
                store.usage.get_mut().add_node(&entry);
                store.nodes.insert(entry.id, entry);
            }
        }
        if generation < 1
            || !store.nodes.get(&ROOT_ID).is_some_and(|root| {
                root.kind == NodeKind::Directory
                    && root.parent_id == ROOT_ID
                    && root.name.is_empty()
            })
        {
            return Err(invalid_tree());
        }
        for entry in store.nodes.values() {
            if entry.id == 0
                || entry.id >= next_file_id
                || (entry.kind == NodeKind::Directory && entry.size != 0)
            {
                return Err(invalid_tree());
            }
            if entry.id == ROOT_ID {
                continue;
            }
            if !valid_name_for_load(&entry.name)
                || !store
                    .nodes
                    .get(&entry.parent_id)
                    .is_some_and(|parent| parent.kind == NodeKind::Directory)
                || store
                    .children
                    .entry(entry.parent_id)
                    .or_default()
                    .insert(name_key(&entry.name), entry.id)
                    .is_some()
            {
                return Err(invalid_tree());
            }
        }
        let mut pending = vec![ROOT_ID];
        let mut visited = 0;
        while let Some(id) = pending.pop() {
            visited += 1;
            if let Some(children) = store.children.get(&id) {
                pending.extend(children.values().copied());
            }
        }
        if visited != store.nodes.len() {
            return Err(invalid_tree());
        }
        {
            let mut stmt = store.conn.prepare(
                "SELECT file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec, write_gen FROM stripe_map",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                store.extents.insert(
                    (row.get(0)?, row.get(1)?),
                    StripeExtent {
                        write_gen: row.get(6)?,
                        disk_idx: row.get(2)?,
                        disk_offset: row.get(3)?,
                        stored_len: row.get(4)?,
                        codec: StoredCodec::try_from(row.get::<_, u8>(5)?)?,
                    },
                );
            }
        }
        {
            let mut stmt = store.conn.prepare(
                "SELECT file_id, start_stripe, stripe_count FROM zero_ranges ORDER BY file_id, start_stripe",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let id = row.get(0)?;
                let start: u64 = row.get(1)?;
                let count: u64 = row.get(2)?;
                let entry = store.nodes.get(&id).ok_or_else(invalid_tree)?;
                if entry.kind != NodeKind::File || count == 0
                    || start.checked_add(count).is_none_or(|end| end > entry.size / stripe_size)
                {
                    return Err(invalid_tree());
                }
                let ranges = store.zero_ranges.entry(id).or_default();
                if ranges.last().is_some_and(|&(prev, len)| prev + len >= start)
                    || store.extents.range((id, start)..(id, start + count)).next().is_some()
                {
                    return Err(invalid_tree());
                }
                ranges.push((start, count));
            }
        }
        let usage = store.usage.get_mut();
        for (&(id, idx), extent) in &store.extents {
            usage.add_extent(stripe_size, *extent);
            if extent.codec == StoredCodec::Zero {
                let entry = store.nodes.get(&id).ok_or_else(invalid_tree)?;
                if entry.kind != NodeKind::File || idx >= entry.size / stripe_size {
                    return Err(invalid_tree());
                }
                add_zero_range(store.zero_ranges.entry(id).or_default(), idx, 1);
                store.legacy_zero_stripes.entry(id).or_default().push(idx);
            }
            if extent.stored_len != 0 {
                let bytes = store.live_bytes.entry((id, extent.disk_idx)).or_default();
                bytes.0 = bytes.0
                    .checked_add(extent.stored_len as u64)
                    .ok_or_else(invalid_tree)?;
                bytes.1 += 1;
            }
        }
        usage.zero_range_stripes = store.zero_ranges.values().map(|ranges| zero_stripes(ranges)).sum::<u64>()
            - usage.zero_extent_count;
        usage.cached_parity_bytes = Some(crate::parity::total_live_bytes(&store.conn)?);
        usage.cached_pack_usage = Some(packs::packed_usage_breakdown(&store.conn)?);
        let tail_bytes = store.unpacked_tail_bytes(stripe_size, |_| true)?;
        store.usage.get_mut().cached_unpacked_tail_bytes = Some(tail_bytes);
        Ok(store)
    }

    pub fn generation(&self) -> i64 {
        self.generation
    }

    pub(crate) fn usage_rev(&self) -> (u64, u64) {
        let usage = self.usage.borrow();
        (usage.meta_stats_rev, usage.pack_stats_rev)
    }

    fn invalidate_sql_usage(&self, changes: UsageSqlChanges) {
        let mut usage = self.usage.borrow_mut();
        if changes.parity {
            usage.cached_parity_bytes = None;
            usage.meta_stats_rev += 1;
        }
        if changes.pack {
            usage.cached_pack_usage = None;
        }
        if changes.tail {
            usage.cached_unpacked_tail_bytes = None;
        }
        if changes.parity || changes.pack || changes.tail {
            usage.pack_stats_rev += 1;
        }
    }

    pub(crate) fn cached_meta_usage_summary(&mut self, stripe: u64) -> Result<CachedMetaUsageSummary> {
        if stripe != self.stripe_size {
            return Err(PoolError::InvalidPoolState("usage stripe size does not match metadata".into()));
        }
        let mut usage = self.usage.borrow_mut();
        if usage.cached_parity_bytes.is_some()
            && usage.cached_unpacked_tail_bytes.is_some()
            && usage.cached_pack_usage.is_some()
        {
            usage.recompute_hits = usage.recompute_hits.saturating_add(1);
        }
        let parity = match usage.cached_parity_bytes {
            Some(bytes) => bytes,
            None => *usage.cached_parity_bytes.insert(crate::parity::total_live_bytes(&self.conn)?),
        };
        let tail = match usage.cached_unpacked_tail_bytes {
            Some(bytes) => bytes,
            None => *usage.cached_unpacked_tail_bytes.insert(self.unpacked_tail_bytes(stripe, |_| true)?),
        };
        let pack = match usage.cached_pack_usage {
            Some(pack) => pack,
            None => *usage.cached_pack_usage.insert(packs::packed_usage_breakdown(&self.conn)?),
        };
        Ok(usage.summary(parity, tail, pack))
    }

    pub(crate) fn recompute_cached_usage_from_scratch(&self) -> Result<CachedMetaUsageSummary> {
        let counters = MetaUsageCounters {
            extent_logical_bytes: self.extents.len() as u64 * self.stripe_size,
            extent_payload_bytes: self.extents.values().map(|extent| extent.stored_len as u64).sum(),
            zero_extent_count: self.extents.values().filter(|extent| extent.codec == StoredCodec::Zero).count() as u64,
            zero_range_stripes: self.zero_ranges.iter().map(|(id, ranges)| {
                zero_stripes(ranges) - self.legacy_zero_stripes.get(id).map_or(0, Vec::len) as u64
            }).sum(),
            framed_extent_count: self.extents.values().filter(|extent| extent.stored_len != 0).count() as u64,
            hot_files_count: self.nodes.values().filter(|entry| entry.tier != FileTier::Normal).count() as u64,
            incompressible_files_skipped: self.nodes.values().filter(|entry| entry.incompressible).count() as u64,
            ..MetaUsageCounters::default()
        };
        Ok(counters.summary(
            crate::parity::total_live_bytes(&self.conn)?,
            self.unpacked_tail_bytes(self.stripe_size, |_| true)?,
            packs::packed_usage_breakdown(&self.conn)?,
        ))
    }

    pub(crate) fn scrub_page_bounds(&self) -> Result<ScrubPageBounds> {
        // Pack IDs and parity group IDs are their respective physical generations.
        let (last_pack, last_parity) = self.conn.query_row(
            "SELECT (SELECT coalesce(max(pack_id), 0) FROM small_packs),
                    (SELECT coalesce(max(group_id), 0) FROM parity_groups)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(ScrubPageBounds {
            generation: self.generation(),
            last_stripe: self.extents.last_key_value().map(|(&key, _)| key),
            last_pack,
            last_parity,
        })
    }

    pub(crate) fn record_pack_scrub_outcome(
        &mut self,
        pack_id: u64,
        sig: &str,
        verified_at_ns: i64,
        unresolved: bool,
    ) -> Result<()> {
        self.record_physical_scrub_outcome(
            PhysicalScrubTarget::Pack,
            pack_id,
            sig,
            verified_at_ns,
            unresolved,
        )
    }

    pub(crate) fn record_parity_scrub_outcome(
        &mut self,
        group_id: u64,
        sig: &str,
        verified_at_ns: i64,
        unresolved: bool,
    ) -> Result<()> {
        self.record_physical_scrub_outcome(
            PhysicalScrubTarget::Parity,
            group_id,
            sig,
            verified_at_ns,
            unresolved,
        )
    }

    fn record_physical_scrub_outcome(
        &self,
        target: PhysicalScrubTarget,
        id: u64,
        sig: &str,
        verified_at_ns: i64,
        unresolved: bool,
    ) -> Result<()> {
        let (table, key, objects) = target.tables();
        // A completed read can arrive after the object was deleted.
        self.conn
            .prepare_cached(&format!(
                "INSERT INTO {table} ({key}, last_verified_sig, last_verified_at_ns, unresolved)
             SELECT ?1, CASE WHEN ?4 THEN '' ELSE ?2 END, CASE WHEN ?4 THEN 0 ELSE ?3 END, ?4
             FROM {objects} WHERE {key} = ?1
             ON CONFLICT({key}) DO UPDATE SET
                 last_verified_sig = CASE WHEN ?4 THEN {table}.last_verified_sig
                                          ELSE excluded.last_verified_sig END,
                 last_verified_at_ns = CASE WHEN ?4 THEN {table}.last_verified_at_ns
                                            ELSE excluded.last_verified_at_ns END,
                 unresolved = excluded.unresolved",
            ))?
            .execute(params![id, sig, verified_at_ns, unresolved])?;
        Ok(())
    }

    pub(crate) fn pack_scrub_state(&self, pack_id: u64) -> Result<Option<PhysicalScrubState>> {
        self.physical_scrub_state(PhysicalScrubTarget::Pack, pack_id)
    }

    pub(crate) fn parity_scrub_state(&self, group_id: u64) -> Result<Option<PhysicalScrubState>> {
        self.physical_scrub_state(PhysicalScrubTarget::Parity, group_id)
    }

    fn physical_scrub_state(
        &self,
        target: PhysicalScrubTarget,
        id: u64,
    ) -> Result<Option<PhysicalScrubState>> {
        let (table, key, _) = target.tables();
        Ok(self.conn.prepare_cached(&format!(
            "SELECT last_verified_sig, last_verified_at_ns, unresolved FROM {table} WHERE {key} = ?1",
        ))?.query_row([id], |row| {
            Ok(PhysicalScrubState {
                last_verified_sig: row.get(0)?,
                last_verified_at_ns: row.get(1)?,
                unresolved: row.get(2)?,
            })
        }).optional()?)
    }

    pub(crate) fn delete_pack_scrub_state(&mut self, pack_id: u64) -> Result<()> {
        self.delete_physical_scrub_state(PhysicalScrubTarget::Pack, pack_id)
    }

    pub(crate) fn delete_parity_scrub_state(&mut self, group_id: u64) -> Result<()> {
        self.delete_physical_scrub_state(PhysicalScrubTarget::Parity, group_id)
    }

    fn delete_physical_scrub_state(&self, target: PhysicalScrubTarget, id: u64) -> Result<()> {
        let (table, key, _) = target.tables();
        self.conn
            .prepare_cached(&format!("DELETE FROM {table} WHERE {key} = ?1"))?
            .execute([id])?;
        Ok(())
    }

    pub(crate) fn should_skip_incremental_pack(
        &self,
        pack: &SmallPackRecord,
        now_ns: i64,
        stale_after_ns: Option<i64>,
    ) -> Result<bool> {
        Ok(self.pack_scrub_state(pack.pack_id)?.is_some_and(|state| {
            state.allows_skip(&pack_physical_signature(pack), now_ns, stale_after_ns)
        }))
    }

    pub(crate) fn should_skip_incremental_parity(
        &self,
        group: &crate::parity::Group,
        now_ns: i64,
        stale_after_ns: Option<i64>,
    ) -> Result<bool> {
        Ok(self.parity_scrub_state(group.id)?.is_some_and(|state| {
            state.allows_skip(&parity_physical_signature(group), now_ns, stale_after_ns)
        }))
    }

    pub(crate) fn start_delta_journal(&mut self) -> Result<()> {
        // Temporary triggers journal only live-engine mutations. Rebuild and
        // maintenance connections can update the same v4 schema without them.
        self.conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS meta_delta (
                seq INTEGER PRIMARY KEY, generation INTEGER NOT NULL, record TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS meta_delta_generation ON meta_delta(generation);",
        )?;
        for (event, row, filter, op, previous_size) in [
            ("INSERT", "new", "", "'Create'", "0"),
            ("DELETE", "old", "", "'Delete'", "old.size"),
            ("UPDATE", "new",
             "WHEN old.parent_id <> new.parent_id OR old.name <> new.name OR old.size <> new.size
                OR old.attributes <> new.attributes OR old.created_ns <> new.created_ns
                OR old.modified_ns <> new.modified_ns OR old.accessed_ns <> new.accessed_ns",
             "CASE WHEN old.parent_id <> new.parent_id OR old.name <> new.name THEN 'Rename'
                   WHEN old.size <> new.size THEN 'SetSize' ELSE 'SetAttrs' END",
             "old.size"),
        ] {
            self.conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER journal_nodes_{event} AFTER {event} ON main.nodes {filter}
                 BEGIN
                   INSERT INTO meta_delta(generation, record)
                   SELECT generation + 1, json_object(
                       'generation', generation + 1, 'op', {op}, 'file_id', {row}.id,
                       'parent_id', {row}.parent_id, 'name', {row}.name, 'kind', {row}.kind,
                       'attributes', {row}.attributes, 'size', {row}.size,
                       'previous_size', {previous_size}, 'created_ns', {row}.created_ns,
                       'modified_ns', {row}.modified_ns, 'accessed_ns', {row}.accessed_ns,
                       'next_write_gen', next_write_gen)
                   FROM meta_state CROSS JOIN pack_state;
                 END;"
            ))?;
        }
        self.flush_deferred()?;
        Ok(())
    }

    pub fn stat_path(&self, path: &str) -> Result<FileEntry> {
        let parts = path_parts(path)?;
        self.resolve(&parts).cloned()
    }

    pub(crate) fn stat_security_path(&self, path: &str) -> Result<(NodeKind, u32)> {
        let entry = self.resolve(&path_parts(path)?)?;
        Ok((entry.kind, entry.attributes))
    }

    pub(crate) fn stat_child(&self, parent_id: u64, name: &str) -> Result<FileEntry> {
        if !valid_name_for_load(name) {
            return Err(PoolError::InvalidPath);
        }
        require_directory(self.entry(parent_id)?)?;
        let id = self.child(parent_id, name).ok_or(PoolError::NotFound)?;
        self.stat_id(id)
    }

    pub fn stat_id(&self, id: u64) -> Result<FileEntry> {
        self.entry(id).cloned()
    }

    pub(crate) fn entry(&self, id: u64) -> Result<&FileEntry> {
        self.nodes.get(&id).ok_or(PoolError::NotFound)
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<FileEntry>> {
        self.list_dir_by_id(self.stat_path(path)?.id)
    }

    pub fn list_dir_by_id(&self, dir_id: u64) -> Result<Vec<FileEntry>> {
        require_directory(self.nodes.get(&dir_id).ok_or(PoolError::NotFound)?)?;
        Ok(self.collect_dir_entries(dir_id))
    }

    /// Returns a name-sorted snapshot of the directory's current children.
    /// Snapshots within the cache budget are shared until invalidated or evicted.
    pub fn list_dir_shared_by_id(&self, dir_id: u64) -> Result<Arc<[FileEntry]>> {
        require_directory(self.nodes.get(&dir_id).ok_or(PoolError::NotFound)?)?;
        let mut cache = self.dir_listing_cache.lock().unwrap();
        if let Some(entries) = cache.listings.get(&dir_id) {
            return Ok(Arc::clone(entries));
        }

        let mut entries = self.collect_dir_entries(dir_id);
        entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let entries = Arc::from(entries);
        cache.insert(dir_id, &entries);
        Ok(entries)
    }

    fn collect_dir_entries(&self, dir_id: u64) -> Vec<FileEntry> {
        self.children
            .get(&dir_id)
            .into_iter()
            .flat_map(|children| children.values())
            .map(|id| self.nodes[id].clone())
            .collect()
    }

    fn invalidate_dir_cache(&mut self, dir_id: u64) {
        self.dir_listing_cache.get_mut().unwrap().invalidate(dir_id);
    }

    fn resolve(&self, parts: &[&str]) -> Result<&FileEntry> {
        let mut node = &self.nodes[&ROOT_ID];
        for part in parts {
            require_directory(node)?;
            let id = self.child(node.id, part).ok_or(PoolError::NotFound)?;
            node = &self.nodes[&id];
        }
        Ok(node)
    }

    fn parent_and_name<'a>(&self, parts: &'a [&'a str]) -> Result<(u64, &'a str)> {
        let (&name, parents) = parts.split_last().ok_or(PoolError::InvalidPath)?;
        let parent = self.resolve(parents)?;
        require_directory(parent)?;
        Ok((parent.id, name))
    }

    fn child(&self, parent_id: u64, name: &str) -> Option<u64> {
        self.children.get(&parent_id)?.get(&name_key(name)).copied()
    }

    pub fn create(&mut self, path: &str, kind: NodeKind, attributes: u32) -> Result<FileEntry> {
        self.create_with_tier(path, kind, attributes, FileTier::Normal)
    }

    pub(crate) fn create_with_tier(
        &mut self,
        path: &str,
        kind: NodeKind,
        attributes: u32,
        tier: FileTier,
    ) -> Result<FileEntry> {
        let parts = new_path_parts(path)?;
        let (parent_id, name) = self.parent_and_name(&parts)?;
        if self.child(parent_id, name).is_some() {
            return Err(PoolError::AlreadyExists);
        }
        let next = self
            .next_file_id
            .checked_add(1)
            .filter(|id| *id <= i64::MAX as u64)
            .ok_or_else(|| PoolError::InvalidPoolState("file IDs exhausted".into()))?;
        let time = now_ns();
        let entry = FileEntry {
            id: self.next_file_id,
            parent_id,
            name: name.into(),
            kind,
            size: 0,
            created_ns: time,
            modified_ns: time,
            accessed_ns: time,
            attributes,
            tier,
            last_write_ns: time,
            random_writes: 0,
            incompressible: false,
        };
        if self.defer_meta_commits {
            self.next_file_id = next;
            self.deferred_creates
                .insert(entry.id, self.deferred_ops.len());
            self.deferred_ops
                .push(DeferredMetaOp::Create(entry.clone()));
        } else {
            self.commit(next, |tx| insert(tx, &entry))?;
        }
        self.add_child(&entry);
        self.update_live(entry.clone());
        if self.defer_meta_commits {
            self.schedule_deferred_flush()?;
        }
        Ok(entry)
    }

    pub fn delete(&mut self, path: &str) -> Result<FileEntry> {
        self.delete_with_cleanup(path).map(|(entry, _)| entry)
    }

    pub(crate) fn delete_with_cleanup(&mut self, path: &str) -> Result<(FileEntry, bool)> {
        let entry = self.stat_path(path)?;
        self.delete_entry_with_cleanup(entry)
    }

    pub(crate) fn delete_entry_with_cleanup(
        &mut self,
        entry: FileEntry,
    ) -> Result<(FileEntry, bool)> {
        let (entry, cleanup, ()) = self.delete_entry_and(entry, |_| Ok(()))?;
        Ok((entry, cleanup))
    }

    pub(crate) fn delete_file_with_log(
        &mut self,
        entry: FileEntry,
        prior_directories: &VecDeque<(u64, RecoveryOperation)>,
        targets: (u32, Option<u32>),
        mask: Option<PayloadMask>,
        append_to_batch: bool,
        group_sync: bool,
    ) -> Result<(FileEntry, bool, Vec<Vec<u8>>)> {
        debug_assert_eq!(entry.kind, NodeKind::File);
        let id = entry.id;
        let delete = |meta: &mut Self| {
            meta.delete_entry_and(entry, |tx| {
                if append_to_batch {
                    let previous = tx.prepare_cached(
                        "SELECT target, second_target FROM pending_delete_log ORDER BY write_gen LIMIT 1",
                    )?.query_row([], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
                    if previous.is_some_and(|previous| previous != targets) {
                        return Err(PoolError::InvalidPoolState("inconsistent deletion targets".into()));
                    }
                } else if Self::has_pending_delete_log(tx)? {
                    return Err(PoolError::InvalidPoolState("unpublished file deletion".into()));
                }
                let first = packs::allocate_write_gens(tx, prior_directories.len() + 1)?;
                let mut insert = tx.prepare_cached(
                    "INSERT INTO pending_delete_log VALUES (?1, ?2, ?3, ?4)",
                )?;
                let records = prior_directories.iter().cloned()
                    .chain([(id, RecoveryOperation::Delete)]);
                let mut frames = Vec::new();
                for (write_gen, (file_id, op)) in (first..).zip(records) {
                    let record = RecoveryRecord { file_id, write_gen, op };
                    // Directory records and tombstones each fit in one frame.
                    let encoded = record.encode_frames(mask)?;
                    let [frame]: [Vec<u8>; 1] = encoded.try_into().map_err(|_| {
                        PoolError::InvalidPoolState("multi-frame deletion record".into())
                    })?;
                    insert.execute(params![write_gen, targets.0, targets.1, frame])?;
                    if !append_to_batch {
                        frames.push(frame);
                    }
                }
                Ok(frames)
            })
        };
        // NORMAL still commits a complete SQLite transaction per call, so a
        // process exit can replay it. A power loss may roll back unsynced WAL.
        if append_to_batch && group_sync {
            delete(self)
        } else {
            self.with_full_sync(delete)
        }
    }

    pub(crate) fn has_pending_delete_log(conn: &Connection) -> Result<bool> {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pending_delete_log)",
            [],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn pending_delete_targets(&self) -> Result<Option<(u32, Option<u32>)>> {
        let mut query = self.conn.prepare(
            "SELECT DISTINCT target, second_target FROM pending_delete_log LIMIT 2",
        )?;
        let mut rows = query.query([])?;
        let Some(row) = rows.next()? else { return Ok(None) };
        let targets = (row.get(0)?, row.get(1)?);
        if rows.next()?.is_some() {
            return Err(PoolError::InvalidPoolState("inconsistent deletion targets".into()));
        }
        Ok(Some(targets))
    }

    pub(crate) fn retarget_pending_delete_log(&mut self, failed: u32, replacement: u32) -> Result<()> {
        self.with_full_sync(|meta| {
            // This statement is one transaction and leaves frame bytes and generations intact.
            meta.conn.execute(
                "UPDATE pending_delete_log
                 SET target = CASE WHEN target = ?1 THEN ?2 ELSE target END,
                     second_target = CASE WHEN second_target = ?1 THEN ?2 ELSE second_target END
                 WHERE target = ?1 OR second_target = ?1",
                params![failed, replacement],
            )?;
            Ok(())
        })
    }

    pub(crate) fn pending_delete_log(&self) -> Result<Option<PendingDeleteLog>> {
        let mut query = self.conn.prepare(
            "SELECT target, second_target, frame FROM pending_delete_log ORDER BY write_gen",
        )?;
        let mut rows = query.query([])?;
        let Some(row) = rows.next()? else { return Ok(None) };
        let targets = (row.get(0)?, row.get(1)?);
        let mut frames = vec![row.get(2)?];
        while let Some(row) = rows.next()? {
            if (row.get(0)?, row.get(1)?) != targets {
                return Err(PoolError::InvalidPoolState("inconsistent deletion targets".into()));
            }
            frames.push(row.get(2)?);
        }
        Ok(Some(PendingDeleteLog { targets, frames }))
    }

    pub(crate) fn clear_pending_delete_log(&self) -> Result<()> {
        self.conn.execute("DELETE FROM pending_delete_log", [])?;
        Ok(())
    }

    fn delete_entry_and<T>(
        &mut self,
        entry: FileEntry,
        action: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<(FileEntry, bool, T)> {
        self.require_removable(&entry)?;
        let has_extents = self.extents(entry.id).next().is_some();
        let mut changes = UsageSqlChanges::default();
        let stripe = self.stripe_size;
        let (needs_cleanup, value) = self.commit(self.next_file_id, |tx| {
            let cleanup = remove(tx, entry.id, has_extents, stripe, &mut changes)?;
            Ok((cleanup, action(tx)?))
        })?;
        self.remove_entry(&entry);
        self.invalidate_sql_usage(changes);
        Ok((entry, needs_cleanup, value))
    }

    pub fn can_delete_path(&self, path: &str) -> Result<()> {
        self.require_removable(self.resolve(&path_parts(path)?)?)
    }

    fn require_removable(&self, entry: &FileEntry) -> Result<()> {
        if entry.id == ROOT_ID {
            return Err(PoolError::InvalidPath);
        }
        if self
            .children
            .get(&entry.id)
            .is_some_and(|children| !children.is_empty())
        {
            return Err(PoolError::NotEmpty);
        }
        Ok(())
    }

    pub fn rename(
        &mut self,
        old_path: &str,
        new_path: &str,
        replace: bool,
    ) -> Result<Option<FileEntry>> {
        self.rename_with_tier(old_path, new_path, replace, None)
            .map(|target| target.map(|(entry, _)| entry))
    }

    pub(crate) fn rename_with_tier(
        &mut self,
        old_path: &str,
        new_path: &str,
        replace: bool,
        tier: Option<FileTier>,
    ) -> Result<Option<(FileEntry, bool)>> {
        let old = self.stat_path(old_path)?;
        if old.id == ROOT_ID {
            return Err(PoolError::InvalidPath);
        }
        let parts = new_path_parts(new_path)?;
        let (parent_id, name) = self.parent_and_name(&parts)?;
        let mut ancestor = parent_id;
        while ancestor != ROOT_ID {
            if ancestor == old.id {
                return Err(PoolError::InvalidPath);
            }
            ancestor = self.nodes[&ancestor].parent_id;
        }
        let target = self
            .child(parent_id, name)
            .filter(|id| *id != old.id)
            .map(|id| self.nodes[&id].clone());
        if let Some(entry) = &target {
            if !replace {
                return Err(PoolError::AlreadyExists);
            }
            match (old.kind, entry.kind) {
                (NodeKind::Directory, NodeKind::File) => return Err(PoolError::NotADirectory),
                (NodeKind::File, NodeKind::Directory) => return Err(PoolError::IsADirectory),
                _ => self.require_removable(entry)?,
            }
        }
        if old.parent_id == parent_id
            && old.name == name
            && tier.is_none_or(|tier| tier == old.tier)
        {
            return Ok(None);
        }
        let mut renamed = old.clone();
        renamed.parent_id = parent_id;
        renamed.name = name.into();
        renamed.tier = tier.unwrap_or(old.tier);
        if renamed.tier == FileTier::HotRule && old.tier != FileTier::HotRule {
            renamed.last_write_ns = now_ns();
        }
        if target.is_some() {
            renamed.incompressible = false;
        }
        let has_extents = target
            .as_ref()
            .is_some_and(|entry| self.extents(entry.id).next().is_some());
        let stripe = self.stripe_size;
        let mut changes = UsageSqlChanges::default();
        let needs_cleanup = self.commit(self.next_file_id, |tx| {
            let needs_cleanup = match &target {
                Some(entry) => remove(tx, entry.id, has_extents, stripe, &mut changes)?,
                None => false,
            };
            tx.execute(
                "UPDATE nodes SET parent_id = ?1, name = ?2 WHERE id = ?3",
                params![parent_id, name, old.id],
            )?;
            changes.tail |= update_with_tail_usage(tx, &renamed, stripe)?;
            Ok(needs_cleanup)
        })?;
        if let Some(entry) = &target {
            self.remove_entry(entry);
        }
        self.remove_child(&old);
        self.add_child(&renamed);
        self.update_live(renamed);
        self.invalidate_sql_usage(changes);
        Ok(target.map(|entry| (entry, needs_cleanup)))
    }

    fn add_child(&mut self, entry: &FileEntry) {
        // Creation and rename both follow this insertion with update_live.
        self.children
            .entry(entry.parent_id)
            .or_default()
            .insert(name_key(&entry.name), entry.id);
    }

    fn remove_child(&mut self, entry: &FileEntry) {
        if let Some(children) = self.children.get_mut(&entry.parent_id) {
            children.remove(&name_key(&entry.name));
        }
        self.invalidate_dir_cache(entry.parent_id);
    }

    fn remove_entry(&mut self, entry: &FileEntry) {
        self.pack_entries.remove(&entry.id);
        self.local_tails.remove(&entry.id);
        self.lost_ranges.remove(&entry.id);
        self.live_lost_ranges.remove(&entry.id);
        if let Some(ranges) = self.zero_ranges.remove(&entry.id) {
            let legacy = self.legacy_zero_stripes.get(&entry.id).map_or(0, Vec::len) as u64;
            self.usage.get_mut().zero_range_stripes -= zero_stripes(&ranges) - legacy;
        }
        self.legacy_zero_stripes.remove(&entry.id);
        self.remove_child(entry);
        if let Some(old) = self.nodes.remove(&entry.id) {
            self.usage.get_mut().remove_node(&old);
            self.usage.get_mut().meta_stats_rev += 1;
        }
        self.hot.remove(&entry.id);
        self.remove_extents(entry.id, 0);
        self.children.remove(&entry.id);
        if entry.kind == NodeKind::Directory {
            self.invalidate_dir_cache(entry.id);
        }
    }

    pub fn set_times_and_attrs(
        &mut self,
        id: u64,
        attrs: Option<u32>,
        created: Option<i64>,
        modified: Option<i64>,
        accessed: Option<i64>,
    ) -> Result<FileEntry> {
        let current = self.entry(id)?;
        let attrs = attrs.filter(|&value| value != current.attributes);
        let created = created.filter(|&value| value != current.created_ns);
        let modified = modified.filter(|&value| value != current.modified_ns);
        let accessed = accessed.filter(|&value| value != current.accessed_ns);
        let mut entry = current.clone();
        if attrs.is_none() && created.is_none() && modified.is_none() && accessed.is_none() {
            return Ok(entry);
        }
        entry.attributes = attrs.unwrap_or(entry.attributes);
        entry.created_ns = created.unwrap_or(entry.created_ns);
        entry.modified_ns = modified.unwrap_or(entry.modified_ns);
        entry.accessed_ns = accessed.unwrap_or(entry.accessed_ns);
        if self.defer_meta_commits {
            if let Some(&index) = self.deferred_creates.get(&id) {
                let DeferredMetaOp::Create(create) = &mut self.deferred_ops[index] else {
                    unreachable!("deferred create index points to an attribute update");
                };
                create.attributes = entry.attributes;
                create.created_ns = entry.created_ns;
                create.modified_ns = entry.modified_ns;
                create.accessed_ns = entry.accessed_ns;
            } else if let Some(&index) = self.deferred_attrs.get(&id) {
                let DeferredMetaOp::SetTimesAndAttrs {
                    attrs: pending_attrs,
                    created: pending_created,
                    modified: pending_modified,
                    accessed: pending_accessed,
                    ..
                } = &mut self.deferred_ops[index]
                else {
                    unreachable!("deferred attribute index points to a create");
                };
                *pending_attrs = attrs.or(*pending_attrs);
                *pending_created = created.or(*pending_created);
                *pending_modified = modified.or(*pending_modified);
                *pending_accessed = accessed.or(*pending_accessed);
            } else {
                self.deferred_attrs.insert(id, self.deferred_ops.len());
                self.deferred_ops.push(DeferredMetaOp::SetTimesAndAttrs {
                    id,
                    attrs,
                    created,
                    modified,
                    accessed,
                });
            }
        } else {
            self.commit(self.next_file_id, |tx| {
                update_times_and_attrs(tx, id, attrs, created, modified, accessed)
            })?;
        }
        self.update_live(entry.clone());
        if self.defer_meta_commits {
            self.schedule_deferred_flush()?;
        }
        Ok(entry)
    }

    pub(crate) fn dirty_entries(&self) -> Result<Vec<(StripeKey, u64, Option<u32>)>> {
        read_dirty_entries(&self.conn)
    }

    pub(crate) fn dirty_keys(&self) -> Result<Vec<StripeKey>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, stripe_idx FROM dirty_stripes")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn update_live(&mut self, entry: FileEntry) {
        self.invalidate_dir_cache(entry.parent_id);
        if entry.tier == FileTier::Normal {
            self.hot.remove(&entry.id);
        } else {
            self.hot.insert(entry.id);
        }
        let usage = self.usage.get_mut();
        usage.add_node(&entry);
        if let Some(old) = self.nodes.insert(entry.id, entry) {
            let new = &self.nodes[&old.id];
            usage.remove_node(&old);
            if &old != new {
                usage.meta_stats_rev += 1;
            }
        } else {
            usage.meta_stats_rev += 1;
        }
    }

    #[cfg(test)]
    pub(crate) fn publish_batch(
        &mut self,
        entries: &[FileEntry],
        staged: &[StripeKey],
        removed: &[StripeKey],
        extents: &[(StripeKey, StripeExtent)],
    ) -> Result<()> {
        let staged: Vec<_> = staged.iter().map(|&key| (key, None)).collect();
        self.publish_cache(entries, &staged, removed, extents, &[], &[], &[])
    }

    pub(crate) fn publish_cache(
        &mut self,
        entries: &[FileEntry],
        staged: &[(StripeKey, Option<u32>)],
        removed: &[StripeKey],
        extents: &[(StripeKey, StripeExtent)],
        groups: &[crate::parity::Group],
        unpacked: &[u64],
        persisted_tails: &[(u64, LocalTailMeta)],
    ) -> Result<()> {
        let mut zero_updates = BTreeMap::<_, ZeroRangeUpdate>::new();
        for &((id, idx), extent) in extents {
            if extent.codec == StoredCodec::Zero || self.is_zero_stripe((id, idx)) {
                let update = zero_updates
                    .entry(id)
                    .or_insert_with(|| self.zero_range_update(id));
                if extent.codec == StoredCodec::Zero {
                    add_zero_range(&mut update.new, idx, 1);
                } else {
                    subtract_zero_range(&mut update.new, idx, idx + 1);
                }
            }
        }
        for &((id, idx), _) in staged {
            if let Some(update) = zero_updates.get_mut(&id) {
                subtract_zero_range(&mut update.new, idx, idx + 1);
            } else if self.is_zero_stripe((id, idx)) {
                let mut update = self.zero_range_update(id);
                subtract_zero_range(&mut update.new, idx, idx + 1);
                zero_updates.insert(id, update);
            }
        }
        zero_updates.retain(|_, update| update.old != update.new);
        let nonzero: Vec<_> = extents
            .iter()
            .copied()
            .filter(|(_, extent)| extent.codec != StoredCodec::Zero)
            .collect();
        let replaced_by_zeros: Vec<_> = extents
            .iter()
            .filter_map(|&(key, extent)| {
                (extent.codec == StoredCodec::Zero
                    && self
                        .extents
                        .get(&key)
                        .is_none_or(|old| old.codec != StoredCodec::Zero))
                .then_some(key)
            })
            .collect();
        let mut changed_ranges = BTreeMap::new();
        for (id, idx) in staged.iter().map(|&(key, _)| key)
            .chain(extents.iter().map(|&(key, _)| key))
        {
            let start = idx * self.stripe_size;
            self.publish_loss_clears(&mut changed_ranges, id, start, start + self.stripe_size);
        }
        for &(id, tail) in persisted_tails {
            self.publish_loss_clears(&mut changed_ranges, id, tail.file_offset, tail.file_offset + tail.tail_len);
        }
        let replaced_files: BTreeSet<_> = extents
            .iter()
            .filter_map(|&(key, _)| self.extent(key).map(|_| key.0))
            .collect();
        let written_files: BTreeSet<_> = entries.iter().map(|entry| entry.id)
            .chain(staged.iter().map(|&(key, _)| key.0))
            .chain(extents.iter().map(|&(key, _)| key.0))
            .chain(persisted_tails.iter().map(|&(id, _)| id))
            .chain(unpacked.iter().copied())
            .collect();
        let stripe = self.stripe_size;
        let mut changes = UsageSqlChanges::default();
        self.commit_full(|tx| {
            for entry in entries {
                changes.tail |= update_with_tail_usage(tx, entry, stripe)?;
                if entry.size.is_multiple_of(stripe) {
                    changes.tail |= put_local_tail(tx, entry.id, None)?;
                }
            }
            for &(id, tail) in persisted_tails {
                changes.tail |= put_local_tail(tx, id, Some(tail))?;
            }
            mark_written(tx, written_files)?;
            for &id in unpacked {
                if packs::invalidate_entry(tx, id)?.is_some() {
                    changes.pack = true;
                    changes.tail = true;
                }
            }
            if !staged.is_empty() {
                let first: i64 = tx.query_row(
                    "SELECT next_write_gen FROM pack_state WHERE id = 1",
                    [],
                    |row| row.get(0),
                )?;
                let next = i64::try_from(staged.len())
                    .ok()
                    .and_then(|count| first.checked_add(count))
                    .filter(|_| first > 0)
                    .ok_or_else(|| {
                        PoolError::InvalidPoolState("write generation exhausted".into())
                    })?;
                tx.execute(
                    "UPDATE pack_state SET next_write_gen = ?1 WHERE id = 1",
                    [next],
                )?;
                let mut upsert = tx.prepare(
                    "INSERT INTO dirty_stripes (file_id, stripe_idx, write_gen, crc32) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(file_id, stripe_idx) DO UPDATE SET write_gen = excluded.write_gen,
                     crc32 = excluded.crc32",
                )?;
                for (&((id, idx), crc), generation) in staged.iter().zip(first..next) {
                    upsert.execute(params![id, idx, generation, crc])?;
                }
            }
            let mut delete =
                tx.prepare("DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx = ?2")?;
            for key in removed {
                delete.execute(params![key.0, key.1])?;
            }
            put_extents(tx, &nonzero)?;
            for &(id, idx) in &replaced_by_zeros {
                tx.prepare_cached("DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx = ?2")?
                    .execute(params![id, idx])?;
            }
            for (&id, update) in &mut zero_updates {
                update.apply(tx, id)?;
            }
            let published_files: BTreeSet<_> = extents.iter().map(|(key, _)| key.0).collect();
            let mut clean = tx.prepare("DELETE FROM pending_cleanup WHERE file_id = ?1")?;
            for id in published_files {
                clean.execute([id])?;
            }
            for (&id, ranges) in &changed_ranges {
                put_lost_ranges(tx, id, ranges)?;
            }
            for group in groups {
                crate::parity::insert(tx, group)?;
                changes.parity = true;
            }
            for file in replaced_files {
                crate::parity::prune(tx, file)?;
                changes.parity |= tx.changes() != 0;
            }
            tx.execute("DELETE FROM ssd_undo", [])?;
            tx.execute("DELETE FROM ssd_undo_tail_meta", [])?;
            Ok(())
        })?;
        for entry in entries {
            if entry.size.is_multiple_of(stripe) {
                self.local_tails.remove(&entry.id);
            }
        }
        self.local_tails.extend(persisted_tails.iter().copied());
        for id in unpacked {
            self.pack_entries.remove(id);
        }
        for (id, ranges) in changed_ranges {
            self.update_lost_ranges(id, ranges);
        }
        for key in replaced_by_zeros {
            if let Some(old) = self.extents.remove(&key) {
                self.subtract_extent_bytes(key.0, old);
                self.usage.get_mut().meta_stats_rev += 1;
            }
        }
        for (id, update) in zero_updates {
            self.update_zero_ranges(id, update);
        }
        self.update_extents(&nonzero);
        if !entries.is_empty() {
            self.usage.get_mut().meta_stats_rev += 1;
        }
        self.invalidate_sql_usage(changes);
        Ok(())
    }

    fn zero_range_update(&self, file_id: u64) -> ZeroRangeUpdate {
        let old = self.zero_ranges.get(&file_id).cloned().unwrap_or_default();
        ZeroRangeUpdate {
            new: old.clone(),
            old,
            legacy: self.legacy_zero_stripes.contains_key(&file_id),
            stripe_delta: 0,
        }
    }

    fn update_zero_ranges(&mut self, file_id: u64, update: ZeroRangeUpdate) {
        if update.old == update.new {
            return;
        }
        let usage = self.usage.get_mut();
        usage.zero_range_stripes = usage.zero_range_stripes.checked_add_signed(update.stripe_delta)
            .expect("zero stripe total matches the range map");
        usage.meta_stats_rev += 1;
        if let Some(stripes) = self.legacy_zero_stripes.remove(&file_id) {
            for idx in stripes {
                if let Some(old) = self.extents.remove(&(file_id, idx)) {
                    self.subtract_extent_bytes(file_id, old);
                }
            }
        }
        if update.new.is_empty() {
            self.zero_ranges.remove(&file_id);
        } else {
            self.zero_ranges.insert(file_id, update.new);
        }
    }

    fn is_zero_stripe(&self, (file_id, idx): StripeKey) -> bool {
        self.zero_ranges.get(&file_id).is_some_and(|ranges| {
            let pos = ranges.partition_point(|&(start, _)| start <= idx);
            pos > 0 && idx - ranges[pos - 1].0 < ranges[pos - 1].1
        })
    }

    pub(crate) fn zero_ranges_for_file(&self, id: u64) -> Vec<(u64, u64)> {
        let Some(ranges) = self.zero_ranges.get(&id).filter(|ranges| !ranges.is_empty()) else {
            return Vec::new();
        };
        let end = self.nodes[&id].size.div_ceil(self.stripe_size);
        let mut ranges = ranges[..ranges.partition_point(|&(start, _)| start < end)].to_vec();
        if let Some((start, count)) = ranges.last_mut() {
            *count = (*count).min(end - *start);
        }
        ranges
    }

    pub(crate) fn zero_range_stripe_count(&self) -> u64 {
        self.usage.borrow().zero_range_stripes
    }

    #[cfg(test)]
    pub(crate) fn meta_physical_usage(&self) -> Result<MetaPhysicalUsage> {
        self.meta_physical_usage_with_members(&BTreeMap::new())
    }

    #[cfg(test)]
    pub(crate) fn meta_physical_usage_with_members(
        &self,
        roots: &BTreeMap<usize, PathBuf>,
    ) -> Result<MetaPhysicalUsage> {
        let (mut usage, probes) = self.physical_usage_plan(roots)?;
        for (_, probe) in probes {
            let (headers, pending) = probe.measure()?;
            usage.add_member(headers, pending);
        }
        Ok(usage)
    }

    pub(crate) fn physical_usage_plan(
        &self,
        roots: &BTreeMap<usize, PathBuf>,
    ) -> Result<(MetaPhysicalUsage, BTreeMap<usize, MemberPhysicalUsageProbe>)> {
        let mut probes = BTreeMap::new();
        for (&disk, root) in roots {
            probes.insert(disk, MemberPhysicalUsageProbe {
                root: root.clone(),
                live_parity_bytes: crate::parity::live_bytes(&self.conn, disk as u32)?,
                shards: Vec::new(),
                pending_packs: Vec::new(),
            });
        }
        let packs = packs::packed_usage_with_pending_copies(&self.conn, |disk, id, estimated| {
            if let Some(probe) = probes.get_mut(&(disk as usize)) {
                probe.pending_packs.push(id);
                0
            } else {
                estimated
            }
        })?;
        let parity_usb_bytes = crate::parity::total_live_bytes(&self.conn)?;
        let pack_overhead_usb_bytes = packs.pack_physical_bytes.saturating_sub(packs.payload_bytes);
        let mut payload_usb_bytes = packs.payload_bytes;
        let mut compressed_original_bytes = 0u64;
        let mut compressed_physical_bytes = 0u64;
        let mut shards = BTreeMap::<_, Vec<_>>::new();
        for ((file, stripe), extent) in self.all_extents().filter(|(_, ex)| ex.stored_len != 0) {
            payload_usb_bytes += extent.stored_len as u64;
            if matches!(extent.codec, StoredCodec::Lz4 | StoredCodec::Zstd) {
                compressed_original_bytes += self.stripe_size;
                compressed_physical_bytes += extent.stored_len as u64;
            }
            shards.entry((file, extent.disk_idx)).or_default().push((stripe, extent));
        }
        let ready: BTreeSet<_> = if roots.is_empty() {
            BTreeSet::new()
        } else {
            self.compactions()?.into_iter().filter_map(|(id, disk, ready)| {
                ready.then_some((id, disk))
            }).collect()
        };

        let mut stripe_header_usb_bytes = 0;
        let mut pending_reclaim_usb_bytes = packs.pending_reclaim_bytes;
        for ((file, disk), extents) in shards {
            let live_payload = self.live_disk_bytes(file, disk);
            if let Some(probe) = probes.get_mut(&disk) {
                probe.shards.push(ShardUsageProbe {
                    file,
                    compact_ready: ready.contains(&(file, disk)),
                    live_payload,
                    extents,
                });
            } else {
                let framed = extents.iter().filter(|(_, extent)| {
                    extent.disk_offset >= STRIPE_HEADER_LEN as u64
                }).count() as u64;
                let hint = if framed != 0 {
                    shard_frame::hint_encoded_len(file, &self.node_path(file)?) as u64
                } else {
                    0
                };
                let overhead = framed * STRIPE_HEADER_LEN as u64 + hint;
                stripe_header_usb_bytes += overhead;
                let end = extents.iter()
                    .map(|(_, extent)| extent.disk_offset.saturating_add(extent.stored_len as u64))
                    .max().unwrap_or_default();
                pending_reclaim_usb_bytes += end.saturating_sub(live_payload + overhead);
            }
        }
        if roots.is_empty() {
            pending_reclaim_usb_bytes += crate::parity::estimated_pending_reclaim_bytes(&self.conn)?;
        }
        let logical_usb_bytes = (self.zero_range_stripe_count() + self.extents.len() as u64)
            .saturating_mul(self.stripe_size)
            .saturating_add(packs.logical_bytes);
        let usage = MetaPhysicalUsage {
            logical_usb_bytes,
            payload_usb_bytes,
            stripe_header_usb_bytes,
            parity_usb_bytes,
            pack_overhead_usb_bytes,
            active_protected_usb_bytes: payload_usb_bytes + stripe_header_usb_bytes
                + parity_usb_bytes + pack_overhead_usb_bytes,
            pending_reclaim_usb_bytes,
            compressed_original_bytes,
            compressed_physical_bytes,
        };
        Ok((usage, probes))
    }

    pub(crate) fn commit_zero_preallocation(
        &mut self,
        entry: &FileEntry,
        start_stripe: u64,
        stripe_count: u64,
    ) -> Result<()> {
        let mut zeros = self.zero_range_update(entry.id);
        add_zero_range(&mut zeros.new, start_stripe, stripe_count);
        let stripe = self.stripe_size;
        let mut changes = UsageSqlChanges::default();
        self.commit_full(|tx| {
            changes.tail = update_with_tail_usage(tx, entry, stripe)?;
            mark_written(tx, [entry.id])?;
            zeros.apply(tx, entry.id)
        })?;
        self.update_zero_ranges(entry.id, zeros);
        self.update_live(entry.clone());
        self.invalidate_sql_usage(changes);
        Ok(())
    }

    pub(crate) fn commit_zero_range(
        &mut self,
        entry: &FileEntry,
        saved_size: u64,
        first: u64,
        end: u64,
    ) -> Result<()> {
        let id = entry.id;
        let stripe = self.stripe_size;
        let mut zeros = self.zero_range_update(id);
        add_zero_range(&mut zeros.new, first, end - first);
        let mut lost = self.lost_ranges(id).to_vec();
        subtract_range(&mut lost, first * stripe, end * stripe);
        let lost_changed = lost != self.lost_ranges(id);
        let mut durable = entry.clone();
        durable.size = saved_size.max(end * stripe);
        let promoted_tail = durable.size > saved_size && !saved_size.is_multiple_of(stripe);
        let mut changes = UsageSqlChanges::default();
        self.commit_full(|tx| {
            changes.tail = update_with_tail_usage(tx, &durable, stripe)?;
            mark_written(tx, [id])?;
            if promoted_tail {
                changes.pack = packs::invalidate_entry(tx, id)?.is_some();
                changes.tail |= put_local_tail(tx, id, None)?;
                changes.tail |= changes.pack;
            }
            tx.execute(
                "DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2 AND stripe_idx < ?3",
                params![id, first, end],
            )?;
            if zeros.old != zeros.new {
                let removed = tx.execute(
                    "DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2 AND stripe_idx < ?3",
                    params![id, first, end],
                )?;
                if removed != 0 {
                    // Keep old XOR operands for every group with a live stripe.
                    crate::parity::prune(tx, id)?;
                    changes.parity = tx.changes() != 0;
                }
            }
            zeros.apply(tx, id)?;
            if lost_changed {
                put_lost_ranges(tx, id, &lost)?;
            }
            Ok(())
        })?;
        if promoted_tail {
            self.local_tails.remove(&id);
            self.pack_entries.remove(&id);
        }
        if zeros.old != zeros.new {
            self.remove_extents_in((id, first)..(id, end));
        }
        self.update_zero_ranges(id, zeros);
        self.clear_lost_range(id, first * stripe, end * stripe);
        self.update_lost_ranges(id, lost);
        self.update_live(entry.clone());
        self.invalidate_sql_usage(changes);
        Ok(())
    }

    pub(crate) fn lost_ranges(&self, file_id: u64) -> &[(u64, u64)] {
        self.lost_ranges.get(&file_id).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn live_lost_ranges(&self, id: u64) -> &[(u64, u64)] {
        self.live_lost_ranges.get(&id).map_or_else(|| self.lost_ranges(id), Vec::as_slice)
    }

    pub(crate) fn clear_lost_range(&mut self, id: u64, start: u64, end: u64) {
        let live = self.live_lost_ranges(id);
        if start < end && live.iter().any(|&(offset, len)| start < offset + len && offset < end) {
            let ranges = self.live_lost_ranges.entry(id)
                .or_insert_with(|| self.lost_ranges[&id].clone());
            subtract_range(ranges, start, end);
        }
    }

    // Publish only the clears backed by the data committed in this transaction.
    fn publish_loss_clears(
        &self,
        updates: &mut BTreeMap<u64, Vec<(u64, u64)>>,
        id: u64,
        start: u64,
        end: u64,
    ) {
        let Some(live) = self.live_lost_ranges.get(&id) else {
            return;
        };
        let mut cursor = start;
        let ranges = updates.entry(id).or_insert_with(|| self.lost_ranges(id).to_vec());
        for &(offset, len) in live {
            if offset >= end {
                break;
            }
            if offset > cursor {
                subtract_range(ranges, cursor, offset);
            }
            cursor = cursor.max(offset + len);
        }
        if cursor < end {
            subtract_range(ranges, cursor, end);
        }
    }

    fn update_lost_ranges(&mut self, id: u64, ranges: Vec<(u64, u64)>) {
        if self.live_lost_ranges.get(&id) == Some(&ranges) {
            self.live_lost_ranges.remove(&id);
        }
        if ranges.is_empty() {
            self.lost_ranges.remove(&id);
        } else {
            self.lost_ranges.insert(id, ranges);
        }
    }

    pub(crate) fn allocate_parity_group_id(&mut self) -> Result<u64> {
        let tx = self.conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let id = crate::parity::allocate_group_id(&tx)?;
        tx.commit()?;
        Ok(id)
    }

    pub(crate) fn commit_parity_compaction(
        &mut self,
        disk: u32,
        offsets: &[(u64, u64)],
    ) -> Result<()> {
        self.commit_full(|tx| {
            crate::parity::commit_compaction(tx, disk, offsets)
        })?;
        if !offsets.is_empty() {
            // Moving frames changes their placement, not their byte count.
            self.usage.get_mut().meta_stats_rev += 1;
        }
        Ok(())
    }

    pub(crate) fn replace_parity_group(
        &mut self,
        old_group_id: u64,
        new_group: &crate::parity::Group,
    ) -> Result<()> {
        self.commit_full(|tx| {
            tx.execute(
                "DELETE FROM parity_groups WHERE group_id = ?1",
                [old_group_id],
            )?;
            crate::parity::insert(tx, new_group)
        })?;
        self.invalidate_sql_usage(UsageSqlChanges { parity: true, ..Default::default() });
        Ok(())
    }

    pub(crate) fn publish_repair(
        &mut self,
        group: u64,
        key: StripeKey,
        old: StripeExtent,
        new: StripeExtent,
    ) -> Result<()> {
        let extents = [(key, new)];
        self.commit_full(|tx| {
            put_extents(tx, &extents)?;
            tx.execute(
                "UPDATE parity_group_stripes SET disk_offset = ?1, stored_len = ?2, codec = ?3, write_gen = ?8
                 WHERE group_id = ?4 AND file_id = ?5 AND stripe_idx = ?6 AND disk_offset = ?7",
                params![new.disk_offset, new.stored_len, new.codec as u8, group, key.0, key.1, old.disk_offset, new.write_gen],
            )?;
            tx.execute("DELETE FROM pending_cleanup WHERE file_id = ?1", [key.0])?;
            Ok(())
        })?;
        self.update_extents(&extents);
        Ok(())
    }

    fn update_extents(&mut self, extents: &[(StripeKey, StripeExtent)]) {
        for &(key, extent) in extents {
            debug_assert!(
                extent.codec != StoredCodec::Zero
                    || self
                        .legacy_zero_stripes
                        .get(&key.0)
                        .is_some_and(|stripes| stripes.binary_search(&key.1).is_ok())
            );
            let old = self.extents.insert(key, extent);
            if old == Some(extent) {
                continue;
            }
            if let Some(old) = old {
                self.subtract_extent_bytes(key.0, old);
            }
            let usage = self.usage.get_mut();
            usage.add_extent(self.stripe_size, extent);
            usage.meta_stats_rev += 1;
            if extent.stored_len != 0 {
                let (payload, frames) = self.live_bytes.entry((key.0, extent.disk_idx)).or_default();
                *payload += extent.stored_len as u64;
                *frames += 1;
            }
        }
    }

    fn remove_extents(&mut self, id: u64, first: u64) {
        self.remove_extents_in((id, first)..=(id, u64::MAX));
    }

    fn remove_extents_in(&mut self, range: impl std::ops::RangeBounds<StripeKey>) {
        let keys: Vec<_> = self
            .extents
            .range(range)
            .map(|(&key, _)| key)
            .collect();
        for key in keys {
            let old = self.extents.remove(&key).unwrap();
            self.subtract_extent_bytes(key.0, old);
            self.usage.get_mut().meta_stats_rev += 1;
        }
    }

    fn subtract_extent_bytes(&mut self, id: u64, extent: StripeExtent) {
        self.usage.get_mut().remove_extent(self.stripe_size, extent);
        if extent.stored_len != 0 {
            let key = (id, extent.disk_idx);
            let (payload, frames) = self.live_bytes.get_mut(&key).unwrap();
            *payload -= extent.stored_len as u64;
            *frames -= 1;
            if *frames == 0 {
                self.live_bytes.remove(&key);
            }
        }
    }

    pub(crate) fn live_disk_bytes(&self, id: u64, disk: usize) -> u64 {
        self.live_bytes.get(&(id, disk)).map_or(0, |&(payload, _)| payload)
    }

    pub(crate) fn estimated_live_frame_bytes(&self, id: u64, disk: usize) -> u64 {
        let (payload, frames) = self.live_bytes.get(&(id, disk)).copied().unwrap_or_default();
        payload.saturating_add(frames.saturating_mul(STRIPE_HEADER_LEN as u64))
    }

    pub(crate) fn stripe_has_loss(&self, id: u64, idx: u64) -> bool {
        let start = idx * self.stripe_size;
        let ranges = self.live_lost_ranges(id);
        let index = ranges.partition_point(|&(offset, len)| offset + len <= start);
        ranges.get(index).is_some_and(|&(offset, len)| {
            offset <= start && offset + len >= start + self.stripe_size
        })
    }

    pub(crate) fn unexplained_coverage(&self, id: u64) -> Result<Vec<(u64, u64)>> {
        if !self.explicit_zero_coverage {
            return Ok(Vec::new());
        }
        coverage_gaps(&self.conn, id, self.stripe_size)
    }

    pub(crate) fn report_unexplained_coverage(&self) -> Result<()> {
        if !self.explicit_zero_coverage {
            return Ok(());
        }
        let mut files = 0;
        let mut first = None;
        for entry in self.nodes.values().filter(|entry| entry.kind == NodeKind::File && entry.size >= self.stripe_size) {
            if let Some(&(start, end)) = self.unexplained_coverage(entry.id)?.first() {
                files += 1;
                first.get_or_insert((entry.id, start, end));
            }
        }
        if let Some((id, start, end)) = first {
            eprintln!("Unexplained stripe mapping gaps in {files} files; rebuild candidates (file {id}, stripes {start}..{end})");
        }
        Ok(())
    }

    pub(crate) fn extent(&self, key: StripeKey) -> Option<StripeExtent> {
        self.extents.get(&key).copied().or_else(|| {
            self.is_zero_stripe(key).then_some(StripeExtent {
                write_gen: 0,
                disk_idx: 0,
                disk_offset: 0,
                stored_len: 0,
                codec: StoredCodec::Zero,
            })
        })
    }

    pub(crate) fn extents(&self, id: u64) -> impl Iterator<Item = (StripeKey, StripeExtent)> + '_ {
        self.extents
            .range((id, 0)..=(id, u64::MAX))
            .map(|(&key, &extent)| (key, extent))
    }

    pub(crate) fn all_extents(&self) -> impl Iterator<Item = (StripeKey, StripeExtent)> + '_ {
        self.extents.iter().map(|(&key, &extent)| (key, extent))
    }

    pub(crate) fn scrub_stripes_page(
        &self,
        after_key: Option<StripeKey>,
        limit: usize,
    ) -> Result<Vec<(StripeKey, StripeExtent)>> {
        Ok(self
            .extents
            .range((after_key.map_or(Unbounded, Excluded), Unbounded))
            .take(limit)
            .map(|(&key, &extent)| (key, extent))
            .collect())
    }

    pub(crate) fn next_scrub_stripes_page(
        &self,
        bounds: &ScrubPageBounds,
        after_key: Option<StripeKey>,
        limit: usize,
    ) -> Result<ScrubStripePage> {
        let mut page = ScrubStripePage {
            stripes: Vec::new(),
            next_after: None,
        };
        let Some(last_key) = bounds.last_stripe else {
            return Ok(page);
        };
        let mut query = self
            .conn
            .prepare_cached("SELECT last_write_gen FROM nodes WHERE id = ?1")?;
        let mut last_file = None;
        let mut eligible = false;
        for (key, extent) in self.scrub_stripes_page(after_key, limit)? {
            if key > last_key {
                break;
            }
            if last_file != Some(key.0) {
                last_file = Some(key.0);
                let write_gen: i64 = query.query_row([key.0], |row| row.get(0))?;
                eligible = write_gen <= bounds.generation;
            }
            if eligible {
                page.stripes.push((key, extent));
            }
            page.next_after = Some(key);
        }
        Ok(page)
    }

    pub(crate) fn scrub_parity_groups_page(
        &self,
        after_group_id: u64,
        limit: usize,
    ) -> Result<Vec<crate::parity::Group>> {
        self.scrub_parity_groups_in_range(after_group_id, i64::MAX as u64, limit)
    }

    pub(crate) fn next_scrub_parity_page(
        &self,
        bounds: &ScrubPageBounds,
        after_group_id: u64,
        limit: usize,
    ) -> Result<Vec<crate::parity::Group>> {
        self.scrub_parity_groups_in_range(after_group_id, bounds.last_parity, limit)
    }

    fn scrub_parity_groups_in_range(
        &self,
        after_group_id: u64,
        last_group_id: u64,
        limit: usize,
    ) -> Result<Vec<crate::parity::Group>> {
        if after_group_id >= last_group_id || limit == 0 {
            return Ok(Vec::new());
        }
        let mut groups = self.conn.prepare_cached(
            "SELECT group_id, parity_disk, parity_offset, stripe_size, crc32 FROM parity_groups
             WHERE group_id > ?1 AND group_id <= ?2 ORDER BY group_id LIMIT ?3",
        )?;
        let mut stripes = self.conn.prepare_cached(
            "SELECT file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec, write_gen
             FROM parity_group_stripes WHERE group_id = ?1 ORDER BY seq",
        )?;
        let groups = groups.query_map(
            params![
                after_group_id,
                last_group_id,
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            |row| {
                Ok(crate::parity::Group {
                    id: row.get(0)?,
                    disk: row.get(1)?,
                    offset: row.get(2)?,
                    size: row.get(3)?,
                    crc: row.get(4)?,
                    stripes: Vec::new(),
                })
            },
        )?;
        groups
            .map(|row| {
                let mut group = row?;
                let rows = stripes.query_map([group.id], |row| {
                    let codec = StoredCodec::try_from(row.get::<_, u8>(5)?)
                        .map_err(|_| rusqlite::Error::InvalidQuery)?;
                    Ok((
                        (row.get(0)?, row.get(1)?),
                        StripeExtent {
                            write_gen: row.get(6)?,
                            disk_idx: row.get(2)?,
                            disk_offset: row.get(3)?,
                            stored_len: row.get(4)?,
                            codec,
                        },
                    ))
                })?;
                group.stripes = rows.collect::<rusqlite::Result<_>>()?;
                Ok(group)
            })
            .collect()
    }

    pub(crate) fn shard_end(&self, id: u64, disk: usize) -> u64 {
        self.extents(id)
            .filter(|(_, extent)| extent.disk_idx == disk)
            .map(|(_, extent)| extent.disk_offset + extent.stored_len as u64)
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn shard_sizes(&self, id: u64, members: &[usize]) -> Vec<u64> {
        let mut sizes = vec![0; members.len()];
        for (_, extent) in self.extents(id) {
            let end = extent.disk_offset + extent.stored_len as u64;
            let index = members
                .binary_search(&extent.disk_idx)
                .expect("validated member ID");
            sizes[index] = sizes[index].max(end);
        }
        sizes
    }

    pub(crate) fn is_hot(&self, id: u64) -> bool {
        self.hot.contains(&id)
    }

    pub(crate) fn hot_entries(&self) -> impl Iterator<Item = &FileEntry> {
        self.hot.iter().map(|id| &self.nodes[id])
    }

    pub(crate) fn incompressible_count(&self) -> u64 {
        self.usage.borrow().incompressible_files_skipped
    }

    pub(crate) fn demote(&mut self, ids: &[u64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let stripe = self.stripe_size;
        let mut changes = UsageSqlChanges::default();
        self.commit(self.next_file_id, |tx| {
            let mut stmt =
                tx.prepare("UPDATE nodes SET tier = 0, random_writes = 0 WHERE id = ?1")?;
            for id in ids {
                let (old, packed) = persisted_tail(tx, *id, stripe)?;
                stmt.execute([id])?;
                if !packed && old == 0 {
                    changes.tail |= persisted_tail(tx, *id, stripe)?.0 != 0;
                }
            }
            Ok(())
        })?;
        for id in ids {
            let mut entry = self.nodes[id].clone();
            entry.tier = FileTier::Normal;
            entry.random_writes = 0;
            self.update_live(entry);
        }
        self.invalidate_sql_usage(changes);
        Ok(())
    }

    pub(crate) fn mark_incompressible(&mut self, id: u64) -> Result<()> {
        self.conn
            .execute("UPDATE nodes SET incompressible = 1 WHERE id = ?1", [id])?;
        let mut entry = self.entry(id)?.clone();
        entry.incompressible = true;
        self.update_live(entry);
        Ok(())
    }

    pub(crate) fn clear_incompressible(&mut self, id: u64) -> Result<()> {
        self.conn
            .execute("UPDATE nodes SET incompressible = 0 WHERE id = ?1", [id])?;
        let mut entry = self.entry(id)?.clone();
        entry.incompressible = false;
        self.update_live(entry);
        Ok(())
    }

    pub(crate) fn begin_compaction(&mut self, id: u64, disk: usize) -> Result<()> {
        // Recovery must be able to discard the temporary shard if copying stops.
        self.with_full_sync(|meta| {
            meta.conn.execute(
                "INSERT INTO pending_compaction VALUES (?1, ?2, 0)",
                params![id, disk],
            )?;
            Ok(())
        })
    }

    pub(crate) fn prepare_compaction(
        &mut self,
        id: u64,
        disk: usize,
        extents: &[(StripeKey, StripeExtent)],
        parity_moves: &[(u64, u64, u64, u64)],
    ) -> Result<()> {
        self.commit_full(|tx| {
            tx.execute(
                "UPDATE pending_compaction SET ready = 1 WHERE file_id = ?1 AND disk_idx = ?2",
                params![id, disk],
            )?;
            crate::parity::relocate(tx, id, disk, parity_moves)?;
            put_extents(tx, extents)
        })?;
        self.update_extents(extents);
        Ok(())
    }

    pub(crate) fn compactions(&self) -> Result<Vec<(u64, usize, bool)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, disk_idx, ready FROM pending_compaction")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn clear_compaction(&mut self, id: u64, disk: usize) -> Result<()> {
        self.conn.execute(
            "DELETE FROM pending_compaction WHERE file_id = ?1 AND disk_idx = ?2",
            params![id, disk],
        )?;
        Ok(())
    }

    pub(crate) fn local_tail(&self, id: u64) -> Option<LocalTailMeta> {
        self.local_tails.get(&id).copied()
    }

    pub(crate) fn save_undo(&mut self, undo: &[SsdUndo]) -> Result<()> {
        if undo.is_empty() {
            return Ok(());
        }
        self.with_full_sync(|meta| {
            let tx = meta.conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            {
                let mut bytes = tx.prepare("INSERT INTO ssd_undo VALUES (?1, ?2, ?3)")?;
                let mut tails = tx.prepare("INSERT INTO ssd_undo_tail_meta VALUES (?1, ?2, ?3, ?4)")?;
                for record in undo {
                    bytes.execute(params![record.file_id, record.stripe_idx, record.data])?;
                    if record.stripe_idx == -1 {
                        if let Some(tail) = record.tail_meta {
                            tails.execute(params![record.file_id, tail.file_offset, tail.write_gen, tail.crc32])?;
                        }
                    }
                }
            }
            tx.commit()?;
            Ok(())
        })?;
        let bytes = undo.iter().map(|record| record.data.len() as u64).sum();
        self.cost_stats.save_undo_bytes.fetch_add(bytes, Relaxed);
        Ok(())
    }

    pub(crate) fn undo(&self) -> Result<Vec<SsdUndo>> {
        let mut stmt = self.conn.prepare(
            "SELECT u.file_id, u.stripe_idx, u.data, t.file_offset, t.write_gen, t.crc32
             FROM ssd_undo u LEFT JOIN ssd_undo_tail_meta t
             ON t.file_id = u.file_id AND u.stripe_idx = -1",
        )?;
        let rows = stmt.query_map([], |row| {
            let data: Vec<u8> = row.get(2)?;
            let tail_meta = if let Some(file_offset) = row.get::<_, Option<u64>>(3)? {
                Some(LocalTailMeta {
                    file_offset,
                    tail_len: data.len() as u64,
                    write_gen: row.get(4)?,
                    crc32: row.get(5)?,
                })
            } else {
                None
            };
            Ok(SsdUndo {
                file_id: row.get(0)?,
                stripe_idx: row.get(1)?,
                data,
                tail_meta,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn clear_undo(&mut self, restored_tails: &[(u64, Option<LocalTailMeta>)]) -> Result<()> {
        let mut changes = UsageSqlChanges::default();
        self.commit_full(|tx| {
            for &(id, tail) in restored_tails {
                changes.tail |= put_local_tail(tx, id, tail)?;
            }
            tx.execute("DELETE FROM ssd_undo", [])?;
            tx.execute("DELETE FROM ssd_undo_tail_meta", [])?;
            Ok(())
        })?;
        for &(id, tail) in restored_tails {
            self.local_tails.remove(&id);
            self.local_tails.extend(tail.map(|tail| (id, tail)));
        }
        self.invalidate_sql_usage(changes);
        Ok(())
    }

    pub(crate) fn cleanups(&self) -> Result<Vec<(u64, Option<u64>)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_id, full_bytes FROM pending_cleanup")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    #[cfg(test)]
    pub(crate) fn needs_file_cleanup(&self, id: u64) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pending_cleanup WHERE file_id = ?1)",
            [id],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn clear_cleanup(&self, id: u64) -> Result<()> {
        self.conn
            .execute("DELETE FROM pending_cleanup WHERE file_id = ?1", [id])?;
        Ok(())
    }

    pub(crate) fn clear_cleanups(&mut self, ids: &[u64]) -> Result<()> {
        let tx = self.conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached("DELETE FROM pending_cleanup WHERE file_id = ?1")?;
            for id in ids {
                stmt.execute([id])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn prepare_usb_append(&self, id: u64) -> Result<bool> {
        let inserted = self
            .conn
            .execute("INSERT OR IGNORE INTO pending_cleanup VALUES (?1, 0)", [id])?;
        Ok(inserted != 0)
    }

    #[cfg(test)]
    pub(crate) fn publish_shrink(
        &mut self,
        entry: FileEntry,
        shrink: Option<(u64, u64)>,
    ) -> Result<()> {
        self.publish_shrink_with_tail(entry.clone(), shrink, None, entry.size)
    }

    pub(crate) fn publish_shrink_with_tail(
        &mut self,
        entry: FileEntry,
        shrink: Option<(u64, u64)>,
        tail: Option<LocalTailMeta>,
        new_size: u64,
    ) -> Result<()> {
        let mut ranges = self.lost_ranges(entry.id).to_vec();
        subtract_range(&mut ranges, new_size, u64::MAX);
        let changed = ranges != self.lost_ranges(entry.id);
        let mut zeros = shrink.map(|_| {
            let mut update = self.zero_range_update(entry.id);
            truncate_zero_ranges(&mut update.new, entry.size / self.stripe_size);
            update
        });
        let stripe = self.stripe_size;
        let mut usage_changes = UsageSqlChanges::default();
        self.commit_full(|tx| {
            if let Some(zeros) = &mut zeros {
                zeros.apply(tx, entry.id)?;
            }
            if changed {
                put_lost_ranges(tx, entry.id, &ranges)?;
            }
            if packs::invalidate_entry(tx, entry.id)?.is_some() {
                usage_changes.pack = true;
                usage_changes.tail = true;
            }
            usage_changes.tail |= update_with_tail_usage(tx, &entry, stripe)?;
            usage_changes.tail |= put_local_tail(tx, entry.id, tail)?;
            mark_written(tx, [entry.id])?;
            if let Some((full_stripes, full_bytes)) = shrink {
                tx.execute(
                    "DELETE FROM dirty_stripes WHERE file_id = ?1 AND stripe_idx >= ?2",
                    params![entry.id, full_stripes],
                )?;
                tx.execute(
                    "DELETE FROM stripe_map WHERE file_id = ?1 AND stripe_idx >= ?2",
                    params![entry.id, full_stripes],
                )?;
                crate::parity::prune(tx, entry.id)?;
                usage_changes.parity = tx.changes() != 0;
                tx.execute(
                    "INSERT OR REPLACE INTO pending_cleanup VALUES (?1, ?2)",
                    params![entry.id, full_bytes],
                )?;
            } else {
                tx.execute("DELETE FROM pending_cleanup WHERE file_id = ?1", [entry.id])?;
            }
            tx.execute("DELETE FROM ssd_undo WHERE file_id = ?1", [entry.id])?;
            tx.execute("DELETE FROM ssd_undo_tail_meta WHERE file_id = ?1", [entry.id])?;
            Ok(())
        })?;
        self.pack_entries.remove(&entry.id);
        self.local_tails.remove(&entry.id);
        self.local_tails.extend(tail.map(|tail| (entry.id, tail)));
        if let Some(live) = self.live_lost_ranges.get_mut(&entry.id) {
            subtract_range(live, new_size, u64::MAX);
        }
        self.update_lost_ranges(entry.id, ranges);
        if let Some((full, _)) = shrink {
            self.remove_extents(entry.id, full);
        }
        if let Some(zeros) = zeros {
            self.update_zero_ranges(entry.id, zeros);
        }
        self.update_live(entry);
        self.invalidate_sql_usage(usage_changes);
        Ok(())
    }

    pub(crate) fn cost_stats(&self) -> Arc<MetadataCostStats> {
        Arc::clone(&self.cost_stats)
    }

    fn commit_full(&mut self, action: impl FnOnce(&Transaction<'_>) -> Result<()>) -> Result<()> {
        self.with_full_sync(|meta| meta.commit_transaction(meta.next_file_id, true, action))
    }

    fn commit<T>(
        &mut self,
        next: u64,
        action: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.commit_transaction(next, false, action)
    }

    fn commit_transaction<T>(
        &mut self,
        next: u64,
        full_path: bool,
        action: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let next = next.max(self.next_file_id);
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| PoolError::InvalidPoolState("metadata generation exhausted".into()))?;
        let started = Instant::now();
        let tx = self.conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        // The caller may refer to a deferred node. Publish the queue and
        // the dependent mutation in the same transaction.
        apply_deferred_ops(&tx, &self.deferred_ops)?;
        let value = action(&tx)?;
        tx.prepare_cached(
            "UPDATE meta_state SET next_file_id = ?1, generation = ?2 WHERE id = 1",
        )?.execute(params![next, generation])?;
        tx.commit()?;
        let elapsed = started.elapsed();
        self.cost_stats.commit.record(elapsed);
        if full_path {
            self.cost_stats.commit_full_path.record(elapsed);
        }
        self.next_file_id = next;
        self.generation = generation;
        self.deferred_ops.clear();
        self.deferred_since = None;
        self.deferred_creates.clear();
        self.deferred_attrs.clear();
        Ok(value)
    }

    pub(crate) fn set_defer_meta_commits(&mut self, enabled: bool) -> Result<()> {
        if !enabled {
            self.flush_deferred()?;
        }
        self.defer_meta_commits = enabled;
        Ok(())
    }

    fn schedule_deferred_flush(&mut self) -> Result<()> {
        self.deferred_since.get_or_insert_with(Instant::now);
        if self.deferred_ops.len() >= META_BATCH_MAX_OPS {
            self.flush_deferred()?;
        }
        Ok(())
    }

    pub(crate) fn flush_deferred(&mut self) -> Result<bool> {
        if !self.has_deferred() {
            return Ok(false);
        }
        // The queued changes already updated the live entries and their listings.
        self.commit(self.next_file_id, |_| Ok(()))?;
        Ok(true)
    }

    pub(crate) fn deferred_since(&self) -> Option<Instant> {
        self.deferred_since
    }

    pub(crate) fn has_deferred(&self) -> bool {
        !self.deferred_ops.is_empty()
    }

    pub(crate) fn checkpoint_passive(&mut self) -> Result<bool> {
        self.flush_deferred()?;
        let started = Instant::now();
        let result = self.conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
        });
        self.cost_stats.checkpoint_passive.record(started.elapsed());
        let (busy, frames, checkpointed) = result?;
        Ok(busy == 0 && frames == checkpointed)
    }

    pub fn sync(&mut self) -> Result<()> {
        self.flush_deferred()?;
        let started = Instant::now();
        let result = self
            .conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0));
        self.cost_stats.checkpoint_truncate.record(started.elapsed());
        let busy: i64 = result?;
        if busy != 0 {
            return Err(PoolError::InvalidPoolState(
                "metadata WAL checkpoint was busy".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(windows)]
fn encode_path(path: &Path) -> Vec<u8> {
    use std::os::windows::ffi::OsStrExt as _;
    path.as_os_str()
        .encode_wide()
        .flat_map(u16::to_le_bytes)
        .collect()
}

#[cfg(windows)]
fn read_path(bytes: Vec<u8>) -> rusqlite::Result<PathBuf> {
    use std::os::windows::ffi::OsStringExt as _;
    let (units, remainder) = bytes.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let wide: Vec<_> = units.iter().copied().map(u16::from_le_bytes).collect();
    Ok(std::ffi::OsString::from_wide(&wide).into())
}

#[cfg(unix)]
fn encode_path(path: &Path) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt as _;
    path.as_os_str().as_bytes().to_vec()
}

#[cfg(unix)]
fn read_path(bytes: Vec<u8>) -> rusqlite::Result<PathBuf> {
    use std::os::unix::ffi::OsStringExt as _;
    Ok(std::ffi::OsString::from_vec(bytes).into())
}

pub(crate) fn usage_file_len(path: &Path) -> Result<u64> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error.into()),
    }
}

struct ShardUsageProbe {
    file: u64,
    compact_ready: bool,
    live_payload: u64,
    extents: Vec<(u64, StripeExtent)>,
}

pub(crate) struct MemberPhysicalUsageProbe {
    root: PathBuf,
    live_parity_bytes: u64,
    shards: Vec<ShardUsageProbe>,
    pending_packs: Vec<u64>,
}

impl MemberPhysicalUsageProbe {
    pub(crate) fn measure(self) -> Result<(u64, u64)> {
        let mut headers = 0;
        let mut active_shard_bytes = 0;
        for shard in self.shards {
            let path = shard_path(&self.root, shard.file);
            let compact = path.with_extension("shd.compact");
            let source_path = if shard.compact_ready && compact.try_exists()? {
                compact
            } else {
                path
            };
            let mut source = fs::File::open(source_path)?;
            let mut overhead = shard_frame::read_hint(&mut source, shard.file)?.len() as u64;
            for (stripe, extent) in shard.extents {
                if shard_frame::read_extent_header(&mut source, shard.file, stripe, extent)?.is_some() {
                    overhead += STRIPE_HEADER_LEN as u64;
                }
            }
            headers += overhead;
            active_shard_bytes += shard.live_payload + overhead;
        }
        let mut pending = member_shard_bytes(&self.root)?.saturating_sub(active_shard_bytes);
        for id in self.pending_packs {
            pending += usage_file_len(&crate::pack::pack_path(&self.root, id))?;
        }
        let parity = self.root.join("data").join("parity.par");
        let parity_bytes = usage_file_len(&parity)?
            .saturating_add(usage_file_len(&parity.with_extension("par.compact"))?);
        pending += parity_bytes.saturating_sub(self.live_parity_bytes);
        Ok((headers, pending))
    }
}

impl MetaPhysicalUsage {
    pub(crate) fn add_member(&mut self, headers: u64, pending: u64) {
        self.stripe_header_usb_bytes += headers;
        self.active_protected_usb_bytes += headers;
        self.pending_reclaim_usb_bytes += pending;
    }
}

fn member_shard_bytes(root: &Path) -> Result<u64> {
    let mut bytes = 0;
    for bucket in fs::read_dir(root.join("data"))? {
        let bucket = bucket?;
        if !bucket.file_type()?.is_dir() {
            continue;
        }
        for entry in fs::read_dir(bucket.path())? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(id) = name.strip_suffix(".shd").or_else(|| name.strip_suffix(".shd.compact"))
                .and_then(|stem| u64::from_str_radix(stem, 16).ok())
            else { continue };
            let path = shard_path(root, id);
            let path = if name.ends_with(".compact") { path.with_extension("shd.compact") } else { path };
            if path == entry.path() && entry.file_type()?.is_file() {
                bytes += usage_file_len(&path)?;
            }
        }
    }
    Ok(bytes)
}

fn read_members(conn: &Connection) -> Result<Vec<MemberRecord>> {
    let mut stmt =
        conn.prepare("SELECT member_id, state, added_at_unix_ms FROM members ORDER BY member_id")?;
    let rows = stmt.query_map([], |row| {
        Ok(MemberRecord {
            member_id: row.get(0)?,
            state: if row.get::<_, u8>(1)? == 0 {
                MemberState::Active
            } else {
                MemberState::Removing
            },
            added_at_unix_ms: row.get(2)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn check_pool_id(conn: &Connection, pool_id: &str) -> Result<()> {
    let stored = read_pool_id(conn)?;
    if stored != pool_id {
        return Err(PoolError::MemberMismatch(
            "metadata belongs to another pool".into(),
        ));
    }
    Ok(())
}

fn configure(conn: &Connection) -> Result<()> {
    let journal: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal.eq_ignore_ascii_case("wal") {
        return Err(PoolError::InvalidPoolState(
            "SQLite WAL mode unavailable".into(),
        ));
    }
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", true)?;
    Ok(())
}

fn invalid_tree() -> PoolError {
    PoolError::InvalidPoolState("invalid metadata tree or state".into())
}

/// Return uncovered half-open stripe intervals in the durable index.
pub(crate) fn coverage_gaps(conn: &Connection, id: u64, stripe_size: u64) -> Result<Vec<(u64, u64)>> {
    let size: u64 = conn.query_row("SELECT size FROM nodes WHERE id = ?1", [id], |row| row.get(0))?;
    let full = size / stripe_size;
    if full == 0 {
        return Ok(Vec::new());
    }
    let mut spans = conn.prepare_cached(
        "SELECT stripe_idx, stripe_idx + 1 FROM stripe_map WHERE file_id = ?1
         UNION ALL SELECT stripe_idx, stripe_idx + 1 FROM dirty_stripes WHERE file_id = ?1
         UNION ALL SELECT start_stripe, start_stripe + stripe_count FROM zero_ranges WHERE file_id = ?1
         UNION ALL SELECT offset / ?2 + (offset % ?2 != 0), (offset + len) / ?2
                   FROM lost_ranges WHERE file_id = ?1
         ORDER BY 1",
    )?;
    let mut gaps = Vec::new();
    let mut covered = 0;
    for span in spans.query_map(params![id, stripe_size], |row| {
        Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
    })? {
        let (start, end) = span?;
        if start >= end {
            continue;
        }
        let start = start.min(full);
        if start > covered {
            gaps.push((covered, start));
        }
        covered = covered.max(end.min(full));
        if covered == full {
            break;
        }
    }
    if covered < full {
        gaps.push((covered, full));
    }
    Ok(gaps)
}

pub(crate) fn ensure_integer_column(conn: &Connection, table: &str, column: &str) -> Result<()> {
    let exists = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
        params![table, column],
        |row| row.get::<_, bool>(0),
    )?;
    if !exists {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0"),
            [],
        )?;
    }
    Ok(())
}

pub(crate) fn put_extents(tx: &Transaction<'_>, extents: &[(StripeKey, StripeExtent)]) -> Result<()> {
    let mut stmt =
        tx.prepare("INSERT OR REPLACE INTO stripe_map (file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec, write_gen)
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)")?;
    for &((id, stripe), extent) in extents {
        stmt.execute(params![
            id,
            stripe,
            extent.disk_idx,
            extent.disk_offset,
            extent.stored_len,
            extent.codec as u8,
            extent.write_gen,
        ])?;
    }
    Ok(())
}

pub(crate) fn insert(tx: &Transaction<'_>, entry: &FileEntry) -> Result<()> {
    tx.execute(
        "INSERT INTO nodes (id, parent_id, name, kind, size, created_ns, modified_ns,
                            accessed_ns, attributes, tier, last_write_ns, random_writes, incompressible)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            entry.id,
            entry.parent_id,
            entry.name,
            i64::from(entry.kind == NodeKind::Directory),
            entry.size,
            entry.created_ns,
            entry.modified_ns,
            entry.accessed_ns,
            entry.attributes,
            entry.tier as u8,
            entry.last_write_ns,
            entry.random_writes,
            entry.incompressible,
        ],
    )?;
    Ok(())
}

fn apply_deferred_ops(tx: &Transaction<'_>, ops: &[DeferredMetaOp]) -> Result<()> {
    for op in ops {
        match op {
            DeferredMetaOp::Create(entry) => insert(tx, entry)?,
            DeferredMetaOp::SetTimesAndAttrs {
                id,
                attrs,
                created,
                modified,
                accessed,
            } => {
                update_times_and_attrs(tx, *id, *attrs, *created, *modified, *accessed)?;
            }
        }
    }
    Ok(())
}

fn update_times_and_attrs(
    tx: &Transaction<'_>,
    id: u64,
    attrs: Option<u32>,
    created: Option<i64>,
    modified: Option<i64>,
    accessed: Option<i64>,
) -> Result<()> {
    tx.prepare_cached(
        "UPDATE nodes SET attributes = COALESCE(?2, attributes),
         created_ns = COALESCE(?3, created_ns), modified_ns = COALESCE(?4, modified_ns),
         accessed_ns = COALESCE(?5, accessed_ns) WHERE id = ?1",
    )?
    .execute(params![id, attrs, created, modified, accessed])?;
    Ok(())
}

fn mark_written(tx: &Transaction<'_>, files: impl IntoIterator<Item = u64>) -> Result<()> {
    // The enclosing metadata transaction advances generation at commit.
    let mut stmt = tx.prepare_cached(
        "UPDATE nodes SET last_write_gen = (SELECT generation + 1 FROM meta_state WHERE id = 1)
         WHERE id = ?1",
    )?;
    for id in files {
        stmt.execute([id])?;
    }
    Ok(())
}

fn put_local_tail(tx: &Transaction<'_>, id: u64, tail: Option<LocalTailMeta>) -> Result<bool> {
    let changed = if let Some(tail) = tail {
        tx.execute(
            "INSERT OR REPLACE INTO local_tails (file_id, file_offset, tail_len, write_gen, crc32)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(file_id) DO UPDATE SET file_offset = ?2, tail_len = ?3, write_gen = ?4, crc32 = ?5
             WHERE (file_offset, tail_len, write_gen, crc32) IS NOT (?2, ?3, ?4, ?5)",
            params![id, tail.file_offset, tail.tail_len, tail.write_gen, tail.crc32],
        )?
    } else {
        tx.execute("DELETE FROM local_tails WHERE file_id = ?1", [id])?
    };
    Ok(changed != 0)
}

// The live node can already reflect a newer RAM write. Read the tail that
// actually contributes to the SQLite aggregate before publishing a node.
fn persisted_tail(conn: &Connection, id: u64, stripe: u64) -> Result<(u64, bool)> {
    let tail = conn.prepare_cached(
        "SELECT CASE WHEN kind = 0 AND tier = 0 THEN size % ?2 ELSE 0 END,
                EXISTS (SELECT 1 FROM small_pack_entries WHERE file_id = ?1)
         FROM nodes WHERE id = ?1",
    )?.query_row(params![id, stripe], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    Ok(tail.unwrap_or_default())
}

fn update_with_tail_usage(tx: &Transaction<'_>, entry: &FileEntry, stripe: u64) -> Result<bool> {
    let (old_bytes, packed) = persisted_tail(tx, entry.id, stripe)?;
    update(tx, entry)?;
    let new_bytes = if entry.kind == NodeKind::File && entry.tier == FileTier::Normal {
        entry.size % stripe
    } else {
        0
    };
    Ok(!packed && tx.changes() != 0 && old_bytes != new_bytes)
}

fn update(tx: &Transaction<'_>, entry: &FileEntry) -> Result<()> {
    tx.execute("UPDATE nodes SET size = ?1, created_ns = ?2, modified_ns = ?3, accessed_ns = ?4, attributes = ?5,
        tier = ?7, last_write_ns = ?8, random_writes = ?9, incompressible = ?10 WHERE id = ?6",
        params![entry.size, entry.created_ns, entry.modified_ns, entry.accessed_ns, entry.attributes,
            entry.id, entry.tier as u8, entry.last_write_ns, entry.random_writes, entry.incompressible])?;
    Ok(())
}

fn remove(
    tx: &Transaction<'_>, id: u64, has_extents: bool, stripe: u64, changes: &mut UsageSqlChanges,
) -> Result<bool> {
    let (tail, packed) = persisted_tail(tx, id, stripe)?;
    changes.tail |= !packed && tail != 0;
    let (has_parity, has_local_tail): (bool, bool) = tx.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM parity_group_stripes WHERE file_id = ?1),
                EXISTS (SELECT 1 FROM local_tails WHERE file_id = ?1)",
    )?.query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    changes.parity |= has_parity;
    changes.tail |= has_local_tail;
    let packed = packs::invalidate_entry(tx, id)?.is_some();
    changes.pack |= packed;
    let needs_cleanup = !packed || has_extents;
    if needs_cleanup {
        tx.prepare_cached(
            "INSERT OR REPLACE INTO pending_cleanup SELECT id, NULL FROM nodes WHERE id = ?1 AND kind = 0",
        )?.execute([id])?;
    }
    tx.prepare_cached("DELETE FROM nodes WHERE id = ?1")?.execute([id])?;
    Ok(needs_cleanup)
}

fn zero_stripes(ranges: &[(u64, u64)]) -> u64 {
    ranges.iter().map(|&(_, count)| count).sum()
}

pub(crate) fn add_zero_range(ranges: &mut Vec<(u64, u64)>, start: u64, count: u64) {
    if count == 0 {
        return;
    }
    let first = ranges.partition_point(|&(offset, len)| offset + len < start);
    let end = start + count;
    let last = first + ranges[first..].partition_point(|&(offset, _)| offset <= end);
    let (start, end) = if first == last {
        (start, end)
    } else {
        let (offset, len) = ranges[last - 1];
        (start.min(ranges[first].0), end.max(offset + len))
    };
    ranges.splice(first..last, [(start, end - start)]);
}

pub(crate) fn subtract_zero_range(ranges: &mut Vec<(u64, u64)>, start: u64, end: u64) {
    let first = ranges.partition_point(|&(offset, len)| offset + len <= start);
    let last = first + ranges[first..].partition_point(|&(offset, _)| offset < end);
    if first == last || start >= end {
        return;
    }
    let left = ranges[first].0;
    let (offset, count) = ranges[last - 1];
    let right = offset + count;
    ranges.splice(
        first..last,
        [
            (left < start).then(|| (left, start - left)),
            (end < right).then(|| (end, right - end)),
        ]
        .into_iter()
        .flatten(),
    );
}

pub(crate) fn truncate_zero_ranges(ranges: &mut Vec<(u64, u64)>, end: u64) {
    subtract_zero_range(ranges, end, u64::MAX);
}

pub(crate) fn read_zero_ranges(conn: &Connection, file_id: u64) -> Result<Vec<(u64, u64)>> {
    let mut query = conn.prepare_cached(
        "SELECT start_stripe, stripe_count FROM zero_ranges WHERE file_id = ?1 ORDER BY start_stripe",
    )?;
    let rows = query.query_map([file_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn put_zero_ranges(tx: &Transaction<'_>, id: u64, ranges: &[(u64, u64)]) -> Result<()> {
    apply_zero_ranges_diff(tx, id, &read_zero_ranges(tx, id)?, ranges)?;
    Ok(())
}

fn apply_zero_ranges_diff(
    tx: &Transaction<'_>,
    id: u64,
    old: &[(u64, u64)],
    new: &[(u64, u64)],
) -> Result<i64> {
    let (mut i, mut j) = (0, 0);
    let mut stripe_delta = 0;
    loop {
        match (old.get(i), new.get(j)) {
            (Some(&(start, old_count)), Some(&(next_start, count))) if start == next_start => {
                if old_count != count {
                    tx.prepare_cached(
                        "UPDATE zero_ranges SET stripe_count = ?3 WHERE file_id = ?1 AND start_stripe = ?2",
                    )?
                    .execute(params![id, start, count])?;
                    stripe_delta += count as i64 - old_count as i64;
                }
                i += 1;
                j += 1;
            }
            (Some(&(start, count)), next) if next.is_none_or(|&(next_start, _)| start < next_start) => {
                tx.prepare_cached("DELETE FROM zero_ranges WHERE file_id = ?1 AND start_stripe = ?2")?
                    .execute(params![id, start])?;
                stripe_delta -= count as i64;
                i += 1;
            }
            (_, Some(&(start, count))) => {
                tx.prepare_cached(
                    "INSERT INTO zero_ranges (file_id, start_stripe, stripe_count) VALUES (?1, ?2, ?3)",
                )?
                .execute(params![id, start, count])?;
                stripe_delta += count as i64;
                j += 1;
            }
            (None, None) => return Ok(stripe_delta),
            (Some(_), None) => unreachable!(),
        }
    }
}

pub(crate) fn subtract_range(ranges: &mut Vec<(u64, u64)>, start: u64, end: u64) {
    let mut right = None;
    ranges.retain_mut(|(offset, len)| {
        let stop = *offset + *len;
        if stop <= start || *offset >= end {
            return true;
        }
        if stop > end {
            right = Some((end, stop - end));
        }
        if *offset < start {
            *len = start - *offset;
            return true;
        }
        false
    });
    if let Some(range) = right {
        let index = ranges.partition_point(|&(offset, _)| offset < range.0);
        ranges.insert(index, range);
    }
}

pub(crate) fn read_dirty_entries(conn: &Connection) -> Result<Vec<(StripeKey, u64, Option<u32>)>> {
    let generation = if dirty_stripes_have_write_gen(conn)? { "write_gen" } else { "0" };
    let checksum = if dirty_stripes_have_crc32(conn)? { "crc32" } else { "NULL" };
    let mut stmt = conn.prepare(&format!("SELECT file_id, stripe_idx, {generation}, {checksum} FROM dirty_stripes"))?;
    let rows = stmt.query_map([], |row| Ok(((row.get(0)?, row.get(1)?), row.get(2)?, row.get(3)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn dirty_stripes_have_crc32(conn: &Connection) -> Result<bool> {
    dirty_stripes_have_column(conn, "crc32")
}

pub(crate) fn dirty_stripes_have_write_gen(conn: &Connection) -> Result<bool> {
    dirty_stripes_have_column(conn, "write_gen")
}

fn dirty_stripes_have_column(conn: &Connection, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare("PRAGMA table_info(dirty_stripes)")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, String>(1)? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn put_lost_ranges(tx: &Transaction<'_>, id: u64, ranges: &[(u64, u64)]) -> Result<()> {
    tx.execute("DELETE FROM lost_ranges WHERE file_id = ?1", [id])?;
    let mut insert = tx.prepare("INSERT INTO lost_ranges VALUES (?1, ?2, ?3)")?;
    for &(offset, len) in ranges {
        insert.execute(params![id, offset, len])?;
    }
    Ok(())
}

pub(crate) fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(crate) fn require_file(entry: &FileEntry) -> Result<()> {
    match entry.kind {
        NodeKind::File => Ok(()),
        NodeKind::Directory => Err(PoolError::IsADirectory),
    }
}

fn require_directory(entry: &FileEntry) -> Result<()> {
    match entry.kind {
        NodeKind::Directory => Ok(()),
        NodeKind::File => Err(PoolError::NotADirectory),
    }
}

pub(crate) fn path_parts(path: &str) -> Result<Vec<&str>> {
    parse_path(path, valid_name_for_load)
}

fn new_path_parts(path: &str) -> Result<Vec<&str>> {
    parse_path(path, valid_name)
}

fn parse_path(path: &str, valid_component: fn(&str) -> bool) -> Result<Vec<&str>> {
    let parts: Vec<_> = path
        .split(['/', '\\'])
        .filter(|part| !part.is_empty())
        .collect();
    if !parts.iter().all(|name| valid_component(name)) {
        return Err(PoolError::InvalidPath);
    }
    Ok(parts)
}

pub(crate) fn valid_name(name: &str) -> bool {
    valid_name_for_load(name) && name.encode_utf16().count() <= MAX_NAME_UTF16_UNITS
}

pub(crate) fn valid_name_for_load(name: &str) -> bool {
    !name.is_empty()
        && !name.ends_with(['.', ' '])
        && !name.chars().any(|ch| {
            ch < ' ' || matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')
        })
}

pub(crate) fn name_key(name: &str) -> String {
    name.chars()
        .map(|ch| {
            let mut upper = ch.to_uppercase();
            let first = upper.next().unwrap_or(ch);
            if upper.next().is_none() {
                first
            } else {
                ch
            }
        })
        .collect()
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod physical_usage_tests {
    use super::*;
    use crate::{CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, RaidMode};

    pub(super) fn init(dir: &Path, raid_mode: RaidMode, pack_replication: u8) -> (PoolManifest, Vec<PathBuf>) {
        let roots = vec![dir.join("member-0"), dir.join("member-1")];
        let manifest = PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(dir.join("meta")),
                stripe_size: 4096,
                raid_mode,
                allow_shared_device_for_test: true,
                pack_replication,
                reserve_percent: 0,
                compression: CompressionCodec::None,
                cache_mode: if pack_replication == 2 {
                    CacheMode::default()
                } else {
                    CacheMode::WriteThrough
                },
                ..Default::default()
            },
        )
        .unwrap();
        (manifest, roots)
    }

    fn by_id(roots: &[PathBuf]) -> BTreeMap<usize, PathBuf> {
        roots.iter().cloned().enumerate().collect()
    }

    fn directory_bytes(dir: &Path) -> u64 {
        if !dir.exists() {
            return 0;
        }
        fs::read_dir(dir).unwrap().map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                directory_bytes(&entry.path())
            } else if matches!(entry.path().extension().and_then(|ext| ext.to_str()),
                Some("shd" | "pak" | "par"))
            {
                metadata.len()
            } else {
                0
            }
        }).sum()
    }

    fn physical_bytes(roots: &[PathBuf]) -> u64 {
        roots.iter().map(|root| {
            directory_bytes(&root.join("data")) + directory_bytes(&root.join("packs"))
        }).sum()
    }

    #[test]
    fn raid0_and_raid5_match_member_file_lengths_and_skip_zero_only_shards() {
        for (mode, parity, physical) in [
            (RaidMode::Raid0, 0, 4189),
            (RaidMode::Raid5, 4128, 8317),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (manifest, roots) = init(dir.path(), mode, 1);
            let pool = PoolEngine::open(&roots).unwrap();
            let file = pool.create_file("one.bin", 0).unwrap().id;
            let zero = pool.create_file("zero.bin", 0).unwrap().id;
            pool.write_at(file, 0, &[0x31; 4096]).unwrap();
            pool.write_at(zero, 0, &[0; 4096]).unwrap();
            pool.shutdown().unwrap();

            let meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
            let expected = MetaPhysicalUsage {
                logical_usb_bytes: 8192,
                payload_usb_bytes: 4096,
                stripe_header_usb_bytes: 93,
                parity_usb_bytes: parity,
                active_protected_usb_bytes: physical,
                ..Default::default()
            };
            assert_eq!(meta.meta_physical_usage().unwrap(), expected);
            assert_eq!(meta.meta_physical_usage_with_members(&by_id(&roots)).unwrap(), expected);
            assert_eq!(physical_bytes(&roots), physical);
            assert!(roots.iter().all(|root| !shard_path(root, zero).exists()));
        }
    }

    #[test]
    fn member_usage_reads_original_hint_and_counts_stale_shard_and_parity_bytes() {
        use std::io::Write;

        let dir = tempfile::tempdir().unwrap();
        let (manifest, roots) = init(dir.path(), RaidMode::Raid5, 1);
        let pool = PoolEngine::open(&roots).unwrap();
        let id = pool.create_file("one.bin", 0).unwrap().id;
        pool.write_at(id, 0, &[0x31; 4096]).unwrap();
        pool.shutdown().unwrap();

        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        meta.rename("one.bin", "renamed-to-a-different-length.bin", false).unwrap();
        let disk = meta.extent((id, 0)).unwrap().disk_idx;
        let shard = shard_path(&roots[disk], id);
        let parity = roots[1 - disk].join("data").join("parity.par");
        let lengths = [shard, parity].map(|path| {
            let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
            let len = file.metadata().unwrap().len();
            file.write_all(&[0; 17]).unwrap();
            (path, len)
        });
        let usage = meta.meta_physical_usage_with_members(&by_id(&roots)).unwrap();
        assert_eq!(usage.active_protected_usb_bytes, 8317);
        assert_eq!(usage.pending_reclaim_usb_bytes, 34);
        assert_eq!(
            usage.active_protected_usb_bytes + usage.pending_reclaim_usb_bytes,
            physical_bytes(&roots)
        );
        for (path, len) in lengths {
            fs::OpenOptions::new().write(true).open(path).unwrap().set_len(len).unwrap();
        }
        assert_eq!(
            meta.meta_physical_usage_with_members(&by_id(&roots)).unwrap().pending_reclaim_usb_bytes,
            0
        );
    }

    #[test]
    fn overwritten_stripe_bytes_are_pending_reclaim() {
        let dir = tempfile::tempdir().unwrap();
        let roots = vec![dir.path().join("member")];
        let manifest = PoolEngine::init(&roots, PoolInitOptions {
            meta_dir: Some(dir.path().join("meta")),
            stripe_size: 4096,
            reserve_percent: 0,
            compression: CompressionCodec::None,
            cache_mode: CacheMode::WriteThrough,
            ..Default::default()
        }).unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let id = pool.create_file("one.bin", 0).unwrap().id;
        for byte in [1, 2] {
            pool.write_at(id, 0, &[byte; 4096]).unwrap();
            pool.flush_file(id).unwrap();
            pool.drain_cache().unwrap();
        }
        pool.shutdown_with_mode(false).unwrap();

        let meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let usage = meta.meta_physical_usage().unwrap();
        assert_eq!(usage.active_protected_usb_bytes, 4189);
        assert_eq!(usage.pending_reclaim_usb_bytes, 4140);
        assert_eq!(meta.meta_physical_usage_with_members(&by_id(&roots)).unwrap(), usage);
        assert_eq!(physical_bytes(&roots), 8329);
    }

    #[test]
    fn replicated_pack_usage_matches_member_files_through_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let (manifest, roots) = init(dir.path(), RaidMode::Raid0, 2);
        let pool = PoolEngine::open(&roots).unwrap();
        let id = pool.create_file("packed.bin", 0).unwrap().id;
        pool.write_at(id, 0, &[0x41; 123]).unwrap();
        pool.shutdown().unwrap();

        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let [pack]: [SmallPackRecord; 1] = meta.all_small_packs().unwrap().try_into().unwrap();
        let physical = physical_bytes(&roots);
        assert_eq!(physical, 2 * pack.physical_len());
        assert_eq!(meta.meta_physical_usage().unwrap(), MetaPhysicalUsage {
            logical_usb_bytes: 123,
            payload_usb_bytes: pack.stored_len as u64,
            pack_overhead_usb_bytes: physical - pack.stored_len as u64,
            active_protected_usb_bytes: physical,
            ..Default::default()
        });

        meta.unpack_small_file(id).unwrap();
        assert_eq!(meta.meta_physical_usage().unwrap().pending_reclaim_usb_bytes, physical);
        meta.mark_pack_cleanup(pack).unwrap();
        assert_eq!(meta.meta_physical_usage().unwrap().pending_reclaim_usb_bytes, physical);
        let first_copy = crate::pack::pack_path(&roots[pack.disk_idx as usize], pack.pack_id);
        fs::remove_file(first_copy).unwrap();
        let usage = meta.meta_physical_usage_with_members(&by_id(&roots)).unwrap();
        assert_eq!(usage.active_protected_usb_bytes, 0);
        assert_eq!(usage.pending_reclaim_usb_bytes, pack.physical_len());
        assert_eq!(usage.pending_reclaim_usb_bytes, physical_bytes(&roots));
    }
}

#[cfg(test)]
mod inspect_meta_dir_tests {
    use super::*;
    use crate::{PoolEngine, PoolInitOptions};

    fn make_pool(temp: &Path, members: usize) -> PoolManifest {
        let roots: Vec<_> = (0..members)
            .map(|index| temp.join(format!("member-{index}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                pool_name: "Inspected pool".into(),
                meta_dir: Some(temp.join("metadata")),
                payload_mask: false,
                ..PoolInitOptions::default()
            },
        )
        .unwrap()
    }

    fn scrub_test_extent() -> StripeExtent {
        StripeExtent {
            write_gen: 0,
            disk_idx: 0,
            disk_offset: 10,
            stored_len: 4096,
            codec: StoredCodec::Raw,
        }
    }

    fn insert_scrub_test_group(store: &mut MetaStore, mut group: crate::parity::Group, id: u64) {
        group.id = id;
        let tx = store.conn.transaction().unwrap();
        crate::parity::insert(&tx, &group).unwrap();
        tx.commit().unwrap();
    }

    fn assert_cached_usage(meta: &mut MetaStore) -> CachedMetaUsageSummary {
        let expected = meta.recompute_cached_usage_from_scratch().unwrap();
        let actual = meta.cached_meta_usage_summary(meta.stripe_size).unwrap();
        assert_eq!(actual, expected);
        actual
    }

    #[test]
    fn cached_usage_matches_mixed_changes_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let (manifest, _) = super::physical_usage_tests::init(dir.path(), crate::RaidMode::Raid5, 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let stripe = meta.stripe_size;
        let mut file = meta.create("file", NodeKind::File, 0).unwrap();
        assert_eq!(assert_cached_usage(&mut meta), CachedMetaUsageSummary::default());
        file.size = 6 * stripe + 17;
        meta.update_live(file.clone());
        assert_eq!(assert_cached_usage(&mut meta).unpacked_tail_bytes, 0);
        meta.commit_zero_preallocation(&file, 0, 6).unwrap();
        let summary = assert_cached_usage(&mut meta);
        assert_eq!(summary.unpacked_tail_bytes, 17);
        assert_eq!(summary.zero_range_stripes, 6);

        let mut random = 7u64;
        for step in 0..32 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            let key = (file.id, (random >> 32) % 6);
            let extent = if random >> 63 == 0 {
                StripeExtent {
                    disk_offset: (step + 1) * stripe,
                    stored_len: (stripe / 2) as usize,
                    codec: StoredCodec::Zstd,
                    ..scrub_test_extent()
                }
            } else {
                StripeExtent { stored_len: 0, codec: StoredCodec::Zero, ..scrub_test_extent() }
            };
            let groups = if extent.codec == StoredCodec::Zero {
                Vec::new()
            } else {
                vec![crate::parity::Group {
                    id: meta.allocate_parity_group_id().unwrap(),
                    disk: 1,
                    offset: step * (stripe + crate::parity::HEADER_LEN as u64),
                    size: stripe as usize,
                    crc: 0,
                    stripes: vec![(key, extent)],
                }]
            };
            meta.publish_cache(&[], &[], &[], &[(key, extent)], &groups, &[], &[]).unwrap();
            let summary = assert_cached_usage(&mut meta);
            assert_eq!(summary.extent_logical_bytes + summary.zero_range_stripes * stripe, 6 * stripe);
            assert_eq!(summary.parity_bytes, summary.framed_extent_count * (stripe + crate::parity::HEADER_LEN as u64));
        }

        file.size = stripe + 17;
        meta.publish_shrink(file.clone(), Some((1, stripe))).unwrap();
        let summary = assert_cached_usage(&mut meta);
        assert_eq!(summary.extent_logical_bytes + summary.zero_range_stripes * stripe, stripe);
        meta.mark_incompressible(file.id).unwrap();
        assert_eq!(assert_cached_usage(&mut meta).incompressible_files_skipped, 1);
        meta.rename_with_tier("file", "renamed", false, Some(FileTier::HotAuto)).unwrap();
        let summary = assert_cached_usage(&mut meta);
        assert_eq!((summary.hot_files_count, summary.unpacked_tail_bytes), (1, 0));
        meta.demote(&[file.id]).unwrap();
        assert_eq!(assert_cached_usage(&mut meta).unpacked_tail_bytes, 17);

        let before_reopen = assert_cached_usage(&mut meta);
        drop(meta);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        assert_eq!(assert_cached_usage(&mut meta), before_reopen);
        meta.delete("renamed").unwrap();
        assert_eq!(assert_cached_usage(&mut meta), CachedMetaUsageSummary::default());
    }

    #[test]
    fn cached_usage_reuses_sql_aggregates_and_propagates_query_errors() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = make_pool(dir.path(), 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let stripe = meta.stripe_size;
        let mut file = meta.create("file", NodeKind::File, 0).unwrap();
        let rev = meta.usage_rev();
        let summary = assert_cached_usage(&mut meta);
        let hits = meta.usage.get_mut().recompute_hits;
        meta.conn.execute_batch("ALTER TABLE parity_groups RENAME TO unavailable_parity_groups").unwrap();
        for _ in 0..3 {
            assert_eq!(meta.cached_meta_usage_summary(stripe).unwrap(), summary);
            assert_eq!(meta.usage_rev(), rev);
        }
        assert_eq!(meta.usage.get_mut().recompute_hits, hits + 3);

        file.size = 17;
        meta.publish_batch(&[file], &[], &[], &[]).unwrap();
        assert_eq!(meta.cached_meta_usage_summary(stripe).unwrap().unpacked_tail_bytes, 17);
        assert!(meta.recompute_cached_usage_from_scratch().is_err());
        meta.invalidate_sql_usage(UsageSqlChanges { parity: true, ..Default::default() });
        assert!(meta.cached_meta_usage_summary(stripe).is_err());
        assert_eq!(meta.usage.get_mut().cached_parity_bytes, None);
        meta.conn.execute_batch("ALTER TABLE unavailable_parity_groups RENAME TO parity_groups").unwrap();
        assert_cached_usage(&mut meta);
    }

    #[test]
    fn physical_scrub_tables_recreated_at_schema_version_one() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = make_pool(dir.path(), 1);
        let store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        store
            .conn
            .execute_batch(
                "DROP TRIGGER delete_pack_scrub_state;
             DROP TRIGGER delete_parity_scrub_state;
             DROP TABLE pack_scrub_state;
             DROP TABLE parity_scrub_state;",
            )
            .unwrap();
        drop(store);

        let store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        assert_eq!(check_schema_version(&store.conn).unwrap(), 1);
        assert!(store.pack_scrub_state(1).unwrap().is_none());
        assert!(store.parity_scrub_state(1).unwrap().is_none());
    }

    #[test]
    fn parity_scrub_state_rechecks_offsets_stripes_failures_and_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = make_pool(dir.path(), 1);
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let file = store.create("striped", NodeKind::File, 0).unwrap();
        let extent = scrub_test_extent();
        let mut group = crate::parity::Group {
            id: 1,
            disk: 0,
            offset: 100,
            size: 4096,
            crc: 123,
            stripes: vec![((file.id, 1), extent), ((file.id, 0), extent)],
        };
        insert_scrub_test_group(&mut store, group.clone(), 1);
        let sig = parity_physical_signature(&group);
        store
            .record_parity_scrub_outcome(1, &sig, 100, false)
            .unwrap();
        assert!(store
            .should_skip_incremental_parity(&group, 109, Some(10))
            .unwrap());
        assert!(!store
            .should_skip_incremental_parity(&group, 110, Some(10))
            .unwrap());
        group.offset += 1;
        assert_ne!(parity_physical_signature(&group), sig);
        assert!(!store
            .should_skip_incremental_parity(&group, 109, None)
            .unwrap());
        let old_sig = parity_physical_signature(&group);
        group.stripes[0].1.disk_offset += 10;
        let moved_sig = parity_physical_signature(&group);
        assert_ne!(moved_sig, old_sig);
        group.stripes.reverse();
        assert_ne!(parity_physical_signature(&group), moved_sig);
        let changed_sig = parity_physical_signature(&group);

        store
            .record_parity_scrub_outcome(1, &changed_sig, 110, true)
            .unwrap();
        store
            .record_parity_scrub_outcome(1, &changed_sig, 111, true)
            .unwrap();
        let state = store.parity_scrub_state(1).unwrap().unwrap();
        assert_eq!(state.last_verified_sig, sig);
        assert_eq!(state.last_verified_at_ns, 100);
        assert!(state.unresolved);
        store
            .record_parity_scrub_outcome(1, &changed_sig, 112, false)
            .unwrap();
        assert!(store
            .should_skip_incremental_parity(&group, 112, None)
            .unwrap());
        store.delete_parity_scrub_state(1).unwrap();
        assert!(store.parity_scrub_state(1).unwrap().is_none());
        store
            .record_parity_scrub_outcome(1, &changed_sig, 112, false)
            .unwrap();
        let tx = store.conn.transaction().unwrap();
        crate::parity::prune(&tx, file.id).unwrap();
        tx.commit().unwrap();
        store
            .record_parity_scrub_outcome(1, &changed_sig, 113, false)
            .unwrap();
        assert!(store.parity_scrub_state(1).unwrap().is_none());
    }

    #[test]
    fn parity_scrub_pages_preserve_group_and_stripe_order() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = make_pool(dir.path(), 1);
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let file = store.create("striped", NodeKind::File, 0).unwrap();
        let group = crate::parity::Group {
            id: 0,
            disk: 0,
            offset: 100,
            size: 4096,
            crc: 123,
            stripes: vec![
                ((file.id, 1), scrub_test_extent()),
                ((file.id, 0), scrub_test_extent()),
            ],
        };
        for id in [8, 2, 5] {
            insert_scrub_test_group(&mut store, group.clone(), id);
        }
        let bounds = store.scrub_page_bounds().unwrap();
        insert_scrub_test_group(&mut store, group.clone(), 11);

        let mut after = 0;
        let mut ids = Vec::new();
        loop {
            let page = store.next_scrub_parity_page(&bounds, after, 2).unwrap();
            let Some(last) = page.last() else { break };
            assert!(last.id > after);
            after = last.id;
            for item in page {
                assert_eq!(item.stripes, group.stripes);
                ids.push(item.id);
            }
        }
        assert_eq!(ids, [2, 5, 8]);
        assert!(store.scrub_parity_groups_page(0, 0).unwrap().is_empty());
        assert_eq!(store.scrub_parity_groups_page(8, 2).unwrap()[0].id, 11);
    }

    #[test]
    fn stripe_scrub_pages_traverse_keys_and_advance_past_changed_files() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = make_pool(dir.path(), 1);
        let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let first = store.create("first", NodeKind::File, 0).unwrap().id;
        let second = store.create("second", NodeKind::File, 0).unwrap().id;
        let extent = scrub_test_extent();
        let expected = [
            ((first, 0), extent),
            ((first, 2), extent),
            ((second, 1), extent),
        ];
        store.publish_batch(&[], &[], &[], &expected).unwrap();
        let mut raw = Vec::new();
        let mut after = None;
        loop {
            let page = store.scrub_stripes_page(after, 2).unwrap();
            let Some(&(last, _)) = page.last() else { break };
            after = Some(last);
            raw.extend(page);
        }
        assert_eq!(raw, expected);
        assert!(store.scrub_stripes_page(None, 0).unwrap().is_empty());

        let bounds = store.scrub_page_bounds().unwrap();
        let third = store.create("third", NodeKind::File, 0).unwrap().id;
        let changed = StripeExtent {
            disk_offset: 100,
            ..extent
        };
        store
            .publish_batch(
                &[],
                &[],
                &[],
                &[((first, 0), changed), ((third, 0), extent)],
            )
            .unwrap();
        let changed_page = store.next_scrub_stripes_page(&bounds, None, 2).unwrap();
        assert!(changed_page.stripes.is_empty());
        assert_eq!(changed_page.next_after, Some((first, 2)));
        let eligible = store
            .next_scrub_stripes_page(&bounds, changed_page.next_after, 2)
            .unwrap();
        assert_eq!(eligible.stripes, [((second, 1), extent)]);
        let end = store
            .next_scrub_stripes_page(&bounds, eligible.next_after, 2)
            .unwrap();
        assert!(end.stripes.is_empty());
        assert_eq!(end.next_after, None);
    }

    #[test]
    fn shared_directory_listing_reuses_large_sorted_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let dir = meta.create("large", NodeKind::Directory, 0).unwrap();
        meta.set_defer_meta_commits(true).unwrap();
        for index in (0..99_999).rev() {
            meta.create(&format!("large/file-{index:06}"), NodeKind::File, 0)
                .unwrap();
        }
        meta.create("large/Zone", NodeKind::File, 0).unwrap();
        meta.create("large/apple", NodeKind::File, 0).unwrap();
        meta.flush_deferred().unwrap();

        let listing = meta.list_dir_shared_by_id(dir.id).unwrap();
        let repeated = meta.list_dir_shared_by_id(dir.id).unwrap();
        assert!(Arc::ptr_eq(&listing, &repeated));
        assert_eq!(listing.len(), 100_001);
        assert_eq!(listing[0].name, "Zone");
        assert!(listing.windows(2).all(|pair| pair[0].name < pair[1].name));
    }

    #[test]
    fn shared_directory_listing_tracks_child_creation_rename_and_removal() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let left = meta.create("left", NodeKind::Directory, 0).unwrap();
        let right = meta.create("right", NodeKind::Directory, 0).unwrap();
        let empty = meta.list_dir_shared_by_id(left.id).unwrap();
        let right_listing = meta.list_dir_shared_by_id(right.id).unwrap();

        let file = meta.create("left/file", NodeKind::File, 0).unwrap();
        let created = meta.list_dir_shared_by_id(left.id).unwrap();
        assert!(!Arc::ptr_eq(&empty, &created));
        assert_eq!(&*created, std::slice::from_ref(&file));
        assert!(Arc::ptr_eq(
            &right_listing,
            &meta.list_dir_shared_by_id(right.id).unwrap()
        ));

        meta.rename("left/file", "left/File", false).unwrap();
        let renamed = meta.list_dir_shared_by_id(left.id).unwrap();
        assert!(!Arc::ptr_eq(&created, &renamed));
        assert_eq!(renamed[0].name, "File");
        assert_eq!(created[0].name, "file");

        let target = meta.create("right/target", NodeKind::File, 0).unwrap();
        let before_replace = meta.list_dir_shared_by_id(right.id).unwrap();
        assert_eq!(
            meta.rename("left/File", "right/target", true).unwrap(),
            Some(target)
        );
        let moved_from = meta.list_dir_shared_by_id(left.id).unwrap();
        let moved_to = meta.list_dir_shared_by_id(right.id).unwrap();
        assert!(!Arc::ptr_eq(&renamed, &moved_from));
        assert!(moved_from.is_empty());
        assert!(!Arc::ptr_eq(&before_replace, &moved_to));
        assert_eq!(moved_to.len(), 1);
        assert_eq!(moved_to[0].id, file.id);
        assert_eq!(moved_to[0].name, "target");
        assert_eq!(moved_to[0].parent_id, right.id);

        meta.delete("right/target").unwrap();
        let deleted = meta.list_dir_shared_by_id(right.id).unwrap();
        assert!(!Arc::ptr_eq(&moved_to, &deleted));
        assert!(deleted.is_empty());

        let root_listing = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        meta.rename("right", "renamed", false).unwrap();
        let renamed_dir = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&root_listing, &renamed_dir));
        assert_eq!(renamed_dir[1].name, "renamed");
        meta.delete("renamed").unwrap();
        let deleted_dir = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&renamed_dir, &deleted_dir));
        assert_eq!(&*deleted_dir, &[left]);
        assert!(meta
            .dir_listing_cache
            .get_mut()
            .unwrap()
            .listings
            .peek(&right.id)
            .is_none());
    }

    #[test]
    fn shared_directory_listing_tracks_live_and_committed_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let mut file = meta
            .create_with_tier("file", NodeKind::File, 0, FileTier::HotAuto)
            .unwrap();
        let initial = meta.list_dir_shared_by_id(ROOT_ID).unwrap();

        meta.set_defer_meta_commits(true).unwrap();
        file = meta
            .set_times_and_attrs(file.id, Some(0x02), Some(10), Some(20), Some(30))
            .unwrap();
        let attrs = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&initial, &attrs));
        assert_eq!(&*attrs, std::slice::from_ref(&file));
        assert_eq!(
            (
                attrs[0].attributes,
                attrs[0].created_ns,
                attrs[0].modified_ns,
                attrs[0].accessed_ns,
            ),
            (0x02, 10, 20, 30)
        );
        assert!(meta.flush_deferred().unwrap());
        assert!(Arc::ptr_eq(
            &attrs,
            &meta.list_dir_shared_by_id(ROOT_ID).unwrap()
        ));

        file.size = meta.stripe_size;
        file.modified_ns = 40;
        meta.update_live(file.clone());
        let live = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&attrs, &live));
        assert_eq!(&*live, std::slice::from_ref(&file));

        file.size += meta.stripe_size;
        file.modified_ns = 50;
        meta.commit_zero_preallocation(&file, 0, 2).unwrap();
        let preallocated = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&live, &preallocated));
        assert_eq!(&*preallocated, std::slice::from_ref(&file));

        meta.demote(&[file.id]).unwrap();
        let demoted = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&preallocated, &demoted));
        assert_eq!(demoted[0].tier, FileTier::Normal);
        meta.mark_incompressible(file.id).unwrap();
        let marked = meta.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&demoted, &marked));
        assert!(marked[0].incompressible);

        drop(meta);
        let reopened = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let reloaded = reopened.list_dir_shared_by_id(ROOT_ID).unwrap();
        assert!(!Arc::ptr_eq(&marked, &reloaded));
        assert_eq!(marked, reloaded);
    }

    #[test]
    fn shared_directory_listing_matches_existing_errors() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let file = meta.create("file", NodeKind::File, 0).unwrap();
        assert!(matches!(
            meta.list_dir_shared_by_id(u64::MAX),
            Err(PoolError::NotFound)
        ));
        assert!(matches!(
            meta.list_dir_by_id(u64::MAX),
            Err(PoolError::NotFound)
        ));
        assert!(matches!(
            meta.list_dir_shared_by_id(file.id),
            Err(PoolError::NotADirectory)
        ));
        assert!(matches!(
            meta.list_dir_by_id(file.id),
            Err(PoolError::NotADirectory)
        ));
    }

    #[test]
    fn dense_stripe_publication_never_writes_zero_ranges() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let mut file = meta.create("dense", NodeKind::File, 0).unwrap();
        let stripe = meta.stripe_size;
        for idx in 0..256 {
            file.size += stripe;
            let raw = StripeExtent {
                write_gen: 0,
                disk_idx: 0,
                disk_offset: idx * stripe,
                stored_len: stripe as usize,
                codec: StoredCodec::Raw,
            };
            let before = meta.conn.total_changes();
            meta.publish_batch(&[file.clone()], &[], &[], &[((file.id, idx), raw)])
                .unwrap();
            // Size, write generation, stripe_map and meta_state each change one row.
            assert_eq!(meta.conn.total_changes() - before, 4);
            assert!(meta.zero_ranges_for_file(file.id).is_empty());
        }
        assert_eq!(meta.extents(file.id).count(), 256);
        assert!(read_zero_ranges(&meta.conn, file.id).unwrap().is_empty());
    }

    #[test]
    fn zero_range_diff_writes_only_added_removed_or_resized_rows() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE nodes (id INTEGER PRIMARY KEY);
             INSERT INTO nodes VALUES (1);",
        )
        .unwrap();
        conn.execute_batch(ZERO_RANGE_SCHEMA).unwrap();
        let old: Vec<_> = (0..128).map(|idx| (4 * idx, 3)).collect();
        let mut new = old.clone();
        new[3].1 = 1;
        new.insert(4, (14, 1));
        new.remove(20);
        let tx = conn.transaction().unwrap();
        apply_zero_ranges_diff(&tx, 1, &[], &old).unwrap();
        let before = tx.total_changes();
        apply_zero_ranges_diff(&tx, 1, &old, &new).unwrap();
        assert_eq!(tx.total_changes() - before, 3);
        assert_eq!(read_zero_ranges(&tx, 1).unwrap(), new);
        let before = tx.total_changes();
        apply_zero_ranges_diff(&tx, 1, &new, &new).unwrap();
        assert_eq!(tx.total_changes(), before);
        tx.commit().unwrap();
    }

    #[test]
    fn legacy_zero_ranges_survive_noop_and_failed_publications() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 1);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let mut file = meta.create("legacy", NodeKind::File, 0).unwrap();
        file.size = 5 * meta.stripe_size;
        meta.commit_zero_preallocation(&file, 0, 2).unwrap();
        meta.conn
            .execute(
                "INSERT INTO stripe_map (file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec) VALUES (?1, 2, 0, 0, 0, ?2)",
                params![file.id, StoredCodec::Zero as u8],
            )
            .unwrap();
        drop(meta);

        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let key = (file.id, 2);
        let zero = meta.extent(key).unwrap();
        let summary = assert_cached_usage(&mut meta);
        assert_eq!((summary.zero_extent_count, summary.zero_range_stripes), (1, 2));
        assert_eq!(zero.codec, StoredCodec::Zero);
        assert_eq!(meta.zero_ranges_for_file(file.id), [(0, 3)]);
        let before = meta.conn.total_changes();
        meta.publish_batch(&[], &[], &[], &[(key, zero)]).unwrap();
        assert_eq!(meta.conn.total_changes() - before, 2);
        assert_eq!(meta.extents(file.id).count(), 1);
        assert_eq!(read_zero_ranges(&meta.conn, file.id).unwrap(), [(0, 2)]);

        meta.conn
            .execute_batch(
                "CREATE TRIGGER reject_zero_update BEFORE UPDATE ON zero_ranges
             BEGIN SELECT RAISE(ABORT, 'zero update rejected'); END;",
            )
            .unwrap();
        let usage_rev = meta.usage_rev();
        assert!(meta.commit_zero_preallocation(&file, 3, 1).is_err());
        assert_eq!(meta.usage_rev(), usage_rev);
        assert_eq!(assert_cached_usage(&mut meta), summary);
        assert_eq!(meta.zero_ranges_for_file(file.id), [(0, 3)]);
        assert_eq!(meta.extents(file.id).count(), 1);
        assert_eq!(read_zero_ranges(&meta.conn, file.id).unwrap(), [(0, 2)]);
        meta.conn
            .execute_batch("DROP TRIGGER reject_zero_update")
            .unwrap();

        meta.commit_zero_preallocation(&file, 3, 1).unwrap();
        let summary = assert_cached_usage(&mut meta);
        assert_eq!((summary.zero_extent_count, summary.zero_range_stripes), (0, 4));
        assert_eq!(meta.zero_ranges_for_file(file.id), [(0, 4)]);
        assert_eq!(read_zero_ranges(&meta.conn, file.id).unwrap(), [(0, 4)]);
        assert_eq!(meta.extents(file.id).count(), 0);
        assert_eq!(meta.extent(key).unwrap().codec, StoredCodec::Zero);
    }

    #[test]
    fn wal_sync_restores_normal_even_with_a_reader_or_an_action_error() {
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 2);
        let mut meta = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
        let synchronous = |meta: &MetaStore| {
            meta.conn
                .pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
                .unwrap()
        };
        assert_eq!(synchronous(&meta), 1);
        let reader = Connection::open(manifest.meta_dir.join(DB_NAME)).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let before: i64 = reader
            .query_row("SELECT generation FROM meta_state", [], |row| row.get(0))
            .unwrap();
        meta.create("file", NodeKind::File, 0).unwrap();
        let created = meta.generation();
        meta.flush_wal().unwrap();
        assert!(meta.generation() > created);
        assert_eq!(synchronous(&meta), 1);
        let pinned: i64 = reader
            .query_row("SELECT generation FROM meta_state", [], |row| row.get(0))
            .unwrap();
        assert_eq!(pinned, before);

        let result = meta.with_full_sync(|meta| {
            assert_eq!(synchronous(meta), 2);
            Err::<(), _>(PoolError::NotFound)
        });
        assert!(matches!(result, Err(PoolError::NotFound)));
        assert_eq!(synchronous(&meta), 1);

        meta.durable_maintenance().unwrap();
        meta.flush_wal().unwrap();
        assert_eq!(synchronous(&meta), 2);
    }

    #[test]
    fn inspect_meta_dir_reads_identity_and_members_without_changing_existing_db() {
        // Existing metadata is inspected for recovery/re-registration. Inspection must not
        // migrate or otherwise rewrite the metadata database.
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 3);
        let db_path = manifest.meta_dir.join(DB_NAME);
        let before = fs::read(&db_path).unwrap();

        let inspected = inspect_meta_dir(&manifest.meta_dir).unwrap();

        assert_eq!(inspected.pool_id, manifest.pool_id);
        assert_eq!(inspected.pool_name, "Inspected pool");
        assert_eq!(inspected.raid_mode, Some(manifest.raid_mode));
        assert_eq!(inspected.expected_member_ids, vec![0, 1, 2]);
        assert_eq!(fs::read(db_path).unwrap(), before);
    }

    #[test]
    fn inspect_meta_dir_keeps_members_when_manifest_settings_cannot_be_parsed() {
        // Damaged settings can hide the display name and RAID mode; pool identity and member
        // IDs still come from their independent metadata columns.
        let temp = tempfile::tempdir().unwrap();
        let manifest = make_pool(temp.path(), 2);
        let db_path = manifest.meta_dir.join(DB_NAME);
        let conn = Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE meta_state SET settings = ?1 WHERE id = 1",
            ["not a manifest"],
        )
        .unwrap();
        drop(conn);

        let inspected = inspect_meta_dir(&manifest.meta_dir).unwrap();

        assert_eq!(inspected.pool_id, manifest.pool_id);
        assert_eq!(inspected.pool_name, "");
        assert_eq!(inspected.raid_mode, None);
        assert_eq!(inspected.expected_member_ids, vec![0, 1]);
    }
}
