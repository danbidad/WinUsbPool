use super::*;
use crate::meta::{
    pack_physical_signature, parity_physical_signature, ScrubPageBounds, ScrubStripePage,
    SmallPackRecord,
};
use crate::pack;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ScrubMode {
    #[default]
    Full,
    Incremental,
}

#[derive(Clone, Debug)]
pub struct ScrubOptions {
    pub repair: bool,
    pub include_local_cache: bool,
    pub mode: ScrubMode,
    pub stale_after: Option<Duration>,
    pub full_scrub_interval: Option<Duration>,
    pub resume: bool,
    pub batch_size: usize,
}

impl Default for ScrubOptions {
    fn default() -> Self {
        Self {
            repair: true,
            include_local_cache: false,
            mode: ScrubMode::Full,
            stale_after: None,
            full_scrub_interval: None,
            resume: false,
            batch_size: 64,
        }
    }
}

#[derive(Debug, Default, Clone, Eq, PartialEq, serde::Serialize)]
pub struct ScrubReport {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub v5: Option<crate::commit_v5::VerificationReport>,
    pub stripes_checked: u64,
    pub stripes_corrupt: u64,
    pub stripes_repaired: u64,
    pub packs_checked: u64,
    pub packs_corrupt: u64,
    pub packs_repaired: u64,
    pub parity_checked: u64,
    pub parity_corrupt: u64,
    pub parity_repaired: u64,
    pub parity_degraded: u64,
    pub local_stage_checked: u64,
    pub local_tail_checked: u64,
    pub local_corrupt: u64,
    pub local_unverified: u64,
    pub local_corrupt_files: Vec<u64>,
    pub errors: Vec<String>,
    pub mode: ScrubMode,
    pub promoted_to_full: bool,
    pub resumed: bool,
    pub cancelled: bool,
    pub checkpoint_saved: bool,
    pub skipped_unchanged_stripes: u64,
    pub skipped_unchanged_packs: u64,
    pub skipped_unchanged_parity_groups: u64,
    pub previous_unresolved_errors: u64,
    pub new_errors: u64,
}

impl LegacyPoolEngine {
    /// Verify the on-member data and repair single-copy damage when redundancy permits.
    pub fn scrub(&self) -> Result<ScrubReport> {
        self.scrub_with_repair(true)
    }

    /// Verify committed on-member data, optionally repairing damaged copies.
    pub fn scrub_with_repair(&self, repair: bool) -> Result<ScrubReport> {
        self.scrub_cancellable(
            ScrubOptions {
                repair,
                ..ScrubOptions::default()
            },
            &AtomicBool::new(false),
        )
    }

    /// Scrub in bounded batches and save completed progress when cancelled.
    pub fn scrub_cancellable(
        &self,
        options: ScrubOptions,
        cancel: &AtomicBool,
    ) -> Result<ScrubReport> {
        let shared = &self.shared;
        if options.repair && shared.read_only {
            shared.ensure_writable()?;
        }
        let _scrub = shared.scrub.lock().unwrap();
        let mut scan = shared.scrub_snapshot(&options, cancel)?;
        shared.run_scrub(&mut scan, options.batch_size.max(1), cancel)?;
        let mut local = ScrubReport::default();
        if options.include_local_cache && !scan.checkpoint.report.cancelled {
            shared.scrub_local_cache(cancel, &mut local)?;
            scan.checkpoint.report.cancelled = local.cancelled;
        }
        shared.store_scrub_progress(&mut scan, true)?;
        // Local cache contents are sampled again on resume and have no durable
        // scrub cursor. Keep those counts out of the on-member checkpoint.
        let mut report = scan.checkpoint.report;
        report.local_stage_checked = local.local_stage_checked;
        report.local_tail_checked = local.local_tail_checked;
        report.local_corrupt = local.local_corrupt;
        report.local_unverified = local.local_unverified;
        report.local_corrupt_files = local.local_corrupt_files;
        report.new_errors += local.new_errors;
        report.errors.extend(local.errors);
        Ok(report)
    }
}

const SCRUB_MAX_WORKERS: usize = 8;

#[derive(Ord, PartialOrd, Eq, PartialEq)]
pub(super) enum ScrubLane {
    Hub(u32),
    Member(usize),
}

pub(super) fn scrub_lane(hubs: &BTreeMap<u32, u32>, disk: usize) -> ScrubLane {
    match hubs.get(&(disk as u32)) {
        Some(&hub) => ScrubLane::Hub(hub),
        None => ScrubLane::Member(disk),
    }
}

enum ScrubRead {
    Stripe(StripeKey, StripeExtent),
    Parity(Group),
    Operand(StripeKey, StripeExtent, Vec<u64>),
}

type ScrubQueues = BTreeMap<ScrubLane, Vec<ScrubRead>>;
type ActiveOperands = BTreeMap<u64, Vec<(StripeKey, StripeExtent)>>;

struct ScrubSnapshot {
    checkpoint: ScrubCheckpoint,
    hubs: BTreeMap<u32, u32>,
    bounds: ScrubPageBounds,
    last_lost_file: u64,
    files: BTreeMap<u64, ScrubFile>,
    skipped_files: BTreeSet<u64>,
    completed_files: BTreeMap<u64, FileScrubProgress>,
}

struct ScrubFile {
    progress: FileScrubProgress,
    last_stripe: Option<u64>,
    lost: Vec<(u64, u64)>,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
struct FileScrubProgress {
    write_gen: i64,
    previously_unresolved: bool,
    unresolved_errors: u64,
}

impl FileScrubProgress {
    fn record_error(&mut self, report: &mut ScrubReport, error: String) {
        self.unresolved_errors += 1;
        report.record_error(self.previously_unresolved, error);
    }
}

impl ScrubReport {
    fn record_error(&mut self, previously_unresolved: bool, error: String) {
        if previously_unresolved {
            self.previous_unresolved_errors += 1;
        } else {
            self.new_errors += 1;
        }
        self.errors.push(error);
    }
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
struct PhysicalScrubBounds {
    pack: u64,
    parity: u64,
}

#[derive(Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct ScrubPageProgress {
    started_wall_ns: Option<i64>,
    stripe_generation: Option<i64>,
    // A resumed run rechecks files changed behind the stripe cursor. File
    // verification records and this frontier prevent double counting.
    stripe_frontier: StripeKey,
    rewind_stripes: bool,
    lost_file: u64,
    physical: Option<PhysicalScrubBounds>,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
struct ScrubRunMode {
    mode: ScrubMode,
    promoted_to_full: bool,
    repair: bool,
    stale_after: Option<Duration>,
}

// Keep checkpoint additions in the existing JSON column. Older checkpoints
// contain only the flattened run mode.
#[derive(serde::Serialize, serde::Deserialize)]
struct ScrubCheckpointData {
    #[serde(flatten)]
    mode: ScrubRunMode,
    #[serde(default)]
    previous_unresolved_errors: u64,
    #[serde(default)]
    new_errors: u64,
    #[serde(default)]
    partial_file: Option<FileScrubProgress>,
    #[serde(default)]
    pages: ScrubPageProgress,
    #[serde(default)]
    skipped_unchanged_stripes: u64,
    #[serde(default)]
    skipped_unchanged_packs: u64,
    #[serde(default)]
    skipped_unchanged_parity_groups: u64,
    #[serde(default)]
    parity_degraded: u64,
}

struct ScrubCheckpoint {
    pool_id: String,
    member_ids: String,
    mode: ScrubRunMode,
    started_gen: i64,
    started_ns: i64,
    stripe: StripeKey,
    parity: u64,
    pack: u64,
    partial_file: Option<FileScrubProgress>,
    pages: ScrubPageProgress,
    report: ScrubReport,
}

impl ScrubCheckpoint {
    fn incremental(&self) -> bool {
        self.mode.mode == ScrubMode::Incremental
    }

    fn started_wall_ns(&self) -> i64 {
        self.pages.started_wall_ns.unwrap_or(self.started_ns)
    }

    fn stale_after_ns(&self) -> Option<i64> {
        self.mode
            .stale_after
            .map(|interval| i64::try_from(interval.as_nanos()).unwrap_or(i64::MAX))
    }

    fn advance_stripe(&mut self, key: StripeKey, partial: Option<FileScrubProgress>) {
        self.stripe = key;
        self.partial_file = partial;
        self.pages.stripe_frontier = self.pages.stripe_frontier.max(key);
    }

    fn load(meta: &MetaStore) -> Result<Option<Self>> {
        let row = meta
            .conn
            .query_row(
                "SELECT pool_id, member_ids, mode, started_gen, started_ns,
                    last_completed_file_id, last_completed_stripe_idx, last_completed_parity_id,
                    last_completed_pack_id, stripes_checked, stripes_corrupt, stripes_repaired,
                    parity_checked, parity_corrupt, parity_repaired, packs_checked, packs_corrupt,
                    packs_repaired FROM scrub_checkpoint WHERE id = 1",
                [],
                |row| {
                    let data: String = row.get(2)?;
                    let data: ScrubCheckpointData =
                        serde_json::from_str(&data).map_err(|error| {
                            rusqlite::Error::FromSqlConversionFailure(
                                2,
                                rusqlite::types::Type::Text,
                                Box::new(error),
                            )
                        })?;
                    Ok(Self {
                        pool_id: row.get(0)?,
                        member_ids: row.get(1)?,
                        mode: data.mode,
                        started_gen: row.get(3)?,
                        started_ns: row.get(4)?,
                        stripe: (row.get(5)?, row.get(6)?),
                        parity: row.get(7)?,
                        pack: row.get(8)?,
                        partial_file: data.partial_file,
                        pages: data.pages,
                        report: ScrubReport {
                            stripes_checked: row.get(9)?,
                            stripes_corrupt: row.get(10)?,
                            stripes_repaired: row.get(11)?,
                            parity_checked: row.get(12)?,
                            parity_corrupt: row.get(13)?,
                            parity_repaired: row.get(14)?,
                            parity_degraded: data.parity_degraded,
                            packs_checked: row.get(15)?,
                            packs_corrupt: row.get(16)?,
                            packs_repaired: row.get(17)?,
                            mode: data.mode.mode,
                            promoted_to_full: data.mode.promoted_to_full,
                            previous_unresolved_errors: data.previous_unresolved_errors,
                            new_errors: data.new_errors,
                            skipped_unchanged_stripes: data.skipped_unchanged_stripes,
                            skipped_unchanged_packs: data.skipped_unchanged_packs,
                            skipped_unchanged_parity_groups: data.skipped_unchanged_parity_groups,
                            resumed: true,
                            ..ScrubReport::default()
                        },
                    })
                },
            )
            .optional()?;
        Ok(row.map(|mut checkpoint| {
            let report = &mut checkpoint.report;
            if report.stripes_corrupt > report.stripes_repaired
                || report.parity_corrupt > report.parity_repaired
                || report.packs_corrupt > report.packs_repaired
            {
                report
                    .errors
                    .push("earlier scrub batches reported unrecovered corruption".into());
            }
            checkpoint
        }))
    }

    fn save(&self, tx: &rusqlite::Transaction<'_>) -> Result<()> {
        let report = &self.report;
        tx.execute(
            "INSERT OR REPLACE INTO scrub_checkpoint VALUES (
                1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18
            )",
            params![
                self.pool_id,
                self.member_ids,
                serde_json::to_string(&ScrubCheckpointData {
                    mode: self.mode,
                    previous_unresolved_errors: report.previous_unresolved_errors,
                    new_errors: report.new_errors,
                    partial_file: self.partial_file,
                    pages: self.pages,
                    skipped_unchanged_stripes: report.skipped_unchanged_stripes,
                    skipped_unchanged_packs: report.skipped_unchanged_packs,
                    skipped_unchanged_parity_groups: report.skipped_unchanged_parity_groups,
                    parity_degraded: report.parity_degraded,
                })?,
                self.started_gen,
                self.started_ns,
                self.stripe.0,
                self.stripe.1,
                self.parity,
                self.pack,
                report.stripes_checked,
                report.stripes_corrupt,
                report.stripes_repaired,
                report.parity_checked,
                report.parity_corrupt,
                report.parity_repaired,
                report.packs_checked,
                report.packs_corrupt,
                report.packs_repaired,
            ],
        )?;
        Ok(())
    }
}

enum ScrubFinding {
    Retry(StripeKey, StripeExtent),
    Stripe(StripeKey, StripeExtent, PoolError),
    Parity(Group, PoolError),
    Operand(Vec<u64>, String),
}

enum ParityFailure {
    Frame(PoolError),
    Operand(String),
}

#[derive(Clone, Copy)]
enum LocalCacheItem {
    Stage(StripeKey),
    Tail(u64),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalCacheRecord {
    Stage { write_gen: u64, crc: Option<u32> },
    Clean { source: StripeExtent, write_gen: u64, crc: u32 },
    Tail { size: u64, meta: Option<LocalTailMeta> },
}

impl LocalCacheItem {
    fn file(self) -> u64 {
        match self {
            Self::Stage((id, _)) | Self::Tail(id) => id,
        }
    }

    fn record(self, state: &State, stripe: u64) -> Result<Option<LocalCacheRecord>> {
        Ok(match self {
            Self::Stage(key) => {
                if let Some(dirty) = state.dirty.get(&key) {
                    (dirty.location == DirtyLocation::Stage).then_some(LocalCacheRecord::Stage {
                        write_gen: dirty.write_gen,
                        crc: dirty.crc32,
                    })
                } else {
                    state.clean_cache.peek(&key).map(|clean| LocalCacheRecord::Clean {
                        source: clean.source,
                        write_gen: clean.write_gen,
                        crc: clean.crc32,
                    })
                }
            }
            Self::Tail(id) => {
                let Ok(entry) = state.meta().entry(id) else {
                    return Ok(None);
                };
                (entry.kind == NodeKind::File
                    && entry.tier == FileTier::Normal
                    && !entry.size.is_multiple_of(stripe)
                    && state.meta().get_small_pack_entry(id)?.is_none())
                    .then_some(LocalCacheRecord::Tail {
                        size: entry.size,
                        meta: state.meta().local_tail(id),
                    })
            }
        })
    }
}

impl std::fmt::Display for ParityFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Frame(error) => error.fmt(f),
            Self::Operand(error) => f.write_str(error),
        }
    }
}

fn elapsed_scrub_time(now: i64, then: i64, interval: Duration) -> bool {
    now.saturating_sub(then).max(0) as u128 >= interval.as_nanos()
}

fn scrub_file_write_gen(state: &State, id: u64) -> Result<i64> {
    Ok(state.meta().conn.query_row(
        "SELECT last_write_gen FROM nodes WHERE id = ?1",
        [id],
        |row| row.get(0),
    )?)
}

impl Shared {
    fn scrub_local_cache(&self, cancel: &AtomicBool, report: &mut ScrubReport) -> Result<()> {
        use tail::TailVerifyOutcome;

        let (stage_keys, tails) = {
            let state = self.lock_open()?;
            let stage_keys: BTreeSet<_> = state.dirty.iter()
                .filter_map(|(&key, dirty)| (dirty.location == DirtyLocation::Stage).then_some(key))
                .chain(state.clean_keys.iter().copied())
                .collect();
            let mut query = state.meta().conn.prepare(
                "SELECT id FROM nodes WHERE kind = 0 AND tier = 0 AND size % ?1 <> 0
                 AND NOT EXISTS (SELECT 1 FROM small_pack_entries WHERE file_id = nodes.id)",
            )?;
            let tails = query.query_map([self.stripe()], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            (stage_keys, tails)
        };
        let mut store = StageStore::read_only(self.meta_dir.clone(), self.payload_mask);
        let stripe = self.stripe() as usize;
        let mut buffer = vec![0; stripe];
        let mut corrupt_files = BTreeSet::new();
        for item in stage_keys.into_iter().map(LocalCacheItem::Stage)
            .chain(tails.into_iter().map(LocalCacheItem::Tail))
        {
            let id = item.file();
            let mut outcome = None;
            let mut present = false;
            for _ in 0..=2 {
                if cancel.load(Ordering::Acquire) {
                    report.cancelled = true;
                    break;
                }
                let (record, epoch, mutating) = {
                    let state = self.lock_open()?;
                    (item.record(&state, self.stripe())?, state.data_epoch(id),
                     state.is_file_mutating(id))
                };
                present = record.is_some();
                let Some(record) = record else { break };
                if mutating {
                    thread::yield_now();
                    continue;
                }
                // A concurrent reclaim can unlink and later recreate a stage file.
                store.close();
                let checked = match (item, record) {
                    (LocalCacheItem::Stage((_, idx)), LocalCacheRecord::Stage { crc, .. }) => {
                        match crc {
                            Some(crc) => store.read_verified(
                                &self.pool_id, id, idx, stripe, crc, &mut buffer,
                            ).map(|ok| if ok { None } else { Some("CRC32 mismatch".into()) }),
                            None => store.read(id, idx * self.stripe(), &mut buffer).map(|()| None),
                        }.map(|error| (crc.is_none(), error))
                            .unwrap_or_else(|error| (false, Some(error.to_string())))
                    }
                    (LocalCacheItem::Stage(key), LocalCacheRecord::Clean { source, write_gen, crc }) => {
                        let clean = CleanStageEntry { source, write_gen, crc32: crc };
                        match store.read_clean_slice(&self.pool_id, key, stripe, clean, 0, &mut buffer) {
                            Ok(true) => (false, None),
                            Ok(false) => (false, Some("CRC32 mismatch".into())),
                            Err(error) => (false, Some(error.to_string())),
                        }
                    }
                    (LocalCacheItem::Tail(_), LocalCacheRecord::Tail { size, meta }) => {
                        let len = size % self.stripe();
                        match tail::verify_local_tail(
                            &self.meta_dir, self.payload_mask.as_ref(), &self.pool_id,
                            id, size - len, len as usize, meta, &mut tail::TailReadBytes::default(),
                        ) {
                            TailVerifyOutcome::Valid(_) => (false, None),
                            TailVerifyOutcome::UnverifiedLegacy(_) => (true, None),
                            TailVerifyOutcome::Corrupt(error) => (false, Some(error)),
                            TailVerifyOutcome::IoError(error) => (false, Some(error.to_string())),
                        }
                    }
                    _ => unreachable!(),
                };
                let state = self.lock_open()?;
                let current = item.record(&state, self.stripe())?;
                present = current.is_some();
                if current == Some(record) && state.data_epoch(id) == epoch
                    && !state.is_file_mutating(id)
                {
                    outcome = Some(checked);
                    break;
                }
            }
            if report.cancelled {
                break;
            }
            if !present {
                continue;
            }
            let label = match item {
                LocalCacheItem::Stage((_, idx)) => {
                    report.local_stage_checked += 1;
                    format!("stage stripe {idx}")
                }
                LocalCacheItem::Tail(_) => {
                    report.local_tail_checked += 1;
                    "tail".into()
                }
            };
            let (unverified, error) = outcome.unwrap_or((true, None));
            report.local_unverified += u64::from(unverified);
            if let Some(error) = error {
                report.local_corrupt += 1;
                corrupt_files.insert(id);
                report.record_error(false, format!("local SSD {label} for file {id}: {error}"));
            }
        }
        report.local_corrupt_files = corrupt_files.into_iter().collect();
        Ok(())
    }

    pub(super) fn lock_scrub_repair(&self) -> Result<MutexGuard<'_, State>> {
        let mut state = self.lock_write()?;
        while !state.in_flight.is_empty()
            || state.compacting.is_some()
            || state.parity_compacting
            || !state.pending_deletes.is_empty()
        {
            state = self.changed.wait(state).unwrap();
            if state.closing {
                return Err(closed());
            }
            self.ensure_healthy()?;
        }
        Ok(state)
    }

    fn scrub_snapshot(&self, options: &ScrubOptions, cancel: &AtomicBool) -> Result<ScrubSnapshot> {
        // Placement may be busy with USB I/O. Wait without holding State.
        let hubs = self.placement.lock().unwrap().hub_groups.clone();
        let mut state = self.lock_open()?;
        self.ensure_healthy()?;
        let active_members = state
            .meta()
            .members()?
            .into_iter()
            .filter(|member| {
                member.state == MemberState::Active
                    && !self.missing_members.contains(&member.member_id)
            })
            .map(|member| member.member_id)
            .collect::<Vec<_>>();
        let member_ids = serde_json::to_string(&active_members)?;
        let resume = if options.resume {
            ScrubCheckpoint::load(state.meta())?.filter(|checkpoint| {
                checkpoint.pool_id == self.pool_id && checkpoint.member_ids == member_ids
            })
        } else {
            None
        };
        let repair = options.repair
            && resume
                .as_ref()
                .is_none_or(|checkpoint| checkpoint.mode.repair);
        if repair {
            self.ensure_writable()?;
            if !state.destaged.is_empty() && !cancel.load(Ordering::Acquire) {
                drop(state);
                let _mutation = self.mutations.write().unwrap();
                state = self.lock_scrub_repair()?;
                if !cancel.load(Ordering::Acquire) {
                    self.commit_destaged(&mut state)?;
                }
            }
        }
        let last_file_ns: i64 = if resume.is_none() && self.read_only {
            state.meta().conn.query_row(
                "SELECT COALESCE(max(last_scrubbed_ns), 0) FROM scrub_file_state",
                [],
                |row| row.get(0),
            )?
        } else if resume.is_none() {
            // This aggregate makes the new run timestamp distinct even after a
            // clock rollback. Other scrubs are serialized, so the WAL reader
            // can scan the clock history without keeping State locked.
            drop(state);
            let reader = Connection::open_with_flags(
                self.meta_dir.join(DB_NAME),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            let last_file_ns = reader.query_row(
                "SELECT COALESCE(max(last_scrubbed_ns), 0) FROM scrub_file_state",
                [],
                |row| row.get(0),
            )?;
            state = self.lock_open()?;
            self.ensure_healthy()?;
            last_file_ns
        } else {
            0
        };
        let meta = state.meta();
        let now = now_ns();
        let mut checkpoint = match resume {
            Some(checkpoint) => checkpoint,
            None => {
                // Completed file records and observed errors remain valid when
                // starting a fresh run instead of resuming the old checkpoint.
                if !self.read_only {
                    meta.conn.execute("DELETE FROM scrub_checkpoint", [])?;
                }
                let last_full_ns = meta
                    .conn
                    .query_row(
                        "SELECT last_full_scrub_ns FROM scrub_state WHERE id = 1",
                        [],
                        |row| row.get(0),
                    )
                    .optional()?
                    .unwrap_or(0);
                let promoted_to_full = options.mode == ScrubMode::Incremental
                    && options.full_scrub_interval.is_some_and(|interval| {
                        last_full_ns == 0 || elapsed_scrub_time(now, last_full_ns, interval)
                    });
                let mode = if promoted_to_full {
                    ScrubMode::Full
                } else {
                    options.mode
                };
                ScrubCheckpoint {
                    pool_id: self.pool_id.clone(),
                    member_ids,
                    mode: ScrubRunMode {
                        mode,
                        promoted_to_full,
                        repair,
                        stale_after: options.stale_after,
                    },
                    started_gen: meta.generation(),
                    started_ns: now.max(last_file_ns.saturating_add(1)),
                    stripe: (0, 0),
                    parity: 0,
                    pack: 0,
                    partial_file: None,
                    pages: ScrubPageProgress::default(),
                    report: ScrubReport {
                        mode,
                        promoted_to_full,
                        ..ScrubReport::default()
                    },
                }
            }
        };
        checkpoint.mode.repair = repair;
        checkpoint.pages.started_wall_ns.get_or_insert(now);
        let bounds = meta.scrub_page_bounds()?;
        let previous_generation = checkpoint
            .pages
            .stripe_generation
            .unwrap_or(checkpoint.started_gen);
        if checkpoint.report.resumed
            && (checkpoint.pages.stripe_generation.is_none()
                || bounds.generation != previous_generation)
        {
            checkpoint.pages.rewind_stripes = true;
            checkpoint.pages.lost_file = 0;
        }
        checkpoint.pages.stripe_generation = Some(bounds.generation);
        // The page API supplies the current bounds. Persist the physical ID
        // ceilings so appends (including repairs) stay outside a resumed run.
        if checkpoint.pages.physical.is_none() {
            checkpoint.pages.physical = Some(meta.conn.query_row(
                "SELECT (SELECT coalesce(max(pack_id), 0) FROM small_packs),
                        (SELECT coalesce(max(group_id), 0) FROM parity_groups)",
                [],
                |row| {
                    Ok(PhysicalScrubBounds {
                        pack: row.get(0)?,
                        parity: row.get(1)?,
                    })
                },
            )?);
        }
        let last_lost_file = meta.conn.query_row(
            if meta.explicit_zero_coverage {
                "SELECT coalesce(max(id), 0) FROM nodes WHERE kind = 0"
            } else {
                "SELECT coalesce(max(file_id), 0) FROM lost_ranges"
            },
            [],
            |row| row.get(0),
        )?;
        Ok(ScrubSnapshot {
            checkpoint,
            hubs,
            bounds,
            last_lost_file,
            files: BTreeMap::new(),
            skipped_files: BTreeSet::new(),
            completed_files: BTreeMap::new(),
        })
    }

    fn prepare_scrub_file(
        &self,
        scan: &mut ScrubSnapshot,
        meta: &MetaStore,
        id: u64,
    ) -> Result<()> {
        let row = meta
            .conn
            .prepare_cached(
                "SELECT n.last_write_gen, coalesce(s.last_scrubbed_gen, 0),
                    coalesce(s.last_scrubbed_ns, 0), coalesce(s.last_clean_gen, 0),
                    coalesce(s.last_clean_ns, 0), coalesce(s.unresolved_gen, 0),
                    coalesce(s.unresolved_errors, 0),
                    (SELECT max(stripe_idx) FROM stripe_map WHERE file_id = n.id)
             FROM nodes n LEFT JOIN scrub_file_state s ON s.file_id = n.id
             WHERE n.id = ?1 AND n.last_write_gen <= ?2",
            )?
            .query_row(params![id, scan.bounds.generation], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, u64>(6)?,
                    row.get::<_, Option<u64>>(7)?,
                ))
            })
            .optional()?;
        let Some((
            write_gen,
            scrubbed_gen,
            scrubbed_ns,
            clean_gen,
            clean_ns,
            unresolved_gen,
            unresolved_errors,
            last_stripe,
        )) = row
        else {
            return Ok(());
        };
        let checkpoint = &scan.checkpoint;
        let partial = checkpoint
            .partial_file
            .filter(|file| checkpoint.stripe.0 == id && file.write_gen == write_gen);
        if partial.is_none()
            && checkpoint.report.resumed
            && scrubbed_ns >= checkpoint.started_ns
            && scrubbed_gen == write_gen
        {
            return Ok(());
        }
        let lost = meta.lost_ranges(id);
        let previously_unresolved =
            (unresolved_errors > 0 && unresolved_gen == write_gen) || !lost.is_empty();
        let clean_current = clean_ns > 0 && write_gen == clean_gen && !previously_unresolved;
        let changed =
            scrubbed_ns == 0 || write_gen > scrubbed_gen || write_gen > checkpoint.started_gen;
        let stale = checkpoint.mode.stale_after.is_some_and(|interval| {
            elapsed_scrub_time(checkpoint.started_wall_ns(), scrubbed_ns, interval)
        });
        if checkpoint.incremental() && clean_current && !changed && !stale && partial.is_none() {
            scan.skipped_files.insert(id);
        } else {
            scan.files.insert(
                id,
                ScrubFile {
                    progress: partial.unwrap_or(FileScrubProgress {
                        write_gen,
                        previously_unresolved,
                        unresolved_errors: 0,
                    }),
                    last_stripe,
                    lost: lost.to_vec(),
                },
            );
        }
        Ok(())
    }

    fn load_scrub_stripes(
        &self,
        scan: &mut ScrubSnapshot,
        batch_size: usize,
        only_file: Option<u64>,
    ) -> Result<ScrubStripePage> {
        let state = self.lock_open()?;
        let meta = state.meta();
        let after = (scan.checkpoint.stripe != (0, 0)).then_some(scan.checkpoint.stripe);
        let mut page = meta.next_scrub_stripes_page(&scan.bounds, after, batch_size)?;
        if let Some(id) = only_file {
            page.stripes.retain(|(key, _)| key.0 == id);
            page.next_after = page.stripes.last().map(|(key, _)| *key);
        }
        scan.files.clear();
        scan.skipped_files.clear();
        let mut last_file = None;
        for &((id, _), _) in &page.stripes {
            if last_file != Some(id) {
                self.prepare_scrub_file(scan, meta, id)?;
                last_file = Some(id);
            }
        }
        Ok(page)
    }

    fn run_scrub_stripes(
        &self,
        scan: &mut ScrubSnapshot,
        batch_size: usize,
        cancel: &AtomicBool,
    ) -> Result<bool> {
        while !cancel.load(Ordering::Acquire) {
            let only_file = if scan.checkpoint.pages.rewind_stripes {
                // Complete an unchanged partial file before revisiting earlier
                // generations. Its verification progress then survives the rewind.
                match scan.checkpoint.partial_file {
                    Some(file)
                        if self
                            .lock_open()?
                            .meta()
                            .conn
                            .query_row(
                                "SELECT last_write_gen FROM nodes WHERE id = ?1",
                                [scan.checkpoint.stripe.0],
                                |row| row.get::<_, i64>(0),
                            )
                            .optional()?
                            == Some(file.write_gen) =>
                    {
                        Some(scan.checkpoint.stripe.0)
                    }
                    _ => {
                        scan.checkpoint.stripe = (0, 0);
                        scan.checkpoint.partial_file = None;
                        scan.checkpoint.pages.rewind_stripes = false;
                        None
                    }
                }
            } else {
                None
            };
            let page = self.load_scrub_stripes(scan, batch_size, only_file)?;
            let Some(next_after) = page.next_after else {
                if only_file.is_some() {
                    scan.checkpoint.partial_file = None;
                    continue;
                }
                return self.run_scrub_lost_files(scan, batch_size, cancel);
            };
            if !self.scrub_stripe_batch(scan, &page.stripes, cancel)? {
                return Ok(false);
            }
            if next_after > scan.checkpoint.stripe {
                scan.checkpoint.advance_stripe(next_after, None);
            }
            if !scan.completed_files.is_empty()
                || scan
                    .checkpoint
                    .partial_file
                    .is_some_and(|file| file.unresolved_errors > 0)
            {
                self.store_scrub_progress(scan, false)?;
            }
        }
        Ok(false)
    }

    fn run_scrub_lost_files(
        &self,
        scan: &mut ScrubSnapshot,
        batch_size: usize,
        cancel: &AtomicBool,
    ) -> Result<bool> {
        // Files with lost ranges but no stripe extents cannot appear in a stripe page.
        while !cancel.load(Ordering::Acquire) {
            let state = self.lock_open()?;
            let meta = state.meta();
            let ids = meta
                .conn
                .prepare_cached(
                    if meta.explicit_zero_coverage {
                        "SELECT id FROM nodes WHERE kind = 0 AND id > ?1 AND id <= ?2
                         ORDER BY id LIMIT ?3"
                    } else {
                        "SELECT DISTINCT file_id FROM lost_ranges WHERE file_id > ?1 AND file_id <= ?2
                         ORDER BY file_id LIMIT ?3"
                    },
                )?
                .query_map(
                    params![
                        scan.checkpoint.pages.lost_file,
                        scan.last_lost_file,
                        i64::try_from(batch_size).unwrap_or(i64::MAX),
                    ],
                    |row| row.get::<_, u64>(0),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if ids.is_empty() {
                return Ok(true);
            }
            scan.files.clear();
            scan.skipped_files.clear();
            for id in ids {
                for (start, end) in meta.unexplained_coverage(id)? {
                    let report = &mut scan.checkpoint.report;
                    report.stripes_corrupt += end - start;
                    report.new_errors += end - start;
                    report.errors.push(format!(
                        "file {id} has an unexplained stripe mapping gap at stripes {start}..{end}; rebuild candidate"
                    ));
                }
                if !meta.lost_ranges(id).is_empty() && meta.extents(id).next().is_none() {
                    self.prepare_scrub_file(scan, meta, id)?;
                    if scan.files.contains_key(&id) {
                        scan.complete_file(id);
                    }
                }
                scan.checkpoint.pages.lost_file = id;
            }
            drop(state);
            self.store_scrub_progress(scan, false)?;
        }
        Ok(false)
    }

    fn run_scrub(
        &self,
        scan: &mut ScrubSnapshot,
        batch_size: usize,
        cancel: &AtomicBool,
    ) -> Result<()> {
        if !self.run_scrub_stripes(scan, batch_size, cancel)? {
            scan.checkpoint.report.cancelled = true;
            return Ok(());
        }
        let physical = scan.checkpoint.pages.physical.unwrap();
        if self.raid_mode == RaidMode::Raid5 {
            while !cancel.load(Ordering::Acquire) && scan.checkpoint.parity < physical.parity {
                let batch = parity::next_scrub_parity_page(
                    &self.lock_open()?.meta().conn,
                    scan.checkpoint.parity,
                    physical.parity,
                    batch_size,
                )?;
                if batch.is_empty() {
                    break;
                }
                if !self.scrub_parity_batch(scan, &batch, cancel)? {
                    scan.checkpoint.report.cancelled = true;
                    return Ok(());
                }
            }
        }
        while !cancel.load(Ordering::Acquire) && scan.checkpoint.pack < physical.pack {
            let batch = self.lock_open()?.meta().next_scrub_packs_page(
                &scan.bounds,
                scan.checkpoint.pack,
                batch_size,
            )?;
            let end = batch.partition_point(|pack| pack.pack_id <= physical.pack);
            if end == 0 {
                break;
            }
            for &pack in &batch[..end] {
                if cancel.load(Ordering::Acquire)
                    || !self.scrub_physical_pack(scan, pack, cancel)?
                {
                    scan.checkpoint.report.cancelled = true;
                    return Ok(());
                }
                scan.checkpoint.pack = pack.pack_id;
            }
        }
        scan.checkpoint.report.cancelled = cancel.load(Ordering::Acquire);
        Ok(())
    }

    fn store_scrub_progress(&self, scan: &mut ScrubSnapshot, finished: bool) -> Result<()> {
        if self.read_only {
            scan.completed_files.clear();
            return Ok(());
        }
        let checkpoint = &mut scan.checkpoint;
        let mut state = self.lock_open()?;
        let store = |meta: &mut MetaStore| {
            let tx = meta.conn.transaction()?;
            let now = now_ns().max(checkpoint.started_ns);
            {
                let mut update = tx.prepare(
                    "INSERT INTO scrub_file_state (
                         file_id, last_scrubbed_gen, last_scrubbed_ns, last_clean_gen,
                         last_clean_ns, unresolved_gen, unresolved_errors
                     )
                     SELECT id, ?2, ?3, CASE WHEN ?4 = 0 THEN ?2 ELSE 0 END,
                         CASE WHEN ?4 = 0 THEN ?3 ELSE 0 END,
                         CASE WHEN ?4 > 0 THEN ?2 ELSE 0 END, ?4
                     FROM nodes WHERE id = ?1 AND last_write_gen = ?2
                     ON CONFLICT(file_id) DO UPDATE SET
                         last_scrubbed_gen = excluded.last_scrubbed_gen,
                         last_scrubbed_ns = excluded.last_scrubbed_ns,
                         last_clean_gen = CASE WHEN ?4 = 0 THEN excluded.last_clean_gen
                                               ELSE scrub_file_state.last_clean_gen END,
                         last_clean_ns = CASE WHEN ?4 = 0 THEN excluded.last_clean_ns
                                              ELSE scrub_file_state.last_clean_ns END,
                         unresolved_gen = excluded.unresolved_gen,
                         unresolved_errors = excluded.unresolved_errors",
                )?;
                for (&id, file) in &scan.completed_files {
                    update.execute(params![id, file.write_gen, now, file.unresolved_errors])?;
                }
            }
            if !finished || checkpoint.report.cancelled {
                let id = checkpoint.stripe.0;
                if let Some(file) = checkpoint
                    .partial_file
                    .filter(|file| file.unresolved_errors > 0)
                {
                    // Preserve errors already seen if the next run starts over.
                    tx.execute(
                        "INSERT INTO scrub_file_state (file_id, unresolved_gen, unresolved_errors)
                         SELECT id, ?2, ?3 FROM nodes WHERE id = ?1 AND last_write_gen = ?2
                         ON CONFLICT(file_id) DO UPDATE SET unresolved_gen = excluded.unresolved_gen,
                             unresolved_errors = CASE WHEN scrub_file_state.unresolved_gen = ?2
                                 THEN max(scrub_file_state.unresolved_errors, ?3) ELSE ?3 END",
                        params![id, file.write_gen, file.unresolved_errors],
                    )?;
                }
                checkpoint.save(&tx)?;
            } else {
                if checkpoint.mode.mode == ScrubMode::Full {
                    tx.execute(
                        "INSERT OR REPLACE INTO scrub_state VALUES (1, ?1, ?2)",
                        params![checkpoint.started_gen, now],
                    )?;
                }
                tx.execute("DELETE FROM scrub_checkpoint", [])?;
            }
            tx.commit()?;
            Ok(())
        };
        if finished {
            state.meta_mut().with_full_sync(store)?;
            checkpoint.report.checkpoint_saved = checkpoint.report.cancelled;
        } else {
            store(state.meta_mut())?;
        }
        scan.completed_files.clear();
        Ok(())
    }

    fn scrub_stripe_batch(
        &self,
        scan: &mut ScrubSnapshot,
        batch: &[(StripeKey, StripeExtent)],
        cancel: &AtomicBool,
    ) -> Result<bool> {
        let mut queues = ScrubQueues::new();
        for &(key, extent) in batch {
            if extent.codec != StoredCodec::Zero && scan.files.contains_key(&key.0) {
                queues
                    .entry(scrub_lane(&scan.hubs, extent.disk_idx))
                    .or_default()
                    .push(ScrubRead::Stripe(key, extent));
            }
        }
        let findings = self.inspect_scrub(queues, &scan.hubs)?;
        self.finish_stripe_batch(scan, batch, findings, cancel)
    }

    fn finish_stripe_batch(
        &self,
        scan: &mut ScrubSnapshot,
        batch: &[(StripeKey, StripeExtent)],
        findings: Vec<ScrubFinding>,
        cancel: &AtomicBool,
    ) -> Result<bool> {
        let mut failures = BTreeMap::new();
        for finding in findings {
            if let ScrubFinding::Stripe(key, extent, error) = finding {
                failures.insert(key, (extent, error));
            }
        }
        let repair = scan.checkpoint.mode.repair;
        let _mutation = (repair && !failures.is_empty()).then(|| self.mutations.write().unwrap());
        let mut state = if failures.is_empty() {
            None
        } else if repair {
            Some(self.lock_scrub_repair()?)
        } else {
            Some(self.lock_open()?)
        };
        for &(key, extent) in batch {
            let Some(file) = scan.files.get_mut(&key.0) else {
                if scan.skipped_files.contains(&key.0)
                    && extent.codec != StoredCodec::Zero
                    && key > scan.checkpoint.pages.stripe_frontier
                {
                    scan.checkpoint.report.skipped_unchanged_stripes += 1;
                }
                scan.checkpoint.advance_stripe(key, None);
                continue;
            };
            if let Some((extent, error)) = failures.remove(&key) {
                let state = state.as_mut().unwrap();
                if state.extent(key.0, key.1) == Some(extent) {
                    let report = &mut scan.checkpoint.report;
                    if repair {
                        // Recheck live frames under the mutation lock before replacing them.
                        if let Err(error) = self.read_checked_stripe(key, extent) {
                            if cancel.load(Ordering::Acquire) {
                                return Ok(false);
                            }
                            let before = scrub_file_write_gen(state, key.0)?;
                            let unresolved = match self.repair_stripe(state, key, extent, cancel) {
                                Ok(None) => return Ok(false),
                                Ok(Some(true)) => {
                                    // Carry forward only a generation change made by this repair.
                                    if before == file.progress.write_gen {
                                        file.progress.write_gen =
                                            scrub_file_write_gen(state, key.0)?;
                                    }
                                    let verified = state
                                        .extent(key.0, key.1)
                                        .ok_or_else(|| {
                                            PoolError::InvalidPoolState(
                                                "repaired extent is missing".into(),
                                            )
                                        })
                                        .and_then(|live| self.read_checked_stripe(key, live));
                                    match verified {
                                        Ok(_) => {
                                            report.stripes_repaired += 1;
                                            None
                                        }
                                        Err(verify) => Some(format!(
                                            "stripe {key:?}: {error}; repair verification: {verify}"
                                        )),
                                    }
                                }
                                Ok(Some(false)) => Some(format!("stripe {key:?}: {error}")),
                                Err(_) if cancel.load(Ordering::Acquire) => return Ok(false),
                                Err(repair) => {
                                    Some(format!("stripe {key:?}: {error}; repair: {repair}"))
                                }
                            };
                            if let Some(error) = unresolved {
                                file.progress.record_error(report, error);
                            }
                            report.stripes_corrupt += 1;
                        }
                    } else {
                        report.stripes_corrupt += 1;
                        file.progress
                            .record_error(report, format!("stripe {key:?}: {error}"));
                    }
                }
            }
            scan.checkpoint.report.stripes_checked += 1;
            let completed = file.last_stripe == Some(key.1);
            scan.checkpoint
                .advance_stripe(key, (!completed).then_some(file.progress));
            if completed {
                scan.complete_file(key.0);
            }
        }
        Ok(true)
    }

    fn scrub_physical_pack(
        &self,
        scan: &mut ScrubSnapshot,
        pack: SmallPackRecord,
        cancel: &AtomicBool,
    ) -> Result<bool> {
        let checkpoint = &mut scan.checkpoint;
        if checkpoint.incremental()
            && self.lock_open()?.meta().should_skip_incremental_pack(
                &pack,
                checkpoint.started_wall_ns(),
                checkpoint.stale_after_ns(),
            )?
        {
            checkpoint.report.skipped_unchanged_packs += 1;
            return Ok(true);
        }

        let report = &mut checkpoint.report;
        let corrupt_before = report.packs_corrupt;
        let repaired_before = report.packs_repaired;
        let errors_before = report.errors.len();
        let completed =
            self.scrub_pack_item(pack, &scan.hubs, checkpoint.mode.repair, cancel, report)?;
        let repaired = report.packs_repaired > repaired_before;
        let verify = if repaired {
            let entries = self.lock_open()?.meta().list_pack_entries(pack.pack_id)?;
            [Some(pack.disk_idx), pack.replica_disk_idx]
                .into_iter()
                .flatten()
                .try_for_each(|disk| {
                    let bytes = self.backend.read_pack(disk, pack.pack_id)?;
                    let decoded = pack::verify_pack_bytes(pack, bytes, self.payload_mask.as_ref())?;
                    for &entry in &entries {
                        pack::verify_pack_entry(&decoded.toc, entry)?;
                    }
                    Ok::<_, PoolError>(())
                })
        } else {
            Ok(())
        };
        let mut state = self.lock_open()?;
        let meta = state.meta_mut();
        let current = match meta.small_pack(pack.pack_id) {
            Ok(current) => current,
            Err(PoolError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => return Ok(completed),
            Err(error) => return Err(error),
        };
        let sig = pack_physical_signature(&pack);
        if current.live_count == 0 || sig != pack_physical_signature(&current) {
            return Ok(completed);
        }
        let previously_unresolved = meta
            .pack_scrub_state(pack.pack_id)?
            .is_some_and(|record| record.unresolved);
        if let Err(error) = verify {
            report.packs_repaired -= 1;
            report.record_error(
                previously_unresolved,
                format!("pack {}: repair verification: {error}", pack.pack_id),
            );
        } else if report.errors.len() > errors_before {
            let error = report.errors.pop().unwrap();
            report.record_error(previously_unresolved, error);
        }
        let unresolved = !completed
            || report.packs_corrupt - corrupt_before > report.packs_repaired - repaired_before;
        if !self.read_only {
            meta.record_pack_scrub_outcome(pack.pack_id, &sig, now_ns(), unresolved)?;
        }
        Ok(completed)
    }

    fn scrub_parity_batch(
        &self,
        scan: &mut ScrubSnapshot,
        batch: &[Group],
        cancel: &AtomicBool,
    ) -> Result<bool> {
        let mut skipped = BTreeSet::new();
        if scan.checkpoint.incremental() {
            let state = self.lock_open()?;
            for group in batch {
                if state.meta().should_skip_incremental_parity(
                    group,
                    scan.checkpoint.started_wall_ns(),
                    scan.checkpoint.stale_after_ns(),
                )? {
                    skipped.insert(group.id);
                }
            }
        }
        if cancel.load(Ordering::Acquire) {
            return Ok(false);
        }
        let mut queues = ScrubQueues::new();
        for group in batch {
            if !skipped.contains(&group.id) {
                queues
                    .entry(scrub_lane(&scan.hubs, group.disk as usize))
                    .or_default()
                    .push(ScrubRead::Parity(group.clone()));
            }
        }
        let active_operands = if scan.checkpoint.incremental() {
            None
        } else {
            let state = self.lock_open()?;
            let mut active = ActiveOperands::new();
            let mut operands = BTreeMap::new();
            for group in batch {
                let current = active.entry(group.id).or_default();
                for &(key, extent) in &group.stripes {
                    if state.meta().extent(key) == Some(extent) {
                        current.push((key, extent));
                        continue;
                    }
                    let physical = (
                        key, extent.disk_idx, extent.disk_offset, extent.stored_len,
                        extent.codec as u8, extent.write_gen,
                    );
                    operands.entry(physical)
                        .or_insert_with(|| (extent, Vec::new())).1.push(group.id);
                }
            }
            for ((key, disk, ..), (extent, groups)) in operands {
                queues.entry(scrub_lane(&scan.hubs, disk)).or_default()
                    .push(ScrubRead::Operand(key, extent, groups));
            }
            Some(active)
        };
        let findings = self.inspect_scrub(queues, &scan.hubs)?;
        self.finish_parity_batch(scan, batch, findings, &skipped, active_operands.as_ref(), cancel)
    }

    fn finish_parity_batch(
        &self,
        scan: &mut ScrubSnapshot,
        batch: &[Group],
        findings: Vec<ScrubFinding>,
        skipped: &BTreeSet<u64>,
        active_operands: Option<&ActiveOperands>,
        cancel: &AtomicBool,
    ) -> Result<bool> {
        let mut failures = BTreeMap::new();
        for finding in findings {
            match finding {
                ScrubFinding::Parity(group, error) => {
                    failures.entry(group.id).or_insert(ParityFailure::Frame(error));
                }
                ScrubFinding::Operand(groups, error) => {
                    for id in groups {
                        failures.insert(id, ParityFailure::Operand(error.clone()));
                    }
                }
                _ => {}
            }
        }
        let repair = scan.checkpoint.mode.repair;
        let _mutation = (repair && !failures.is_empty()).then(|| self.mutations.write().unwrap());
        let mut state = if _mutation.is_some() {
            self.lock_scrub_repair()?
        } else {
            self.lock_open()?
        };
        let ids: Vec<_> = batch.iter().filter(|group| !skipped.contains(&group.id))
            .map(|group| group.id).collect();
        let current = parity::load_groups_by_ids(&state.meta().conn, &ids)?;
        let report = &mut scan.checkpoint.report;
        for group in batch {
            if skipped.contains(&group.id) {
                report.skipped_unchanged_parity_groups += 1;
            } else {
                let failure = failures.remove(&group.id);
                if current.get(&group.id) == Some(group)
                    // A concurrent overwrite can make a previously current
                    // operand historical without changing the group row.
                    && active_operands.is_none_or(|active| {
                        group.stripes.iter().copied()
                            .filter(|&(key, extent)| state.meta().extent(key) == Some(extent))
                            .eq(active[&group.id].iter().copied())
                    })
                {
                    if !self.finish_parity_group(&mut state, group, failure, repair, cancel, report)? {
                        return Ok(false);
                    }
                    report.parity_checked += 1;
                }
            }
            scan.checkpoint.parity = group.id;
        }
        Ok(true)
    }

    fn finish_parity_group(
        &self,
        state: &mut State,
        group: &Group,
        failure: Option<ParityFailure>,
        repair: bool,
        cancel: &AtomicBool,
        report: &mut ScrubReport,
    ) -> Result<bool> {
        let sig = parity_physical_signature(group);
        if let Some(error) = failure {
            let previously_unresolved = state
                .meta()
                .parity_scrub_state(group.id)?
                .is_some_and(|record| record.unresolved);
            if !self.read_only {
                state.meta_mut().record_parity_scrub_outcome(group.id, &sig, now_ns(), true)?;
            }
            let message = if repair {
                if cancel.load(Ordering::Acquire) {
                    return Ok(false);
                }
                let mut replacement = group.clone();
                if matches!(error, ParityFailure::Operand(_)) {
                    // Overwritten keys have their own protection group. Retain
                    // every stripe still protected by this group.
                    replacement.stripes.retain(|&(key, extent)| {
                        state.meta().extent(key) == Some(extent)
                    });
                }
                match self.repair_parity(state, replacement, cancel) {
                    Ok(None) => return Ok(false),
                    Ok(Some(repaired)) => {
                        state.meta_mut().record_parity_scrub_outcome(
                            repaired.id,
                            &parity_physical_signature(&repaired),
                            now_ns(),
                            false,
                        )?;
                        report.parity_repaired += 1;
                        None
                    }
                    Err(_) if cancel.load(Ordering::Acquire) => return Ok(false),
                    Err(repair) => Some(format!(
                        "parity group {}: {error}; repair: {repair}",
                        group.id
                    )),
                }
            } else {
                Some(format!("parity group {}: {error}", group.id))
            };
            if let Some(message) = message {
                if matches!(error, ParityFailure::Operand(_)) {
                    report.parity_degraded += 1;
                }
                report.record_error(previously_unresolved, message);
            }
            report.parity_corrupt += 1;
        } else if !self.read_only {
            state.meta_mut().record_parity_scrub_outcome(group.id, &sig, now_ns(), false)?;
        }
        Ok(true)
    }

    fn scan_scrub_queues(&self, queues: ScrubQueues, retried: bool) -> Result<Vec<ScrubFinding>> {
        let worker_count = queues.len().min(SCRUB_MAX_WORKERS);
        let queues = Mutex::new(queues.into_values());
        thread::scope(|scope| {
            let mut workers = Vec::with_capacity(worker_count);
            for _ in 0..worker_count {
                workers.push(scope.spawn(|| {
                    let mut findings = Vec::new();
                    loop {
                        let queue = queues.lock().unwrap().next();
                        let Some(queue) = queue else { break };
                        for read in queue {
                            if let Some(finding) = self.scrub_read(read, retried)? {
                                findings.push(finding);
                            }
                        }
                    }
                    Ok::<_, PoolError>(findings)
                }));
            }
            let mut findings = Vec::new();
            for worker in workers {
                findings.extend(worker.join().unwrap()?);
            }
            Ok(findings)
        })
    }

    fn inspect_scrub(
        &self,
        queues: ScrubQueues,
        hubs: &BTreeMap<u32, u32>,
    ) -> Result<Vec<ScrubFinding>> {
        let findings = self.scan_scrub_queues(queues, false)?;
        let mut failures = Vec::new();
        let mut retry = ScrubQueues::new();
        for finding in findings {
            match finding {
                ScrubFinding::Retry(key, extent) => {
                    retry
                        .entry(scrub_lane(hubs, extent.disk_idx))
                        .or_default()
                        .push(ScrubRead::Stripe(key, extent));
                }
                failure => failures.push(failure),
            }
        }
        failures.extend(self.scan_scrub_queues(retry, true)?);
        Ok(failures)
    }

    fn scrub_read(&self, read: ScrubRead, retried: bool) -> Result<Option<ScrubFinding>> {
        match read {
            ScrubRead::Stripe(key, extent) => {
                let Err(error) = self.read_checked_stripe(key, extent) else {
                    return Ok(None);
                };
                let state = self.lock_open()?;
                let Some(current) = state
                    .extent(key.0, key.1)
                    .filter(|e| e.codec != StoredCodec::Zero)
                else {
                    return Ok(None);
                };
                if current == extent {
                    return Ok(Some(ScrubFinding::Stripe(key, extent, error)));
                }
                Ok((!retried).then_some(ScrubFinding::Retry(key, current)))
            }
            ScrubRead::Parity(group) => {
                let result = self.read_scrub_parity(&group);
                Ok(result.err().map(|error| ScrubFinding::Parity(group, error)))
            }
            ScrubRead::Operand(key, extent, groups) => {
                Ok(self.read_checked_stripe(key, extent).err().map(|error| {
                    ScrubFinding::Operand(groups, format!(
                        "historical XOR operand ({}, {}) on member {} at {}: {error}",
                        key.0, key.1, extent.disk_idx, extent.disk_offset,
                    ))
                }))
            }
        }
    }

    fn read_scrub_parity(&self, group: &Group) -> Result<Vec<u8>> {
        let frame =
            self.backend
                .read_parity(group.disk, group.offset, parity::HEADER_LEN + group.size)?;
        // The raw parity read path leaves transfer accounting to its caller.
        if let Some(worker) = self
            .backend
            .member_ids()
            .iter()
            .position(|&id| id == group.disk as usize)
        {
            let stats = &self.backend.stats_counters().disks[worker];
            stats
                .bytes_read
                .fetch_add(frame.len() as u64, Ordering::Relaxed);
            stats.read_ops.fetch_add(1, Ordering::Relaxed);
        }
        group.decode(frame, self.payload_mask)
    }
}

impl ScrubSnapshot {
    fn complete_file(&mut self, id: u64) {
        let mut file = self.files.remove(&id).unwrap();
        let report = &mut self.checkpoint.report;
        for (offset, len) in file.lost {
            report.stripes_corrupt += 1;
            file.progress.record_error(
                report,
                format!(
                    "file {id} has unrecovered lost data in range {offset}..{}",
                    offset + len
                ),
            );
        }
        self.completed_files.insert(id, file.progress);
    }
}

pub(super) struct PendingRaidRead {
    key: StripeKey,
    extent: StripeExtent,
    data_epoch: u64,
    within: usize,
    buf_offset: usize,
    count: usize,
    read: Result<FrameRead>,
}

struct FrameRead {
    pending: PendingIo,
    len: usize,
}

struct PendingReconstruction {
    group: Group,
    parity: FrameRead,
    stripes: Vec<(StripeKey, StripeExtent, FrameRead)>,
}

impl FrameRead {
    fn finish(self) -> Result<Vec<u8>> {
        let mut frame = vec![0; self.len];
        self.pending.read_into(&mut frame)?;
        Ok(frame)
    }
}

impl Shared {
    pub(super) fn queue_raid_stripe(
        &self,
        state: &mut State,
        key: StripeKey,
        within: usize,
        buf_offset: usize,
        output: &mut [u8],
    ) -> Result<Option<PendingRaidRead>> {
        if state.compaction_failed == Some(key.0) {
            return Err(PoolError::InvalidPoolState(
                "USB shard replacement needs recovery".into(),
            ));
        }
        let Some(extent) = state.checked_extent(key.0, key.1)?.filter(|e| e.codec != StoredCodec::Zero)
        else {
            output.fill(0);
            return Ok(None);
        };
        if let Some((cached_extent, plain)) = state.raid5_cache.get(&key) {
            if *cached_extent == extent {
                output.copy_from_slice(&plain[within..][..output.len()]);
                state.stats.ram_clean_hits += 1;
                return Ok(None);
            }
            state.remove_raid5_cache_entry(key);
        }
        Ok(Some(PendingRaidRead {
            key, extent, data_epoch: state.data_epoch(key.0), within, buf_offset, count: output.len(),
            read: self.dispatch_stripe_frame(key, extent),
        }))
    }

    pub(super) fn finish_raid_reads(&self, reads: Vec<PendingRaidRead>, buf: &mut [u8]) -> Result<()> {
        for mut read in reads {
            let output = &mut buf[read.buf_offset..][..read.count];
            loop {
                let key = read.key;
                let extent = read.extent;
                let plain = match read.read.and_then(|read| self.decode_stripe_frame(key, extent, read)) {
                    Ok(plain) => plain,
                    Err(error) => {
                        let mut state = self.lock_open()?;
                        if state.extent(key.0, key.1) != Some(extent) {
                            if self.read_cached_stripe(&mut state, key, read.within, output)? {
                                break;
                            }
                            let Some(retry) = self.queue_raid_stripe(
                                &mut state, key, read.within, read.buf_offset, output,
                            )? else {
                                break;
                            };
                            read = retry;
                            continue;
                        }
                        let group = match state.pending_parity.iter()
                            .find(|group| group.stripes.contains(&(key, extent)))
                        {
                            Some(group) => group.clone(),
                            None => parity::find(&state.meta().conn, key, extent)?.ok_or(error)?,
                        };
                        // Queue all operands while their offsets are current. A replacement
                        // queued later must not change the version read at any of these offsets.
                        let reconstruction = self.dispatch_reconstruction(group, key)?;
                        drop(state);
                        self.reconstruct(reconstruction)?
                    }
                };
                output.copy_from_slice(&plain[read.within..][..read.count]);
                self.cache_raid_stripe(key, extent, read.data_epoch, plain);
                break;
            }
        }
        Ok(())
    }

    fn cache_raid_stripe(&self, key: StripeKey, extent: StripeExtent, data_epoch: u64, plain: Vec<u8>) {
        let bytes = plain.len() as u64;
        if self.ram_cap == 0 || bytes > self.ram_cap {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if state.closing || state.data_epoch(key.0) != data_epoch
            || state.extent(key.0, key.1) != Some(extent)
            || state.ram_dirty.contains_key(&key) || state.is_stage_dirty(&key)
        {
            return;
        }
        if state.raid5_cache.get(&key).is_some() {
            return;
        }
        while self.ram_used_bytes(&state) + bytes > self.ram_cap {
            if !self.evict_ram_clean(&mut state, None) {
                return;
            }
        }
        state.raid5_cache.put(key, (extent, plain));
        state.raid5_cache_bytes += bytes;
    }

    fn dispatch_stripe_frame(&self, key: StripeKey, extent: StripeExtent) -> Result<FrameRead> {
        let invalid = || PoolError::InvalidPoolState(format!("invalid stripe extent {key:?}"));
        let offset = extent.disk_offset.checked_sub(STRIPE_HEADER_LEN as u64).ok_or_else(invalid)?;
        if extent.stored_len == 0 || extent.stored_len > self.stripe() as usize {
            return Err(invalid());
        }
        let len = STRIPE_HEADER_LEN + extent.stored_len;
        let end = offset.checked_add(len as u64).ok_or_else(invalid)?;
        let op = DiskReadOp {
            disk_idx: extent.disk_idx,
            shard_offset: offset,
            buf_offset: 0,
            len,
        };
        let pending = self.backend.dispatch_extent_reads(
            key.0, &[op], len, &BTreeMap::from([(extent.disk_idx, end)]),
        )?;
        Ok(FrameRead { pending, len })
    }

    fn decode_stripe_frame(
        &self, key: StripeKey, extent: StripeExtent, read: FrameRead,
    ) -> Result<Vec<u8>> {
        let mut frame = read.finish()?;
        shard_frame::verify_extent_frame(
            &frame, key.0, key.1, extent, self.payload_mask.is_some(),
        )?;
        let payload = &mut frame[STRIPE_HEADER_LEN..];
        if let Some(mask) = self.payload_mask {
            mask.apply(DOMAIN_STRIPE, key.0, key.1, 0, payload);
        }
        let size = self.stripe() as usize;
        let mut plain = vec![0; size];
        compress::decompress_stripe(extent.codec, payload, size, &mut plain)?;
        Ok(plain)
    }

    fn read_checked_stripe(&self, key: StripeKey, extent: StripeExtent) -> Result<Vec<u8>> {
        if extent.codec == StoredCodec::Zero {
            return Ok(vec![0; self.stripe() as usize]);
        }
        self.decode_stripe_frame(key, extent, self.dispatch_stripe_frame(key, extent)?)
    }

    fn dispatch_reconstruction(&self, group: Group, missing: StripeKey) -> Result<PendingReconstruction> {
        let mut members = BTreeSet::from([group.disk as usize]);
        if group.size as u64 != self.stripe()
            || group.stripes.iter().filter(|(key, _)| *key == missing).count() != 1
            || group.stripes.iter().any(|(_, extent)| !members.insert(extent.disk_idx))
        {
            return Err(PoolError::InvalidPoolState(format!("invalid parity group {}", group.id)));
        }
        let len = parity::HEADER_LEN + group.size;
        let pending = self.backend.dispatch_parity_read(group.disk, group.offset, len)?;
        let stripes = group.stripes.iter().copied().filter(|(key, _)| *key != missing)
            .map(|(key, extent)| Ok((key, extent, self.dispatch_stripe_frame(key, extent)?)))
            .collect::<Result<_>>()?;
        Ok(PendingReconstruction { group, parity: FrameRead { pending, len }, stripes })
    }

    fn reconstruct(&self, pending: PendingReconstruction) -> Result<Vec<u8>> {
        let mut output = pending.group.decode(pending.parity.finish()?, self.payload_mask)?;
        for (key, extent, read) in pending.stripes {
            parity::xor_into(&mut output, &self.decode_stripe_frame(key, extent, read)?);
        }
        Ok(output)
    }

    fn repair_parity(
        &self,
        state: &mut State,
        mut group: Group,
        cancel: &AtomicBool,
    ) -> Result<Option<Group>> {
        let mut members = BTreeSet::from([group.disk as usize]);
        if group.size as u64 != self.stripe()
            || group.stripes.is_empty()
            || group
                .stripes
                .iter()
                .any(|(_, extent)| !members.insert(extent.disk_idx))
        {
            return Err(PoolError::InvalidPoolState(format!(
                "invalid parity group {}",
                group.id
            )));
        }
        let mut xor = vec![0; group.size];
        for &(key, extent) in &group.stripes {
            if cancel.load(Ordering::Acquire) {
                return Ok(None);
            }
            let plain = self.read_checked_stripe(key, extent)?;
            parity::xor_into(&mut xor, &plain);
        }
        let old_id = group.id;
        group.id = state.meta_mut().allocate_parity_group_id()?;
        let frame = group.frame(xor, self.payload_mask);
        if cancel.load(Ordering::Acquire) {
            return Ok(None);
        }
        group.offset = self.backend.append_parity(group.disk, frame)?;
        // Verify the replacement on disk before publishing its generation.
        // Reclaim the obsolete frame through the normal maintenance path.
        state.parity_reclaim_needed = true;
        self.changed.notify_all();
        self.read_scrub_parity(&group)?;
        if cancel.load(Ordering::Acquire) {
            return Ok(None);
        }
        state.meta_mut().replace_parity_group(old_id, &group)?;
        Ok(Some(group))
    }

    fn repair_stripe(
        &self,
        state: &mut State,
        key: StripeKey,
        extent: StripeExtent,
        cancel: &AtomicBool,
    ) -> Result<Option<bool>> {
        let Some(group) = parity::find(&state.meta().conn, key, extent)? else {
            return Ok(Some(false));
        };
        let group_id = group.id;
        let plain = self.reconstruct(self.dispatch_reconstruction(group, key)?)?;
        let Some(new_extent) =
            self.append_stripe_repair(state, key, extent.disk_idx, &plain, cancel)?
        else {
            return Ok(None);
        };
        state
            .meta_mut()
            .publish_repair(group_id, key, extent, new_extent)?;
        state.invalidate_recovery(key.0);
        state.compact.insert((key.0, extent.disk_idx), None);
        self.changed.notify_all();
        state.remove_raid5_cache_entry(key);
        state.publish_data_change(key.0);
        Ok(Some(true))
    }

    fn append_stripe_repair(
        &self,
        state: &mut State,
        (id, idx): StripeKey,
        disk: usize,
        plain: &[u8],
        cancel: &AtomicBool,
    ) -> Result<Option<StripeExtent>> {
        let entry = state.meta().entry(id)?;
        let skip = entry.incompressible || compress::compressed_extension(&entry.name);
        let mut failures = 0;
        let (codec, payload) = compress::encode(
            plain,
            self.compression,
            self.compression_level,
            skip,
            &mut failures,
        )?;
        // A repaired extent remains a physical operand in its existing parity group.
        let (codec, payload) = if codec == StoredCodec::Zero {
            (StoredCodec::Raw, Cow::Borrowed(plain))
        } else {
            (codec, payload)
        };
        self.refresh_placement_space()?;
        let offset = self.shard_len(id, disk)?;
        let mut placement = self.placement.lock().unwrap();
        self.refresh_placement_feedback(&mut placement);
        let mut next = placement.capacity.clone();
        let mut frame = if offset == 0 {
            shard_frame::encode_hint(id, &self.shard_hint(state, entry)?)?
        } else {
            Vec::new()
        };
        let header_start = frame.len();
        let payload_start = header_start + STRIPE_HEADER_LEN;
        let disk_offset = offset + payload_start as u64;
        next.debit(disk as u32, (payload_start + payload.len()) as u64)?;
        let gen = state.meta_mut().allocate_write_gens(1)?;
        self.prepare_usb_write(state, id)?;
        frame.resize(payload_start, 0);
        frame.extend_from_slice(&payload);
        if let Some(mask) = self.payload_mask {
            mask.apply(DOMAIN_STRIPE, id, idx, 0, &mut frame[payload_start..]);
        }
        let header = shard_frame::encode_pool_stripe_header(
            self.frame_pool,
            id,
            idx,
            gen,
            codec,
            self.payload_mask.is_some(),
            &frame[payload_start..],
        );
        frame[header_start..payload_start].copy_from_slice(&header);
        let op = DiskWriteOp {
            disk_idx: disk,
            shard_offset: offset,
            buf_offset: 0,
            len: frame.len(),
        };
        if cancel.load(Ordering::Acquire) {
            return Ok(None);
        }
        placement.shard_append_offsets.remove(&(id, disk));
        placement.shard_offsets_epoch = placement.shard_offsets_epoch.wrapping_add(1);
        self.backend.write_owned(id, &[op], Arc::new(frame))?;
        self.backend.flush_file(id)?;
        placement.capacity = next;
        placement.space_revision = placement.space_revision.wrapping_add(1);
        Ok(Some(StripeExtent {
            disk_idx: disk,
            disk_offset,
            stored_len: payload.len(),
            write_gen: gen,
            codec,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::LegacyPoolEngine as PoolEngine;
    use super::*;
    use std::io::{Read, Seek, SeekFrom, Write};

    const STRIPE: usize = 4096;

    fn stop_destager(pool: &PoolEngine) {
        {
            let mut state = pool.shared.state.lock().unwrap();
            state.stop = true;
            pool.shared.changed.notify_all();
        }
        if let Some(worker) = pool.lifecycle.lock().unwrap().worker.take() {
            worker.join().unwrap();
        }
        let mut state = pool.shared.state.lock().unwrap();
        state.stop = false;
        pool.shared.changed.notify_all();
    }

    fn scrub_pool(members: usize, mode: RaidMode) -> (tempfile::TempDir, PoolEngine) {
        let dir = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|disk| dir.path().join(format!("member-{disk}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                raid_mode: mode,
                allow_shared_device_for_test: true,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                meta_dir: Some(dir.path().join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        stop_destager(&pool);
        (dir, pool)
    }

    fn flip_byte(path: &Path, offset: u64) {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut byte = [0];
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.read_exact(&mut byte).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&[byte[0] ^ 0xff]).unwrap();
        file.sync_all().unwrap();
    }

    fn corrupt_stripe(pool: &PoolEngine, key: StripeKey) -> StripeExtent {
        let extent = pool
            .shared
            .lock_open()
            .unwrap()
            .extent(key.0, key.1)
            .unwrap();
        flip_byte(
            &shard_path(pool.shared.root(extent.disk_idx), key.0),
            extent.disk_offset,
        );
        extent
    }

    #[test]
    fn local_scrub_reports_damaged_stage_and_tail_without_replacing_latest_data() {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        let ssd = dir.path().join("ssd");
        PoolEngine::init(&roots, PoolInitOptions {
            meta_dir: Some(ssd.clone()),
            stripe_size: STRIPE,
            cache_mode: CacheMode::WriteBack,
            reserve_percent: 0,
            ..Default::default()
        }).unwrap();
        // Keep the .db file out of the Hot tier so shutdown drains the seed stripe to USB.
        let open_options = PoolOpenOptions {
            destage_grace_ms: Some(60_000),
            auto_tier_enabled_override: Some(false),
            ..Default::default()
        };
        let pool = PoolEngine::open_with_options(&roots, open_options.clone()).unwrap();
        let id = pool.create_file("data.db", 0).unwrap().id;
        pool.write_at(id, 0, &vec![0x31; STRIPE]).unwrap();
        pool.shutdown().unwrap();
        let pool = PoolEngine::open_with_options(&roots, open_options.clone()).unwrap();
        stop_destager(&pool);
        let old = pool.shared.lock_open().unwrap().meta().extent((id, 0));
        let old = old.expect("draining the seed write must publish a USB extent");
        pool.write_at(id, 0, &vec![0x72; STRIPE + 100]).unwrap();
        pool.flush_file(id).unwrap();
        pool.shutdown_with_mode(false).unwrap();
        drop(pool);

        let stage = stage::path(&ssd, id);
        let tail = tail::path(&ssd, id);
        flip_byte(&stage, 0);
        flip_byte(&tail, 0);
        let corrupt_stage = fs::read(&stage).unwrap();
        let corrupt_tail = fs::read(&tail).unwrap();
        let pool = PoolEngine::open_with_options(&roots, open_options).unwrap();
        stop_destager(&pool);
        let default = pool.scrub_with_repair(false).unwrap();
        assert_eq!((default.local_stage_checked, default.local_tail_checked), (0, 0));
        assert!(default.errors.is_empty());
        let report = pool.scrub_cancellable(
            ScrubOptions { include_local_cache: true, ..Default::default() },
            &AtomicBool::new(false),
        ).unwrap();
        assert_eq!((report.local_stage_checked, report.local_tail_checked), (1, 1));
        assert_eq!((report.local_corrupt, report.local_unverified), (2, 0));
        assert_eq!(report.local_corrupt_files, [id]);
        assert_eq!(report.errors.len(), 2);
        assert_eq!(report.stripes_corrupt, 0);
        assert_eq!(pool.shared.lock_open().unwrap().meta().extent((id, 0)), Some(old));
        assert_eq!(pool.shared.read_checked_stripe((id, 0), old).unwrap(), vec![0x31; STRIPE]);
        assert_eq!(fs::read(stage).unwrap(), corrupt_stage);
        assert_eq!(fs::read(tail).unwrap(), corrupt_tail);
        assert!(pool.read_at(id, 0, &mut [0]).is_err());
        assert!(pool.read_at(id, STRIPE as u64, &mut [0]).is_err());
        pool.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn full_scrub_rebuilds_protection_after_historical_operand_damage() {
        let (dir, pool) = scrub_pool(3, RaidMode::Raid5);
        let file = pool.create_file("file", 0).unwrap().id;
        let mut expected = vec![0x31; 2 * STRIPE];
        pool.write_at(file, 0, &expected).unwrap();
        let old_group = parity::all_groups(&pool.shared.lock_open().unwrap().meta().conn)
            .unwrap().pop().unwrap();
        assert_eq!(old_group.stripes.len(), 2);
        let old = old_group.stripes[0].1;
        let missing = old_group.stripes[1].1.disk_idx;
        expected[..STRIPE].fill(0x72);
        pool.write_at(file, 0, &expected[..STRIPE]).unwrap();
        flip_byte(&shard_path(pool.shared.root(old.disk_idx), file), old.disk_offset);
        let report = pool.scrub_with_repair(false).unwrap();
        assert_eq!((report.stripes_corrupt, report.parity_degraded), (0, 1));
        assert!(report.errors.iter().any(|error| error.contains("historical XOR operand")));
        let report = pool.scrub_with_repair(true).unwrap();
        assert_eq!((report.parity_corrupt, report.parity_repaired, report.parity_degraded), (1, 1, 0));
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        let groups = parity::all_groups(&pool.shared.lock_open().unwrap().meta().conn).unwrap();
        assert!(groups.iter().all(|group| group.id != old_group.id));
        assert!(groups.iter().any(|group| group.stripes == [old_group.stripes[1]]));
        pool.shutdown_with_mode(false).unwrap();
        let available: Vec<_> = (0..3).filter(|&disk| disk != missing)
            .map(|disk| dir.path().join(format!("member-{disk}"))).collect();
        let degraded = PoolEngine::open_degraded(&available, PoolOpenOptions {
            meta_dir_override: Some(dir.path().join("ssd")),
            ..Default::default()
        }).unwrap();
        let mut actual = vec![0; expected.len()];
        assert_eq!(degraded.read_at(file, 0, &mut actual).unwrap(), expected.len());
        assert_eq!(actual, expected);
        degraded.shutdown().unwrap();
    }

    #[test]
    fn parity_batch_revalidation_uses_one_join_and_discards_changed_findings() {
        use rusqlite::ffi;
        use std::ffi::{c_int, c_uint, c_void, CStr};

        thread_local! {
            static SELECTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        }
        unsafe extern "C" fn count_selects(
            _: c_uint, _: *mut c_void, statement: *mut c_void, _: *mut c_void,
        ) -> c_int {
            // SQLITE_TRACE_STMT supplies the prepared statement in its third argument.
            let sql = unsafe { ffi::sqlite3_sql(statement.cast()) };
            if sql.is_null() {
                return 0;
            }
            let sql = unsafe { CStr::from_ptr(sql) }.to_bytes();
            if sql.starts_with(b"SELECT")
                && sql.windows(b"parity_group".len()).any(|word| word == b"parity_group")
            {
                let _ = SELECTS.try_with(|count| count.set(count.get() + 1));
            }
            0
        }

        let (_dir, pool) = scrub_pool(3, RaidMode::Raid5);
        let cancel = AtomicBool::new(false);
        let id = pool.create_file("parity-batch", 0).unwrap().id;
        pool.write_at(id, 0, &vec![0x73; 12 * STRIPE]).unwrap();
        let mut scan = pool.shared.scrub_snapshot(
            &ScrubOptions { repair: false, ..Default::default() }, &cancel,
        ).unwrap();
        let (batch, handle) = {
            let state = pool.shared.lock_open().unwrap();
            let conn = &state.meta().conn;
            let handle = unsafe { conn.handle() };
            assert_eq!(unsafe {
                ffi::sqlite3_trace_v2(handle, ffi::SQLITE_TRACE_STMT as _, Some(count_selects), std::ptr::null_mut())
            }, ffi::SQLITE_OK);
            SELECTS.set(0);
            let batch = parity::next_scrub_parity_page(conn, 0, u64::try_from(i64::MAX).unwrap(), 64).unwrap();
            assert!(batch.len() >= 4);
            assert_eq!(SELECTS.get(), 1);
            SELECTS.set(0);
            for group in &batch {
                state.meta().scrub_parity_groups_page(group.id - 1, 1).unwrap();
            }
            assert_eq!(SELECTS.get(), 2 * batch.len());
            conn.execute(
                "UPDATE parity_groups SET parity_offset = parity_offset + 1 WHERE group_id = ?1",
                [batch[0].id],
            ).unwrap();
            conn.execute(
                "UPDATE parity_group_stripes SET write_gen = write_gen + 1 WHERE group_id = ?1",
                [batch[1].id],
            ).unwrap();
            (batch, handle)
        };
        let findings = batch.iter().cloned().map(|group| {
            ScrubFinding::Parity(group, PoolError::InvalidPoolState("bad parity frame".into()))
        }).collect();
        SELECTS.set(0);
        assert!(pool.shared.finish_parity_batch(
            &mut scan, &batch, findings, &BTreeSet::new(), None, &cancel,
        ).unwrap());
        assert_eq!(SELECTS.get(), 1);
        assert_eq!(unsafe {
            ffi::sqlite3_trace_v2(handle, 0, None, std::ptr::null_mut())
        }, ffi::SQLITE_OK);
        let state = pool.shared.lock_open().unwrap();
        for (index, group) in batch.iter().enumerate() {
            let outcome = state.meta().parity_scrub_state(group.id).unwrap();
            assert_eq!(outcome.is_some_and(|outcome| outcome.unresolved), index >= 2);
        }
        assert_eq!(scan.checkpoint.report.parity_corrupt, batch.len() as u64 - 2);
        drop(state);
        pool.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn cancelled_partial_file_retains_errors_when_resumed_or_restarted() {
        for resume in [false, true] {
            let (_dir, pool) = scrub_pool(1, RaidMode::Raid0);
            let id = pool.create_file("file", 0).unwrap().id;
            pool.write_at(id, 0, &vec![0x41; 2 * STRIPE]).unwrap();
            assert!(pool.scrub_with_repair(false).unwrap().errors.is_empty());
            corrupt_stripe(&pool, (id, 0));

            let cancel = Arc::new(AtomicBool::new(false));
            let cancel_at_read = cancel.clone();
            *pool.shared.backend.read_test_hook.lock().unwrap() = Some(Arc::new(move |_, _| {
                cancel_at_read.store(true, Ordering::Release);
            }));
            let paused = pool
                .scrub_cancellable(
                    ScrubOptions {
                        repair: false,
                        batch_size: 1,
                        ..ScrubOptions::default()
                    },
                    &cancel,
                )
                .unwrap();
            *pool.shared.backend.read_test_hook.lock().unwrap() = None;
            assert!(paused.cancelled && paused.checkpoint_saved);
            assert_eq!(paused.stripes_checked, 1);
            assert_eq!(paused.new_errors, 1);

            let options = ScrubOptions {
                repair: false,
                mode: ScrubMode::Incremental,
                resume,
                ..ScrubOptions::default()
            };
            let report = pool
                .scrub_cancellable(options.clone(), &AtomicBool::new(false))
                .unwrap();
            assert_eq!(report.resumed, resume);
            assert_eq!(report.stripes_checked, 2);
            assert_eq!(report.stripes_corrupt, 1);
            assert_eq!(report.new_errors, u64::from(resume));
            assert_eq!(report.previous_unresolved_errors, u64::from(!resume));

            let next = pool
                .scrub_cancellable(options, &AtomicBool::new(false))
                .unwrap();
            assert_eq!(next.skipped_unchanged_stripes, 0);
            assert_eq!(next.stripes_checked, 2);
            assert_eq!(next.previous_unresolved_errors, 1);
            pool.shutdown_with_mode(false).unwrap();
        }
    }

    #[test]
    fn failed_readback_of_repaired_stripe_stays_unresolved() {
        let (_dir, pool) = scrub_pool(3, RaidMode::Raid5);
        let id = pool.create_file("file", 0).unwrap().id;
        pool.write_at(id, 0, &vec![0x41; STRIPE]).unwrap();
        let damaged = corrupt_stripe(&pool, (id, 0));
        let path = crate::io::shard_path(pool.shared.root(damaged.disk_idx), id);
        let wrote = Arc::new(AtomicBool::new(false));
        let wrote_for_hook = wrote.clone();
        *pool.shared.backend.write_test_hook.lock().unwrap() = Some(Arc::new(move |_, file| {
            if file == id {
                wrote_for_hook.store(true, Ordering::Release);
            }
        }));
        *pool.shared.backend.read_test_hook.lock().unwrap() = Some(Arc::new(move |_, file| {
            if file == id && wrote.swap(false, Ordering::AcqRel) {
                flip_byte(&path, std::fs::metadata(&path).unwrap().len() - 1);
            }
        }));
        let report = pool.scrub().unwrap();
        *pool.shared.backend.write_test_hook.lock().unwrap() = None;
        *pool.shared.backend.read_test_hook.lock().unwrap() = None;
        assert_eq!(report.stripes_corrupt, 1);
        assert_eq!(report.stripes_repaired, 0);
        assert_eq!(report.new_errors, 1);
        assert!(report.errors[0].contains("repair verification"));

        let report = pool
            .scrub_cancellable(
                ScrubOptions {
                    repair: false,
                    mode: ScrubMode::Incremental,
                    ..ScrubOptions::default()
                },
                &AtomicBool::new(false),
            )
            .unwrap();
        assert_eq!(report.skipped_unchanged_stripes, 0);
        assert_eq!(report.stripes_corrupt, 1);
        assert_eq!(report.previous_unresolved_errors, 1);
        pool.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn stage5_checkpoint_resumes_at_batch_boundary_and_rechecks_changed_files() {
        for change_completed_file in [false, true] {
            let (dir, pool) = scrub_pool(1, RaidMode::Raid0);
            let first = pool.create_file("first", 0).unwrap().id;
            let second = pool.create_file("second", 0).unwrap().id;
            for id in [first, second] {
                pool.write_at(id, 0, &vec![0x61; 2 * STRIPE]).unwrap();
            }
            let cancel = Arc::new(AtomicBool::new(false));
            let cancel_at_read = cancel.clone();
            *pool.shared.backend.read_test_hook.lock().unwrap() = Some(Arc::new(move |_, file| {
                if file == first {
                    cancel_at_read.store(true, Ordering::Release);
                }
            }));
            let options = ScrubOptions {
                repair: false,
                batch_size: 2,
                ..ScrubOptions::default()
            };
            let paused = pool.scrub_cancellable(options.clone(), &cancel).unwrap();
            assert!(paused.cancelled && paused.checkpoint_saved);
            assert_eq!(paused.stripes_checked, 2);
            {
                let state = pool.shared.lock_open().unwrap();
                let checkpoint = ScrubCheckpoint::load(state.meta()).unwrap().unwrap();
                assert_eq!(checkpoint.stripe, (first, 1));
            }
            *pool.shared.backend.read_test_hook.lock().unwrap() = None;
            if change_completed_file {
                pool.write_at(first, 0, &vec![0x73; STRIPE]).unwrap();
                corrupt_stripe(&pool, (first, 0));
            }
            pool.shutdown_with_mode(false).unwrap();
            let pool = PoolEngine::open(&[dir.path().join("member-0")]).unwrap();
            let report = pool
                .scrub_cancellable(
                    ScrubOptions {
                        resume: true,
                        ..options
                    },
                    &AtomicBool::new(false),
                )
                .unwrap();
            assert!(report.resumed);
            assert!(!report.cancelled && !report.checkpoint_saved);
            assert_eq!(
                report.stripes_checked,
                if change_completed_file { 6 } else { 4 }
            );
            assert_eq!(report.stripes_corrupt, u64::from(change_completed_file));
            assert!(
                ScrubCheckpoint::load(pool.shared.lock_open().unwrap().meta())
                    .unwrap()
                    .is_none()
            );
            pool.shutdown_with_mode(false).unwrap();
        }
    }

    #[test]
    fn stage5_checkpoint_rejects_changed_membership() {
        let (dir, pool) = scrub_pool(1, RaidMode::Raid0);
        let id = pool.create_file("file", 0).unwrap().id;
        pool.write_at(id, 0, &vec![0x22; 2 * STRIPE]).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_at_read = cancel.clone();
        *pool.shared.backend.read_test_hook.lock().unwrap() = Some(Arc::new(move |_, _| {
            cancel_at_read.store(true, Ordering::Release)
        }));
        let options = ScrubOptions {
            repair: false,
            batch_size: 1,
            ..ScrubOptions::default()
        };
        let paused = pool.scrub_cancellable(options.clone(), &cancel).unwrap();
        assert!(paused.cancelled && paused.checkpoint_saved);
        assert_eq!(paused.stripes_checked, 1);
        *pool.shared.backend.read_test_hook.lock().unwrap() = None;
        pool.shutdown_with_mode(false).unwrap();

        let mut roots = vec![dir.path().join("member-0")];
        let new_member = dir.path().join("member-1");
        crate::PoolEngine::add_member(&dir.path().join("ssd"), &roots, &new_member, false).unwrap();
        roots.push(new_member);
        let pool = PoolEngine::open(&roots).unwrap();
        let report = pool
            .scrub_cancellable(
                ScrubOptions {
                    resume: true,
                    ..options
                },
                &AtomicBool::new(false),
            )
            .unwrap();
        assert!(!report.resumed);
        assert_eq!(report.stripes_checked, 2);
        assert!(
            ScrubCheckpoint::load(pool.shared.lock_open().unwrap().meta())
                .unwrap()
                .is_none()
        );
        pool.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn stage5_cancel_during_first_raid5_repair_leaves_second_stripe_pending() {
        let (_dir, pool) = scrub_pool(3, RaidMode::Raid5);
        let first = pool.create_file("first", 0).unwrap().id;
        let second = pool.create_file("second", 0).unwrap().id;
        for id in [first, second] {
            pool.write_at(id, 0, &vec![0x42; STRIPE]).unwrap();
        }
        let first_before = corrupt_stripe(&pool, (first, 0));
        let second_before = corrupt_stripe(&pool, (second, 0));
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_at_write = cancel.clone();
        *pool.shared.backend.write_test_hook.lock().unwrap() = Some(Arc::new(move |_, file| {
            if file == first {
                cancel_at_write.store(true, Ordering::Release);
            }
        }));
        let options = ScrubOptions {
            batch_size: 2,
            ..ScrubOptions::default()
        };
        let paused = pool.scrub_cancellable(options.clone(), &cancel).unwrap();
        *pool.shared.backend.write_test_hook.lock().unwrap() = None;
        assert!(paused.cancelled && paused.checkpoint_saved);
        assert_eq!(paused.stripes_checked, 1);
        assert_eq!(paused.stripes_corrupt, 1);
        assert_eq!(paused.stripes_repaired, 1);
        {
            let state = pool.shared.lock_open().unwrap();
            let checkpoint = ScrubCheckpoint::load(state.meta()).unwrap().unwrap();
            assert_eq!(checkpoint.stripe, (first, 0));
            assert_ne!(state.extent(first, 0), Some(first_before));
            assert_eq!(state.extent(second, 0), Some(second_before));
        }
        assert!(pool
            .shared
            .read_checked_stripe((second, 0), second_before)
            .is_err());
        let resumed = pool
            .scrub_cancellable(
                ScrubOptions {
                    resume: true,
                    ..options
                },
                &AtomicBool::new(false),
            )
            .unwrap();
        assert!(resumed.resumed && !resumed.cancelled);
        assert_eq!(resumed.stripes_checked, 2);
        assert_eq!(resumed.stripes_corrupt, 2);
        assert_eq!(resumed.stripes_repaired, 2);
        assert!(resumed.errors.is_empty());
        {
            let state = pool.shared.lock_open().unwrap();
            assert!(ScrubCheckpoint::load(state.meta()).unwrap().is_none());
            let repaired = state.extent(second, 0).unwrap();
            assert_ne!(repaired, second_before);
            assert_eq!(
                pool.shared
                    .read_checked_stripe((second, 0), repaired)
                    .unwrap(),
                vec![0x42; STRIPE]
            );
        }
        pool.shutdown_with_mode(false).unwrap();
    }

    fn delete_with_destager_stopped(pool: &PoolEngine, path: &str) {
        pool.delete_path(path).unwrap();
        let state = pool.shared.lock_open().unwrap();
        drop(pool.shared.process_pending_deletes(state).unwrap());
    }

    #[test]
    fn stage4_scrub_reports_and_repairs_data_and_parity_across_hub_layouts() {
        for (members, mode, shared_hub) in [
            (1, RaidMode::Raid0, false),
            (3, RaidMode::Raid5, false),
            (3, RaidMode::Raid5, true),
        ] {
            let (_dir, pool) = scrub_pool(members, mode);
            pool.set_member_hub_groups(
                (0..members as u32)
                    .map(|disk| (disk, if shared_hub { 0 } else { disk }))
                    .collect(),
            );
            let id = pool.create_file("damaged", 0).unwrap().id;
            let data = vec![0x6c; 4 * STRIPE];
            pool.write_at(id, 0, &data).unwrap();
            corrupt_stripe(&pool, (id, 0));

            let raid5 = mode == RaidMode::Raid5;
            if raid5 {
                let state = pool.shared.lock_open().unwrap();
                let group = parity::all_groups(&state.meta().conn)
                    .unwrap()
                    .into_iter()
                    .find(|group| group.stripes.iter().all(|(key, _)| *key != (id, 0)))
                    .unwrap();
                drop(state);
                flip_byte(
                    &pool
                        .shared
                        .root(group.disk as usize)
                        .join("data/parity.par"),
                    group.offset + parity::HEADER_LEN as u64,
                );
            }
            let report = pool.scrub_with_repair(false).unwrap();
            assert_eq!(report.stripes_checked, 4);
            assert_eq!(report.stripes_corrupt, 1);
            assert_eq!(report.parity_checked, if raid5 { 2 } else { 0 });
            assert_eq!(report.parity_corrupt, u64::from(raid5));
            assert_eq!(report.stripes_repaired + report.parity_repaired, 0);
            assert_eq!(report.errors.len(), 1 + usize::from(raid5));

            let repaired = pool.scrub().unwrap();
            assert_eq!(repaired.stripes_corrupt, 1);
            assert_eq!(repaired.parity_corrupt, u64::from(raid5));
            assert_eq!(repaired.stripes_repaired, u64::from(raid5));
            assert_eq!(repaired.parity_repaired, u64::from(raid5));
            assert_eq!(repaired.errors.len(), usize::from(!raid5));
            if raid5 {
                let clean = pool.scrub_with_repair(false).unwrap();
                assert_eq!(clean.stripes_corrupt + clean.parity_corrupt, 0);
                let mut output = vec![0; data.len()];
                assert_eq!(pool.read_at(id, 0, &mut output).unwrap(), data.len());
                assert_eq!(output, data);
            }
            pool.shutdown_with_mode(false).unwrap();
        }
    }

    #[test]
    fn stage4_read_at_completes_while_scrub_io_is_paused() {
        use std::sync::mpsc;

        let (_dir, pool) = scrub_pool(2, RaidMode::Raid0);
        let target = pool.create_file("target", 0).unwrap().id;
        let other = pool.create_file("other", 0).unwrap().id;
        let data = vec![0x4e; STRIPE];
        pool.write_at(target, 0, &data).unwrap();
        pool.write_at(other, 0, &data).unwrap();

        let (entered, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let resume = Mutex::new(Some(resume));
        *pool.shared.backend.read_test_hook.lock().unwrap() = Some(Arc::new(move |_, id| {
            if id == target {
                let resume = resume.lock().unwrap().take();
                if let Some(resume) = resume {
                    entered.send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(10)).unwrap();
                }
            }
        }));
        thread::scope(|scope| {
            let scrub = scope.spawn(|| pool.scrub_with_repair(false).unwrap());
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            let (done, finished) = mpsc::channel();
            let reader_pool = &pool;
            let reader = scope.spawn(move || {
                let mut output = vec![0; STRIPE];
                assert_eq!(reader_pool.read_at(other, 0, &mut output).unwrap(), STRIPE);
                done.send(output).unwrap();
            });
            let start = Instant::now();
            let concurrent_read = finished.recv_timeout(Duration::from_secs(5));
            let elapsed = start.elapsed();
            release.send(()).unwrap();
            reader.join().unwrap();
            assert_eq!(concurrent_read.unwrap(), data);
            assert_eq!(scrub.join().unwrap().stripes_corrupt, 0);
            eprintln!("stage4 concurrent read_at while scrub was paused: {elapsed:?}");
        });
        *pool.shared.backend.read_test_hook.lock().unwrap() = None;
        pool.shutdown_with_mode(false).unwrap();
    }

    #[test]
    fn stage4_scrub_rechecks_deleted_zero_overwritten_and_compacted_extents() {
        for mutation in ["delete", "zero", "overwrite", "compact"] {
            let (_dir, pool) = scrub_pool(1, RaidMode::Raid0);
            let id = pool.create_file("file", 0).unwrap().id;
            pool.write_at(id, 0, &vec![0x27; STRIPE]).unwrap();
            if mutation == "compact" {
                // Leave a stale first frame so compaction moves the live one.
                pool.write_at(id, 0, &vec![0x31; STRIPE]).unwrap();
            }
            let key = (id, 0);
            let original = if mutation == "compact" {
                pool.shared.lock_open().unwrap().extent(id, 0).unwrap()
            } else {
                corrupt_stripe(&pool, key)
            };
            let cancel = AtomicBool::new(false);
            let mut snapshot = pool
                .shared
                .scrub_snapshot(
                    &ScrubOptions {
                        repair: false,
                        ..ScrubOptions::default()
                    },
                    &cancel,
                )
                .unwrap();

            let batch = pool
                .shared
                .load_scrub_stripes(&mut snapshot, 64, None)
                .unwrap()
                .stripes;

            // Publish the mutation between snapshot and the read of its old extent.
            match mutation {
                "delete" => delete_with_destager_stopped(&pool, "file"),
                "zero" => {
                    pool.write_at(id, 0, &vec![0; STRIPE]).unwrap();
                }
                "overwrite" => {
                    pool.write_at(id, 0, &vec![0x58; STRIPE]).unwrap();
                }
                "compact" => {
                    let state = pool.shared.lock_open().unwrap();
                    drop(
                        pool.shared
                            .compact_shard_force(state, id, original.disk_idx, Vec::new())
                            .unwrap(),
                    );
                }
                _ => unreachable!(),
            }
            assert!(pool.shared.read_checked_stripe(key, original).is_err());
            let finding = pool
                .shared
                .scrub_read(ScrubRead::Stripe(key, original), false)
                .unwrap();
            match mutation {
                "delete" | "zero" => assert!(finding.is_none()),
                _ => {
                    let Some(ScrubFinding::Retry(retry_key, current)) = finding else {
                        panic!("changed extent was not scheduled for retry ({mutation})");
                    };
                    assert_eq!(retry_key, key);
                    assert_ne!(current, original);
                    assert!(pool
                        .shared
                        .scrub_read(ScrubRead::Stripe(key, current), true)
                        .unwrap()
                        .is_none());
                }
            }
            assert!(pool
                .shared
                .scrub_stripe_batch(&mut snapshot, &batch, &cancel)
                .unwrap());
            let report = snapshot.checkpoint.report;
            assert_eq!(report.stripes_checked, 1);
            assert_eq!(report.stripes_corrupt, 0, "{mutation}");
            pool.shutdown_with_mode(false).unwrap();
        }
    }

    #[test]
    fn stage4_scrub_discards_candidates_invalidated_before_serial_repair() {
        for delete in [false, true] {
            let (_dir, pool) = scrub_pool(3, RaidMode::Raid5);
            let id = pool.create_file("target", 0).unwrap().id;
            pool.write_at(id, 0, &vec![0x12; STRIPE]).unwrap();
            let old = corrupt_stripe(&pool, (id, 0));
            let group = {
                let state = pool.shared.lock_open().unwrap();
                parity::all_groups(&state.meta().conn)
                    .unwrap()
                    .pop()
                    .unwrap()
            };
            flip_byte(
                &pool
                    .shared
                    .root(group.disk as usize)
                    .join("data/parity.par"),
                group.offset + parity::HEADER_LEN as u64,
            );
            let cancel = AtomicBool::new(false);
            let mut scan = pool
                .shared
                .scrub_snapshot(&ScrubOptions::default(), &cancel)
                .unwrap();
            let stripes = pool
                .shared
                .load_scrub_stripes(&mut scan, 64, None)
                .unwrap()
                .stripes;
            let batch = pool
                .shared
                .lock_open()
                .unwrap()
                .meta()
                .next_scrub_parity_page(&scan.bounds, 0, 64)
                .unwrap();
            let mut queues = ScrubQueues::new();
            for &(key, extent) in &stripes {
                queues
                    .entry(scrub_lane(&scan.hubs, extent.disk_idx))
                    .or_default()
                    .push(ScrubRead::Stripe(key, extent));
            }
            for group in &batch {
                queues
                    .entry(scrub_lane(&scan.hubs, group.disk as usize))
                    .or_default()
                    .push(ScrubRead::Parity(group.clone()));
            }
            let mut findings = pool.shared.inspect_scrub(queues, &scan.hubs).unwrap();
            assert_eq!(findings.len(), 2);
            assert!(findings
                .iter()
                .any(|finding| matches!(finding, ScrubFinding::Stripe(..))));
            assert!(findings
                .iter()
                .any(|finding| matches!(finding, ScrubFinding::Parity(..))));

            // Publish a replacement after the failed read has confirmed the old location.
            let replacement = vec![0x56; STRIPE];
            if delete {
                delete_with_destager_stopped(&pool, "target");
            } else {
                pool.write_at(id, 0, &replacement).unwrap();
            }
            let current = pool.shared.lock_open().unwrap().extent(id, 0);
            assert_ne!(current, Some(old));
            let (wrote, writes) = std::sync::mpsc::channel();
            *pool.shared.backend.write_test_hook.lock().unwrap() =
                Some(Arc::new(move |_, file| {
                    if file == id {
                        wrote.send(()).unwrap();
                    }
                }));
            let groups = findings
                .extract_if(.., |finding| matches!(finding, ScrubFinding::Parity(..)))
                .collect();
            assert!(pool
                .shared
                .finish_stripe_batch(&mut scan, &stripes, findings, &cancel)
                .unwrap());
            assert!(pool
                .shared
                .finish_parity_batch(&mut scan, &batch, groups, &BTreeSet::new(), None, &cancel)
                .unwrap());
            let report = scan.checkpoint.report;
            *pool.shared.backend.write_test_hook.lock().unwrap() = None;
            assert_eq!(report.stripes_corrupt + report.stripes_repaired, 0);
            assert_eq!(report.parity_corrupt + report.parity_repaired, 0);
            assert!(report.errors.is_empty());
            assert!(writes.try_recv().is_err());
            assert_eq!(pool.shared.lock_open().unwrap().extent(id, 0), current);
            if !delete {
                let mut output = vec![0; STRIPE];
                assert_eq!(pool.read_at(id, 0, &mut output).unwrap(), STRIPE);
                assert_eq!(output, replacement);
            }
            pool.shutdown_with_mode(false).unwrap();
        }
    }

    #[test]
    fn stage4_scrub_measures_member_and_hub_parallelism() {
        use std::sync::atomic::AtomicUsize;

        for (members, shared_hub) in [(1, false), (3, true), (3, false)] {
            let (_dir, pool) = scrub_pool(members, RaidMode::Raid0);
            let id = pool.create_file("timed", 0).unwrap().id;
            pool.write_at(id, 0, &vec![0x52; 48 * STRIPE]).unwrap();
            if shared_hub {
                pool.set_member_hub_groups((0..members as u32).map(|disk| (disk, 0)).collect());
            }
            let active = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let peak_worker = Arc::clone(&peak);
            let first_reads = Mutex::new(BTreeSet::new());
            let ready = Condvar::new();
            *pool.shared.backend.read_test_hook.lock().unwrap() =
                Some(Arc::new(move |disk, file| {
                    if file == id {
                        let running = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak_worker.fetch_max(running, Ordering::SeqCst);
                        if !shared_hub && members > 1 {
                            let mut disks = first_reads.lock().unwrap();
                            if disks.insert(disk) {
                                ready.notify_all();
                                let (disks, timeout) = ready
                                    .wait_timeout_while(disks, Duration::from_secs(2), |disks| {
                                        disks.len() < members
                                    })
                                    .unwrap();
                                drop(disks);
                                if timeout.timed_out() {
                                    active.fetch_sub(1, Ordering::SeqCst);
                                    return;
                                }
                            }
                        }
                        thread::sleep(Duration::from_millis(4));
                        active.fetch_sub(1, Ordering::SeqCst);
                    }
                }));
            let start = Instant::now();
            let report = pool.scrub_with_repair(false).unwrap();
            let elapsed = start.elapsed();
            let peak = peak.load(Ordering::SeqCst);
            *pool.shared.backend.read_test_hook.lock().unwrap() = None;
            assert_eq!(report.stripes_checked, 48);
            assert_eq!(report.stripes_corrupt, 0);
            assert_eq!(peak, if shared_hub { 1 } else { members });
            eprintln!("stage4 scrub: members={members} shared_hub={shared_hub} peak={peak} elapsed={elapsed:?}");
            pool.shutdown_with_mode(false).unwrap();
        }
    }

    #[test]
    fn raid5_scrub_repairs_compressed_stripe_and_queues_stale_frame() {
        // M-05 contract: scrub must reconstruct a damaged compressed RAID5 stripe,
        // store the repair using the pool compression policy, and queue its stale
        // physical frame for compaction so the replaced copy can be reclaimed.
        let dir = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..3)
            .map(|index| dir.path().join(format!("member-{index}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                stripe_size: STRIPE,
                raid_mode: RaidMode::Raid5,
                allow_shared_device_for_test: true,
                cache_mode: CacheMode::WriteBack,
                max_cache_bytes: 0,
                compression: CompressionCodec::Zstd,
                reserve_percent: 0,
                meta_dir: Some(dir.path().join("ssd")),
                ..PoolInitOptions::default()
            },
        )
        .unwrap();

        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        let id = pool.create_file("compressed.bin", 0).unwrap().id;
        let expected = vec![0x5a; STRIPE];
        assert_eq!(pool.write_at(id, 0, &expected).unwrap(), STRIPE);
        pool.flush_file(id).unwrap();

        let old_extent = {
            let state = pool.shared.lock_open().unwrap();
            state.meta().extent((id, 0)).unwrap()
        };
        assert_eq!(old_extent.codec, StoredCodec::Zstd);
        let shard_root = pool
            .members
            .iter()
            .find(|(member_id, _, _)| *member_id as usize == old_extent.disk_idx)
            .unwrap()
            .1
            .clone();
        let shard = crate::io::shard_path(&shard_root, id);
        pool.shutdown().unwrap();

        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&shard)
            .unwrap();
        let corrupt_at = old_extent.disk_offset + (old_extent.stored_len / 2) as u64;
        file.seek(SeekFrom::Start(corrupt_at)).unwrap();
        let mut byte = [0];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xff;
        file.seek(SeekFrom::Start(corrupt_at)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let pool = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                destage_grace_ms: Some(60_000),
                ..PoolOpenOptions::default()
            },
        )
        .unwrap();
        stop_destager(&pool);

        let report = pool.scrub().unwrap();
        assert_eq!(report.stripes_corrupt, 1);
        assert_eq!(report.stripes_repaired, 1);
        assert!(report.errors.is_empty(), "scrub errors: {:?}", report.errors);

        {
            let state = pool.shared.lock_open().unwrap();
            let repaired = state.meta().extent((id, 0)).unwrap();
            assert_eq!(repaired.codec, StoredCodec::Zstd);
            assert_ne!(repaired.disk_offset, old_extent.disk_offset);
            assert!(
                state.compact.contains_key(&(id, old_extent.disk_idx)),
                "replaced stripe frame was not queued for compaction"
            );
        }

        let mut actual = vec![0; STRIPE];
        assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), STRIPE);
        assert_eq!(actual, expected);
        pool.shutdown_with_mode(false).unwrap();
    }
}
