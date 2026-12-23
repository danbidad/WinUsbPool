use crate::PoolOpenOptions;
use std::io;

#[derive(Clone, Copy, Debug)]
pub struct ShutdownOptions {
    pub drain: bool,
    pub backup_snapshot: bool,
}

impl Default for ShutdownOptions {
    fn default() -> Self {
        Self {
            drain: true,
            backup_snapshot: false,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ShutdownReport {
    pub pending_stage_bytes: u64,
    pub snapshot_backed_up: bool,
    pub local_synced: bool,
    pub local_sync_error: Option<String>,
    pub detached_workers: usize,
}

#[derive(Clone, Debug)]
pub struct PoolOpenAccess {
    pub(crate) options: PoolOpenOptions,
    pub(crate) read_only: bool,
}

impl PoolOpenOptions {
    /// Select access independently of whether missing members are allowed.
    pub fn with_read_only(self, read_only: bool) -> PoolOpenAccess {
        PoolOpenAccess {
            options: self,
            read_only,
        }
    }
}

impl From<PoolOpenOptions> for PoolOpenAccess {
    fn from(options: PoolOpenOptions) -> Self {
        options.with_read_only(false)
    }
}

#[derive(Debug, Default, Clone, Eq, PartialEq, serde::Serialize)]
pub struct ScrubReport {
    pub stripes_checked: u64,
    pub stripes_corrupt: u64,
    pub stripes_repaired: u64,
    pub parity_checked: u64,
    pub parity_corrupt: u64,
    pub parity_repaired: u64,
    pub parity_degraded: u64,
    pub mirror_checked: u64,
    pub mirror_corrupt: u64,
    pub mirror_repaired: u64,
    pub mirror_degraded: u64,
    pub mirror_unrecoverable: u64,
    pub errors: Vec<String>,
    pub cancelled: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct ResyncReport {
    pub completed_rows: u64,
    pub remaining_dirty_rows: u64,
    pub failed_rows: u64,
    pub lost_ranges: Vec<LostRange>,
    pub faults: Vec<String>,
    pub complete: bool,
}

impl ResyncReport {
    pub(crate) fn completed_count(self) -> crate::Result<u64> {
        if self.complete {
            return Ok(self.completed_rows);
        }
        Err(crate::PoolError::PoolFaulted(format!(
            "recovery incomplete ({} completed, {} dirty, {} failed): {}",
            self.completed_rows,
            self.remaining_dirty_rows,
            self.failed_rows,
            self.faults.join(" / ")
        )))
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub enum LostRangeKind {
    #[default]
    Missing,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct LostRange {
    pub file_id: u64,
    pub path: String,
    pub offset: u64,
    pub len: u64,
    pub kind: LostRangeKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum FileRecoveryStatus {
    Recovered,
    PartialLoss,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct FileRecoveryReport {
    pub file_id: u64,
    pub path: String,
    pub size: u64,
    pub status: FileRecoveryStatus,
    pub evidence_gen: Option<u64>,
    pub lost_bytes: Option<u64>,
    pub lost_ranges: Vec<LostRange>,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct RebuildReport {
    pub dry_run: bool,
    pub estimated_meta_bytes: u64,
    pub recovered_files: u64,
    pub partial_files: u64,
    pub missing_members: Vec<u32>,
    pub lost_bytes: u64,
    pub lost_ranges: Vec<LostRange>,
    pub file_reports: Vec<FileRecoveryReport>,
    pub unprotected_stripes: u64,
    pub unrecoverable_files: u64,
    pub recovered_stripes: u64,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct RebuildOptions {
    pub force: bool,
    pub dry_run: bool,
}
impl RebuildReport {
    /// Serialize this report to a JSON writer.
    pub fn write_json(&self, writer: impl io::Write) -> serde_json::Result<()> {
        serde_json::to_writer(writer, self)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ScrubOptions {
    pub repair: bool,
}

impl Default for ScrubOptions {
    fn default() -> Self {
        Self { repair: true }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemberStatus {
    pub member_id: u32,
    pub connected: bool,
    pub stale: bool,
    pub member_gen: Option<u64>,
    pub pool_gen: u64,
}
