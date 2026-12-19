use crate::PoolOpenOptions;
use std::{io, path::PathBuf};

#[derive(Clone, Copy, Debug)]
pub struct ShutdownOptions {
    pub drain: bool,
}

impl Default for ShutdownOptions {
    fn default() -> Self {
        Self { drain: true }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ShutdownReport {
    pub v5_pending_stripes: Option<u64>,
    pub local_synced: bool,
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
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub v5: Option<crate::v5::VerificationReport>,
    pub stripes_checked: u64,
    pub stripes_corrupt: u64,
    pub stripes_repaired: u64,
    pub parity_checked: u64,
    pub parity_corrupt: u64,
    pub parity_repaired: u64,
    pub parity_degraded: u64,
    pub errors: Vec<String>,
    pub cancelled: bool,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub v5: Option<crate::v5::VerificationReport>,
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
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransferProgress {
    pub moved_stripes: u64,
    pub total_stripes: u64,
    pub moved_bytes: u64,
    pub total_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MemberTarget {
    Id(u32),
    Path(PathBuf),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RemoveSummary {
    pub removed_member_id: u32,
    pub moved_stripes: u64,
    pub moved_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RebalanceSummary {
    pub moved_stripes: u64,
    pub moved_bytes: u64,
    pub compacted_shards: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransferReport {
    pub moved_stripes: u64,
    pub moved_bytes: u64,
    pub removed_member_id: Option<u32>,
    pub compacted_shards: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MaintenancePreflightReport {
    pub movable: bool,
    pub required_bytes: u64,
    pub available_bytes: u64,
    pub extra_space_needed_bytes: u64,
    pub blocking_parity_groups: usize,
    pub missing_independent_members: usize,
    pub reasons: Vec<String>,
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
