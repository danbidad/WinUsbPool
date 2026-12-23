//! Statistics for the slab engine.

/// Sizes of active compressed units, excluding parity and slab metadata.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct CompressionStats {
    pub compressed_logical_bytes: u64,
    pub compressed_stored_bytes: u64,
    /// Encoded bytes including frame headers, excluding slot padding.
    pub compressed_payload_bytes: u64,
}

/// Cumulative file and member I/O bytes since the pool was opened.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PoolIoCounters {
    pub file_read_bytes: u64,
    pub file_written_bytes: u64,
    pub usb_read_bytes: u64,
    pub usb_written_bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct PoolStatsSnapshot {
    pub staged_bytes: u64,
    pub slabs_large: u64,
    pub slabs_small: u64,
    pub large_used_bytes: u64,
    pub small_used_bytes: u64,
    pub dirty_write_intent_rows: u64,
    pub compacted_slabs: u64,
    pub logical_usb_bytes: u64,
    pub physical_usb_bytes: u64,
    pub compression: CompressionStats,
    pub disks: Vec<DiskStatsSnapshot>,
    pub stats_incomplete: bool,
    pub last_stats_error: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct DiskStatsSnapshot {
    pub member_id: u32,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub read_ops: u64,
    pub write_ops: u64,
    pub sync_ops: u64,
}
