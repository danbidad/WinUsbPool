use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Debug, Default)]
pub struct DiskStats {
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
    pub read_ops: AtomicU64,
    pub write_ops: AtomicU64,
    pub write_latency_ewma_us: AtomicU64,
    pub read_latency_ewma_us: AtomicU64,
    pub pending_ops: AtomicU64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DiskStatsSnapshot {
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub read_ops: u64,
    pub write_ops: u64,
    pub write_latency_ewma_us: u64,
    pub read_latency_ewma_us: u64,
    pub pending_ops: u64,
}

#[derive(Debug, Default)]
pub struct PoolStats {
    pub disks: Vec<DiskStats>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PoolStatsSnapshot {
    pub disks: Vec<DiskStatsSnapshot>,
    pub tail_bytes_read: u64,
    pub tail_bytes_written: u64,
    pub stage_bytes_read: u64,
    pub stage_bytes_written: u64,
    pub destaged_bytes: u64,
    pub ram_cache_cap_bytes: u64,
    pub ram_dirty_bytes: u64,
    pub ram_clean_bytes: u64,
    pub ram_dirty_stripes: u64,
    pub ram_tail_bytes: u64,
    pub ram_clean_hits: u64,
    pub stage_cache_cap_bytes: u64,
    pub pending_tail_bytes: u64,
    pub pending_drain_bytes: u64,
    pub pending_stage_bytes: u64,
    pub clean_cache_bytes: u64,
    pub clean_cache_hits: u64,
    pub pending_dirty_stripes: u64,
    pub logical_usb_bytes: u64,
    pub physical_usb_bytes: u64,
    pub zero_stripes_skipped: u64,
    pub incompressible_files_skipped: u64,
    pub hot_files_count: u64,
    pub hot_tier_bytes: u64,
    pub reserved_usb_bytes: u64,
}

impl PoolStats {
    pub fn new(disks: usize) -> Self {
        Self {
            disks: (0..disks).map(|_| DiskStats::default()).collect(),
        }
    }

    pub fn snapshot(&self) -> PoolStatsSnapshot {
        PoolStatsSnapshot {
            disks: self
                .disks
                .iter()
                .map(|disk| DiskStatsSnapshot {
                    bytes_read: disk.bytes_read.load(Relaxed),
                    bytes_written: disk.bytes_written.load(Relaxed),
                    read_ops: disk.read_ops.load(Relaxed),
                    write_ops: disk.write_ops.load(Relaxed),
                    write_latency_ewma_us: disk.write_latency_ewma_us.load(Relaxed),
                    read_latency_ewma_us: disk.read_latency_ewma_us.load(Relaxed),
                    pending_ops: disk.pending_ops.load(Relaxed),
                })
                .collect(),
            ..PoolStatsSnapshot::default()
        }
    }
}
