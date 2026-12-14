use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Debug, Default)]
pub struct DiskStats {
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
    pub read_ops: AtomicU64,
    pub write_ops: AtomicU64,
    pub write_latency_ewma_us: AtomicU64,
    pub read_latency_ewma_us: AtomicU64,
    pub write_throughput_ewma_bps: AtomicU64,
    pub read_throughput_ewma_bps: AtomicU64,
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
    pub write_throughput_ewma_bps: u64,
    pub read_throughput_ewma_bps: u64,
    pub pending_ops: u64,
}

#[derive(Debug, Default)]
pub struct CodecCompressionStats {
    pub input_bytes: AtomicU64,
    pub stored_bytes: AtomicU64,
    pub encode_time_ns: AtomicU64,
    pub stripes_compressed: AtomicU64,
    pub stripes_incompressible: AtomicU64,
    pub stripes_skipped: AtomicU64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct CodecCompressionStatsSnapshot {
    pub input_bytes: u64,
    pub stored_bytes: u64,
    /// Elapsed time of nonzero batches, including speculative encoding and policy checks.
    pub encode_time_ns: u64,
    pub stripes_compressed: u64,
    pub stripes_incompressible: u64,
    /// Stripes stored raw by the skip policy, including discarded speculative results.
    pub stripes_skipped: u64,
}

impl CodecCompressionStats {
    pub(crate) fn record_batch(&self, batch: CodecCompressionStatsSnapshot) {
        self.input_bytes.fetch_add(batch.input_bytes, Relaxed);
        self.stored_bytes.fetch_add(batch.stored_bytes, Relaxed);
        self.encode_time_ns.fetch_add(batch.encode_time_ns, Relaxed);
        self.stripes_compressed
            .fetch_add(batch.stripes_compressed, Relaxed);
        self.stripes_incompressible
            .fetch_add(batch.stripes_incompressible, Relaxed);
        self.stripes_skipped
            .fetch_add(batch.stripes_skipped, Relaxed);
    }

    fn snapshot(&self) -> CodecCompressionStatsSnapshot {
        CodecCompressionStatsSnapshot {
            input_bytes: self.input_bytes.load(Relaxed),
            stored_bytes: self.stored_bytes.load(Relaxed),
            encode_time_ns: self.encode_time_ns.load(Relaxed),
            stripes_compressed: self.stripes_compressed.load(Relaxed),
            stripes_incompressible: self.stripes_incompressible.load(Relaxed),
            stripes_skipped: self.stripes_skipped.load(Relaxed),
        }
    }
}

/// Cumulative full-stripe encoding statistics for this open pool.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct CompressionStatsSnapshot {
    pub lz4: CodecCompressionStatsSnapshot,
    pub zstd: CodecCompressionStatsSnapshot,
    /// Zero stripes handled by the encoder. Metadata-only preallocation is
    /// reflected separately in `PoolStatsSnapshot::zero_stripes_skipped`.
    pub zero_stripes: u64,
    pub zero_input_bytes: u64,
}

#[derive(Debug, Default)]
pub struct PoolStats {
    pub disks: Vec<DiskStats>,
    pub lz4: CodecCompressionStats,
    pub zstd: CodecCompressionStats,
    pub zero_stripes_encoded: AtomicU64,
    pub zero_input_bytes: AtomicU64,
    pub ssd_read_requested_bytes: AtomicU64,
    pub ssd_file_read_bytes: AtomicU64,
    pub ssd_verified_bytes: AtomicU64,
    pub ssd_cache_hit_bytes: AtomicU64,
    pub client_bytes_read: AtomicU64,
    pub client_bytes_written: AtomicU64,
}

#[derive(Clone, Debug, Default, Eq)]
pub struct PoolStatsSnapshot {
    pub disks: Vec<DiskStatsSnapshot>,
    pub compression: CompressionStatsSnapshot,
    pub tail_bytes_read: u64,
    pub tail_bytes_written: u64,
    pub stage_bytes_read: u64,
    pub stage_bytes_written: u64,
    /// Compatibility alias for `ssd_read_requested_bytes`.
    pub ssd_read_bytes: u64,
    /// Logical bytes requested through the stage and local tail read paths.
    pub ssd_read_requested_bytes: u64,
    /// Payload bytes read from stage and local tail files.
    pub ssd_file_read_bytes: u64,
    /// Payload bytes subjected to a checksum, including mismatches.
    pub ssd_verified_bytes: u64,
    /// Logical bytes served by the verified stage cache or the tail LRU.
    pub ssd_cache_hit_bytes: u64,
    /// Logical bytes returned to filesystem clients through pool reads.
    pub client_bytes_read: u64,
    /// Logical bytes accepted from filesystem clients through pool writes.
    pub client_bytes_written: u64,
    pub destaged_bytes: u64,
    pub ram_cache_cap_bytes: u64,
    pub ram_dirty_bytes: u64,
    pub ram_clean_bytes: u64,
    pub ram_dirty_stripes: u64,
    pub ram_tail_bytes: u64,
    pub ram_clean_hits: u64,
    /// RAID 0 stripe reads served from legacy shards without a verifiable frame.
    pub legacy_unverified_reads: u64,
    pub stage_cache_cap_bytes: u64,
    pub pending_tail_bytes: u64,
    pub pending_drain_bytes: u64,
    pub pending_stage_bytes: u64,
    pub clean_cache_bytes: u64,
    pub clean_cache_hits: u64,
    pub pending_dirty_stripes: u64,
    pub logical_usb_bytes: u64,
    /// Active stripe and single-copy pack payload bytes used for compression metrics.
    pub payload_usb_bytes: u64,
    /// Active stripe frame headers and the original shard file hints.
    pub stripe_header_usb_bytes: u64,
    /// Active RAID 5 parity bytes, including parity frame headers.
    pub parity_usb_bytes: u64,
    /// Active pack headers and replica costs beyond the single-copy payload.
    pub pack_overhead_usb_bytes: u64,
    /// Active USB bytes including storage format and protection overhead.
    pub active_protected_usb_bytes: u64,
    /// USB bytes awaiting compaction or removal.
    pub pending_reclaim_usb_bytes: u64,
    /// Active and reclaimable USB file lengths combined.
    pub allocated_usb_bytes: u64,
    /// Compatibility alias for `active_protected_usb_bytes` in pool engine stats.
    pub physical_usb_bytes: u64,
    pub zero_stripes_skipped: u64,
    pub incompressible_files_skipped: u64,
    pub hot_files_count: u64,
    pub hot_tier_bytes: u64,
    pub reserved_usb_bytes: u64,
    /// Active members holding the latest metadata snapshot.
    pub metadata_backup_replicas: u32,
    /// Target number of active members holding the latest metadata snapshot.
    pub metadata_backup_target_replicas: u32,
    /// Whether usage collection failed for this snapshot.
    pub stats_incomplete: bool,
    pub last_stats_error: Option<String>,
    /// Time of the most recent successful usage collection, in Unix milliseconds.
    pub last_complete_stats_unix_ms: Option<u64>,
    /// Counts observations of an unchanged snapshot and is excluded from equality.
    pub stats_cache_hits: u64,
    pub stats_recomputes: u64,
}

impl PartialEq for PoolStatsSnapshot {
    fn eq(&self, other: &Self) -> bool {
        // Keep the list exhaustive so new fields must choose how they affect equality.
        macro_rules! compare {
            ($($field:ident),+ $(,)?) => {{
                let Self { $($field,)+ stats_cache_hits: _ } = self;
                $($field == &other.$field)&&+
            }};
        }
        compare!(
            disks,
            compression,
            tail_bytes_read,
            tail_bytes_written,
            stage_bytes_read,
            stage_bytes_written,
            ssd_read_bytes,
            ssd_read_requested_bytes,
            ssd_file_read_bytes,
            ssd_verified_bytes,
            ssd_cache_hit_bytes,
            client_bytes_read,
            client_bytes_written,
            destaged_bytes,
            ram_cache_cap_bytes,
            ram_dirty_bytes,
            ram_clean_bytes,
            ram_dirty_stripes,
            ram_tail_bytes,
            ram_clean_hits,
            legacy_unverified_reads,
            stage_cache_cap_bytes,
            pending_tail_bytes,
            pending_drain_bytes,
            pending_stage_bytes,
            clean_cache_bytes,
            clean_cache_hits,
            pending_dirty_stripes,
            logical_usb_bytes,
            payload_usb_bytes,
            stripe_header_usb_bytes,
            parity_usb_bytes,
            pack_overhead_usb_bytes,
            active_protected_usb_bytes,
            pending_reclaim_usb_bytes,
            allocated_usb_bytes,
            physical_usb_bytes,
            zero_stripes_skipped,
            incompressible_files_skipped,
            hot_files_count,
            hot_tier_bytes,
            reserved_usb_bytes,
            metadata_backup_replicas,
            metadata_backup_target_replicas,
            stats_incomplete,
            last_stats_error,
            last_complete_stats_unix_ms,
            stats_recomputes,
        )
    }
}

impl PoolStatsSnapshot {
    pub fn compression_ratio(&self) -> f64 {
        if self.payload_usb_bytes == 0 {
            return 1.0;
        }
        self.logical_usb_bytes as f64 / self.payload_usb_bytes as f64
    }

    pub fn compression_saved_percent(&self) -> f64 {
        if self.logical_usb_bytes == 0 {
            return 0.0;
        }
        let saved = self
            .logical_usb_bytes
            .saturating_sub(self.payload_usb_bytes);
        100.0 * saved as f64 / self.logical_usb_bytes as f64
    }

    pub fn storage_overhead_percent(&self) -> f64 {
        if self.logical_usb_bytes == 0 {
            return 0.0;
        }
        let excess = self
            .active_protected_usb_bytes
            .saturating_sub(self.logical_usb_bytes);
        100.0 * excess as f64 / self.logical_usb_bytes as f64
    }
}

impl PoolStats {
    pub fn new(disks: usize) -> Self {
        Self {
            disks: (0..disks).map(|_| DiskStats::default()).collect(),
            ..Self::default()
        }
    }

    pub(crate) fn record_ssd_read(
        &self,
        requested: u64,
        file_read: u64,
        verified: u64,
        cache_hit: u64,
    ) {
        self.ssd_read_requested_bytes.fetch_add(requested, Relaxed);
        if file_read != 0 {
            self.ssd_file_read_bytes.fetch_add(file_read, Relaxed);
        }
        if verified != 0 {
            self.ssd_verified_bytes.fetch_add(verified, Relaxed);
        }
        if cache_hit != 0 {
            self.ssd_cache_hit_bytes.fetch_add(cache_hit, Relaxed);
        }
    }

    pub(crate) fn record_client_read(&self, bytes: u64) {
        if bytes != 0 {
            self.client_bytes_read.fetch_add(bytes, Relaxed);
        }
    }

    pub(crate) fn record_client_write(&self, bytes: u64) {
        if bytes != 0 {
            self.client_bytes_written.fetch_add(bytes, Relaxed);
        }
    }

    pub fn snapshot(&self) -> PoolStatsSnapshot {
        let ssd_read_requested_bytes = self.ssd_read_requested_bytes.load(Relaxed);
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
                    write_throughput_ewma_bps: disk.write_throughput_ewma_bps.load(Relaxed),
                    read_throughput_ewma_bps: disk.read_throughput_ewma_bps.load(Relaxed),
                    pending_ops: disk.pending_ops.load(Relaxed),
                })
                .collect(),
            compression: CompressionStatsSnapshot {
                lz4: self.lz4.snapshot(),
                zstd: self.zstd.snapshot(),
                zero_stripes: self.zero_stripes_encoded.load(Relaxed),
                zero_input_bytes: self.zero_input_bytes.load(Relaxed),
            },
            ssd_read_bytes: ssd_read_requested_bytes,
            ssd_read_requested_bytes,
            ssd_file_read_bytes: self.ssd_file_read_bytes.load(Relaxed),
            ssd_verified_bytes: self.ssd_verified_bytes.load(Relaxed),
            ssd_cache_hit_bytes: self.ssd_cache_hit_bytes.load(Relaxed),
            client_bytes_read: self.client_bytes_read.load(Relaxed),
            client_bytes_written: self.client_bytes_written.load(Relaxed),
            ..PoolStatsSnapshot::default()
        }
    }
}
