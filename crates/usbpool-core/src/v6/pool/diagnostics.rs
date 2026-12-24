//! Optional cumulative I/O diagnostics shared with the WinFsp mount.
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

static ENABLED: AtomicBool = AtomicBool::new(false);

/// Enable timing collection for existing and future mounts in this process.
pub fn set_enabled(enabled: bool) {
    ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn capture_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// Bucket 0 is 0 us. Bucket i contains 2^(i-1)..=2^i-1 us.
const BUCKETS: usize = 65;

#[derive(Clone)]
pub struct Histogram {
    count: u64,
    total_ns: u128,
    max_ns: u64,
    buckets: [u64; BUCKETS],
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            count: 0,
            total_ns: 0,
            max_ns: 0,
            buckets: [0; BUCKETS],
        }
    }
}

impl Histogram {
    pub fn record(&mut self, elapsed: std::time::Duration) {
        let ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
        let us = ns / 1_000;
        self.buckets[(u64::BITS - us.leading_zeros()) as usize] += 1;
        self.count += 1;
        self.total_ns += u128::from(ns);
        self.max_ns = self.max_ns.max(ns);
    }

    pub fn snapshot(&self, operation: &'static str) -> TimingRow {
        let percentile = |percent: u128| {
            let rank = (u128::from(self.count) * percent).div_ceil(100);
            let mut seen = 0;
            for (index, count) in self.buckets.iter().enumerate() {
                seen += count;
                if u128::from(seen) >= rank {
                    let upper = 2_u128.pow(index as u32) - 1;
                    return (upper as u64).min(self.max_ns / 1_000);
                }
            }
            0
        };
        TimingRow {
            operation,
            count: self.count,
            total_us: self.total_ns as f64 / 1_000.0,
            max_us: self.max_ns as f64 / 1_000.0,
            p50_us: percentile(50),
            p95_us: percentile(95),
            p99_us: percentile(99),
            bucket_counts: self.buckets.to_vec(),
            drain_reason: None,
            batch_files: 0,
            batch_clusters: 0,
            batch_rows: 0,
            batch_open_files_included: 0,
            batch_open_files_excluded: 0,
            drain_batches_all: 0,
            drain_batches_prefer_closed: 0,
        }
    }
}

#[derive(Serialize)]
pub struct TimingRow {
    pub operation: &'static str,
    pub count: u64,
    pub total_us: f64,
    pub max_us: f64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub bucket_counts: Vec<u64>,
    pub drain_reason: Option<&'static str>,
    pub batch_files: u64,
    pub batch_clusters: u64,
    pub batch_rows: u64,
    pub batch_open_files_included: u64,
    pub batch_open_files_excluded: u64,
    pub drain_batches_all: u64,
    pub drain_batches_prefer_closed: u64,
}

#[derive(Default)]
pub(in crate::v6) struct BatchSize {
    pub files: u64,
    pub clusters: u64,
    pub rows: u64,
    pub open_files_included: u64,
    pub open_files_excluded: u64,
    pub all_batches: u64,
    pub prefer_closed_batches: u64,
}

type Key = (&'static str, Option<&'static str>);

#[derive(Default)]
pub(in crate::v6) struct Timings {
    samples: Mutex<BTreeMap<Key, (Histogram, BatchSize)>>,
    follow_process_setting: bool,
}

impl Timings {
    pub fn for_mount() -> Self {
        Self { follow_process_setting: true, ..Self::default() }
    }

    pub fn collecting(&self) -> bool {
        !self.follow_process_setting || enabled()
    }

    pub fn snapshot(&self) -> Vec<TimingRow> {
        self.samples
            .lock()
            .unwrap()
            .iter()
            .map(|(&(operation, reason), (histogram, batch))| {
                let mut row = histogram.snapshot(operation);
                row.drain_reason = reason;
                row.batch_files = batch.files;
                row.batch_clusters = batch.clusters;
                row.batch_rows = batch.rows;
                row.batch_open_files_included = batch.open_files_included;
                row.batch_open_files_excluded = batch.open_files_excluded;
                row.drain_batches_all = batch.all_batches;
                row.drain_batches_prefer_closed = batch.prefer_closed_batches;
                row
            })
            .collect()
    }
}

pub(in crate::v6) struct Timer {
    timings: Arc<Timings>,
    key: Key,
    start: Instant,
    pub batch: BatchSize,
}

impl Drop for Timer {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let mut timings = self.timings.samples.lock().unwrap();
        let (histogram, batch) = timings.entry(self.key).or_default();
        histogram.record(elapsed);
        batch.files += self.batch.files;
        batch.clusters += self.batch.clusters;
        batch.rows += self.batch.rows;
        batch.open_files_included += self.batch.open_files_included;
        batch.open_files_excluded += self.batch.open_files_excluded;
        batch.all_batches += self.batch.all_batches;
        batch.prefer_closed_batches += self.batch.prefer_closed_batches;
    }
}

pub(in crate::v6) fn event(
    timings: &Option<Arc<Timings>>,
    operation: &'static str,
    reason: Option<&'static str>,
) {
    if let Some(timings) = timings.as_ref().filter(|timings| timings.collecting()) {
        let mut rows = timings.samples.lock().unwrap();
        rows.entry((operation, reason))
            .or_default()
            .0
            .record(std::time::Duration::ZERO);
    }
}

pub(in crate::v6) fn time(
    timings: &Option<Arc<Timings>>,
    operation: &'static str,
    reason: Option<&'static str>,
) -> Option<Timer> {
    timings.as_ref().filter(|timings| timings.collecting()).map(|timings| Timer {
        timings: Arc::clone(timings),
        key: (operation, reason),
        start: Instant::now(),
        batch: BatchSize::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn histogram_counts_and_percentiles_follow_fixed_buckets() {
        let mut histogram = Histogram::default();
        let empty = histogram.snapshot("test");
        assert_eq!(
            (empty.count, empty.p50_us, empty.p95_us, empty.p99_us),
            (0, 0, 0, 0)
        );
        for (micros, count) in [(0, 1), (2, 49), (8, 45), (32, 4), (128, 1)] {
            for _ in 0..count {
                histogram.record(Duration::from_micros(micros));
            }
        }
        histogram.record(Duration::from_nanos(500));

        let row = histogram.snapshot("test");
        assert_eq!(row.count, 101);
        assert_eq!(row.total_us, 714.5);
        assert_eq!(row.max_us, 128.0);
        assert_eq!((row.p50_us, row.p95_us, row.p99_us), (3, 15, 63));
        assert_eq!(row.bucket_counts.len(), BUCKETS);
        assert_eq!(row.bucket_counts.iter().sum::<u64>(), row.count);
        assert_eq!(row.bucket_counts[0], 2);
        assert_eq!(row.bucket_counts[2], 49);
        assert_eq!(row.bucket_counts[4], 45);
        assert_eq!(row.bucket_counts[6], 4);
        assert_eq!(row.bucket_counts[8], 1);
    }

    #[test]
    fn mounted_timing_follows_live_setting() {
        let timings = Some(Arc::new(Timings::for_mount()));
        let previous = enabled();
        set_enabled(false);
        let before = time(&timings, "write", None);
        set_enabled(true);
        drop(time(&timings, "write", None));
        set_enabled(false);
        event(&timings, "disabled", None);
        let after = time(&timings, "write", None);
        set_enabled(previous);

        assert!(before.is_none());
        assert!(after.is_none());
        let rows = timings.unwrap().snapshot();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].count, 1);
    }

    #[test]
    fn timing_is_opt_in_and_accumulates_batches_by_reason() {
        assert!(time(&None, "batch", Some("foreground")).is_none());

        let timings = Some(Arc::<Timings>::default());
        assert!(timings.as_ref().unwrap().snapshot().is_empty());
        for files in [2, 3] {
            let mut timer = time(&timings, "batch", Some("foreground")).unwrap();
            timer.batch = BatchSize {
                files,
                clusters: 2 * files,
                rows: 1,
                ..BatchSize::default()
            };
        }
        drop(time(&timings, "batch", Some("background")).unwrap());

        let rows = timings.unwrap().snapshot();
        assert_eq!(rows.len(), 2);
        let background = &rows[0];
        assert_eq!(background.drain_reason, Some("background"));
        assert_eq!((background.count, background.batch_files), (1, 0));
        let foreground = &rows[1];
        assert_eq!(foreground.drain_reason, Some("foreground"));
        assert_eq!(foreground.count, 2);
        assert_eq!(
            (
                foreground.batch_files,
                foreground.batch_clusters,
                foreground.batch_rows
            ),
            (5, 10, 2),
        );
    }
}
