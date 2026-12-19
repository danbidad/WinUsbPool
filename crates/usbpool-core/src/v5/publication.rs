use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;

use serde::Serialize;

use crate::common::flight::IoFlightRecorder;
use crate::stats::{duration_us, DiskStats, DiskStatsSnapshot};
use crate::Result;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Target {
    Data,
    Parity,
    Log,
    Index,
    Stage,
    #[cfg(test)]
    Reclaim,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Point {
    Write,
    Sync,
    Apply,
    Clean,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Event<'a> {
    pub target: Target,
    pub point: Point,
    pub member: Option<u32>,
    pub path: Option<&'a Path>,
    pub offset: u64,
    pub len: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
pub struct PublicationMetrics {
    pub commits: u64,
    pub data_syncs: u64,
    pub data_sync_us: u64,
    pub parity_syncs: u64,
    pub parity_sync_us: u64,
    pub log_appends: u64,
    pub log_bytes: u64,
    pub log_syncs: u64,
    pub log_sync_us: u64,
    pub full_index_transactions: u64,
    pub full_index_us: u64,
}

#[derive(Default)]
struct Timings {
    count: AtomicU64,
    us: AtomicU64,
}

impl Timings {
    fn record(&self, start: Instant) {
        self.count.fetch_add(1, Relaxed);
        self.us
            .fetch_add(crate::stats::duration_us(start.elapsed()), Relaxed);
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) enum Fault {
    Before,
    After,
    Prefix(usize),
}

#[cfg(test)]
pub(super) type FaultHook = std::sync::Arc<dyn Fn(Event<'_>) -> Option<Fault> + Send + Sync>;

#[derive(Default)]
pub(super) struct Publication {
    pub flight: Arc<IoFlightRecorder>,
    commits: AtomicU64,
    data_sync: Timings,
    parity_sync: Timings,
    log_sync: Timings,
    index: Timings,
    log_appends: AtomicU64,
    log_bytes: AtomicU64,
    physical_bytes: AtomicU64,
    members: BTreeMap<u32, Arc<DiskStats>>,
    #[cfg(test)]
    pub hook: std::sync::Mutex<Option<FaultHook>>,
}

impl Publication {
    pub fn new(members: impl IntoIterator<Item = u32>) -> Self {
        Self {
            members: members
                .into_iter()
                .map(|id| (id, Arc::new(DiskStats::default())))
                .collect(),
            ..Self::default()
        }
    }

    pub fn init_physical_bytes(&self, bytes: u64) {
        self.physical_bytes.store(bytes, Relaxed);
    }

    pub fn physical_bytes(&self) -> u64 {
        self.physical_bytes.load(Relaxed)
    }

    pub fn sub_physical_bytes(&self, bytes: u64) {
        let _ = self.physical_bytes.try_update(Relaxed, Relaxed, |current| {
            Some(current.saturating_sub(bytes))
        });
    }

    pub fn member_stats(&self, id: u32) -> Arc<DiskStats> {
        Arc::clone(&self.members[&id])
    }

    pub fn disk_stats(&self) -> Vec<DiskStatsSnapshot> {
        self.members
            .values()
            .map(|disk| DiskStatsSnapshot {
                bytes_read: disk.bytes_read.load(Relaxed),
                bytes_written: disk.bytes_written.load(Relaxed),
                read_ops: disk.read_ops.load(Relaxed),
                write_ops: disk.write_ops.load(Relaxed),
                shard_write_us: disk.shard_write_us.load(Relaxed),
                shard_sync_us: disk.shard_sync_us.load(Relaxed),
                shard_sync_count: disk.shard_sync_count.load(Relaxed),
                parity_write_us: disk.parity_write_us.load(Relaxed),
                parity_sync_us: disk.parity_sync_us.load(Relaxed),
                parity_sync_count: disk.parity_sync_count.load(Relaxed),
                write_latency_ewma_us: disk.write_latency_ewma_us.load(Relaxed),
                read_latency_ewma_us: disk.read_latency_ewma_us.load(Relaxed),
                write_throughput_ewma_bps: disk.write_throughput_ewma_bps.load(Relaxed),
                read_throughput_ewma_bps: disk.read_throughput_ewma_bps.load(Relaxed),
                pending_ops: disk.pending_ops.load(Relaxed),
            })
            .collect()
    }

    pub fn snapshot(&self) -> PublicationMetrics {
        PublicationMetrics {
            commits: self.commits.load(Relaxed),
            data_syncs: self.data_sync.count.load(Relaxed),
            data_sync_us: self.data_sync.us.load(Relaxed),
            parity_syncs: self.parity_sync.count.load(Relaxed),
            parity_sync_us: self.parity_sync.us.load(Relaxed),
            log_appends: self.log_appends.load(Relaxed),
            log_bytes: self.log_bytes.load(Relaxed),
            log_syncs: self.log_sync.count.load(Relaxed),
            log_sync_us: self.log_sync.us.load(Relaxed),
            full_index_transactions: self.index.count.load(Relaxed),
            full_index_us: self.index.us.load(Relaxed),
        }
    }

    pub fn published(&self) {
        self.commits.fetch_add(1, Relaxed);
    }

    pub fn write(&self, event: Event<'_>, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        debug_assert_eq!(event.point, Point::Write);
        debug_assert_eq!(event.len, bytes.len());
        debug_assert!(
            event.member.is_some() && event.path.is_some() && event.offset <= i64::MAX as u64
        );
        #[cfg(test)]
        let fault = self.fault(event);
        #[cfg(test)]
        match fault {
            Some(Fault::Before) => return Err(injected()),
            Some(Fault::Prefix(len)) => {
                file.write_all(&bytes[..len.min(bytes.len())])?;
                return Err(injected());
            }
            _ => {}
        }
        if event.target == Target::Log {
            self.log_appends.fetch_add(1, Relaxed);
            self.log_bytes.fetch_add(bytes.len() as u64, Relaxed);
        }
        file.write_all(bytes)?;
        self.physical_bytes.fetch_add(bytes.len() as u64, Relaxed);
        if let Some(writes) = event.member.and_then(|id| self.members.get(&id)) {
            writes.bytes_written.fetch_add(bytes.len() as u64, Relaxed);
            writes.write_ops.fetch_add(1, Relaxed);
        }
        #[cfg(test)]
        if matches!(fault, Some(Fault::After)) {
            return Err(injected());
        }
        Ok(())
    }

    pub fn sync(&self, event: Event<'_>, file: &File) -> io::Result<()> {
        debug_assert_eq!(event.point, Point::Sync);
        let counter = match event.target {
            Target::Data => &self.data_sync,
            Target::Parity => &self.parity_sync,
            Target::Log => &self.log_sync,
            _ => unreachable!(),
        };
        #[cfg(test)]
        let fault = self.fault(event);
        #[cfg(test)]
        if matches!(fault, Some(Fault::Before | Fault::Prefix(_))) {
            return Err(injected());
        }
        let start = Instant::now();
        let result = file.sync_all();
        counter.record(start);
        result?;
        if let Some(stats) = event.member.and_then(|id| self.members.get(&id)) {
            let timing = match event.target {
                Target::Data => Some((&stats.shard_sync_us, &stats.shard_sync_count)),
                Target::Parity => Some((&stats.parity_sync_us, &stats.parity_sync_count)),
                _ => None,
            };
            if let Some((time, count)) = timing {
                time.fetch_add(duration_us(start.elapsed()).max(1), Relaxed);
                count.fetch_add(1, Relaxed);
            }
        }
        #[cfg(test)]
        if matches!(fault, Some(Fault::After)) {
            return Err(injected());
        }
        Ok(())
    }

    pub fn sqlite(&self, target: Target, apply: impl FnOnce() -> Result<()>) -> Result<()> {
        #[cfg(test)]
        let fault = self.fault(Event {
            target,
            point: if target == Target::Index {
                Point::Apply
            } else {
                Point::Clean
            },
            member: None,
            path: None,
            offset: 0,
            len: 0,
        });
        #[cfg(test)]
        if matches!(fault, Some(Fault::Before | Fault::Prefix(_))) {
            return Err(injected().into());
        }
        let start = Instant::now();
        let result = apply();
        let _point = if target == Target::Index {
            self.index.record(start);
            Point::Apply
        } else {
            Point::Clean
        };
        result?;
        #[cfg(test)]
        if matches!(fault, Some(Fault::After)) {
            return Err(injected().into());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn fault(&self, event: Event<'_>) -> Option<Fault> {
        let hook = self.hook.lock().unwrap().clone();
        hook.and_then(|hook| hook(event))
    }
}

#[cfg(test)]
fn injected() -> io::Error {
    io::Error::other("injected v5 publication interruption")
}
