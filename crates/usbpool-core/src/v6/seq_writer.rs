use super::{CLUSTER_SIZE, STRIPE_SIZE};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

#[derive(Default)]
pub struct SequentialStreamTracker {
    streams: BTreeMap<u64, Stream>,
    total_bytes: usize,
    unstaged_clusters_upper_bound: u64,
    non_empty_count: usize,
    closed_small_files: BTreeSet<(Instant, u64, u64)>,
    closed_by_file: BTreeMap<u64, (Instant, u64)>,
    closed_clusters: u64,
    close_generation: u64,
}

pub(crate) struct Stream {
    pub offset: u64,
    pub bytes: Vec<u8>,
    pub staged_until: u64,
    pub preserve_mtime: bool,
    pub last_write_ns: i64,
    promoted: bool,
}

impl Stream {
    fn unstaged_clusters(&self) -> u64 {
        let end = self.offset + self.bytes.len() as u64;
        let start = self.offset.max(self.staged_until);
        if start >= end {
            return 0;
        }
        end.div_ceil(CLUSTER_SIZE as u64) - start / CLUSTER_SIZE as u64
    }
}

impl SequentialStreamTracker {
    pub(crate) fn get(&self, file: u64) -> Option<&Stream> {
        self.streams.get(&file)
    }

    pub(crate) fn get_mut(&mut self, file: u64) -> Option<&mut Stream> {
        self.streams.get_mut(&file)
    }

    pub(crate) fn active(&self, file: u64) -> bool {
        self.get(file).is_some_and(|s| s.bytes.len() >= STRIPE_SIZE)
    }

    pub(crate) fn append(&mut self, file: u64, offset: u64, bytes: &[u8], modified: i64) {
        self.reopen(file);
        let stream = self.streams.entry(file).or_insert_with(|| Stream {
            offset,
            bytes: vec![],
            staged_until: offset,
            preserve_mtime: false,
            last_write_ns: modified,
            promoted: false,
        });
        debug_assert_eq!(stream.offset + stream.bytes.len() as u64, offset);
        let before = stream.unstaged_clusters();
        self.non_empty_count += usize::from(stream.bytes.is_empty() && !bytes.is_empty());
        self.total_bytes += bytes.len();
        stream.bytes.extend_from_slice(bytes);
        if !stream.preserve_mtime {
            stream.last_write_ns = modified;
        }
        self.unstaged_clusters_upper_bound += stream.unstaged_clusters() - before;
    }

    pub(crate) fn consume(&mut self, file: u64, len: usize) {
        let close = self.reopen(file);
        let stream = self.streams.get_mut(&file).unwrap();
        let before = stream.unstaged_clusters();
        stream.offset += len as u64;
        stream.promoted = true;
        stream.staged_until = stream.staged_until.max(stream.offset);
        if len == stream.bytes.len() {
            stream.bytes.clear();
            stream.bytes.shrink_to_fit();
        } else {
            stream.bytes.drain(..len);
        }
        self.total_bytes -= len;
        self.non_empty_count -= usize::from(stream.bytes.is_empty() && len != 0);
        self.unstaged_clusters_upper_bound -= before - stream.unstaged_clusters();
        if let Some(at) = close {
            self.close(file, at);
        }
    }

    pub(crate) fn mark_staged(&mut self, file: u64, end: u64) {
        let closed = self.reopen(file);
        let stream = self.streams.get_mut(&file).unwrap();
        let before = stream.unstaged_clusters();
        stream.staged_until = end;
        self.unstaged_clusters_upper_bound -= before - stream.unstaged_clusters();
        if let Some(at) = closed {
            self.close(file, at);
        }
    }

    pub(crate) fn close(&mut self, file: u64, at: Instant) -> bool {
        if self.closed_by_file.contains_key(&file) {
            return false;
        }
        let Some(stream) = self
            .streams
            .get(&file)
            .filter(|stream| !stream.bytes.is_empty())
        else {
            return false;
        };
        self.close_generation += 1;
        self.closed_clusters += stream.unstaged_clusters();
        self.closed_by_file
            .insert(file, (at, self.close_generation));
        self.closed_small_files
            .insert((at, self.close_generation, file));
        true
    }

    pub(crate) fn reopen(&mut self, file: u64) -> Option<Instant> {
        let (at, generation) = self.closed_by_file.remove(&file)?;
        self.closed_small_files.remove(&(at, generation, file));
        self.closed_clusters -= self.streams[&file].unstaged_clusters();
        Some(at)
    }

    pub(crate) fn oldest_closed_at(&self) -> Option<Instant> {
        self.closed_small_files.first().map(|&(at, ..)| at)
    }

    pub(crate) fn closed_files(&self) -> impl Iterator<Item = u64> + '_ {
        self.closed_small_files.iter().map(|&(_, _, file)| file)
    }

    pub(crate) fn closed_clusters(&self) -> u64 {
        self.closed_clusters
    }

    pub(crate) fn unstaged_clusters_upper_bound(&self) -> u64 {
        self.unstaged_clusters_upper_bound
    }

    pub(crate) fn non_empty_count(&self) -> usize {
        self.non_empty_count
    }

    pub(crate) fn is_promoted(&self, file: u64) -> bool {
        self.get(file).is_some_and(|stream| stream.promoted)
    }

    pub(crate) fn forget(&mut self, file: u64) -> Option<Stream> {
        self.reopen(file);
        let stream = self.streams.remove(&file)?;
        self.total_bytes -= stream.bytes.len();
        self.non_empty_count -= usize::from(!stream.bytes.is_empty());
        self.unstaged_clusters_upper_bound -= stream.unstaged_clusters();
        Some(stream)
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.total_bytes
    }

    pub(crate) fn ids(&self) -> Vec<u64> {
        self.streams
            .iter()
            .filter_map(|(&id, stream)| (!stream.bytes.is_empty()).then_some(id))
            .collect()
    }
}
