use super::compression::{CompressionProbe, CuFrameMeta, MAX_CU_BYTES};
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
    stream_generation: u64,
    prepared_cu_bytes: u64,
    pub(crate) prepared_cus_produced: u64,
    pub(crate) prepared_cus_discarded: u64,
}

pub(crate) struct PreparedCu {
    pub actual_len: usize,
    pub encoded: Option<(CuFrameMeta, Vec<u8>)>,
}

impl PreparedCu {
    fn capacity(&self) -> u64 {
        self.encoded
            .as_ref()
            .map_or(0, |(_, bytes)| bytes.capacity() as u64)
    }
}

pub(crate) struct Stream {
    pub offset: u64,
    pub source_offset: u64,
    pub bytes: Vec<u8>,
    pub staged_until: u64,
    pub preserve_mtime: bool,
    pub last_write_ns: i64,
    pub content_gen: u64,
    pub stream_gen: u64,
    pub prepared_cus: BTreeMap<u64, PreparedCu>,
    pub probe: CompressionProbe,
    pub skip_compression: bool,
    promoted: bool,
}

impl Stream {
    pub(crate) fn end(&self) -> u64 {
        self.offset + self.bytes.len() as u64
    }

    pub(crate) fn cu_len(&self, start: u64, include_tail: bool) -> Option<usize> {
        let cu = MAX_CU_BYTES as u64;
        if start < self.offset || start % cu != 0 {
            return None;
        }
        let len = self.end().saturating_sub(start).min(cu) as usize;
        ((len > CLUSTER_SIZE && include_tail) || len == MAX_CU_BYTES).then_some(len)
    }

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
    fn invalidate_prepared(
        &mut self,
        file: u64,
        mut invalidate: impl FnMut(u64, &PreparedCu) -> bool,
    ) {
        self.stream_generation += 1;
        let Some(stream) = self.streams.get_mut(&file) else {
            return;
        };
        stream.stream_gen = self.stream_generation;
        stream.prepared_cus.retain(|&start, cu| {
            if invalidate(start, cu) {
                self.prepared_cu_bytes -= cu.capacity();
                self.prepared_cus_discarded += u64::from(cu.encoded.is_some());
                false
            } else {
                true
            }
        });
    }

    pub(crate) fn prepared_cu_bytes(&self) -> u64 {
        self.prepared_cu_bytes
    }

    pub(crate) fn prepare(&mut self, file: u64, start: u64, cu: PreparedCu) {
        self.prepared_cu_bytes += cu.capacity();
        self.prepared_cus_produced += u64::from(cu.encoded.is_some());
        assert!(self
            .streams
            .get_mut(&file)
            .unwrap()
            .prepared_cus
            .insert(start, cu)
            .is_none());
    }

    pub(crate) fn adopt_cus(&mut self, file: u64, starts: impl IntoIterator<Item = u64>) {
        let stream = self.streams.get_mut(&file).unwrap();
        for start in starts {
            self.prepared_cu_bytes -= stream.prepared_cus.remove(&start).unwrap().capacity();
        }
    }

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
        self.invalidate_prepared(file, |_, cu| cu.actual_len != MAX_CU_BYTES);
        let stream = self.streams.entry(file).or_insert_with(|| Stream {
            offset,
            source_offset: offset,
            bytes: vec![],
            staged_until: offset,
            preserve_mtime: false,
            last_write_ns: modified,
            content_gen: self.stream_generation,
            stream_gen: self.stream_generation,
            prepared_cus: BTreeMap::new(),
            probe: CompressionProbe::default(),
            skip_compression: false,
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
        let end = self.streams[&file].offset + len as u64;
        self.invalidate_prepared(file, |start, _| start < end);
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
        self.invalidate_prepared(file, |_, cu| cu.actual_len != MAX_CU_BYTES);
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
        self.invalidate_prepared(file, |_, _| true);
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
