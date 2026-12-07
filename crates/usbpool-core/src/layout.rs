use crate::config::validate_geometry;
use crate::{RaidMode, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DiskReadOp {
    /// Member ID for I/O. Standalone RAID 0 layouts use contiguous IDs.
    pub disk_idx: usize,
    pub shard_offset: u64,
    pub buf_offset: usize,
    pub len: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DiskWriteOp {
    /// Member ID for I/O. Standalone RAID 0 layouts use contiguous IDs.
    pub disk_idx: usize,
    pub shard_offset: u64,
    pub buf_offset: usize,
    pub len: usize,
}

pub trait LayoutEngine: Send + Sync {
    fn raid_mode(&self) -> RaidMode;
    fn total_disks(&self) -> usize;
    fn stripe_size(&self) -> usize;

    fn start_disk(&self, file_id: u64) -> usize {
        (file_id as usize) % self.total_disks()
    }

    fn plan_read(&self, file_id: u64, offset: u64, len: usize) -> Vec<DiskReadOp>;
    fn plan_write(&self, file_id: u64, offset: u64, len: usize) -> Vec<DiskWriteOp>;
    fn shard_sizes_for_file(&self, file_id: u64, file_size: u64) -> Vec<u64>;
}

/// Fixed RAID 0 stripe mapping for callers with contiguous member indices.
#[derive(Clone, Debug)]
pub struct Raid0Layout {
    disks: usize,
    stripe_size: usize,
}

impl Raid0Layout {
    pub fn new(disks: usize, stripe_size: usize) -> Result<Self> {
        validate_geometry(disks, stripe_size, RaidMode::Raid0)?;
        Ok(Self { disks, stripe_size })
    }
}

impl LayoutEngine for Raid0Layout {
    fn raid_mode(&self) -> RaidMode {
        RaidMode::Raid0
    }
    fn total_disks(&self) -> usize {
        self.disks
    }
    fn stripe_size(&self) -> usize {
        self.stripe_size
    }

    fn plan_read(&self, file_id: u64, offset: u64, len: usize) -> Vec<DiskReadOp> {
        let stripe = self.stripe_size as u64;
        let disks = self.disks as u64;
        let start = self.start_disk(file_id);
        let mut ops = Vec::new();
        let mut buf_offset = 0;
        while buf_offset < len {
            let Some(position) = offset.checked_add(buf_offset as u64) else {
                break;
            };
            let stripe_idx = position / stripe;
            let within = position % stripe;
            let chunk = (len - buf_offset).min((stripe - within) as usize);
            ops.push(DiskReadOp {
                disk_idx: (start + (stripe_idx % disks) as usize) % self.disks,
                shard_offset: (stripe_idx / disks) * stripe + within,
                buf_offset,
                len: chunk,
            });
            buf_offset += chunk;
        }
        ops
    }

    fn plan_write(&self, file_id: u64, offset: u64, len: usize) -> Vec<DiskWriteOp> {
        self.plan_read(file_id, offset, len)
            .into_iter()
            .map(|op| DiskWriteOp {
                disk_idx: op.disk_idx,
                shard_offset: op.shard_offset,
                buf_offset: op.buf_offset,
                len: op.len,
            })
            .collect()
    }

    fn shard_sizes_for_file(&self, file_id: u64, file_size: u64) -> Vec<u64> {
        let stripe = self.stripe_size as u64;
        let width = stripe * self.disks as u64;
        let base = (file_size / width) * stripe;
        let tail = file_size % width;
        let start = self.start_disk(file_id);
        let mut sizes = vec![base; self.disks];
        for col in 0..self.disks {
            sizes[(start + col) % self.disks] +=
                tail.saturating_sub(col as u64 * stripe).min(stripe);
        }
        sizes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_a_single_unaligned_stripe() {
        let layout = Raid0Layout::new(3, 4096).unwrap();
        assert_eq!(
            (
                layout.start_disk(3),
                layout.start_disk(4),
                layout.start_disk(5)
            ),
            (0, 1, 2)
        );
        assert_eq!(
            layout.plan_read(5, 53, 17),
            [DiskReadOp {
                disk_idx: 2,
                shard_offset: 53,
                buf_offset: 0,
                len: 17,
            }]
        );
        assert!(layout.plan_read(5, 53, 0).is_empty());
    }

    #[test]
    fn splits_ranges_at_stripe_and_row_boundaries() {
        let layout = Raid0Layout::new(3, 4096).unwrap();
        let reads = layout.plan_read(4, 4093, 8203);
        let expected = [
            (1, 4093, 0, 3),
            (2, 0, 3, 4096),
            (0, 0, 4099, 4096),
            (1, 4096, 8195, 8),
        ];
        assert_eq!(
            reads
                .iter()
                .map(|op| (op.disk_idx, op.shard_offset, op.buf_offset, op.len))
                .collect::<Vec<_>>(),
            expected
        );
        let writes = layout.plan_write(4, 4093, 8203);
        assert_eq!(
            writes
                .iter()
                .map(|op| (op.disk_idx, op.shard_offset, op.buf_offset, op.len))
                .collect::<Vec<_>>(),
            expected
        );
    }

    #[test]
    fn computes_shard_lengths_for_zero_partial_and_full_rows() {
        let layout = Raid0Layout::new(3, 4096).unwrap();
        assert_eq!(layout.shard_sizes_for_file(5, 0), [0, 0, 0]);
        assert_eq!(layout.shard_sizes_for_file(5, 13), [0, 0, 13]);
        assert_eq!(layout.shard_sizes_for_file(5, 12288), [4096; 3]);
        assert_eq!(
            layout.shard_sizes_for_file(5, 12288 + 4096 + 37),
            [4133, 4096, 8192]
        );
        let layout = Raid0Layout::new(1, 4096).unwrap();
        assert_eq!(layout.shard_sizes_for_file(5, 12299), [12299]);
    }
}
