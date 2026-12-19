use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use super::member_io::MemberRuntimeMetrics;
use super::{codec, log_members};
use crate::common::frame::STRIPE_HEADER_LEN;
use crate::common::parity;
use crate::{ PoolError, RaidMode, Result};

const MAX_FINISH_SKEW_MS: u64 = 250;
const LONG_SYNC_US: u64 = 1_000_000;
const DEFAULT_WRITE_BPS: u64 = 16 * 1024 * 1024;
const LOG_HEADROOM_BYTES: u64 = 32 * 1024 * 1024;
const ALIGNMENT_ALLOWANCE: u64 = 4096;
pub(crate) const GROUP_LOG_BYTES: u64 = 72;
pub(crate) const STRIPE_LOG_BYTES: u64 = 96;

pub(crate) fn v5_max_skip(member_count: usize) -> usize {
    match member_count {
        0..=3 => 0,
        4..=5 => 1,
        _ => 2.min(member_count / 4),
    }
}

pub(crate) fn v5_min_data_width(member_count: usize) -> usize {
    (member_count - v5_max_skip(member_count))
        .saturating_sub(1)
        .max(1)
}

pub(crate) fn log_headroom(total: u64) -> u64 {
    LOG_HEADROOM_BYTES.min(total / 16)
}

pub(crate) fn stripe_budget(stripe: u64, raid: RaidMode) -> u64 {
    let header = match raid {
        RaidMode::Raid0 => STRIPE_HEADER_LEN,
        RaidMode::Raid5 => STRIPE_HEADER_LEN.max(parity::HEADER_LEN),
    };
    stripe + header as u64 + ALIGNMENT_ALLOWANCE
}

pub(crate) struct MemberSpace {
    pub total_bytes: u64,
    pub os_free_bytes: u64,
    pub reserve_bytes: u64,
    pub log_headroom: u64,
    reserved_bytes: u64,
}

impl MemberSpace {
    pub fn new(
        total_bytes: u64,
        os_free_bytes: u64,
        reserve_percent: u8,
        override_free: Option<u64>,
    ) -> Self {
        Self {
            total_bytes,
            os_free_bytes: override_free.unwrap_or(os_free_bytes),
            reserve_bytes: (u128::from(total_bytes) * u128::from(reserve_percent) / 100) as u64,
            log_headroom: log_headroom(
                override_free.map_or(total_bytes, |free| free.min(total_bytes)),
            ),
            reserved_bytes: 0,
        }
    }

    pub fn usable_free_bytes(&self) -> u64 {
        self.os_free_bytes.saturating_sub(self.reserve_bytes)
    }

    pub fn charge_unpublished_logs(&mut self, bytes: u64) {
        self.os_free_bytes = self.os_free_bytes.saturating_sub(bytes);
    }

    pub fn data_free_bytes(&self, is_log: bool, record_bytes: u64) -> u64 {
        let log_reserve = if is_log {
            self.log_headroom.saturating_add(record_bytes)
        } else {
            0
        };
        self.available().saturating_sub(log_reserve)
    }

    fn available(&self) -> u64 {
        self.usable_free_bytes().saturating_sub(self.reserved_bytes)
    }
}

pub(super) struct SpaceLedger {
    pub members: BTreeMap<u32, MemberSpace>,
    pub log_budget: u64,
}

impl SpaceLedger {
    pub fn data_free(&self, id: u32) -> u64 {
        self.members[&id].data_free_bytes(
            log_members(self.members.len()).contains(&id),
            self.log_budget,
        )
    }

    pub fn settle(
        &mut self,
        log_bytes: u64,
        appends: impl Iterator<Item = (u32, u64)>,
    ) -> Result<()> {
        for member in self.members.values_mut() {
            member.reserved_bytes = 0;
        }
        for &id in log_members(self.members.len()) {
            self.members.get_mut(&id).unwrap().reserved_bytes = log_bytes;
        }
        for (id, bytes) in appends {
            let member = self.members.get_mut(&id).unwrap();
            member.reserved_bytes = codec::end(member.reserved_bytes, bytes)?;
        }
        for (&id, member) in &self.members {
            if member.reserved_bytes > member.usable_free_bytes() {
                return Err(PoolError::OutOfSpace(format!(
                    "v5 member {id} requires {} bytes",
                    member.reserved_bytes
                )));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(super) struct V5Placement {
    throughput: bool,
    credits: BTreeMap<u32, i128>,
    cap_credits: BTreeMap<u32, i128>,
    parity_counts: BTreeMap<u32, u64>,
}

pub(super) struct GroupPlacement {
    pub data: Vec<u32>,
    pub parity: u32,
}

pub(super) struct PlacementInputs {
    raid: RaidMode,
    stripe: u64,
    metrics: BTreeMap<u32, MemberRuntimeMetrics>,
    hubs: BTreeMap<u32, u32>,
    projected_bytes: BTreeMap<u32, u64>,
    fastest_bps: u64,
}

impl PlacementInputs {
    pub fn new(
        raid: RaidMode,
        stripe: u64,
        metrics: BTreeMap<u32, MemberRuntimeMetrics>,
        hubs: BTreeMap<u32, u32>,
    ) -> Self {
        let projected_bytes = metrics
            .iter()
            .map(|(&id, m)| {
                (
                    id,
                    m.queued_write_bytes.saturating_add(m.dirty_unsynced_bytes),
                )
            })
            .collect();
        let fastest_bps = metrics
            .values()
            .map(|m| m.effective_write_bps)
            .max()
            .unwrap_or(0);
        Self {
            raid,
            stripe,
            metrics,
            hubs,
            projected_bytes,
            fastest_bps,
        }
    }
}

struct Candidate {
    id: u32,
    usable_free: u64,
    weight: u64,
    rate: u64,
    finish_us: u64,
}

impl V5Placement {
    pub fn new(throughput: bool) -> Self {
        Self {
            throughput,
            ..Self::default()
        }
    }

    pub fn select(
        &mut self,
        ledger: &mut SpaceLedger,
        inputs: &mut PlacementInputs,
        remaining: usize,
    ) -> Result<GroupPlacement> {
        let has_parity = inputs.raid == RaidMode::Raid5;
        let budget = stripe_budget(inputs.stripe, inputs.raid);
        let mut candidates = Vec::new();
        for &id in ledger.members.keys() {
            let free = ledger.data_free(id);
            if free < budget {
                continue;
            }
            let metrics = inputs.metrics.get(&id).copied().unwrap_or_default();
            let rate = match (metrics.effective_write_bps, inputs.fastest_bps) {
                (0, 0) => DEFAULT_WRITE_BPS,
                (0, fastest) => fastest,
                (rate, _) => rate,
            };
            let sync_tail_us =
                if metrics.inflight_sync && metrics.sync_latency_ewma_us > LONG_SYNC_US {
                    metrics.sync_latency_ewma_us
                } else {
                    0
                };
            let projected = inputs.projected_bytes.get(&id).copied().unwrap_or(0);
            let finish_us = projected
                .saturating_add(inputs.stripe)
                .saturating_mul(1_000_000)
                .div_ceil(rate)
                .saturating_add(sync_tail_us);
            candidates.push(Candidate {
                id,
                usable_free: free,
                weight: (free / inputs.stripe).max(1),
                rate,
                finish_us,
            });
        }
        let min_width = 1 + usize::from(has_parity);
        if candidates.len() < min_width {
            return Err(PoolError::OutOfSpace(
                "too few v5 members have space for a group".into(),
            ));
        }

        let mut capacity_threshold = None;
        if self.throughput {
            let max_free = candidates
                .iter()
                .map(|m| i128::from(m.usable_free))
                .max()
                .unwrap();
            let capacity_skewed = candidates
                .iter()
                .any(|m| i128::from(m.usable_free) * 100 < max_free * 85);
            if capacity_skewed {
                capacity_threshold = Some(max_free);
                for m in &candidates {
                    let credit = self.cap_credits.entry(m.id).or_default();
                    *credit = (*credit + i128::from(m.usable_free)).min(max_free * 2);
                }
                let ready = candidates
                    .iter()
                    .filter(|m| self.cap_credits[&m.id] >= max_free)
                    .count();
                if ready >= min_width {
                    candidates.retain(|m| self.cap_credits[&m.id] >= max_free);
                } else {
                    // Allow members to borrow credit when needed to form a group.
                    candidates.sort_unstable_by_key(|m| {
                        (
                            Reverse(self.cap_credits[&m.id]),
                            Reverse(m.usable_free),
                            m.finish_us,
                            m.id,
                        )
                    });
                    candidates.truncate(min_width);
                }
            }
            candidates.sort_unstable_by_key(|m| m.finish_us);
            let max_finish = candidates[min_width - 1]
                .finish_us
                .saturating_add(MAX_FINISH_SKEW_MS * 1_000);
            candidates.retain(|m| m.finish_us <= max_finish);
        }
        let eligible = candidates.len();
        let mut width = eligible.min(remaining + usize::from(has_parity));
        if !has_parity {
            width = width.min(255);
        }

        let use_credits = !self.throughput && width < eligible;
        let total_weight: i128 = candidates.iter().map(|m| i128::from(m.weight)).sum();
        if use_credits {
            for m in &candidates {
                let credit = self.credits.entry(m.id).or_default();
                *credit = (*credit + i128::from(m.weight) * width as i128)
                    .clamp(-total_weight, total_weight);
            }
        }
        let mut used_hubs = BTreeSet::new();
        let mut selected = Vec::with_capacity(width);
        for _ in 0..width {
            let new_hub = |id| {
                !inputs.hubs.is_empty()
                    && inputs
                        .hubs
                        .get(&id)
                        .is_none_or(|hub| !used_hubs.contains(hub))
            };
            let index = if self.throughput {
                candidates.iter().enumerate().min_by_key(|(_, m)| {
                    (m.finish_us, Reverse(new_hub(m.id)), Reverse(m.rate), m.id)
                })
            } else {
                candidates.iter().enumerate().max_by_key(|(_, m)| {
                    let credit = self.credits.get(&m.id).copied().unwrap_or(0);
                    (
                        if inputs.fastest_bps != 0 { credit } else { 0 },
                        new_hub(m.id),
                        credit,
                        m.weight,
                        Reverse(m.finish_us),
                        m.id,
                    )
                })
            }
            .unwrap()
            .0;
            let member = candidates.swap_remove(index);
            if let Some(hub) = inputs.hubs.get(&member.id) {
                used_hubs.insert(*hub);
            }
            if use_credits {
                *self.credits.get_mut(&member.id).unwrap() -= total_weight;
            }
            if let Some(max_free) = capacity_threshold {
                let credit = self.cap_credits.get_mut(&member.id).unwrap();
                *credit = (*credit - max_free).max(-max_free);
            }
            let projected = inputs.projected_bytes.entry(member.id).or_default();
            *projected = projected.saturating_add(budget);
            selected.push(member);
        }

        let parity = if has_parity {
            let index = selected
                .iter()
                .enumerate()
                .min_by_key(|(_, m)| {
                    (
                        self.parity_counts.get(&m.id).copied().unwrap_or(0),
                        std::cmp::Reverse(m.usable_free),
                        std::cmp::Reverse(m.id),
                    )
                })
                .unwrap()
                .0;
            let id = selected.remove(index).id;
            *self.parity_counts.entry(id).or_default() += 1;
            ledger.members.get_mut(&id).unwrap().reserved_bytes +=
                inputs.stripe + parity::HEADER_LEN as u64 + ALIGNMENT_ALLOWANCE;
            id
        } else {
            codec::NO_PARITY_MEMBER
        };
        let data = selected
            .into_iter()
            .map(|m| {
                ledger.members.get_mut(&m.id).unwrap().reserved_bytes +=
                    inputs.stripe + STRIPE_HEADER_LEN as u64 + ALIGNMENT_ALLOWANCE;
                m.id
            })
            .collect();
        Ok(GroupPlacement { data, parity })
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;
    use crate::v5::{V5Pool, LOG_NAME};
    use crate::{
        CacheMode, CompressionCodec, NodeKind, PoolEngine, PoolInitOptions,
        PoolOpenOptions,
    };

    const S: usize = 4096;
    const GIB: u64 = 1 << 30;

    fn ledger_with_capacities(capacities_gib: &[u64]) -> SpaceLedger {
        SpaceLedger {
            members: capacities_gib
                .iter()
                .enumerate()
                .map(|(id, &gib)| (id as u32, MemberSpace::new(gib * GIB, gib * GIB, 0, None)))
                .collect(),
            log_budget: 512,
        }
    }

    fn assert_capacity_ratios(assigned: &[u64], capacities_gib: &[u64]) {
        assert!(assigned[0] > 0);
        for (id, (&bytes, &gib)) in assigned.iter().zip(capacities_gib).enumerate() {
            let expected = assigned[0] * gib / capacities_gib[0];
            assert!(
                (85 * expected..=115 * expected).contains(&(100 * bytes)),
                "member {id} ({gib} GiB): assigned {bytes} bytes, expected {expected} ±15%"
            );
        }
    }

    #[test]
    fn mixed_capacities_receive_proportional_bytes() {
        let capacities = [64, 64, 64, 64, 32, 16, 16, 16];
        let mut ledger = ledger_with_capacities(&capacities);
        let mut placement = V5Placement::new(true);
        let mut inputs =
            PlacementInputs::new(RaidMode::Raid5, S as u64, BTreeMap::new(), BTreeMap::new());
        let mut assigned = [0; 8];
        for _ in 0..256 {
            let group = placement.select(&mut ledger, &mut inputs, 7).unwrap();
            for id in group.data.into_iter().chain([group.parity]) {
                assigned[id as usize] += S as u64;
            }
        }
        assert_capacity_ratios(&assigned, &capacities);
    }

    #[test]
    fn mixed_capacities_skip_backlogged_slow_drives_and_restore_their_share() {
        let capacities = [64, 64, 64, 64, 16, 16, 16];
        let mut ledger = ledger_with_capacities(&capacities);
        let metrics = (0..7)
            .map(|id| {
                let (mib_per_sec, queued_mib) = if id < 4 { (64, 0) } else { (16, 6) };
                (
                    id,
                    MemberRuntimeMetrics {
                        effective_write_bps: mib_per_sec * (1 << 20),
                        queued_write_bytes: queued_mib * (1 << 20),
                        ..MemberRuntimeMetrics::default()
                    },
                )
            })
            .collect();
        let stripe = 256 * 1024;
        let mut inputs = PlacementInputs::new(RaidMode::Raid5, stripe, metrics, BTreeMap::new());
        let mut placement = V5Placement::new(true);
        let mut assigned = [0; 7];
        for round in 0..256 {
            let max_free = (0..7).map(|id| ledger.data_free(id)).max().unwrap();
            let group = placement.select(&mut ledger, &mut inputs, 6).unwrap();
            if round >= 3 {
                // Log headroom and frame sizes cause small differences in
                // usable space while the initial credits accumulate.
                assert!((0..4).all(|id| group.parity == id || group.data.contains(&id)));
            }
            if round == 3 {
                // Even with enough capacity credit, the initial backlog puts the
                // slow members outside the virtual finish time window.
                assert_eq!(group.data.len(), 3);
                assert!(group.data.iter().chain([&group.parity]).all(|&id| id < 4));
                for id in 4..7 {
                    assert!(placement.cap_credits[&id] >= i128::from(max_free));
                }
            }
            for id in group.data.into_iter().chain([group.parity]) {
                assigned[id as usize] += stripe;
            }
        }
        assert_capacity_ratios(&assigned, &capacities);
    }

    #[test]
    fn raid5_borrows_capacity_credit_to_alternate_two_small_members() {
        let mut ledger = ledger_with_capacities(&[64, 16, 16]);
        let mut placement = V5Placement::new(true);
        let mut inputs =
            PlacementInputs::new(RaidMode::Raid5, S as u64, BTreeMap::new(), BTreeMap::new());
        let mut previous = None;
        for _ in 0..32 {
            let group = placement.select(&mut ledger, &mut inputs, 2).unwrap();
            assert_eq!(group.data.len(), 1);
            assert_eq!(group.data[0].min(group.parity), 0);
            let small = group.data[0].max(group.parity);
            assert!((1..=2).contains(&small));
            assert_ne!(Some(small), previous);
            assert!(placement.cap_credits[&small] < 0);
            previous = Some(small);
        }
    }

    fn fixture(path: &Path, size: usize) -> (Vec<PathBuf>, PoolOpenOptions) {
        let roots: Vec<_> = (0..size).map(|id| path.join(id.to_string())).collect();
        let meta = path.join("meta");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode: RaidMode::Raid5,
                cache_mode: CacheMode::WriteThrough,
                compression: CompressionCodec::None,
                stripe_size: S,
                reserve_percent: 0,
                allow_shared_device_for_test: true,
                meta_dir: Some(meta.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        (
            roots,
            PoolOpenOptions {
                meta_dir_override: Some(meta),
                ..Default::default()
            },
        )
    }

    fn verify(
        roots: &[PathBuf],
        mut options: PoolOpenOptions,
        id: u64,
        expected: &[u8],
        degraded: bool,
    ) {
        // Rebuild from the member logs in a fresh metadata directory on every open.
        let meta = tempfile::tempdir().unwrap();
        options.meta_dir_override = Some(meta.path().join("replay"));
        let pool = V5Pool::open(roots, options, true).unwrap();
        let mut observed = vec![0; expected.len()];
        assert_eq!(pool.read_at(id, 0, &mut observed).unwrap(), expected.len());
        assert_eq!(codec::digest(&observed), codec::digest(expected));
        let report = pool.report(true).unwrap();
        assert_eq!(report.lost_bytes, 0);
        assert!(report.inconsistent_parity.is_empty());
        if degraded {
            assert!(report.recovered_stripes > 0);
        }
        pool.shutdown(false).unwrap();
    }

    #[test]
    fn heterogeneous_pool_narrows_and_keeps_both_logs_writable() {
        let temp = tempfile::tempdir().unwrap();
        let (roots, options) = fixture(temp.path(), 4);
        let pool = V5Pool::open(&roots, options.clone(), false).unwrap();
        let id = pool.create("file", NodeKind::File, 0, false).unwrap().id;
        let mut expected = vec![31; 3 * S];
        pool.set_member_free_bytes_for_test(&[(0, 96_000), (1, 96_000), (2, 96_000), (3, 96_000)]);
        pool.write_at(id, 0, &expected).unwrap();
        assert_eq!(pool.stats().destage_committed_bytes, expected.len() as u64);
        assert_eq!(pool.committed.read().unwrap().groups[&1].blocks.len(), 3);
        let first_log_len = roots[0].join(LOG_NAME).metadata().unwrap().len();
        let member_data = |member: usize| {
            std::fs::read_dir(roots[member].join("data/packs"))
                .into_iter()
                .flatten()
                .map(|entry| entry.unwrap().metadata().unwrap().len())
                .sum::<u64>()
        };
        let before = [member_data(0), member_data(1)];

        // Model the remaining free bytes after the first group. Both replicas
        // still fit, but there is room for data and parity only on the larger drives.
        pool.set_member_free_bytes_for_test(&[(0, 7000), (1, 7000), (2, 40_000), (3, 40_000)]);
        let tail = vec![83; 4 * S];
        pool.write_at(id, expected.len() as u64, &tail).unwrap();
        expected.extend_from_slice(&tail);
        assert_eq!([member_data(0), member_data(1)], before);
        let log = std::fs::read(roots[0].join(LOG_NAME)).unwrap();
        assert!(log.len() as u64 > first_log_len);
        assert_eq!(log, std::fs::read(roots[1].join(LOG_NAME)).unwrap());
        {
            let view = pool.committed.read().unwrap();
            assert_eq!(view.groups.len(), 5);
            for group in view.groups.range(2..).map(|(_, group)| group) {
                assert_eq!(group.blocks.len(), 1);
                assert!(group.parity_member >= 2 && group.blocks[0].member_id >= 2);
            }
        }

        // One remaining data-capable drive cannot form a protected group.
        pool.set_member_free_bytes_for_test(&[(0, 5000), (1, 5000), (2, 4000), (3, 40_000)]);
        assert!(matches!(
            pool.write_at(id, expected.len() as u64, &[18; S]),
            Err(PoolError::OutOfSpace(_))
        ));
        assert_eq!(pool.stats().destage_committed_bytes, expected.len() as u64);
        pool.shutdown(false).unwrap();
        verify(&roots, options.clone(), id, &expected, false);
        let survivors = vec![roots[0].clone(), roots[1].clone(), roots[3].clone()];
        verify(&survivors, options, id, &expected, true);
    }

    #[test]
    fn slow_member_participates_in_narrow_groups_and_all_survivors_can_replay() {
        let temp = tempfile::tempdir().unwrap();
        let (roots, options) = fixture(temp.path(), 8);
        let pool = V5Pool::open(&roots, options.clone(), false).unwrap();
        let id = pool.create("file", NodeKind::File, 0, false).unwrap().id;
        // Pin samples for every drive so timing noise cannot determine the widths.
        for member in 0..8 {
            let bps = if member == 7 { 25_000_000 } else { 100_000_000 };
            // Start the slow drive at the skew limit so the small test
            // stripes exercise both skipping and rejoining within one epoch.
            let queued = if member == 7 { 6_250_000 } else { 0 };
            pool.set_member_metrics_override_for_test(member, bps, queued, false, 0);
        }
        // Use a synthetic equal-capacity snapshot so low host disk space does
        // not disable the speed-based narrowing during the test.
        let (total, _) = crate::common::durable_fs::disk_space(&roots[0]).unwrap();
        pool.set_member_free_bytes_for_test(&(0..8).map(|id| (id, total)).collect::<Vec<_>>());
        let expected = (0..24 * 6 * S)
            .map(|idx| (idx / S + 1) as u8)
            .collect::<Vec<_>>();
        pool.write_at(id, 0, &expected).unwrap();
        let data_members = {
            let view = pool.committed.read().unwrap();
            assert!((21..=24).contains(&view.groups.len()));
            let mut slow = 0;
            let mut data_members = BTreeSet::new();
            for group in view.groups.values() {
                assert!((5..=7).contains(&group.blocks.len()));
                data_members.extend(
                    group
                        .blocks
                        .iter()
                        .map(|stripe| usize::from(stripe.member_id)),
                );
                slow += usize::from(
                    group.parity_member == 7 || group.blocks.iter().any(|s| s.member_id == 7),
                );
            }
            assert!(
                (1..12).contains(&slow),
                "slow member appeared in {slow} groups"
            );
            data_members
        };
        pool.shutdown(false).unwrap();
        // Exercise loss of both fixed log replicas (individually), each fast
        // data/parity member, and the intermittently selected slow member.
        for missing in 0..roots.len() {
            let survivors = roots
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != missing)
                .map(|(_, root)| root.clone())
                .collect::<Vec<_>>();
            verify(
                &survivors,
                options.clone(),
                id,
                &expected,
                data_members.contains(&missing),
            );
        }
    }

    #[test]
    fn warmup_skips_a_member_with_unsynced_writes_until_sync_finishes() {
        // No member has a throughput sample and OS writes have drained the
        // queue. The sync backlog must still keep member 5 out of later groups.
        let mut ledger = SpaceLedger {
            members: (0..8)
                .map(|id| (id, MemberSpace::new(1 << 30, 1 << 30, 0, None)))
                .collect(),
            log_budget: 512,
        };
        let mut inputs = PlacementInputs::new(
            RaidMode::Raid5,
            S as u64,
            BTreeMap::from([(
                5,
                MemberRuntimeMetrics {
                    dirty_unsynced_bytes: 8 * 1024 * 1024,
                    inflight_sync: true,
                    ..MemberRuntimeMetrics::default()
                },
            )]),
            BTreeMap::new(),
        );
        let mut placement = V5Placement::new(true);
        for _ in 0..32 {
            let group = placement.select(&mut ledger, &mut inputs, 8).unwrap();
            assert_eq!(group.data.len(), 6);
            assert_ne!(group.parity, 5);
            assert!(!group.data.contains(&5));
        }
        let mut inputs =
            PlacementInputs::new(RaidMode::Raid5, S as u64, BTreeMap::new(), BTreeMap::new());
        let group = placement.select(&mut ledger, &mut inputs, 8).unwrap();
        assert!(group.parity == 5 || group.data.contains(&5));
    }

    #[test]
    fn placement_prefers_a_new_hub_for_a_partial_group() {
        // All three drives have the same predicted finish time. The group
        // spans both hubs despite the small free-space difference between hubs.
        let mut ledger = SpaceLedger {
            members: [1_000_000, 1_000_000, 890_000]
                .into_iter()
                .enumerate()
                .map(|(id, free)| (id as u32, MemberSpace::new(free, free, 0, None)))
                .collect(),
            log_budget: 512,
        };
        let selected = V5Placement::new(true)
            .select(
                &mut ledger,
                &mut PlacementInputs::new(
                    RaidMode::Raid5,
                    S as u64,
                    BTreeMap::new(),
                    BTreeMap::from([(0, 7), (1, 7), (2, 8)]),
                ),
                1,
            )
            .unwrap();
        assert!(selected.parity == 2 || selected.data == [2]);
    }

    #[test]
    fn pipelined_fast_members_with_direct_slow_member_still_skip_slow_member() {
        // Reproduce an 8-member pool where fast drives sit on hubs 1 & 2 with
        // pipelined dirty bytes while slow drives 5 & 6 have no shared hub.
        // The dirty fast drives still finish ahead of either direct drive.
        let mut ledger = SpaceLedger {
            members: (0..8)
                .map(|id| (id, MemberSpace::new(1 << 30, 1 << 30, 0, None)))
                .collect(),
            log_budget: 512,
        };
        let mut metrics = BTreeMap::new();
        for id in [0, 1, 2, 3, 4, 7] {
            metrics.insert(
                id,
                MemberRuntimeMetrics {
                    effective_write_bps: 40_000_000,
                    dirty_unsynced_bytes: 24 * 1024 * 1024,
                    sync_latency_ewma_us: 300_000,
                    ..MemberRuntimeMetrics::default()
                },
            );
        }
        metrics.insert(
            5,
            MemberRuntimeMetrics {
                effective_write_bps: 1_500_000,
                dirty_unsynced_bytes: 12 * 1024 * 1024,
                inflight_sync: true,
                sync_latency_ewma_us: 8_000_000,
                ..MemberRuntimeMetrics::default()
            },
        );
        metrics.insert(
            6,
            MemberRuntimeMetrics {
                effective_write_bps: 5_000_000,
                dirty_unsynced_bytes: 12 * 1024 * 1024,
                sync_latency_ewma_us: 3_000_000,
                ..MemberRuntimeMetrics::default()
            },
        );
        let mut inputs = PlacementInputs::new(
            RaidMode::Raid5,
            S as u64,
            metrics,
            BTreeMap::from([(0, 1), (1, 1), (2, 1), (3, 2), (4, 2), (7, 2)]),
        );
        let mut placement = V5Placement::new(true);
        let mut slow_hits = 0usize;
        for _ in 0..32 {
            let group = placement.select(&mut ledger, &mut inputs, 8).unwrap();
            assert_eq!(group.data.len() + 1, 6);
            assert_ne!(group.parity, 5);
            assert!(!group.data.contains(&5));
            if group.parity == 6 || group.data.contains(&6) {
                slow_hits += 1;
            }
        }
        assert!(slow_hits < 12, "slow direct member 6 hit {slow_hits}/32");
    }

    #[test]
    fn normal_sync_backlog_keeps_full_width_for_the_epoch() {
        let mut ledger = SpaceLedger {
            members: (0..8)
                .map(|id| (id, MemberSpace::new(1 << 30, 1 << 30, 0, None)))
                .collect(),
            log_budget: 512,
        };
        let backlog = 16 * 1024 * 1024;
        let metrics = (0..8)
            .map(|id| {
                (
                    id,
                    MemberRuntimeMetrics {
                        effective_write_bps: 20_000_000,
                        dirty_unsynced_bytes: backlog,
                        inflight_sync: true,
                        sync_latency_ewma_us: 200_000,
                        ..MemberRuntimeMetrics::default()
                    },
                )
            })
            .collect();
        let stripe = 256 * 1024;
        let mut inputs = PlacementInputs::new(RaidMode::Raid5, stripe, metrics, BTreeMap::new());
        let mut placement = V5Placement::new(true);
        for _ in 0..36 {
            let group = placement.select(&mut ledger, &mut inputs, 7).unwrap();
            assert_eq!(group.data.len(), 7);
        }
        for id in 0..8 {
            assert_eq!(
                inputs.projected_bytes[&id],
                backlog + 36 * stripe_budget(stripe, RaidMode::Raid5)
            );
            assert!((4..=5).contains(&placement.parity_counts[&id]));
        }
    }

    #[test]
    fn three_members_can_skip_overloaded_drives_in_raid0_and_raid5() {
        for raid in [RaidMode::Raid0, RaidMode::Raid5] {
            let mut ledger = SpaceLedger {
                members: (0..3)
                    .map(|id| (id, MemberSpace::new(1 << 30, 1 << 30, 0, None)))
                    .collect(),
                log_budget: 512,
            };
            let metrics = |busy_from| {
                (0..3)
                    .map(|id| {
                        (
                            id,
                            MemberRuntimeMetrics {
                                effective_write_bps: 25_000_000,
                                queued_write_bytes: u64::from(id >= busy_from) * 13_000_000,
                                ..MemberRuntimeMetrics::default()
                            },
                        )
                    })
                    .collect()
            };
            let mut inputs = PlacementInputs::new(raid, S as u64, metrics(1), BTreeMap::new());
            let mut placement = V5Placement::new(true);
            let group = placement.select(&mut ledger, &mut inputs, 8).unwrap();
            assert_eq!(
                group.data.len(),
                if raid == RaidMode::Raid5 { 2 } else { 1 }
            );
            assert!(group.data.contains(&0) || group.parity == 0);
            let mut inputs = PlacementInputs::new(raid, S as u64, metrics(2), BTreeMap::new());
            for _ in 0..16 {
                let group = placement.select(&mut ledger, &mut inputs, 8).unwrap();
                assert!(!group.data.contains(&2));
                assert_ne!(group.parity, 2);
            }
        }
    }

    #[test]
    fn reservation_uses_remaining_data_width_and_checks_each_replica() {
        // Keep the replicas writable as the geometry narrows, then deny
        // space to one replica while multiple data drives are still eligible.
        let temp = tempfile::tempdir().unwrap();
        let (roots, mut options) = fixture(temp.path(), 8);
        options.device_identity_overrides = roots
            .iter()
            .enumerate()
            .map(|(id, root)| {
                (root.clone(), crate::device_id::MemberDeviceIdentity {
                    volume_id: Some(format!("test-volume-{id}")),
                    physical_disk_id: Some(id as u32),
                })
            })
            .collect();
        let pool = PoolEngine::open_with_options(&roots, options).unwrap();
        let estimate = |eligible: u32| {
            pool.set_member_free_bytes_for_test(
                &(0..8)
                    .map(|id| {
                        let free = if id >= 8 - eligible { 8_000_000 } else { 8000 };
                        (id, free)
                    })
                    .collect::<Vec<_>>(),
            );
            pool.estimate_required_physical_bytes(None, None, 5 * S as u64)
                .unwrap()
        };
        let wide = estimate(8);
        let three = estimate(3);
        let two = estimate(2);
        let parity_frame = S as u64 + parity::HEADER_LEN as u64;
        assert_eq!(three - wide, 2 * parity_frame);
        assert_eq!(two - three, 2 * parity_frame);
        assert!(pool.try_reserve_space(None, 5 * S as u64).is_ok());
        pool.set_member_free_bytes_for_test(&[(0, 100)]);
        assert!(matches!(
            pool.try_reserve_space(None, S as u64),
            Err(PoolError::OutOfSpace(_))
        ));
        pool.shutdown().unwrap();
    }
}
