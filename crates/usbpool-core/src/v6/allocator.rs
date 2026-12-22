use super::{invalid, CLUSTER_SIZE, K_MAX, SLAB_DISK_BYTES, SLAB_STRIPES, STRIPE_CLUSTERS};
use crate::{PoolError, RaidMode, Result};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, VecDeque},
};

#[derive(Clone, Debug)]
pub struct MemberCapacity {
    pub member_id: u32,
    pub hub_id: Option<u32>,
    pub write_speed_kib_s: Option<u64>,
    pub capacity_bytes: u64,
    pub available_bytes: u64,
    pub committed_slabs: u64,
    pub reserve_bytes: u64,
    pub quota_bytes: Option<u64>,
    pub online: bool,
}

impl MemberCapacity {
    fn budget(&self) -> u64 {
        self.capacity_bytes
            .min(self.quota_bytes.unwrap_or(u64::MAX))
            .saturating_sub(self.reserve_bytes)
            / SLAB_DISK_BYTES
    }

    pub fn free_slabs(&self) -> u64 {
        if !self.online {
            return 0;
        }
        self.budget()
            .saturating_sub(self.committed_slabs)
            .min(self.available_bytes.saturating_sub(self.reserve_bytes) / SLAB_DISK_BYTES)
    }
}

pub fn effective_capacities(free_slabs: &[u64]) -> Vec<u64> {
    let sum: u128 = free_slabs.iter().map(|&f| u128::from(f)).sum();
    free_slabs
        .iter()
        .map(|&f| u128::from(f).min(sum - u128::from(f)) as u64)
        .collect()
}

pub fn dynamic_k(mode: RaidMode, free_slabs: &[u64]) -> usize {
    let n = free_slabs.iter().filter(|&&f| f > 0).count();
    let min = if mode == RaidMode::Raid5 { 2 } else { 1 };
    if n < min {
        return 0;
    }
    if n == 1 {
        return 1;
    }
    let eff = effective_capacities(free_slabs);
    let max = *eff.iter().max().unwrap();
    let sum: u128 = eff.iter().map(|&f| u128::from(f)).sum();
    ((sum / u128::from(max)) as usize)
        .max(min)
        .min(K_MAX)
        .min(if n <= 3 { n } else { n - 1 })
}

fn choose(mode: RaidMode, capacities: &[MemberCapacity], free: &[u64]) -> Vec<usize> {
    choose_with_hub_limits(mode, capacities, free, &BTreeMap::new())
}

fn choose_with_hub_limits(
    mode: RaidMode,
    capacities: &[MemberCapacity],
    free: &[u64],
    hub_limits: &BTreeMap<u32, usize>,
) -> Vec<usize> {
    let k = dynamic_k(mode, free);
    if k == 0 {
        return Vec::new();
    }
    let eff = effective_capacities(free);
    let sum_free: u128 = free.iter().map(|&f| u128::from(f)).sum();
    let pin_threshold = sum_free.saturating_sub(k as u128) + 1;
    let mut indices: Vec<_> = (0..free.len()).filter(|&i| free[i] > 0).collect();
    let mut selected: Vec<usize> = Vec::with_capacity(k);
    let mut hubs = BTreeMap::<u32, usize>::new();
    let mut speeds: Vec<_> = indices
        .iter()
        .filter_map(|&i| capacities[i].write_speed_kib_s)
        .collect();
    speeds.sort_unstable();
    let weighted = speeds.first() != speeds.last();
    let serial_hub = |i: usize| {
        capacities[i]
            .hub_id
            .filter(|hub| hub_limits.get(hub).copied().unwrap_or(usize::MAX) == 1)
    };
    for _ in 0..k {
        let hub_count = |i: usize| {
            capacities[i]
                .hub_id
                .and_then(|hub| hubs.get(&hub).copied())
                .unwrap_or(0)
        };
        if weighted {
            speeds.clear();
            speeds.extend(
                indices
                    .iter()
                    .filter_map(|&i| capacities[i].write_speed_kib_s),
            );
            speeds.sort_unstable();
        }
        let median = (!speeds.is_empty()).then(|| {
            let lo = speeds[(speeds.len() - 1) / 2];
            let hi = speeds[speeds.len() / 2];
            lo + (hi - lo) / 2
        });
        let speed_weighted = speeds.first() != speeds.last();
        let median = median.unwrap_or(1);
        let median_rate = median.max(1) as f64;
        let stripe_kib = (STRIPE_CLUSTERS * CLUSTER_SIZE) as f64 / 1024.0;
        let stripe_time =
            |i: usize| stripe_kib / capacities[i].write_speed_kib_s.unwrap_or(median).max(1) as f64;
        let mut hub_serial_time = BTreeMap::<u32, f64>::new();
        for &i in &selected {
            if let Some(hub) = serial_hub(i) {
                *hub_serial_time.entry(hub).or_default() += stripe_time(i);
            }
        }
        let serial_time =
            |i: usize| serial_hub(i).and_then(|hub| hub_serial_time.get(&hub).copied());
        let serial_weighted =
            !hub_serial_time.is_empty() && indices.iter().any(|&i| serial_time(i).is_some());
        let score = |i: usize| {
            let speed_factor = if speed_weighted {
                let speed = capacities[i].write_speed_kib_s.unwrap_or(median) as f64;
                (speed / median_rate).clamp(0.20, 2.0)
            } else {
                1.0
            };
            let serial_load_ratio = serial_time(i).map_or(0.0, |time| {
                (time + stripe_time(i)) / (stripe_kib / median_rate)
            });
            let hub_factor = 1.0 / (1.0 + 0.25 * hub_count(i) as f64 + 1.5 * serial_load_ratio);
            eff[i] as f64 * speed_factor * hub_factor
        };
        // Capacity-only placement already selects the largest effective members.
        let pinned =
            |i: usize| (weighted || serial_weighted) && 2 * u128::from(free[i]) >= pin_threshold;
        let (position, &i) =
            indices
                .iter()
                .enumerate()
                .min_by(|&(_, &a), &(_, &b)| match (pinned(a), pinned(b)) {
                    (true, false) => std::cmp::Ordering::Less,
                    (false, true) => std::cmp::Ordering::Greater,
                    (true, true) => (Reverse(free[a]), hub_count(a), capacities[a].member_id)
                        .cmp(&(Reverse(free[b]), hub_count(b), capacities[b].member_id)),
                    (false, false) if speed_weighted || serial_weighted => {
                        score(b).total_cmp(&score(a)).then_with(|| {
                            (hub_count(a), Reverse(eff[a]), capacities[a].member_id).cmp(&(
                                hub_count(b),
                                Reverse(eff[b]),
                                capacities[b].member_id,
                            ))
                        })
                    }
                    (false, false) => (Reverse(eff[a]), hub_count(a), capacities[a].member_id)
                        .cmp(&(Reverse(eff[b]), hub_count(b), capacities[b].member_id)),
                })
                .unwrap();
        indices.swap_remove(position);
        if let Some(hub) = capacities[i].hub_id {
            *hubs.entry(hub).or_default() += 1;
        }
        selected.push(i);
    }
    selected
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlabKind {
    Large,
    Small,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlabLayout {
    Stripe,
    RotatingParity,
    Mirror2,
}

pub fn layout(mode: RaidMode, kind: SlabKind) -> SlabLayout {
    match (mode, kind) {
        (RaidMode::Raid0, _) => SlabLayout::Stripe,
        (RaidMode::Raid5, SlabKind::Large) => SlabLayout::RotatingParity,
        (RaidMode::Raid5, SlabKind::Small) => SlabLayout::Mirror2,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlabState {
    Active,
    Draining,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slab {
    pub slab_id: u32,
    pub kind: SlabKind,
    pub members: Vec<u32>,
    pub state: SlabState,
}

impl Slab {
    pub(crate) fn row_clusters(&self, mode: RaidMode) -> usize {
        data_columns(mode, self.members.len()) * STRIPE_CLUSTERS
    }
}

/// Validate the stored geometry. Physical independence is checked when selecting
/// eligible members, since the on-disk slab only stores logical member IDs.
pub fn validate_slab(mode: RaidMode, slab: &Slab) -> Result<()> {
    let k = slab.members.len();
    let valid_width = match layout(mode, slab.kind) {
        SlabLayout::Stripe => (1..=K_MAX).contains(&k),
        SlabLayout::RotatingParity => (2..=K_MAX).contains(&k),
        SlabLayout::Mirror2 => k == 2,
    };
    if !valid_width
        || slab
            .members
            .iter()
            .enumerate()
            .any(|(i, id)| slab.members[..i].contains(id))
    {
        return Err(invalid(format!(
            "invalid membership for slab {}",
            slab.slab_id
        )));
    }
    Ok(())
}

pub fn slab_row_mask(mode: RaidMode, slab: &Slab) -> Result<u128> {
    validate_slab(mode, slab)?;
    Ok(row_mask(mode, slab.members.len()))
}

fn row_mask(mode: RaidMode, k: usize) -> u128 {
    let width = data_columns(mode, k) * STRIPE_CLUSTERS;
    u128::MAX >> (128 - width)
}

/// Maximum pair count for the free-slab counts of distinct eligible devices.
pub fn mirror_pair_capacity(free: &[u64]) -> u128 {
    let sum = free.iter().map(|&count| u128::from(count)).sum();
    let max = u128::from(free.iter().copied().max().unwrap_or(0));
    pair_count(sum, max)
}

fn pair_count(sum: u128, max: u128) -> u128 {
    (sum / 2).min(sum - max)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MirrorMemberLoad {
    pub pending_io: u64,
    pub recent_selections: u64,
}

/// Supply zero free slabs for excluded members. Positive counts must represent
/// independently verified physical devices, with at most one entry per device.
pub fn choose_mirror_pair(capacities: &[MemberCapacity], free: &[u64]) -> Option<[usize; 2]> {
    choose_mirror_pair_with_load(capacities, free, &[])
}

/// Load is indexed by member position. An empty slice means no load samples.
pub fn choose_mirror_pair_with_load(
    capacities: &[MemberCapacity],
    free: &[u64],
    load: &[MirrorMemberLoad],
) -> Option<[usize; 2]> {
    if capacities.len() != free.len() || (!load.is_empty() && load.len() != free.len()) {
        return None;
    }
    let mut candidates: Vec<_> = (0..free.len())
        .filter(|&i| capacities[i].online && free[i] > 0)
        .collect();
    candidates.sort_unstable_by_key(|&i| (Reverse(free[i]), capacities[i].member_id));
    let &[first, _, ..] = candidates.as_slice() else {
        return None;
    };
    let sum = candidates.iter().map(|&i| u128::from(free[i])).sum();
    let remaining = pair_count(sum, u128::from(free[first])) - 1;
    let mut best = None;
    for (position, &a) in candidates.iter().enumerate() {
        for &b in &candidates[position + 1..] {
            let (left, right) = (&capacities[a], &capacities[b]);
            if left.member_id == right.member_id {
                continue;
            }
            // At most two members are decremented, so the first untouched
            // member in capacity order is among the first three candidates.
            let untouched = candidates.iter().take(3).find(|&&i| i != a && i != b);
            let max = (free[a] - 1)
                .max(free[b] - 1)
                .max(untouched.map_or(0, |&i| free[i]));
            if pair_count(sum - 2, u128::from(max)) != remaining {
                continue;
            }
            let [a_load, b_load] = [a, b].map(|i| load.get(i).copied().unwrap_or_default());
            let separate_hubs = matches!((left.hub_id, right.hub_id), (Some(x), Some(y)) if x != y);
            let speed = |member: &MemberCapacity| member.write_speed_kib_s.unwrap_or(0);
            let ids = (
                left.member_id.min(right.member_id),
                left.member_id.max(right.member_id),
            );
            let rank = (
                u128::from(a_load.pending_io) + u128::from(b_load.pending_io),
                Reverse(separate_hubs),
                Reverse(u128::from(free[a]) + u128::from(free[b])),
                Reverse(speed(left).min(speed(right))),
                u128::from(a_load.recent_selections) + u128::from(b_load.recent_selections),
                ids,
            );
            if best.as_ref().is_none_or(|(previous, _)| rank < *previous) {
                let pair = if left.member_id < right.member_id {
                    [a, b]
                } else {
                    [b, a]
                };
                best = Some((rank, pair));
            }
        }
    }
    best.map(|(_, pair)| pair)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slot {
    pub slab_id: u32,
    pub stripe_idx: u8,
    pub cluster_mask: u128,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatFs {
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
    pub small_writable_bytes: u64,
    pub large_writable_bytes: u64,
}

pub struct SlabAllocator {
    mode: RaidMode,
    capacities: Vec<MemberCapacity>,
    hub_limits: BTreeMap<u32, usize>,
    slabs: BTreeMap<u32, Slab>,
    free_clusters: BTreeMap<(u32, u8), u128>,
    free_rows: VecDeque<(u32, u8)>,
    pending_free: Vec<(u64, Slot)>,
}

impl SlabAllocator {
    pub fn new(mode: RaidMode, capacities: Vec<MemberCapacity>) -> Result<Self> {
        let mut ids = std::collections::BTreeSet::new();
        if capacities.iter().any(|m| !ids.insert(m.member_id)) {
            return Err(invalid("duplicate member ID in allocator"));
        }
        Ok(Self {
            mode,
            capacities,
            hub_limits: BTreeMap::new(),
            slabs: BTreeMap::new(),
            free_clusters: BTreeMap::new(),
            free_rows: VecDeque::new(),
            pending_free: Vec::new(),
        })
    }

    pub fn members_mut(&mut self) -> &mut [MemberCapacity] {
        &mut self.capacities
    }

    pub fn set_hub_limits(&mut self, limits: BTreeMap<u32, usize>) {
        self.hub_limits = limits;
    }

    pub fn slabs(&self) -> &BTreeMap<u32, Slab> {
        &self.slabs
    }

    /// Load an existing slab. The member capacity counters must already include it.
    pub fn load_slab(&mut self, slab: Slab, used_masks: &[u128; SLAB_STRIPES]) -> Result<()> {
        let full = slab_row_mask(self.mode, &slab)?;
        let id = slab.slab_id;
        if self.slabs.contains_key(&id)
            || used_masks.iter().any(|mask| mask & !full != 0)
            || slab
                .members
                .iter()
                .any(|id| !self.capacities.iter().any(|m| m.member_id == *id))
        {
            return Err(invalid(format!("invalid or duplicate slab {id}")));
        }
        for (row, &used) in used_masks.iter().enumerate() {
            let key = (id, row as u8);
            self.free_clusters.insert(key, full & !used);
            if used == 0 {
                self.free_rows.push_back(key);
            }
        }
        self.slabs.insert(id, slab);
        Ok(())
    }

    pub fn allocate_slab(&mut self, slab_id: u32, kind: SlabKind) -> Result<Slab> {
        self.allocate_slab_with_load(slab_id, kind, &[])
    }

    /// For mirror allocation, online capacities must already be filtered for
    /// health and physical independence by the caller.
    pub fn allocate_slab_with_load(
        &mut self,
        slab_id: u32,
        kind: SlabKind,
        load: &[MirrorMemberLoad],
    ) -> Result<Slab> {
        let free: Vec<_> = self
            .capacities
            .iter()
            .map(MemberCapacity::free_slabs)
            .collect();
        let chosen = match layout(self.mode, kind) {
            SlabLayout::Mirror2 => choose_mirror_pair_with_load(&self.capacities, &free, load)
                .map_or_else(Vec::new, |pair| pair.to_vec()),
            SlabLayout::Stripe | SlabLayout::RotatingParity => self.choose_members(&free),
        };
        if chosen.is_empty() {
            return Err(PoolError::OutOfSpace(
                "insufficient members with space for a slab".into(),
            ));
        }
        let slab = Slab {
            slab_id,
            kind,
            members: chosen
                .iter()
                .map(|&i| self.capacities[i].member_id)
                .collect(),
            state: SlabState::Active,
        };
        self.load_slab(slab.clone(), &[0; SLAB_STRIPES])?;
        for i in chosen {
            let member = &mut self.capacities[i];
            member.committed_slabs += 1;
            member.available_bytes -= SLAB_DISK_BYTES;
        }
        Ok(slab)
    }

    pub fn allocate_clusters(&mut self, kind: SlabKind, count: usize) -> Result<Slot> {
        if !(1..=128).contains(&count) {
            return Err(invalid("invalid allocation cluster count"));
        }
        let run = u128::MAX >> (128 - count);
        let active = |id| {
            self.slabs.get(&id).is_some_and(|slab| {
                slab.kind == kind
                    && slab.state == SlabState::Active
                    && slab.members.iter().all(|id| {
                        self.capacities
                            .iter()
                            .any(|m| m.member_id == *id && m.online)
                    })
            })
        };
        let mut chosen = None;
        if kind == SlabKind::Small {
            for (&key, &mask) in &self.free_clusters {
                if mask == 0
                    || !active(key.0)
                    || mask.count_ones() as usize
                        == data_columns(self.mode, self.slabs[&key.0].members.len())
                            * STRIPE_CLUSTERS
                {
                    continue;
                }
                if let Some(start) =
                    (0..=128 - count).find(|&start| mask & (run << start) == run << start)
                {
                    chosen = Some((key, run << start));
                    break;
                }
            }
        }
        let (key, mask) = chosen
            .or_else(|| {
                self.free_rows
                    .iter()
                    .find(|&&(id, row)| active(id) && self.free_clusters[&(id, row)] & run == run)
                    .map(|&key| (key, run))
            })
            .ok_or_else(|| {
                PoolError::OutOfSpace("no reusable slab row with a fitting run".into())
            })?;
        *self.free_clusters.get_mut(&key).unwrap() &= !mask;
        self.free_rows.retain(|&row| row != key);
        Ok(Slot {
            slab_id: key.0,
            stripe_idx: key.1,
            cluster_mask: mask,
        })
    }

    pub(crate) fn order_free_rows(&mut self, fifo: VecDeque<(u32, u8)>) {
        self.free_rows = fifo;
    }

    pub(crate) fn exclude_rows(&mut self, rows: impl IntoIterator<Item = (u32, u8)>) {
        let excluded: std::collections::BTreeSet<_> = rows.into_iter().collect();
        for key in &excluded {
            if let Some(mask) = self.free_clusters.get_mut(key) {
                *mask = 0;
            }
        }
        self.free_rows.retain(|key| !excluded.contains(key));
    }

    /// Excludes slot masks supplied in ascending row-key order.
    pub(crate) fn exclude_slots(&mut self, slots: impl ExactSizeIterator<Item = ((u32, u8), u128)>) {
        let mut touched = std::collections::HashSet::new();
        if slots.len().saturating_mul(16) >= self.free_clusters.len() {
            let mut slots = slots.peekable();
            for (&key, free) in self.free_clusters.iter_mut() {
                while let Some((slot_key, mask)) = slots.next_if(|(slot_key, _)| *slot_key <= key) {
                    if slot_key == key && mask != 0 {
                        *free &= !mask;
                        touched.insert(key);
                    }
                }
                if slots.peek().is_none() {
                    break;
                }
            }
        } else {
            for (key, mask) in slots {
                if mask != 0 {
                    if let Some(free) = self.free_clusters.get_mut(&key) {
                        *free &= !mask;
                        touched.insert(key);
                    }
                }
            }
        }
        if !touched.is_empty() {
            self.free_rows.retain(|row| !touched.contains(row));
        }
    }

    pub(crate) fn new_row_clusters(&self) -> usize {
        let free: Vec<_> = self
            .capacities
            .iter()
            .map(MemberCapacity::free_slabs)
            .collect();
        data_columns(self.mode, dynamic_k(self.mode, &free)) * STRIPE_CLUSTERS
    }

    pub fn defer_free(&mut self, tx_seq: u64, slot: Slot) -> Result<()> {
        let key = (slot.slab_id, slot.stripe_idx);
        let slab = self
            .slabs
            .get(&slot.slab_id)
            .ok_or_else(|| invalid("unknown slab"))?;
        let free = self
            .free_clusters
            .get(&key)
            .ok_or_else(|| invalid("unknown slab row"))?;
        if slot.cluster_mask == 0
            || slot.cluster_mask & (free | !row_mask(self.mode, slab.members.len())) != 0
            || self.pending_free.iter().any(|(_, s)| {
                s.slab_id == slot.slab_id
                    && s.stripe_idx == slot.stripe_idx
                    && s.cluster_mask & slot.cluster_mask != 0
            })
        {
            return Err(invalid("invalid or repeated cluster release"));
        }
        self.pending_free.push((tx_seq, slot));
        Ok(())
    }

    pub fn promote_pending_free(&mut self, commit: super::meta_db::FullCommit) {
        let committed_tx = commit.tx_seq();
        for (tx, slot) in std::mem::take(&mut self.pending_free) {
            if tx > committed_tx {
                self.pending_free.push((tx, slot));
                continue;
            }
            let key = (slot.slab_id, slot.stripe_idx);
            let full = row_mask(self.mode, self.slabs[&slot.slab_id].members.len());
            let free = self.free_clusters.get_mut(&key).unwrap();
            *free |= slot.cluster_mask;
            if *free == full {
                self.free_rows.push_back(key);
            }
        }
    }

    pub(crate) fn small_writable_bytes(&self) -> u64 {
        self.existing_capacity()
            .1
            .saturating_add(self.small_unallocated(&self.free_slabs()))
    }

    fn free_slabs(&self) -> Vec<u64> {
        self.capacities
            .iter()
            .map(MemberCapacity::free_slabs)
            .collect()
    }

    fn small_unallocated(&self, free: &[u64]) -> u64 {
        let slabs = match self.mode {
            RaidMode::Raid5 => mirror_pair_capacity(free),
            RaidMode::Raid0 => free.iter().map(|&n| u128::from(n)).sum(),
        };
        (slabs * super::SLAB_BYTES as u128).min(u128::from(u64::MAX)) as u64
    }

    fn existing_capacity(&self) -> (u64, u64, u64) {
        let (mut total, mut small, mut large) = (0u64, 0u64, 0u64);
        for slab in self.slabs.values() {
            let per_row = slab.row_clusters(self.mode);
            total = total.saturating_add((per_row * SLAB_STRIPES * CLUSTER_SIZE) as u64);
            if slab.state != SlabState::Active
                || !slab.members.iter().all(|id| {
                    self.capacities
                        .iter()
                        .any(|m| m.member_id == *id && m.online)
                })
            {
                continue;
            }
            for row in 0..SLAB_STRIPES {
                let slots = self.free_clusters[&(slab.slab_id, row as u8)].count_ones() as usize;
                let bytes = (slots * CLUSTER_SIZE) as u64;
                match slab.kind {
                    SlabKind::Small => small = small.saturating_add(bytes),
                    SlabKind::Large if slots == per_row => large = large.saturating_add(bytes),
                    SlabKind::Large => {}
                }
            }
        }
        (total, small, large)
    }

    pub fn statfs(&self) -> StatFs {
        let (existing_total, existing_small, existing_large) = self.existing_capacity();
        let free = self.free_slabs();
        let unallocated = self.small_unallocated(&free);
        let small = existing_small.saturating_add(unallocated);
        let large =
            existing_large.saturating_add(self.simulate(free).saturating_mul(CLUSTER_SIZE as u64));
        StatFs {
            effective_total_bytes: existing_total.saturating_add(unallocated),
            effective_free_bytes: small,
            small_writable_bytes: small,
            large_writable_bytes: large,
        }
    }

    fn simulate(&self, mut free: Vec<u64>) -> u64 {
        let mut clusters = 0u64;
        loop {
            let members = self.choose_members(&free);
            if members.is_empty() {
                return clusters;
            }
            let count = data_columns(self.mode, members.len()) * SLAB_STRIPES * STRIPE_CLUSTERS;
            clusters = clusters.saturating_add(count as u64);
            for i in members {
                free[i] -= 1;
            }
        }
    }

    fn choose_members(&self, free: &[u64]) -> Vec<usize> {
        if self.hub_limits.is_empty() {
            choose(self.mode, &self.capacities, free)
        } else {
            choose_with_hub_limits(self.mode, &self.capacities, free, &self.hub_limits)
        }
    }
}

fn data_columns(mode: RaidMode, k: usize) -> usize {
    k.saturating_sub(usize::from(mode == RaidMode::Raid5))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mirror_capacities(free: &[u64]) -> Vec<MemberCapacity> {
        free.iter()
            .enumerate()
            .map(|(id, &slabs)| MemberCapacity {
                member_id: id as u32,
                hub_id: Some(id as u32),
                write_speed_kib_s: None,
                capacity_bytes: slabs * SLAB_DISK_BYTES,
                available_bytes: slabs * SLAB_DISK_BYTES,
                committed_slabs: 0,
                reserve_bytes: 0,
                quota_bytes: None,
                online: true,
            })
            .collect()
    }

    #[test]
    fn mirror_allocation_preserves_pair_capacity() {
        assert_eq!(mirror_pair_capacity(&[9, 3, 1]), 4);
        assert_eq!(mirror_pair_capacity(&[3, 3, 3]), 4);
        for a in 0..=5 {
            for b in 0..=5 {
                for c in 0..=5 {
                    for d in 0..=5 {
                        let free = [a, b, c, d];
                        let mut allocator =
                            SlabAllocator::new(RaidMode::Raid5, mirror_capacities(&free)).unwrap();
                        let expected = mirror_pair_capacity(&free) as u32;
                        for id in 0..expected {
                            let slab = allocator.allocate_slab(id, SlabKind::Small).unwrap();
                            assert_eq!(slab.members.len(), 2);
                            let remaining: Vec<_> = allocator
                                .capacities
                                .iter()
                                .map(MemberCapacity::free_slabs)
                                .collect();
                            assert_eq!(
                                mirror_pair_capacity(&remaining),
                                u128::from(expected - id - 1)
                            );
                        }
                        assert!(matches!(
                            allocator.allocate_slab(expected, SlabKind::Small),
                            Err(PoolError::OutOfSpace(_))
                        ));
                    }
                }
            }
        }
        assert_eq!(
            mirror_pair_capacity(&[u64::MAX; 4]),
            u128::from(u64::MAX) * 2
        );
    }

    #[test]
    fn mirror_placement_uses_topology_and_load_after_capacity_guard() {
        let free = [4, 2, 2];
        let mut capacities = mirror_capacities(&free);
        capacities[0].hub_id = capacities[1].hub_id;
        assert_eq!(choose_mirror_pair(&capacities, &free), Some([0, 2]));
        let mut load = [MirrorMemberLoad::default(); 3];
        load[0].pending_io = 4;
        load[2].pending_io = 1;
        assert_eq!(
            choose_mirror_pair_with_load(&capacities, &free, &load),
            Some([0, 1])
        );
        capacities[0].online = false;
        assert_eq!(choose_mirror_pair(&capacities, &free), Some([1, 2]));
    }

    #[test]
    fn validates_slab_geometry_and_mirror_masks() {
        let mut slab = Slab {
            slab_id: 1,
            kind: SlabKind::Small,
            members: vec![0, 1, 2],
            state: SlabState::Active,
        };
        assert!(validate_slab(RaidMode::Raid5, &slab).is_err());
        assert!(validate_slab(RaidMode::Raid0, &slab).is_ok());
        slab.kind = SlabKind::Large;
        assert!(validate_slab(RaidMode::Raid5, &slab).is_ok());
        slab.kind = SlabKind::Small;
        slab.members = vec![0, 0];
        assert!(validate_slab(RaidMode::Raid5, &slab).is_err());
        slab.members = vec![0, 1];
        let mut allocator =
            SlabAllocator::new(RaidMode::Raid5, mirror_capacities(&[1; 3])).unwrap();
        let mut masks = [0; SLAB_STRIPES];
        masks[0] = 1 << 16;
        assert!(allocator.load_slab(slab.clone(), &masks).is_err());
        masks[0] = 0xffff;
        allocator.load_slab(slab, &masks).unwrap();
    }

    #[test]
    fn width_and_capacity() {
        assert_eq!(
            dynamic_k(RaidMode::Raid5, &[15, 15, 15, 30, 57, 57, 57, 57]),
            5
        );
        assert_eq!(effective_capacities(&[15, 15, 57]), [15, 15, 30]);
        assert_eq!(dynamic_k(RaidMode::Raid5, &[15, 15, 57]), 2);
        assert_eq!(dynamic_k(RaidMode::Raid5, &[15, 15, 0]), 2);
        assert_eq!(dynamic_k(RaidMode::Raid5, &[15, 0]), 0);
        assert_eq!(dynamic_k(RaidMode::Raid0, &[15, 0]), 1);
    }

    #[test]
    fn no_overcommit_and_reuse_after_full() {
        let capacities = [1, 3]
            .into_iter()
            .enumerate()
            .map(|(i, slabs)| MemberCapacity {
                member_id: i as u32,
                hub_id: None,
                write_speed_kib_s: None,
                capacity_bytes: slabs * SLAB_DISK_BYTES,
                available_bytes: slabs * SLAB_DISK_BYTES,
                committed_slabs: 0,
                reserve_bytes: 0,
                quota_bytes: None,
                online: true,
            })
            .collect();
        let mut allocator = SlabAllocator::new(RaidMode::Raid5, capacities).unwrap();
        assert_eq!(
            allocator.statfs().effective_free_bytes,
            super::super::SLAB_BYTES
        );
        allocator.allocate_slab(1, SlabKind::Small).unwrap();
        assert!(allocator.allocate_slab(2, SlabKind::Small).is_err());
        let slot = allocator.allocate_clusters(SlabKind::Small, 1).unwrap();
        allocator.defer_free(1, slot).unwrap();
        assert_eq!(
            allocator.statfs().effective_free_bytes,
            super::super::SLAB_BYTES - CLUSTER_SIZE as u64
        );
        let dir = tempfile::tempdir().unwrap();
        let mut db = super::super::meta_db::MetaDb::open(&dir.path().join("meta.db")).unwrap();
        let (_, commit) = db.commit_full(1, |_| Ok(())).unwrap();
        allocator.promote_pending_free(commit);
        assert_eq!(
            allocator.statfs().effective_free_bytes,
            super::super::SLAB_BYTES
        );
    }

    fn raid5_allocator(free: &[u64], speeds: Option<&[u64]>) -> SlabAllocator {
        let mut capacities = mirror_capacities(free);
        for (i, capacity) in capacities.iter_mut().enumerate() {
            capacity.write_speed_kib_s = speeds.map(|speeds| speeds[i]);
        }
        SlabAllocator::new(RaidMode::Raid5, capacities).unwrap()
    }

    fn fill_raid5(mut allocator: SlabAllocator) -> (Vec<usize>, Vec<u64>, u64, StatFs) {
        let free = allocator.free_slabs();
        let reported = allocator.statfs();
        let sum: u64 = free.iter().sum();
        let max = free.iter().copied().max().unwrap_or(0);
        assert_eq!(
            reported.small_writable_bytes,
            (sum / 2).min(sum - max) * super::super::SLAB_BYTES
        );
        assert_eq!(reported.effective_free_bytes, reported.small_writable_bytes);
        let mut early = vec![0; free.len()];
        let mut logical = 0;
        for slab_id in 1.. {
            let slab = match allocator.allocate_slab(slab_id, SlabKind::Large) {
                Ok(slab) => slab,
                Err(PoolError::OutOfSpace(_)) => break,
                Err(error) => panic!("unexpected allocation error: {error}"),
            };
            if slab_id <= 20 {
                for id in &slab.members {
                    early[*id as usize] += 1;
                }
            }
            logical += (slab.members.len() as u64 - 1) * super::super::SLAB_BYTES;
        }
        let remaining = allocator
            .capacities
            .iter()
            .map(MemberCapacity::free_slabs)
            .collect();
        (early, remaining, logical, reported)
    }

    #[test]
    fn speed_weighted_placement_reduces_slow_member_ratio_without_stranding() {
        let free = [57, 15, 57, 15, 57, 29, 15, 57];
        let speeds = [22_221, 9_626, 29_696, 10_035, 15_053, 2_765, 3_379, 69_734];
        let (baseline, _, _, _) = fill_raid5(raid5_allocator(&free, None));
        let (early, remaining, logical, reported) =
            fill_raid5(raid5_allocator(&free, Some(&speeds)));
        assert!(early[5] <= 6 && early[5] * 2 < baseline[5]);
        assert_eq!(remaining, [0; 8]);
        assert_eq!(logical, reported.large_writable_bytes);
        assert!(reported.large_writable_bytes > reported.small_writable_bytes);
    }

    #[test]
    fn zero_stranding_guard_handles_tight_raid5_balance() {
        let (_, remaining, logical, reported) =
            fill_raid5(raid5_allocator(&[2, 2, 1], Some(&[10_240, 2_048, 20_480])));
        assert_eq!(remaining, [0; 3]);
        assert_eq!(logical, 3 * super::super::SLAB_BYTES);
        assert_eq!(logical, reported.large_writable_bytes);
        assert_eq!(
            reported.large_writable_bytes - reported.small_writable_bytes,
            super::super::SLAB_BYTES
        );
    }

    #[test]
    fn serial_hub_limit_spreads_slab_across_available_hubs() {
        let free = [12, 11, 10, 8, 7, 6];
        let speeds = [14_000, 12_000, 10_000, 10_000, 10_000, 10_000];
        for speeds in [None, Some(speeds.as_slice())] {
            let mut allocator = raid5_allocator(&free, speeds);
            for member in &mut allocator.members_mut()[..3] {
                member.hub_id = Some(0);
            }
            let baseline = allocator.choose_members(&free);
            assert!(baseline.iter().filter(|&&i| i < 3).count() > 1);

            allocator.set_hub_limits(BTreeMap::from([(0, 1)]));
            let slab = allocator.allocate_slab(1, SlabKind::Large).unwrap();
            assert_eq!(slab.members.len(), 4);
            assert_eq!(slab.members.iter().filter(|&&id| id < 3).count(), 1);
        }
    }

    #[test]
    fn serial_hub_limit_preserves_pinned_capacity_without_stranding() {
        let speeds = [10_240, 2_048, 20_480];
        for speeds in [None, Some(speeds.as_slice())] {
            let mut allocator = raid5_allocator(&[2, 2, 1], speeds);
            allocator.members_mut()[1].hub_id = Some(0);
            allocator.set_hub_limits(BTreeMap::from([(0, 1)]));

            let (_, remaining, logical, reported) = fill_raid5(allocator);
            assert_eq!(remaining, [0; 3]);
            assert_eq!(logical, 3 * super::super::SLAB_BYTES);
            assert_eq!(logical, reported.large_writable_bytes);
        }
    }
}
