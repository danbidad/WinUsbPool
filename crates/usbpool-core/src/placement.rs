//! Smooth weighted placement using the current usable free bytes of each active member.

use crate::{PoolError, Result};

const MAX_THROUGHPUT_PENALTY: u64 = 4;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemberPlacementHint {
    pub member_id: u32,
    pub usable_free_bytes: u64,
    pub write_latency_ewma_us: u64,
    pub write_throughput_ewma_bps: u64,
    pub pending_ops: u64,
    pub hub_group: Option<u32>,
}

#[derive(Clone)]
pub struct CapacityPlacement {
    stripe_size: u64,
    members: Vec<Candidate>,
    fastest_write_us: u64,
    throughput_weighting: bool,
    fastest_write_bps: u64,
}

#[derive(Clone)]
struct Candidate {
    hint: MemberPlacementHint,
    current: i128,
}

impl CapacityPlacement {
    /// Supply active members as (member_id, usable_free_bytes).
    pub fn new(stripe_size: usize, members: &[(u32, u64)]) -> Self {
        assert!(stripe_size > 0);
        let mut members: Vec<_> = members
            .iter()
            .map(|&(id, free)| Candidate {
                hint: MemberPlacementHint {
                    member_id: id,
                    usable_free_bytes: free,
                    ..Default::default()
                },
                current: 0,
            })
            .collect();
        members.sort_unstable_by_key(|member| member.hint.member_id);
        Self {
            stripe_size: stripe_size as u64,
            members,
            fastest_write_us: 1,
            throughput_weighting: false,
            fastest_write_bps: 0,
        }
    }

    pub fn set_throughput_weighting(&mut self, enabled: bool) {
        self.throughput_weighting = enabled;
    }

    pub fn throughput_weighting(&self) -> bool {
        self.throughput_weighting
    }

    pub(crate) fn refresh(&mut self, free: &[(u32, u64)]) {
        for (member, &(id, bytes)) in self.members.iter_mut().zip(free) {
            debug_assert_eq!(member.hint.member_id, id);
            member.hint.usable_free_bytes = bytes;
        }
    }

    /// Refresh known active members while retaining their scheduling credits.
    pub fn update_feedback(&mut self, feedback: &[MemberPlacementHint]) {
        for &hint in feedback {
            if let Ok(index) = self
                .members
                .binary_search_by_key(&hint.member_id, |m| m.hint.member_id)
            {
                self.members[index].hint = hint;
            }
        }
        self.fastest_write_us = self
            .members
            .iter()
            .map(|member| member.hint.write_latency_ewma_us)
            .filter(|&sample| sample != 0)
            .min()
            .unwrap_or(1);
        self.fastest_write_bps = self
            .members
            .iter()
            .map(|member| member.hint.write_throughput_ewma_bps)
            .max()
            .unwrap_or(0);
    }

    pub(crate) fn feedback(&self) -> impl Iterator<Item = MemberPlacementHint> + '_ {
        self.members.iter().map(|member| member.hint)
    }

    pub(crate) fn hub_group(&self, id: u32) -> Option<u32> {
        let index = self
            .members
            .binary_search_by_key(&id, |m| m.hint.member_id)
            .ok()?;
        self.members[index].hint.hub_group
    }

    pub(crate) fn debit(&mut self, id: u32, bytes: u64) -> Result<()> {
        let member = self
            .members
            .iter_mut()
            .find(|member| member.hint.member_id == id)
            .expect("selected placement member");
        member.hint.usable_free_bytes = member
            .hint
            .usable_free_bytes
            .checked_sub(bytes)
            .ok_or_else(|| PoolError::OutOfSpace(format!("member {id} cannot fit shard header")))?;
        Ok(())
    }

    /// Choose a destination and immediately debit the stored length.
    pub fn place(&mut self, required_bytes: u64) -> Result<u32> {
        self.place_with_avoid_hub(required_bytes, None)
    }

    pub fn place_with_avoid_hub(
        &mut self,
        required_bytes: u64,
        last_hub: Option<u32>,
    ) -> Result<u32> {
        self.place_excluding(required_bytes, last_hub, &[])
    }

    pub(crate) fn place_excluding(
        &mut self,
        required_bytes: u64,
        last_hub: Option<u32>,
        excluded: &[u32],
    ) -> Result<u32> {
        self.place_excluding_with_overhead(required_bytes, last_hub, excluded, |_| 0)
    }

    pub(crate) fn place_excluding_with_overhead(
        &mut self,
        base_bytes: u64,
        last_hub: Option<u32>,
        excluded: &[u32],
        extra_bytes: impl Fn(u32) -> u64,
    ) -> Result<u32> {
        let required = |id| base_bytes.saturating_add(extra_bytes(id));
        let avoid_hub = last_hub.filter(|&hub| {
            self.members.iter().any(|member| {
                !excluded.contains(&member.hint.member_id)
                    && member.hint.usable_free_bytes >= required(member.hint.member_id)
                    && member.hint.hub_group.is_some_and(|group| group != hub)
            })
        });
        let mut best = None;
        let mut total = 0;
        for (index, member) in self.members.iter_mut().enumerate() {
            let hint = member.hint;
            if excluded.contains(&hint.member_id) {
                continue;
            }
            if hint.usable_free_bytes < required(hint.member_id) {
                member.current = 0;
                continue;
            }
            if avoid_hub.is_some_and(|hub| hint.hub_group.is_none_or(|group| group == hub)) {
                continue;
            }
            let speed_penalty = if self.throughput_weighting
                && self.fastest_write_bps > 0
                && hint.write_throughput_ewma_bps > 0
            {
                (self.fastest_write_bps / hint.write_throughput_ewma_bps)
                    .clamp(1, MAX_THROUGHPUT_PENALTY)
            } else {
                (hint.write_latency_ewma_us / self.fastest_write_us).max(1)
            };
            let queue_penalty = hint.pending_ops.saturating_add(1);
            let weight = i128::from(
                (hint.usable_free_bytes / self.stripe_size / speed_penalty / queue_penalty).max(1),
            );
            total += weight;
            member.current += weight;
            if best.is_none_or(|(_, current)| member.current > current) {
                best = Some((index, member.current));
            }
        }
        let index = best.map(|(index, _)| index).ok_or_else(|| {
            PoolError::OutOfSpace(format!(
                "no active member can fit {base_bytes} bytes plus placement overhead"
            ))
        })?;
        let member = &mut self.members[index];
        member.current -= total;
        member.hint.usable_free_bytes -= required(member.hint.member_id);
        Ok(member.hint.member_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smooth_placement_interleaves_proportional_capacity() {
        let mut placer = CapacityPlacement::new(1, &[(0, 32), (2, 64), (3, 128)]);
        let allocation: Vec<_> = (0..7).map(|_| placer.place(1).unwrap()).collect();
        assert_eq!(allocation, [3, 2, 3, 0, 3, 2, 3]);

        let mut placer = CapacityPlacement::new(4096, &[(0, 0), (2, 4096), (3, 1024)]);
        assert_eq!(placer.place(4096).unwrap(), 2);
        assert_eq!(placer.place(1024).unwrap(), 3);
        assert!(matches!(placer.place(1), Err(PoolError::OutOfSpace(_))));
        assert!(placer.place(0).is_ok());
    }

    #[test]
    fn throughput_replaces_latency_and_caps_the_penalty() {
        const FREE: u64 = 1 << 30;
        let mut placer = CapacityPlacement::new(4096, &[(0, FREE), (1, FREE)]);
        let mut hints = [
            MemberPlacementHint {
                member_id: 0,
                usable_free_bytes: FREE,
                write_latency_ewma_us: 100,
                write_throughput_ewma_bps: 4096 * 1_000_000 / 100,
                ..Default::default()
            },
            MemberPlacementHint {
                member_id: 1,
                usable_free_bytes: FREE,
                write_latency_ewma_us: 400,
                write_throughput_ewma_bps: 65536 * 1_000_000 / 400,
                ..Default::default()
            },
        ];
        let sample_placements = |mut placer: CapacityPlacement| {
            let mut counts = [0; 2];
            for _ in 0..100 {
                counts[placer.place(4096).unwrap() as usize] += 1;
            }
            counts
        };
        placer.update_feedback(&hints);
        assert!(!placer.throughput_weighting());
        let latency = sample_placements(placer.clone());
        placer.set_throughput_weighting(true);
        assert!(placer.throughput_weighting());
        let throughput = sample_placements(placer.clone());
        hints[0].write_throughput_ewma_bps = 1;
        placer.update_feedback(&hints);
        let capped = sample_placements(placer.clone());
        assert_eq!(latency, [80, 20]);
        assert_eq!(throughput, [20, 80]);
        assert_eq!(capped, throughput);
        println!("placements A/B of 100: latency={latency:?}, throughput={throughput:?}, extreme ratio={capped:?}");

        hints[1].write_throughput_ewma_bps = 0;
        placer.update_feedback(&hints);
        assert_eq!(sample_placements(placer.clone()), latency);
        hints[0].write_throughput_ewma_bps = 0;
        placer.update_feedback(&hints);
        assert_eq!(sample_placements(placer.clone()), latency);
        placer.set_throughput_weighting(false);
        assert!(!placer.throughput_weighting());
    }

    #[test]
    fn throughput_preserves_hub_avoidance_exclusions_and_reservations() {
        let mut placer = CapacityPlacement::new(4, &[(0, 18), (1, 6), (2, 6)]);
        placer.set_throughput_weighting(true);
        placer.update_feedback(&[
            MemberPlacementHint {
                member_id: 0,
                usable_free_bytes: 18,
                write_throughput_ewma_bps: 1_000_000,
                hub_group: Some(7),
                ..Default::default()
            },
            MemberPlacementHint {
                member_id: 1,
                usable_free_bytes: 6,
                write_throughput_ewma_bps: 1,
                hub_group: Some(7),
                ..Default::default()
            },
            MemberPlacementHint {
                member_id: 2,
                usable_free_bytes: 6,
                write_throughput_ewma_bps: 1,
                hub_group: Some(9),
                ..Default::default()
            },
        ]);
        let mut place = |last_hub, excluded: &[u32]| {
            placer.place_excluding_with_overhead(4, last_hub, excluded, |_| 2)
        };
        assert_eq!(place(Some(7), &[]).unwrap(), 2);
        assert_eq!(place(Some(9), &[0, 2]).unwrap(), 1);
        assert!(matches!(
            place(Some(7), &[0]),
            Err(PoolError::OutOfSpace(_))
        ));
        assert_eq!(place(Some(7), &[]).unwrap(), 0);
        assert_eq!(place(Some(7), &[]).unwrap(), 0);
        assert_eq!(place(Some(7), &[]).unwrap(), 0);
        assert!(matches!(place(None, &[]), Err(PoolError::OutOfSpace(_))));
    }
}
