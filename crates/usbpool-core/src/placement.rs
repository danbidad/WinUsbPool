//! Smooth weighted placement using the current usable free bytes of each active member.

use crate::{PoolError, Result};

#[derive(Clone)]
pub struct CapacityPlacement {
    stripe_size: u64,
    members: Vec<Candidate>,
}

#[derive(Clone)]
struct Candidate {
    id: u32,
    free: u64,
    current: i128,
}

impl CapacityPlacement {
    /// Supply active members as (member_id, usable_free_bytes).
    pub fn new(stripe_size: usize, members: &[(u32, u64)]) -> Self {
        assert!(stripe_size > 0);
        let mut members: Vec<_> = members
            .iter()
            .map(|&(id, free)| Candidate {
                id,
                free,
                current: 0,
            })
            .collect();
        members.sort_unstable_by_key(|member| member.id);
        Self {
            stripe_size: stripe_size as u64,
            members,
        }
    }

    pub(crate) fn refresh(&mut self, free: &[(u32, u64)]) {
        for (member, &(id, bytes)) in self.members.iter_mut().zip(free) {
            debug_assert_eq!(member.id, id);
            member.free = bytes;
        }
    }

    /// Choose a destination and immediately debit the stored length.
    pub fn place(&mut self, required_bytes: u64) -> Result<u32> {
        let mut best = None;
        let mut fallback = None;
        let mut total = 0;
        for (index, member) in self.members.iter_mut().enumerate() {
            if member.free < required_bytes {
                member.current = 0;
                continue;
            }
            let weight = i128::from(member.free / self.stripe_size);
            if weight == 0 {
                member.current = 0;
                fallback.get_or_insert(index);
                continue;
            }
            total += weight;
            member.current += weight;
            if best.is_none_or(|(_, current)| member.current > current) {
                best = Some((index, member.current));
            }
        }
        let index = best.map(|(index, _)| index).or(fallback).ok_or_else(|| {
            PoolError::OutOfSpace(format!(
                "no active member has {required_bytes} usable free bytes"
            ))
        })?;
        let member = &mut self.members[index];
        member.current -= total;
        member.free -= required_bytes;
        Ok(member.id)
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
}
