use super::placement::{
    stripe_budget, v5_min_data_width, MemberSpace as V5MemberSpace, GROUP_LOG_BYTES,
    STRIPE_LOG_BYTES,
};
use super::{log_members, V5Pool};
use crate::common::{frame::STRIPE_HEADER_LEN, parity, space::*};
use crate::{PoolEngine, PoolError, RaidMode, Result};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

impl PoolEngine {
    pub fn estimate_required_physical_bytes(
        &self,
        file: Option<u64>,
        _hint: Option<usize>,
        additional: u64,
    ) -> Result<u64> {
        let pool = &self.pool;
        let members = pool.usable_member_space()?;
        Ok(Self::estimate_v5(pool, file, additional, &members)?.0)
    }

    // The second value is the budget for each fixed log replica. Use the
    // one-stripe GROUP cost so a batch can narrow as members fill up.
    fn estimate_v5(
        pool: &V5Pool,
        file: Option<u64>,
        additional: u64,
        members: &BTreeMap<u32, V5MemberSpace>,
    ) -> Result<(u64, u64)> {
        validate_size(additional)?;
        let size = file
            .map(|id| pool.stat_id(id))
            .transpose()?
            .map_or(0, |node| node.size);
        let manifest = pool.manifest();
        let stripe = manifest.stripe_size as u64;
        let stripes = append_stripe_count(size, additional, stripe);
        let member_count = manifest.member_ids.len();
        let logs = log_members(member_count);
        if stripes == 0 {
            return Ok((0, 0));
        }

        // Covers commit framing and the updated file node for each planned
        // stripe, even if the input is split across separate writes.
        let log = stripes
            .checked_mul(1024 + GROUP_LOG_BYTES + STRIPE_LOG_BYTES)
            .ok_or_else(size_error)?;
        let data = stripes
            .checked_mul(stripe + STRIPE_HEADER_LEN as u64)
            .ok_or_else(size_error)?;
        let parity = if manifest.raid_mode == RaidMode::Raid5 {
            let minimum = stripe_budget(stripe, manifest.raid_mode);
            let eligible = members
                .iter()
                .filter(|(id, space)| space.data_free_bytes(logs.contains(id), 0) >= minimum)
                .count();
            let width = v5_min_data_width(member_count).min(eligible.saturating_sub(1).max(1));
            stripes
                .div_ceil(width as u64)
                .checked_mul(stripe + parity::HEADER_LEN as u64)
                .ok_or_else(size_error)?
        } else {
            0
        };
        let physical = data
            .checked_add(parity)
            .and_then(|bytes| bytes.checked_add(log.checked_mul(logs.len() as u64)?))
            .ok_or_else(size_error)?;
        Ok((physical, log))
    }

    pub fn try_reserve_space(
        &self,
        file: Option<u64>,
        additional: u64,
    ) -> Result<SpaceReservationGuard> {
        self.try_reserve_space_with_ttl(file, additional, SPACE_RESERVATION_TTL)
    }

    pub fn try_reserve_space_with_ttl(
        &self,
        file: Option<u64>,
        additional: u64,
        ttl: Duration,
    ) -> Result<SpaceReservationGuard> {
        self.reserve_v5(file, additional, ttl, None)
    }

    pub fn replace_space_reservation(
        &self,
        previous: &mut SpaceReservationGuard,
        additional: u64,
    ) -> Result<()> {
        let reservations = &self.reservations;
        if !previous.ledger.ptr_eq(&Arc::downgrade(reservations)) {
            return Err(PoolError::InvalidPoolState(
                "reservation belongs to another pool".into(),
            ));
        }
        *previous = self.reserve_v5(
            previous.file_id,
            additional,
            SPACE_RESERVATION_TTL,
            Some(previous.id),
        )?;
        Ok(())
    }

    fn reserve_v5(
        &self,
        file: Option<u64>,
        additional: u64,
        ttl: Duration,
        prior: Option<u64>,
    ) -> Result<SpaceReservationGuard> {
        let pool = &self.pool;
        let reservations = &self.reservations;
        let volume_domains = &self.volume_domains;
        if pool.is_read_only() {
            return Err(PoolError::InvalidPoolState(
                "cannot reserve space on a read-only pool".into(),
            ));
        }
        let members = pool.usable_member_space_cached()?;
        let mut distinct_free = BTreeMap::new();
        for (&id, space) in &members {
            let free = space.usable_free_bytes();
            let sample = distinct_free.entry(volume_domains[&id]).or_insert(free);
            *sample = (*sample).min(free);
        }
        let volume_free = distinct_free.into_values().fold(0u64, u64::saturating_add);
        let evaluate = |members: &BTreeMap<u32, V5MemberSpace>, volume_free| {
            let mut ledger = reservations.lock().unwrap();
            ledger.expire();
            let held = ledger.held_bytes(prior, None);
            let budget =
                Self::check_v5_reservation(pool, file, additional, members, volume_free, &held)?;
            Ok::<_, PoolError>((ledger, budget))
        };
        let (mut ledger, (physical_bytes, log_bytes)) = match evaluate(&members, volume_free) {
            Err(PoolError::OutOfSpace(_)) => {
                // Reclamation can make the cached sample too pessimistic. Do
                // the live I/O before retaking the ledger and rechecking holds.
                let members = pool.usable_member_space()?;
                let volume = self.volume_space_snapshot(Duration::ZERO)?;
                evaluate(&members, volume.physical_usable_free_bytes)?
            }
            result => result?,
        };
        let logs = log_members(pool.manifest().member_ids.len());
        let mut member_bytes: BTreeMap<_, _> = logs.iter().map(|&id| (id, log_bytes)).collect();
        // Data and parity are planned later. Only the replica shares are tied to member IDs.
        member_bytes.insert(u32::MAX, physical_bytes - log_bytes * logs.len() as u64);
        let expires_at = Instant::now()
            .checked_add(ttl)
            .ok_or_else(|| PoolError::InvalidConfig("space reservation TTL is too large".into()))?;
        let id = ledger.next_id;
        ledger.next_id = id.checked_add(1).ok_or_else(size_error)?;
        ledger.entries.insert(
            id,
            SpaceReservation {
                file_id: file,
                expires_at,
                member_bytes,
            },
        );
        if let Some(id) = prior {
            ledger.entries.remove(&id);
        }
        Ok(SpaceReservationGuard {
            ledger: Arc::downgrade(reservations),
            id,
            file_id: file,
            logical_bytes: additional,
            physical_bytes,
        })
    }

    fn check_v5_reservation(
        pool: &V5Pool,
        file: Option<u64>,
        additional: u64,
        members: &BTreeMap<u32, V5MemberSpace>,
        volume_free: u64,
        held: &BTreeMap<u32, u64>,
    ) -> Result<(u64, u64)> {
        let (physical_bytes, log_bytes) = Self::estimate_v5(pool, file, additional, members)?;
        let manifest = pool.manifest();
        let logs = log_members(manifest.member_ids.len());
        let mut sum_free = 0u64;
        let mut max_free = 0;
        let mut eligible = 0;
        let minimum = stripe_budget(manifest.stripe_size as u64, manifest.raid_mode);
        for (&id, member) in members {
            let free = member.usable_free_bytes();
            sum_free = sum_free.saturating_add(free);
            max_free = max_free.max(free);
            let is_log = logs.contains(&id);
            let replica_bytes = log_bytes.saturating_add(held.get(&id).copied().unwrap_or(0));
            if member.data_free_bytes(is_log, replica_bytes) >= minimum {
                eligible += 1;
            }
        }
        let raid5 = manifest.raid_mode == RaidMode::Raid5;
        if raid5 {
            sum_free = sum_free.min(sum_free.saturating_sub(max_free).saturating_mul(2));
        }
        sum_free = sum_free.min(volume_free);
        if physical_bytes != 0
            && ((raid5 && eligible < 2)
                || physical_bytes > sum_free.saturating_sub(sum_space_bytes(held))
                || logs.iter().any(|id| {
                    members.get(id).is_none_or(|member| {
                        log_bytes
                            > member
                                .usable_free_bytes()
                                .saturating_sub(held.get(id).copied().unwrap_or(0))
                    })
                }))
        {
            return Err(write_space_error(additional));
        }
        Ok((physical_bytes, log_bytes))
    }

    pub fn reserved_space_bytes(&self) -> u64 {
        let reservations = &self.reservations;
        let mut ledger = reservations.lock().unwrap();
        ledger.expire();
        sum_space_bytes(&ledger.held_bytes(None, None))
    }
}
