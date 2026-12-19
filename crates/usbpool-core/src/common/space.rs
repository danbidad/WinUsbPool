use super::frame::STRIPE_HEADER_LEN;
use super::{
    durable_fs::{disk_space, reserved},
    flight::member_io_with_context,
    manifest::MemberRoot,
};
use crate::{DeviceFaultDomainReport, MemberState, PoolError, PoolManifest, RaidMode, Result};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Mutex, Weak},
    time::{Duration, Instant},
};

pub(crate) const SPACE_RESERVATION_TTL: Duration = Duration::from_secs(30);
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemberSpace {
    pub member_id: u32,
    pub state: MemberState,
    pub root: PathBuf,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub reserved_bytes: u64,
    pub usable_total_bytes: u64,
    pub usable_free_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeSpace {
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
    /// Effective free space before write reservations.
    pub theoretical_free_bytes: u64,
    /// Remaining physical bytes held for outstanding writes.
    pub reserved_write_bytes: u64,
    /// Estimated writable logical bytes for a new uncompressed file.
    pub conservative_writable_bytes: u64,
    pub physical_usable_total_bytes: u64,
    pub physical_usable_free_bytes: u64,
    pub reserved_total_bytes: u64,
    pub members: Vec<MemberSpace>,
}

#[derive(Default)]
pub(crate) struct SpaceReservationLedger {
    pub(crate) next_id: u64,
    pub(crate) entries: BTreeMap<u64, SpaceReservation>,
}

pub(crate) struct SpaceReservation {
    pub(crate) file_id: Option<u64>,
    pub(crate) expires_at: Instant,
    pub(crate) member_bytes: BTreeMap<u32, u64>,
}

impl SpaceReservationLedger {
    pub(crate) fn expire(&mut self) {
        let now = Instant::now();
        self.entries.retain(|_, entry| entry.expires_at > now);
    }

    pub(crate) fn held_bytes(
        &self,
        except: Option<u64>,
        writing_file: Option<u64>,
    ) -> BTreeMap<u32, u64> {
        let mut held = BTreeMap::<u32, u64>::new();
        for (&id, entry) in &self.entries {
            if Some(id) != except && (writing_file.is_none() || entry.file_id != writing_file) {
                for (&member, &bytes) in &entry.member_bytes {
                    let total = held.entry(member).or_default();
                    *total = total.saturating_add(bytes);
                }
            }
        }
        held
    }
}

/// A temporary claim against the pool's remaining space. Dropping the guard cancels the claim.
#[derive(Debug)]
pub struct SpaceReservationGuard {
    pub(crate) ledger: Weak<Mutex<SpaceReservationLedger>>,
    pub(crate) id: u64,
    pub(crate) file_id: Option<u64>,
    pub(crate) logical_bytes: u64,
    pub(crate) physical_bytes: u64,
}

impl SpaceReservationGuard {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }

    pub fn physical_bytes(&self) -> u64 {
        self.physical_bytes
    }

    /// Retire the claim after the caller has committed its write.
    pub fn commit(self) {}

    /// Cancel the claim before writing.
    pub fn release(self) {}
}

impl Drop for SpaceReservationGuard {
    fn drop(&mut self) {
        if let Some(ledger) = self.ledger.upgrade() {
            ledger.lock().unwrap().entries.remove(&self.id);
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolInfo {
    pub manifest: PoolManifest,
    pub members: Vec<MemberSpace>,
    pub device_topology: DeviceFaultDomainReport,
    pub effective_total_bytes: u64,
    pub effective_free_bytes: u64,
    pub physical_usable_total_bytes: u64,
    pub physical_usable_free_bytes: u64,
    pub meta_dir: PathBuf,
    pub ssd_meta_bytes: u64,
    pub ssd_tail_bytes: u64,
    pub ssd_stage_bytes: u64,
    pub pending_dirty_stripes: u64,
    pub logical_usb_bytes: u64,
    pub physical_usb_bytes: u64,
    pub zero_stripes_skipped: u64,
    pub incompressible_files_skipped: u64,
    pub hot_files_count: u64,
    pub hot_tier_bytes: u64,
    pub reserved_usb_bytes: u64,
}
pub(crate) fn size_error() -> PoolError {
    PoolError::InvalidConfig("file size exceeds SQLite integer range".into())
}

pub(crate) fn validate_size(size: u64) -> Result<()> {
    if size > i64::MAX as u64 {
        return Err(size_error());
    }
    Ok(())
}
pub(crate) fn space_with_identities(
    roots: &[MemberRoot],
    reserve_percent: u8,
    raid_mode: RaidMode,
    stripe_size: u64,
    volume_ids: impl Iterator<Item = Option<String>>,
) -> Result<VolumeSpace> {
    let members = measure_member_space(roots, reserve_percent)?;
    Ok(volume_from_distinct_volumes(
        members,
        raid_mode,
        stripe_size,
        volume_ids,
    ))
}

fn measure_member_space(roots: &[MemberRoot], reserve_percent: u8) -> Result<Vec<MemberSpace>> {
    roots
        .iter()
        .map(|member| measure_one_member(member, reserve_percent))
        .collect()
}

fn measure_one_member(
    (member_id, root, state): &MemberRoot,
    reserve_percent: u8,
) -> Result<MemberSpace> {
    let (total_bytes, free_bytes) = disk_space(root)
        .map_err(|err| member_io_with_context(*member_id, crate::MemberOp::Space, err))?;
    let reserved_bytes = reserved(total_bytes, reserve_percent);
    Ok(MemberSpace {
        member_id: *member_id,
        state: *state,
        root: root.clone(),
        total_bytes,
        free_bytes,
        reserved_bytes,
        usable_total_bytes: total_bytes.saturating_sub(reserved_bytes),
        usable_free_bytes: free_bytes.saturating_sub(reserved_bytes),
    })
}

fn volume_from_distinct_volumes(
    members: Vec<MemberSpace>,
    raid_mode: RaidMode,
    stripe_size: u64,
    volume_ids: impl Iterator<Item = Option<String>>,
) -> VolumeSpace {
    let domains = write_space_domains(&members, volume_ids);
    volume_from_domains(members, raid_mode, stripe_size, &domains)
}

fn write_space_domains(
    members: &[MemberSpace],
    volume_ids: impl Iterator<Item = Option<String>>,
) -> BTreeMap<u32, u32> {
    let mut seen = BTreeMap::new();
    members
        .iter()
        .zip(volume_ids)
        .filter(|(member, _)| member.state == MemberState::Active)
        .map(|(member, volume_id)| {
            let id = member.member_id;
            let domain = volume_id.map_or(id, |volume| *seen.entry(volume).or_insert(id));
            (id, domain)
        })
        .collect()
}

pub(crate) fn volume_from_domains(
    members: Vec<MemberSpace>,
    raid_mode: RaidMode,
    stripe_size: u64,
    domains: &BTreeMap<u32, u32>,
) -> VolumeSpace {
    let distinct_active: Vec<_> = members
        .iter()
        .filter(|member| domains.get(&member.member_id) == Some(&member.member_id))
        .collect();
    let sum = |f: fn(&MemberSpace) -> u64| {
        distinct_active
            .iter()
            .map(|member| f(member))
            .fold(0u64, u64::saturating_add)
    };
    let physical_usable_total_bytes = sum(|m| m.usable_total_bytes);
    let physical_usable_free_bytes = sum(|m| m.usable_free_bytes);
    let (effective_total_bytes, effective_free_bytes) = if raid_mode == RaidMode::Raid5 {
        let total: Vec<_> = distinct_active
            .iter()
            .map(|m| m.usable_total_bytes)
            .collect();
        let free: Vec<_> = distinct_active
            .iter()
            .map(|m| m.usable_free_bytes)
            .collect();
        let total = raid5_logical_capacity(&total, stripe_size);
        (total, raid5_logical_capacity(&free, stripe_size).min(total))
    } else {
        (physical_usable_total_bytes, physical_usable_free_bytes)
    };
    VolumeSpace {
        effective_total_bytes,
        effective_free_bytes,
        theoretical_free_bytes: effective_free_bytes,
        reserved_write_bytes: 0,
        conservative_writable_bytes: 0,
        physical_usable_total_bytes,
        physical_usable_free_bytes,
        reserved_total_bytes: sum(|m| m.reserved_bytes),
        members,
    }
}

pub(crate) fn sum_space_bytes(bytes: &BTreeMap<u32, u64>) -> u64 {
    bytes.values().copied().fold(0, u64::saturating_add)
}

pub(crate) fn write_space_error(logical_bytes: u64) -> PoolError {
    PoolError::OutOfSpace(format!(
        "cannot fit {logical_bytes} bytes with shard and parity overhead"
    ))
}

pub(crate) fn append_stripe_count(size: u64, additional: u64, stripe: u64) -> u64 {
    if additional == 0 {
        return 0;
    }
    (size % stripe + additional).div_ceil(stripe)
}

fn raid5_logical_capacity(capacities: &[u64], stripe_size: u64) -> u64 {
    let slot_bytes = stripe_size.saturating_add(STRIPE_HEADER_LEN as u64);
    if slot_bytes == 0 || stripe_size == 0 {
        return 0;
    }
    let mut sum = 0u128;
    let mut max_slots = 0u128;
    for &bytes in capacities {
        let slots = u128::from(bytes / slot_bytes);
        sum += slots;
        max_slots = max_slots.max(slots);
    }
    (sum - max_slots)
        .saturating_mul(u128::from(stripe_size))
        .min(u128::from(u64::MAX)) as u64
}
