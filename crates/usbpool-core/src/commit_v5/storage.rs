use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::Serialize;

use super::codec::{digest, Group, Stripe};
use super::replay::{ReplicaStatus, Scan, View};
use super::{hex, invalid};
use crate::io::shard_path;
use crate::mask::DOMAIN_STRIPE;
use crate::meta::StripeExtent;
use crate::parity::{self, xor_into};
use crate::shard_frame::{self, STRIPE_HEADER_LEN};
use crate::{LostRange, LostRangeKind, PayloadMask, PoolManifest, Result};

pub(super) struct Storage {
    pub roots: BTreeMap<u32, PathBuf>,
    pub stripe: usize,
    pub mask: Option<PayloadMask>,
    pub fingerprint: shard_frame::PoolFingerprint,
    pub free_override: Mutex<BTreeMap<u32, u64>>,
    pub publication: Arc<super::publication::Publication>,
    pub hubs: Mutex<HubWriteLimits>,
}

#[derive(Clone, Default)]
pub(super) struct HubWriteLimits {
    pub member_hubs: BTreeMap<u32, u32>,
    pub limits: BTreeMap<u32, usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum VerificationState {
    Unverified,
    Verified,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum RecoveryStatus {
    Complete,
    Degraded,
    Incomplete,
    Conflict,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct VerificationReport {
    pub head_seq: u64,
    pub head_hash: String,
    pub replica_status: [ReplicaStatus; 2],
    pub uncertain_tail: bool,
    pub ignored_tail_bytes: [u64; 2],
    pub missing_members: Vec<u32>,
    pub recovered_stripes: u64,
    pub unprotected_groups: Vec<u64>,
    pub inconsistent_parity: Vec<u64>,
    pub lost_ranges: Vec<LostRange>,
    pub lost_bytes: u64,
    pub verification_state: VerificationState,
    pub status: RecoveryStatus,
    pub hidden_imports: u64,
    pub hidden_import_bytes: u64,
    pub directory_sync_verified: bool,
}

pub(super) const DIRECTORY_SYNC_VERIFIED: bool = cfg!(unix);

pub(super) struct GroupCheck {
    pub target: Option<Vec<u8>>,
    missing: BTreeSet<u64>,
    recovered: Option<u64>,
    pub unprotected: bool,
    inconsistent: bool,
}

impl Storage {
    pub fn new(manifest: &PoolManifest, roots: BTreeMap<u32, PathBuf>) -> Result<Self> {
        Ok(Self {
            roots,
            stripe: manifest.stripe_size,
            mask: manifest
                .payload_mask_key
                .as_deref()
                .map(PayloadMask::from_hex)
                .transpose()?,
            fingerprint: shard_frame::pool_fingerprint(&manifest.pool_id),
            free_override: Mutex::new(BTreeMap::new()),
            publication: Default::default(),
            hubs: Default::default(),
        })
    }

    pub fn root(&self, id: u32) -> io::Result<&Path> {
        self.roots.get(&id).map(PathBuf::as_path).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotConnected,
                format!("v5 member {id} is missing"),
            )
        })
    }

    pub fn parity_path(&self, id: u32) -> io::Result<PathBuf> {
        Ok(self.root(id)?.join("data").join("parity.par"))
    }

    pub fn read_stripe(&self, file_id: u64, stripe: &Stripe) -> Result<Vec<u8>> {
        let path = shard_path(self.root(u32::from(stripe.member_id))?, file_id);
        let len = stripe.stored_len as usize;
        let mut frame = read_at(
            &path,
            stripe.payload_offset - STRIPE_HEADER_LEN as u64,
            STRIPE_HEADER_LEN + len,
        )?;
        if frame[..2] != *b"U3"
            || frame[2..8] != self.fingerprint
            || frame[8] != 3
            || digest(&frame) != stripe.frame_hash
        {
            return Err(invalid("stripe frame hash or identity mismatch"));
        }
        let extent = StripeExtent {
            write_gen: stripe.write_gen,
            disk_idx: stripe.member_id as usize,
            disk_offset: stripe.payload_offset,
            stored_len: len,
            codec: stripe.codec,
        };
        shard_frame::verify_extent_frame(
            &frame,
            file_id,
            stripe.stripe_idx,
            extent,
            self.mask.is_some(),
        )?;
        let payload = &mut frame[STRIPE_HEADER_LEN..];
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_STRIPE, file_id, stripe.stripe_idx, 0, payload);
        }
        let mut plain = vec![0; self.stripe];
        if stripe.codec == crate::StoredCodec::Zstd {
            let mut decoder = zstd::bulk::Decompressor::new()?;
            decoder.window_log_max(self.stripe.next_power_of_two().ilog2())?;
            if decoder.decompress_to_buffer(payload, plain.as_mut_slice())? != self.stripe {
                return Err(invalid("incorrect decoded Zstd stripe length"));
            }
        } else {
            crate::compress::decompress_stripe(stripe.codec, payload, self.stripe, &mut plain)?;
        }
        if digest(&plain) != stripe.plain_hash || plain.iter().all(|&b| b == 0) {
            return Err(invalid(
                "stripe plain hash mismatch or noncanonical zero stripe",
            ));
        }
        Ok(plain)
    }

    fn read_parity(&self, group: &Group) -> Result<Vec<u8>> {
        let frame = read_at(
            &self.parity_path(group.parity_member)?,
            group.parity_offset,
            parity::HEADER_LEN + self.stripe,
        )?;
        if digest(&frame) != group.parity_frame_hash {
            return Err(invalid("parity frame hash mismatch"));
        }
        let parity = parity::Group {
            id: group.group_id,
            disk: group.parity_member,
            offset: group.parity_offset,
            size: self.stripe,
            crc: u32::from_le_bytes(crate::pack::field(&frame, 28)),
            stripes: Vec::new(),
        };
        parity.decode(frame, self.mask)
    }

    pub fn check_group(&self, view: &View, group: &Group, target: Option<u64>) -> GroupCheck {
        let mut check = GroupCheck {
            target: None,
            missing: BTreeSet::new(),
            recovered: None,
            unprotected: false,
            inconsistent: false,
        };
        let parity = self.read_parity(group);
        let parity_ok = parity.is_ok();
        let mut xor = parity.unwrap_or_else(|_| vec![0; self.stripe]);
        let mut absent = None;
        for stripe in &group.stripes {
            match self.read_stripe(group.file_id, stripe).and_then(|plain| {
                self.check_eof(view, group, stripe.stripe_idx, &plain)?;
                Ok(plain)
            }) {
                Ok(plain) => {
                    xor_into(&mut xor, &plain);
                    if target == Some(stripe.stripe_idx) {
                        check.target = Some(plain);
                    }
                }
                Err(_) => {
                    check.missing.insert(stripe.stripe_idx);
                    absent = Some(stripe);
                }
            }
        }
        check.unprotected = !parity_ok || !check.missing.is_empty();
        if parity_ok {
            if let Some(stripe) = absent.filter(|_| check.missing.len() == 1) {
                if digest(&xor) == stripe.plain_hash
                    && xor.iter().any(|&byte| byte != 0)
                    && self.check_eof(view, group, stripe.stripe_idx, &xor).is_ok()
                {
                    check.missing.clear();
                    check.recovered = Some(stripe.stripe_idx);
                    if target == Some(stripe.stripe_idx) {
                        check.target = Some(xor);
                    }
                }
            } else if check.missing.is_empty() && xor.iter().any(|&byte| byte != 0) {
                check.unprotected = true;
                check.inconsistent = true;
            }
        }
        check
    }

    pub fn check_eof(&self, view: &View, group: &Group, idx: u64, plain: &[u8]) -> Result<()> {
        let size = view.group_file_sizes[&group.group_id];
        let stripe = self.stripe as u64;
        let tail = (size % stripe) as usize;
        if tail != 0 && idx == size / stripe && plain[tail..].iter().any(|&byte| byte != 0) {
            return Err(invalid("nonzero bytes beyond committed EOF"));
        }
        Ok(())
    }

    pub fn physical_bytes(&self) -> io::Result<u64> {
        let mut total = 0u64;
        for root in self.roots.values() {
            for entry in fs::read_dir(root)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if (name == super::LOG_NAME || name.starts_with("commit.v5-tail-"))
                    && entry.file_type()?.is_file()
                {
                    total = total.saturating_add(entry.metadata()?.len());
                }
            }
            for entry in fs::read_dir(root.join("data"))? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    total = total.saturating_add(entry.metadata()?.len());
                } else if entry.file_type()?.is_dir() {
                    for shard in fs::read_dir(entry.path())? {
                        let shard = shard?;
                        if shard.file_type()?.is_file() {
                            total = total.saturating_add(shard.metadata()?.len());
                        }
                    }
                }
            }
        }
        Ok(total)
    }

    pub fn report(&self, scan: &Scan, verify: bool) -> Result<VerificationReport> {
        let head = scan.head();
        let mut report = VerificationReport {
            head_seq: head.seq,
            head_hash: hex(&head.hash),
            replica_status: scan.replicas.each_ref().map(|r| r.status.clone()),
            uncertain_tail: !scan.missing.is_empty()
                || scan.replicas.iter().any(|r| {
                    matches!(
                        r.status,
                        ReplicaStatus::TornTail
                            | ReplicaStatus::Damaged(_)
                            | ReplicaStatus::MissingMember
                    )
                }),
            ignored_tail_bytes: scan
                .replicas
                .each_ref()
                .map(|r| r.len.saturating_sub(r.end())),
            missing_members: scan.missing.clone(),
            recovered_stripes: 0,
            unprotected_groups: Vec::new(),
            inconsistent_parity: Vec::new(),
            lost_ranges: Vec::new(),
            lost_bytes: 0,
            verification_state: if verify {
                VerificationState::Verified
            } else {
                VerificationState::Unverified
            },
            status: RecoveryStatus::Degraded,
            hidden_imports: 0,
            hidden_import_bytes: 0,
            directory_sync_verified: DIRECTORY_SYNC_VERIFIED,
        };
        if let Some(incoming) = scan.view.incoming() {
            for node in scan
                .view
                .nodes
                .values()
                .filter(|node| node.parent_id == incoming)
            {
                report.hidden_imports += 1;
                report.hidden_import_bytes = report.hidden_import_bytes.saturating_add(node.size);
            }
        }
        if !verify {
            return Ok(report);
        }
        for group in scan.view.groups.values() {
            let group_check = self.check_group(&scan.view, group, None);
            let is_live = |idx| {
                scan.view.mapping(group.file_id, idx).and_then(|m| m.group) == Some(group.group_id)
            };
            if group_check.recovered.is_some_and(is_live) {
                report.recovered_stripes += 1;
            }
            if group_check.unprotected {
                report.unprotected_groups.push(group.group_id);
            }
            if group_check.inconsistent {
                report.inconsistent_parity.push(group.group_id);
            }
            let node = scan.view.node(group.file_id)?;
            for idx in group_check.missing.into_iter().filter(|&idx| is_live(idx)) {
                if scan.view.hidden(node.id) {
                    continue;
                }
                let offset = idx * self.stripe as u64;
                let len = (node.size - offset).min(self.stripe as u64);
                report.lost_bytes = report
                    .lost_bytes
                    .checked_add(len)
                    .ok_or_else(|| invalid("loss bytes overflow"))?;
                report.lost_ranges.push(LostRange {
                    file_id: node.id,
                    path: scan.view.path(node.id)?,
                    offset,
                    len,
                    kind: LostRangeKind::Missing,
                });
            }
        }
        report.lost_ranges.sort_by_key(|r| (r.file_id, r.offset));
        let mut merged: Vec<LostRange> = Vec::new();
        for range in report.lost_ranges.drain(..) {
            if let Some(last) = merged.last_mut().filter(|last| {
                last.file_id == range.file_id && last.offset + last.len == range.offset
            }) {
                last.len += range.len;
            } else {
                merged.push(range);
            }
        }
        report.lost_ranges = merged;
        report.status = if report.lost_bytes > 0 {
            RecoveryStatus::Incomplete
        } else if report.uncertain_tail || !report.unprotected_groups.is_empty() {
            RecoveryStatus::Degraded
        } else {
            RecoveryStatus::Complete
        };
        Ok(report)
    }
}

fn read_at(path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected regular v5 backing file",
        ));
    }
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0; len];
    file.read_exact(&mut buf)?;
    Ok(buf)
}
