use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use serde::Serialize;
use uuid::Uuid;

use super::codec::{self, Body, Group, Hash, Operation, Record, HEADER_LEN};
use super::{hex, invalid, LOG_NAME};
use crate::meta::{name_key, path_parts, FileEntry, FileTier, NodeKind};
use crate::{PayloadMask, PoolError, PoolManifest, Result, StoredCodec};

pub(super) const INCOMING: &str = ".wup5-incoming";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Mapping {
    pub end: u64,
    pub group: Option<u64>,
}

#[derive(Clone, Default)]
pub(super) struct View {
    pub nodes: BTreeMap<u64, FileEntry>,
    children: BTreeMap<(u64, String), u64>,
    pub maps: BTreeMap<u64, BTreeMap<u64, Mapping>>,
    pub groups: BTreeMap<u64, Group>,
    pub group_file_sizes: BTreeMap<u64, u64>,
    pub max_node: u64,
    pub max_group: u64,
    pub max_generation: u64,
    shard_ends: BTreeMap<(u64, u16), u64>,
    parity_ends: BTreeMap<u32, u64>,
}

impl View {
    pub fn root(manifest: &PoolManifest) -> Result<Self> {
        let time = manifest
            .created_at_unix_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| invalid("root timestamp overflow"))?;
        let root = FileEntry {
            id: 1,
            parent_id: 1,
            size: 0,
            name: String::new(),
            kind: NodeKind::Directory,
            created_ns: time,
            modified_ns: time,
            accessed_ns: time,
            attributes: 0x10,
            tier: FileTier::Normal,
            last_write_ns: time,
            random_writes: 0,
            incompressible: false,
        };
        Ok(Self {
            nodes: BTreeMap::from([(1, root)]),
            max_node: 1,
            ..Self::default()
        })
    }

    pub fn node(&self, id: u64) -> Result<&FileEntry> {
        self.nodes.get(&id).ok_or(PoolError::NotFound)
    }

    pub fn child(&self, parent: u64, name: &str) -> Option<u64> {
        self.children.get(&(parent, name_key(name))).copied()
    }

    pub fn has_children(&self, id: u64) -> bool {
        self.children
            .range((id, String::new())..)
            .next()
            .is_some_and(|((parent, _), _)| *parent == id)
    }

    pub fn lookup(&self, path: &str) -> Result<u64> {
        let mut id = 1;
        for part in path_parts(path)? {
            if id == 1 && super::reserved_import_name(part) {
                return Err(PoolError::NotFound);
            }
            if self.node(id)?.kind != NodeKind::Directory {
                return Err(PoolError::NotADirectory);
            }
            id = self.child(id, part).ok_or(PoolError::NotFound)?;
        }
        Ok(id)
    }

    pub fn path(&self, mut id: u64) -> Result<String> {
        let mut parts = Vec::new();
        while id != 1 {
            let node = self.node(id)?;
            parts.push(node.name.as_str());
            id = node.parent_id;
        }
        parts.reverse();
        Ok(parts.join("/"))
    }

    pub fn incoming(&self) -> Option<u64> {
        self.child(1, INCOMING)
    }

    pub fn hidden(&self, id: u64) -> bool {
        self.incoming().is_some_and(|incoming| {
            id == incoming || self.nodes.get(&id).is_some_and(|n| n.parent_id == incoming)
        })
    }

    pub fn mapping(&self, file: u64, idx: u64) -> Option<Mapping> {
        self.maps
            .get(&file)?
            .range(..=idx)
            .next_back()
            .map(|(_, &mapping)| mapping)
            .filter(|mapping| idx < mapping.end)
    }

    pub fn apply(&self, record: &Record, stripe: u64, members: usize) -> Result<Self> {
        let Body::Commit(operations) = &record.body else {
            return Err(invalid("unexpected GENESIS"));
        };
        let mut next = self.clone();
        let incoming = self.incoming();
        // Removing leaves cannot introduce a cycle or a duplicate name. Keep
        // the existing tree index and release only the deleted files' groups.
        if operations.iter().all(|op| matches!(op, Operation::Delete(_))) {
            for op in operations {
                let Operation::Delete(id) = op else { unreachable!() };
                if *id == 1 || Some(*id) == incoming {
                    return Err(invalid("cannot delete a reserved directory"));
                }
                let node = next.nodes.remove(id).ok_or_else(|| invalid("DELETE of unknown node"))?;
                next.children.remove(&(node.parent_id, name_key(&node.name)));
                if let Some(ranges) = next.maps.remove(id) {
                    for group in ranges.values().filter_map(|mapping| mapping.group) {
                        next.groups.remove(&group);
                        next.group_file_sizes.remove(&group);
                    }
                }
            }
            // Validate after the whole commit so parent/child order is immaterial.
            if operations.iter().any(|op| matches!(op, Operation::Delete(id) if next.has_children(*id))) {
                return Err(invalid("missing parent after DELETE"));
            }
            next.shard_ends.retain(|(file, _), _| next.nodes.contains_key(file));
            return Ok(next);
        }
        let mut nodes = BTreeSet::new();
        let mut deletes = BTreeSet::new();
        for op in operations {
            match op {
                Operation::Delete(id) => {
                    if Some(*id) == incoming {
                        return Err(invalid("incoming directory cannot be deleted"));
                    }
                    next.nodes
                        .remove(id)
                        .ok_or_else(|| invalid("DELETE of unknown node"))?;
                    deletes.insert(*id);
                    next.maps.remove(id);
                    next.shard_ends.retain(|(file, _), _| file != id);
                }
                Operation::Node(node) => {
                    if Some(node.id) == incoming {
                        return Err(invalid("incoming directory cannot be changed"));
                    }
                    if deletes.contains(&node.id) {
                        return Err(invalid("NODE and DELETE share an ID"));
                    }
                    if let Some(old) = self.nodes.get(&node.id) {
                        if old.kind != node.kind {
                            return Err(invalid("node kind changed"));
                        }
                        if Some(node.parent_id) == incoming && node.parent_id != old.parent_id {
                            return Err(invalid(
                                "existing node cannot enter the incoming directory",
                            ));
                        }
                    } else {
                        if node.id <= next.max_node {
                            return Err(invalid("node ID reused or out of order"));
                        }
                        next.max_node = node.id;
                    }
                    next.nodes.insert(node.id, node.clone());
                    nodes.insert(node.id);
                }
                _ => {}
            }
        }
        next.validate_tree()?;
        let mut updates = BTreeMap::<u64, BTreeMap<u64, Mapping>>::new();
        for op in operations {
            match op {
                Operation::Group(group) => {
                    let limit = next.changed_file(group.file_id, &nodes, stripe)?;
                    next.validate_group(group, stripe, members, limit)?;
                    for entry in &group.stripes {
                        add_mapping(
                            updates.entry(group.file_id).or_default(),
                            entry.stripe_idx,
                            Mapping {
                                end: codec::end(entry.stripe_idx, 1)?,
                                group: Some(group.group_id),
                            },
                        )?;
                    }
                    let file_size = next.node(group.file_id)?.size;
                    next.groups.insert(group.group_id, group.clone());
                    next.group_file_sizes.insert(group.group_id, file_size);
                }
                Operation::Zero {
                    file_id,
                    first_stripe,
                    count,
                } => {
                    let limit = next.changed_file(*file_id, &nodes, stripe)?;
                    let end = codec::end(*first_stripe, *count)?;
                    if end > limit {
                        return Err(invalid("ZERO exceeds EOF"));
                    }
                    add_mapping(
                        updates.entry(*file_id).or_default(),
                        *first_stripe,
                        Mapping { end, group: None },
                    )?;
                }
                _ => {}
            }
        }
        for id in nodes {
            let node = next.node(id)?;
            if node.kind == NodeKind::Directory {
                continue;
            }
            let limit = node.size.div_ceil(stripe);
            let prior_size = self.nodes.get(&id).map_or(0, |old| old.size);
            if node.size < prior_size && node.size % stripe != 0 {
                let last = limit - 1;
                if self.mapping(id, last).is_some_and(|m| m.group.is_some())
                    && !updates.get(&id).is_some_and(|ranges| {
                        ranges
                            .range(..=last)
                            .next_back()
                            .is_some_and(|(_, m)| m.end > last)
                    })
                {
                    return Err(invalid("partial truncate must replace the final stripe"));
                }
            }
            let ranges = next.maps.entry(id).or_default();
            if let Some(changes) = updates.remove(&id) {
                for (start, mapping) in changes {
                    overlay(ranges, start, mapping);
                }
            }
            drop(ranges.split_off(&limit));
            if let Some(mut entry) = ranges.last_entry() {
                let last = entry.get_mut();
                last.end = last.end.min(limit);
            }
            let mut position = 0;
            for (&start, range) in ranges.iter() {
                if start != position {
                    return Err(invalid("gap in logical stripe coverage"));
                }
                position = range.end;
            }
            if position != limit {
                return Err(invalid("missing stripe coverage at EOF"));
            }
            if limit == 0 {
                next.maps.remove(&id);
            }
        }
        let live_groups: BTreeSet<_> = next
            .maps
            .values()
            .flat_map(|m| m.values().filter_map(|m| m.group))
            .collect();
        next.groups.retain(|id, _| live_groups.contains(id));
        next.group_file_sizes
            .retain(|id, _| live_groups.contains(id));
        Ok(next)
    }

    fn changed_file(&self, id: u64, nodes: &BTreeSet<u64>, stripe: u64) -> Result<u64> {
        let node = self.node(id)?;
        if !nodes.contains(&id) || node.kind != NodeKind::File {
            return Err(invalid("mapping change requires a file NODE"));
        }
        Ok(node.size.div_ceil(stripe))
    }

    fn validate_tree(&mut self) -> Result<()> {
        self.children.clear();
        for (&id, node) in self.nodes.range(2..) {
            if self.node(node.parent_id)?.kind != NodeKind::Directory
                || (node.kind == NodeKind::Directory && node.size != 0)
            {
                return Err(invalid("invalid directory or parent"));
            }
            if self
                .children
                .insert((node.parent_id, name_key(&node.name)), id)
                .is_some()
            {
                return Err(invalid("duplicate sibling name"));
            }
        }
        let mut checked = BTreeSet::from([1]);
        for &id in self.nodes.keys() {
            let mut pending = BTreeSet::new();
            let mut ancestor = id;
            while !checked.contains(&ancestor) {
                if !pending.insert(ancestor) {
                    return Err(invalid("parent cycle"));
                }
                ancestor = self.node(ancestor)?.parent_id;
            }
            checked.append(&mut pending);
        }
        if let Some(id) = self.incoming() {
            if self.node(id)?.kind != NodeKind::Directory {
                return Err(invalid("invalid incoming directory"));
            }
            for node in self.nodes.values().filter(|n| n.parent_id == id) {
                let valid_name = node.name.len() == 32
                    && node
                        .name
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    && Uuid::parse_str(&node.name).is_ok_and(|id| {
                        id.get_version() == Some(uuid::Version::Random)
                            && id.get_variant() == uuid::Variant::RFC4122
                    });
                if node.kind != NodeKind::File || !valid_name {
                    return Err(invalid("invalid incoming file"));
                }
            }
        }
        Ok(())
    }

    fn validate_group(
        &mut self,
        group: &Group,
        stripe: u64,
        members: usize,
        limit: u64,
    ) -> Result<()> {
        if group.group_id <= self.max_group
            || group.parity_member as usize >= members
            || group.stripes.is_empty()
            || group.stripes.len() >= members
        {
            return Err(invalid("invalid RAID5 group geometry or ID"));
        }
        let mut used = BTreeSet::from([group.parity_member]);
        for entry in &group.stripes {
            let len = u64::from(entry.stored_len);
            let header = entry.payload_offset - crate::shard_frame::STRIPE_HEADER_LEN as u64;
            let previous = self
                .shard_ends
                .entry((group.file_id, entry.member_id))
                .or_default();
            if usize::from(entry.member_id) >= members
                || !used.insert(u32::from(entry.member_id))
                || entry.stripe_idx >= limit
                || header < *previous
                || len > stripe
                || (len == stripe) != (entry.codec == StoredCodec::Raw)
            {
                return Err(invalid("invalid GROUP stripe placement or length"));
            }
            *previous = codec::end(entry.payload_offset, len)?;
            self.max_generation = self.max_generation.max(entry.write_gen);
        }
        let previous = self.parity_ends.entry(group.parity_member).or_default();
        if group.parity_offset < *previous {
            return Err(invalid("overlapping parity frames"));
        }
        *previous = codec::end(
            group.parity_offset,
            stripe + crate::parity::HEADER_LEN as u64,
        )?;
        self.max_group = group.group_id;
        Ok(())
    }
}

fn add_mapping(ranges: &mut BTreeMap<u64, Mapping>, start: u64, mapping: Mapping) -> Result<()> {
    if ranges
        .range(..mapping.end)
        .next_back()
        .is_some_and(|(_, old)| old.end > start)
    {
        return Err(invalid("overlapping mappings in COMMIT"));
    }
    ranges.insert(start, mapping);
    Ok(())
}

fn overlay(ranges: &mut BTreeMap<u64, Mapping>, start: u64, mapping: Mapping) {
    if let Some((_, old)) = ranges.range_mut(..start).next_back() {
        if old.end > start {
            let remainder = *old;
            old.end = start;
            if remainder.end > mapping.end {
                ranges.insert(mapping.end, remainder);
            }
        }
    }
    let covered: Vec<_> = ranges
        .range(start..mapping.end)
        .map(|(&start, &old)| (start, old))
        .collect();
    for (key, old) in covered {
        ranges.remove(&key);
        if old.end > mapping.end {
            ranges.insert(mapping.end, old);
        }
    }
    if mapping.group.is_none() {
        let right = ranges
            .get(&mapping.end)
            .copied()
            .filter(|m| m.group.is_none());
        let end = if let Some(right) = right {
            ranges.remove(&mapping.end);
            right.end
        } else {
            mapping.end
        };
        if let Some((_, left)) = ranges.range_mut(..start).next_back() {
            if left.end == start && left.group.is_none() {
                left.end = end;
                return;
            }
        }
        ranges.insert(start, Mapping { end, group: None });
    } else {
        ranges.insert(start, mapping);
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ReplicaStatus {
    Clean,
    TornTail,
    Prefix,
    MissingMember,
    Damaged(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Index {
    pub start: u64,
    pub end: u64,
    pub seq: u64,
    pub tx_id: Uuid,
    pub hash: Hash,
}

pub(super) struct Replica {
    pub path: PathBuf,
    pub status: ReplicaStatus,
    pub records: Vec<Index>,
    pub len: u64,
}

impl Replica {
    pub fn end(&self) -> u64 {
        self.records.last().map_or(0, |r| r.end)
    }
}

pub(super) struct Scan {
    pub replicas: [Replica; 2],
    pub selected: usize,
    pub view: View,
    pub missing: Vec<u32>,
}

impl Scan {
    pub fn head(&self) -> Index {
        *self.records().last().expect("validated GENESIS")
    }
    pub fn records(&self) -> &[Index] {
        &self.replicas[self.selected].records
    }
    pub fn repairable(&self) -> bool {
        self.missing.is_empty()
            && self.replicas.iter().all(|r| {
                !matches!(
                    r.status,
                    ReplicaStatus::Damaged(_) | ReplicaStatus::MissingMember
                )
            })
    }
}

pub(super) fn read_record(
    file: &mut File,
    index: Index,
    mask: Option<PayloadMask>,
) -> Result<Record> {
    let bytes = read_slice(file, index.start, (index.end - index.start) as usize)?;
    let record = codec::decode(&bytes, mask)?;
    if record.hash != index.hash {
        return Err(invalid("log changed during replay"));
    }
    Ok(record)
}

fn read_slice(file: &mut File, start: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; len];
    file.seek(SeekFrom::Start(start))?;
    file.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn scan_replica(
    root: Option<&PathBuf>,
    manifest: &PoolManifest,
    pool: Uuid,
    mask: Option<PayloadMask>,
) -> Result<Replica> {
    let mut replica = Replica {
        path: root.map_or_else(PathBuf::new, |root| root.join(LOG_NAME)),
        status: ReplicaStatus::MissingMember,
        records: Vec::new(),
        len: 0,
    };
    if root.is_none() {
        return Ok(replica);
    }
    let result = (|| -> Result<ReplicaStatus> {
        if !std::fs::symlink_metadata(&replica.path)?.is_file() {
            return Err(invalid("completion log is not a regular file"));
        }
        let mut file = File::open(&replica.path)?;
        replica.len = file.metadata()?.len();
        codec::end(0, replica.len)?;
        let mut txs = BTreeSet::new();
        let mut start = 0;
        let mut prev = [0; 32];
        while start < replica.len {
            let seq = replica.records.len() as u64;
            let remaining = replica.len - start;
            let head = read_slice(&mut file, start, remaining.min(HEADER_LEN as u64) as usize)?;
            codec::check_prefix(&head, pool, seq, prev, mask.is_some())?;
            if head.len() < HEADER_LEN {
                return Ok(ReplicaStatus::TornTail);
            }
            let header = codec::decode_header(&head)?;
            if txs.contains(&header.tx_id) {
                return Err(invalid("duplicate transaction ID"));
            }
            if remaining < header.total_len as u64 {
                return Ok(ReplicaStatus::TornTail);
            }
            let end = start + header.total_len as u64;
            let bytes = read_slice(&mut file, start, header.total_len)?;
            let record = codec::decode(&bytes, mask)?;
            if let Body::Genesis(genesis) = &record.body {
                if Some(hex(&record.hash).as_str()) != manifest.genesis_sha256.as_deref()
                    || genesis.stripe_size as usize != manifest.stripe_size
                    || Some(&genesis.member_ids) != manifest.member_ids.as_ref()
                {
                    return Err(invalid("GENESIS does not match manifest"));
                }
            }
            txs.insert(header.tx_id);
            replica.records.push(Index {
                start,
                end,
                seq,
                tx_id: header.tx_id,
                hash: record.hash,
            });
            start = end;
            prev = record.hash;
        }
        Ok(ReplicaStatus::Clean)
    })();
    replica.status = match result {
        Ok(status) => status,
        Err(error @ PoolError::UnsupportedFormat(_)) => return Err(error),
        Err(error) => ReplicaStatus::Damaged(format!("offset {}: {error}", replica.end())),
    };
    Ok(replica)
}

fn identical(left: &Path, right: &Path, start: u64, end: u64) -> Result<bool> {
    if start == end {
        return Ok(true);
    }
    let mut a = File::open(left)?;
    let mut b = File::open(right)?;
    a.seek(SeekFrom::Start(start))?;
    b.seek(SeekFrom::Start(start))?;
    let mut left = [0; 64 * 1024];
    let mut right = [0; 64 * 1024];
    let mut remaining = end - start;
    while remaining != 0 {
        let count = remaining.min(left.len() as u64) as usize;
        a.read_exact(&mut left[..count])?;
        b.read_exact(&mut right[..count])?;
        if left[..count] != right[..count] {
            return Ok(false);
        }
        remaining -= count as u64;
    }
    Ok(true)
}

pub(super) fn scan_v5(
    manifest: &PoolManifest,
    roots: &BTreeMap<u32, PathBuf>,
    mask: Option<PayloadMask>,
) -> Result<Scan> {
    let pool = Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid manifest UUID"))?;
    let members = manifest
        .member_ids
        .as_ref()
        .ok_or_else(|| invalid("missing member IDs"))?;
    let missing = members
        .iter()
        .copied()
        .filter(|id| !roots.contains_key(id))
        .collect();
    let mut replicas = [
        scan_replica(roots.get(&0), manifest, pool, mask)?,
        scan_replica(roots.get(&1), manifest, pool, mask)?,
    ];
    let [a, b] = &replicas;
    for (left, right) in a.records.iter().zip(&b.records) {
        if left != right {
            return Err(PoolError::ForkDetected(left.seq));
        }
    }
    let shared = a.end().min(b.end());
    if !identical(&a.path, &b.path, 0, shared)? {
        return Err(PoolError::ForkDetected(0));
    }
    let comparable = [a, b]
        .iter()
        .all(|r| matches!(r.status, ReplicaStatus::Clean | ReplicaStatus::TornTail));
    let fallback = if a.status == ReplicaStatus::Clean {
        Some(0)
    } else if b.status == ReplicaStatus::Clean {
        Some(1)
    } else {
        None
    };
    let selected = if comparable {
        let tail_end = a.len.min(b.len);
        if tail_end > shared && !identical(&a.path, &b.path, shared, tail_end)? {
            let Some(clean) = fallback else {
                return Err(invalid("different incomplete log tails"));
            };
            let other = 1 - clean;
            if replicas[other].end() > replicas[clean].end() {
                return Err(invalid(
                    "damaged replica contains additional complete records",
                ));
            }
            replicas[other].status = ReplicaStatus::Damaged("tail differs from healthy log".into());
            clean
        } else {
            usize::from(
                b.end() > a.end() || (b.end() == a.end() && b.status == ReplicaStatus::Clean),
            )
        }
    } else if let Some(clean) = fallback {
        if replicas[1 - clean].end() > replicas[clean].end() {
            return Err(invalid(
                "damaged replica contains additional complete records",
            ));
        }
        clean
    } else if a.status == ReplicaStatus::MissingMember && b.status == ReplicaStatus::TornTail {
        1
    } else if b.status == ReplicaStatus::MissingMember && a.status == ReplicaStatus::TornTail {
        0
    } else {
        return Err(invalid(format!(
            "no usable log replicas: {:?}, {:?}",
            a.status, b.status
        )));
    };
    if replicas[selected].records.is_empty() {
        return Err(invalid("no valid GENESIS"));
    }
    let selected_end = replicas[selected].end();
    let shorter = &mut replicas[1 - selected];
    if shorter.status == ReplicaStatus::Clean && shorter.end() < selected_end {
        shorter.status = ReplicaStatus::Prefix;
    }
    let mut view = View::root(manifest)?;
    let source = &replicas[selected];
    let mut file = File::open(&source.path)?;
    for &index in source.records.iter().skip(1) {
        let record = read_record(&mut file, index, mask)?;
        view = view.apply(&record, manifest.stripe_size as u64, members.len())?;
    }
    Ok(Scan {
        replicas,
        selected,
        view,
        missing,
    })
}
