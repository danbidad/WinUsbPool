use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use serde::Serialize;
use uuid::Uuid;

use super::codec::{self, BlockRecord, Body, Group, Hash, Operation, Record, HEADER_LEN};
use super::{hex, invalid, LOG_NAME};
use crate::meta::{name_key, path_parts, FileEntry, FileTier, NodeKind};
use crate::{PayloadMask, PoolError, PoolManifest, RaidMode, Result, StoredCodec};

pub(super) const INCOMING: &str = ".wup5-incoming";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Mapping {
    pub end: u64,
    pub block_id: u64,
    pub offset_in_block: u32,
}

pub(super) type PackKey = (u16, u64);

fn group_packs(group: &Group) -> impl Iterator<Item = PackKey> + '_ {
    let parity = (group.parity_member != codec::NO_PARITY_MEMBER)
        .then(|| (group.parity_member as u16, group.parity_pack_id()));
    group.blocks.iter().map(|block| (block.member_id, block.pack_id)).chain(parity)
}

#[derive(Default)]
pub(super) struct RetiredBackings {
    pub packs: BTreeSet<PackKey>,
}

impl RetiredBackings {
    pub fn is_empty(&self) -> bool {
        self.packs.is_empty()
    }
}

#[derive(Clone, Default)]
pub(super) struct View {
    pub nodes: BTreeMap<u64, FileEntry>,
    children: BTreeMap<(u64, String), u64>,
    pub maps: BTreeMap<u64, BTreeMap<u64, Mapping>>,
    pub groups: BTreeMap<u64, Group>,
    pub block_slots: BTreeMap<u64, (u64, usize)>,
    pub block_live_bytes: BTreeMap<u64, u32>,
    pack_refs: BTreeMap<PackKey, u64>,
    pub max_block: u64,
    pub max_node: u64,
    pub map_revisions: BTreeMap<u64, u64>,
    revision: u64,
    pub max_group: u64,
    pub max_generation: u64,
}

pub(super) struct CommitPlan {
    pub deletes: BTreeSet<u64>,
    pub updated_nodes: BTreeMap<u64, FileEntry>,
    pub removed_child_keys: Vec<(u64, String)>,
    pub added_child_keys: Vec<((u64, String), u64)>,
    pub new_maps: BTreeMap<u64, BTreeMap<u64, Mapping>>,
    pub added_groups: Vec<Group>,
    pub removed_groups: Vec<u64>,
    pub retired_packs: BTreeSet<PackKey>,
    live_updates: BTreeMap<u64, u32>,
    pack_ref_updates: BTreeMap<PackKey, u64>,
    max_node: u64,
    max_group: u64,
    max_block: u64,
    max_generation: u64,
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

    pub fn child_by_key(&self, parent: u64, key: &str) -> Option<u64> {
        self.children.get(&(parent, key.to_owned())).copied()
    }

    pub fn has_children(&self, id: u64) -> bool {
        self.children
            .range((id, String::new())..)
            .next()
            .is_some_and(|((parent, _), _)| *parent == id)
    }

    pub fn children_of(&self, parent: u64) -> impl Iterator<Item = (&str, u64)> {
        self.children
            .range((parent, String::new())..)
            .take_while(move |((p, _), _)| *p == parent)
            .map(|((_, key), &id)| (key.as_str(), id))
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

    pub fn extents_in(
        &self, file: u64, start: u64, end: u64,
    ) -> impl Iterator<Item = (u64, Mapping)> + '_ {
        self.maps.get(&file).into_iter().flat_map(move |ranges| {
            let first = ranges.range(..start).next_back()
                .filter(|(_, m)| m.end > start).map_or(start, |(&offset, _)| offset);
            ranges.range(first..end).filter(|(_, mapping)| mapping.block_id != 0)
                .map(|(&offset, &mapping)| (offset, mapping))
        })
    }

    pub fn block(&self, id: u64) -> Option<(&Group, &BlockRecord)> {
        let &(group, slot) = self.block_slots.get(&id)?;
        let group = &self.groups[&group];
        Some((group, &group.blocks[slot]))
    }

    pub fn knows_pack(&self, member: u16, id: u64) -> bool {
        self.pack_refs.contains_key(&(member, id))
    }
    pub fn plan(
        &self,
        record: &Record,
        stripe: u64,
        members: usize,
        raid_mode: RaidMode,
    ) -> Result<CommitPlan> {
        let Body::Commit(operations) = &record.body else {
            return Err(invalid("unexpected GENESIS"));
        };
        let incoming = self.incoming();
        let mut deletes = BTreeSet::new();
        let mut updated_nodes = BTreeMap::<u64, FileEntry>::new();
        let mut max_node = self.max_node;

        for op in operations {
            match op {
                Operation::Delete(id) => {
                    if *id == 1 || Some(*id) == incoming {
                        return Err(invalid("cannot delete a reserved directory"));
                    }
                    if !self.nodes.contains_key(id) || !deletes.insert(*id) {
                        return Err(invalid("DELETE of unknown node"));
                    }
                }
                Operation::Node(node) => {
                    if Some(node.id) == incoming {
                        return Err(invalid("incoming directory cannot be changed"));
                    }
                    if deletes.contains(&node.id) {
                        return Err(invalid("NODE and DELETE share an ID"));
                    }
                    if updated_nodes.contains_key(&node.id) {
                        return Err(invalid("duplicate NODE in COMMIT"));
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
                        if node.id <= max_node {
                            return Err(invalid("node ID reused or out of order"));
                        }
                        max_node = node.id;
                    }
                    updated_nodes.insert(node.id, node.clone());
                }
                _ => {}
            }
        }

        // Incremental tree validation: O(changed ops * depth) instead of O(total nodes).
        let effective_node = |id: u64| -> Option<&FileEntry> {
            if deletes.contains(&id) {
                None
            } else {
                updated_nodes.get(&id).or_else(|| self.nodes.get(&id))
            }
        };

        let mut removed_child_keys = Vec::new();
        let mut removed_child_set = BTreeSet::new();
        for &id in deletes.iter().chain(updated_nodes.keys()) {
            if let Some(old) = self.nodes.get(&id) {
                let key = (old.parent_id, name_key(&old.name));
                removed_child_set.insert(key.clone());
                removed_child_keys.push(key);
            }
        }

        let mut added_child_map = BTreeMap::<(u64, String), u64>::new();
        for (&id, node) in &updated_nodes {
            let parent = effective_node(node.parent_id)
                .ok_or_else(|| invalid("invalid directory or parent"))?;
            if parent.kind != NodeKind::Directory
                || (node.kind == NodeKind::Directory && node.size != 0)
            {
                return Err(invalid("invalid directory or parent"));
            }
            let key = (node.parent_id, name_key(&node.name));
            if added_child_map.insert(key.clone(), id).is_some() {
                return Err(invalid("duplicate sibling name"));
            }
            if !removed_child_set.contains(&key) && self.children.contains_key(&key) {
                return Err(invalid("duplicate sibling name"));
            }
        }

        // Ensure no deleted directory retains any surviving child.
        for &id in &deletes {
            let has_surviving_old = self
                .children
                .range((id, String::new())..)
                .take_while(|((p, _), _)| *p == id)
                .any(|(key, _)| !removed_child_set.contains(key));
            if has_surviving_old {
                return Err(invalid("missing parent after DELETE"));
            }
        }

        // Ensure no parent cycle was introduced by updated/new nodes.
        if !updated_nodes.is_empty() {
            let mut checked = BTreeSet::from([1u64]);
            for &id in updated_nodes.keys() {
                let mut pending = BTreeSet::new();
                let mut ancestor = id;
                while !checked.contains(&ancestor) {
                    if !pending.insert(ancestor) {
                        return Err(invalid("parent cycle"));
                    }
                    ancestor = effective_node(ancestor)
                        .ok_or_else(|| invalid("missing parent"))?
                        .parent_id;
                }
                checked.append(&mut pending);
            }
        }

        // Validate incoming directory invariants if present or newly created.
        let incoming_key = (1u64, name_key(INCOMING));
        let effective_incoming = added_child_map.get(&incoming_key).copied().or_else(|| {
            (!removed_child_set.contains(&incoming_key))
                .then(|| self.incoming())
                .flatten()
        });
        if let Some(inc_id) = effective_incoming {
            let inc_node =
                effective_node(inc_id).ok_or_else(|| invalid("invalid incoming directory"))?;
            if inc_node.kind != NodeKind::Directory {
                return Err(invalid("invalid incoming directory"));
            }
            for node in updated_nodes.values().filter(|n| n.parent_id == inc_id) {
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

        let mut added_groups = Vec::new();
        let mut new_blocks = BTreeMap::new();
        let mut max_group = self.max_group;
        let mut max_block = self.max_block;
        let mut max_generation = self.max_generation;
        for op in operations {
            let Operation::Group(group) = op else { continue };
            let is_raid0 = raid_mode == RaidMode::Raid0;
            if group.group_id <= max_group || group.blocks.is_empty() {
                return Err(invalid("invalid GROUP ID or empty GROUP"));
            }
            let mut members_used = BTreeSet::new();
            if is_raid0 {
                if group.parity_member != codec::NO_PARITY_MEMBER
                    || group.parity_offset != 0
                    || group.parity_codec != StoredCodec::Raw
                    || group.parity_stored_len != 0
                    || group.parity_frame_hash != [0; 32]
                {
                    return Err(invalid("invalid RAID0 GROUP parity"));
                }
            } else {
                if group.parity_member as usize >= members
                    || u64::from(group.parity_stored_len) > stripe
                    || (group.parity_codec != StoredCodec::Raw && group.parity_stored_len == 0)
                {
                    return Err(invalid("invalid RAID5 GROUP parity"));
                }
                members_used.insert(group.parity_member);
            }
            let group_pack = group.blocks[0].pack_id;
            for block in &group.blocks {
                if block.block_id <= max_block
                    || block.pack_id == 0
                    || block.pack_id != group_pack
                    || block.payload_offset < crate::shard_frame::STRIPE_HEADER_LEN as u64
                    || usize::from(block.member_id) >= members
                    || !members_used.insert(u32::from(block.member_id))
                    || u64::from(block.valid_len) > stripe
                    || block.stored_len > block.valid_len
                    || (block.codec == StoredCodec::Raw && block.stored_len != block.valid_len)
                {
                    return Err(invalid("invalid GROUP block placement, ID, or length"));
                }
                max_block = block.block_id;
                max_generation = max_generation.max(block.write_gen);
                new_blocks.insert(block.block_id, (group.group_id, block.valid_len));
            }
            max_group = group.group_id;
            added_groups.push(group.clone());
        }

        let mut new_maps = BTreeMap::new();
        let mut replace_ends = BTreeMap::new();
        for op in operations {
            let Operation::SetExtents { file_id, range_start, range_end, extents } = op else {
                continue;
            };
            let node = effective_node(*file_id).filter(|node| node.kind == NodeKind::File)
                .ok_or_else(|| invalid("SET_EXTENTS requires a file"))?;
            let prior_size = self.nodes.get(file_id).map_or(0, |old| old.size);
            if *range_end > node.size.max(prior_size)
                || replace_ends.insert(*file_id, *range_end).is_some_and(|end| end > *range_start)
            {
                return Err(invalid("overlapping SET_EXTENTS or range exceeds EOF"));
            }
            let ranges = new_maps.entry(*file_id).or_insert_with(|| {
                self.maps.get(file_id).cloned().unwrap_or_default()
            });
            clear_range(ranges, *range_start, *range_end);
            for extent in extents {
                let extent_end = codec::end(extent.file_offset, extent.len)?;
                if extent_end > node.size {
                    return Err(invalid("SET_EXTENTS exceeds file bounds"));
                }
                if extent.block_id != 0 {
                    let valid_len = new_blocks.get(&extent.block_id).map(|&(_, len)| len)
                        .or_else(|| self.block(extent.block_id).map(|(_, block)| block.valid_len))
                        .ok_or_else(|| invalid("SET_EXTENTS references an unknown block"))?;
                    if codec::end(u64::from(extent.offset_in_block), extent.len)? > u64::from(valid_len) {
                        return Err(invalid("SET_EXTENTS exceeds block bounds"));
                    }
                }
                ranges.insert(extent.file_offset, Mapping {
                    end: extent_end,
                    block_id: extent.block_id,
                    offset_in_block: extent.offset_in_block,
                });
            }
        }
        for (&file, node) in &updated_nodes {
            if self.nodes.get(&file).is_some_and(|old| node.size < old.size)
                && self.maps.contains_key(&file)
            {
                let ranges = new_maps.entry(file).or_insert_with(|| self.maps[&file].clone());
                clear_range(ranges, node.size, codec::MAX_SQL);
            }
        }
        for &file in &deletes {
            if self.maps.contains_key(&file) {
                new_maps.insert(file, BTreeMap::new());
            }
        }

        let mut live_deltas = BTreeMap::<u64, i64>::new();
        for (&file, ranges) in &new_maps {
            for (&start, extent) in self.maps.get(&file).into_iter().flatten() {
                if extent.block_id != 0 {
                    *live_deltas.entry(extent.block_id).or_default() -= (extent.end - start) as i64;
                }
            }
            for (&start, extent) in ranges {
                if extent.block_id != 0 {
                    *live_deltas.entry(extent.block_id).or_default() += (extent.end - start) as i64;
                }
            }
        }
        let mut live_updates = BTreeMap::new();
        let mut candidates = BTreeSet::new();
        for (block, delta) in live_deltas {
            let prior = self.block_live_bytes.get(&block).copied().unwrap_or(0);
            let next = i64::from(prior) + delta;
            let (group, capacity) = new_blocks.get(&block).copied()
                .or_else(|| self.block(block).map(|(g, b)| (g.group_id, b.valid_len)))
                .ok_or_else(|| invalid("missing block for extent"))?;
            if !(0..=i64::from(capacity)).contains(&next) {
                return Err(invalid("invalid block live bytes"));
            }
            live_updates.insert(block, next as u32);
            if next == 0 {
                candidates.insert(group);
            }
        }
        let is_dead = |group: &Group| group.blocks.iter().all(|block| {
            live_updates.get(&block.block_id)
                .or_else(|| self.block_live_bytes.get(&block.block_id))
                .copied().unwrap_or(0) == 0
        });
        let dead = added_groups.iter().filter(|g| is_dead(g)).chain(
            candidates.iter().filter_map(|id| self.groups.get(id)).filter(|g| is_dead(g)),
        );
        let mut pack_ref_updates = BTreeMap::new();
        for pack in added_groups.iter().flat_map(group_packs) {
            *pack_ref_updates.entry(pack)
                .or_insert_with(|| self.pack_refs.get(&pack).copied().unwrap_or(0)) += 1;
        }
        let mut removed_groups = Vec::new();
        for group in dead {
            removed_groups.push(group.group_id);
            for pack in group_packs(group) {
                *pack_ref_updates.entry(pack).or_insert_with(|| self.pack_refs[&pack]) -= 1;
            }
        }
        let retired_packs = pack_ref_updates.iter()
            .filter_map(|(&pack, &refs)| (refs == 0).then_some(pack))
            .collect();
        Ok(CommitPlan {
            deletes, updated_nodes, removed_child_keys,
            added_child_keys: added_child_map.into_iter().collect(),
            new_maps, added_groups, removed_groups, retired_packs, live_updates, pack_ref_updates,
            max_node, max_group, max_block, max_generation,
        })
    }

    pub fn apply_plan(&mut self, plan: CommitPlan) {
        for key in plan.removed_child_keys {
            self.children.remove(&key);
        }
        for id in plan.deletes {
            self.nodes.remove(&id);
        }
        self.nodes.extend(plan.updated_nodes);
        self.children.extend(plan.added_child_keys);
        self.revision += 1;
        for (id, map) in plan.new_maps {
            if map.is_empty() {
                self.maps.remove(&id);
                self.map_revisions.remove(&id);
            } else {
                self.maps.insert(id, map);
                self.map_revisions.insert(id, self.revision);
            }
        }
        for group in plan.added_groups {
            for (slot, block) in group.blocks.iter().enumerate() {
                self.block_slots.insert(block.block_id, (group.group_id, slot));
                self.block_live_bytes.insert(block.block_id, 0);
            }
            self.groups.insert(group.group_id, group);
        }
        self.block_live_bytes.extend(plan.live_updates);
        for group in plan.removed_groups {
            for block in self.groups.remove(&group).expect("planned retired group").blocks {
                self.block_slots.remove(&block.block_id);
                self.block_live_bytes.remove(&block.block_id);
            }
        }
        for (pack, refs) in plan.pack_ref_updates {
            if refs == 0 {
                self.pack_refs.remove(&pack);
            } else {
                self.pack_refs.insert(pack, refs);
            }
        }
        self.max_node = plan.max_node;
        self.max_group = plan.max_group;
        self.max_block = plan.max_block;
        self.max_generation = plan.max_generation;
    }
}

fn clear_range(ranges: &mut BTreeMap<u64, Mapping>, start: u64, end: u64) {
    let first = ranges.range(..start).next_back()
        .filter(|(_, extent)| extent.end > start).map_or(start, |(&offset, _)| offset);
    let covered: Vec<_> = ranges.range(first..end).map(|(&offset, &extent)| (offset, extent)).collect();
    for (offset, extent) in covered {
        ranges.remove(&offset);
        if offset < start {
            ranges.insert(offset, Mapping { end: start, ..extent });
        }
        if extent.end > end {
            ranges.insert(end, Mapping {
                offset_in_block: if extent.block_id == 0 { 0 }
                    else { extent.offset_in_block + (end - offset) as u32 },
                ..extent
            });
        }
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
    pub head_deletes: BTreeSet<u64>,
    pub retired: RetiredBackings,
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
    let mut replicas = if members.len() <= 1 {
        let r0 = scan_replica(roots.get(&0), manifest, pool, mask)?;
        let r1 = Replica {
            path: r0.path.clone(),
            status: r0.status.clone(),
            records: r0.records.clone(),
            len: r0.len,
        };
        [r0, r1]
    } else {
        [
            scan_replica(roots.get(&0), manifest, pool, mask)?,
            scan_replica(roots.get(&1), manifest, pool, mask)?,
        ]
    };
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
    let mut retired = RetiredBackings::default();
    let mut head_deletes = BTreeSet::new();
    let mut view = View::root(manifest)?;
    let source = &replicas[selected];
    let mut file = File::open(&source.path)?;
    for &index in source.records.iter().skip(1) {
        let record = read_record(&mut file, index, mask)?;
        let plan = view.plan(
            &record,
            manifest.stripe_size as u64,
            members.len(),
            manifest.raid_mode,
        )?;
        if let Body::Commit(ops) = &record.body {
            if Some(&index) == source.records.last() {
                head_deletes.extend(ops.iter().filter_map(|op| match op {
                    Operation::Delete(id) => Some(*id),
                    _ => None,
                }));
            }
        }
        retired.packs.extend(plan.retired_packs.iter().copied());
        view.apply_plan(plan);
    }
    retired.packs.retain(|&(member, pack)| !view.knows_pack(member, pack));
    Ok(Scan {
        head_deletes,
        retired,
        replicas,
        selected,
        view,
        missing,
    })
}
