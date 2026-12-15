use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rusqlite::Connection;
use uuid::Uuid;

use super::codec::{self, Group, Operation, Stripe};
use super::index;
use super::publication::{Event, Point, Publication, Target};
use super::replay::{Index, Scan, View};
use super::storage::{HubWriteLimits, Storage};
use super::{invalid, LOG_NAME};
use crate::io::{shard_path, sync_parent, write_atomic};
use crate::mask::DOMAIN_STRIPE;
use crate::parity;
use crate::shard_frame::{encode_pool_stripe_header, STRIPE_HEADER_LEN};
use crate::{PoolError, PoolManifest, Result, StoredCodec};

pub(super) const BATCH_BYTES: usize = 4 * 1024 * 1024;

pub(super) struct Writer {
    pub head: Index,
    pub view: Arc<View>,
    pub index: Connection,
    pub blocked: bool,
    pub unknown: Option<Uuid>,
}

pub(super) type Stripes = BTreeMap<u64, Vec<u8>>;

struct Append {
    member: u32,
    offset: u64,
    cursor: u64,
    bytes: Vec<u8>,
}

type Appends = BTreeMap<PathBuf, Append>;

impl Writer {
    pub fn commit(
        &mut self,
        storage: &Storage,
        manifest: &PoolManifest,
        tx: Uuid,
        mut ops: Vec<Operation>,
        stripes: Stripes,
        member_locks: Arc<Vec<File>>,
        timeout: Duration,
    ) -> Result<()> {
        if self.blocked {
            return Err(PoolError::PoolFaulted(
                "v5 publisher requires reopening".into(),
            ));
        }
        self.require_members(storage)?;
        let result = self.prepare(storage, manifest, tx, &mut ops, stripes);
        let (record, bytes, next, data, parity) = result?;
        if !data.is_empty() || !parity.is_empty() {
            let io = Arc::clone(&storage.publication);
            let hubs = storage.hubs.lock().unwrap().clone();
            if let Err(error) = disk_job(
                "v5 data and parity",
                Arc::clone(&member_locks),
                timeout,
                move || {
                    write_appends(&io, &hubs, Target::Data, data)
                        .and_then(|()| write_appends(&io, &hubs, Target::Parity, parity))
                },
            ) {
                self.blocked |= error.unfinished
                    || matches!(&error.reason, PoolError::MemberDisconnected { .. });
                return Err(PoolError::NotCommitted(Box::new(error.reason)));
            }
        }
        self.require_members(storage)?;
        let log_end = codec::end(self.head.end, bytes.len() as u64)?;
        let entry = Index {
            start: self.head.end,
            end: log_end,
            seq: record.header.seq,
            tx_id: tx,
            hash: record.hash,
        };
        let logs = [
            storage.root(0)?.join(LOG_NAME),
            storage.root(1)?.join(LOG_NAME),
        ];
        let offset = self.head.end;
        let io = Arc::clone(&storage.publication);
        let result = disk_job("v5 completion logs", member_locks, timeout, move || {
            let file0 =
                open_append(&logs[0], offset, false).map_err(|error| member_error(0, error))?;
            let file1 =
                open_append(&logs[1], offset, false).map_err(|error| member_error(1, error))?;
            thread::scope(|scope| -> Result<()> {
                let left = thread::Builder::new()
                    .name("v5 log member 0".into())
                    .spawn_scoped(scope, || {
                        append_log(&io, 0, &logs[0], offset, file0, &bytes)
                            .map_err(|error| member_error(0, error))
                    })?;
                let right = append_log(&io, 1, &logs[1], offset, file1, &bytes)
                    .map_err(|error| member_error(1, error));
                left.join().map_err(|_| invalid("log writer stopped"))??;
                right?;
                Ok(())
            })
        })
        .map_err(|error| error.reason)
        .and_then(|()| {
            storage.publication.sqlite(Target::Index, || {
                index::publish(&mut self.index, &record, entry, &self.view, &next)
            })
        });
        if let Err(source) = result {
            self.blocked = true;
            self.unknown = Some(tx);
            return Err(PoolError::OutcomeUnknown {
                tx_id: tx,
                source: Box::new(source),
            });
        }
        self.head = entry;
        self.view = Arc::new(next);
        storage.publication.published();
        Ok(())
    }

    fn require_members(&mut self, storage: &Storage) -> Result<()> {
        for (&id, root) in &storage.roots {
            let available = fs::symlink_metadata(root.join(crate::pool::MANIFEST_NAME))
                .is_ok_and(|info| info.is_file())
                && fs::symlink_metadata(root.join("data")).is_ok_and(|info| info.is_dir());
            if !available {
                self.blocked = true;
                return Err(PoolError::NotCommitted(Box::new(
                    PoolError::MemberDisconnected {
                        member_index: id as usize,
                        source: io::Error::new(
                            io::ErrorKind::NotConnected,
                            "v5 member backing is unavailable",
                        ),
                    },
                )));
            }
        }
        Ok(())
    }

    fn prepare(
        &self,
        storage: &Storage,
        manifest: &PoolManifest,
        tx: Uuid,
        ops: &mut Vec<Operation>,
        stripes: Stripes,
    ) -> Result<(codec::Record, Vec<u8>, View, Appends, Appends)> {
        let count = storage.roots.len();
        let mut data = BTreeMap::new();
        let mut parity = BTreeMap::new();
        if !stripes.is_empty() {
            let file = ops
                .iter()
                .find_map(|op| match op {
                    Operation::Node(n) => Some(n.id),
                    _ => None,
                })
                .ok_or_else(|| invalid("stripe writing requires a NODE"))?;
            let mut group_id = self.view.max_group;
            let mut generation = self.view.max_generation;
            let mut group = Vec::new();
            for (idx, plain) in stripes {
                if plain.len() != storage.stripe {
                    return Err(invalid("invalid prepared stripe width"));
                }
                if plain.iter().all(|&byte| byte == 0) {
                    ops.push(Operation::Zero {
                        file_id: file,
                        first_stripe: idx,
                        count: 1,
                    });
                    continue;
                }
                group.push((idx, plain));
                if group.len() == count - 1 {
                    group_id = codec::end(group_id, 1)?;
                    ops.push(Operation::Group(build_group(
                        storage,
                        manifest,
                        file,
                        group_id,
                        &mut generation,
                        &group,
                        &mut data,
                        &mut parity,
                    )?));
                    group.clear();
                }
            }
            if !group.is_empty() {
                group_id = codec::end(group_id, 1)?;
                ops.push(Operation::Group(build_group(
                    storage,
                    manifest,
                    file,
                    group_id,
                    &mut generation,
                    &group,
                    &mut data,
                    &mut parity,
                )?));
            }
        }
        ops.sort_by_key(Operation::order_key);
        let seq = codec::end(self.head.seq, 1)?;
        let pool_id =
            Uuid::parse_str(&manifest.pool_id).map_err(|_| invalid("invalid pool UUID"))?;
        let bytes = codec::encode_commit(pool_id, seq, tx, self.head.hash, ops, storage.mask)?;
        codec::end(self.head.end, bytes.len() as u64)?;
        let record = codec::decode(&bytes, storage.mask)?;
        let next = self.view.apply(&record, storage.stripe as u64, count)?;
        check_space(
            storage,
            manifest.reserve_percent,
            bytes.len(),
            data.values().chain(parity.values()),
        )?;
        for id in [0, 1] {
            let path = storage.root(id)?.join(LOG_NAME);
            if backing_len(&path)? != self.head.end {
                return Err(invalid("log length changed before publication"));
            }
        }
        Ok((record, bytes, next, data, parity))
    }
}

struct DiskJobError {
    reason: PoolError,
    unfinished: bool,
}

fn disk_job(
    name: &'static str,
    locks: Arc<Vec<File>>,
    timeout: Duration,
    run: impl FnOnce() -> Result<()> + Send + 'static,
) -> std::result::Result<(), DiskJobError> {
    let (send, result) = mpsc::sync_channel(1);
    thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            let complete = run();
            // A deadline releases the caller. The outstanding I/O still owns the member locks.
            drop(locks);
            let _ = send.send(complete);
        })
        .map_err(|reason| DiskJobError {
            reason: reason.into(),
            unfinished: false,
        })?;
    match result.recv_timeout(timeout) {
        Ok(result) => result.map_err(|reason| DiskJobError {
            reason,
            unfinished: false,
        }),
        Err(error) => {
            let kind = if error == mpsc::RecvTimeoutError::Timeout {
                io::ErrorKind::TimedOut
            } else {
                io::ErrorKind::BrokenPipe
            };
            Err(DiskJobError {
                reason: io::Error::new(kind, format!("{name}: {error}")).into(),
                unfinished: true,
            })
        }
    }
}

fn build_group(
    storage: &Storage,
    manifest: &PoolManifest,
    file: u64,
    id: u64,
    generation: &mut u64,
    stripes: &[(u64, Vec<u8>)],
    data: &mut Appends,
    parity_files: &mut Appends,
) -> Result<Group> {
    let count = storage.roots.len() as u32;
    let parity_member = (id % u64::from(count)) as u32;
    let mut plain_parity = vec![0; storage.stripe];
    let mut entries = Vec::with_capacity(stripes.len());
    for (position, (idx, plain)) in stripes.iter().enumerate() {
        let member = (parity_member + 1 + position as u32) % count;
        *generation = codec::end(*generation, 1)?;
        parity::xor_into(&mut plain_parity, plain);
        let (stored_codec, compressed) = crate::compress::encode(
            plain,
            manifest.compression,
            manifest.compression_level,
            false,
            &mut 0,
        )?;
        debug_assert_ne!(stored_codec, StoredCodec::Zero);
        let mut stored = compressed.into_owned();
        if let Some(mask) = storage.mask {
            mask.apply(DOMAIN_STRIPE, file, *idx, 0, &mut stored);
        }
        let header = encode_pool_stripe_header(
            storage.fingerprint,
            file,
            *idx,
            *generation,
            stored_codec,
            storage.mask.is_some(),
            &stored,
        );
        let append = get_append(data, shard_path(storage.root(member)?, file), member)?;
        let payload_offset = codec::end(append.cursor, STRIPE_HEADER_LEN as u64)?;
        let start = append.bytes.len();
        append.bytes.extend_from_slice(&header);
        append.bytes.extend_from_slice(&stored);
        append.cursor = codec::end(payload_offset, stored.len() as u64)?;
        entries.push(Stripe {
            stripe_idx: *idx,
            write_gen: *generation,
            member_id: member as u16,
            codec: stored_codec,
            stored_len: stored.len() as u32,
            payload_offset,
            frame_hash: codec::digest(&append.bytes[start..]),
            plain_hash: codec::digest(plain),
        });
    }
    let mut frame = parity::Group {
        id,
        disk: parity_member,
        offset: 0,
        size: storage.stripe,
        crc: 0,
        stripes: Vec::new(),
    };
    let frame = frame.frame(plain_parity, storage.mask);
    let append = get_append(
        parity_files,
        storage.parity_path(parity_member)?,
        parity_member,
    )?;
    let parity_offset = append.cursor;
    append.cursor = codec::end(append.cursor, frame.len() as u64)?;
    append.bytes.extend_from_slice(&frame);
    Ok(Group {
        file_id: file,
        group_id: id,
        parity_member,
        parity_offset,
        parity_frame_hash: codec::digest(&frame),
        stripes: entries,
    })
}

fn get_append(appends: &mut Appends, path: PathBuf, member: u32) -> Result<&mut Append> {
    use std::collections::btree_map::Entry;
    Ok(match appends.entry(path) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => {
            let offset = backing_len(entry.key())?;
            entry.insert(Append {
                member,
                offset,
                cursor: offset,
                bytes: Vec::new(),
            })
        }
    })
}

fn backing_len(path: &Path) -> io::Result<u64> {
    match fs::symlink_metadata(path) {
        Ok(info) if info.is_file() => Ok(info.len()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected regular v5 backing file",
        )),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(err),
    }
}

fn check_space<'a>(
    storage: &Storage,
    reserve: u8,
    log_bytes: usize,
    appends: impl Iterator<Item = &'a Append>,
) -> Result<()> {
    let mut required = BTreeMap::from([(0, log_bytes as u64), (1, log_bytes as u64)]);
    for append in appends {
        let member = required.entry(append.member).or_default();
        *member = codec::end(*member, append.cursor - append.offset)?;
    }
    for (id, need) in required {
        let (total, free) = crate::pool::disk_space(storage.root(id)?)?;
        let free = storage
            .free_override
            .lock()
            .unwrap()
            .get(&id)
            .copied()
            .unwrap_or(free);
        let reserved = (u128::from(total) * u128::from(reserve) / 100) as u64;
        if need > free.saturating_sub(reserved) {
            return Err(PoolError::OutOfSpace(format!(
                "v5 member {id} requires {need} bytes"
            )));
        }
    }
    Ok(())
}

fn open_append(path: &Path, offset: u64, create: bool) -> io::Result<File> {
    let file = OpenOptions::new().create(create).append(true).open(path)?;
    if file.metadata()?.len() != offset {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v5 backing length changed before append",
        ));
    }
    Ok(file)
}

fn append_log(
    io: &Publication,
    member: u32,
    path: &Path,
    offset: u64,
    mut file: File,
    bytes: &[u8],
) -> io::Result<()> {
    let event = Event {
        target: Target::Log,
        point: Point::Write,
        member: Some(member),
        path: Some(path),
        offset,
        len: bytes.len(),
    };
    io.write(event, &mut file, bytes)?;
    io.sync(
        Event {
            point: Point::Sync,
            ..event
        },
        &file,
    )
}

fn write_appends(
    io: &Publication,
    hubs: &HubWriteLimits,
    target: Target,
    appends: Appends,
) -> Result<()> {
    let mut pending: Vec<_> = appends.into_iter().collect();
    while !pending.is_empty() {
        let mut current = Vec::new();
        let mut active_per_hub = BTreeMap::<u32, usize>::new();
        let mut remaining = Vec::new();
        for (path, append) in pending {
            let hub = hubs.member_hubs.get(&append.member);
            let allowed = current.len() < 16
                && hub.is_none_or(|id| {
                    let active = active_per_hub.entry(*id).or_default();
                    let limit = hubs.limits.get(id).copied().unwrap_or(usize::MAX).max(1);
                    if *active >= limit {
                        return false;
                    }
                    *active += 1;
                    true
                });
            if allowed {
                current.push((path, append));
            } else {
                remaining.push((path, append));
            }
        }
        pending = remaining;
        if current.len() == 1 {
            let (path, append) = current.pop().expect("one append");
            append_frame(io, target, &path, &append)
                .map_err(|error| member_error(append.member, error))?;
            continue;
        }
        thread::scope(|scope| -> Result<()> {
            let mut writes = Vec::new();
            for (path, append) in current {
                writes.push(
                    thread::Builder::new()
                        .name(format!("v5 member {}", append.member))
                        .spawn_scoped(scope, move || {
                            append_frame(io, target, &path, &append)
                                .map_err(|error| member_error(append.member, error))
                        })?,
                );
            }
            let mut result = Ok(());
            for write in writes {
                let next = write
                    .join()
                    .map_err(|_| invalid("member writer stopped"))
                    .and_then(|result| result);
                result = result.and(next);
            }
            result
        })?;
    }
    Ok(())
}

fn append_frame(io: &Publication, target: Target, path: &Path, append: &Append) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "backing path has no parent"))?;
    match fs::create_dir(parent) {
        Ok(()) => {
            sync_parent(parent)?;
        }
        Err(error)
            if error.kind() == io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(parent)?.is_dir() => {}
        Err(error) => return Err(error),
    }
    let created = !path.try_exists()?;
    let mut file = open_append(path, append.offset, true)?;
    let event = Event {
        target,
        point: Point::Write,
        member: Some(append.member),
        path: Some(path),
        offset: append.offset,
        len: append.bytes.len(),
    };
    io.write(event, &mut file, &append.bytes)?;
    io.sync(
        Event {
            point: Point::Sync,
            ..event
        },
        &file,
    )?;
    if created {
        sync_parent(path)?;
    }
    Ok(())
}

fn member_error(member: u32, source: io::Error) -> PoolError {
    #[cfg(windows)]
    if source.raw_os_error() == Some(windows_sys::Win32::Foundation::ERROR_MEDIA_CHANGED as i32) {
        return PoolError::MemberDisconnected {
            member_index: member as usize,
            source,
        };
    }
    crate::error::member_io(member as usize, source)
}

pub(super) fn repair(scan: &Scan) -> Result<()> {
    if !scan.repairable() {
        return Err(PoolError::UnsupportedV5Operation(
            "repair damaged completion logs",
        ));
    }
    let source_id = scan.selected;
    let source = &scan.replicas[source_id];
    let destination = &scan.replicas[1 - source_id];
    let mut originals = Vec::new();
    for replica in [source, destination] {
        let mut original = replica.len.to_le_bytes().to_vec();
        if replica.len > replica.end() {
            let mut file = File::open(&replica.path)?;
            file.seek(SeekFrom::Start(replica.end()))?;
            file.take(replica.len - replica.end())
                .read_to_end(&mut original)?;
        }
        originals.push((
            replica
                .path
                .with_extension(format!("v5-tail-{}", Uuid::new_v4())),
            original,
        ));
    }
    for (path, data) in originals {
        write_atomic(&path, &data, false)?;
    }
    if destination.len != source.end() || destination.end() != source.end() {
        let mut source_file = File::open(&source.path)?;
        source_file.seek(SeekFrom::Start(destination.end()))?;
        let mut output = OpenOptions::new().write(true).open(&destination.path)?;
        output.set_len(destination.end())?;
        output.seek(SeekFrom::Start(destination.end()))?;
        let copied = io::copy(
            &mut source_file.take(source.end() - destination.end()),
            &mut output,
        )?;
        if copied != source.end() - destination.end() {
            return Err(invalid("short replica copy"));
        }
        output.sync_all()?;
        output.seek(SeekFrom::Start(0))?;
        let mut original = File::open(&source.path)?.take(source.end());
        let mut verified = File::open(&destination.path)?;
        let mut bytes = [0; 65536];
        let mut copy = [0; 65536];
        loop {
            let len = original.read(&mut bytes)?;
            if len == 0 {
                break;
            }
            verified.read_exact(&mut copy[..len])?;
            if bytes[..len] != copy[..len] {
                return Err(invalid("replica verification failed"));
            }
        }
    } else {
        // A previously complete destination must be durable before truncating the source.
        OpenOptions::new()
            .write(true)
            .open(&destination.path)?
            .sync_all()?;
    }
    if source.len != source.end() {
        let output = OpenOptions::new().write(true).open(&source.path)?;
        output.set_len(source.end())?;
        output.sync_all()?;
    }
    Ok(())
}
