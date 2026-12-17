use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::codec::{self, Hash, Operation};
use super::engine::{new_node, target, V5Pool};
use super::invalid;
use super::replay::INCOMING;
use super::writer::{FileStripes, BATCH_BYTES};
use crate::compress::v5_compressed_extension;
use crate::{FileEntry, NodeKind, PoolError, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ImportHandle(Uuid);

pub(super) struct Session {
    pub parent: u64,
    pub name: String,
    pub victim: Option<FileEntry>,
    id: u64,
    expected_len: u64,
    expected_sha256: Hash,
    written: u64,
    digest: Sha256,
    failed: bool,
}

impl V5Pool {
    pub fn begin_import(
        &self,
        path: &str,
        expected_len: u64,
        expected_sha256: Hash,
        replace: bool,
    ) -> Result<ImportHandle> {
        codec::end(0, expected_len)?;
        let mut pub_guard = self.lock_publisher();
        self.drain_with_publisher(&mut pub_guard, None)?;
        let (parent, name, victim) = {
            let state = self.lock_mutable();
            state.require_writer()?;
            let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let (parent, name) = target(&view, path)?;
            state.guard_target(parent, &name)?;
            let victim = match view.child(parent, &name) {
                Some(id) => {
                    if view.node(id)?.kind != NodeKind::File {
                        return Err(PoolError::IsADirectory);
                    }
                    if !replace {
                        return Err(PoolError::AlreadyExists);
                    }
                    state.guard_node(&view, id)?;
                    if state.opened.contains_key(&id) {
                        return Err(PoolError::Busy);
                    }
                    Some(view.node(id)?.clone())
                }
                None => None,
            };
            (parent, name, victim)
        };
        let incoming = {
            let existing = self
                .committed
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .incoming();
            if let Some(dir) = existing {
                dir
            } else {
                let node = {
                    let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
                    new_node(&view, 1, INCOMING.into(), NodeKind::Directory, 0x12)?
                };
                let id = node.id;
                self.publish_direct(&mut pub_guard, vec![Operation::Node(node)], FileStripes::new())?;
                id
            }
        };
        let handle = Uuid::new_v4();
        let temporary = {
            let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
            new_node(
                &view,
                incoming,
                handle.simple().to_string(),
                NodeKind::File,
                0x20,
            )?
        };
        let id = temporary.id;
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Node(temporary)],
            FileStripes::new(),
        )?;
        let mut state = self.lock_mutable();
        state.imports.insert(
            handle,
            Session {
                parent,
                name,
                victim,
                id,
                expected_len,
                expected_sha256,
                written: 0,
                digest: Sha256::new(),
                failed: false,
            },
        );
        Ok(ImportHandle(handle))
    }

    pub fn append_import(&self, handle: ImportHandle, bytes: &[u8]) -> Result<()> {
        let mut pub_guard = self.lock_publisher();
        let (id, written, next, raw) = {
            let state = self.lock_mutable();
            state.require_writer()?;
            let session = state.imports.get(&handle.0).ok_or(PoolError::NotFound)?;
            let next = codec::end(session.written, bytes.len() as u64)?;
            if session.failed || next > session.expected_len {
                return Err(invalid("invalid import length or session"));
            }
            (session.id, session.written, next, v5_compressed_extension(&session.name))
        };
        let result = self.write_immediate(&mut pub_guard, id, written, bytes, raw);
        let mut state = self.lock_mutable();
        let session = state
            .imports
            .get_mut(&handle.0)
            .expect("live import session");
        if let Err(error) = result {
            session.failed = true;
            return Err(error);
        }
        session.digest.update(bytes);
        session.written = next;
        Ok(())
    }

    pub fn finish_import(&self, handle: ImportHandle) -> Result<FileEntry> {
        let mut pub_guard = self.lock_publisher();
        let (id, expected_len, expected_sha256, parent, name, expected_victim) = {
            let state = self.lock_mutable();
            state.require_writer()?;
            let session = state.imports.get(&handle.0).ok_or(PoolError::NotFound)?;
            let stream_digest: Hash = session.digest.clone().finalize().into();
            if session.failed
                || session.written != session.expected_len
                || stream_digest != session.expected_sha256
            {
                return Err(invalid("import stream length or SHA-256 mismatch"));
            }
            (
                session.id,
                session.expected_len,
                session.expected_sha256,
                session.parent,
                session.name.clone(),
                session.victim.clone(),
            )
        };
        self.drain_with_publisher(&mut pub_guard, None)?;
        let temp = {
            let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let temp = view.node(id)?.clone();
            if Some(temp.parent_id) != view.incoming() || temp.size != expected_len {
                return Err(invalid("committed import length or parent mismatch"));
            }
            temp
        };
        let mut sha256 = Sha256::new();
        let mut buf = vec![0; BATCH_BYTES.min(expected_len as usize)];
        let mut offset = 0;
        while offset < expected_len {
            let len = buf.len().min((expected_len - offset) as usize);
            if self.read_committed(id, offset, &mut buf[..len])? != len {
                return Err(invalid("short committed import read"));
            }
            sha256.update(&buf[..len]);
            offset += len as u64;
        }
        if Hash::from(sha256.finalize()) != expected_sha256 {
            return Err(invalid("committed import SHA-256 mismatch"));
        }
        let (ops, public) = {
            let state = self.lock_mutable();
            let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
            let victim = view.child(parent, &name);
            if view.node(parent)?.kind != NodeKind::Directory
                || victim != expected_victim.as_ref().map(|n| n.id)
                || expected_victim
                    .as_ref()
                    .is_some_and(|old| view.nodes.get(&old.id) != Some(old))
                || victim.is_some_and(|vid| state.opened.contains_key(&vid))
            {
                return Err(PoolError::Busy);
            }
            let mut ops = Vec::new();
            if let Some(vid) = victim {
                ops.push(Operation::Delete(vid));
            }
            let mut public = temp;
            public.parent_id = parent;
            public.name = name;
            ops.push(Operation::Node(public.clone()));
            (ops, public)
        };
        self.publish_direct(&mut pub_guard, ops, FileStripes::new())?;
        self.lock_mutable().imports.remove(&handle.0);
        Ok(public)
    }

    pub fn abort_import(&self, handle: ImportHandle) -> Result<()> {
        let mut pub_guard = self.lock_publisher();
        let id = {
            let state = self.lock_mutable();
            state.require_writer()?;
            let id = state.imports.get(&handle.0).ok_or(PoolError::NotFound)?.id;
            let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if Some(view.node(id)?.parent_id) != view.incoming() {
                return Err(PoolError::Busy);
            }
            id
        };
        self.publish_direct(
            &mut pub_guard,
            vec![Operation::Delete(id)],
            FileStripes::new(),
        )?;
        self.lock_mutable().imports.remove(&handle.0);
        Ok(())
    }

    pub(super) fn cleanup_imports(&self) -> Result<()> {
        let mut pub_guard = self.lock_publisher();
        if pub_guard.writer.is_none() {
            return Ok(());
        }
        let stale_ids: Vec<u64> = {
            let view = self.committed.read().unwrap_or_else(|e| e.into_inner());
            if let Some(incoming) = view.incoming() {
                view.nodes
                    .values()
                    .filter(|node| node.parent_id == incoming)
                    .map(|node| node.id)
                    .collect()
            } else {
                Vec::new()
            }
        };
        for id in stale_ids {
            self.publish_direct(
                &mut pub_guard,
                vec![Operation::Delete(id)],
                FileStripes::new(),
            )?;
        }
        Ok(())
    }
}
