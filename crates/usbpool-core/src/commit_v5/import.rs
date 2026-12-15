use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::codec::{self, Hash, Operation};
use super::engine::{new_node, target, V5Pool};
use super::invalid;
use super::replay::INCOMING;
use super::writer::{Stripes, BATCH_BYTES};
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
        let mut state = self.lock();
        state.require_writer()?;
        let view = self.snapshot();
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
                self.drain_locked(&mut state, Some(id))?;
                Some(self.snapshot().node(id)?.clone())
            }
            None => None,
        };
        let incoming = if let Some(dir) = self.snapshot().incoming() {
            dir
        } else {
            let node = new_node(
                &self.snapshot(),
                1,
                INCOMING.into(),
                NodeKind::Directory,
                0x12,
            )?;
            let id = node.id;
            self.commit(
                &mut state,
                id,
                vec![Operation::Node(node)],
                Stripes::new(),
                &[],
            )?;
            id
        };
        let handle = Uuid::new_v4();
        let temporary = new_node(
            &self.snapshot(),
            incoming,
            handle.simple().to_string(),
            NodeKind::File,
            0x20,
        )?;
        let id = temporary.id;
        self.commit(
            &mut state,
            id,
            vec![Operation::Node(temporary)],
            Stripes::new(),
            &[],
        )?;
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
        let mut state = self.lock();
        state.require_writer()?;
        let session = state.imports.get(&handle.0).ok_or(PoolError::NotFound)?;
        let next = codec::end(session.written, bytes.len() as u64)?;
        if session.failed || next > session.expected_len {
            return Err(invalid("invalid import length or session"));
        }
        let (id, written) = (session.id, session.written);
        let result = self.write_inner(&mut state, id, written, bytes, true);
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
        let mut state = self.lock();
        state.require_writer()?;
        let session = state.imports.get(&handle.0).ok_or(PoolError::NotFound)?;
        let stream_digest: Hash = session.digest.clone().finalize().into();
        if session.failed
            || session.written != session.expected_len
            || stream_digest != session.expected_sha256
        {
            return Err(invalid("import stream length or SHA-256 mismatch"));
        }
        let id = session.id;
        self.drain_locked(&mut state, Some(id))?;
        let session = state.imports.get(&handle.0).expect("live import session");
        let view = self.snapshot();
        let temp = view.node(id)?;
        if Some(temp.parent_id) != view.incoming() || temp.size != session.expected_len {
            return Err(invalid("committed import length or parent mismatch"));
        }
        let mut sha256 = Sha256::new();
        let mut buf = vec![0; BATCH_BYTES.min(session.expected_len as usize)];
        let mut offset = 0;
        while offset < session.expected_len {
            let len = buf.len().min((session.expected_len - offset) as usize);
            if self.read_committed(&view, id, offset, &mut buf[..len])? != len {
                return Err(invalid("short committed import read"));
            }
            sha256.update(&buf[..len]);
            offset += len as u64;
        }
        if Hash::from(sha256.finalize()) != session.expected_sha256 {
            return Err(invalid("committed import SHA-256 mismatch"));
        }
        let victim = view.child(session.parent, &session.name);
        if view.node(session.parent)?.kind != NodeKind::Directory
            || victim != session.victim.as_ref().map(|n| n.id)
            || session
                .victim
                .as_ref()
                .is_some_and(|old| view.nodes.get(&old.id) != Some(old))
            || victim.is_some_and(|id| state.opened.contains_key(&id))
        {
            return Err(PoolError::Busy);
        }
        let mut ops = Vec::new();
        if let Some(id) = victim {
            ops.push(Operation::Delete(id));
        }
        let mut public = temp.clone();
        public.parent_id = session.parent;
        public.name.clone_from(&session.name);
        ops.push(Operation::Node(public.clone()));
        self.commit(&mut state, id, ops, Stripes::new(), &[])?;
        state.imports.remove(&handle.0);
        Ok(public)
    }

    pub fn abort_import(&self, handle: ImportHandle) -> Result<()> {
        let mut state = self.lock();
        state.require_writer()?;
        let id = state.imports.get(&handle.0).ok_or(PoolError::NotFound)?.id;
        let view = self.snapshot();
        if Some(view.node(id)?.parent_id) != view.incoming() {
            return Err(PoolError::Busy);
        }
        self.commit(
            &mut state,
            id,
            vec![Operation::Delete(id)],
            Stripes::new(),
            &[],
        )?;
        state.imports.remove(&handle.0);
        Ok(())
    }

    pub(super) fn cleanup_imports(&self) -> Result<()> {
        let mut state = self.lock();
        if state.writer.is_none() {
            return Ok(());
        }
        let view = self.snapshot();
        if let Some(incoming) = view.incoming() {
            for node in view
                .nodes
                .values()
                .filter(|node| node.parent_id == incoming)
            {
                self.commit(
                    &mut state,
                    node.id,
                    vec![Operation::Delete(node.id)],
                    Stripes::new(),
                    &[],
                )?;
            }
        }
        Ok(())
    }
}
