use super::*;
use crate::meta::PendingDeleteLog;

const DELETE_BATCH_LIMIT: usize = 64;
const DELETE_BATCH_INTERVAL: Duration = Duration::from_millis(100);

pub(super) struct DeleteBatch {
    targets: (u32, Option<u32>),
    first: Instant,
    cleanup: Vec<(u64, (bool, bool))>,
}

impl DeleteBatch {
    fn delay(&self) -> Duration {
        if self.cleanup.len() >= DELETE_BATCH_LIMIT {
            Duration::ZERO
        } else {
            DELETE_BATCH_INTERVAL.saturating_sub(self.first.elapsed())
        }
    }
}

impl Shared {
    pub(super) fn lock_delete_publication(
        &self,
        file: bool,
    ) -> (MutexGuard<'_, ()>, Option<MutexGuard<'_, ()>>) {
        loop {
            let log = self.recovery_log_lock.lock().unwrap();
            if !file {
                return (log, None);
            }
            match self.delete_backup_lock.try_lock() {
                Ok(backup) => return (log, Some(backup)),
                Err(std::sync::TryLockError::WouldBlock) => {
                    // Let unrelated recovery records proceed during backup I/O.
                    drop(log);
                    drop(self.delete_backup_lock.lock().unwrap());
                }
                Err(error) => panic!("delete backup lock poisoned: {error}"),
            }
        }
    }

    // The caller holds recovery_log_lock, then delete_backup_lock.
    pub(super) fn delete_file_and_publish<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        entry: FileEntry,
    ) -> Result<()> {
        let mut members = self.recovery_targets().map(|(id, _)| id);
        let targets = members.next().map(|first| (first, members.next()));
        if state.delete_batch.as_ref().is_some_and(|batch| {
            Some(batch.targets) != targets || batch.delay().is_zero()
        }) {
            state = self.publish_delete_batch_locked(state)?;
            self.ensure_waiting_pool_open(&state)?;
        }
        let targets = targets.ok_or_else(|| {
            PoolError::InvalidPoolState("no writable recovery log member".into())
        })?;
        let prior = std::mem::take(&mut state.directory_recovery_pending);
        let deleted = state.meta_mut().delete_file_with_log(
            entry, &prior, targets, self.payload_mask, self.batch_file_deletes, self.group_delete_sync,
        );
        let (entry, needs_cleanup, frames) = match deleted {
            Ok(deleted) => deleted,
            Err(error) => {
                state.directory_recovery_pending = prior;
                if matches!(error, PoolError::Sqlite(_)) {
                    return self.commit_result(&mut state, Err(error));
                }
                return Err(error);
            }
        };

        state.delete_publication_pending = true;
        let cleanup = self.detach_deleted_file(&mut state, entry.id, needs_cleanup);
        self.cancel_file_reservations(entry.id);
        if !self.batch_file_deletes {
            state = self.publish_delete_frames(state, targets, frames)?;
            self.confirm_delete(&mut state, entry.id, cleanup);
            return Ok(());
        }

        // Register backing with the existing cleanup waiters immediately. The
        // publication flag prevents GC from consuming it until every copy lands.
        self.queue_delete_cleanup(&mut state, entry.id, cleanup);
        let batch = state.delete_batch.get_or_insert_with(|| DeleteBatch {
            targets,
            first: Instant::now(),
            cleanup: Vec::new(),
        });
        batch.cleanup.push((entry.id, cleanup));
        if batch.cleanup.len() == 1 || batch.cleanup.len() == DELETE_BATCH_LIMIT {
            self.delete_batch_changed.notify_one();
        }
        Ok(())
    }

    pub(super) fn flush_delete_batch<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        self.flush_delete_batch_when(state, true)
    }

    fn flush_delete_batch_when<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        force: bool,
    ) -> Result<MutexGuard<'a, State>> {
        let pending = |state: &State| {
            state.delete_batch.as_ref().is_some_and(|batch| {
                force || (!state.closing && batch.delay().is_zero())
            })
        };
        while pending(&state) {
            self.ensure_healthy()?;
            drop(state);
            let log = self.recovery_log_lock.try_lock();
            state = self.state.lock().unwrap();
            if !pending(&state) {
                return Ok(state);
            }
            match log {
                Ok(_log) => return self.flush_delete_batch_under_log(state),
                Err(std::sync::TryLockError::WouldBlock) => {
                    // Another publisher may finish the batch and keep the log
                    // for its own writes. Wake at acknowledgement or shutdown.
                    state = self.changed.wait_timeout(state, Duration::from_millis(2)).unwrap().0;
                }
                Err(error) => panic!("recovery log lock poisoned: {error}"),
            }
        }
        Ok(state)
    }

    // The caller holds recovery_log_lock. Do not acquire the backup lock on
    // the no-delete path, or while holding State.
    pub(super) fn flush_delete_batch_under_log<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        if !state.delete_publication_pending {
            return Ok(state);
        }
        drop(state);
        let _backup = self.delete_backup_lock.lock().unwrap();
        self.publish_delete_batch_locked(self.state.lock().unwrap())
    }

    fn publish_delete_batch_locked<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        self.ensure_healthy()?;
        let Some(batch) = &state.delete_batch else {
            return Ok(state);
        };
        let expected = batch.targets;
        if self.group_delete_sync {
            // Seal the local WAL before the first USB write. Until both logs
            // are acknowledged, publication_pending also blocks physical GC.
            let synced = state.meta_mut().flush_wal();
            self.commit_result(&mut state, synced)?;
        }
        let pending = state.meta().pending_delete_log().and_then(|pending| {
            pending.filter(|pending| pending.targets == expected).ok_or_else(|| {
                PoolError::InvalidPoolState("missing or inconsistent pending deletion log".into())
            })
        });
        let PendingDeleteLog { targets, frames } = self.commit_result(&mut state, pending)?;
        state = self.publish_delete_frames(state, targets, frames)?;
        let batch = state.delete_batch.take().unwrap();
        for (id, cleanup) in batch.cleanup {
            self.confirm_delete(&mut state, id, cleanup);
        }
        Ok(state)
    }

    fn publish_delete_frames<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
        targets: (u32, Option<u32>),
        frames: Vec<Vec<u8>>,
    ) -> Result<MutexGuard<'a, State>> {
        drop(state);
        let copies = std::iter::once(targets.0).chain(targets.1)
            .map(|id| (id, self.root(id as usize)));
        let result = self.append_recovery_copies(copies, frames)
            .into_iter().try_for_each(|(_, result)| result);
        let mut state = self.state.lock().unwrap();
        if let Err(error) = result {
            self.backend.mark_faulted_with_error(&error);
            self.changed.notify_all();
            return Err(error);
        }
        // The FULL sync already persisted the tombstones and cleanup
        // intents. Losing this acknowledgement only causes idempotent replay.
        let cleared = state.meta().clear_pending_delete_log();
        self.commit_result(&mut state, cleared)?;
        state.delete_publication_pending = false;
        self.changed.notify_all();
        Ok(state)
    }

    fn confirm_delete(&self, state: &mut State, id: u64, cleanup: (bool, bool)) {
        self.queue_delete_cleanup(state, id, cleanup);
        if state.pending_deletes.contains(&id) {
            state.durable_pending_deletes.insert(id);
        }
    }

    // Destaging can be blocked on member I/O when a deletion becomes due.
    // Wake a separate worker only for deletions and shutdown.
    pub(super) fn delete_batch_loop(&self) {
        let mut state = self.state.lock().unwrap();
        while !state.closing && !self.faulted.load(Ordering::Acquire) {
            match state.delete_batch.as_ref().map(DeleteBatch::delay) {
                None => state = self.delete_batch_changed.wait(state).unwrap(),
                Some(delay) if !delay.is_zero() => {
                    state = self.delete_batch_changed.wait_timeout(state, delay).unwrap().0;
                }
                Some(_) => match self.flush_delete_batch_when(state, false) {
                    Ok(guard) => state = guard,
                    Err(error) => {
                        self.state.lock().unwrap().worker_error = Some(error);
                        self.changed.notify_all();
                        return;
                    }
                },
            }
        }
    }
}

impl LockedPool {
    pub(crate) fn validate_replacement_delete_targets(
        &self,
        failed: u32,
        replacement: u32,
    ) -> Result<bool> {
        let Some((first, second)) = self.meta.pending_delete_targets()? else {
            return Ok(false);
        };
        let failed_is_missing = !self.members.iter().any(|(id, _, _)| *id == failed);
        let mut retarget = false;
        for id in std::iter::once(first).chain(second) {
            if id == failed && failed_is_missing {
                retarget = true;
            } else {
                delete_replay_member_index(&self.members, id)?;
            }
        }
        if retarget && (first == replacement || second == Some(replacement)) {
            return Err(PoolError::MemberMismatch(format!(
                "replacement member {replacement} already holds a required deletion log copy"
            )));
        }
        Ok(retarget)
    }
}

fn delete_replay_member_index(members: &[MemberRoot], id: u32) -> Result<usize> {
    members.iter().position(|(member, _, state)| {
        *member == id && *state == MemberState::Active
    }).ok_or_else(|| {
        PoolError::MemberMismatch(format!("unpublished deletion requires member {id}"))
    })
}

pub(super) fn replay_pending_delete_log(
    meta: &mut MetaStore,
    members: &[MemberRoot],
    locks: &[fs::File],
    mask: Option<PayloadMask>,
    timeout: Duration,
) -> Result<()> {
    let Some(PendingDeleteLog { targets, frames }) = meta.pending_delete_log()? else {
        return Ok(());
    };
    let targets = [Some(targets.0), targets.1];
    let copies = targets.into_iter().flatten().map(|id| {
        let disk = id as usize;
        let index = delete_replay_member_index(members, id)?;
        Ok((disk, members[index].1.clone(), locks[index].try_clone()?))
    }).collect::<Result<Vec<_>>>()?;
    // A crashed process may have left NORMAL commits in the OS page cache.
    // Re-establish the same local-before-USB ordering even if reopened with
    // different runtime options.
    meta.flush_wal()?;
    let frames = Arc::new(frames);
    let started = Instant::now();
    let mut replies = Vec::new();
    for (disk, root, lock) in copies {
        let (send, receive) = mpsc::channel();
        let frames = Arc::clone(&frames);
        thread::Builder::new().name(format!("usbpool-delete-replay-{disk}")).spawn(move || {
            let _lock = lock;
            let result = recovery_log::append_batch(&root, frames.iter().map(Vec::as_slice), mask)
                .map_err(|error| member_io(disk, error));
            let _ = send.send(result);
        })?;
        replies.push((disk, receive));
    }
    let mut result = Ok(());
    for (disk, reply) in replies {
        let reply = match reply.recv_timeout(timeout.saturating_sub(started.elapsed())) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                Err(member_timeout(disk, "recovery log replay timed out"))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(PoolError::InvalidPoolState(
                "recovery log replay worker stopped unexpectedly".into(),
            )),
        };
        result = result.and(reply);
    }
    result?;
    meta.with_full_sync(|meta| meta.clear_pending_delete_log())
}
