use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};

use rusqlite::{Connection, OpenFlags};

use super::replay::RetiredBackings;
use super::storage::Storage;
use crate::common::flight::PoolFaultInfo;
use crate::{PoolError, Result};

const WAL_CHECKPOINT_BYTES: usize = 64 * 1024 * 1024;
const CHECKPOINT_EPOCHS: usize = 24;

#[derive(Default)]
struct Pending {
    retired: RetiredBackings,
    checkpoint: bool,
    spill_bytes: usize,
    epochs: usize,
    wal_files: Vec<(PathBuf, u64)>,
    running: bool,
    stop: bool,
    fault: Option<PoolFaultInfo>,
}

#[derive(Default)]
pub(super) struct Reclaimer {
    pending: Arc<(Mutex<Pending>, Condvar)>,
    worker: Mutex<Option<JoinHandle<()>>>,
    pub checkpoint_lock: Arc<Mutex<()>>,
}

impl Reclaimer {
    pub fn start(
        &self,
        storage: Arc<Storage>,
        readers: Arc<RwLock<()>>,
        meta_dir: &Path,
        has_stage: bool,
        on_fault: impl Fn(PoolFaultInfo) + Send + 'static,
    ) -> Result<()> {
        let connections = [
            Some(meta_dir.join(super::index::DB_NAME)),
            has_stage.then(|| meta_dir.join(super::stage::DB_NAME)),
        ];
        self.pending.0.lock().unwrap().wal_files = connections.iter().flatten().map(|path| {
            let mut wal = path.clone().into_os_string();
            wal.push("-wal");
            (PathBuf::from(wal), 0)
        }).collect();
        let connections = connections
            .into_iter()
            .flatten()
            .map(|path| Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let pending = Arc::clone(&self.pending);
        let checkpoint_lock = Arc::clone(&self.checkpoint_lock);
        let worker = thread::Builder::new()
            .name("usbpool-v5-reclaim".into())
            .spawn(move || {
                let (lock, changed) = &*pending;
                loop {
                    let mut state = changed
                        .wait_while(lock.lock().unwrap(), |state| {
                            !state.stop && state.retired.is_empty() && !state.checkpoint
                        })
                        .unwrap();
                    if state.stop && state.retired.is_empty() && !state.checkpoint {
                        break;
                    }
                    let retired = std::mem::take(&mut state.retired);
                    let checkpoint = std::mem::take(&mut state.checkpoint);
                    if checkpoint {
                        state.spill_bytes = 0;
                        state.epochs = 0;
                    }
                    state.running = true;
                    drop(state);

                    if checkpoint {
                        let _checkpoint = checkpoint_lock.lock().unwrap();
                        for conn in &connections {
                            // Use a separate connection so Stage's writer mutex is free
                            // throughout the checkpoint, including SQLite's disk sync.
                            let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE)");
                        }
                    }
                    let result = if retired.is_empty() {
                        Ok(())
                    } else {
                        // Wait out readers that resolved an old committed mapping.
                        // Future readers cannot find these retired IDs in the view.
                        drop(readers.write().unwrap_or_else(|error| error.into_inner()));
                        storage.unlink_retired(retired)
                    };
                    let mut state = lock.lock().unwrap();
                    if let Err(error) = result {
                        if state.fault.is_none() {
                            storage.publication.flight.capture_fault(&error.to_string());
                            let fault = PoolFaultInfo::from_error(&error);
                            state.fault = Some(fault.clone());
                            drop(state);
                            on_fault(fault);
                            state = lock.lock().unwrap();
                        }
                    }
                    if checkpoint {
                        for (path, size) in &mut state.wal_files {
                            *size = path.metadata().map_or(0, |metadata| metadata.len());
                        }
                    }
                    state.running = false;
                    changed.notify_all();
                }
            })?;
        *self.worker.lock().unwrap() = Some(worker);
        Ok(())
    }

    pub fn enqueue(&self, retired: RetiredBackings) {
        let (lock, changed) = &*self.pending;
        let mut state = lock.lock().unwrap();
        debug_assert!(!state.stop || retired.is_empty());
        if state.stop {
            return;
        }
        state.retired.packs.extend(retired.packs);
        state.epochs += 1;
        state.checkpoint |= state.epochs >= CHECKPOINT_EPOCHS
            || state.wal_files.iter().any(|(path, previous)| {
                let bytes = path.metadata().map_or(0, |metadata| metadata.len());
                bytes >= WAL_CHECKPOINT_BYTES as u64 && bytes > *previous
            });
        changed.notify_all();
    }

    pub fn note_spill(&self, bytes: usize) {
        let (lock, changed) = &*self.pending;
        let mut state = lock.lock().unwrap();
        state.spill_bytes = state.spill_bytes.saturating_add(bytes);
        if !state.stop && state.spill_bytes >= WAL_CHECKPOINT_BYTES {
            state.checkpoint = true;
            changed.notify_all();
        }
    }

    pub fn fault(&self) -> Option<PoolFaultInfo> {
        self.pending.0.lock().unwrap().fault.clone()
    }

    pub fn drain(&self) -> Result<()> {
        let (lock, changed) = &*self.pending;
        let state = changed
            .wait_while(lock.lock().unwrap(), |state| {
                state.running || !state.retired.is_empty() || state.checkpoint
            })
            .unwrap();
        match &state.fault {
            Some(fault) => Err(PoolError::PoolFaulted(format!(
                "v5 deletion committed, space reclaim incomplete: {}",
                fault.reason
            ))),
            None => Ok(()),
        }
    }

    pub fn stop(&self) {
        let (lock, changed) = &*self.pending;
        lock.lock().unwrap().stop = true;
        changed.notify_all();
        if let Some(worker) = self.worker.lock().unwrap().take() {
            let _ = worker.join();
        }
    }
}
