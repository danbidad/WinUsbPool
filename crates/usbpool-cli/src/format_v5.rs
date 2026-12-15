use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use usbpool_core::commit_v5::{RecoveryStatus, VerificationReport};
use usbpool_core::{FileEntry, NodeKind, PoolEngine, PoolError, PoolFormat, PoolOpenOptions};

use crate::Result;

const BUFFER: usize = 4 * 1024 * 1024;

pub(crate) fn print_report(report: &VerificationReport) {
    println!("v5 head: {} {}", report.head_seq, report.head_hash);
    println!(
        "v5 recovery: {:?} ({:?})",
        report.status, report.verification_state
    );
    println!(
        "v5 replicas: {:?}; tail bytes: {:?}; uncertain: {}",
        report.replica_status, report.ignored_tail_bytes, report.uncertain_tail
    );
    println!(
        "v5 recovered stripes: {}; unprotected groups: {}; lost bytes: {}",
        report.recovered_stripes,
        report.unprotected_groups.len(),
        report.lost_bytes
    );
    println!(
        "v5 hidden imports: {} ({} bytes); directory sync verified: {}",
        report.hidden_imports, report.hidden_import_bytes, report.directory_sync_verified
    );
}

pub(crate) fn import_verified(
    disks: &[PathBuf],
    meta: &Path,
    source: &Path,
    target: &str,
    replace: bool,
) -> Result<()> {
    let mut source = stable_source(source)?;
    if !source.metadata()?.is_file() {
        return Err(PoolError::IsADirectory.into());
    }
    let mut hash = Sha256::new();
    let mut length = 0u64;
    let mut buf = vec![0; BUFFER];
    loop {
        let count = source.read(&mut buf)?;
        if count == 0 {
            break;
        }
        length = length
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::other("source length overflow"))?;
        hash.update(&buf[..count]);
    }
    let expected: [u8; 32] = hash.finalize().into();
    source.seek(SeekFrom::Start(0))?;
    let pool = PoolEngine::open_with_options(
        disks,
        PoolOpenOptions {
            meta_dir_override: Some(meta.to_path_buf()),
            ..Default::default()
        },
    )?;
    let handle = pool.begin_import(target, length, expected, replace)?;
    let result = (|| -> Result<FileEntry> {
        loop {
            let count = source.read(&mut buf)?;
            if count == 0 {
                break;
            }
            pool.append_import(handle, &buf[..count])?;
        }
        Ok(pool.finish_import(handle)?)
    })();
    if let Err(error) = result {
        if !matches!(
            error.downcast_ref::<PoolError>(),
            Some(PoolError::OutcomeUnknown { .. })
        ) {
            if let Err(cleanup) = pool.abort_import(handle) {
                return Err(io::Error::other(format!("{error}; import cleanup: {cleanup}")).into());
            }
        }
        return Err(error);
    }
    let report = pool.v5_report(false)?;
    println!(
        "Imported {length} bytes into {target} (SHA-256 {}, head {})",
        hex(expected),
        report.head_seq
    );
    pool.shutdown()?;
    Ok(())
}

#[cfg(windows)]
fn stable_source(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_SHARE_READ: u32 = 1;
    OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(path)
        .map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot acquire source handle excluding writers and deletion: {err}"),
            )
        })
}

#[cfg(not(windows))]
fn stable_source(_path: &Path) -> io::Result<File> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "this platform cannot exclude other writers to the source file",
    ))
}

pub(crate) fn migrate(
    source_disks: &[PathBuf],
    source_meta: Option<PathBuf>,
    target_disks: &[PathBuf],
    target_meta: Option<PathBuf>,
) -> Result<()> {
    let source_info = PoolEngine::inspect_with_meta(source_disks, source_meta.as_deref())?;
    if source_info.manifest.format_version != PoolFormat::V4 as u32 {
        return Err(
            PoolError::UnsupportedFormat("migration source must be format v4".into()).into(),
        );
    }
    let source_opts = PoolOpenOptions {
        meta_dir_override: source_meta,
        ..Default::default()
    };
    if source_info.pending_dirty_stripes != 0 {
        let drain = PoolEngine::open_with_options(source_disks, source_opts.clone())?;
        drain.drain_all()?;
        drain.shutdown()?;
        drop(drain);
    }
    let source = PoolEngine::open_with_options(source_disks, source_opts.with_read_only(true))?;
    if source.stats().pending_dirty_stripes != 0 || source.is_degraded() {
        return Err(PoolError::InvalidPoolState(
            "migration source has pending writes or missing members".into(),
        )
        .into());
    }
    let mut entries = Vec::new();
    let mut dirs = vec![(1, String::new())];
    while let Some((parent, prefix)) = dirs.pop() {
        for node in source.list_dir_by_id(parent)? {
            if parent == 1 && usbpool_core::commit_v5::reserved_import_name(&node.name) {
                return Err(PoolError::InvalidPoolState(
                    "source contains reserved .wup5-incoming".into(),
                )
                .into());
            }
            let path = if prefix.is_empty() {
                node.name.clone()
            } else {
                format!("{prefix}/{}", node.name)
            };
            if node.kind == NodeKind::Directory {
                dirs.push((node.id, path.clone()));
            }
            entries.push((path, node));
        }
    }
    let dest_options = PoolOpenOptions {
        meta_dir_override: target_meta,
        ..Default::default()
    };
    let target = PoolEngine::open_with_options(target_disks, dest_options.clone())?;
    let report = target.v5_report(false)?;
    if report.head_seq != 0 || !target.list_dir("/")?.is_empty() || target.is_read_only() {
        return Err(PoolError::InvalidPoolState(
            "migration target must be a new, writable v5 pool".into(),
        )
        .into());
    }
    let mut digests = Vec::with_capacity(entries.len());
    let mut buffer = vec![0; BUFFER];
    for (path, node) in &entries {
        if node.kind == NodeKind::Directory {
            target.create_dir(path, node.attributes)?;
            digests.push(None);
            continue;
        }
        let expected = hash_pool_file(&source, node, &mut buffer)?;
        let import = target.begin_import(path, node.size, expected, false)?;
        let result = (|| -> Result<()> {
            for_chunks(&source, node, &mut buffer, |chunk| {
                target.append_import(import, chunk)
            })?;
            target.finish_import(import)?;
            Ok(())
        })();
        if let Err(error) = result {
            if !matches!(
                error.downcast_ref::<PoolError>(),
                Some(PoolError::OutcomeUnknown { .. })
            ) {
                let _ = target.abort_import(import);
            }
            return Err(error);
        }
        digests.push(Some(expected));
    }
    for (path, node) in entries.iter().rev() {
        let new = target.stat_path(path)?;
        target.set_file_times_and_attrs(
            new.id,
            Some(node.attributes),
            Some(node.created_ns),
            Some(node.modified_ns),
            Some(node.accessed_ns),
        )?;
    }
    target.shutdown()?;
    drop(target);
    // v5 read-only opens replay from the USB log and need no local database.
    let independent_meta = std::env::temp_dir().join(format!(
        "winusbpool-v5-migration-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos(),
    ));
    let opened = PoolEngine::open_with_options(
        target_disks,
        PoolOpenOptions {
            meta_dir_override: Some(independent_meta),
            ..Default::default()
        }
        .with_read_only(true),
    )?;
    let report = opened.v5_report(true)?;
    if report.status != RecoveryStatus::Complete || report.hidden_imports != 0 {
        return Err(
            PoolError::InvalidPoolState("USB-only migration verification failed".into()).into(),
        );
    }
    for ((path, old), digest) in entries.iter().zip(digests) {
        let new = opened.stat_path(path)?;
        if old.size != new.size
            || old.kind != new.kind
            || old.attributes != new.attributes
            || [old.created_ns, old.modified_ns, old.accessed_ns]
                != [new.created_ns, new.modified_ns, new.accessed_ns]
            || digest.is_some_and(|_| new.kind != NodeKind::File)
        {
            return Err(io::Error::other(format!("migration metadata differs at {path}")).into());
        }
        if let Some(expected) = digest {
            if hash_pool_file(&opened, &new, &mut buffer)? != expected {
                return Err(
                    io::Error::other(format!("migration SHA-256 differs at {path}")).into(),
                );
            }
        }
    }
    print_report(&report);
    println!("Verified {} migrated paths from USB", entries.len());
    Ok(())
}

fn for_chunks(
    pool: &PoolEngine,
    node: &FileEntry,
    buf: &mut [u8],
    mut use_chunk: impl FnMut(&[u8]) -> usbpool_core::Result<()>,
) -> Result<()> {
    let mut offset = 0;
    while offset < node.size {
        let want = (node.size - offset).min(buf.len() as u64) as usize;
        let count = pool.read_at(node.id, offset, &mut buf[..want])?;
        if count != want {
            return Err(io::Error::other(format!("short read from {}", node.name)).into());
        }
        use_chunk(&buf[..count])?;
        offset += count as u64;
    }
    Ok(())
}

fn hash_pool_file(pool: &PoolEngine, node: &FileEntry, buffer: &mut [u8]) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    for_chunks(pool, node, buffer, |chunk| {
        hash.update(chunk);
        Ok(())
    })?;
    Ok(hash.finalize().into())
}

fn hex(hash: [u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}
