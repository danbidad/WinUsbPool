use super::super::background;
use super::storage::{
    is_reparse_point, normalized_storage_path, real_directory, same_storage_path,
    validate_deletable_meta_dir,
};
use crate::config::GuiConfig;
use crate::state::AppState;
use crate::{fallible, Result};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::{fs, io};
use tauri::{AppHandle, Manager};
use usbpool_core::ScannedPool;

#[tauri::command]
pub async fn scan_pools(app: AppHandle) -> Result<Vec<Value>> {
    background("scan_pools", move || {
        let config = app.state::<AppState>().config();
        scan_pool_storage(&config, fallible(usbpool_core::scan_pools(&[]))?)
    })
    .await
}

struct ScanCandidate {
    pool_id: String,
    format_version: Option<u32>,
    name: String,
    meta_dir: PathBuf,
    found_count: usize,
    metadata_available: bool,
    expected_count: Option<usize>,
    missing_ids: Vec<u32>,
}

pub(in crate::commands) fn scan_pool_storage(
    config: &GuiConfig,
    scanned: Vec<ScannedPool>,
) -> Result<Vec<Value>> {
    let mut candidates: Vec<_> = scanned
        .into_iter()
        .map(|p| ScanCandidate {
            pool_id: p.pool_id,
            format_version: Some(p.format_version),
            name: p.pool_name,
            meta_dir: p.meta_dir.clone(),
            found_count: p.found_members.len(),
            metadata_available: p
                .meta_dir
                .join(usbpool_core::v6::meta_db::META_DB_FILE)
                .is_file(),
            expected_count: p.expected_member_ids.as_ref().map(Vec::len),
            missing_ids: p.missing_member_ids,
        })
        .collect();
    let usb_candidates = candidates.len();
    let entries = match fs::read_dir(&config.pool_root) {
        Ok(entries) => Some(entries),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.to_string()),
    };
    for entry in entries.into_iter().flatten() {
        let entry = fallible(entry)?;
        let meta_dir = entry.path();
        if !fs::symlink_metadata(&meta_dir).is_ok_and(|meta| real_directory(&meta)) {
            continue;
        }
        let path = normalized_storage_path(&meta_dir);
        if candidates[..usb_candidates]
            .iter()
            .any(|p| same_storage_path(&path, &normalized_storage_path(&p.meta_dir)))
        {
            continue;
        }
        let inspected = usbpool_core::inspect_meta_dir(&meta_dir).ok();
        let (pool_id, metadata_available) = match inspected {
            Some(meta) => {
                if candidates[..usb_candidates]
                    .iter()
                    .any(|p| p.pool_id == meta.pool_id)
                {
                    continue;
                }
                (meta.pool_id, true)
            }
            None => (String::new(), false),
        };
        candidates.push(ScanCandidate {
            pool_id,
            format_version: metadata_available.then_some(usbpool_core::FORMAT_VERSION_V6),
            name: entry.file_name().to_string_lossy().into_owned(),
            meta_dir,
            found_count: 0,
            metadata_available,
            expected_count: None,
            missing_ids: Vec::new(),
        });
    }

    let mut rows: Vec<_> = candidates
        .into_iter()
        .map(|p| {
            let path = normalized_storage_path(&p.meta_dir);
            let registered = config.pools.iter().any(|r| {
                r.pool_id == p.pool_id
                    || same_storage_path(&path, &normalized_storage_path(&r.meta_dir))
            });
            let rank = if p.found_count == 0 {
                2
            } else if !registered && p.metadata_available && p.missing_ids.is_empty() {
                0
            } else {
                1
            };
            let meta_dir_exists = p.meta_dir.is_dir();
            let storage_bytes = directory_bytes(&p.meta_dir).unwrap_or(0);
            let deletable = !registered
                && meta_dir_exists
                && validate_deletable_meta_dir(config, &p.meta_dir, None).is_ok();
            (
                (rank, p.name.to_lowercase(), p.meta_dir.clone()),
                json!({
                    "pool_id": p.pool_id, "name": p.name, "meta_dir": p.meta_dir, "format_version": p.format_version,
                    "found_count": p.found_count, "expected_count": p.expected_count,
                    "missing_ids": p.missing_ids, "metadata_available": p.metadata_available,
                    "meta_dir_exists": meta_dir_exists, "storage_bytes": storage_bytes,
                    "registered": registered, "deletable": deletable,
                }),
            )
        })
        .collect();
    rows.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}

fn directory_bytes(dir: &Path) -> io::Result<u64> {
    if !real_directory(&fs::symlink_metadata(dir)?) {
        return Ok(0);
    }
    let mut dirs = vec![dir.to_path_buf()];
    let mut bytes = 0u64;
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let meta = fs::symlink_metadata(entry.path())?;
            if is_reparse_point(&meta) {
                continue;
            }
            if meta.is_dir() {
                dirs.push(entry.path());
            } else if meta.is_file() {
                bytes = bytes.saturating_add(meta.len());
            }
        }
    }
    Ok(bytes)
}
