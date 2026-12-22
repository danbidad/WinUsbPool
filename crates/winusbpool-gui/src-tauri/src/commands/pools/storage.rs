use super::super::{background_logged, changed, require_unexpired};
use super::register::{clear_volume_pool_references, release_connected_pool_volumes};
use crate::config::GuiConfig;
use crate::i18n::t;
use crate::state::AppState;
use crate::{fallible, Result};
use std::fs;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use tauri::{AppHandle, Manager};

#[tauri::command]
pub async fn delete_unregistered_pool_storage(app: AppHandle, meta_dir: PathBuf) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "delete_unregistered_pool_storage",
        [
            t(
                "로컬 풀 저장소 삭제를 시작했어요.",
                "Local pool storage deletion started.",
            ),
            t(
                "로컬 풀 저장소를 삭제했어요.",
                "Local pool storage was deleted.",
            ),
            t(
                "로컬 풀 저장소 삭제 실패",
                "Local pool storage deletion failed",
            ),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let cfg = state.config();
            let path = validate_deletable_meta_dir(&cfg, &meta_dir, None)?;
            let inspected = usbpool_core::inspect_meta_dir(&path).ok();
            if inspected
                .as_ref()
                .is_some_and(|meta| cfg.pools.iter().any(|pool| pool.pool_id == meta.pool_id))
            {
                return Err(t(
                    "등록된 풀의 로컬 저장소예요.",
                    "This local storage belongs to a registered pool.",
                )
                .into_owned());
            }
            fallible(fs::remove_dir_all(&path))?;
            if let Some(meta) = inspected.filter(|meta| !meta.pool_id.is_empty()) {
                state.update_config(|cfg| clear_volume_pool_references(cfg, &meta.pool_id))?;
                release_connected_pool_volumes(&app, &state, &meta.pool_id);
            }
            changed(&app);
            Ok(())
        },
    )
    .await
}

pub(in crate::commands) fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    metadata.file_type().is_symlink()
        || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

pub(in crate::commands) fn real_directory(metadata: &fs::Metadata) -> bool {
    metadata.is_dir() && !is_reparse_point(metadata)
}

pub(in crate::commands) fn normalized_storage_path(path: &Path) -> PathBuf {
    if let Ok(path) = fs::canonicalize(path) {
        return path;
    }
    let Ok(absolute) = std::path::absolute(path) else {
        return path.to_path_buf();
    };
    // Keep the canonical drive prefix for configured paths that do not exist yet.
    for ancestor in absolute.ancestors().skip(1) {
        if let (Ok(parent), Ok(suffix)) =
            (fs::canonicalize(ancestor), absolute.strip_prefix(ancestor))
        {
            return parent.join(suffix);
        }
    }
    absolute
}

pub(super) fn same_storage_path(left: &Path, right: &Path) -> bool {
    use windows::Win32::Globalization::{CompareStringOrdinal, CSTR_EQUAL};
    if left == right {
        return true;
    }
    let left: Vec<_> = left.as_os_str().encode_wide().collect();
    let right: Vec<_> = right.as_os_str().encode_wide().collect();
    // Windows compares path casing without locale-specific rules.
    unsafe { CompareStringOrdinal(&left, &right, true) == CSTR_EQUAL }
}

pub(in crate::commands) fn contains_storage_path(dir: &Path, path: &Path) -> bool {
    path.ancestors()
        .any(|ancestor| same_storage_path(dir, ancestor))
}

pub(in crate::commands) fn validate_deletable_meta_dir(
    cfg: &GuiConfig,
    meta_dir: &Path,
    allow_registered_pool_id: Option<&str>,
) -> Result<PathBuf> {
    let unsafe_path = || {
        t(
            "이 경로의 로컬 풀 저장소를 안전하게 삭제할 수 없어요.",
            "Local pool storage cannot be safely deleted at this path.",
        )
        .into_owned()
    };
    if meta_dir
        .components()
        .any(|part| part == Component::ParentDir)
    {
        return Err(unsafe_path());
    }
    // Normalize trailing separators and dot components before checking the final entry.
    let entry: PathBuf = meta_dir.components().collect();
    if !real_directory(&fallible(fs::symlink_metadata(&entry))?) {
        return Err(unsafe_path());
    }
    let path = fallible(fs::canonicalize(&entry))?;
    let root = normalized_storage_path(&cfg.pool_root);
    let parent = path.parent().ok_or_else(&unsafe_path)?;
    if contains_storage_path(&path, &root) {
        return Err(unsafe_path());
    }
    let mut allowed_registration = false;
    for pool in &cfg.pools {
        let registered_path = normalized_storage_path(&pool.meta_dir);
        if Some(pool.pool_id.as_str()) == allow_registered_pool_id {
            allowed_registration |= same_storage_path(&path, &registered_path);
        } else if contains_storage_path(&path, &registered_path)
            || contains_storage_path(&registered_path, &path)
        {
            return Err(t(
                "등록된 풀의 로컬 저장소가 이 경로에 있어요.",
                "A registered pool uses local storage at this path.",
            )
            .into_owned());
        }
    }
    let registered_storage = || {
        allowed_registration
            && fs::symlink_metadata(path.join(usbpool_core::v6::meta_db::META_DB_FILE))
                .is_ok_and(|meta| meta.is_file() && !is_reparse_point(&meta))
    };
    if !same_storage_path(parent, &root) && !registered_storage() {
        return Err(unsafe_path());
    }
    Ok(path)
}

pub(in crate::commands) fn dos_path(path: &Path) -> PathBuf {
    let path = path.to_string_lossy();
    PathBuf::from(path.strip_prefix(r"\\?\").unwrap_or(&path))
}
