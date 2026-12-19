use super::config::{drive_point, mount_root};
use super::errors::{describe_member, format_pool_error};
use super::mount::{mount_locked, mount_with_log};
use super::volume_ops::{
    allocate_member_folder, execute_members, folder_name, prepare_format, reviewed_volume,
    storage_paths, MemberInput, NewMember,
};
use super::volumes::{reset_assignment_source, usb, volume};
use super::{background, background_logged, changed, member_error, require_unexpired};
use crate::{
    config::default_ram_cache_mb, config::GuiConfig, config::MountMode, config::RegisteredPool,
    config::MIB, fallible, i18n::is_ko, i18n::t, log::log, log::Level, state::AppState,
    state::RecoverLock, Result,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeSet, fs, io, os::windows::ffi::OsStrExt, os::windows::fs::MetadataExt,
    path::Component, path::Path, path::PathBuf,
};
use tauri::{AppHandle, Manager};
use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolManifest,
    PoolOpenOptions, RaidMode, ScannedPool,
};
use usbpool_win::{volumes, volumes::VolumeInfo};
use uuid::Uuid;

pub(super) fn roots(p: &RegisteredPool) -> usbpool_core::Result<Vec<PathBuf>> {
    usbpool_core::resolve_pool_members(&p.meta_dir, &[], &[])
}

fn require_v5_format(version: u32) -> Result<()> {
    if version != usbpool_core::config::FORMAT_VERSION_V5 {
        return Err(t(
            &format!("지원하지 않는 풀 포맷 버전 {version}입니다."),
            &format!("Unsupported pool format version {version}."),
        )
        .into_owned());
    }
    Ok(())
}

pub(super) fn pending_maintenance_message() -> String {
    t(
        "중단된 풀 유지보수를 먼저 재개해 주세요.",
        "Resume the interrupted pool maintenance first.",
    )
    .into_owned()
}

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

pub(super) fn scan_pool_storage(
    config: &GuiConfig,
    scanned: Vec<ScannedPool>,
) -> Result<Vec<Value>> {
    let mut candidates: Vec<_> = scanned
        .into_iter()
        .map(|p| ScanCandidate {
            pool_id: p.pool_id,
            format_version: Some(p.format_version),
            name: p.pool_name,
            meta_dir: p.meta_dir,
            found_count: p.found_members.len(),
            metadata_available: p.expected_member_ids.is_some(),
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
            format_version: None,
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

pub(super) fn registration(
    m: &PoolManifest,
    mount_point: String,
    auto_mount: bool,
    mount_mode: MountMode,
) -> RegisteredPool {
    let ram_cache_mb = if m.ram_cache_bytes == 0 {
        default_ram_cache_mb()
    } else {
        (m.ram_cache_bytes / MIB).max(1)
    };
    let cache_mb = m.max_cache_bytes / MIB;
    RegisteredPool {
        pool_id: m.pool_id.clone(),
        name: m.pool_name.clone(),
        meta_dir: m.meta_dir.clone(),
        mount_point,
        mount_mode,
        auto_mount,
        raid_mode: Some(m.raid_mode),
        cache_mode: m.cache_mode,
        ram_cache_mb,
        cache_mb,
        compression: m.compression,
        usb_speed_limit_percent: m.usb_speed_limit_percent,
        auto_tier_enabled: m.auto_tier.enabled && cache_mb > 0,
        batch_file_deletes: false,
    }
}

#[tauri::command]
pub async fn register_scanned_pool(
    app: AppHandle,
    pool_id: String,
    drive_letter: char,
    auto_mount: bool,
) -> Result<RegisteredPool> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "register_scanned_pool",
        [
            t("풀 등록을 시작했어요.", "Pool registration started."),
            t("풀을 등록했어요.", "Pool registered."),
            t("풀 등록 실패", "Pool registration failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let config = state.config();
            ensure_new_registration(&config, &pool_id, None)?;
            let scanned = fallible(usbpool_core::scan_pools(&[]))?
                .into_iter()
                .find(|p| p.pool_id == pool_id)
                .ok_or_else(|| {
                    t("스캔된 풀을 찾을 수 없어요.", "Scanned pool not found.").into_owned()
                })?;
            let first = scanned.found_members.first().ok_or_else(|| {
                t(
                    "연결된 멤버를 찾을 수 없어요.",
                    "No connected member found.",
                )
                .into_owned()
            })?;
            let manifest: PoolManifest = fallible(serde_json::from_reader(fallible(
                fs::File::open(first.root.join("pool.json")),
            )?))?;
            if manifest.pool_id != pool_id {
                return Err(t(
                    "풀 정보가 스캔 이후에 변경됐어요.",
                    "Pool details changed since the scan.",
                )
                .into_owned());
            }
            require_v5_format(manifest.format_version)?;
            ensure_new_registration(&config, &manifest.pool_id, Some(&manifest.meta_dir))?;
            let mount_point = drive_point(&config, drive_letter)?;
            let pool = registration(&manifest, mount_point, auto_mount, MountMode::Disk);
            state.update_config(|cfg| {
                for member in scanned.found_members {
                    if let Some(guid) = member.volume_name {
                        let record = cfg
                            .volume_registry
                            .entry(guid.to_ascii_lowercase())
                            .or_default();
                        record.last_pool_id = Some(pool_id.clone());
                        record.last_member_id = Some(member.member_id);
                    }
                }
                cfg.pools.push(pool.clone());
            })?;
            changed(&app);
            Ok(pool)
        },
    )
    .await
}

pub(super) fn offline(state: &AppState, id: &str) -> Result<RegisteredPool> {
    if state.mounting.lock_recover().contains(id) {
        return Err(t(
            "풀을 마운트하고 있어요. 완료된 뒤 다시 시도해 주세요.",
            "The pool is currently mounting. Try again when it finishes.",
        )
        .into_owned());
    }
    if state.mounts.lock_recover().contains_key(id) || state.draining.lock_recover().contains(id) {
        return Err(t(
            "풀을 안전하게 언마운트한 뒤 다시 실행해 주세요.",
            "Safely unmount the pool and try again.",
        )
        .into_owned());
    }
    state.pool(id)
}

#[tauri::command]
pub async fn format_pool(app: AppHandle, pool_id: String, confirmation: String) -> Result<()> {
    require_unexpired()?;
    background("format_pool", move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let pool = offline(&state, &pool_id)?;
        if confirmation.trim().is_empty() || confirmation != pool.name {
            return Err(
                t("풀 이름이 일치하지 않습니다.", "Pool name does not match.").into_owned(),
            );
        }
        let members = fallible(roots(&pool))?;
        let result = fallible(PoolEngine::format_contents(
            &members,
            &pool_id,
            PoolOpenOptions {
                meta_dir_override: Some(pool.meta_dir),
                cache_mode_override: Some(pool.cache_mode),
                ..PoolOpenOptions::default()
            },
        ));
        changed(&app);
        result
    })
    .await
}

#[tauri::command]
pub async fn rebuild_pool_metadata(
    app: AppHandle,
    pool_id: String,
) -> Result<usbpool_core::RebuildReport> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "rebuild_pool_metadata",
        [
            t("풀 메타데이터 재구성을 시작했어요.", "Pool metadata rebuild started."),
            t("풀 메타데이터 재구성이 끝났어요.", "Pool metadata rebuild finished."),
            t("풀 메타데이터 재구성 실패", "Pool metadata rebuild failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &pool_id)?;
            let config = state.config();
            let safe_path_error = || {
                t(
                    "풀 저장소 바로 아래의 일반 폴더에서만 메타데이터를 재구성할 수 있어요.",
                    "Metadata can only be rebuilt in a regular folder directly under the pool storage root.",
                )
                .into_owned()
            };
            if pool
                .meta_dir
                .components()
                .any(|part| part == Component::ParentDir)
            {
                return Err(safe_path_error());
            }
            match fs::symlink_metadata(&pool.meta_dir) {
                Ok(meta) if real_directory(&meta) => {}
                Ok(_) => return Err(safe_path_error()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
            let target = normalized_storage_path(&pool.meta_dir);
            let root = normalized_storage_path(&config.pool_root);
            if !target
                .parent()
                .is_some_and(|parent| same_storage_path(parent, &root))
            {
                return Err(safe_path_error());
            }
            match fs::symlink_metadata(target.join("commit-v5.db")) {
                Ok(_) => {
                    return Err(t(
                        "메타데이터 파일이 이미 있어요.",
                        "The metadata file already exists.",
                    )
                    .into_owned());
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
            let scanned = fallible(usbpool_core::scan_pools(&[]))?
                .into_iter()
                .find(|candidate| candidate.pool_id == pool_id)
                .ok_or_else(|| {
                    t("연결된 멤버를 찾을 수 없어요.", "No connected member found.").into_owned()
                })?;
            let roots: Vec<_> = scanned
                .found_members
                .into_iter()
                .map(|member| member.root)
                .collect();
            let report = fallible(usbpool_core::rebuild_meta_from_members(&roots, &target, false))?;
            changed(&app);
            Ok(report)
        },
    )
    .await
}

pub(super) fn ensure_new_registration(
    config: &GuiConfig,
    pool_id: &str,
    meta_dir: Option<&Path>,
) -> Result<()> {
    let meta_dir = meta_dir.map(normalized_storage_path);
    if config.pools.iter().any(|pool| {
        pool.pool_id == pool_id
            || meta_dir.as_ref().is_some_and(|path| {
                same_storage_path(path, &normalized_storage_path(&pool.meta_dir))
            })
    }) {
        return Err(t("이미 등록된 풀이에요.", "This pool is already registered.").into_owned());
    }
    Ok(())
}

#[tauri::command]
pub async fn unregister_pool(
    app: AppHandle,
    pool_id: String,
    delete_local_storage: Option<bool>,
) -> Result<()> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "unregister_pool",
        [
            t("풀 등록 해제를 시작했어요.", "Pool unregistration started."),
            t("풀 등록을 해제했어요.", "Pool unregistered."),
            t("풀 등록 해제 실패", "Pool unregistration failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let storage = unregister_offline_pool(&state, &pool_id, delete_local_storage)?;
            let message = match storage {
                LocalStorageOutcome::Kept => t(
                    "로컬 풀 저장소를 유지했어요.",
                    "Local pool storage was kept.",
                ),
                LocalStorageOutcome::Absent => t(
                    "삭제할 로컬 풀 저장소가 없어요.",
                    "Local pool storage was already absent.",
                ),
                LocalStorageOutcome::Deleted => t(
                    "로컬 풀 저장소를 삭제했어요.",
                    "Local pool storage was deleted.",
                ),
            };
            log(&app, Level::Info, message);
            if delete_local_storage.unwrap_or(false) {
                release_connected_pool_volumes(&app, &state, &pool_id);
            }
            changed(&app);
            Ok(())
        },
    )
    .await
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum LocalStorageOutcome {
    Kept,
    Absent,
    Deleted,
}

pub(super) fn unregister_offline_pool(
    state: &AppState,
    pool_id: &str,
    delete_local_storage: Option<bool>,
) -> Result<LocalStorageOutcome> {
    let pool = offline(state, pool_id)?;
    if fallible(
        pool.meta_dir
            .join(usbpool_core::v5::MAINTENANCE_JOURNAL)
            .try_exists(),
    )? {
        return Err(pending_maintenance_message());
    }
    let delete = delete_local_storage.unwrap_or(false);
    let storage = if delete {
        match fs::symlink_metadata(&pool.meta_dir) {
            Ok(_) => {
                let path =
                    validate_deletable_meta_dir(&state.config(), &pool.meta_dir, Some(pool_id))?;
                fallible(fs::remove_dir_all(path))?;
                LocalStorageOutcome::Deleted
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => LocalStorageOutcome::Absent,
            Err(error) => return Err(error.to_string()),
        }
    } else {
        LocalStorageOutcome::Kept
    };
    state.update_config(|cfg| {
        cfg.pools.retain(|p| p.pool_id != pool_id);
        if delete {
            clear_volume_pool_references(cfg, pool_id);
        }
    })?;
    Ok(storage)
}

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

fn clear_volume_pool_references(cfg: &mut GuiConfig, pool_id: &str) {
    for record in cfg.volume_registry.values_mut() {
        if record.last_pool_id.as_deref() == Some(pool_id) {
            record.last_pool_id = None;
            record.last_member_id = None;
        }
    }
}

fn release_connected_pool_volumes(app: &AppHandle, state: &AppState, pool_id: &str) {
    let config = state.config();
    let app_paths: Vec<PathBuf> = storage_paths(&config)
        .into_iter()
        .map(|p| normalized_storage_path(&p))
        .collect();
    let Ok(volumes) = volumes::list_volumes(false) else {
        return;
    };
    let mut released = 0usize;
    let mut failed = 0usize;
    for v in volumes {
        if v.disk_only || v.is_system_protected || !usb(&v) {
            continue;
        }
        let Some(membership) = &v.pool_membership else {
            continue;
        };
        if membership.pool_id != pool_id {
            continue;
        }
        let root = Path::new(&v.volume_guid);
        let Ok(source) = reset_assignment_source(root, pool_id, membership.member_id) else {
            failed += 1;
            continue;
        };
        let path = normalized_storage_path(&source);
        if app_paths
            .iter()
            .any(|configured| contains_storage_path(&path, configured))
        {
            failed += 1;
            continue;
        }
        let archive_name = format!("usbpool-reset-{}", Uuid::new_v4());
        let archive = if source == root.join(".usbpool") {
            root.join(archive_name)
        } else {
            root.join(format!("{archive_name}.json"))
        };
        match fs::rename(&source, &archive) {
            Ok(()) => released += 1,
            Err(error) => {
                failed += 1;
                log(app, Level::Warn, format!("{}: {error}", v.volume_guid));
            }
        }
    }
    if released > 0 {
        let message = if is_ko() {
            format!("연결된 USB 볼륨 {released}개의 풀 할당을 해제했어요.")
        } else {
            format!("Released pool assignment from {released} connected USB volume(s).")
        };
        log(app, Level::Info, message);
    }
    if failed > 0 {
        let message = if is_ko() {
            format!("USB 볼륨 {failed}개의 풀 할당을 자동 해제하지 못했어요. 볼륨 목록에서 수동으로 해제해 주세요.")
        } else {
            format!("Could not automatically release {failed} USB volume(s). Release them manually from the volume list.")
        };
        log(app, Level::Warn, message);
    }
}

pub(super) fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    metadata.file_type().is_symlink()
        || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

pub(super) fn real_directory(metadata: &fs::Metadata) -> bool {
    metadata.is_dir() && !is_reparse_point(metadata)
}

pub(super) fn normalized_storage_path(path: &Path) -> PathBuf {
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

fn same_storage_path(left: &Path, right: &Path) -> bool {
    use windows::Win32::Globalization::{CompareStringOrdinal, CSTR_EQUAL};
    if left == right {
        return true;
    }
    let left: Vec<_> = left.as_os_str().encode_wide().collect();
    let right: Vec<_> = right.as_os_str().encode_wide().collect();
    // Windows compares path casing without locale-specific rules.
    unsafe { CompareStringOrdinal(&left, &right, true) == CSTR_EQUAL }
}

pub(super) fn contains_storage_path(dir: &Path, path: &Path) -> bool {
    path.ancestors()
        .any(|ancestor| same_storage_path(dir, ancestor))
}

pub(super) fn validate_deletable_meta_dir(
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
    if fallible(
        path.join(usbpool_core::v5::MAINTENANCE_JOURNAL)
            .try_exists(),
    )? {
        return Err(pending_maintenance_message());
    }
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
            && fs::symlink_metadata(path.join("commit-v5.db"))
                .is_ok_and(|meta| meta.is_file() && !is_reparse_point(&meta))
    };
    if !same_storage_path(parent, &root) && !registered_storage() {
        return Err(unsafe_path());
    }
    Ok(path)
}

pub(super) fn dos_path(path: &Path) -> PathBuf {
    let path = path.to_string_lossy();
    PathBuf::from(path.strip_prefix(r"\\?\").unwrap_or(&path))
}

#[derive(Deserialize)]
pub struct CreatePool {
    #[serde(default)]
    pub(super) format_version: Option<u32>,
    job_id: String,
    members: Vec<MemberInput>,
    name: String,
    drive_letter: char,
    #[serde(default)]
    pub(super) mount_mode: MountMode,
    #[serde(default = "default_raid_mode")]
    pub(super) raid_mode: RaidMode,
    compression: CompressionCodec,
    cache_mode: CacheMode,
    #[serde(default = "crate::config::default_ram_cache_mb")]
    ram_cache_mb: u64,
    #[serde(default = "crate::config::default_cache_mb")]
    cache_mb: u64,
    reserve_percent: u8,
    #[serde(default = "crate::config::default_usb_speed_limit_percent")]
    usb_speed_limit_percent: u8,
    auto_tier_enabled: bool,
    auto_mount: bool,
    mount_now: bool,
}

fn default_raid_mode() -> RaidMode {
    RaidMode::Raid5
}

pub(super) fn validate_create_pool_request(
    members_len: usize,
    reserve_percent: u8,
    raid_mode: RaidMode,
) -> Result<()> {
    if raid_mode == RaidMode::Raid5 && members_len < 2 {
        return Err(t(
            "RAID 5 풀은 USB를 2대 이상 선택해야 만들 수 있어요.",
            "RAID 5 pools require at least 2 USB volumes.",
        )
        .into_owned());
    }
    if members_len == 0 || reserve_percent > 50 {
        return Err(t(
            "멤버 선택, 풀 이름과 OP 비율(0–50%)을 확인해 주세요.",
            "Check the selected members, pool name, and OP percentage (0–50%).",
        )
        .into_owned());
    }
    Ok(())
}

fn cache_mb_to_bytes(cache_mb: u64) -> Result<u64> {
    cache_mb
        .checked_mul(MIB)
        .ok_or_else(|| t("캐시 용량이 너무 커요.", "The cache size is too large.").into_owned())
}

fn pool_cache_bytes(ram_cache_mb: u64, cache_mb: u64) -> Result<(u64, u64)> {
    if ram_cache_mb == 0 {
        return Err(t(
            "RAM 캐시 용량은 0보다 커야 해요.",
            "RAM cache size must be greater than zero.",
        )
        .into_owned());
    }
    Ok((
        cache_mb_to_bytes(ram_cache_mb)?,
        cache_mb_to_bytes(cache_mb)?,
    ))
}

fn validate_usb_speed_limit_percent(pct: u8) -> Result<()> {
    if !(1..=100).contains(&pct) {
        return Err(t(
            "USB 속도 제한은 1%에서 100% 사이여야 해요.",
            "USB speed limit must be between 1% and 100%.",
        )
        .into_owned());
    }
    Ok(())
}

pub(super) fn save_pool_cache(
    state: &AppState,
    id: &str,
    ram_cache_mb: u64,
    cache_mb: u64,
    auto_tier_enabled: bool,
    auto_mount: Option<bool>,
    compression: Option<CompressionCodec>,
    cache_mode: Option<CacheMode>,
    usb_speed_limit_percent: Option<u8>,
    drive_letter: Option<char>,
    batch_file_deletes: Option<bool>,
    mount_mode: Option<MountMode>,
) -> Result<()> {
    pool_cache_bytes(ram_cache_mb, cache_mb)?;
    if let Some(pct) = usb_speed_limit_percent {
        validate_usb_speed_limit_percent(pct)?;
    }
    let drive_locked = drive_letter.is_some()
        && (state.mounts.lock_recover().contains_key(id)
            || state.mounting.lock_recover().contains(id)
            || state.draining.lock_recover().contains(id));
    state.try_update_config_if_changed(|config| {
        let index = config
            .pools
            .iter()
            .position(|pool| pool.pool_id == id)
            .ok_or_else(|| {
                t("등록된 풀을 찾을 수 없어요.", "Registered pool not found.").into_owned()
            })?;
        if let Some(letter) = drive_letter.map(|letter| letter.to_ascii_uppercase()) {
            let point = format!("{letter}:");
            if !config.pools[index].mount_point.eq_ignore_ascii_case(&point) {
                if drive_locked {
                    return Err(t(
                        "드라이브 문자를 바꾸려면 먼저 풀을 안전 언마운트해 주세요.",
                        "Safely unmount the pool before changing its drive letter.",
                    )
                    .into_owned());
                }
                config.pools[index].mount_point = drive_point(config, letter)?;
            }
        }
        let pool = &mut config.pools[index];
        pool.ram_cache_mb = ram_cache_mb;
        pool.cache_mb = cache_mb;
        if let Some(batch) = batch_file_deletes {
            pool.batch_file_deletes = batch;
        }
        pool.auto_tier_enabled = auto_tier_enabled && cache_mb > 0;
        pool.auto_mount = auto_mount.unwrap_or(pool.auto_mount);
        pool.mount_mode = mount_mode.unwrap_or(pool.mount_mode);
        pool.compression = compression.unwrap_or(pool.compression);
        pool.cache_mode = cache_mode.unwrap_or(pool.cache_mode);
        pool.usb_speed_limit_percent =
            usb_speed_limit_percent.unwrap_or(pool.usb_speed_limit_percent);
        Ok(true)
    })?;
    Ok(())
}

#[tauri::command]
pub async fn update_pool_cache(
    app: AppHandle,
    pool_id: String,
    ram_cache_mb: u64,
    cache_mb: u64,
    auto_tier_enabled: bool,
    auto_mount: Option<bool>,
    compression: Option<CompressionCodec>,
    cache_mode: Option<CacheMode>,
    usb_speed_limit_percent: Option<u8>,
    drive_letter: Option<char>,
    batch_file_deletes: Option<bool>,
    mount_mode: Option<MountMode>,
) -> Result<bool> {
    require_unexpired()?;
    background("update_pool_cache", move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        save_pool_cache(
            &state,
            &pool_id,
            ram_cache_mb,
            cache_mb,
            auto_tier_enabled,
            auto_mount,
            compression,
            cache_mode,
            usb_speed_limit_percent,
            drive_letter,
            batch_file_deletes,
            mount_mode,
        )?;
        let mounted = state.mounts.lock_recover().contains_key(&pool_id);
        changed(&app);
        Ok(mounted)
    })
    .await
}

pub(super) fn validate_member_disks(
    raid_mode: RaidMode,
    disk_numbers: impl IntoIterator<Item = Option<u32>>,
) -> Result<()> {
    if raid_mode != RaidMode::Raid5 {
        return Ok(());
    }
    let mut seen = BTreeSet::new();
    for number in disk_numbers.into_iter().flatten() {
        if !seen.insert(number) {
            return Err(t(
                "같은 물리 디스크의 볼륨을 여러 개 선택했어요.",
                "Select only one volume per physical disk.",
            )
            .into_owned());
        }
    }
    Ok(())
}

pub(super) fn new_pool_name<'a>(config: &GuiConfig, name: &'a str) -> Result<&'a str> {
    let name = folder_name(name)?;
    if config
        .pools
        .iter()
        .any(|pool| pool.name.eq_ignore_ascii_case(name))
    {
        return Err(t(
            "같은 이름의 풀이 이미 있어요. 다른 이름을 입력해 주세요.",
            "A pool with this name already exists. Choose a different name.",
        )
        .into_owned());
    }
    Ok(name)
}

pub(super) fn ensure_unassigned_members(selected: &[VolumeInfo]) -> Result<()> {
    if selected
        .iter()
        .any(|volume| volume.pool_membership.is_some())
    {
        return Err(t(
            "이미 다른 풀에 속한 USB 볼륨이 포함되어 있어요.",
            "One of the selected USB volumes already belongs to another pool.",
        )
        .into_owned());
    }
    Ok(())
}

pub(super) fn validate_creation_format(
    version: Option<u32>,
    raid: RaidMode,
    members: usize,
) -> Result<()> {
    if let Some(version) = version {
        require_v5_format(version)?;
    }
    match raid {
        RaidMode::Raid5 if !(2..=256).contains(&members) => {
            return Err(t(
                "v5 RAID 5에는 USB가 2~256대 필요해요.",
                "v5 RAID 5 requires 2–256 USB volumes.",
            )
            .into_owned());
        }
        RaidMode::Raid0 if !(1..=256).contains(&members) => {
            return Err(t(
                "v5 RAID 0에는 USB가 1~256대 필요해요.",
                "v5 RAID 0 requires 1–256 USB volumes.",
            )
            .into_owned());
        }
        _ => {}
    }
    Ok(())
}

#[tauri::command]
pub async fn create_pool_wizard(app: AppHandle, req: CreatePool) -> Result<Value> {
    require_unexpired()?;
    validate_create_pool_request(req.members.len(), req.reserve_percent, req.raid_mode)?;
    // Reject unsupported combinations before any backup, format or mount changes.
    validate_creation_format(req.format_version, req.raid_mode, req.members.len())?;
    validate_usb_speed_limit_percent(req.usb_speed_limit_percent)?;
    background_logged(
        app.clone(),
        "create_pool_wizard",
        [
            t("풀 생성을 시작했어요.", "Pool creation started."),
            t("풀을 만들었어요.", "Pool created."),
            t("풀 생성 실패", "Pool creation failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let _guard = state.begin_operation()?;
            let cfg = state.config();
            let name = new_pool_name(&cfg, &req.name)?;
            let (ram_cache_bytes, max_cache_bytes) = pool_cache_bytes(req.ram_cache_mb, req.cache_mb)?;
            // Pool initialization needs two stripes per member in each enabled cache.
            // Check before preparing or formatting any volume.
            let minimum = 2 * req.members.len() as u64 * usbpool_core::config::DEFAULT_STRIPE_SIZE as u64;
            if ram_cache_bytes < minimum || (max_cache_bytes != 0 && max_cache_bytes < minimum) {
                let mib = minimum.div_ceil(1024 * 1024);
                return Err(if is_ko() {
                    format!("선택한 USB 수에 맞춰 RAM 캐시와 사용 중인 디스크 캐시를 각각 {mib} MiB 이상으로 설정해 주세요.")
                } else {
                    format!("Set RAM and each enabled disk cache to at least {mib} MiB for the selected volumes.")
                });
            }
            let job = state.job(req.job_id)?;
            let mount_point = drive_point(&cfg, req.drive_letter)?;
            let root = mount_root(&cfg.mount_root)?;
            let meta = mount_root(&cfg.pool_root)?;
            let paths = storage_paths(&cfg);
            let selected: Vec<_> = req
                .members
                .iter()
                .enumerate()
                .map(|(index, m)| {
                    volume(&m.volume_guid).map_err(|error| {
                        let label = describe_member(Some(index as u32), None, "", None, Some(&m.volume_guid));
                        member_error(&label, error)
                    })
                })
                .collect::<Result<_>>()?;
            ensure_unassigned_members(&selected)?;
            if selected
                .iter()
                .map(|v| v.volume_guid.to_ascii_lowercase())
                .collect::<BTreeSet<_>>()
                .len()
                != selected.len()
            {
                return Err(t(
                    "같은 볼륨을 두 번 선택했어요.",
                    "The same volume was selected twice.",
                )
                .into_owned());
            }
            validate_member_disks(req.raid_mode, selected.iter().map(|v| v.disk_number))?;
            fallible(volumes::ensure_storage_paths_outside(&selected, &paths))?;
            let mut members = Vec::new();
            let mut reserved_folders = BTreeSet::new();
            for (index, (v, input)) in selected.into_iter().zip(req.members).enumerate() {
                let label = describe_member(Some(index as u32), Some(&v), "", None, Some(&v.volume_guid));
                let folder = allocate_member_folder(
                    &cfg,
                    &root,
                    &format!("{name}_m{}", index + 1),
                    &v,
                    &mut reserved_folders,
                ).map_err(|error| member_error(&label, error))?;
                let fingerprint = prepare_format(&app, &job, &v, &cfg.backup_root, &input)
                    .map_err(|error| member_error(&label, error))?;
                let target = reviewed_volume(&v, fingerprint, &paths);
                members.push(NewMember {
                    member_id: Some(index as u32),
                    volume: v,
                    folder,
                    label: format!("WUP{}", index + 1),
                    target,
                });
            }
            let mut warning =
                execute_members(&app, &state, &job, &members, vec![root, meta.clone()])?;
            job.progress(
                &app,
                &t("풀 메타데이터 초기화", "Initializing pool metadata"),
                0,
                0,
                false,
            );
            let roots: Vec<_> = members.iter().map(|m| m.folder.join(".usbpool")).collect();
            let manifest = PoolEngine::init(
                &roots,
                PoolInitOptions {
                    pool_name: name.to_owned(),
                    meta_dir: Some(meta.join(Uuid::new_v4().to_string())),
                    raid_mode: req.raid_mode,
                    cache_mode: req.cache_mode,
                    ram_cache_bytes,
                    max_cache_bytes,
                    compression: req.compression,
                    reserve_percent: req.reserve_percent,
                    usb_speed_limit_percent: req.usb_speed_limit_percent,
                    auto_tier: AutoTierConfig {
                        enabled: req.auto_tier_enabled && req.cache_mb > 0,
                        ..AutoTierConfig::default()
                    },
                    ..PoolInitOptions::default()
                },
            ).map_err(|error| {
                let labels = members.iter().enumerate().map(|(index, member)| {
                    let id = index as u32;
                    (id, describe_member(
                        Some(id), Some(&member.volume), &member.label, Some(&member.folder),
                        Some(&member.volume.volume_guid),
                    ))
                }).collect();
                format_pool_error(&error, &labels)
            })?;
            let pool = registration(&manifest, mount_point, req.auto_mount, req.mount_mode);
            state.update_config(|cfg| {
                for (index, m) in members.iter().enumerate() {
                    let record = cfg.record(&m.volume.volume_guid, m.volume.drive_letter, &m.label);
                    record.last_pool_id = Some(pool.pool_id.clone());
                    record.last_member_id = Some(index as u32);
                }
                cfg.pools.push(pool.clone());
            })?;
            if req.mount_now {
                if let Err(error) =
                    mount_with_log(&app, || mount_locked(&state, &pool.pool_id, &roots))
                {
                    let prefix = warning.map_or(String::new(), |w| format!("{w} / "));
                    warning = Some(if is_ko() {
                        format!("{prefix}마운트 실패: {error}")
                    } else {
                        format!("{prefix}Mount failed: {error}")
                    });
                }
            }
            changed(&app);
            Ok(json!({ "pool": pool, "warning": warning }))
        },
    )
    .await
}

pub(super) fn pool_op_name(state: &AppState, id: &str, ko: &str, en: &str) -> String {
    let name = state
        .pool(id)
        .map(|pool| pool.name)
        .unwrap_or_else(|_| id.to_owned());
    if is_ko() {
        format!("{name} {ko}")
    } else {
        format!("{en} ({name})")
    }
}
